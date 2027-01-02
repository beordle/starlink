/**
 * 基于 `effect/Metric` 与 `effect/Tracer` 的零外部依赖可观测性原语。
 *
 * - 使用 `Metric.counter` / `Metric.gauge` / `Metric.histogram` 采集核心协议指标；
 * - 提供标准 Prometheus 文本格式与 JSON 快照渲染（用于 `/metrics` 端点）；
 * - 提供有界环形缓冲的内存 `Tracer`（`Tracer.make`），记录父子 Span 因果链，
 *   支持在单测与单机 E2E 中直接断言 `Effect.withSpan` 的父子传播关系与指标守恒。
 */
import { randomBytes } from "node:crypto";

import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Metric from "effect/Metric";
import * as Option from "effect/Option";
import * as Tracer from "effect/Tracer";

import { sanitizeTelemetryValue } from "./secrets.ts";

// ------------------------------------------------------------------ 1. 统一指标定义

export const gatewayRpcRequestsTotal = Metric.counter("starlink_gateway_rpc_requests_total", {
  description: "Total northbound RPC requests handled by the gateway",
});

export const gatewayRpcErrorsTotal = Metric.counter("starlink_gateway_rpc_errors_total", {
  description: "Total northbound RPC requests that failed",
});

export const gatewayRpcLatencyMs = Metric.histogram("starlink_gateway_rpc_latency_ms", {
  description: "Northbound RPC handling latency in milliseconds",
  boundaries: Metric.exponentialBoundaries({ start: 1, factor: 2, count: 12 }),
});

export const gatewayMailboxDispatchedTotal = Metric.counter("starlink_mailbox_dispatched_total", {
  description: "Total mailbox commands dispatched from gateway to host",
});

export const gatewayMailboxSettledTotal = Metric.counter("starlink_mailbox_settled_total", {
  description: "Total mailbox commands settled in gateway ledger",
});

export const gatewaySouthHandshakesTotal = Metric.counter("starlink_south_handshakes_total", {
  description: "Total southbound control handshakes completed",
});

export const gatewayActiveSouthSessions = Metric.gauge("starlink_south_sessions_active", {
  description: "Currently active southbound control sessions on this gateway pod",
});

export const gatewayActiveNorthSessions = Metric.gauge("starlink_north_sessions_active", {
  description: "Currently active northbound client WebSocket sessions on this gateway pod",
});

export const gatewayTunnelStreamsActive = Metric.gauge("starlink_tunnel_streams_active", {
  description: "Currently open reverse-tunnel streams on this gateway pod",
});

export const hostCommandsConsumedTotal = Metric.counter("starlink_host_commands_consumed_total", {
  description: "Total mailbox commands consumed by agent host runtime",
});

export const hostTurnsStartedTotal = Metric.counter("starlink_host_turns_started_total", {
  description: "Total ACP turns started by agent host runtime",
});

export const orchestratorReconcileTotal = Metric.counter("starlink_orchestrator_reconcile_total", {
  description: "Total reconcile planning cycles executed by agent orchestrator",
});

export const incrementCounter = (
  metric: Metric.Counter<number>,
  delta = 1,
): Effect.Effect<void> => Metric.update(metric, delta);

export const setGauge = (metric: Metric.Gauge<number>, value: number): Effect.Effect<void> =>
  Metric.update(metric, value);

export const recordHistogram = (
  metric: Metric.Histogram<number>,
  value: number,
): Effect.Effect<void> => Metric.update(metric, value);

// ------------------------------------------------------------------ 2. 指标快照与 Prometheus 渲染

export interface MetricSnapshotEntry {
  readonly id: string;
  readonly type: Metric.Metric.Snapshot["type"];
  readonly description?: string;
  readonly attributes?: Readonly<Record<string, string>>;
  readonly state: unknown;
}

export function snapshotMetricsEffect(): Effect.Effect<readonly MetricSnapshotEntry[]> {
  return Effect.map(Metric.snapshot, (items) =>
    items.map((item) => ({
      id: item.id,
      type: item.type,
      ...(item.description !== undefined ? { description: item.description } : {}),
      ...(item.attributes !== undefined ? { attributes: item.attributes } : {}),
      state: item.state,
    })),
  );
}

const escapePromLabel = (value: string): string =>
  value.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(/"/g, '\\"');

const formatLabels = (attrs?: Readonly<Record<string, string>>, extra?: Readonly<Record<string, string>>): string => {
  const merged = { ...(attrs ?? {}), ...(extra ?? {}) };
  const entries = Object.entries(merged).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
  if (entries.length === 0) return "";
  return `{${entries.map(([k, v]) => `${k}="${escapePromLabel(v)}"`).join(",")}}`;
};

export function renderPrometheusFromSnapshots(snapshots: readonly Metric.Metric.Snapshot[]): string {
  const lines: string[] = [];
  const declared = new Set<string>();
  for (const snap of snapshots) {
    const promName = snap.id.replace(/[^a-zA-Z0-9_:]/g, "_");
    if (!declared.has(promName)) {
      declared.add(promName);
      if (snap.description) {
        lines.push(`# HELP ${promName} ${snap.description.replace(/\n/g, " ")}`);
      }
      const promType =
        snap.type === "Counter"
          ? "counter"
          : snap.type === "Gauge"
            ? "gauge"
            : snap.type === "Histogram"
              ? "histogram"
              : "untyped";
      lines.push(`# TYPE ${promName} ${promType}`);
    }
    if (snap.type === "Counter") {
      lines.push(`${promName}${formatLabels(snap.attributes)} ${Number(snap.state.count)}`);
    } else if (snap.type === "Gauge") {
      lines.push(`${promName}${formatLabels(snap.attributes)} ${Number(snap.state.value)}`);
    } else if (snap.type === "Histogram") {
      for (const [le, count] of snap.state.buckets) {
        const leStr = Number.isFinite(le) ? String(le) : "+Inf";
        lines.push(`${promName}_bucket${formatLabels(snap.attributes, { le: leStr })} ${count}`);
      }
      lines.push(`${promName}_sum${formatLabels(snap.attributes)} ${snap.state.sum}`);
      lines.push(`${promName}_count${formatLabels(snap.attributes)} ${snap.state.count}`);
    }
  }
  return `${lines.join("\n")}\n`;
}

export function renderPrometheusMetricsEffect(): Effect.Effect<string> {
  return Effect.map(Metric.snapshot, renderPrometheusFromSnapshots);
}

// ------------------------------------------------------------------ 3. 零依赖内存 Tracer（Span 因果链审计）

export interface RecordedSpan {
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string | null;
  readonly name: string;
  readonly startTimeNs: string;
  readonly endTimeNs: string | null;
  readonly durationMs: number | null;
  readonly status: "started" | "ok" | "error";
  readonly attributes: Readonly<Record<string, unknown>>;
  readonly events: readonly { readonly name: string; readonly startTimeNs: string }[];
}

export interface InMemorySpanRecorder {
  readonly tracer: Tracer.Tracer;
  readonly layer: Layer.Layer<never>;
  readonly snapshot: () => readonly RecordedSpan[];
  readonly clear: () => void;
}

const DEFAULT_MAX_SPANS = 2048;

export function makeInMemorySpanRecorder(maxSpans = DEFAULT_MAX_SPANS): InMemorySpanRecorder {
  const spans: RecordedSpan[] = [];
  const pushSpan = (record: RecordedSpan): void => {
    spans.push(record);
    if (spans.length > maxSpans) {
      spans.splice(0, spans.length - maxSpans);
    }
  };

  const tracer = Tracer.make({
    span(options) {
      const parentOpt = options.parent;
      const parentSpan = Option.isSome(parentOpt) ? parentOpt.value : null;
      const traceId = parentSpan ? parentSpan.traceId : randomBytes(16).toString("hex");
      const spanId = randomBytes(8).toString("hex");
      const parentSpanId = parentSpan ? parentSpan.spanId : null;
      const attributes = new Map<string, unknown>();
      const events: { readonly name: string; readonly startTimeNs: string }[] = [];
      let status: Tracer.SpanStatus = { _tag: "Started", startTime: options.startTime };

      const mutableRecord: {
        endTimeNs: string | null;
        durationMs: number | null;
        status: "started" | "ok" | "error";
      } = {
        endTimeNs: null,
        durationMs: null,
        status: "started",
      };

      const spanObj: Tracer.Span = {
        _tag: "Span",
        name: options.name,
        spanId,
        traceId,
        parent: options.parent,
        annotations: options.annotations,
        get status() {
          return status;
        },
        attributes,
        links: options.links,
        sampled: options.sampled,
        kind: options.kind,
        end(endTime, exit) {
          status = { _tag: "Ended", startTime: options.startTime, endTime, exit };
          mutableRecord.endTimeNs = endTime.toString();
          mutableRecord.durationMs = Number(endTime - options.startTime) / 1_000_000;
          mutableRecord.status = Exit.isSuccess(exit) ? "ok" : "error";
          pushSpan({
            traceId,
            spanId,
            parentSpanId,
            name: options.name,
            startTimeNs: options.startTime.toString(),
            endTimeNs: mutableRecord.endTimeNs,
            durationMs: mutableRecord.durationMs,
            status: mutableRecord.status,
            attributes: Object.fromEntries(attributes.entries()),
            events: [...events],
          });
        },
        attribute(key, value) {
          attributes.set(key, sanitizeTelemetryValue(key, value));
        },
        event(name, startTime) {
          events.push({ name, startTimeNs: startTime.toString() });
        },
        addLinks(links) {
          for (const link of links) options.links.push(link);
        },
      };
      return spanObj;
    },
  });

  const layer = Layer.succeed(Tracer.Tracer)(tracer) as Layer.Layer<never>;
  return {
    tracer,
    layer,
    snapshot: () => [...spans],
    clear: () => {
      spans.length = 0;
    },
  };
}

export const provideSpanRecorder = (recorder: InMemorySpanRecorder) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.provideService(effect, Tracer.Tracer, recorder.tracer);

export const emptyTracerContext = Context.empty();
