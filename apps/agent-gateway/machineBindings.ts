/**
 * `machine_bindings` 的唯一写入者（规范 §6.7 第 1、4 点）：哪台 Agent 可以用哪台机器、从哪个目录开始。
 * 一台 Agent 至多绑定一台机器；一台机器可以绑定多台 Agent。
 */
import { randomUUID } from "node:crypto";
import * as path from "node:path";
import type { DatabaseSync } from "node:sqlite";

import {
  MAX_BINDINGS_PER_MACHINE,
  ProtocolInvariantError,
  type BindMachineRequest,
  type MachineAccess,
  type MachineBindingView,
  type MachineView,
} from "@starlink/gateway-contracts";

import type { AgentRegistry } from "./agentRegistry.ts";
import type { ControlStore } from "./controlStore.ts";

export interface MachineBinding extends MachineBindingView {
  readonly bindingId: string;
}

/** 这一对的绑定有增减或改动。改绑到另一台机器时，新旧两台各通知一次。 */
export interface BindingChange {
  readonly agentId: string;
  readonly machineId: string;
}

interface BindingRow {
  readonly agent_id: string;
  readonly machine_id: string;
  readonly binding_id: string;
  readonly workspace_dir: string;
}

const toBinding = (row: BindingRow): MachineBinding => ({
  agentId: row.agent_id,
  machineId: row.machine_id,
  bindingId: row.binding_id,
  workspaceDir: row.workspace_dir,
});

const invalidWorkspace = (): ProtocolInvariantError =>
  new ProtocolInvariantError("WORKSPACE_INVALID", "workspaceDir must be an absolute path", false);

/** 同一目录只有一种写法，否则换个写法就能绕过独占检查。符号链接与大小写无从得知，不处理。 */
export function normalizeWorkspaceDir(raw: string): string {
  if (raw.length > 1_024 || /[\0-\x1f]/.test(raw)) throw invalidWorkspace();
  const flavor = raw.startsWith("/") ? path.posix : /^[A-Za-z]:[\\/]/.test(raw) ? path.win32 : null;
  if (!flavor) throw invalidWorkspace();
  const normal = flavor.normalize(raw);
  return normal === flavor.parse(normal).root ? normal : normal.replace(/[\\/]+$/, "");
}

export class MachineBindings {
  private readonly store: ControlStore;
  private readonly db: DatabaseSync;
  private readonly registry: AgentRegistry;
  private onChanged: (change: BindingChange) => void = () => {};

  constructor(store: ControlStore, registry: AgentRegistry) {
    this.store = store;
    this.db = store.db;
    this.registry = registry;
  }

  /** 提交之后通知；丢失的通知由定期复核补上。 */
  setOnChanged(listener: (change: BindingChange) => void): void {
    this.onChanged = listener;
  }

  /** 绑定或改绑。改绑后旧绑定立即作废，机器随之结束原来的执行进程；内容不变则什么也不做。 */
  bind(
    accountId: string,
    agentId: string,
    request: BindMachineRequest,
    nowMs: number,
  ): MachineBinding {
    const { machineId } = request;
    const workspaceDir = normalizeWorkspaceDir(request.workspaceDir);
    const affected = new Set([machineId]);
    const binding = this.store.writeTx(() => {
      this.registry.requireUsable(accountId, agentId);
      this.registry.requireMachine(accountId, machineId);
      const current = this.forAgent(agentId);
      if (current?.machineId === machineId && current.workspaceDir === workspaceDir) return current;
      const others = this.onMachine(machineId).filter((b) => b.agentId !== agentId);
      if (request.shareWorkspace !== true && others.some((b) => b.workspaceDir === workspaceDir)) {
        throw new ProtocolInvariantError(
          "WORKSPACE_IN_USE",
          "Another agent already uses this directory; use a separate git worktree or set shareWorkspace",
          false,
        );
      }
      if (others.length >= MAX_BINDINGS_PER_MACHINE) {
        throw new ProtocolInvariantError(
          "MACHINE_BINDING_LIMIT",
          `A machine serves at most ${MAX_BINDINGS_PER_MACHINE} agents`,
          false,
        );
      }
      if (current) affected.add(current.machineId);
      const next = { agentId, machineId, bindingId: `mb_${randomUUID()}`, workspaceDir };
      this.db
        .prepare(
          `INSERT OR REPLACE INTO machine_bindings
             (agent_id, machine_id, binding_id, workspace_dir, created_at_ms) VALUES (?, ?, ?, ?, ?)`,
        )
        .run(agentId, machineId, next.bindingId, workspaceDir, nowMs);
      return next;
    });
    for (const id of affected) this.onChanged({ agentId, machineId: id });
    return binding;
  }

  unbind(accountId: string, agentId: string): void {
    this.registry.requireUsable(accountId, agentId);
    this.store.writeTx(() => this.removeAllInTx(agentId))();
  }

  /** 删除一台 Agent 或一台机器的全部绑定。须在写事务内调用，提交后再调用返回的函数。 */
  removeAllInTx(registeredId: string): () => void {
    const removed = this.db
      .prepare("DELETE FROM machine_bindings WHERE agent_id = ?1 OR machine_id = ?1 RETURNING agent_id, machine_id")
      .all(registeredId) as { agent_id: string; machine_id: string }[];
    return () => {
      for (const row of removed) this.onChanged({ agentId: row.agent_id, machineId: row.machine_id });
    };
  }

  forAgent(agentId: string): MachineBinding | null {
    const row = this.db.prepare("SELECT * FROM machine_bindings WHERE agent_id = ?").get(agentId);
    return row ? toBinding(row as unknown as BindingRow) : null;
  }

  /** 发给机器的完整状态；代次随登记表变化，因此每次都现读。 */
  accessFor(machineId: string): MachineAccess {
    const rows = this.db
      .prepare(
        `SELECT b.agent_id, b.binding_id, r.authority_epoch
         FROM machine_bindings b JOIN agent_registry r ON r.agent_id = b.agent_id
         WHERE b.machine_id = ? AND r.revoked = 0 ORDER BY b.binding_id`,
      )
      .all(machineId) as { agent_id: string; binding_id: string; authority_epoch: number }[];
    return {
      bindings: rows.map((row) => ({
        bindingId: row.binding_id,
        agentId: row.agent_id,
        authorityEpoch: Number(row.authority_epoch),
      })),
    };
  }

  listMachines(accountId: string): readonly MachineView[] {
    return this.registry.listMachines(accountId).map(({ agentId: machineId, displayName }) => ({
      machineId,
      displayName,
      bindings: this.onMachine(machineId).map(toView),
    }));
  }

  private onMachine(machineId: string): MachineBinding[] {
    return this.db
      .prepare("SELECT * FROM machine_bindings WHERE machine_id = ? ORDER BY created_at_ms, agent_id")
      .all(machineId)
      .map((row) => toBinding(row as unknown as BindingRow));
  }
}

export const toView = ({ agentId, machineId, workspaceDir }: MachineBinding): MachineBindingView => ({
  agentId,
  machineId,
  workspaceDir,
});
