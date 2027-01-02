/**
 * 基于 `effect/Config`、`effect/ConfigProvider` 与 `effect/Logger` 的声明式配置与结构化日志层。
 *
 * - 启动阶段通过 `Config` 声明式校验环境变量与凭据（敏感项统一 `Config.Redacted`），缺项或非法值 fail-fast；
 * - 结构化日志层统一走 `Logger.consoleJson` / `Logger.formatStructured`，天然脱敏 `Redacted` 并支持 `Effect.annotateLogs` 与 `Effect.withSpan` 关联。
 */
import * as Config from "effect/Config";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import type * as LogLevel from "effect/LogLevel";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as References from "effect/References";

/** 从环境变量字典加载强类型 `effect/Config`，缺项或格式非法时以 `ConfigError` 失败。 */
export function loadConfigFromRecord<A>(
  config: Config.Config<A>,
  env: Readonly<Record<string, string | undefined>>,
): Effect.Effect<A, Config.ConfigError> {
  const provider = ConfigProvider.fromEnvRecord(env);
  return config.parse(provider);
}

/** 从当前进程环境变量加载强类型 `effect/Config`。 */
export function loadConfigFromEnv<A>(
  config: Config.Config<A>,
): Effect.Effect<A, Config.ConfigError> {
  return loadConfigFromRecord(config, process.env);
}

/** 声明一个必填敏感凭据配置项（要求最短字节长度，返回 `Redacted<string>`）。 */
export function requiredSecretConfig(
  name: string,
  minLength = 1,
): Config.Config<Redacted.Redacted<string>> {
  return Config.Redacted(name).pipe(
    Config.mapEffect((secret) => {
      if (Redacted.value(secret).length < minLength) {
        return Effect.fail(
          new Config.ConfigError(
            new Error(`${name} must be at least ${minLength} characters`) as never,
          ),
        );
      }
      return Effect.succeed(secret);
    }),
  );
}

/** 声明一个可选敏感凭据配置项（未设置或为空字符串时返回 `undefined`）。 */
export function optionalSecretConfig(
  name: string,
): Config.Config<Redacted.Redacted<string> | undefined> {
  return Config.option(Config.Redacted(name)).pipe(
    Config.map((opt) => {
      if (Option.isNone(opt)) return undefined;
      return Redacted.value(opt.value).length > 0 ? opt.value : undefined;
    }),
  );
}

/** 声明式校验常见服务端环境变量（如 `STARLINK_METRICS_TOKEN`、`STARLINK_LOG_LEVEL`）。 */
export const ServiceRuntimeConfig = Config.all({
  metricsToken: optionalSecretConfig("STARLINK_METRICS_TOKEN"),
  logLevel: Config.LogLevel("STARLINK_LOG_LEVEL").pipe(Config.withDefault("Warning" as LogLevel.LogLevel)),
});

/**
 * 构建 Starlink 统一结构化日志 Layer：
 * - `mode: "json"`：生产环境 JSON 结构化输出（兼容 `Redacted` 脱敏与 Span 注解）；
 * - `mode: "silent"`：单测/仿真默认静音，避免刷屏同时仍验证日志管线可组合。
 */
export function makeStarlinkLoggerLayer(opts?: {
  readonly mode?: "json" | "pretty" | "silent";
  readonly minimumLevel?: LogLevel.LogLevel;
}): Layer.Layer<never> {
  const mode = opts?.mode ?? "silent";
  const levelLayer =
    opts?.minimumLevel !== undefined
      ? Layer.succeed(References.MinimumLogLevel, opts.minimumLevel)
      : Layer.empty;
  const loggerImpl =
    mode === "json"
      ? Logger.consoleJson
      : mode === "pretty"
        ? Logger.consolePretty()
        : Logger.make(() => {});
  return Layer.mergeAll(Logger.layer([loggerImpl]), levelLayer);
}
