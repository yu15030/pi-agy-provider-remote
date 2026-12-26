/**
 * Configuration loader for `agy-gateway`.
 * All knobs are configured via environment variables (typically stored in
 * `/etc/agy-gateway.env` with mode 0600 on the server).
 */

import { existsSync } from "node:fs";
import path from "node:path";
import {
  GATEWAY_DEFAULT_HOST,
  GATEWAY_DEFAULT_PORT,
  GATEWAY_DEFAULT_RESUME_GRACE_MS,
  type AgyGatewayMode,
} from "../lib/gateway-protocol.ts";

export interface GatewayConfig {
  host: string;
  port: number;
  tokens: string[];
  mode: AgyGatewayMode;
  agyBinary: string;
  workspaceDir: string;
  agentsDir: string;
  proxyUrl?: string;
  maxWorkers: number;
  workerConcurrency: number;
  maxOpenSessions: number;
  idleRecycleMs: number;
  auxIdleRecycleMs: number;
  maxIdleRssMb: number;
  resumeGraceMs: number;
  thinkBatchMs: number;
  eventBufferLimit: number;
  eventBufferMaxBytes: number;
  bridgeCallTimeoutMs: number;
  bridgeProgressKeepaliveMs: number;
  conversationsDir?: string;
  logDir?: string;
  /** Test seam: override `spawn` for `agy acp` workers. */
  spawnOverride?: typeof import("node:child_process").spawn;
  /** Test seam: override auxiliary CLI command runner (`models`, `usage`, `agents`, `login --status`). */
  auxExecOverride?: (
    binary: string,
    args: readonly string[],
    options: { env: NodeJS.ProcessEnv; timeoutMs: number; signal?: AbortSignal },
  ) => Promise<{ stdout: string; stderr: string; exitCode: number }>;
}

const LOOPBACK_NO_PROXY = "127.0.0.1,localhost,::1";

function positiveInt(raw: string | undefined, fallback: number): number {
  if (!raw || !raw.trim()) return fallback;
  const n = Number(raw.trim());
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}

function nonNegativeInt(raw: string | undefined, fallback: number): number {
  if (!raw || !raw.trim()) return fallback;
  const n = Number(raw.trim());
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : fallback;
}

export function resolveDefaultAgyBinary(env: NodeJS.ProcessEnv = process.env): string {
  const explicit = env.AGY_BINARY?.trim();
  if (explicit) return explicit;
  const linuxDefault = "/root/.local/bin/agy";
  if (process.platform !== "win32" && existsSync(linuxDefault)) return linuxDefault;
  return "agy";
}

export function parseGatewayTokens(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw
    .split(",")
    .map((entry) => entry.trim())
    .filter(Boolean);
}

export function loadGatewayConfig(env: NodeJS.ProcessEnv = process.env): GatewayConfig {
  const rawMode = env.AGY_GATEWAY_MODE?.trim().toLowerCase();
  const mode: AgyGatewayMode = rawMode === "baseline" ? "baseline" : "optimized";
  const tokens = parseGatewayTokens(env.AGY_GATEWAY_TOKEN);
  const proxyRaw = env.AGY_GATEWAY_PROXY?.trim();
  const proxyUrl = proxyRaw === "" || proxyRaw === "none" ? undefined : (proxyRaw ?? "http://127.0.0.1:7890");

  const defaultRoot =
    process.platform === "win32"
      ? path.join(process.cwd(), ".agy-gateway")
      : "/opt/agy-gateway";

  return {
    host: env.AGY_GATEWAY_HOST?.trim() || GATEWAY_DEFAULT_HOST,
    port: positiveInt(env.AGY_GATEWAY_PORT, GATEWAY_DEFAULT_PORT),
    tokens,
    mode,
    agyBinary: resolveDefaultAgyBinary(env),
    workspaceDir: env.AGY_GATEWAY_WORKSPACE?.trim() || path.join(defaultRoot, "workspace"),
    agentsDir: env.AGY_GATEWAY_AGENTS_DIR?.trim() || path.join(defaultRoot, "agents"),
    proxyUrl,
    maxWorkers: Math.max(1, positiveInt(env.AGY_GATEWAY_MAX_WORKERS, 1)),
    workerConcurrency: Math.max(1, positiveInt(env.AGY_GATEWAY_WORKER_CONCURRENCY, 1)),
    maxOpenSessions: Math.max(1, positiveInt(env.AGY_GATEWAY_MAX_OPEN_SESSIONS, 8)),
    idleRecycleMs: nonNegativeInt(env.AGY_GATEWAY_IDLE_RECYCLE_MS, 600_000),
    auxIdleRecycleMs: nonNegativeInt(env.AGY_GATEWAY_AUX_IDLE_RECYCLE_MS, 30_000),
    maxIdleRssMb: positiveInt(env.AGY_GATEWAY_MAX_IDLE_RSS_MB, 380),
    resumeGraceMs: nonNegativeInt(env.AGY_GATEWAY_RESUME_GRACE_MS, GATEWAY_DEFAULT_RESUME_GRACE_MS),
    thinkBatchMs: nonNegativeInt(env.AGY_GATEWAY_THINK_BATCH_MS, 100),
    eventBufferLimit: positiveInt(env.AGY_GATEWAY_EVENT_BUFFER_LIMIT, 2_000),
    eventBufferMaxBytes: positiveInt(env.AGY_GATEWAY_EVENT_BUFFER_MAX_BYTES, 4 * 1024 * 1024),
    bridgeCallTimeoutMs: positiveInt(env.AGY_GATEWAY_BRIDGE_TIMEOUT_MS, 480_000),
    bridgeProgressKeepaliveMs: positiveInt(env.AGY_GATEWAY_BRIDGE_KEEPALIVE_MS, 15_000),
    conversationsDir: env.AGY_GATEWAY_CONVERSATIONS_DIR?.trim() || undefined,
    logDir: env.AGY_GATEWAY_LOG_DIR?.trim() || undefined,
  };
}

function mergeNoProxy(existing: string | undefined): string {
  const parts = (existing ?? "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const seen = new Set(parts.map((s) => s.toLowerCase()));
  for (const host of LOOPBACK_NO_PROXY.split(",")) {
    if (!seen.has(host)) {
      parts.push(host);
      seen.add(host);
    }
  }
  return parts.join(",");
}

/**
 * Build child environment for every `agy` process spawned by the gateway.
 * Ensures outbound requests use the configured local proxy (e.g. sing-box at
 * `127.0.0.1:7890`) while loopback traffic to `RemoteMcpProxy` always bypasses it.
 */
export function buildGatewayAgyEnv(
  config: Pick<GatewayConfig, "proxyUrl">,
  baseEnv: NodeJS.ProcessEnv = process.env,
): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...baseEnv };
  if (!env.HOME && process.platform !== "win32") {
    env.HOME = "/root";
  }
  if (config.proxyUrl) {
    env.HTTP_PROXY = config.proxyUrl;
    env.HTTPS_PROXY = config.proxyUrl;
    env.http_proxy = config.proxyUrl;
    env.https_proxy = config.proxyUrl;
  }
  const noProxy = mergeNoProxy(env.NO_PROXY ?? env.no_proxy);
  env.NO_PROXY = noProxy;
  env.no_proxy = noProxy;
  return env;
}
