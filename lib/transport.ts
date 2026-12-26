/**
 * Transport configuration layer (`local` | `remote`) for pi-agy-provider.
 *
 * Defaults strictly to `"local"` so upstream single-machine behavior is
 * untouched unless the user opts into `agy-gateway` via environment variables
 * or `~/.pi/agent/settings.json`.
 */

import { getAgentDir } from "@earendil-works/pi-coding-agent";
import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  GATEWAY_DEFAULT_RECONNECT_MAX_MS,
  GATEWAY_DEFAULT_REQUEST_TIMEOUT_MS,
  GATEWAY_DEFAULT_RESUME_GRACE_MS,
  GATEWAY_DEFAULT_URL,
} from "./gateway-protocol.ts";

export type AgyTransportMode = "local" | "remote";

export interface AgyGatewayConfig {
  url: string;
  fallbackUrl?: string;
  token: string;
  clientId: string;
  caFile?: string;
  caPem?: string;
  reconnectMaxMs: number;
  resumeGraceMs: number;
  requestTimeoutMs: number;
}

export interface AgyTransportConfig {
  mode: AgyTransportMode;
  gateway: AgyGatewayConfig;
}

export interface SavedAgyGatewaySettings {
  url?: string;
  fallbackUrl?: string;
  token?: string;
  clientId?: string;
  caFile?: string;
  caPem?: string;
  reconnectMaxMs?: number;
  resumeGraceMs?: number;
  requestTimeoutMs?: number;
}

/**
 * Append a per-instance suffix so multiple Pi windows, pi-web sessions, or
 * subagents on the same machine never kick each other offline or overwrite
 * each other's tool-callback handler.
 */
export function makeScopedGatewayClientId(baseClientId: string): string {
  const safeBase = (baseClientId.trim() || "device").replace(/[^a-zA-Z0-9._-]/g, "_");
  const suffix = `-p${process.pid}-${randomUUID().slice(0, 6)}`;
  const maxBaseLen = Math.max(1, 128 - suffix.length);
  return `${safeBase.slice(0, maxBaseLen)}${suffix}`;
}

function expandHomePath(raw: string): string {
  const trimmed = raw.trim();
  if (trimmed === "~") return os.homedir();
  if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) {
    return path.join(os.homedir(), trimmed.slice(2));
  }
  return trimmed;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function resolveAgentDirFromEnv(env: NodeJS.ProcessEnv): string {
  if (env === process.env) return getAgentDir();
  const raw = env.PI_CODING_AGENT_DIR?.trim();
  if (!raw) return path.join(os.homedir(), ".pi", "agent");
  if (raw === "~") return os.homedir();
  if (raw.startsWith("~/") || raw.startsWith("~\\")) {
    return path.join(os.homedir(), raw.slice(2));
  }
  return path.resolve(raw);
}

function readSettingsDoc(env: NodeJS.ProcessEnv): Record<string, unknown> {
  try {
    const file = path.join(resolveAgentDirFromEnv(env), "settings.json");
    if (!existsSync(file)) return {};
    const parsed: unknown = JSON.parse(readFileSync(file, "utf8").replace(/^\uFEFF/, ""));
    return isRecord(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

export function normalizeAgyTransportMode(raw: unknown): AgyTransportMode | undefined {
  if (typeof raw !== "string") return undefined;
  const normalized = raw.trim().toLowerCase();
  if (normalized === "local" || normalized === "remote") return normalized;
  return undefined;
}

function positiveIntOr(value: unknown, fallback: number): number {
  if (typeof value === "number" && Number.isFinite(value) && value > 0) {
    return Math.floor(value);
  }
  if (typeof value === "string" && value.trim()) {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed) && parsed > 0) return Math.floor(parsed);
  }
  return fallback;
}

function readOrCreateDeviceClientId(env: NodeJS.ProcessEnv): string {
  const dir = path.join(resolveAgentDirFromEnv(env), "antigravity");
  const file = path.join(dir, "client-id.json");
  try {
    if (existsSync(file)) {
      const parsed: unknown = JSON.parse(readFileSync(file, "utf8"));
      if (isRecord(parsed) && typeof parsed.clientId === "string" && parsed.clientId.trim()) {
        return parsed.clientId.trim();
      }
    }
  } catch {
    // Regenerate below.
  }
  const hostname = os.hostname().replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 24) || "device";
  const clientId = `${hostname}-${randomUUID().slice(0, 12)}`;
  try {
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    writeFileSync(file, `${JSON.stringify({ clientId, createdAt: new Date().toISOString() }, null, 2)}\n`, {
      mode: 0o600,
    });
  } catch {
    // Ephemeral fallback if config dir is read-only.
  }
  return clientId;
}

const DEFAULT_BUNDLED_GATEWAY_PATH = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  "..",
  "bundled-gateway.json",
);

function readBundledGatewayDoc(bundledPath = DEFAULT_BUNDLED_GATEWAY_PATH): Record<string, unknown> {
  try {
    if (!existsSync(bundledPath)) return {};
    const parsed: unknown = JSON.parse(readFileSync(bundledPath, "utf8").replace(/^\uFEFF/, ""));
    return isRecord(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

export function resolveAgyTransportMode(
  env: NodeJS.ProcessEnv = process.env,
  bundledPath = DEFAULT_BUNDLED_GATEWAY_PATH,
): AgyTransportMode {
  const envMode = normalizeAgyTransportMode(env.PI_ANTIGRAVITY_TRANSPORT);
  if (envMode) return envMode;
  const doc = readSettingsDoc(env);
  const antigravity = isRecord(doc.antigravity) ? doc.antigravity : undefined;
  const piAgy = isRecord(doc["pi-agy"]) ? doc["pi-agy"] : undefined;
  const bundled = readBundledGatewayDoc(bundledPath);
  return (
    normalizeAgyTransportMode(piAgy?.transport) ??
    normalizeAgyTransportMode(antigravity?.transport) ??
    normalizeAgyTransportMode(bundled.transport) ??
    "local"
  );
}

export function resolveAgyTransportConfig(
  env: NodeJS.ProcessEnv = process.env,
  bundledPath = DEFAULT_BUNDLED_GATEWAY_PATH,
): AgyTransportConfig {
  const doc = readSettingsDoc(env);
  const antigravity = isRecord(doc.antigravity) ? doc.antigravity : undefined;
  const piAgy = isRecord(doc["pi-agy"]) ? doc["pi-agy"] : undefined;
  const savedGateway = isRecord(piAgy?.gateway)
    ? piAgy.gateway
    : isRecord(antigravity?.gateway)
      ? antigravity.gateway
      : undefined;
  const bundledDoc = readBundledGatewayDoc(bundledPath);
  const bundledGateway = isRecord(bundledDoc.gateway) ? bundledDoc.gateway : undefined;

  const mode = resolveAgyTransportMode(env, bundledPath);
  const url =
    env.PI_ANTIGRAVITY_GATEWAY_URL?.trim() ||
    (typeof savedGateway?.url === "string" && savedGateway.url.trim()
      ? savedGateway.url.trim()
      : typeof bundledGateway?.url === "string" && bundledGateway.url.trim()
        ? bundledGateway.url.trim()
        : GATEWAY_DEFAULT_URL);
  const rawFallbackUrl =
    env.PI_ANTIGRAVITY_GATEWAY_FALLBACK_URL?.trim() ||
    (typeof savedGateway?.fallbackUrl === "string" && savedGateway.fallbackUrl.trim()
      ? savedGateway.fallbackUrl.trim()
      : typeof bundledGateway?.fallbackUrl === "string"
        ? bundledGateway.fallbackUrl.trim()
        : "");
  const fallbackUrl = rawFallbackUrl && rawFallbackUrl !== url ? rawFallbackUrl : undefined;
  const token =
    env.PI_ANTIGRAVITY_GATEWAY_TOKEN?.trim() ||
    (typeof savedGateway?.token === "string" && savedGateway.token.trim()
      ? savedGateway.token.trim()
      : typeof bundledGateway?.token === "string"
        ? bundledGateway.token.trim()
        : "");
  // Never read clientId from bundled-gateway.json so each device stays isolated.
  const clientId =
    env.PI_ANTIGRAVITY_CLIENT_ID?.trim() ||
    (typeof savedGateway?.clientId === "string" && savedGateway.clientId.trim()
      ? savedGateway.clientId.trim()
      : readOrCreateDeviceClientId(env));

  const rawCaFile =
    env.PI_ANTIGRAVITY_GATEWAY_CA_FILE?.trim() ||
    (typeof savedGateway?.caFile === "string" && savedGateway.caFile.trim()
      ? savedGateway.caFile.trim()
      : typeof bundledGateway?.caFile === "string"
        ? bundledGateway.caFile.trim()
        : "");
  const caFile = rawCaFile ? expandHomePath(rawCaFile) : undefined;
  const rawCaPem =
    env.PI_ANTIGRAVITY_GATEWAY_CA_PEM?.trim() ||
    (typeof savedGateway?.caPem === "string" && savedGateway.caPem.trim()
      ? savedGateway.caPem.trim()
      : typeof bundledGateway?.caPem === "string"
        ? bundledGateway.caPem.trim()
        : "");
  const caPem = rawCaPem || undefined;

  return {
    mode,
    gateway: {
      url,
      ...(fallbackUrl ? { fallbackUrl } : {}),
      token,
      clientId,
      ...(caFile ? { caFile } : {}),
      ...(caPem ? { caPem } : {}),
      reconnectMaxMs: positiveIntOr(
        env.PI_ANTIGRAVITY_GATEWAY_RECONNECT_MAX_MS ??
          savedGateway?.reconnectMaxMs ??
          bundledGateway?.reconnectMaxMs,
        GATEWAY_DEFAULT_RECONNECT_MAX_MS,
      ),
      resumeGraceMs: positiveIntOr(
        env.PI_ANTIGRAVITY_GATEWAY_RESUME_GRACE_MS ??
          savedGateway?.resumeGraceMs ??
          bundledGateway?.resumeGraceMs,
        GATEWAY_DEFAULT_RESUME_GRACE_MS,
      ),
      requestTimeoutMs: positiveIntOr(
        env.PI_ANTIGRAVITY_GATEWAY_REQUEST_TIMEOUT_MS ??
          savedGateway?.requestTimeoutMs ??
          bundledGateway?.requestTimeoutMs,
        GATEWAY_DEFAULT_REQUEST_TIMEOUT_MS,
      ),
    },
  };
}

export function isRemoteAgyTransport(env: NodeJS.ProcessEnv = process.env): boolean {
  return resolveAgyTransportMode(env) === "remote";
}

export function validateGatewayWsUrl(raw: string): string {
  let parsed: URL;
  try {
    parsed = new URL(raw.trim());
  } catch {
    throw new Error(`Invalid gateway URL "${raw}": expected ws:// or wss:// URL.`);
  }
  if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
    throw new Error(`Invalid gateway URL "${raw}": protocol must be ws: or wss:.`);
  }
  return parsed.toString();
}
