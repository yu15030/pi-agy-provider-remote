/**
 * Shared JSON protocol types for bidirectional WebSocket communication between
 * the Pi plugin (`remote` transport) and the server-side `agy-gateway`.
 *
 * A single WebSocket carries:
 * - RPC request/response (`req` / `res`) for turns, aux queries, and conv ops
 * - Monotonically sequenced turn stream events (`event`) with replay support
 * - Reverse Pi-tool callbacks (`bridge.call` / `bridge.result`) so tools run
 *   locally on each Windows device without SSH reverse port forwarding
 */

import type { JsonObject } from "@earendil-works/pi-ai";
import type { AcpAuthMethod, AcpQuotaSnapshot } from "./agy-acp-client.ts";
import type { AgyEffort, AgyPromptImage, AgyPromptMedia } from "./agy-client.ts";
import type { AgyLoginStatus } from "./agy-diagnostics.ts";
import type { AgyExecutionMode } from "./agy-profile.ts";
import type { BridgeCallResult, BridgeToolAnnotations } from "./bridge.ts";
import type { AgyMetadataResult } from "./conversation-metadata.ts";
import type { AgyModelInfo } from "./models.ts";
import type { AgyActivity, AgyTurnOutcome } from "./reducer.ts";
import type { AgyToolMode } from "./tool-mode.ts";
import type { AgyUsageReport } from "./usage.ts";

export type AgyGatewayMode = "optimized" | "baseline";
export type AgyRemoteAgentKind = "pi-tools" | "native" | "readonly" | "notools";

export interface GatewayBridgeToolEntry {
  name: string;
  description: string;
  inputSchema: unknown;
  annotations?: BridgeToolAnnotations;
  _meta?: { "antigravity/alwaysLoad": true };
}

export interface GatewaySyncToolsParams {
  serverName: string;
  revision: string;
  tools: GatewayBridgeToolEntry[];
}

export interface GatewaySyncToolsResult {
  accepted: boolean;
  revision: string;
  toolCount: number;
  changed: boolean;
}

export interface GatewayTurnStartParams {
  turnId: string;
  prompt: string;
  systemPromptRelay?: string;
  images?: AgyPromptImage[];
  media?: AgyPromptMedia[];
  conversationId?: string;
  model?: string;
  effort?: AgyEffort;
  mode?: AgyExecutionMode;
  toolMode?: AgyToolMode;
  readOnlyPermissions?: boolean;
  isolated?: boolean;
  agentKind?: AgyRemoteAgentKind;
  timeoutMs?: number;
  inactivityTimeoutMs?: number;
  toolInactivityTimeoutMs?: number;
  bridgeRevision?: string;
  toolSync?: GatewaySyncToolsParams;
}

export interface GatewayTurnStartResult {
  turnId: string;
  accepted: true;
  gatewayMode: AgyGatewayMode;
  workerPid?: number;
}

export interface GatewayTurnResumeParams {
  turnId: string;
  lastSeq: number;
}

export interface GatewayTurnResumeResult {
  turnId: string;
  found: boolean;
  active: boolean;
  replayedCount: number;
  truncated: boolean;
  oldestSeq?: number;
  latestSeq?: number;
  error?: string;
}

export interface GatewayWorkerHealth {
  profile: string;
  pid?: number;
  rssMb?: number;
  state: string;
  openSessions: number;
  activeTurns: number;
  spawnCount: number;
  submittedTurns: number;
  reusedTurns: number;
  recycleCount: number;
  lastRecycleReason?: string;
}

export interface GatewayHealthSnapshot {
  ok: true;
  gatewayMode: AgyGatewayMode;
  protocolVersion: number;
  uptimeMs: number;
  agyBinary: string;
  agyVersion?: string;
  agyLogin?: AgyLoginStatus;
  connectedClients: number;
  activeTurns: number;
  detachedTurns: number;
  maxWorkers: number;
  workerConcurrency: number;
  maxOpenSessions: number;
  workers: GatewayWorkerHealth[];
  hostMemTotalMb?: number;
  hostMemAvailableMb?: number;
  gatewayRssMb?: number;
  auxStats?: {
    modelsExecCount: number;
    modelsCacheHits: number;
    usageExecCount: number;
    usageCacheHits: number;
    agentsExecCount: number;
    agentsCacheHits: number;
    loginExecCount: number;
    loginCacheHits: number;
  };
  mcpProxyPort?: number;
  acpCapabilities?: {
    httpMcp?: boolean;
    autoReview?: boolean;
    sessionFork?: boolean;
    logout?: boolean;
    turnUsage?: boolean;
  };
  authMethods?: AcpAuthMethod[];
  timestamp: string;
}

export interface GatewayTurnTimings {
  acquireMs?: number;
  initMs?: number;
  sessionMs?: number;
  sessionMode?: "hot" | "resume" | "new";
  configureMs?: number;
  promptDispatchMs?: number;
  upstreamFirstThinkMs?: number;
  upstreamTtftMs?: number;
  upstreamTotalMs?: number;
}

export interface GatewayTurnMeta {
  stepCount?: number;
  contextTokens?: number;
  quota?: AcpQuotaSnapshot;
  discoveredModels?: AgyModelInfo[];
  workerPid?: number;
  workerRssMb?: number;
  gatewayMode?: AgyGatewayMode;
  timings?: GatewayTurnTimings;
}

export interface GatewayConvExistsResult {
  exists: boolean;
}

export interface GatewayConvStepsResult {
  steps?: number;
}

export interface GatewayConvTitleParams {
  conversationId: string;
  title: string;
}

export interface GatewayConvTitleResult {
  updated: boolean;
}

export interface GatewayConvDeleteParams {
  conversationId: string;
}

export interface GatewayConvDeleteResult {
  deleted: boolean;
}

export interface GatewayConvForkParams {
  conversationId: string;
  forkMessageId?: string;
}

export interface GatewayConvForkResult {
  conversationId?: string;
}

export interface GatewayAuxModelsParams {
  refresh?: boolean;
}

export interface GatewayAuxModelsResult {
  models: AgyModelInfo[];
  raw?: string;
  source: "live" | "cache" | "singleflight";
  fetchedAt: number;
}

export interface GatewayAuxUsageParams {
  refresh?: boolean;
}

export interface GatewayAuxUsageResult {
  report: AgyUsageReport;
  source: "live" | "cache" | "singleflight";
  fetchedAt: number;
}

export interface GatewayAuxAgentsParams {
  refresh?: boolean;
}

export interface GatewayAuxAgentsResult {
  agents: string[];
  source: "live" | "cache" | "singleflight";
  fetchedAt: number;
}

export interface GatewayAuxLoginStatusParams {
  refresh?: boolean;
}

export interface GatewayAuxLoginStatusResult {
  status?: AgyLoginStatus;
  source: "live" | "cache" | "singleflight";
  fetchedAt: number;
}

export interface GatewayRuntimeResetParams {
  conversationId?: string;
}

export interface GatewayRuntimeRecycleParams {
  cause?: string;
  force?: boolean;
}

export type GatewayRpcMethod =
  | "gateway.health"
  | "bridge.sync_tools"
  | "turn.start"
  | "turn.resume"
  | "aux.models"
  | "aux.usage"
  | "aux.agents"
  | "aux.login_status"
  | "conv.exists"
  | "conv.steps"
  | "conv.metadata"
  | "conv.title"
  | "conv.delete"
  | "conv.fork"
  | "runtime.recycle"
  | "runtime.reset";

export type GatewayRequestFrame = {
  type: "req";
  id: string;
  method: GatewayRpcMethod;
  params?: Record<string, unknown>;
};

export type GatewayResponseFrame = {
  type: "res";
  id: string;
  ok: true;
  result?: unknown;
} | {
  type: "res";
  id: string;
  ok: false;
  error: {
    code: string;
    message: string;
    stderr?: string;
    isStall?: boolean;
    silenceMs?: number;
    toolActive?: boolean;
    lastApiError?: string;
  };
};

export type GatewayEventKind = "conversation" | "activity" | "meta" | "done" | "error";

export interface GatewayTurnEventFrame {
  type: "event";
  turnId: string;
  seq: number;
  kind: GatewayEventKind;
  payload:
    | { conversationId: string }
    | { activity: AgyActivity }
    | { meta: GatewayTurnMeta }
    | { outcome: AgyTurnOutcome }
    | {
        message: string;
        stderr?: string;
        isStall?: boolean;
        silenceMs?: number;
        toolActive?: boolean;
        lastApiError?: string;
        isRpcError?: boolean;
        rpcMethod?: string;
        rpcCode?: number;
        rpcData?: unknown;
      };
}

export interface GatewayBridgeCallFrame {
  type: "bridge.call";
  turnId: string;
  seq: number;
  callId: string;
  name: string;
  args: JsonObject;
}

export interface GatewayBridgeResultFrame {
  type: "bridge.result";
  turnId: string;
  callId: string;
  result: BridgeCallResult;
}

export interface GatewayTurnCancelFrame {
  type: "turn.cancel";
  turnId: string;
}

export interface GatewayPingFrame {
  type: "ping";
  ts: number;
}

export interface GatewayPongFrame {
  type: "pong";
  ts: number;
}

export type GatewayClientFrame =
  | GatewayRequestFrame
  | GatewayBridgeResultFrame
  | GatewayTurnCancelFrame
  | GatewayPingFrame
  | GatewayPongFrame;

export type GatewayServerFrame =
  | GatewayResponseFrame
  | GatewayTurnEventFrame
  | GatewayBridgeCallFrame
  | GatewayPingFrame
  | GatewayPongFrame;

export type GatewayMetadataResponse = AgyMetadataResult;

export const GATEWAY_PROTOCOL_VERSION = 1;
export const GATEWAY_DEFAULT_HOST = "127.0.0.1";
export const GATEWAY_DEFAULT_PORT = 18765;
export const GATEWAY_DEFAULT_WS_PATH = "/ws";
export const GATEWAY_DEFAULT_URL = `ws://${GATEWAY_DEFAULT_HOST}:${GATEWAY_DEFAULT_PORT}${GATEWAY_DEFAULT_WS_PATH}`;
export const GATEWAY_DEFAULT_RECONNECT_MAX_MS = 10_000;
export const GATEWAY_DEFAULT_RESUME_GRACE_MS = 90_000;
export const GATEWAY_DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
