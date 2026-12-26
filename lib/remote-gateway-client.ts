/**
 * Bidirectional WebSocket client for `agy-gateway`.
 *
 * Manages a single persistent WebSocket per Pi process with:
 * - Bearer Token auth + stable `x-agy-client-id` device header
 * - Automatic exponential-backoff reconnect with jitter
 * - Heartbeat ping/pong and RTT tracking
 * - Automatic `bridge.sync_tools` re-sync on reconnect
 * - Automatic `turn.resume({ turnId, lastSeq })` replay for active turns
 * - Idempotent retry buffer for completed `bridge.result` frames sent during
 *   a transient disconnect
 */

import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { WebSocket } from "ws";
import type { JsonObject } from "@earendil-works/pi-ai";
import type { BridgeCallResult } from "./bridge.ts";
import type {
  GatewayBridgeCallFrame,
  GatewayBridgeToolEntry,
  GatewayClientFrame,
  GatewayRpcMethod,
  GatewayServerFrame,
  GatewaySyncToolsParams,
  GatewaySyncToolsResult,
  GatewayTurnEventFrame,
  GatewayTurnResumeResult,
} from "./gateway-protocol.ts";
import { makeScopedGatewayClientId, type AgyGatewayConfig } from "./transport.ts";

interface PendingRequest {
  method: string;
  resolve: (value: unknown) => void;
  reject: (err: Error) => void;
  timer?: NodeJS.Timeout;
}

interface TurnSubscription {
  turnId: string;
  lastSeq: number;
  onEvent: (frame: GatewayTurnEventFrame) => void;
  onBridgeCall: (frame: GatewayBridgeCallFrame) => void;
  onDisconnectState?: (connected: boolean) => void;
  settled: boolean;
}

export interface RemoteGatewayClientStats {
  connected: boolean;
  url: string;
  activeUrl: string;
  clientId: string;
  rttMs?: number;
  reconnectCount: number;
  lastError?: string;
}

export type ExternalBridgeCallHandler = (call: {
  id: string;
  name: string;
  args: JsonObject;
  turnId: string;
}) => Promise<BridgeCallResult>;

export class RemoteGatewayClient {
  #config: AgyGatewayConfig;
  #activeUrl: string;
  #ws: WebSocket | undefined;
  #connectPromise: Promise<void> | undefined;
  #closed = false;
  #reconnectTimer: NodeJS.Timeout | undefined;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #reconnectAttempt = 0;
  #reconnectCount = 0;
  #rttMs: number | undefined;
  #lastError: string | undefined;
  #pending = new Map<string, PendingRequest>();
  #turns = new Map<string, TurnSubscription>();
  #bridgeHandler: ExternalBridgeCallHandler | undefined;
  #lastToolSync: { serverName: string; revision: string; tools: GatewayBridgeToolEntry[] } | undefined;
  #syncedRevision: string | undefined;
  #seenCallIds = new Map<string, number>();
  #pendingResults = new Map<string, { turnId: string; callId: string; result: BridgeCallResult; sentAt: number }>();

  constructor(config: AgyGatewayConfig) {
    this.#config = { ...config };
    this.#activeUrl = config.url;
  }

  get url(): string {
    return this.#config.url;
  }

  get activeUrl(): string {
    return this.#activeUrl;
  }

  get clientId(): string {
    return this.#config.clientId;
  }

  get connected(): boolean {
    return this.#ws?.readyState === WebSocket.OPEN;
  }

  stats(): RemoteGatewayClientStats {
    return {
      connected: this.connected,
      url: this.#config.url,
      activeUrl: this.#activeUrl,
      clientId: this.#config.clientId,
      ...(this.#rttMs !== undefined ? { rttMs: this.#rttMs } : {}),
      reconnectCount: this.#reconnectCount,
      ...(this.#lastError ? { lastError: this.#lastError } : {}),
    };
  }

  updateConfig(next: AgyGatewayConfig): void {
    const changed =
      next.url !== this.#config.url ||
      next.fallbackUrl !== this.#config.fallbackUrl ||
      next.token !== this.#config.token ||
      next.clientId !== this.#config.clientId ||
      next.caFile !== this.#config.caFile ||
      next.caPem !== this.#config.caPem;
    this.#config = { ...next };
    if (changed) {
      this.#activeUrl = next.url;
      this.#lastToolSync = undefined;
      this.#syncedRevision = undefined;
      if (this.#ws) {
        try {
          this.#ws.close(1000, "Config changed");
        } catch {}
      }
    }
  }

  setBridgeCallHandler(handler: ExternalBridgeCallHandler): void {
    this.#bridgeHandler = handler;
  }

  async ensureConnected(signal?: AbortSignal): Promise<void> {
    if (this.#closed) throw new Error("Remote gateway client is closed.");
    if (this.#ws?.readyState === WebSocket.OPEN) return;
    if (signal?.aborted) throw new Error("Aborted before connecting to agy-gateway.");

    if (!this.#connectPromise) {
      this.#connectPromise = this.#openSocket().finally(() => {
        this.#connectPromise = undefined;
      });
    }
    if (!signal) return this.#connectPromise;
    return new Promise<void>((resolve, reject) => {
      const onAbort = () => reject(new Error("Aborted while connecting to agy-gateway."));
      signal.addEventListener("abort", onAbort, { once: true });
      this.#connectPromise!.then(
        () => {
          signal.removeEventListener("abort", onAbort);
          resolve();
        },
        (err) => {
          signal.removeEventListener("abort", onAbort);
          reject(err);
        },
      );
    });
  }

  async request<T = unknown>(
    method: GatewayRpcMethod,
    params?: Record<string, unknown>,
    options?: { timeoutMs?: number; signal?: AbortSignal },
  ): Promise<T> {
    await this.ensureConnected(options?.signal);
    const id = randomUUID();
    const timeoutMs = options?.timeoutMs ?? this.#config.requestTimeoutMs;
    const frame: GatewayClientFrame = {
      type: "req",
      id,
      method,
      ...(params ? { params } : {}),
    };

    return new Promise<T>((resolve, reject) => {
      let onAbort: (() => void) | undefined;
      const cleanup = () => {
        if (onAbort && options?.signal) {
          options.signal.removeEventListener("abort", onAbort);
        }
      };
      const pending: PendingRequest = {
        method,
        resolve: (val) => {
          cleanup();
          resolve(val as T);
        },
        reject: (err) => {
          cleanup();
          reject(err);
        },
      };
      if (timeoutMs > 0) {
        pending.timer = setTimeout(() => {
          this.#pending.delete(id);
          cleanup();
          reject(new Error(`agy-gateway RPC "${method}" timed out after ${timeoutMs}ms.`));
        }, timeoutMs);
        pending.timer.unref?.();
      }
      if (options?.signal) {
        onAbort = () => {
          const entry = this.#pending.get(id);
          if (!entry) return;
          if (entry.timer) clearTimeout(entry.timer);
          this.#pending.delete(id);
          reject(new Error(`agy-gateway RPC "${method}" was aborted.`));
        };
        if (options.signal.aborted) {
          onAbort();
          return;
        }
        options.signal.addEventListener("abort", onAbort, { once: true });
      }
      this.#pending.set(id, pending);
      if (!this.#sendRaw(frame)) {
        if (pending.timer) clearTimeout(pending.timer);
        this.#pending.delete(id);
        cleanup();
        reject(new Error(`agy-gateway WebSocket is not open for "${method}".`));
      }
    });
  }

  /**
   * Update the desired tool catalog locally without blocking on a network RTT.
   * Returns true when the server has not yet acknowledged this revision.
   */
  setToolCatalog(
    serverName: string,
    revision: string,
    tools: GatewayBridgeToolEntry[],
  ): boolean {
    this.#lastToolSync = { serverName, revision, tools: [...tools] };
    return this.#syncedRevision !== revision;
  }

  /** Return unsynced tool catalog to piggyback inline on `turn.start`. */
  consumePendingToolSync(): GatewaySyncToolsParams | undefined {
    if (!this.#lastToolSync) return undefined;
    if (this.#syncedRevision === this.#lastToolSync.revision) return undefined;
    return {
      serverName: this.#lastToolSync.serverName,
      revision: this.#lastToolSync.revision,
      tools: [...this.#lastToolSync.tools],
    };
  }

  /** Mark a tool catalog revision as acknowledged by the gateway. */
  markToolSyncAccepted(revision: string): void {
    if (this.#lastToolSync?.revision === revision) {
      this.#syncedRevision = revision;
    }
  }

  async syncTools(
    serverName: string,
    revision: string,
    tools: GatewayBridgeToolEntry[],
    signal?: AbortSignal,
  ): Promise<GatewaySyncToolsResult> {
    this.#lastToolSync = { serverName, revision, tools: [...tools] };
    const result = await this.request<GatewaySyncToolsResult>(
      "bridge.sync_tools",
      { serverName, revision, tools },
      { signal },
    );
    if (this.#lastToolSync?.revision === revision && result.accepted) {
      this.#syncedRevision = revision;
    }
    return result;
  }

  get lastSyncedRevision(): string | undefined {
    return this.#syncedRevision;
  }

  subscribeTurn(sub: {
    turnId: string;
    onEvent: (frame: GatewayTurnEventFrame) => void;
    onBridgeCall?: (frame: GatewayBridgeCallFrame) => void;
    onDisconnectState?: (connected: boolean) => void;
  }): () => void {
    const entry: TurnSubscription = {
      turnId: sub.turnId,
      lastSeq: 0,
      onEvent: sub.onEvent,
      onBridgeCall: sub.onBridgeCall ?? ((frame) => this.#dispatchBridgeCall(frame)),
      onDisconnectState: sub.onDisconnectState,
      settled: false,
    };
    this.#turns.set(sub.turnId, entry);
    return () => {
      entry.settled = true;
      if (this.#turns.get(sub.turnId) === entry) {
        this.#turns.delete(sub.turnId);
      }
    };
  }

  cancelTurn(turnId: string): void {
    this.#sendRaw({ type: "turn.cancel", turnId });
  }

  sendBridgeResult(turnId: string, callId: string, result: BridgeCallResult): void {
    this.#pendingResults.set(callId, { turnId, callId, result, sentAt: Date.now() });
    this.#pruneCaches();
    this.#sendRaw({
      type: "bridge.result",
      turnId,
      callId,
      result,
    });
  }

  /** Test/diagnostic helper to simulate or force a socket drop without disabling auto-reconnect. */
  forceDisconnect(): void {
    if (this.#ws) {
      try {
        this.#ws.terminate();
      } catch {}
    }
  }

  close(): void {
    this.#closed = true;
    if (this.#reconnectTimer) {
      clearTimeout(this.#reconnectTimer);
      this.#reconnectTimer = undefined;
    }
    if (this.#heartbeatTimer) {
      clearInterval(this.#heartbeatTimer);
      this.#heartbeatTimer = undefined;
    }
    for (const pending of this.#pending.values()) {
      if (pending.timer) clearTimeout(pending.timer);
      pending.reject(new Error("Remote gateway client closed."));
    }
    this.#pending.clear();
    this.#turns.clear();
    if (this.#ws) {
      try {
        this.#ws.close(1000, "Client closing");
      } catch {}
      this.#ws = undefined;
    }
  }

  #resolveTlsCa(): string | undefined {
    if (this.#config.caPem) {
      return this.#config.caPem;
    }
    if (this.#config.caFile) {
      try {
        return readFileSync(this.#config.caFile, "utf8");
      } catch (err) {
        throw new Error(
          `Failed to read agy-gateway CA file "${this.#config.caFile}": ${err instanceof Error ? err.message : String(err)}`,
        );
      }
    }
    return undefined;
  }

  async #openSocket(): Promise<void> {
    if (!this.#config.token) {
      throw new Error(
        "agy-gateway token is not configured. Set PI_ANTIGRAVITY_GATEWAY_TOKEN or antigravity.gateway.token in ~/.pi/agent/settings.json.",
      );
    }
    const fallbackUrl =
      this.#config.fallbackUrl && this.#config.fallbackUrl !== this.#config.url
        ? this.#config.fallbackUrl
        : undefined;
    try {
      await this.#openSingleSocket(this.#config.url, {
        useCustomCa: true,
        handshakeTimeoutMs: fallbackUrl ? 4_000 : 10_000,
      });
    } catch (primaryErr) {
      if (!fallbackUrl || this.#closed) {
        throw primaryErr;
      }
      // Fallback uses system CA (e.g. Cloudflare TLS) rather than the primary self-signed IP cert.
      try {
        await this.#openSingleSocket(fallbackUrl, {
          useCustomCa: false,
          handshakeTimeoutMs: 10_000,
        });
      } catch (fallbackErr) {
        const pMsg = primaryErr instanceof Error ? primaryErr.message : String(primaryErr);
        const fMsg = fallbackErr instanceof Error ? fallbackErr.message : String(fallbackErr);
        const combined = new Error(`Primary gateway failed (${pMsg}); fallback failed (${fMsg})`);
        this.#lastError = combined.message;
        throw combined;
      }
    }
  }

  #openSingleSocket(
    targetUrl: string,
    options: { useCustomCa: boolean; handshakeTimeoutMs: number },
  ): Promise<void> {
    let ca: string | undefined;
    if (options.useCustomCa) {
      try {
        ca = this.#resolveTlsCa();
      } catch (err) {
        return Promise.reject(err instanceof Error ? err : new Error(String(err)));
      }
    }
    return new Promise<void>((resolve, reject) => {
      let settled = false;
      let opened = false;
      const ws = new WebSocket(targetUrl, {
        headers: {
          Authorization: `Bearer ${this.#config.token}`,
          "x-agy-client-id": this.#config.clientId,
        },
        handshakeTimeout: options.handshakeTimeoutMs,
        ...(ca ? { ca, rejectUnauthorized: true } : {}),
      });

      const finishResolve = () => {
        if (settled) return;
        settled = true;
        resolve();
      };
      const finishReject = (err: Error) => {
        if (settled) return;
        settled = true;
        reject(err);
      };

      ws.on("open", () => {
        if (this.#closed) {
          try {
            ws.close(1000, "Client closing");
          } catch {}
          finishReject(new Error("Remote gateway client is closed."));
          return;
        }
        opened = true;
        this.#ws = ws;
        this.#activeUrl = targetUrl;
        const isReconnect = this.#reconnectCount > 0 || this.#reconnectAttempt > 0;
        this.#reconnectAttempt = 0;
        this.#lastError = undefined;
        if (isReconnect) this.#reconnectCount += 1;
        this.#startHeartbeat();
        void this.#onConnected(isReconnect);
        finishResolve();
      });

      ws.on("message", (raw) => {
        if (!opened || this.#ws !== ws) return;
        let frame: GatewayServerFrame;
        try {
          frame = JSON.parse(raw.toString("utf8")) as GatewayServerFrame;
        } catch {
          return;
        }
        this.#handleServerFrame(frame);
      });

      ws.on("error", (err) => {
        const errorObj = err instanceof Error ? err : new Error(String(err));
        this.#lastError = errorObj.message;
        if (!opened) {
          finishReject(errorObj);
        }
      });

      ws.on("close", (code, reasonBuf) => {
        const reason = reasonBuf?.toString("utf8") || `code=${code}`;
        if (!opened) {
          finishReject(new Error(`agy-gateway connection failed (${reason})`));
          return;
        }
        if (this.#ws !== ws) return;
        this.#ws = undefined;
        this.#syncedRevision = undefined;
        this.#stopHeartbeat();
        this.#rejectPendingOnDisconnect(new Error(`agy-gateway disconnected (${reason})`));
        for (const sub of this.#turns.values()) {
          sub.onDisconnectState?.(false);
        }
        if (!this.#closed && this.#turns.size > 0) {
          this.#scheduleReconnect();
        }
      });
    });
  }

  async #onConnected(isReconnect: boolean): Promise<void> {
    if (this.#lastToolSync) {
      const syncing = this.#lastToolSync;
      await this.request<GatewaySyncToolsResult>("bridge.sync_tools", {
        serverName: syncing.serverName,
        revision: syncing.revision,
        tools: syncing.tools,
      })
        .then((res) => {
          if (res.accepted && this.#lastToolSync?.revision === syncing.revision) {
            this.#syncedRevision = syncing.revision;
          }
        })
        .catch(() => {});
    }
    if (!isReconnect) return;

    // Resend any completed bridge results first so waiting remote MCP proxies resolve immediately.
    for (const entry of this.#pendingResults.values()) {
      if (this.#turns.has(entry.turnId)) {
        this.#sendRaw({
          type: "bridge.result",
          turnId: entry.turnId,
          callId: entry.callId,
          result: entry.result,
        });
      }
    }

    for (const sub of [...this.#turns.values()]) {
      if (sub.settled) continue;
      sub.onDisconnectState?.(true);
      try {
        const resumed = await this.request<GatewayTurnResumeResult>("turn.resume", {
          turnId: sub.turnId,
          lastSeq: sub.lastSeq,
        });
        if (!resumed.found && !sub.settled) {
          sub.onEvent({
            type: "event",
            turnId: sub.turnId,
            seq: sub.lastSeq + 1,
            kind: "error",
            payload: {
              message: resumed.error ?? "agy-gateway lost the active turn during reconnect.",
            },
          });
        }
      } catch (err) {
        if (!sub.settled) {
          sub.onEvent({
            type: "event",
            turnId: sub.turnId,
            seq: sub.lastSeq + 1,
            kind: "error",
            payload: {
              message: `Failed to resume turn after reconnect: ${err instanceof Error ? err.message : String(err)}`,
            },
          });
        }
      }
    }
  }

  #handleServerFrame(frame: GatewayServerFrame): void {
    if (!frame || typeof frame !== "object") return;
    switch (frame.type) {
      case "res": {
        const pending = this.#pending.get(frame.id);
        if (!pending) return;
        this.#pending.delete(frame.id);
        if (pending.timer) clearTimeout(pending.timer);
        if (frame.ok) {
          pending.resolve(frame.result);
        } else {
          pending.reject(new Error(frame.error?.message || `RPC ${pending.method} failed`));
        }
        break;
      }
      case "event": {
        const sub = this.#turns.get(frame.turnId);
        if (!sub || sub.settled) return;
        if (frame.seq <= sub.lastSeq) return;
        sub.lastSeq = frame.seq;
        sub.onEvent(frame);
        break;
      }
      case "bridge.call": {
        const sub = this.#turns.get(frame.turnId);
        if (sub && !sub.settled) {
          if (frame.seq <= sub.lastSeq) return;
          sub.lastSeq = frame.seq;
          sub.onBridgeCall(frame);
        } else {
          this.#dispatchBridgeCall(frame);
        }
        break;
      }
      case "pong": {
        if (typeof frame.ts === "number") {
          this.#rttMs = Math.max(0, Date.now() - frame.ts);
        }
        break;
      }
      case "ping": {
        this.#sendRaw({ type: "pong", ts: frame.ts });
        break;
      }
    }
  }

  #dispatchBridgeCall(frame: GatewayBridgeCallFrame): void {
    // Deduplicate replayed bridge calls across reconnects.
    if (this.#seenCallIds.has(frame.callId)) {
      const cached = this.#pendingResults.get(frame.callId);
      if (cached) {
        this.#sendRaw({
          type: "bridge.result",
          turnId: cached.turnId,
          callId: cached.callId,
          result: cached.result,
        });
      }
      return;
    }
    this.#seenCallIds.set(frame.callId, Date.now());
    this.#pruneCaches();

    const handler = this.#bridgeHandler;
    if (!handler) {
      this.sendBridgeResult(frame.turnId, frame.callId, {
        content: "remote client has no bridge handler registered for tool calls.",
        isError: true,
      });
      return;
    }
    void handler({
      id: frame.callId,
      name: frame.name,
      args: frame.args,
      turnId: frame.turnId,
    }).then(
      (result) => this.sendBridgeResult(frame.turnId, frame.callId, result),
      (err) =>
        this.sendBridgeResult(frame.turnId, frame.callId, {
          content: err instanceof Error ? err.message : String(err),
          isError: true,
        }),
    );
  }

  #sendRaw(frame: GatewayClientFrame): boolean {
    if (!this.#ws || this.#ws.readyState !== WebSocket.OPEN) return false;
    try {
      this.#ws.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  }

  #rejectPendingOnDisconnect(err: Error): void {
    for (const [id, pending] of this.#pending) {
      if (pending.timer) clearTimeout(pending.timer);
      this.#pending.delete(id);
      pending.reject(err);
    }
  }

  #scheduleReconnect(): void {
    if (this.#closed || this.#reconnectTimer) return;
    const base = Math.min(this.#config.reconnectMaxMs, 500 * 2 ** this.#reconnectAttempt);
    this.#reconnectAttempt += 1;
    const delay = Math.round(base * (0.8 + Math.random() * 0.4));
    this.#reconnectTimer = setTimeout(() => {
      this.#reconnectTimer = undefined;
      if (this.#closed || this.connected) return;
      void this.ensureConnected().catch(() => {
        if (!this.#closed && this.#turns.size > 0) {
          this.#scheduleReconnect();
        }
      });
    }, delay);
    this.#reconnectTimer.unref?.();
  }

  #startHeartbeat(): void {
    this.#stopHeartbeat();
    this.#heartbeatTimer = setInterval(() => {
      if (!this.connected) return;
      this.#sendRaw({ type: "ping", ts: Date.now() });
    }, 15_000);
    this.#heartbeatTimer.unref?.();
  }

  #stopHeartbeat(): void {
    if (this.#heartbeatTimer) {
      clearInterval(this.#heartbeatTimer);
      this.#heartbeatTimer = undefined;
    }
  }

  #pruneCaches(): void {
    const cutoff = Date.now() - 120_000;
    for (const [callId, ts] of this.#seenCallIds) {
      if (ts < cutoff) this.#seenCallIds.delete(callId);
    }
    for (const [callId, entry] of this.#pendingResults) {
      if (entry.sentAt < cutoff) this.#pendingResults.delete(callId);
    }
  }
}

const SHARED_CLIENTS = new Map<string, RemoteGatewayClient>();
const PROCESS_SHARED_SUFFIX = `-sh${process.pid}-${randomUUID().slice(0, 4)}`;

/**
 * Create an isolated client instance for one extension instance / Pi window /
 * pi-web session / subagent so concurrent sessions never supersede each other
 * or overwrite each other's local tool-callback handler.
 */
export function createScopedRemoteGatewayClient(config: AgyGatewayConfig): RemoteGatewayClient {
  return new RemoteGatewayClient({
    ...config,
    clientId: makeScopedGatewayClientId(config.clientId),
  });
}

export function getSharedRemoteGatewayClient(config: AgyGatewayConfig): RemoteGatewayClient {
  const key = `${config.url}\0${config.clientId}`;
  const existing = SHARED_CLIENTS.get(key);
  if (existing) {
    existing.updateConfig({ ...config, clientId: existing.clientId });
    return existing;
  }
  const client = new RemoteGatewayClient({
    ...config,
    clientId: `${config.clientId}${PROCESS_SHARED_SUFFIX}`.slice(0, 128),
  });
  SHARED_CLIENTS.set(key, client);
  return client;
}

export function closeAllSharedRemoteGatewayClients(): void {
  for (const client of SHARED_CLIENTS.values()) {
    client.close();
  }
  SHARED_CLIENTS.clear();
}
