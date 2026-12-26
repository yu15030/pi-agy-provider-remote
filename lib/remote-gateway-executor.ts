/**
 * `AgyTurnExecutor` backed by a remote `agy-gateway` WebSocket connection.
 *
 * Exposes the same runtime semantics as `AgyAcpDriverSession` (native image
 * blocks, warm session reuse, cooperative cancel, ACP fork) without spawning
 * any local `agy` binary or touching local `~/.gemini`.
 */

import { randomUUID } from "node:crypto";
import { AgyAcpRpcError, type AcpQuotaSnapshot } from "./agy-acp-client.ts";
import { AgySpawnError, AgyStallError, type AgyTurnRequest } from "./agy-client.ts";
import type {
  AgyExecutorCloseReason,
  AgyExecutorSnapshot,
  AgyRecycleCause,
  AgyTurnExecutor,
} from "./agy-driver.ts";
import type {
  AgyRemoteAgentKind,
  GatewayBridgeCallFrame,
  GatewayConvForkResult,
  GatewayTurnEventFrame,
  GatewayTurnMeta,
  GatewayTurnStartResult,
  GatewayTurnTimings,
} from "./gateway-protocol.ts";
import type { AgyModelInfo } from "./models.ts";
import { newTurnOutcome, type AgyTurnOutcome } from "./reducer.ts";
import { RemoteGatewayClient } from "./remote-gateway-client.ts";

export interface RemoteExecutorMetaState {
  stepCount?: number;
  quota?: AcpQuotaSnapshot;
  discoveredModels?: AgyModelInfo[];
  workerPid?: number;
  workerRssMb?: number;
  gatewayMode?: string;
  timings?: GatewayTurnTimings;
}

export class RemoteAgyGatewayExecutor implements AgyTurnExecutor {
  readonly supportsNativeSystemPrompt = false;
  readonly supportsNativeImages = true;
  readonly #client: RemoteGatewayClient;
  readonly #onBridgeCall:
    | ((frame: GatewayBridgeCallFrame) => void)
    | undefined;
  readonly #metaByConversation = new Map<string, RemoteExecutorMetaState>();
  #activeTurnId: string | undefined;
  #lastConversationId: string | undefined;
  #lastMeta: RemoteExecutorMetaState = {};
  #submittedTurns = 0;
  #reusedTurns = 0;
  #state: "idle" | "running" | "dead" = "idle";
  #lifecycle: string[] = [];

  constructor(
    client: RemoteGatewayClient,
    options?: { onBridgeCall?: (frame: GatewayBridgeCallFrame) => void },
  ) {
    this.#client = client;
    this.#onBridgeCall = options?.onBridgeCall;
  }

  get client(): RemoteGatewayClient {
    return this.#client;
  }

  get lastTurnTimings(): GatewayTurnTimings | undefined {
    return this.#lastMeta.timings;
  }

  getConversationStepCount(conversationId: string | undefined): number | undefined {
    if (!conversationId) return this.#lastMeta.stepCount;
    return this.#metaByConversation.get(conversationId)?.stepCount;
  }

  async run(request: AgyTurnRequest): Promise<AgyTurnOutcome> {
    if (request.signal?.aborted) {
      const aborted = newTurnOutcome();
      aborted.status = "ERROR";
      aborted.error = "agy turn was aborted.";
      aborted.finished = true;
      return aborted;
    }

    const turnId = randomUUID();
    this.#activeTurnId = turnId;
    this.#state = "running";
    this.#lastMeta.timings = undefined;
    this.#submittedTurns += 1;
    if (request.conversationId && this.#lastConversationId === request.conversationId) {
      this.#reusedTurns += 1;
    }
    this.#log(`turn:start:${turnId.slice(0, 8)}`);

    const agentKind = resolveAgentKind(request.agent);

    return new Promise<AgyTurnOutcome>((resolve, reject) => {
      let settled = false;
      let abortHandler: (() => void) | undefined;
      let currentConversationId = request.conversationId;

      const finishResolve = (outcome: AgyTurnOutcome) => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(outcome);
      };
      const finishReject = (err: unknown) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(err);
      };

      const unsubscribe = this.#client.subscribeTurn({
        turnId,
        onEvent: (frame: GatewayTurnEventFrame) => {
          switch (frame.kind) {
            case "conversation": {
              const payload = frame.payload as { conversationId: string };
              currentConversationId = payload.conversationId;
              this.#lastConversationId = payload.conversationId;
              request.onConversation?.(payload.conversationId);
              break;
            }
            case "activity": {
              const payload = frame.payload as { activity: AgyTurnOutcome["activities"][number] };
              request.onProgress?.();
              request.onActivity?.(payload.activity);
              break;
            }
            case "meta": {
              const payload = frame.payload as { meta: GatewayTurnMeta };
              this.#lastMeta = { ...this.#lastMeta, ...payload.meta };
              if (currentConversationId) {
                const prev = this.#metaByConversation.get(currentConversationId) ?? {};
                this.#metaByConversation.set(currentConversationId, { ...prev, ...payload.meta });
              }
              break;
            }
            case "done": {
              const payload = frame.payload as { outcome: AgyTurnOutcome };
              if (payload.outcome.conversationId) {
                this.#lastConversationId = payload.outcome.conversationId;
              }
              this.#log(`turn:done:${turnId.slice(0, 8)}`);
              finishResolve(payload.outcome);
              break;
            }
            case "error": {
              const payload = frame.payload as {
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
              this.#log(`turn:error:${turnId.slice(0, 8)}`);
              if (payload.isStall) {
                finishReject(
                  new AgyStallError(
                    payload.silenceMs ?? 0,
                    Boolean(payload.toolActive),
                    payload.lastApiError,
                  ),
                );
                return;
              }
              if (payload.isRpcError && payload.rpcMethod && typeof payload.rpcCode === "number") {
                finishReject(
                  new AgyAcpRpcError(
                    payload.rpcMethod,
                    payload.rpcCode,
                    payload.message,
                    payload.rpcData,
                  ),
                );
                return;
              }
              finishReject(new AgySpawnError(payload.message, payload.stderr ?? ""));
              break;
            }
          }
        },
        ...(this.#onBridgeCall ? { onBridgeCall: this.#onBridgeCall } : {}),
      });

      const cleanup = () => {
        unsubscribe();
        if (abortHandler && request.signal) {
          request.signal.removeEventListener("abort", abortHandler);
        }
        if (this.#activeTurnId === turnId) this.#activeTurnId = undefined;
        if (this.#state !== "dead") this.#state = "idle";
      };

      if (request.signal) {
        abortHandler = () => {
          this.#client.cancelTurn(turnId);
          const aborted = newTurnOutcome();
          aborted.status = "ERROR";
          aborted.finishedReason = "interrupted";
          aborted.error = "agy turn was aborted.";
          aborted.finished = true;
          finishResolve(aborted);
        };
        request.signal.addEventListener("abort", abortHandler, { once: true });
      }

      const isolated = agentKind === "readonly" || agentKind === "notools";
      const toolSync = !isolated ? this.#client.consumePendingToolSync() : undefined;
      void this.#client
        .request<GatewayTurnStartResult>(
          "turn.start",
          {
            turnId,
            prompt: request.prompt,
            ...(request.systemPromptRelay ? { systemPromptRelay: request.systemPromptRelay } : {}),
            ...(request.images?.length ? { images: [...request.images] } : {}),
            ...(request.media?.length ? { media: [...request.media] } : {}),
            ...(request.conversationId ? { conversationId: request.conversationId } : {}),
            ...(request.model ? { model: request.model } : {}),
            ...(request.effort ? { effort: request.effort } : {}),
            ...(request.mode ? { mode: request.mode } : {}),
            ...(request.readOnlyPermissions ? { readOnlyPermissions: true } : {}),
            ...(isolated ? { isolated: true } : {}),
            agentKind,
            ...(request.timeoutMs ? { timeoutMs: request.timeoutMs } : {}),
            ...(request.inactivityTimeoutMs ? { inactivityTimeoutMs: request.inactivityTimeoutMs } : {}),
            ...(request.toolInactivityTimeoutMs ? { toolInactivityTimeoutMs: request.toolInactivityTimeoutMs } : {}),
            ...(toolSync ? { toolSync, bridgeRevision: toolSync.revision } : request.bridgeRevision ? { bridgeRevision: request.bridgeRevision } : {}),
          },
          { signal: request.signal },
        )
        .then((res) => {
          if (toolSync && res.accepted) {
            this.#client.markToolSyncAccepted(toolSync.revision);
          }
          if (res.workerPid) this.#lastMeta.workerPid = res.workerPid;
          if (res.gatewayMode) this.#lastMeta.gatewayMode = res.gatewayMode;
        })
        .catch((err) => {
          finishReject(err);
        });
    });
  }

  snapshot(): AgyExecutorSnapshot {
    const clientStats = this.#client.stats();
    return {
      mode: "acp",
      state: this.#state,
      pid: this.#lastMeta.workerPid,
      conversationId: this.#lastConversationId,
      lifecycle: [...this.#lifecycle],
      stats: {
        spawnCount: 0,
        submittedTurns: this.#submittedTurns,
        reusedTurns: this.#reusedTurns,
        recycleCount: 0,
        currentProcessTurns: this.#state === "running" ? 1 : 0,
        recycleReasons: {},
      },
      ...(this.#lastMeta.quota ? { acpQuota: { ...this.#lastMeta.quota } } : {}),
      ...(this.#lastMeta.discoveredModels?.length
        ? { discoveredModels: [...this.#lastMeta.discoveredModels] }
        : {}),
      config: {
        binary: `remote:${clientStats.url}`,
        binaryVersion: this.#lastMeta.gatewayMode,
      },
    };
  }

  async forkSession(options: {
    conversationId: string;
    cwd: string;
    forkMessageId?: string;
    signal?: AbortSignal;
  }): Promise<string | undefined> {
    try {
      const res = await this.#client.request<GatewayConvForkResult>(
        "conv.fork",
        {
          conversationId: options.conversationId,
          ...(options.forkMessageId ? { forkMessageId: options.forkMessageId } : {}),
        },
        { signal: options.signal },
      );
      return res.conversationId;
    } catch {
      return undefined;
    }
  }

  async close(reason: AgyExecutorCloseReason, cause?: AgyRecycleCause): Promise<void> {
    this.#log(`close:${reason}${cause ? `:${cause}` : ""}`);
    if (this.#activeTurnId) {
      this.#client.cancelTurn(this.#activeTurnId);
      this.#activeTurnId = undefined;
    }
    if (reason === "recycle" && (cause === "reset" || cause === "conversation-reset" || cause === "session-tree")) {
      await this.#client
        .request("runtime.reset", {
          ...(this.#lastConversationId ? { conversationId: this.#lastConversationId } : {}),
        })
        .catch(() => {});
      this.#lastConversationId = undefined;
    }
    this.#state = reason === "shutdown" ? "dead" : "idle";
  }

  #log(entry: string): void {
    this.#lifecycle.push(`${new Date().toISOString()} ${entry}`);
    if (this.#lifecycle.length > 24) this.#lifecycle.shift();
  }
}

function resolveAgentKind(agent: string | undefined): AgyRemoteAgentKind {
  if (agent === "pi-agy-notools") return "notools";
  if (agent === "pi-agy-readonly") return "readonly";
  if (agent === "pi-tools-remote" || agent?.startsWith("pi-tools")) return "pi-tools";
  return "native";
}
