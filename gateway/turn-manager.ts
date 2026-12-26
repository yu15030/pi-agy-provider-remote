/**
 * Gateway turn lifecycle, server-side SQLite thought/step/usage polling,
 * thinking delta coalescing, and per-client disconnect/resume replay buffers.
 */

import type { JsonObject } from "@earendil-works/pi-ai";
import {
  ACP_INVALID_PARAMS_CODE,
  AcpTurnNormalizer,
  AgyAcpRpcError,
  acpEmptyTurnApiFailure,
  acpUsageToAgyUsage,
  detectAcpPlainTextQuotaExhaustion,
  extractAcpQuotaSnapshot,
  formatAcpStopError,
  normalizeAcpTurnUsageForStepCount,
  type AcpPromptBlock,
  type AcpQuotaSnapshot,
} from "../lib/agy-acp-client.ts";
import { AgyStallError } from "../lib/agy-client.ts";
import { AgyThoughtTracker } from "../lib/agy-thoughts.ts";
import {
  deleteDisposableAgyConversation,
  readAgyConversationStepCount,
} from "../lib/conversation-metadata.ts";
import type { AgyFinishedReason } from "../lib/events.ts";
import type {
  AgyRemoteAgentKind,
  GatewayBridgeCallFrame,
  GatewayServerFrame,
  GatewayTurnEventFrame,
  GatewayTurnMeta,
  GatewayTurnResumeResult,
  GatewayTurnStartParams,
  GatewayTurnTimings,
} from "../lib/gateway-protocol.ts";
import { neutralizeAgyInterceptedSlashCommands } from "../lib/prompt.ts";
import { newTurnOutcome, type AgyActivity } from "../lib/reducer.ts";
import type { AcpWorkerPool } from "./acp-pool.ts";
import type { GatewayConfig } from "./config.ts";
import type { RemoteMcpProxy } from "./remote-mcp-proxy.ts";

const ACP_CANCEL_IN_PROGRESS_RETRY_DELAYS_MS = [
  150, 200, 300, 400, 500, 750, 1000, 1200,
] as const;

function isAcpSessionCancellingError(err: unknown): boolean {
  return (
    err instanceof AgyAcpRpcError &&
    err.code === -32603 &&
    /running prompt is being cancelled|wait for it to finish/i.test(err.message)
  );
}

function waitWithAbortAndInterrupt(
  delayMs: number,
  signal: AbortSignal,
  interrupted: Promise<never>,
): Promise<void> {
  if (signal.aborted) {
    return Promise.reject(new Error("agy turn was aborted."));
  }
  return Promise.race([
    new Promise<void>((resolve, reject) => {
      const onAbort = () => {
        clearTimeout(timer);
        reject(new Error("agy turn was aborted."));
      };
      const timer = setTimeout(() => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      }, delayMs);
      timer.unref?.();
      signal.addEventListener("abort", onAbort, { once: true });
    }),
    interrupted,
  ]);
}

export type BufferedTurnFrame = GatewayTurnEventFrame | GatewayBridgeCallFrame;

interface ManagedTurn {
  turnId: string;
  clientId: string;
  agentKind: AgyRemoteAgentKind;
  isolated: boolean;
  sessionId?: string;
  abortController: AbortController;
  cancelFn?: () => void;
  active: boolean;
  finished: boolean;
  detached: boolean;
  graceTimer?: NodeJS.Timeout;
  retentionTimer?: NodeJS.Timeout;
  nextSeq: number;
  buffer: Array<{ seq: number; bytes: number; frame: BufferedTurnFrame }>;
  bufferBytes: number;
  truncated: boolean;
  pendingThinkDelta: string;
  pendingThinkStepId?: number;
  thinkFlushTimer?: NodeJS.Timeout;
  emittedFirstThink: boolean;
  tFirstThink?: number;
  tFirstText?: number;
  lastEmittedStepCount?: number;
  lastQuota?: AcpQuotaSnapshot;
  workerPid?: number;
  thoughtTracker?: AgyThoughtTracker;
  thoughtPollTimer?: NodeJS.Timeout;
  resolvedCallIds: Set<string>;
}

export class GatewayTurnManager {
  readonly #pool: AcpWorkerPool;
  readonly #mcpProxy: RemoteMcpProxy;
  readonly #config: GatewayConfig;
  readonly #sendToClient: (clientId: string, frame: GatewayServerFrame) => boolean;
  readonly #turns = new Map<string, ManagedTurn>();
  readonly #activeTurnByClient = new Map<string, string>();
  readonly #sessionLocks = new Map<string, Promise<void>>();

  constructor(options: {
    pool: AcpWorkerPool;
    mcpProxy: RemoteMcpProxy;
    config: GatewayConfig;
    sendToClient: (clientId: string, frame: GatewayServerFrame) => boolean;
  }) {
    this.#pool = options.pool;
    this.#mcpProxy = options.mcpProxy;
    this.#config = options.config;
    this.#sendToClient = options.sendToClient;

    this.#mcpProxy.setDispatcher(({ clientId, callId, name, args }) => {
      const turnId = this.#activeTurnByClient.get(clientId);
      const turn = turnId ? this.#turns.get(turnId) : undefined;
      if (!turn || !turn.active || turn.finished) {
        return {
          accepted: false,
          error: "agy-gateway: no active turn for this client to route the tool call.",
        };
      }
      this.#flushThinking(turn);
      this.#emitBridgeCall(turn, callId, name, args);
      return { accepted: true, turnId: turn.turnId };
    });
  }

  get activeCount(): number {
    let count = 0;
    for (const turn of this.#turns.values()) {
      if (turn.active && !turn.finished) count += 1;
    }
    return count;
  }

  get detachedCount(): number {
    let count = 0;
    for (const turn of this.#turns.values()) {
      if (turn.active && turn.detached && !turn.finished) count += 1;
    }
    return count;
  }

  startTurn(clientId: string, params: GatewayTurnStartParams): { workerPid?: number } {
    if (this.#turns.has(params.turnId)) {
      throw new Error(`Turn "${params.turnId}" already exists.`);
    }
    if (!params.isolated && params.conversationId) {
      for (const existing of this.#turns.values()) {
        if (
          existing.clientId === clientId &&
          existing.sessionId === params.conversationId &&
          !existing.finished &&
          !existing.abortController.signal.aborted
        ) {
          this.cancelTurn(clientId, existing.turnId);
        }
      }
    }
    const agentKind: AgyRemoteAgentKind =
      params.agentKind ??
      (params.readOnlyPermissions
        ? params.isolated
          ? "notools"
          : "readonly"
        : params.toolMode === "native"
          ? "native"
          : "pi-tools");

    const turn: ManagedTurn = {
      turnId: params.turnId,
      clientId,
      agentKind,
      isolated: Boolean(params.isolated),
      sessionId: params.conversationId,
      abortController: new AbortController(),
      active: true,
      finished: false,
      detached: false,
      nextSeq: 1,
      buffer: [],
      bufferBytes: 0,
      truncated: false,
      pendingThinkDelta: "",
      emittedFirstThink: false,
      resolvedCallIds: new Set(),
    };
    this.#turns.set(turn.turnId, turn);
    if (!turn.isolated) {
      this.#activeTurnByClient.set(clientId, turn.turnId);
    }

    void this.#executeTurn(turn, params);
    return { workerPid: this.#pool.getWorker(agentKind).pid };
  }

  cancelTurn(clientId: string, turnId: string): boolean {
    const turn = this.#turns.get(turnId);
    if (!turn || turn.clientId !== clientId || turn.finished) return false;
    turn.abortController.abort();
    turn.cancelFn?.();
    this.#mcpProxy.cancelTurnCalls(turnId, "agy-gateway: turn was cancelled.");
    return true;
  }

  resumeTurn(clientId: string, turnId: string, lastSeq: number): GatewayTurnResumeResult {
    const turn = this.#turns.get(turnId);
    if (!turn || turn.clientId !== clientId) {
      return {
        turnId,
        found: false,
        active: false,
        replayedCount: 0,
        truncated: false,
        error: "Turn not found or belongs to a different client.",
      };
    }

    if (turn.graceTimer) {
      clearTimeout(turn.graceTimer);
      turn.graceTimer = undefined;
    }
    turn.detached = false;

    const safeLastSeq = Number.isFinite(lastSeq) && lastSeq >= 0 ? Math.floor(lastSeq) : 0;
    const toReplay = turn.buffer.filter((entry) => entry.seq > safeLastSeq);
    const pendingCallIds = new Set(this.#mcpProxy.getPendingCallIdsForTurn(turnId));
    let replayedCount = 0;

    for (const entry of toReplay) {
      // Skip already-resolved bridge calls when replaying.
      if (
        entry.frame.type === "bridge.call" &&
        (turn.resolvedCallIds.has(entry.frame.callId) || !pendingCallIds.has(entry.frame.callId))
      ) {
        continue;
      }
      this.#sendToClient(clientId, entry.frame);
      replayedCount += 1;
    }

    return {
      turnId,
      found: true,
      active: turn.active && !turn.finished,
      replayedCount,
      truncated: turn.truncated && safeLastSeq < (turn.buffer[0]?.seq ?? 0) - 1,
      oldestSeq: turn.buffer[0]?.seq,
      latestSeq: turn.nextSeq - 1,
    };
  }

  handleBridgeResult(
    clientId: string,
    turnId: string,
    callId: string,
    result: { content: string | Array<{ type: "text"; text: string } | { type: "image"; data: string; mimeType: string }>; isError: boolean },
  ): boolean {
    const turn = this.#turns.get(turnId);
    if (turn && turn.clientId !== clientId) return false;
    if (turn) turn.resolvedCallIds.add(callId);
    return this.#mcpProxy.resolveCall(callId, result, clientId);
  }

  onClientDisconnected(clientId: string): void {
    const graceMs = this.#config.mode === "baseline" ? 0 : this.#config.resumeGraceMs;
    for (const turn of this.#turns.values()) {
      if (turn.clientId !== clientId || !turn.active || turn.finished) continue;
      if (graceMs <= 0) {
        turn.abortController.abort();
        turn.cancelFn?.();
        this.#mcpProxy.cancelTurnCalls(turn.turnId, "agy-gateway: client disconnected.");
        continue;
      }
      turn.detached = true;
      if (turn.graceTimer) clearTimeout(turn.graceTimer);
      turn.graceTimer = setTimeout(() => {
        if (!turn.detached || turn.finished) return;
        turn.abortController.abort();
        turn.cancelFn?.();
        this.#mcpProxy.cancelTurnCalls(
          turn.turnId,
          `agy-gateway: client stayed disconnected beyond ${Math.round(graceMs / 1000)}s grace period.`,
        );
      }, graceMs);
      turn.graceTimer.unref?.();
    }
  }

  onClientConnected(clientId: string): void {
    for (const turn of this.#turns.values()) {
      if (turn.clientId !== clientId || !turn.active || turn.finished) continue;
      if (turn.graceTimer) {
        clearTimeout(turn.graceTimer);
        turn.graceTimer = undefined;
      }
      turn.detached = false;
    }
  }

  shutdown(): void {
    for (const turn of this.#turns.values()) {
      if (turn.graceTimer) clearTimeout(turn.graceTimer);
      if (turn.retentionTimer) clearTimeout(turn.retentionTimer);
      if (turn.thinkFlushTimer) clearTimeout(turn.thinkFlushTimer);
      if (turn.thoughtPollTimer) clearInterval(turn.thoughtPollTimer);
      turn.thoughtTracker?.close();
      if (!turn.finished) {
        turn.abortController.abort();
        turn.cancelFn?.();
      }
    }
    this.#turns.clear();
    this.#activeTurnByClient.clear();
  }

  #pushFrame(turn: ManagedTurn, frame: BufferedTurnFrame): void {
    const bytes = Buffer.byteLength(JSON.stringify(frame), "utf8");
    turn.buffer.push({ seq: frame.seq, bytes, frame });
    turn.bufferBytes += bytes;
    while (
      turn.buffer.length > this.#config.eventBufferLimit ||
      turn.bufferBytes > this.#config.eventBufferMaxBytes
    ) {
      const removed = turn.buffer.shift();
      if (!removed) break;
      turn.bufferBytes -= removed.bytes;
      turn.truncated = true;
    }
    if (!turn.detached) {
      this.#sendToClient(turn.clientId, frame);
    }
  }

  #emitEvent(
    turn: ManagedTurn,
    kind: GatewayTurnEventFrame["kind"],
    payload: GatewayTurnEventFrame["payload"],
  ): void {
    const frame: GatewayTurnEventFrame = {
      type: "event",
      turnId: turn.turnId,
      seq: turn.nextSeq++,
      kind,
      payload,
    };
    this.#pushFrame(turn, frame);
  }

  #emitBridgeCall(turn: ManagedTurn, callId: string, name: string, args: JsonObject): void {
    const frame: GatewayBridgeCallFrame = {
      type: "bridge.call",
      turnId: turn.turnId,
      seq: turn.nextSeq++,
      callId,
      name,
      args,
    };
    this.#pushFrame(turn, frame);
  }

  #emitActivity(turn: ManagedTurn, activity: AgyActivity): void {
    if (activity.type === "thinking_delta" && activity.delta && turn.tFirstThink === undefined) {
      turn.tFirstThink = Date.now();
    }
    if (activity.type === "text" && activity.delta && turn.tFirstText === undefined) {
      turn.tFirstText = Date.now();
    }
    if (
      this.#config.mode === "optimized" &&
      this.#config.thinkBatchMs > 0 &&
      activity.type === "thinking_delta" &&
      activity.delta
    ) {
      if (!turn.emittedFirstThink && !turn.pendingThinkDelta) {
        turn.emittedFirstThink = true;
        this.#emitEvent(turn, "activity", { activity });
        return;
      }
      if (
        turn.pendingThinkDelta &&
        turn.pendingThinkStepId !== undefined &&
        activity.stepId !== undefined &&
        turn.pendingThinkStepId !== activity.stepId
      ) {
        this.#flushThinking(turn);
      }
      turn.pendingThinkDelta += activity.delta;
      if (activity.stepId !== undefined) turn.pendingThinkStepId = activity.stepId;
      if (!turn.thinkFlushTimer) {
        turn.thinkFlushTimer = setTimeout(() => this.#flushThinking(turn), this.#config.thinkBatchMs);
        turn.thinkFlushTimer.unref?.();
      }
      return;
    }
    if (activity.type === "thinking_delta" && activity.delta) {
      turn.emittedFirstThink = true;
    }
    this.#flushThinking(turn);
    this.#emitEvent(turn, "activity", { activity });
  }

  #flushThinking(turn: ManagedTurn): void {
    if (turn.thinkFlushTimer) {
      clearTimeout(turn.thinkFlushTimer);
      turn.thinkFlushTimer = undefined;
    }
    if (!turn.pendingThinkDelta) return;
    const delta = turn.pendingThinkDelta;
    const stepId = turn.pendingThinkStepId;
    turn.pendingThinkDelta = "";
    turn.pendingThinkStepId = undefined;
    this.#emitEvent(turn, "activity", {
      activity: {
        type: "thinking_delta",
        delta,
        ...(stepId !== undefined ? { stepId } : {}),
      },
    });
  }

  #emitMetaSnapshot(
    turn: ManagedTurn,
    extra?: Partial<GatewayTurnMeta>,
    skipStepRead = false,
  ): void {
    const stepCount =
      !skipStepRead && turn.sessionId
        ? readAgyConversationStepCount(turn.sessionId)
        : undefined;
    if (
      stepCount === undefined &&
      !extra?.contextTokens &&
      !extra?.quota &&
      !extra?.discoveredModels?.length &&
      !extra?.workerPid &&
      !extra?.timings
    ) {
      return;
    }
    if (
      stepCount !== undefined &&
      stepCount === turn.lastEmittedStepCount &&
      !extra
    ) {
      return;
    }
    if (stepCount !== undefined) turn.lastEmittedStepCount = stepCount;
    const meta: GatewayTurnMeta = {
      ...(stepCount !== undefined ? { stepCount } : {}),
      ...(extra ?? {}),
      gatewayMode: this.#config.mode,
    };
    this.#emitEvent(turn, "meta", { meta });
  }

  #registerSessionLock(sessionId: string): () => void {
    let release!: () => void;
    const lockPromise = new Promise<void>((resolve) => {
      release = resolve;
    });
    this.#sessionLocks.set(sessionId, lockPromise);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (this.#sessionLocks.get(sessionId) === lockPromise) {
        this.#sessionLocks.delete(sessionId);
      }
      release();
    };
  }

  async #acquireSessionLock(sessionId: string, signal: AbortSignal): Promise<() => void> {
    while (true) {
      const prev = this.#sessionLocks.get(sessionId);
      if (!prev) break;
      if (signal.aborted) {
        throw new Error("agy turn was aborted.");
      }
      await new Promise<void>((resolve) => {
        const onAbort = () => resolve();
        signal.addEventListener("abort", onAbort, { once: true });
        void prev.finally(() => {
          signal.removeEventListener("abort", onAbort);
          resolve();
        });
      });
      if (signal.aborted) {
        throw new Error("agy turn was aborted.");
      }
    }
    return this.#registerSessionLock(sessionId);
  }

  #finishTurnAborted(turn: ManagedTurn, conversationId?: string): void {
    const outcome = newTurnOutcome();
    outcome.conversationId = conversationId;
    outcome.finished = true;
    outcome.status = "ERROR";
    outcome.finishedReason = "interrupted";
    outcome.error = "agy turn was aborted.";
    this.#finishTurnWithOutcome(turn, outcome);
  }

  async #executeTurn(turn: ManagedTurn, params: GatewayTurnStartParams): Promise<void> {
    const tStart = Date.now();
    let releaseSessionLock: (() => void) | undefined;
    if (params.conversationId) {
      try {
        releaseSessionLock = await this.#acquireSessionLock(
          params.conversationId,
          turn.abortController.signal,
        );
      } catch {
        this.#finishTurnAborted(turn, params.conversationId);
        return;
      }
    }

    try {
      const worker = this.#pool.getWorker(turn.agentKind);
      const lease = await worker.acquire().catch((err) => {
        this.#finishTurnWithError(turn, err);
        return undefined;
      });
      if (!lease) return;
      const tAcquired = Date.now();

    turn.workerPid = lease.pid;
    const outcome = newTurnOutcome();
    outcome.conversationId = params.conversationId;
    const normalizer = new AcpTurnNormalizer(outcome);

    let rejectInterrupt!: (err: unknown) => void;
    const interrupted = new Promise<never>((_resolve, reject) => {
      rejectInterrupt = reject;
    });
    const onTransportError = (err: Error) => rejectInterrupt(err);

    const thoughtTracker = new AgyThoughtTracker(
      params.conversationId,
      this.#config.conversationsDir,
      {
        ...(this.#config.logDir ? { logDir: this.#config.logDir } : {}),
        ...(lease.pid !== undefined ? { pid: lease.pid } : {}),
        ...(params.model ? { modelId: params.model } : {}),
        emitThinkingDeltas: false,
        emitStepUsage: true,
      },
    );
    turn.thoughtTracker = thoughtTracker;

    const handlers = {
      readOnlyPermissions: Boolean(params.readOnlyPermissions),
      onTransportError,
      onUpdate: (notification: Parameters<typeof normalizer.consumeUpdate>[0]) => {
        if (turn.finished) return;
        if (!turn.sessionId && notification.sessionId) {
          turn.sessionId = notification.sessionId;
          outcome.conversationId = notification.sessionId;
          thoughtTracker.setConversationId(notification.sessionId);
          lease.bindSession(notification.sessionId, handlers);
          this.#emitEvent(turn, "conversation", { conversationId: notification.sessionId });
        }
        thoughtTracker.sync(turn.sessionId, (side) => this.#emitActivity(turn, side));
        const activities = normalizer.consumeUpdate(notification, (patch) => {
          if (turn.sessionId) {
            const merged = lease.client.mergeSessionState(turn.sessionId, patch);
            lease.captureSessionState(merged);
          }
        });
        for (const activity of activities) {
          if (
            !thoughtTracker.prepareStreamActivity(activity, outcome.conversationId, (side) =>
              this.#emitActivity(turn, side),
            )
          ) {
            continue;
          }
          outcome.activities.push(activity);
          this.#emitActivity(turn, activity);
        }
      },
    };
    lease.registerPending(handlers);

    turn.thoughtPollTimer = setInterval(() => {
      if (turn.finished || !turn.sessionId) return;
      thoughtTracker.sync(turn.sessionId, (side) => this.#emitActivity(turn, side));
      this.#emitMetaSnapshot(turn);
    }, this.#config.mode === "baseline" ? 250 : 350);
    turn.thoughtPollTimer.unref?.();

    let forceRecycle = false;
    let recycleReason: string | undefined;
    try {
      await Promise.race([lease.client.initialize(turn.abortController.signal), interrupted]);
      const tInit = Date.now();

      const shouldInjectMcp = turn.agentKind === "pi-tools" && !turn.isolated;
      const mcpServers = shouldInjectMcp ? this.#mcpProxy.getClientMcpServers(turn.clientId) : [];
      const eagerMcpServers = mcpServers.length > 0 ? mcpServers.map((s) => s.name) : undefined;
      const mcpFingerprint = JSON.stringify(mcpServers);
      const additionalDirectories =
        turn.agentKind !== "native" && worker.discoveryDir !== this.#config.workspaceDir
          ? [worker.discoveryDir]
          : undefined;

      let sessionId = params.conversationId;
      let sessionMode: "hot" | "resume" | "new" = "new";
      if (sessionId) {
        const existing = lease.getOpenSession(sessionId);
        if (!existing || existing.mcpFingerprint !== mcpFingerprint) {
          sessionMode = "resume";
          if (existing) {
            await Promise.race([
              lease.client.closeSession(sessionId, turn.abortController.signal),
              interrupted,
            ]);
          }
          const resumed = await Promise.race([
            lease.client.resumeSession(
              {
                sessionId,
                cwd: this.#config.workspaceDir,
                additionalDirectories,
                mcpServers,
                ...(eagerMcpServers ? { eagerMcpServers } : {}),
              },
              turn.abortController.signal,
            ),
            interrupted,
          ]);
          lease.captureSessionState(resumed);
        } else {
          sessionMode = "hot";
        }
        lease.touchOpenSession(sessionId, { mcpFingerprint, clientId: turn.clientId });
      } else {
        sessionMode = "new";
        const created = await Promise.race([
          lease.client.newSession(
            {
              cwd: this.#config.workspaceDir,
              additionalDirectories,
              mcpServers,
              ...(eagerMcpServers ? { eagerMcpServers } : {}),
            },
            turn.abortController.signal,
          ),
          interrupted,
        ]);
        sessionId = created.sessionId;
        lease.captureSessionState(created);
        lease.touchOpenSession(sessionId, { mcpFingerprint, clientId: turn.clientId });
      }
      const tSession = Date.now();

      turn.sessionId = sessionId;
      outcome.conversationId = sessionId;
      if (!releaseSessionLock) {
        releaseSessionLock = this.#registerSessionLock(sessionId);
      }
      thoughtTracker.setConversationId(sessionId);
      lease.bindSession(sessionId, handlers);
      this.#emitEvent(turn, "conversation", { conversationId: sessionId });
      this.#emitMetaSnapshot(
        turn,
        {
          workerPid: lease.pid,
          workerRssMb: worker.rssMb,
          discoveredModels: worker.discoveredModels,
        },
        true,
      );

      turn.cancelFn = () => {
        if (turn.sessionId) lease.client.cancel(turn.sessionId);
      };

      try {
        await Promise.race([
          lease.client.configureSession(
            sessionId,
            {
              model: params.model,
              effort: params.effort,
              mode: params.mode,
              readOnlyPermissions: params.readOnlyPermissions,
            },
            turn.abortController.signal,
          ),
          interrupted,
        ]);
      } catch (configErr) {
        lease.deleteOpenSession(sessionId);
        throw configErr;
      }
      const tConfigured = Date.now();

      const promptText = params.systemPromptRelay
        ? [params.systemPromptRelay, params.prompt].filter(Boolean).join("\n\n")
        : params.prompt;

      const blocks: AcpPromptBlock[] = [];
      if (params.images?.length && lease.client.supportsPromptImages()) {
        for (const img of params.images) {
          if (img.data && img.mimeType) {
            blocks.push({ type: "image", data: img.data, mimeType: img.mimeType });
          }
        }
      }
      let attachedMediaBlocks = 0;
      if (params.media?.length) {
        for (const item of params.media) {
          if (!item.data || !item.mimeType) continue;
          if (item.kind === "audio" && lease.client.supportsPromptAudio()) {
            blocks.push({ type: "audio", data: item.data, mimeType: item.mimeType });
            attachedMediaBlocks += 1;
          } else if (
            (item.kind === "video" || item.kind === "pdf") &&
            lease.client.supportsPromptMediaResources()
          ) {
            blocks.push({
              type: "resource",
              resource: {
                uri: item.uri || `file:///attachment.${item.kind === "pdf" ? "pdf" : "mp4"}`,
                mimeType: item.mimeType,
                blob: item.data,
              },
            });
            attachedMediaBlocks += 1;
          }
        }
      }
      if (promptText || blocks.length === 0) {
        blocks.push({ type: "text", text: neutralizeAgyInterceptedSlashCommands(promptText) });
      }

      const tPromptSent = Date.now();
      const sendPromptWithCancelRetry = async (sid: string, promptBlocks: AcpPromptBlock[]) => {
        for (let attempt = 0; ; attempt += 1) {
          if (turn.abortController.signal.aborted) {
            throw new Error("agy turn was aborted.");
          }
          try {
            return await Promise.race([lease.client.prompt(sid, promptBlocks), interrupted]);
          } catch (err) {
            if (
              isAcpSessionCancellingError(err) &&
              !turn.abortController.signal.aborted &&
              attempt < ACP_CANCEL_IN_PROGRESS_RETRY_DELAYS_MS.length
            ) {
              const delayMs = ACP_CANCEL_IN_PROGRESS_RETRY_DELAYS_MS[attempt]!;
              await waitWithAbortAndInterrupt(delayMs, turn.abortController.signal, interrupted);
              continue;
            }
            throw err;
          }
        }
      };

      let promptResponse;
      try {
        promptResponse = await sendPromptWithCancelRetry(sessionId, blocks);
      } catch (promptErr) {
        if (
          attachedMediaBlocks > 0 &&
          promptErr instanceof AgyAcpRpcError &&
          promptErr.code === ACP_INVALID_PARAMS_CODE &&
          !turn.abortController.signal.aborted
        ) {
          const fallbackBlocks = blocks.filter((b) => b.type !== "audio" && b.type !== "resource");
          promptResponse = await sendPromptWithCancelRetry(
            sessionId,
            fallbackBlocks.length > 0 ? fallbackBlocks : [{ type: "text", text: "" }],
          );
        } else {
          throw promptErr;
        }
      }
      const tDone = Date.now();
      const timings: GatewayTurnTimings = {
        acquireMs: tAcquired - tStart,
        initMs: tInit - tAcquired,
        sessionMs: tSession - tInit,
        sessionMode,
        configureMs: tConfigured - tSession,
        promptDispatchMs: tPromptSent - tStart,
        ...(turn.tFirstThink !== undefined
          ? { upstreamFirstThinkMs: Math.max(0, turn.tFirstThink - tPromptSent) }
          : {}),
        ...(turn.tFirstText !== undefined
          ? { upstreamTtftMs: Math.max(0, turn.tFirstText - tPromptSent) }
          : {}),
        upstreamTotalMs: Math.max(0, tDone - tPromptSent),
      };

      thoughtTracker.sync(sessionId, (side) => this.#emitActivity(turn, side));
      thoughtTracker.flushUnemittedCheckpoints(sessionId, (side) => this.#emitActivity(turn, side));

      if (turn.abortController.signal.aborted || promptResponse.stopReason === "cancelled") {
        outcome.finished = true;
        outcome.status = "ERROR";
        outcome.finishedReason = "interrupted";
        outcome.response = normalizer.finalResponseText();
        outcome.error = "agy turn was aborted.";
        this.#finishTurnWithOutcome(turn, outcome);
        return;
      }

      const quota = extractAcpQuotaSnapshot(promptResponse);
      if (quota) turn.lastQuota = quota;

      const sqliteStepUsage = thoughtTracker.lastTurnStepUsage;
      const turnUsage = acpUsageToAgyUsage(promptResponse) ?? normalizer.lastTurnUsage();
      if (sqliteStepUsage) {
        outcome.usage = sqliteStepUsage;
      } else if (turnUsage) {
        const normalizedUsage = normalizeAcpTurnUsageForStepCount(
          turnUsage,
          normalizer.estimatedModelCallCount(),
          normalizer.lastContextUsed(),
          normalizer.usageInferenceCount(),
        );
        outcome.usage = normalizedUsage;
        const usageActivity: AgyActivity = { type: "usage", usage: normalizedUsage };
        outcome.activities.push(usageActivity);
        this.#emitActivity(turn, usageActivity);
      }

      const stopReason = promptResponse.stopReason || "end_turn";
      const finalText = normalizer.finalResponseText();
      const emptyTurnFailure = acpEmptyTurnApiFailure(
        stopReason,
        finalText,
        thoughtTracker.lastApiError,
      );
      const plainQuotaFailure = detectAcpPlainTextQuotaExhaustion(
        stopReason,
        finalText,
        outcome.usage,
        quota,
      );
      const turnFailure = emptyTurnFailure ?? plainQuotaFailure;
      const isOk = stopReason === "end_turn" && !turnFailure;
      const finishedReason: AgyFinishedReason | undefined = isOk
        ? undefined
        : stopReason === "cancelled"
          ? "interrupted"
          : "error";
      const rawErr =
        typeof promptResponse.error === "string"
          ? promptResponse.error
          : typeof promptResponse.error?.message === "string"
            ? promptResponse.error.message
            : undefined;
      const fallbackErr = rawErr?.trim() ? rawErr : normalizer.lastWarningText();

      outcome.finished = true;
      outcome.status = isOk ? "OK" : "ERROR";
      outcome.finishedReason = finishedReason;
      outcome.response = plainQuotaFailure ? "" : finalText;
      outcome.error = isOk
        ? undefined
        : (turnFailure ?? formatAcpStopError(stopReason, fallbackErr, finalText, quota));

      const resultActivity: AgyActivity = {
        type: "result",
        status: outcome.status,
        ...(finishedReason ? { finishedReason } : {}),
        response: outcome.response,
        error: outcome.error,
      };
      outcome.activities.push(resultActivity);
      this.#emitActivity(turn, resultActivity);
      this.#emitMetaSnapshot(turn, {
        workerPid: lease.pid,
        workerRssMb: worker.rssMb,
        ...(quota ? { quota } : {}),
        discoveredModels: worker.discoveredModels,
        timings,
      });
      this.#finishTurnWithOutcome(turn, outcome);
    } catch (err) {
      if (turn.abortController.signal.aborted) {
        outcome.finished = true;
        outcome.status = "ERROR";
        outcome.finishedReason = "interrupted";
        outcome.response = normalizer.finalResponseText();
        outcome.error = "agy turn was aborted.";
        this.#finishTurnWithOutcome(turn, outcome);
      } else {
        if (lease.client.closed) {
          forceRecycle = true;
          recycleReason = "transport-closed";
        }
        this.#finishTurnWithError(turn, err, lease.getStderrTail());
      }
    } finally {
      this.#flushThinking(turn);
      if (turn.thoughtPollTimer) {
        clearInterval(turn.thoughtPollTimer);
        turn.thoughtPollTimer = undefined;
      }
      thoughtTracker.finishRetrying((side) => this.#emitActivity(turn, side));
      thoughtTracker.finishCompacting((side) => this.#emitActivity(turn, side));
      thoughtTracker.close();
      turn.thoughtTracker = undefined;
      lease.unregisterPending(handlers);
      if (turn.isolated && turn.sessionId) {
        const disposableId = turn.sessionId;
        await lease.client.closeSession(disposableId).catch(() => {});
        await deleteDisposableAgyConversation(disposableId).catch(() => {});
      }
      await lease.release({ forceRecycle, reason: recycleReason });
    }
    } finally {
      releaseSessionLock?.();
    }
  }

  #finishTurnWithOutcome(turn: ManagedTurn, outcome: ReturnType<typeof newTurnOutcome>): void {
    if (turn.finished) return;
    turn.finished = true;
    turn.active = false;
    this.#cleanupTurnPointers(turn);
    this.#flushThinking(turn);
    this.#emitEvent(turn, "done", { outcome });
    this.#scheduleRetention(turn);
  }

  #finishTurnWithError(turn: ManagedTurn, err: unknown, stderr?: string): void {
    if (turn.finished) return;
    turn.finished = true;
    turn.active = false;
    this.#cleanupTurnPointers(turn);
    this.#flushThinking(turn);
    const isStall = err instanceof AgyStallError;
    const isRpcError = err instanceof AgyAcpRpcError;
    this.#emitEvent(turn, "error", {
      message: err instanceof Error ? err.message : String(err),
      ...(stderr ? { stderr } : {}),
      ...(isStall
        ? {
            isStall: true,
            silenceMs: err.stalledMs,
            toolActive: err.toolActive,
            lastApiError: err.apiError,
          }
        : {}),
      ...(isRpcError
        ? {
            isRpcError: true,
            rpcMethod: err.method,
            rpcCode: err.code,
            rpcData: err.data,
          }
        : {}),
    });
    this.#scheduleRetention(turn);
  }

  #cleanupTurnPointers(turn: ManagedTurn): void {
    if (turn.graceTimer) {
      clearTimeout(turn.graceTimer);
      turn.graceTimer = undefined;
    }
    if (this.#activeTurnByClient.get(turn.clientId) === turn.turnId) {
      this.#activeTurnByClient.delete(turn.clientId);
    }
    this.#mcpProxy.cancelTurnCalls(turn.turnId, "agy-gateway: turn finished.");
  }

  #scheduleRetention(turn: ManagedTurn): void {
    const retentionMs = this.#config.mode === "baseline" ? 0 : Math.max(60_000, this.#config.resumeGraceMs);
    if (retentionMs <= 0) {
      this.#turns.delete(turn.turnId);
      return;
    }
    turn.retentionTimer = setTimeout(() => {
      this.#turns.delete(turn.turnId);
    }, retentionMs);
    turn.retentionTimer.unref?.();
  }
}
