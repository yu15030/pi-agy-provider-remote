/**
 * Process-wide session router for remote `agy-gateway` transport.
 *
 * `@agegr/pi-web` shares a single `ModelRuntime` across a parent session and
 * every child subagent session it spawns:
 * - `load_extensions: false` subagents (e.g. `explore`) never load
 *   `pi-agy-provider` and invoke the parent's registered `streamSimple` directly.
 * - `load_extensions: true` subagents (e.g. `librarian`, `custom-agent`) load
 *   another extension instance that overwrites `"antigravity"` on the shared
 *   `ModelRuntime` and may shut down before the parent finishes.
 *
 * Because `@earendil-works/pi-agent-core` passes a unique `options.sessionId`
 * and the exact active tools inside `context.messages` on every `streamSimple`
 * call, routing by `options.sessionId` isolates every parent and subagent into
 * its own gateway WebSocket, `clientId`, `AgyPiBridge`, and `agy` conversation.
 */

import { createHash } from "node:crypto";
import {
  getCurrentTools,
  type AssistantMessageEventStream,
  type Model,
  type SimpleStreamOptions,
  type TranscriptContext,
} from "@earendil-works/pi-ai";
import { createAntigravityRuntime, type AntigravityRuntimeInstance, type AntigravityRuntimeShape, AntigravityRuntime } from "../src/runtime.ts";
import { createAgyTurnExecutor } from "./agy-driver.ts";
import { readAgyProcessProfile, type AgyProcessProfile } from "./agy-profile.ts";
import { AgyPiBridge, type BridgeToolDef } from "./bridge.ts";
import type { AgyModelInfo } from "./models.ts";
import { PI_NO_TOOLS_AGENT_NAME } from "./pi-tools-agent.ts";
import { WRAPPER_TOOL_NAME } from "./prompt.ts";
import { createScopedRemoteGatewayClient, type RemoteGatewayClient } from "./remote-gateway-client.ts";
import { AgyReplayStore } from "./replay.ts";
import { resolveAgyTransportConfig } from "./transport.ts";

export type RemoteStreamSimpleFn = (
  model: Model<string>,
  context: TranscriptContext,
  options?: SimpleStreamOptions,
) => AssistantMessageEventStream;

export interface EphemeralStreamFactoryArgs {
  sessionId: string;
  runtime: AntigravityRuntimeInstance;
  service: AntigravityRuntimeShape;
  replay: AgyReplayStore;
  bridge: AgyPiBridge;
  onSettled: (outcome?: { stopReason?: string }) => void;
  isActiveTool: (name: string) => boolean;
  getModelInfo: (modelId: string) => AgyModelInfo | undefined;
  getProcessProfile: (isolated?: boolean) => AgyProcessProfile;
  getBridgeRevision: () => string | undefined;
  getDefaultCwd: () => string;
  resolveUltraFallback?: (modelId: string) => string | undefined;
}

export interface EphemeralStreamDeps {
  defaultCwd: string;
  getModelInfo: (modelId: string) => AgyModelInfo | undefined;
  resolveUltraFallback?: (modelId: string) => string | undefined;
  createStream: (args: EphemeralStreamFactoryArgs) => RemoteStreamSimpleFn;
}

const EPHEMERAL_IDLE_TTL_MS = 5 * 60_000;

export function buildBridgeToolsFromContext(context: TranscriptContext): BridgeToolDef[] {
  const declared = getCurrentTools(context.messages);
  const tools: BridgeToolDef[] = [];
  for (const tool of declared) {
    if (!tool?.name || tool.name === WRAPPER_TOOL_NAME) continue;
    tools.push({
      name: tool.name,
      description: tool.description ?? "",
      parameters: tool.parameters ?? { type: "object", properties: {} },
    });
  }
  return tools;
}

export function computeBridgeCatalogDigest(
  catalog: ReturnType<AgyPiBridge["getToolCatalog"]>,
): string {
  return createHash("sha256").update(JSON.stringify(catalog)).digest("hex").slice(0, 16);
}

interface EphemeralRemoteSession {
  readonly sessionId: string;
  readonly remoteClient: RemoteGatewayClient;
  readonly runtime: AntigravityRuntimeInstance;
  readonly service: AntigravityRuntimeShape;
  readonly bridge: AgyPiBridge;
  readonly replay: AgyReplayStore;
  activeTools: BridgeToolDef[];
  activeToolNames: Set<string>;
  cwd: string;
  initializedCwd: string | undefined;
  idleTimer: NodeJS.Timeout | undefined;
  streamFn: RemoteStreamSimpleFn | undefined;
  disposed: boolean;
}

export class RemoteSessionRouter {
  readonly #primaries = new Map<string, RemoteStreamSimpleFn>();
  readonly #ephemerals = new Map<string, EphemeralRemoteSession>();

  registerPrimary(sessionId: string, fn: RemoteStreamSimpleFn): void {
    const id = sessionId.trim();
    if (!id) return;
    this.#primaries.set(id, fn);
  }

  unregisterPrimary(sessionId: string, fn?: RemoteStreamSimpleFn): void {
    const id = sessionId.trim();
    if (!id) return;
    if (!fn || this.#primaries.get(id) === fn) {
      this.#primaries.delete(id);
    }
  }

  hasPrimary(sessionId: string): boolean {
    return this.#primaries.has(sessionId.trim());
  }

  getPrimary(sessionId: string): RemoteStreamSimpleFn | undefined {
    return this.#primaries.get(sessionId.trim());
  }

  hasEphemeral(sessionId: string): boolean {
    return this.#ephemerals.has(sessionId.trim());
  }

  streamEphemeral(
    sessionId: string,
    model: Model<string>,
    context: TranscriptContext,
    options: SimpleStreamOptions | undefined,
    deps: EphemeralStreamDeps,
  ): AssistantMessageEventStream {
    const id = sessionId.trim();
    let slot = this.#ephemerals.get(id);
    if (!slot || slot.disposed) {
      const transport = resolveAgyTransportConfig();
      const remoteClient = createScopedRemoteGatewayClient(transport.gateway);
      const runtime = createAntigravityRuntime(createAgyTurnExecutor(process.env, remoteClient));
      const service = runtime.runSync(AntigravityRuntime);
      const bridge = new AgyPiBridge(`pi-sub-${id.slice(0, 8)}`);
      const replay = new AgyReplayStore();
      slot = {
        sessionId: id,
        remoteClient,
        runtime,
        service,
        bridge,
        replay,
        activeTools: [],
        activeToolNames: new Set<string>(),
        cwd: deps.defaultCwd || process.cwd(),
        initializedCwd: undefined,
        idleTimer: undefined,
        streamFn: undefined,
        disposed: false,
      };
      const boundSlot = slot;
      remoteClient.setBridgeCallHandler((call) =>
        boundSlot.bridge.dispatchExternalCall({ id: call.id, name: call.name, args: call.args }),
      );
      bridge.setOnCall((call) => boundSlot.service.pushBridgeCall(call));
      bridge.setToolSource(() => boundSlot.activeTools);
      slot.streamFn = deps.createStream({
        sessionId: id,
        runtime,
        service,
        replay,
        bridge,
        onSettled: (outcome) => {
          if (boundSlot.disposed) return;
          if (outcome?.stopReason === "toolUse") {
            this.#clearIdleTimer(boundSlot);
          } else {
            this.#armIdleTimer(boundSlot);
          }
        },
        isActiveTool: (name) => boundSlot.activeToolNames.has(name),
        getModelInfo: deps.getModelInfo,
        getProcessProfile: (isolated) => {
          const configured = readAgyProcessProfile();
          if (isolated) return configured;
          if (boundSlot.activeTools.length > 0) {
            return { ...configured, agent: "pi-tools-remote" };
          }
          return { ...configured, agent: PI_NO_TOOLS_AGENT_NAME };
        },
        getBridgeRevision: () => boundSlot.remoteClient.lastSyncedRevision ?? "remote",
        getDefaultCwd: () => boundSlot.cwd,
        resolveUltraFallback: deps.resolveUltraFallback,
      });
      this.#ephemerals.set(id, slot);
    }

    this.#clearIdleTimer(slot);
    slot.cwd = deps.defaultCwd || slot.cwd || process.cwd();

    // Refresh the subagent's exact tool catalog from context.messages.
    const declaredTools = buildBridgeToolsFromContext(context);
    slot.activeTools = declaredTools;
    slot.activeToolNames = new Set(declaredTools.map((t) => t.name));
    slot.bridge.refreshTools();
    if (declaredTools.length > 0) {
      const catalog = slot.bridge.getToolCatalog();
      const digest = computeBridgeCatalogDigest(catalog);
      slot.remoteClient.setToolCatalog("pi-bridge", digest, catalog);
    }

    if (slot.initializedCwd === undefined) {
      slot.initializedCwd = slot.cwd;
      void slot.runtime
        .runPromise(slot.service.setSession(slot.cwd, model.id, false))
        .catch(() => {});
    }

    return slot.streamFn!(model, context, options);
  }

  async disposeEphemeral(sessionId: string): Promise<void> {
    const id = sessionId.trim();
    const slot = this.#ephemerals.get(id);
    if (!slot) return;
    this.#ephemerals.delete(id);
    slot.disposed = true;
    this.#clearIdleTimer(slot);
    await slot.runtime.runPromise(slot.service.close).catch(() => {});
    await slot.runtime.dispose().catch(() => {});
    slot.remoteClient.close();
  }

  async disposeAllEphemerals(): Promise<void> {
    const ids = [...this.#ephemerals.keys()];
    await Promise.all(ids.map((id) => this.disposeEphemeral(id)));
  }

  clearAllForTests(): void {
    this.#primaries.clear();
    void this.disposeAllEphemerals();
  }

  #clearIdleTimer(slot: EphemeralRemoteSession): void {
    if (slot.idleTimer) {
      clearTimeout(slot.idleTimer);
      slot.idleTimer = undefined;
    }
  }

  #armIdleTimer(slot: EphemeralRemoteSession): void {
    this.#clearIdleTimer(slot);
    slot.idleTimer = setTimeout(() => {
      void this.disposeEphemeral(slot.sessionId);
    }, EPHEMERAL_IDLE_TTL_MS);
    slot.idleTimer.unref?.();
  }
}

const ROUTER_SYMBOL = Symbol.for("pi-agy-provider.remoteSessionRouter.v1");

export function getRemoteSessionRouter(): RemoteSessionRouter {
  const g = globalThis as Record<symbol, RemoteSessionRouter | undefined>;
  let router = g[ROUTER_SYMBOL];
  if (!router) {
    router = new RemoteSessionRouter();
    g[ROUTER_SYMBOL] = router;
  }
  return router;
}
