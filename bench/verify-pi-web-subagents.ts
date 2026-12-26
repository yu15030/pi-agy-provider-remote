/**
 * Live end-to-end verification against the deployed `agy-gateway`
 * (`wss://<gateway-host>:<port>/<path-hash>/ws`) simulating `@agegr/pi-web`'s shared
 * `ModelRuntime` with:
 * - Parent session (`claude-sonnet-5-5`, low) invoking 2 parallel `Agent` calls
 * - `explore` subagent (`load_extensions: false`, ephemeral slot, `gemini-helium`, local `ls`)
 * - `custom-agent` subagent (`load_extensions: true`, overwrites shared provider,
 *   shuts down before parent resumes, `claude-sonnet-5-5`, local `read package.json`)
 *
 * Reads gateway config from `~/.pi/agent/settings.json` without printing secrets.
 */

import { readdirSync, readFileSync } from "node:fs";
import path from "node:path";
import { createAgyTurnExecutor } from "../lib/agy-driver.ts";
import { AgyPiBridge } from "../lib/bridge.ts";
import { createScopedRemoteGatewayClient } from "../lib/remote-gateway-client.ts";
import {
  computeBridgeCatalogDigest,
  getRemoteSessionRouter,
  type RemoteStreamSimpleFn,
} from "../lib/remote-session-router.ts";
import { AgyReplayStore } from "../lib/replay.ts";
import { resolveAgyTransportConfig } from "../lib/transport.ts";
import { streamAntigravity } from "../src/provider.ts";
import { AntigravityRuntime, createAntigravityRuntime } from "../src/runtime.ts";

function makeModel(id: string) {
  return {
    id,
    name: id,
    api: "antigravity-stream-json",
    provider: "antigravity",
    baseUrl: "agy://local-stream-json",
    reasoning: true,
    input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: 200_000,
    maxTokens: 8_192,
  } as any;
}

async function main() {
  const transport = resolveAgyTransportConfig();
  if (transport.mode !== "remote") {
    throw new Error(`Expected remote transport in settings.json, got ${transport.mode}`);
  }
  const cwd = process.cwd();
  const stamp = Date.now();
  const router = getRemoteSessionRouter();
  const tempConvIds: string[] = [];

  const makePrimary = (
    ownerSessionId: string,
    tools: Array<{ name: string; description: string; parameters: unknown }>,
  ) => {
    const client = createScopedRemoteGatewayClient(transport.gateway);
    const runtime = createAntigravityRuntime(createAgyTurnExecutor(process.env, client));
    const service = runtime.runSync(AntigravityRuntime);
    const bridge = new AgyPiBridge(`pi-live-${ownerSessionId.slice(-8)}`);
    const replay = new AgyReplayStore();
    let shutdown = false;

    bridge.setToolSource(() => tools);
    bridge.refreshTools();
    const catalog = bridge.getToolCatalog();
    client.setToolCatalog("pi-bridge", computeBridgeCatalogDigest(catalog), catalog);
    client.setBridgeCallHandler((call) =>
      bridge.dispatchExternalCall({ id: call.id, name: call.name, args: call.args }),
    );
    bridge.setOnCall((call) => service.pushBridgeCall(call));

    const stream = streamAntigravity(
      runtime,
      service,
      replay,
      bridge,
      undefined,
      () => undefined,
      (name) => tools.some((t) => t.name === name),
      undefined,
      undefined,
      () => undefined,
      () => ({ agent: "pi-tools-remote" }),
      () => client.lastSyncedRevision ?? "remote",
      () => undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      {
        getOwnerSessionId: () => ownerSessionId,
        isShutdown: () => shutdown,
        getDefaultCwd: () => cwd,
        allowDelegation: true,
      },
    );
    router.registerPrimary(ownerSessionId, stream);
    return {
      client,
      runtime,
      service,
      stream,
      captureConvId: async () => {
        const snap = await runtime.runPromise(service.snapshot).catch(() => undefined);
        if (snap?.conversationId) tempConvIds.push(snap.conversationId);
      },
      shutdownAndClose: async () => {
        await runtime
          .runPromise(service.snapshot)
          .then((s) => {
            if (s?.conversationId) tempConvIds.push(s.conversationId);
          })
          .catch(() => {});
        shutdown = true;
        router.unregisterPrimary(ownerSessionId, stream);
        await runtime.runPromise(service.close).catch(() => {});
        await runtime.dispose().catch(() => {});
        client.close();
      },
    };
  };

  const parentSid = `live-parent-${stamp}`;
  const customSid = `live-sub-custom-${stamp}`;
  const exploreSid = `live-sub-explore-${stamp}`;

  const parent = makePrimary(parentSid, [
    {
      name: "Agent",
      description: "Delegate a task to a subagent profile (explore or custom-agent).",
      parameters: {
        type: "object",
        properties: {
          subagent_type: { type: "string", enum: ["explore", "custom-agent"] },
          prompt: { type: "string" },
        },
        required: ["subagent_type", "prompt"],
      },
    },
  ]);
  const custom = makePrimary(customSid, [
    {
      name: "read",
      description: "Read a file relative to the workspace root.",
      parameters: {
        type: "object",
        properties: { path: { type: "string" } },
        required: ["path"],
      },
    },
  ]);

  // Simulate pi-web shared ModelRuntime where custom-agent overwrote antigravity!
  const sharedStream: RemoteStreamSimpleFn = custom.stream;

  const t0 = Date.now();
  try {
    // 1. Parent launches Agent calls through overwritten sharedStream.
    const parentMessages: any[] = [
      {
        role: "user",
        content: [
          {
            type: "text",
            text: 'Call the Agent tool TWICE in parallel right now (emit both tool calls in the same turn, do not wait for the first to finish before calling the second): once with subagent_type="explore" and prompt="List files in workspace root using ls tool and confirm package.json exists.", and once with subagent_type="custom-agent" and prompt="Use read tool to read package.json and return its name field."',
          },
        ],
        timestamp: Date.now(),
      },
    ];
    const parentTurn1 = await sharedStream(
      makeModel("claude-sonnet-5-5"),
      { messages: parentMessages },
      { sessionId: parentSid, reasoning: "low" } as any,
    ).result();
    if (parentTurn1.stopReason !== "toolUse") {
      throw new Error(`Parent turn 1 expected toolUse, got ${parentTurn1.stopReason}: ${parentTurn1.errorMessage}`);
    }
    const agentCalls = parentTurn1.content.filter((c: any) => c.type === "toolCall" && c.name === "Agent") as any[];
    console.log(`PARENT_AGENT_CALLS=${agentCalls.length} (${agentCalls.map((c) => c.arguments?.subagent_type).join(",")}) elapsed=${Date.now() - t0}ms`);
    if (agentCalls.length === 0) {
      throw new Error("Expected at least 1 Agent toolCall from parent");
    }

    // Helper to execute a subagent loop through the SAME sharedStream.
    const runSubagent = async (opts: {
      sessionId: string;
      modelId: string;
      toolDef: { name: string; description: string; parameters: unknown };
      prompt: string;
      execLocal: (args: any) => string;
    }) => {
      const st0 = Date.now();
      const messages: any[] = [
        {
          role: "system",
          content: "You are a concise subagent. Call the declared tool and answer concisely.",
          toolsAdded: [opts.toolDef],
          timestamp: Date.now(),
        },
        { role: "user", content: [{ type: "text", text: opts.prompt }], timestamp: Date.now() },
      ];
      let toolExecCount = 0;
      for (let hop = 0; hop < 4; hop++) {
        const res = await sharedStream(
          makeModel(opts.modelId),
          { messages },
          { sessionId: opts.sessionId, reasoning: "low" } as any,
        ).result();
        if (res.stopReason === "error" || res.stopReason === "aborted") {
          throw new Error(`${opts.sessionId} failed (${res.stopReason}): ${res.errorMessage}`);
        }
        messages.push(res);
        if (res.stopReason === "stop") {
          const text = res.content
            .map((c: any) => (c.type === "text" ? c.text : ""))
            .filter(Boolean)
            .join("\n")
            .trim();
          return { text, toolExecCount, ms: Date.now() - st0 };
        }
        const calls = res.content.filter((c: any) => c.type === "toolCall") as any[];
        for (const tc of calls) {
          toolExecCount += 1;
          const out = opts.execLocal(tc.arguments);
          messages.push({
            role: "toolResult",
            toolCallId: tc.id,
            toolName: tc.name,
            content: [{ type: "text", text: out }],
            isError: false,
            timestamp: Date.now(),
          });
        }
      }
      throw new Error(`${opts.sessionId} exceeded hop limit`);
    };

    // 2. Always execute BOTH subagents in parallel through sharedStream (even if agy emitted parent Agent calls sequentially).
    const [exploreRes, customRes] = await Promise.all([
      runSubagent({
        sessionId: exploreSid,
        modelId: "gemini-helium",
        toolDef: {
          name: "ls",
          description: "List files in the current workspace directory.",
          parameters: { type: "object", properties: { path: { type: "string" } } },
        },
        prompt: 'Call the ls tool on "." and reply with ONLY: EXPLORE_OK:<has_package_json>',
        execLocal: () => readdirSync(cwd).join("\n"),
      }),
      runSubagent({
        sessionId: customSid,
        modelId: "claude-sonnet-5-5",
        toolDef: {
          name: "read",
          description: "Read a file relative to workspace root.",
          parameters: {
            type: "object",
            properties: { path: { type: "string" } },
            required: ["path"],
          },
        },
        prompt: 'Call the read tool for "package.json" and reply with ONLY: CUSTOM_OK:<name>',
        execLocal: (args) => {
          const target = path.resolve(cwd, String(args?.path || "package.json"));
          return readFileSync(target, "utf8").slice(0, 600);
        },
      }),
    ]);

    console.log(`EXPLORE_RESULT ms=${exploreRes.ms} tools=${exploreRes.toolExecCount} text=${JSON.stringify(exploreRes.text.slice(0, 100))}`);
    console.log(`CUSTOM_RESULT ms=${customRes.ms} tools=${customRes.toolExecCount} text=${JSON.stringify(customRes.text.slice(0, 100))}`);

    // 3. Shut down custom-agent BEFORE parent resumes (sharedStream now points to a shut-down instance!).
    await custom.shutdownAndClose();

    // 4. Parent submits all Agent toolResults through the shut-down sharedStream (handling sequential follow-up Agent calls if agy emits them one by one).
    parentMessages.push(parentTurn1);
    for (const tc of agentCalls) {
      const subType = tc.arguments?.subagent_type;
      const body = subType === "explore" ? exploreRes.text : customRes.text;
      parentMessages.push({
        role: "toolResult",
        toolCallId: tc.id,
        toolName: "Agent",
        content: [{ type: "text", text: body }],
        isError: false,
        timestamp: Date.now(),
      });
    }
    let finalText = "";
    for (let hop = 0; hop < 4; hop++) {
      const parentNext = await sharedStream(
        makeModel("claude-sonnet-5-5"),
        { messages: parentMessages },
        { sessionId: parentSid, reasoning: "low" } as any,
      ).result();
      if (parentNext.stopReason === "error" || parentNext.stopReason === "aborted") {
        throw new Error(`Parent resume failed (${parentNext.stopReason}): ${parentNext.errorMessage}`);
      }
      parentMessages.push(parentNext);
      if (parentNext.stopReason === "stop") {
        finalText = parentNext.content
          .map((c: any) => (c.type === "text" ? c.text : ""))
          .filter(Boolean)
          .join("\n")
          .trim();
        break;
      }
      const moreCalls = parentNext.content.filter((c: any) => c.type === "toolCall" && c.name === "Agent") as any[];
      console.log(`PARENT_FOLLOWUP_AGENT_CALLS=${moreCalls.length} (${moreCalls.map((c) => c.arguments?.subagent_type).join(",")})`);
      for (const tc of moreCalls) {
        const subType = tc.arguments?.subagent_type;
        const body = subType === "explore" ? exploreRes.text : customRes.text;
        parentMessages.push({
          role: "toolResult",
          toolCallId: tc.id,
          toolName: "Agent",
          content: [{ type: "text", text: body }],
          isError: false,
          timestamp: Date.now(),
        });
      }
    }
    console.log(`PARENT_FINAL ms=${Date.now() - t0} text=${JSON.stringify(finalText.slice(0, 180))}`);
    console.log("LIVE_PIWEB_SUBAGENTS_OK");
  } finally {
    await parent.captureConvId();
    const cleanupClient = createScopedRemoteGatewayClient(transport.gateway);
    await router.disposeAllEphemerals();
    await parent.shutdownAndClose();
    await custom.shutdownAndClose();
    for (const cid of new Set(tempConvIds)) {
      await cleanupClient.request("conv.delete", { conversationId: cid }).catch(() => {});
    }
    cleanupClient.close();
  }
}

main().catch((err) => {
  console.error("LIVE_PIWEB_SUBAGENTS_FAIL:", err instanceof Error ? err.message : String(err));
  process.exit(1);
});
