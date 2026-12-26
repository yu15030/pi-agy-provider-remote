import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { WebSocket } from "ws";
import { startAgyGateway } from "../gateway/server.ts";
import { AgyPiBridge } from "../lib/bridge.ts";
import { createAgyTurnExecutor } from "../lib/agy-driver.ts";
import { AgyReplayStore } from "../lib/replay.ts";
import { getRemoteSessionRouter, type RemoteStreamSimpleFn } from "../lib/remote-session-router.ts";
import { streamAntigravity } from "../src/provider.ts";
import { AntigravityRuntime, createAntigravityRuntime } from "../src/runtime.ts";
import type {
  GatewayAuxModelsResult,
  GatewayAuxUsageResult,
  GatewayHealthSnapshot,
} from "../lib/gateway-protocol.ts";
import { createScopedRemoteGatewayClient, RemoteGatewayClient } from "../lib/remote-gateway-client.ts";
import { RemoteAgyGatewayExecutor } from "../lib/remote-gateway-executor.ts";
import { resolveAgyTransportConfig, resolveAgyTransportMode } from "../lib/transport.ts";

/**
 * Create a self-contained Node mock `agy acp` script that speaks ACP v1 over
 * stdio JSON-RPC and makes real HTTP MCP calls (`tools/list` + `tools/call`)
 * back to `RemoteMcpProxy` using the URL and headers injected in `mcpServers`.
 */
function createMockAcpScript(dir: string): string {
  const scriptPath = path.join(dir, "mock-agy-acp.mjs");
  const code = `
import readline from "node:readline";
import { randomUUID } from "node:crypto";

const sessions = new Map();
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });

function send(msg) {
  process.stdout.write(JSON.stringify(msg) + "\\n");
}

function update(sessionId, payload) {
  send({
    jsonrpc: "2.0",
    method: "session/update",
    params: { sessionId, update: payload },
  });
}

async function callMcp(server, method, params) {
  const headers = { "content-type": "application/json", accept: "application/json, text/event-stream" };
  for (const h of server.headers || []) headers[h.name] = h.value;
  const res = await fetch(server.url, {
    method: "POST",
    headers,
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
  });
  const ct = res.headers.get("content-type") || "";
  if (ct.includes("text/event-stream")) {
    const text = await res.text();
    const lines = text.split(/\\r?\\n/).filter((l) => l.startsWith("data: "));
    const last = lines[lines.length - 1];
    return last ? JSON.parse(last.slice(6)) : {};
  }
  return await res.json();
}

const cancelled = new Set();
const cancellingUntil = new Map();
const transient32603Left = new Map();

rl.on("line", async (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let msg;
  try { msg = JSON.parse(trimmed); } catch { return; }
  const { id, method, params } = msg;

  if (method === "initialize") {
    send({
      jsonrpc: "2.0",
      id,
      result: {
        protocolVersion: 1,
        agentInfo: { name: "mock-agy", version: "1.6.4" },
        agentCapabilities: {
          loadSession: true,
          mcpCapabilities: { http: true },
          promptCapabilities: { image: true, audio: true, embeddedContext: true },
          sessionCapabilities: { close: {}, resume: {}, fork: {}, additionalDirectories: {} },
        },
      },
    });
    return;
  }

  if (method === "session/new") {
    const sessionId = randomUUID();
    sessions.set(sessionId, { mcpServers: params?.mcpServers || [] });
    send({ jsonrpc: "2.0", id, result: { sessionId } });
    return;
  }

  if (method === "session/resume") {
    const sessionId = params?.sessionId || randomUUID();
    sessions.set(sessionId, { mcpServers: params?.mcpServers || [] });
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  if (method === "session/close") {
    sessions.delete(params?.sessionId);
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  if (method === "session/set_config_option" || method === "session/set_model" || method === "session/set_mode") {
    send({ jsonrpc: "2.0", id, result: {} });
    return;
  }

  if (method === "session/cancel") {
    if (params?.sessionId) cancelled.add(params.sessionId);
    return;
  }

  if (method === "session/prompt") {
    const sessionId = params?.sessionId;
    const text = (params?.prompt || []).filter((b) => b.type === "text").map((b) => b.text).join("\\n");
    const session = sessions.get(sessionId) || { mcpServers: [] };

    const remaining32603 = transient32603Left.get(sessionId) || 0;
    if (Date.now() < (cancellingUntil.get(sessionId) || 0) || remaining32603 > 0) {
      if (remaining32603 > 0) transient32603Left.set(sessionId, remaining32603 - 1);
      send({
        jsonrpc: "2.0",
        id,
        error: {
          code: -32603,
          message:
            "Can't add this prompt to session " +
            sessionId +
            ": the running prompt is being cancelled; wait for it to finish, then send this prompt again",
        },
      });
      return;
    }
    cancelled.delete(sessionId);

    if (text.includes("[SLOW_CANCEL]")) {
      const deadline = Date.now() + 3000;
      while (!cancelled.has(sessionId) && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 20));
      }
      cancellingUntil.set(sessionId, Date.now() + 300);
      await new Promise((r) => setTimeout(r, 220));
      cancelled.delete(sessionId);
      send({ jsonrpc: "2.0", id, result: { stopReason: "cancelled" } });
      return;
    }

    if (text.includes("[TRANSIENT_32603]")) {
      transient32603Left.set(sessionId, 2);
      update(sessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "ARMED" },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    if (text.includes("[LAUNCH_3_AGENTS]")) {
      const server = session.mcpServers[0];
      const [a1, a2, a3] = await Promise.all([
        callMcp(server, "tools/call", {
          name: "pi__Agent",
          arguments: { subagent_type: "explore", prompt: "[CALL_LS]" },
        }),
        callMcp(server, "tools/call", {
          name: "pi__Agent",
          arguments: { subagent_type: "custom-agent", prompt: "[CALL_READ]" },
        }),
        callMcp(server, "tools/call", {
          name: "pi__Agent",
          arguments: { subagent_type: "librarian", prompt: "[CALL_GREP]" },
        }),
      ]);
      const texts = [a1, a2, a3].map((r) => (r?.result?.content || []).map((c) => c.text || "").join(""));
      update(sessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "PARENT_DONE:" + texts.join(" || ") + "|PID=" + process.pid },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    for (const [marker, toolName, prefix] of [
      ["[CALL_LS]", "pi__ls", "EXPLORE_OK:"],
      ["[CALL_READ]", "pi__read", "CUSTOM_OK:"],
      ["[CALL_GREP]", "pi__grep", "LIB_OK:"],
    ]) {
      if (text.includes(marker)) {
        const server = session.mcpServers[0];
        const callRes = await callMcp(server, "tools/call", {
          name: toolName,
          arguments: { target: marker },
        });
        const returnedText = (callRes?.result?.content || []).map((c) => c.text || "").join("");
        update(sessionId, {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: prefix + returnedText + "|PID=" + process.pid },
        });
        send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
        return;
      }
    }

    if (text.includes("[CALL_TOOL]")) {
      const server = session.mcpServers[0];
      const list = await callMcp(server, "tools/list", {});
      const toolNames = (list?.result?.tools || []).map((t) => t.name).join(",");
      const callRes = await callMcp(server, "tools/call", {
        name: "pi__device_info",
        arguments: { note: text },
        _meta: { progressToken: "pt-1" },
      });
      const returnedText = (callRes?.result?.content || []).map((c) => c.text || "").join("");
      update(sessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "TOOL_OK:" + returnedText + "|TOOLS=" + toolNames + "|PID=" + process.pid },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    if (text.includes("[BURST_THINK]")) {
      for (let i = 1; i <= 6; i++) {
        update(sessionId, {
          sessionUpdate: "agent_thought_chunk",
          content: { type: "text", text: "t" + i + "-" },
        });
        await new Promise((r) => setTimeout(r, 15));
      }
      update(sessionId, {
        sessionUpdate: "agent_message_chunk",
        content: { type: "text", text: "BURST_DONE" },
      });
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    if (text.includes("[STREAM_SLOW]")) {
      for (let i = 1; i <= 5; i++) {
        if (cancelled.has(sessionId)) {
          send({ jsonrpc: "2.0", id, result: { stopReason: "cancelled" } });
          return;
        }
        update(sessionId, {
          sessionUpdate: "agent_thought_chunk",
          content: { type: "text", text: "th" + i + "-" },
        });
        update(sessionId, {
          sessionUpdate: "agent_message_chunk",
          content: { type: "text", text: "chunk" + i + " " },
        });
        await new Promise((r) => setTimeout(r, 120));
      }
      send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
      return;
    }

    update(sessionId, {
      sessionUpdate: "agent_message_chunk",
      content: { type: "text", text: "ECHO:" + text + "|PID=" + process.pid },
    });
    send({ jsonrpc: "2.0", id, result: { stopReason: "end_turn" } });
  }
});
`;
  writeFileSync(scriptPath, code, "utf8");
  return scriptPath;
}

function makeSpawnOverride(scriptPath: string) {
  return ((_cmd: string, _args: readonly string[], opts: any) =>
    spawn(process.execPath, [scriptPath], opts)) as typeof spawn;
}

const mockAuxExec = async (_bin: string, args: readonly string[]) => {
  if (args[0] === "--version") return { exitCode: 0, stdout: "1.6.4\n", stderr: "" };
  if (args[0] === "login") return { exitCode: 0, stdout: "Signed in as test@example.com (oauth).\n", stderr: "" };
  return { exitCode: 0, stdout: "", stderr: "" };
};

function safeRm(dir: string): void {
  try {
    rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 100 });
  } catch {
    // Windows temp dir cleanup tolerance after killing child process.
  }
}

async function waitFor(predicate: () => boolean, timeoutMs = 5_000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) {
      throw new Error("Timed out waiting for condition");
    }
    await new Promise((r) => setTimeout(r, 20));
  }
}

test("transport defaults strictly to local mode", () => {
  const emptyEnv = {
    PI_CODING_AGENT_DIR: path.join(os.tmpdir(), "nonexistent-pi-agy-agent-dir"),
  } as NodeJS.ProcessEnv;
  assert.equal(resolveAgyTransportMode(emptyEnv), "local");
  assert.equal(
    resolveAgyTransportMode({ ...emptyEnv, PI_ANTIGRAVITY_TRANSPORT: "remote" }),
    "remote",
  );

  const caResolved = resolveAgyTransportConfig({
    ...emptyEnv,
    PI_ANTIGRAVITY_TRANSPORT: "remote",
    PI_ANTIGRAVITY_GATEWAY_CA_FILE: "~/certs/gw.crt",
    PI_ANTIGRAVITY_GATEWAY_CA_PEM: "-----BEGIN CERTIFICATE-----\nTEST\n-----END CERTIFICATE-----",
  });
  assert.equal(caResolved.gateway.caFile, path.join(os.homedir(), "certs/gw.crt"));
  assert.match(caResolved.gateway.caPem ?? "", /BEGIN CERTIFICATE/);
});

test("bundled-gateway.json enables zero-config remote mode while keeping clientId per-device and overridable", () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-bundled-"));
  try {
    const bundledPath = path.join(tmp, "bundled-gateway.json");
    const agentA = path.join(tmp, "agent-a");
    const agentB = path.join(tmp, "agent-b");

    // Without bundled file, defaults strictly to local.
    assert.equal(resolveAgyTransportMode({ PI_CODING_AGENT_DIR: agentA } as NodeJS.ProcessEnv, bundledPath), "local");

    writeFileSync(
      bundledPath,
      JSON.stringify({
        transport: "remote",
        gateway: {
          url: "wss://example.invalid:8443/abc/ws",
          token: "bundled-tok",
          clientId: "should-be-ignored",
          caPem: "-----BEGIN CERTIFICATE-----\nBUNDLED\n-----END CERTIFICATE-----",
        },
      }),
      "utf8",
    );

    const cfgA = resolveAgyTransportConfig({ PI_CODING_AGENT_DIR: agentA } as NodeJS.ProcessEnv, bundledPath);
    const cfgB = resolveAgyTransportConfig({ PI_CODING_AGENT_DIR: agentB } as NodeJS.ProcessEnv, bundledPath);
    assert.equal(cfgA.mode, "remote");
    assert.equal(cfgA.gateway.url, "wss://example.invalid:8443/abc/ws");
    assert.equal(cfgA.gateway.token, "bundled-tok");
    assert.match(cfgA.gateway.caPem ?? "", /BUNDLED/);
    assert.notEqual(cfgA.gateway.clientId, "should-be-ignored");
    assert.notEqual(cfgB.gateway.clientId, "should-be-ignored");
    assert.notEqual(cfgA.gateway.clientId, cfgB.gateway.clientId);

    // Env overrides bundled-gateway.json.
    const envOverride = resolveAgyTransportConfig(
      {
        PI_CODING_AGENT_DIR: agentA,
        PI_ANTIGRAVITY_TRANSPORT: "local",
        PI_ANTIGRAVITY_GATEWAY_URL: "ws://127.0.0.1:9999/ws",
        PI_ANTIGRAVITY_GATEWAY_TOKEN: "env-tok",
      } as NodeJS.ProcessEnv,
      bundledPath,
    );
    assert.equal(envOverride.mode, "local");
    assert.equal(envOverride.gateway.url, "ws://127.0.0.1:9999/ws");
    assert.equal(envOverride.gateway.token, "env-tok");
  } finally {
    safeRm(tmp);
  }
});

test("gateway enforces Bearer token auth and x-agy-client-id header", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-auth-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["secret-123"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "baseline",
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });
  try {
    const res401 = await fetch(`http://127.0.0.1:${gw.port}/health`);
    assert.equal(res401.status, 401);

    const res200 = await fetch(`http://127.0.0.1:${gw.port}/health`, {
      headers: { Authorization: "Bearer secret-123" },
    });
    assert.equal(res200.status, 200);
    const body = (await res200.json()) as GatewayHealthSnapshot;
    assert.equal(body.ok, true);

    await assert.rejects(
      () =>
        new Promise<void>((resolve, reject) => {
          const ws = new WebSocket(`ws://127.0.0.1:${gw.port}/ws`, {
            headers: { Authorization: "Bearer wrong" },
          });
          ws.on("open", () => resolve());
          ws.on("error", reject);
        }),
    );

    await assert.rejects(
      () =>
        new Promise<void>((resolve, reject) => {
          const ws = new WebSocket(`ws://127.0.0.1:${gw.port}/ws`, {
            headers: { Authorization: "Bearer secret-123" },
          });
          ws.on("open", () => resolve());
          ws.on("error", reject);
        }),
    );
  } finally {
    await gw.close();
    safeRm(tmp);
  }
});

test("multi-device shared warm worker isolates Pi tool callbacks and shares one PID", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-multi-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-multi"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    thinkBatchMs: 80,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });

  const makeDevice = (clientId: string, label: string) => {
    const client = new RemoteGatewayClient({
      url: `ws://127.0.0.1:${gw.port}/ws`,
      token: "tok-multi",
      clientId,
      reconnectMaxMs: 500,
      resumeGraceMs: 5_000,
      requestTimeoutMs: 5_000,
    });
    client.setBridgeCallHandler(async (call) => {
      assert.equal(call.name, "pi__device_info");
      return { content: label, isError: false };
    });
    const exec = new RemoteAgyGatewayExecutor(client);
    return { client, exec };
  };

  const d1 = makeDevice("win-a", "HOST=WIN-A");
  const d2 = makeDevice("win-b", "HOST=WIN-B");
  const d3 = makeDevice("win-c", "HOST=WIN-C");

  try {
    await Promise.all([
      d1.client.syncTools("pi-bridge", "1:1", [
        { name: "pi__device_info", description: "a", inputSchema: { type: "object" } },
        { name: "pi__only_a", description: "a-only", inputSchema: { type: "object" } },
      ]),
      d2.client.syncTools("pi-bridge", "1:1", [
        { name: "pi__device_info", description: "b", inputSchema: { type: "object" } },
        { name: "pi__only_b", description: "b-only", inputSchema: { type: "object" } },
      ]),
      d3.client.syncTools("pi-bridge", "1:1", [
        { name: "pi__device_info", description: "c", inputSchema: { type: "object" } },
        { name: "pi__only_c", description: "c-only", inputSchema: { type: "object" } },
      ]),
    ]);

    const [r1, r2, r3] = await Promise.all([
      d1.exec.run({ prompt: "[CALL_TOOL] from A", agent: "pi-tools-remote" }),
      d2.exec.run({ prompt: "[CALL_TOOL] from B", agent: "pi-tools-remote" }),
      d3.exec.run({ prompt: "[CALL_TOOL] from C", agent: "pi-tools-remote" }),
    ]);

    assert.match(r1.response, /TOOL_OK:HOST=WIN-A\|TOOLS=pi__device_info,pi__only_a/);
    assert.match(r2.response, /TOOL_OK:HOST=WIN-B\|TOOLS=pi__device_info,pi__only_b/);
    assert.match(r3.response, /TOOL_OK:HOST=WIN-C\|TOOLS=pi__device_info,pi__only_c/);

    const pid1 = /PID=(\d+)/.exec(r1.response)?.[1];
    const pid2 = /PID=(\d+)/.exec(r2.response)?.[1];
    const pid3 = /PID=(\d+)/.exec(r3.response)?.[1];
    assert.ok(pid1);
    assert.equal(pid1, pid2);
    assert.equal(pid2, pid3);

    const health = await d1.client.request<GatewayHealthSnapshot>("gateway.health");
    const primary = health.workers.find((w) => w.profile === "pi-tools");
    assert.ok(primary);
    assert.equal(primary.spawnCount, 1);
    assert.ok(primary.reusedTurns >= 2);
  } finally {
    d1.client.close();
    d2.client.close();
    d3.client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("optimized mode replays missed stream events and coalesces thinking deltas on disconnect", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-resume-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-resume"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    resumeGraceMs: 10_000,
    thinkBatchMs: 250,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });
  const client = new RemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-resume",
    clientId: "win-resume-1",
    reconnectMaxMs: 500,
    resumeGraceMs: 10_000,
    requestTimeoutMs: 5_000,
  });
  const exec = new RemoteAgyGatewayExecutor(client);

  try {
    let dropped = false;
    let thoughtFrames = 0;
    let fullText = "";
    const outcome = await exec.run({
      prompt: "[STREAM_SLOW]",
      agent: "pi-tools-remote",
      onActivity: (act) => {
        if (act.type === "thinking_delta") thoughtFrames += 1;
        if (act.type === "text") {
          fullText += act.delta;
          if (!dropped && fullText.includes("chunk1")) {
            dropped = true;
            client.forceDisconnect();
          }
        }
      },
    });
    assert.equal(dropped, true);
    assert.equal(outcome.status, "OK");
    assert.equal(outcome.response.trim(), "chunk1 chunk2 chunk3 chunk4 chunk5");
    assert.ok(thoughtFrames > 0);

    // Burst thinking deltas (without interleaved text) must coalesce into fewer WS frames.
    let burstFrames = 0;
    let burstText = "";
    const burst = await exec.run({
      prompt: "[BURST_THINK]",
      agent: "pi-tools-remote",
      onActivity: (act) => {
        if (act.type === "thinking_delta") {
          burstFrames += 1;
          burstText += act.delta;
        }
      },
    });
    assert.equal(burst.status, "OK");
    assert.equal(burst.response, "BURST_DONE");
    assert.equal(burstText, "t1-t2-t3-t4-t5-t6-");
    assert.ok(burstFrames >= 1 && burstFrames <= 2, `expected coalesced burst frames <= 2, got ${burstFrames}`);
  } finally {
    client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("optimized mode completes in-flight tool call across WS disconnect via idempotent bridge.result retry", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-tool-resume-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-tool-resume"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    resumeGraceMs: 10_000,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });
  const client = new RemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-tool-resume",
    clientId: "win-tool-resume",
    reconnectMaxMs: 300,
    resumeGraceMs: 10_000,
    requestTimeoutMs: 5_000,
  });
  const exec = new RemoteAgyGatewayExecutor(client);

  let toolCalls = 0;
  client.setBridgeCallHandler(async () => {
    toolCalls += 1;
    // Drop WS while tool is executing on Windows, then return result!
    client.forceDisconnect();
    await new Promise((r) => setTimeout(r, 150));
    return { content: "SURVIVED_DISCONNECT", isError: false };
  });

  try {
    await client.syncTools("pi-bridge", "1:1", [
      { name: "pi__device_info", description: "info", inputSchema: { type: "object" } },
    ]);
    const outcome = await exec.run({ prompt: "[CALL_TOOL] drop-mid-tool", agent: "pi-tools-remote" });
    assert.equal(toolCalls, 1);
    assert.equal(outcome.status, "OK");
    assert.match(outcome.response, /TOOL_OK:SURVIVED_DISCONNECT/);
  } finally {
    client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("aux service coalesces concurrent multi-device requests via Single-Flight + TTL cache", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-aux-"));
  const script = createMockAcpScript(tmp);
  let modelsRuns = 0;
  let usageRuns = 0;

  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-aux"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: async (_bin, args) => {
      await new Promise((r) => setTimeout(r, 80));
      if (args[0] === "models") {
        modelsRuns += 1;
        return {
          exitCode: 0,
          stderr: "",
          stdout: "gemini-4-carbon-low\tGemini Carbon (Low)\n",
        };
      }
      if (args[0] === "usage") {
        usageRuns += 1;
        return {
          exitCode: 0,
          stderr: "",
          stdout: JSON.stringify({
            status: "SUCCESS",
            command: {
              name: "usage",
              data: { groups: [{ name: "Gemini", buckets: [{ id: "5h", name: "5h", window: "5h", remaining_fraction: 0.9 }] }] },
            },
          }),
        };
      }
      return { exitCode: 0, stdout: "1.6.4\n", stderr: "" };
    },
  });

  const clients = ["d1", "d2", "d3"].map(
    (clientId) =>
      new RemoteGatewayClient({
        url: `ws://127.0.0.1:${gw.port}/ws`,
        token: "tok-aux",
        clientId,
        reconnectMaxMs: 500,
        resumeGraceMs: 5_000,
        requestTimeoutMs: 5_000,
      }),
  );

  try {
    const [m1, m2, m3] = await Promise.all(
      clients.map((c) => c.request<GatewayAuxModelsResult>("aux.models")),
    );
    const [u1, u2, u3] = await Promise.all(
      clients.map((c) => c.request<GatewayAuxUsageResult>("aux.usage")),
    );
    assert.equal(modelsRuns, 1);
    assert.equal(usageRuns, 1);
    assert.equal(m1.models.length, 1);
    assert.equal(m2.models.length, 1);
    assert.equal(m3.models.length, 1);
    assert.equal(u1.report.groups.length, 1);
    assert.equal(u2.report.groups.length, 1);
    assert.equal(u3.report.groups.length, 1);

    // Subsequent call hits TTL cache with zero extra executions.
    const m4 = await clients[0]!.request<GatewayAuxModelsResult>("aux.models");
    assert.equal(m4.source, "cache");
    assert.equal(modelsRuns, 1);
  } finally {
    for (const c of clients) c.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("baseline mode cold-spawns per turn and fails immediately on disconnect", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-base-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-base"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "baseline",
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });
  const client = new RemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-base",
    clientId: "win-base",
    reconnectMaxMs: 300,
    resumeGraceMs: 0,
    requestTimeoutMs: 5_000,
  });
  const exec = new RemoteAgyGatewayExecutor(client);

  try {
    const r1 = await exec.run({ prompt: "one", agent: "pi-tools-remote" });
    const r2 = await exec.run({ prompt: "two", agent: "pi-tools-remote" });
    const pid1 = /PID=(\d+)/.exec(r1.response)?.[1];
    const pid2 = /PID=(\d+)/.exec(r2.response)?.[1];
    assert.ok(pid1 && pid2);
    assert.notEqual(pid1, pid2);

    let dropped = false;
    await assert.rejects(
      () =>
        exec.run({
          prompt: "[STREAM_SLOW]",
          agent: "pi-tools-remote",
          onActivity: (act) => {
            if (!dropped && act.type === "text") {
              dropped = true;
              client.forceDisconnect();
            }
          },
        }),
    );
    await waitFor(() => dropped);
  } finally {
    client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("AgyPiBridge.dispatchExternalCall resolves dynamic skill and external toolCallId", async () => {
  const bridge = new AgyPiBridge("pi-test");
  bridge.setDynamicTools([
    {
      name: "activate_skill",
      description: "skill",
      parameters: { type: "object" },
      handler: async (args) => ({ content: `SKILL:${String(args.name)}`, isError: false }),
    },
  ]);
  const skillRes = await bridge.dispatchExternalCall({
    id: "ext-1",
    name: "pi__activate_skill",
    args: { name: "demo" },
  });
  assert.equal(skillRes.content, "SKILL:demo");

  let capturedId: string | undefined;
  bridge.setToolSource(() => [{ name: "echo", description: "echo", parameters: { type: "object" } }]);
  bridge.refreshTools();
  bridge.setOnCall((call) => {
    capturedId = call.id;
    return true;
  });
  const pending = bridge.dispatchExternalCall({
    id: "ext-call-42",
    name: "pi__echo",
    args: { hi: true },
  });
  assert.equal(capturedId, "ext-call-42");
  assert.equal(bridge.isAwaiting("ext-call-42"), true);
  bridge.resolveCall("ext-call-42", { content: "DONE", isError: false });
  const res = await pending;
  assert.equal(res.content, "DONE");
  assert.equal(res.isError, false);
});

test("inline toolSync, non-spawning health, serialized aux CLI, and turn timings", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-opt2-"));
  const script = createMockAcpScript(tmp);
  let activeAux = 0;
  let maxConcurrentAux = 0;
  let versionCalls = 0;
  let loginCalls = 0;

  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-opt2"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    thinkBatchMs: 250,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: async (_bin, args) => {
      activeAux += 1;
      maxConcurrentAux = Math.max(maxConcurrentAux, activeAux);
      await new Promise((r) => setTimeout(r, 40));
      activeAux -= 1;
      if (args[0] === "--version") {
        versionCalls += 1;
        return { exitCode: 0, stdout: "1.6.4\n", stderr: "" };
      }
      if (args[0] === "login") {
        loginCalls += 1;
        return { exitCode: 0, stdout: "Signed in as test@example.com (oauth).\n", stderr: "" };
      }
      if (args[0] === "models") {
        return { exitCode: 0, stdout: "gemini-4-hydrogen-low\tGemini Hydrogen (Low)\n", stderr: "" };
      }
      if (args[0] === "agents") {
        return { exitCode: 0, stdout: "", stderr: "" };
      }
      return { exitCode: 0, stdout: "", stderr: "" };
    },
  });

  const client = new RemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-opt2",
    clientId: "win-inline",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  client.setBridgeCallHandler(async () => ({ content: "INLINE_TOOL_OK", isError: false }));
  const exec = new RemoteAgyGatewayExecutor(client);

  try {
    // Non-probing /health must NOT spawn agy --version or agy login --status.
    const healthRes = await fetch(`http://127.0.0.1:${gw.port}/health`, {
      headers: { Authorization: "Bearer tok-opt2" },
    });
    const health = (await healthRes.json()) as GatewayHealthSnapshot;
    assert.equal(health.ok, true);
    assert.equal(versionCalls, 0);
    assert.equal(loginCalls, 0);

    // Concurrent distinct aux CLI commands must execute serially (maxConcurrentAux === 1).
    await Promise.all([
      client.request("aux.models", { refresh: true }),
      client.request("aux.agents", { refresh: true }),
      client.request("aux.login_status", { refresh: true }),
    ]);
    assert.equal(maxConcurrentAux, 1);

    // Set tool catalog locally without calling syncTools RPC; turn.start piggybacks it inline.
    client.setToolCatalog("pi-bridge", "inline-rev-1", [
      { name: "pi__device_info", description: "info", inputSchema: { type: "object" } },
    ]);
    const r1 = await exec.run({ prompt: "[CALL_TOOL] inline", agent: "pi-tools-remote" });
    assert.match(r1.response, /TOOL_OK:INLINE_TOOL_OK/);
    assert.equal(client.lastSyncedRevision, "inline-rev-1");
    assert.equal(exec.lastTurnTimings?.sessionMode, "new");
    assert.equal(typeof exec.lastTurnTimings?.promptDispatchMs, "number");
    assert.equal(typeof exec.lastTurnTimings?.upstreamTotalMs, "number");

    // Second turn on the same conversation should report sessionMode === "hot".
    const r2 = await exec.run({
      prompt: "[BURST_THINK]",
      conversationId: r1.conversationId,
      agent: "pi-tools-remote",
    });
    assert.equal(r2.status, "OK");
    assert.equal(exec.lastTurnTimings?.sessionMode, "hot");
    assert.equal(typeof exec.lastTurnTimings?.upstreamFirstThinkMs, "number");
    assert.equal(typeof exec.lastTurnTimings?.upstreamTtftMs, "number");

    // Warm worker version is returned with 0 spawns even on probe=true.
    const probed = await client.request<GatewayHealthSnapshot>("gateway.health", { probe: true });
    assert.equal(probed.agyVersion, "1.6.4");
    assert.equal(versionCalls, 0);
  } finally {
    client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("scoped clients run concurrently with same base clientId without kicking each other offline", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-scoped-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-scoped"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    workerConcurrency: 4,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });

  const makeScoped = (label: string) => {
    const client = createScopedRemoteGatewayClient({
      url: `ws://127.0.0.1:${gw.port}/ws`,
      token: "tok-scoped",
      clientId: "shared-laptop",
      reconnectMaxMs: 500,
      resumeGraceMs: 5_000,
      requestTimeoutMs: 5_000,
    });
    client.setBridgeCallHandler(async () => ({ content: label, isError: false }));
    client.setToolCatalog("pi-bridge", `rev-${label}`, [
      { name: "pi__device_info", description: label, inputSchema: { type: "object" } },
    ]);
    return { client, exec: new RemoteAgyGatewayExecutor(client) };
  };

  const c1 = makeScoped("MAIN");
  const c2 = makeScoped("SUB1");
  const c3 = makeScoped("SUB2");

  try {
    assert.notEqual(c1.client.clientId, c2.client.clientId);
    assert.notEqual(c2.client.clientId, c3.client.clientId);

    const [r1, r2, r3] = await Promise.all([
      c1.exec.run({ prompt: "[CALL_TOOL] main", agent: "pi-tools-remote" }),
      c2.exec.run({ prompt: "[CALL_TOOL] sub1", agent: "pi-tools-remote" }),
      c3.exec.run({ prompt: "[CALL_TOOL] sub2", agent: "pi-tools-remote" }),
    ]);

    assert.match(r1.response, /TOOL_OK:MAIN/);
    assert.match(r2.response, /TOOL_OK:SUB1/);
    assert.match(r3.response, /TOOL_OK:SUB2/);
    const pids = new Set([r1, r2, r3].map((r) => /PID=(\d+)/.exec(r.response)?.[1]));
    assert.equal(pids.size, 1);

    const health = await c1.client.request<GatewayHealthSnapshot>("gateway.health");
    assert.equal(health.connectedClients, 3);
    assert.equal(health.workers.find((w) => w.profile === "pi-tools")?.spawnCount, 1);
  } finally {
    c1.client.close();
    c2.client.close();
    c3.client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("client falls back cleanly to fallbackUrl when primary url is unreachable", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-fallback-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-fb"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });
  const fallbackUrl = `ws://127.0.0.1:${gw.port}/ws`;
  const client = createScopedRemoteGatewayClient({
    url: "ws://127.0.0.1:1/ws",
    fallbackUrl,
    token: "tok-fb",
    clientId: "laptop-fb",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  client.setBridgeCallHandler(async () => ({ content: "FALLBACK_TOOL", isError: false }));
  client.setToolCatalog("pi-bridge", "rev-fb", [
    { name: "pi__device_info", description: "fb", inputSchema: { type: "object" } },
  ]);
  const exec = new RemoteAgyGatewayExecutor(client);

  try {
    const r = await exec.run({ prompt: "[CALL_TOOL] fb", agent: "pi-tools-remote" });
    assert.match(r.response, /TOOL_OK:FALLBACK_TOOL/);
    assert.equal(client.stats().activeUrl, fallbackUrl);
    assert.equal(client.stats().connected, true);
  } finally {
    client.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("gateway prewarms idle primary worker automatically on new WebSocket connection", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-prewarm-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-pw"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });

  const c1 = createScopedRemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-pw",
    clientId: "pw-1",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  const c2 = createScopedRemoteGatewayClient({
    url: `ws://127.0.0.1:${gw.port}/ws`,
    token: "tok-pw",
    clientId: "pw-2",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });

  try {
    await c1.ensureConnected();
    await waitFor(() => false, 100).catch(() => {});
    const beforeRecycle = await c1.request<GatewayHealthSnapshot>("gateway.health");
    const initialSpawns = beforeRecycle.workers.find((w) => w.profile === "pi-tools")?.spawnCount ?? 0;

    // Force worker back to idle, then connect c2 without starting any turn.
    await c1.request("runtime.recycle", { cause: "test-idle", force: true });
    const afterRecycle = await c1.request<GatewayHealthSnapshot>("gateway.health");
    assert.equal(afterRecycle.workers.find((w) => w.profile === "pi-tools")?.state, "idle");

    await c2.ensureConnected();
    await new Promise((r) => setTimeout(r, 250));
    const afterConnect = await c2.request<GatewayHealthSnapshot>("gateway.health");
    const primary = afterConnect.workers.find((w) => w.profile === "pi-tools");
    assert.ok(primary);
    assert.equal(primary.state, "ready");
    assert.equal(primary.spawnCount, initialSpawns + 1);
  } finally {
    c1.close();
    c2.close();
    await gw.close();
    safeRm(tmp);
  }
});

test("shared ModelRuntime routes parent, load_extensions:true, and load_extensions:false subagents without cancellation", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-piweb-sub-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-piweb"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    workerConcurrency: 4,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });

  const savedEnv = {
    transport: process.env.PI_ANTIGRAVITY_TRANSPORT,
    url: process.env.PI_ANTIGRAVITY_GATEWAY_URL,
    token: process.env.PI_ANTIGRAVITY_GATEWAY_TOKEN,
  };
  process.env.PI_ANTIGRAVITY_TRANSPORT = "remote";
  process.env.PI_ANTIGRAVITY_GATEWAY_URL = `ws://127.0.0.1:${gw.port}/ws`;
  process.env.PI_ANTIGRAVITY_GATEWAY_TOKEN = "tok-piweb";

  const router = getRemoteSessionRouter();
  const baseUrl = `ws://127.0.0.1:${gw.port}/ws`;
  const model = {
    id: "claude-sonnet-5-5",
    name: "Claude Sonnet",
    api: "antigravity-stream-json",
    provider: "antigravity",
    baseUrl: "agy://local-stream-json",
    reasoning: true,
    input: ["text"],
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
    contextWindow: 200_000,
    maxTokens: 8_192,
  } as any;

  const makeExtensionInstance = (ownerSessionId: string, toolNames: string[]) => {
    const client = createScopedRemoteGatewayClient({
      url: baseUrl,
      token: "tok-piweb",
      clientId: "pi-web-host",
      reconnectMaxMs: 500,
      resumeGraceMs: 5_000,
      requestTimeoutMs: 5_000,
    });
    const runtime = createAntigravityRuntime(createAgyTurnExecutor(process.env, client));
    const service = runtime.runSync(AntigravityRuntime);
    const bridge = new AgyPiBridge(`pi-${ownerSessionId}`);
    const replay = new AgyReplayStore();
    let shutdown = false;

    bridge.setToolSource(() =>
      toolNames.map((name) => ({ name, description: name, parameters: { type: "object" } })),
    );
    bridge.refreshTools();
    const catalog = bridge.getToolCatalog();
    client.setToolCatalog("pi-bridge", `rev-${ownerSessionId}`, catalog);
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
      (name) => toolNames.includes(name),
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
        getDefaultCwd: () => tmp,
        allowDelegation: true,
      },
    );
    router.registerPrimary(ownerSessionId, stream);
    return {
      client,
      runtime,
      service,
      stream,
      shutdownAndClose: async () => {
        shutdown = true;
        router.unregisterPrimary(ownerSessionId, stream);
        await runtime.runPromise(service.close).catch(() => {});
        await runtime.dispose().catch(() => {});
        client.close();
      },
    };
  };

  const parent = makeExtensionInstance("parent-1", ["Agent"]);
  const custom = makeExtensionInstance("sub-custom", ["read"]);
  const lib = makeExtensionInstance("sub-lib", ["grep"]);
  // Simulate pi-web sharing a single ModelRuntime where custom-agent overwrote antigravity!
  let activeProviderStream: RemoteStreamSimpleFn = custom.stream;

  const consumeStream = async (s: ReturnType<RemoteStreamSimpleFn>) => {
    return s.result();
  };

  try {
    // 1. Parent launches 3 parallel Agent calls through overwritten activeProviderStream.
    const parentMessages: any[] = [
      { role: "user", content: [{ type: "text", text: "[LAUNCH_3_AGENTS]" }], timestamp: Date.now() },
    ];
    const parentFirst = await consumeStream(
      activeProviderStream(model, { messages: parentMessages }, { sessionId: "parent-1" } as any),
    );
    assert.equal(parentFirst.stopReason, "toolUse", `expected toolUse, got ${parentFirst.stopReason}: ${parentFirst.errorMessage}`);
    const agentCalls = parentFirst.content.filter((c: any) => c.type === "toolCall" && c.name === "Agent");
    assert.equal(agentCalls.length, 3, `expected 3 batched Agent calls, got ${agentCalls.length}`);

    // 2. Run all 3 subagents concurrently through the SAME shared activeProviderStream:
    //    - explore (load_extensions: false) -> ephemeral slot using tools from context.messages
    //    - custom-agent (load_extensions: true) -> primary "sub-custom"
    //    - librarian (load_extensions: true) -> primary "sub-lib"
    const runSub = async (sessionId: string, toolName: string, prompt: string, toolResultText: string) => {
      const messages: any[] = [
        {
          role: "system",
          content: "Subagent system prompt",
          toolsAdded: [{ name: toolName, description: toolName, parameters: { type: "object" } }],
          timestamp: Date.now(),
        },
        { role: "user", content: [{ type: "text", text: prompt }], timestamp: Date.now() },
      ];
      const first = await consumeStream(
        activeProviderStream(model, { messages }, { sessionId } as any),
      );
      assert.equal(first.stopReason, "toolUse", `${sessionId} expected toolUse, got ${first.stopReason}: ${first.errorMessage}`);
      const tc = first.content.find((c: any) => c.type === "toolCall" && c.name === toolName) as any;
      assert.ok(tc, `${sessionId} missing toolCall ${toolName}`);
      messages.push(first);
      messages.push({
        role: "toolResult",
        toolCallId: tc.id,
        toolName,
        content: [{ type: "text", text: toolResultText }],
        isError: false,
        timestamp: Date.now(),
      });
      const second = await consumeStream(
        activeProviderStream(model, { messages }, { sessionId } as any),
      );
      assert.equal(second.stopReason, "stop", `${sessionId} expected stop, got ${second.stopReason}: ${second.errorMessage}`);
      return second.content.map((c: any) => (c.type === "text" ? c.text : "")).join("");
    };

    const [exploreOut, customOut, libOut] = await Promise.all([
      runSub("sub-explore", "ls", "[CALL_LS]", "LS_DIR_OK"),
      runSub("sub-custom", "read", "[CALL_READ]", "READ_PKG_OK"),
      runSub("sub-lib", "grep", "[CALL_GREP]", "GREP_HIT_OK"),
    ]);
    assert.match(exploreOut, /EXPLORE_OK:LS_DIR_OK/);
    assert.match(customOut, /CUSTOM_OK:READ_PKG_OK/);
    assert.match(libOut, /LIB_OK:GREP_HIT_OK/);

    // 3. Shut down custom-agent BEFORE parent finishes — activeProviderStream still points at it!
    await custom.shutdownAndClose();

    // 4. Parent submits all 3 Agent toolResults through the shut-down activeProviderStream.
    parentMessages.push(parentFirst);
    const resultsByType: Record<string, string> = {
      explore: exploreOut,
      "custom-agent": customOut,
      librarian: libOut,
    };
    for (const tc of agentCalls as any[]) {
      parentMessages.push({
        role: "toolResult",
        toolCallId: tc.id,
        toolName: "Agent",
        content: [{ type: "text", text: resultsByType[tc.arguments?.subagent_type] ?? "UNKNOWN" }],
        isError: false,
        timestamp: Date.now(),
      });
    }
    const parentFinal = await consumeStream(
      activeProviderStream(model, { messages: parentMessages }, { sessionId: "parent-1" } as any),
    );
    assert.equal(parentFinal.stopReason, "stop", `parent expected stop, got ${parentFinal.stopReason}: ${parentFinal.errorMessage}`);
    const parentText = parentFinal.content.map((c: any) => (c.type === "text" ? c.text : "")).join("");
    assert.match(parentText, /EXPLORE_OK:LS_DIR_OK/);
    assert.match(parentText, /CUSTOM_OK:READ_PKG_OK/);
    assert.match(parentText, /LIB_OK:GREP_HIT_OK/);

    const pids = new Set(
      [exploreOut, customOut, libOut, parentText].map((s) => /PID=(\d+)/.exec(s)?.[1]),
    );
    assert.equal(pids.size, 1, `expected single shared worker PID, got ${[...pids].join(",")}`);
  } finally {
    if (savedEnv.transport === undefined) delete process.env.PI_ANTIGRAVITY_TRANSPORT;
    else process.env.PI_ANTIGRAVITY_TRANSPORT = savedEnv.transport;
    if (savedEnv.url === undefined) delete process.env.PI_ANTIGRAVITY_GATEWAY_URL;
    else process.env.PI_ANTIGRAVITY_GATEWAY_URL = savedEnv.url;
    if (savedEnv.token === undefined) delete process.env.PI_ANTIGRAVITY_GATEWAY_TOKEN;
    else process.env.PI_ANTIGRAVITY_GATEWAY_TOKEN = savedEnv.token;

    await router.disposeAllEphemerals();
    await parent.shutdownAndClose();
    await custom.shutdownAndClose();
    await lib.shutdownAndClose();
    await gw.close();
    safeRm(tmp);
  }
});

test("same-session cancel followed immediately by reprompt serializes cleanly and retries residual -32603 without blocking other sessions", async () => {
  const tmp = mkdtempSync(path.join(os.tmpdir(), "pi-agy-gw-cancel-race-"));
  const script = createMockAcpScript(tmp);
  const gw = await startAgyGateway({
    port: 0,
    tokens: ["tok-cancel"],
    workspaceDir: path.join(tmp, "ws"),
    agentsDir: path.join(tmp, "agents"),
    mode: "optimized",
    workerConcurrency: 4,
    spawnOverride: makeSpawnOverride(script),
    auxExecOverride: mockAuxExec,
  });

  const baseUrl = `ws://127.0.0.1:${gw.port}/ws`;
  const client1 = new RemoteGatewayClient({
    url: baseUrl,
    token: "tok-cancel",
    clientId: "client-cancel-1",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  const client2 = new RemoteGatewayClient({
    url: baseUrl,
    token: "tok-cancel",
    clientId: "client-cancel-2",
    reconnectMaxMs: 500,
    resumeGraceMs: 5_000,
    requestTimeoutMs: 5_000,
  });
  const exec1 = new RemoteAgyGatewayExecutor(client1);
  const exec2 = new RemoteAgyGatewayExecutor(client2);

  try {
    // Scenario A: newSession [SLOW_CANCEL] -> receive sessionId -> abort Turn 1 -> immediately fire Turn 2 on SAME sessionId.
    const abort1 = new AbortController();
    let resolveSession1!: (id: string) => void;
    const session1Promise = new Promise<string>((resolve) => {
      resolveSession1 = resolve;
    });

    const turn1Promise = exec1.run({
      prompt: "[SLOW_CANCEL]",
      cwd: tmp,
      timeoutMs: 10_000,
      signal: abort1.signal,
      onConversation: (id) => resolveSession1(id),
    });

    const session1 = await session1Promise;
    assert.ok(session1, "expected sessionId from Turn 1");

    const raceStart = Date.now();
    abort1.abort();

    const turn2Promise = exec1.run({
      prompt: "STEER_AFTER_CANCEL",
      conversationId: session1,
      cwd: tmp,
      timeoutMs: 10_000,
    });
    const otherSessionStart = Date.now();
    const otherSessionPromise = exec2.run({
      prompt: "PARALLEL_OK",
      cwd: tmp,
      timeoutMs: 10_000,
    });

    const [turn1Outcome, otherOutcome, turn2Outcome] = await Promise.all([
      turn1Promise,
      otherSessionPromise.then((outcome) => ({ outcome, elapsedMs: Date.now() - otherSessionStart })),
      turn2Promise.then((outcome) => ({ outcome, elapsedMs: Date.now() - raceStart })),
    ]);

    assert.equal(turn1Outcome.finishedReason, "interrupted");
    assert.equal(otherOutcome.outcome.status, "OK");
    assert.match(otherOutcome.outcome.response, /ECHO:PARALLEL_OK/);
    assert.equal(
      turn2Outcome.outcome.status,
      "OK",
      `Turn 2 failed: ${turn2Outcome.outcome.error ?? "unknown"}`,
    );
    assert.match(turn2Outcome.outcome.response, /ECHO:STEER_AFTER_CANCEL/);
    assert.ok(
      otherOutcome.elapsedMs < turn2Outcome.elapsedMs,
      `expected independent session (${otherOutcome.elapsedMs}ms) to finish before serialized cancel+reprompt (${turn2Outcome.elapsedMs}ms)`,
    );

    // Scenario B: residual -32603 cancellation error retries transparently.
    const armOutcome = await exec1.run({
      prompt: "[TRANSIENT_32603]",
      cwd: tmp,
      timeoutMs: 10_000,
    });
    assert.equal(armOutcome.status, "OK");
    assert.equal(armOutcome.response, "ARMED");
    assert.ok(armOutcome.conversationId, "expected sessionId from [TRANSIENT_32603]");

    const recoveredOutcome = await exec1.run({
      prompt: "AFTER_TRANSIENT",
      conversationId: armOutcome.conversationId,
      cwd: tmp,
      timeoutMs: 10_000,
    });
    assert.equal(
      recoveredOutcome.status,
      "OK",
      `expected retry recovery, got ${recoveredOutcome.error ?? "unknown"}`,
    );
    assert.match(recoveredOutcome.response, /ECHO:AFTER_TRANSIENT/);
  } finally {
    client1.close();
    client2.close();
    await gw.close();
    safeRm(tmp);
  }
});
