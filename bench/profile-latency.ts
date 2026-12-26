/**
 * Public WSS multi-turn latency profiler for `agy-gateway`.
 * Reads gateway URL and token from `~/.pi/agent/settings.json` without printing them.
 *
 * Measures:
 * - WS handshake duration
 * - 5x empty RPC RTT (`gateway.health` with `probe: false`, 0 subprocess spawns)
 * - 5 consecutive turns in the same conversation for `claude-sonnet-5-5` (low)
 * - 5 consecutive turns in the same conversation for `gemini-4-hydrogen` (low)
 * - 1 turn with a local Pi tool callback (`pi__bench_echo`) via inline `toolSync`
 * - Exact server `timings` and % breakdown of each request
 */

import { readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import type { GatewayHealthSnapshot, GatewayTurnTimings } from "../lib/gateway-protocol.ts";
import { RemoteGatewayClient } from "../lib/remote-gateway-client.ts";
import { RemoteAgyGatewayExecutor } from "../lib/remote-gateway-executor.ts";

interface TurnProfile {
  label: string;
  model: string;
  effort: string;
  turnIndex: number;
  status: string;
  error?: string;
  responsePreview: string;
  clientWallFirstThinkMs?: number;
  clientWallTtftMs?: number;
  clientWallTotalMs: number;
  toolCallCount: number;
  toolExecMs: number;
  timings?: GatewayTurnTimings;
  breakdown?: {
    relayTransportMs: number;
    gatewaySetupMs: number;
    upstreamTtftMs: number;
    streamingDecodeMs: number;
    relayPct: number;
    gatewaySetupPct: number;
    upstreamTtftPct: number;
    streamingDecodePct: number;
  };
}

function loadGatewaySettings(): { url: string; token: string; caFile?: string; caPem?: string } {
  const settingsPath = path.join(os.homedir(), ".pi", "agent", "settings.json");
  const raw = JSON.parse(readFileSync(settingsPath, "utf8")) as {
    antigravity?: { gateway?: { url?: string; token?: string; caFile?: string; caPem?: string } };
  };
  const url = raw.antigravity?.gateway?.url?.trim();
  const token = raw.antigravity?.gateway?.token?.trim();
  if (!url || !token) {
    throw new Error("Missing antigravity.gateway.url/token in ~/.pi/agent/settings.json");
  }
  let caFile = raw.antigravity?.gateway?.caFile?.trim() || undefined;
  if (caFile && (caFile === "~" || caFile.startsWith("~/") || caFile.startsWith("~\\"))) {
    caFile = path.join(os.homedir(), caFile.slice(2));
  }
  const caPem = raw.antigravity?.gateway?.caPem?.trim() || undefined;
  return { url, token, ...(caFile ? { caFile } : {}), ...(caPem ? { caPem } : {}) };
}

function median(values: number[]): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? Math.round((sorted[mid - 1]! + sorted[mid]!) / 2) : sorted[mid]!;
}

function avg(values: number[]): number {
  if (values.length === 0) return 0;
  return Math.round(values.reduce((s, v) => s + v, 0) / values.length);
}

function computeBreakdown(
  totalWallMs: number,
  timings: GatewayTurnTimings | undefined,
): TurnProfile["breakdown"] {
  if (!timings || totalWallMs <= 0) return undefined;
  const gatewaySetupMs = Math.max(0, timings.promptDispatchMs ?? 0);
  const upstreamTotalMs = Math.max(0, timings.upstreamTotalMs ?? 0);
  const upstreamTtftMs = Math.max(
    0,
    timings.upstreamTtftMs !== undefined ? timings.upstreamTtftMs : upstreamTotalMs,
  );
  const streamingDecodeMs = Math.max(0, upstreamTotalMs - upstreamTtftMs);
  const relayTransportMs = Math.max(0, totalWallMs - gatewaySetupMs - upstreamTotalMs);
  const denom = relayTransportMs + gatewaySetupMs + upstreamTtftMs + streamingDecodeMs || 1;
  const pct = (v: number) => Math.round((v / denom) * 1000) / 10;
  return {
    relayTransportMs,
    gatewaySetupMs,
    upstreamTtftMs,
    streamingDecodeMs,
    relayPct: pct(relayTransportMs),
    gatewaySetupPct: pct(gatewaySetupMs),
    upstreamTtftPct: pct(upstreamTtftMs),
    streamingDecodePct: pct(streamingDecodeMs),
  };
}

async function main() {
  const { url, token, caFile, caPem } = loadGatewaySettings();
  const tag = process.argv[2]?.trim();
  const clientId = `bench-profile-${Date.now()}`;
  const client = new RemoteGatewayClient({
    url,
    token,
    clientId,
    ...(caFile ? { caFile } : {}),
    ...(caPem ? { caPem } : {}),
    reconnectMaxMs: 2_000,
    resumeGraceMs: 30_000,
    requestTimeoutMs: 30_000,
  });

  let activeToolCalls = 0;
  let activeToolExecMs = 0;
  client.setBridgeCallHandler(async (call) => {
    const t0 = Date.now();
    activeToolCalls += 1;
    const text = typeof call.args?.text === "string" ? call.args.text : "EMPTY";
    activeToolExecMs += Date.now() - t0;
    return { content: `ECHO:${text}`, isError: false };
  });

  // Register tool catalog locally so Turn 1 piggybacks it inline on turn.start.
  client.setToolCatalog("pi-bridge", "bench-inline-v1", [
    {
      name: "pi__bench_echo",
      description: "Echo input text back to verify local Windows tool execution.",
      inputSchema: {
        type: "object",
        properties: { text: { type: "string" } },
        required: ["text"],
      },
    },
  ]);

  const exec = new RemoteAgyGatewayExecutor(client);
  const tempConvIds: string[] = [];

  try {
    const wsT0 = Date.now();
    await client.ensureConnected();
    const wsHandshakeMs = Date.now() - wsT0;

    // 5x empty RPC RTT (non-probing /health, zero spawns).
    const rtts: number[] = [];
    let initialHealth: GatewayHealthSnapshot | undefined;
    for (let i = 0; i < 5; i++) {
      const t0 = Date.now();
      const h = await client.request<GatewayHealthSnapshot>("gateway.health", { probe: false });
      rtts.push(Date.now() - t0);
      if (i === 0) initialHealth = h;
    }

    const runTurn = async (opts: {
      label: string;
      model: string;
      effort: "low" | "medium" | "high" | "xhigh";
      turnIndex: number;
      conversationId?: string;
      prompt: string;
    }): Promise<{ profile: TurnProfile; conversationId?: string }> => {
      activeToolCalls = 0;
      activeToolExecMs = 0;
      let firstThinkAt: number | undefined;
      let firstTextAt: number | undefined;
      const t0 = Date.now();
      const outcome = await exec.run({
        prompt: opts.prompt,
        agent: "pi-tools-remote",
        model: opts.model,
        effort: opts.effort,
        ...(opts.conversationId ? { conversationId: opts.conversationId } : {}),
        onActivity: (act) => {
          if (act.type === "thinking_delta" && act.delta && firstThinkAt === undefined) {
            firstThinkAt = Date.now();
          }
          if (act.type === "text" && act.delta && firstTextAt === undefined) {
            firstTextAt = Date.now();
          }
        },
      });
      const totalWallMs = Date.now() - t0;
      const timings = exec.lastTurnTimings;
      const profile: TurnProfile = {
        label: opts.label,
        model: opts.model,
        effort: opts.effort,
        turnIndex: opts.turnIndex,
        status: outcome.status,
        ...(outcome.error ? { error: outcome.error } : {}),
        responsePreview: outcome.response.replace(/\s+/g, " ").trim().slice(0, 80),
        ...(firstThinkAt !== undefined ? { clientWallFirstThinkMs: firstThinkAt - t0 } : {}),
        ...(firstTextAt !== undefined ? { clientWallTtftMs: firstTextAt - t0 } : {}),
        clientWallTotalMs: totalWallMs,
        toolCallCount: activeToolCalls,
        toolExecMs: activeToolExecMs,
        timings,
        breakdown: computeBreakdown(totalWallMs, timings),
      };
      return { profile, conversationId: outcome.conversationId };
    };

    const turns: TurnProfile[] = [];

    // Series 1: 5 consecutive turns on claude-sonnet-5-5 (low)
    let sonnetCid: string | undefined;
    for (let i = 1; i <= 5; i++) {
      const prompt =
        i === 1
          ? "Remember codeword ALPHA-7. Reply with one short sentence confirming turn 1."
          : i === 5
            ? "What was the codeword from turn 1? Reply with one short sentence confirming turn 5."
            : `Reply with one short sentence (about 10 to 14 words) confirming turn ${i}.`;
      const res = await runTurn({
        label: `sonnet-t${i}`,
        model: "claude-sonnet-5-5",
        effort: "low",
        turnIndex: i,
        conversationId: sonnetCid,
        prompt,
      });
      turns.push(res.profile);
      if (i === 1 && res.conversationId) {
        sonnetCid = res.conversationId;
        tempConvIds.push(sonnetCid);
      }
      if (res.profile.status !== "OK") {
        console.error(`WARN: ${res.profile.label} status=${res.profile.status} err=${res.profile.error}`);
      }
    }

    // Series 2: 5 consecutive turns on gemini-4-hydrogen (low)
    let geminiCid: string | undefined;
    for (let i = 1; i <= 5; i++) {
      const prompt =
        i === 1
          ? "Remember codeword BETA-9. Reply with one short sentence confirming turn 1."
          : i === 5
            ? "What was the codeword from turn 1? Reply with one short sentence confirming turn 5."
            : `Reply with one short sentence (about 10 to 14 words) confirming turn ${i}.`;
      const res = await runTurn({
        label: `gemini-t${i}`,
        model: "gemini-4-hydrogen",
        effort: "low",
        turnIndex: i,
        conversationId: geminiCid,
        prompt,
      });
      turns.push(res.profile);
      if (i === 1 && res.conversationId) {
        geminiCid = res.conversationId;
        tempConvIds.push(geminiCid);
      }
      if (res.profile.status !== "OK") {
        console.error(`WARN: ${res.profile.label} status=${res.profile.status} err=${res.profile.error}`);
      }
    }

    // Series 3: 1 turn with local tool callback on claude-sonnet-5-5 (low)
    const toolRes = await runTurn({
      label: "sonnet-tool-1",
      model: "claude-sonnet-5-5",
      effort: "low",
      turnIndex: 1,
      prompt: 'Call the tool pi__bench_echo with text="TOOL_LATENCY_OK" and reply with ONLY the exact output returned by the tool.',
    });
    turns.push(toolRes.profile);
    if (toolRes.conversationId) tempConvIds.push(toolRes.conversationId);

    const finalHealth = await client.request<GatewayHealthSnapshot>("gateway.health", {
      probe: false,
    });

    // Clean up temporary conversations.
    for (const cid of tempConvIds) {
      await client.request("conv.delete", { conversationId: cid }).catch(() => {});
    }

    const report = {
      timestamp: new Date().toISOString(),
      wsHandshakeMs,
      emptyRpcRttsMs: rtts,
      emptyRpcAvgMs: avg(rtts),
      emptyRpcP50Ms: median(rtts),
      inlineToolSyncRevision: client.lastSyncedRevision,
      initialHealth: {
        gatewayMode: initialHealth?.gatewayMode,
        agyVersion: initialHealth?.agyVersion,
        hostMemAvailableMb: initialHealth?.hostMemAvailableMb,
        hostMemTotalMb: initialHealth?.hostMemTotalMb,
        gatewayRssMb: initialHealth?.gatewayRssMb,
        workers: initialHealth?.workers,
        auxStats: initialHealth?.auxStats,
      },
      finalHealth: {
        hostMemAvailableMb: finalHealth.hostMemAvailableMb,
        hostMemTotalMb: finalHealth.hostMemTotalMb,
        gatewayRssMb: finalHealth.gatewayRssMb,
        workers: finalHealth.workers,
        auxStats: finalHealth.auxStats,
      },
      turns,
    };

    const outFile = tag ? `profile-latency-${tag}-results.json` : "profile-latency-results.json";
    const outPath = path.join(process.cwd(), "bench", outFile);
    writeFileSync(outPath, JSON.stringify(report, null, 2), "utf8");
    console.log(JSON.stringify(report, null, 2));
  } finally {
    client.close();
  }
}

main().catch((err) => {
  console.error("PROFILE_ERROR:", err instanceof Error ? err.message : String(err));
  process.exit(1);
});
