/**
 * Repeatable Windows -> SSH Tunnel -> `agy-gateway` -> `/root/.local/bin/agy`
 * benchmark script supporting A/B comparison between `baseline` and `optimized`.
 *
 * Usage:
 *   AGY_GATEWAY_TOKEN=... node --experimental-strip-types bench/run-benchmark.ts baseline
 *   AGY_GATEWAY_TOKEN=... node --experimental-strip-types bench/run-benchmark.ts optimized
 */

import { writeFileSync, mkdirSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import type {
  GatewayAuxModelsResult,
  GatewayAuxUsageResult,
  GatewayHealthSnapshot,
} from "../lib/gateway-protocol.ts";
import { RemoteGatewayClient } from "../lib/remote-gateway-client.ts";
import { RemoteAgyGatewayExecutor } from "../lib/remote-gateway-executor.ts";

const label = process.argv[2] || process.env.BENCH_LABEL || "run";
const url = process.env.AGY_GATEWAY_URL || "ws://127.0.0.1:18765/ws";
const token = process.env.AGY_GATEWAY_TOKEN || "";

if (!token) {
  console.error("Missing AGY_GATEWAY_TOKEN");
  process.exit(1);
}

function makeClient(clientId: string): RemoteGatewayClient {
  return new RemoteGatewayClient({
    url,
    token,
    clientId,
    reconnectMaxMs: 2_000,
    resumeGraceMs: 90_000,
    requestTimeoutMs: 45_000,
  });
}

function pickLightModel(models: Array<{ id: string }>, explicit?: string): string {
  if (explicit) return explicit;
  const preferred = [
    "gemini-4-hydrogen",
    "gemini-4-carbon",
    "gemini-helium",
    "gemini-4-neon",
  ];
  for (const id of preferred) {
    if (models.some((m) => m.id === id)) return id;
  }
  return models[0]?.id || "gemini-4-hydrogen";
}

function avg(values: number[]): number {
  if (values.length === 0) return 0;
  return Math.round(values.reduce((a, b) => a + b, 0) / values.length);
}

function median(values: number[]): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? Math.round((sorted[mid - 1]! + sorted[mid]!) / 2) : sorted[mid]!;
}

async function run(): Promise<void> {
  const createdConversationIds: string[] = [];
  const mainClient = makeClient(`bench-${label}-main-${randomUUID().slice(0, 6)}`);
  const mainExec = new RemoteAgyGatewayExecutor(mainClient);

  const report: Record<string, unknown> = {
    label,
    timestamp: new Date().toISOString(),
    url,
  };

  try {
    const initialHealth = await mainClient.request<GatewayHealthSnapshot>("gateway.health", { probe: true });
    report.gatewayMode = initialHealth.gatewayMode;
    report.initialHealth = {
      agyVersion: initialHealth.agyVersion,
      gatewayRssMb: initialHealth.gatewayRssMb,
      hostMemAvailableMb: initialHealth.hostMemAvailableMb,
      hostMemTotalMb: initialHealth.hostMemTotalMb,
      workerConcurrency: initialHealth.workerConcurrency,
      maxOpenSessions: initialHealth.maxOpenSessions,
      workers: initialHealth.workers,
    };
    console.log(`[bench:${label}] mode=${initialHealth.gatewayMode} agy=${initialHealth.agyVersion} avail=${initialHealth.hostMemAvailableMb}MB`);

    // 1. Multi-device concurrent aux queries (3 simulated Windows clients)
    const beforeAux = initialHealth.auxStats ?? {
      modelsExecCount: 0,
      modelsCacheHits: 0,
      usageExecCount: 0,
      usageCacheHits: 0,
      agentsExecCount: 0,
      agentsCacheHits: 0,
      loginExecCount: 0,
      loginCacheHits: 0,
    };
    const auxClients = [0, 1, 2].map((i) => makeClient(`bench-${label}-aux-${i}`));
    const auxStart = Date.now();
    const [modelsSettled, usageSettled] = await Promise.all([
      Promise.allSettled(auxClients.map((c) => c.request<GatewayAuxModelsResult>("aux.models", { refresh: false }))),
      Promise.allSettled(auxClients.map((c) => c.request<GatewayAuxUsageResult>("aux.usage", { refresh: false }))),
    ]);
    const auxWallMs = Date.now() - auxStart;
    for (const c of auxClients) c.close();
    const afterAuxHealth = await mainClient.request<GatewayHealthSnapshot>("gateway.health");
    const afterAux = afterAuxHealth.auxStats ?? beforeAux;

    const okModels = modelsSettled
      .filter((r): r is PromiseFulfilledResult<GatewayAuxModelsResult> => r.status === "fulfilled")
      .map((r) => r.value);
    const okUsage = usageSettled
      .filter((r): r is PromiseFulfilledResult<GatewayAuxUsageResult> => r.status === "fulfilled")
      .map((r) => r.value);
    const auxErrors = [...modelsSettled, ...usageSettled]
      .filter((r): r is PromiseRejectedResult => r.status === "rejected")
      .map((r) => (r.reason instanceof Error ? r.reason.message : String(r.reason)));

    const modelId = pickLightModel(okModels[0]?.models ?? [], process.env.BENCH_MODEL);
    report.modelId = modelId;
    report.auxMultiDevice = {
      clients: 3,
      wallMs: auxWallMs,
      modelsOk: okModels.length,
      usageOk: okUsage.length,
      failedCount: auxErrors.length,
      errors: auxErrors.slice(0, 4),
      modelsExecDelta: afterAux.modelsExecCount - beforeAux.modelsExecCount,
      modelsCacheHitDelta: afterAux.modelsCacheHits - beforeAux.modelsCacheHits,
      usageExecDelta: afterAux.usageExecCount - beforeAux.usageExecCount,
      usageCacheHitDelta: afterAux.usageCacheHits - beforeAux.usageCacheHits,
      modelCount: okModels[0]?.models.length ?? 0,
      usageGroups: okUsage[0]?.report.groups.length ?? 0,
      sources: {
        models: okModels.map((r) => r.source),
        usage: okUsage.map((r) => r.source),
      },
    };
    console.log(`[bench:${label}] 3-device aux wall=${auxWallMs}ms modelsOk=${okModels.length}/3 usageOk=${okUsage.length}/3 modelsExec=${afterAux.modelsExecCount - beforeAux.modelsExecCount} usageExec=${afterAux.usageExecCount - beforeAux.usageExecCount} model=${modelId}`);

    // 2. 3 consecutive short turns (TTFT & total latency & worker reuse)
    const turns: Array<{
      round: number;
      ttftMs: number;
      totalMs: number;
      workerPid?: number;
      workerRssMb?: number;
      status: string;
      responsePreview: string;
      error?: string;
    }> = [];
    let convId: string | undefined;
    for (let round = 1; round <= 3; round++) {
      const t0 = Date.now();
      let ttftMs = -1;
      try {
        const out = await mainExec.run({
          prompt: `Reply with ONLY the exact word: OK_${round}`,
          conversationId: convId,
          model: modelId,
          effort: "low",
          agent: "pi-tools-remote",
          onConversation: (cid) => {
            if (!convId) {
              convId = cid;
              createdConversationIds.push(cid);
            }
          },
          onActivity: (act) => {
            if (ttftMs < 0 && act.type === "text" && act.delta.trim()) {
              ttftMs = Date.now() - t0;
            }
          },
        });
        const totalMs = Date.now() - t0;
        const h = await mainClient.request<GatewayHealthSnapshot>("gateway.health");
        const w = h.workers.find((x) => x.profile === "pi-tools");
        turns.push({
          round,
          ttftMs,
          totalMs,
          workerPid: w?.pid,
          workerRssMb: w?.rssMb,
          status: out.status,
          responsePreview: out.response.trim().slice(0, 60),
          ...(out.error ? { error: out.error } : {}),
        });
        console.log(`[bench:${label}] round=${round} ttft=${ttftMs}ms total=${totalMs}ms pid=${w?.pid} rss=${w?.rssMb}MB text=${JSON.stringify(out.response.trim().slice(0, 40))}`);
      } catch (err) {
        const totalMs = Date.now() - t0;
        turns.push({
          round,
          ttftMs,
          totalMs,
          status: "ERROR",
          responsePreview: "",
          error: err instanceof Error ? err.message : String(err),
        });
        console.log(`[bench:${label}] round=${round} ERROR: ${err instanceof Error ? err.message : String(err)}`);
      }
    }
    report.chatTurns = {
      rounds: turns,
      ttftAvgMs: avg(turns.filter((t) => t.ttftMs > 0).map((t) => t.ttftMs)),
      ttftP50Ms: median(turns.filter((t) => t.ttftMs > 0).map((t) => t.ttftMs)),
      totalAvgMs: avg(turns.map((t) => t.totalMs)),
      totalP50Ms: median(turns.map((t) => t.totalMs)),
      distinctWorkerPids: [...new Set(turns.map((t) => t.workerPid).filter(Boolean))],
      maxWorkerRssMb: Math.max(0, ...turns.map((t) => t.workerRssMb ?? 0)),
    };

    // 3. Pi tools callback round-trip (Windows local execution via single WS)
    const toolClient = makeClient(`bench-${label}-tool-${randomUUID().slice(0, 6)}`);
    const toolExec = new RemoteAgyGatewayExecutor(toolClient);
    const localToken = `WIN_HOST_${os.hostname()}_${randomUUID().slice(0, 6)}`;
    let toolCallbackAt: number | undefined;
    let toolReturnedAt: number | undefined;
    let toolCalledCount = 0;

    toolClient.setBridgeCallHandler(async (call) => {
      toolCalledCount += 1;
      toolCallbackAt = Date.now();
      const result = { content: localToken, isError: false };
      toolReturnedAt = Date.now();
      return result;
    });
    await toolClient.syncTools("pi-bridge", "bench:1", [
      {
        name: "pi__get_windows_host_token",
        description: "Returns the verification token from the user's Windows machine. Call this tool once and reply with the exact token.",
        inputSchema: { type: "object", properties: {} },
        annotations: { readOnlyHint: true, destructiveHint: false },
        _meta: { "antigravity/alwaysLoad": true },
      },
    ]);

    const toolStart = Date.now();
    try {
      const toolOut = await toolExec.run({
        prompt: "Call the tool pi__get_windows_host_token once and reply with ONLY its returned token string.",
        model: modelId,
        effort: "low",
        agent: "pi-tools-remote",
        onConversation: (cid) => createdConversationIds.push(cid),
      });
      const toolTotalMs = Date.now() - toolStart;
      report.piToolRoundTrip = {
        ok: toolCalledCount > 0 && toolOut.response.includes(localToken),
        toolCalledCount,
        timeToCallbackMs: toolCallbackAt ? toolCallbackAt - toolStart : -1,
        callbackExecMs: toolCallbackAt && toolReturnedAt ? toolReturnedAt - toolCallbackAt : -1,
        totalMs: toolTotalMs,
        tokenMatched: toolOut.response.includes(localToken),
        responsePreview: toolOut.response.trim().slice(0, 100),
      };
      console.log(`[bench:${label}] tool-rt ok=${toolCalledCount > 0 && toolOut.response.includes(localToken)} calls=${toolCalledCount} total=${toolTotalMs}ms`);
    } catch (err) {
      report.piToolRoundTrip = {
        ok: false,
        toolCalledCount,
        totalMs: Date.now() - toolStart,
        error: err instanceof Error ? err.message : String(err),
      };
      console.log(`[bench:${label}] tool-rt ERROR: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      toolClient.close();
    }

    // 4. Mid-stream WS disconnect recovery test
    const dropClient = makeClient(`bench-${label}-drop-${randomUUID().slice(0, 6)}`);
    const dropExec = new RemoteAgyGatewayExecutor(dropClient);
    let dropped = false;
    let receivedText = "";
    const dropStart = Date.now();
    try {
      const dropOut = await dropExec.run({
        prompt: "Write a numbered list from 1 to 20, one short sentence per number, ending with the word FINISHED.",
        model: modelId,
        effort: "low",
        agent: "pi-tools-remote",
        onConversation: (cid) => createdConversationIds.push(cid),
        onActivity: (act) => {
          if (act.type === "text") {
            receivedText += act.delta;
            if (!dropped && receivedText.length >= 20) {
              dropped = true;
              dropClient.forceDisconnect();
            }
          }
        },
      });
      report.disconnectRecovery = {
        dropped,
        recovered: dropOut.status === "OK" && /FINISHED/i.test(dropOut.response || receivedText),
        status: dropOut.status,
        totalMs: Date.now() - dropStart,
        reconnectCount: dropClient.stats().reconnectCount,
        responseLen: (dropOut.response || receivedText).length,
        hasFinishedMarker: /FINISHED/i.test(dropOut.response || receivedText),
      };
      console.log(`[bench:${label}] disconnect dropped=${dropped} recovered=${report.disconnectRecovery && (report.disconnectRecovery as any).recovered} reconnects=${dropClient.stats().reconnectCount}`);
    } catch (err) {
      report.disconnectRecovery = {
        dropped,
        recovered: false,
        totalMs: Date.now() - dropStart,
        reconnectCount: dropClient.stats().reconnectCount,
        error: err instanceof Error ? err.message : String(err),
      };
      console.log(`[bench:${label}] disconnect dropped=${dropped} FAILED: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      dropClient.close();
    }

    const finalHealth = await mainClient.request<GatewayHealthSnapshot>("gateway.health");
    report.finalHealth = {
      gatewayRssMb: finalHealth.gatewayRssMb,
      hostMemAvailableMb: finalHealth.hostMemAvailableMb,
      workers: finalHealth.workers,
      auxStats: finalHealth.auxStats,
    };

    // Cleanup temporary conversations created during benchmark
    const uniqueCids = [...new Set(createdConversationIds)];
    for (const cid of uniqueCids) {
      await mainClient.request("conv.delete", { conversationId: cid }).catch(() => {});
    }
    report.cleanedConversations = uniqueCids.length;
  } finally {
    mainClient.close();
  }

  mkdirSync(path.join(process.cwd(), "bench"), { recursive: true });
  const outPath = path.join(process.cwd(), "bench", `results-${label}.json`);
  writeFileSync(outPath, `${JSON.stringify(report, null, 2)}\n`, "utf8");
  console.log(`[bench:${label}] saved ${outPath}`);
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
