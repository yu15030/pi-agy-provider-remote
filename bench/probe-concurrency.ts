import { randomUUID } from "node:crypto";
import type { GatewayHealthSnapshot } from "../lib/gateway-protocol.ts";
import { RemoteGatewayClient } from "../lib/remote-gateway-client.ts";
import { RemoteAgyGatewayExecutor } from "../lib/remote-gateway-executor.ts";

const url = process.env.AGY_GATEWAY_URL || "ws://127.0.0.1:18765/ws";
const token = process.env.AGY_GATEWAY_TOKEN || "";
const model = process.env.BENCH_MODEL || "gemini-4-hydrogen";

if (!token) {
  console.error("Missing AGY_GATEWAY_TOKEN");
  process.exit(1);
}

const makeClient = (id: string) =>
  new RemoteGatewayClient({
    url,
    token,
    clientId: id,
    reconnectMaxMs: 2_000,
    resumeGraceMs: 60_000,
    requestTimeoutMs: 45_000,
  });

const c1 = makeClient(`probe-c1-${randomUUID().slice(0, 6)}`);
const c2 = makeClient(`probe-c2-${randomUUID().slice(0, 6)}`);
const e1 = new RemoteAgyGatewayExecutor(c1);
const e2 = new RemoteAgyGatewayExecutor(c2);
const created: string[] = [];

try {
  const t0 = Date.now();
  const [r1, r2] = await Promise.all([
    e1.run({
      prompt: "Reply with ONLY: CONC_ALPHA",
      model,
      effort: "low",
      agent: "pi-tools-remote",
      onConversation: (cid) => created.push(cid),
    }),
    e2.run({
      prompt: "Reply with ONLY: CONC_BETA",
      model,
      effort: "low",
      agent: "pi-tools-remote",
      onConversation: (cid) => created.push(cid),
    }),
  ]);
  const wallMs = Date.now() - t0;
  const h = await c1.request<GatewayHealthSnapshot>("gateway.health");
  const primary = h.workers.find((w) => w.profile === "pi-tools");
  console.log(
    JSON.stringify(
      {
        workerConcurrency: h.workerConcurrency,
        wallMs,
        r1: { status: r1.status, text: r1.response.trim(), ok: r1.response.includes("CONC_ALPHA") },
        r2: { status: r2.status, text: r2.response.trim(), ok: r2.response.includes("CONC_BETA") },
        primaryWorker: primary,
        hostMemAvailableMb: h.hostMemAvailableMb,
      },
      null,
      2,
    ),
  );
  for (const cid of [...new Set(created)]) {
    await c1.request("conv.delete", { conversationId: cid }).catch(() => {});
  }
} finally {
  c1.close();
  c2.close();
}
