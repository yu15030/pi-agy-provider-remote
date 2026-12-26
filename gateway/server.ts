/**
 * `agy-gateway` — lightweight multi-device WebSocket gateway for `pi-agy-provider`.
 *
 * Binds strictly to loopback (default `127.0.0.1:18765`), enforces constant-time
 * Bearer token authentication, shares a single warm `agy acp` worker pool across
 * multiple Windows Pi clients, routes per-client Pi tool callbacks through one
 * local HTTP MCP proxy (`/mcp/:clientId`), streams server-side thinking/steps/usage,
 * and supports reconnect replay via monotonic `seq`.
 */

import { timingSafeEqual } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { pathToFileURL } from "node:url";
import { WebSocket, WebSocketServer } from "ws";
import {
  GATEWAY_DEFAULT_WS_PATH,
  GATEWAY_PROTOCOL_VERSION,
  type GatewayClientFrame,
  type GatewayHealthSnapshot,
  type GatewayRequestFrame,
  type GatewayResponseFrame,
  type GatewayServerFrame,
  type GatewaySyncToolsParams,
  type GatewayTurnStartParams,
} from "../lib/gateway-protocol.ts";
import { AcpWorkerPool, readLinuxHostMemory } from "./acp-pool.ts";
import { GatewayAuxService } from "./aux-service.ts";
import { loadGatewayConfig, type GatewayConfig } from "./config.ts";
import { RemoteMcpProxy } from "./remote-mcp-proxy.ts";
import { ensureGatewayStaticAgents } from "./static-agents.ts";
import { GatewayTurnManager } from "./turn-manager.ts";

interface ConnectedClient {
  clientId: string;
  ws: WebSocket;
  isAlive: boolean;
  connectedAt: number;
}

function tokenMatches(provided: string, allowedTokens: readonly string[]): boolean {
  if (allowedTokens.length === 0) return false;
  const a = Buffer.from(provided);
  let matched = false;
  for (const token of allowedTokens) {
    const b = Buffer.from(token);
    if (a.length === b.length && timingSafeEqual(a, b)) {
      matched = true;
    }
  }
  return matched;
}

function extractBearerToken(req: IncomingMessage): string | undefined {
  const header = req.headers.authorization;
  if (typeof header === "string" && header.startsWith("Bearer ")) {
    return header.slice(7).trim();
  }
  return undefined;
}

function extractClientId(req: IncomingMessage): string | undefined {
  const rawHeader = req.headers["x-agy-client-id"];
  if (typeof rawHeader === "string" && rawHeader.trim()) {
    return rawHeader.trim().slice(0, 128);
  }
  return undefined;
}

export interface AgyGatewayServerInstance {
  readonly port: number;
  readonly host: string;
  readonly mcpProxyPort: number;
  readonly config: GatewayConfig;
  readonly close: () => Promise<void>;
}

export async function startAgyGateway(
  customConfig?: Partial<GatewayConfig>,
): Promise<AgyGatewayServerInstance> {
  const config: GatewayConfig = { ...loadGatewayConfig(), ...(customConfig ?? {}) };
  if (config.tokens.length === 0) {
    throw new Error("AGY_GATEWAY_TOKEN must be set (comma-separated tokens supported).");
  }

  await mkdir(config.workspaceDir, { recursive: true, mode: 0o700 });
  const agents = await ensureGatewayStaticAgents(config.agentsDir, { includeUpdateSteps: true });

  const mcpProxy = new RemoteMcpProxy({
    callTimeoutMs: config.bridgeCallTimeoutMs,
    progressKeepaliveMs: config.bridgeProgressKeepaliveMs,
  });
  const mcpProxyPort = await mcpProxy.start();

  const pool = new AcpWorkerPool(agents.discoveryDir, config);
  const aux = new GatewayAuxService(config, pool);
  const clients = new Map<string, ConnectedClient>();
  const startedAt = Date.now();

  const sendToClient = (clientId: string, frame: GatewayServerFrame): boolean => {
    const conn = clients.get(clientId);
    if (!conn || conn.ws.readyState !== WebSocket.OPEN) return false;
    try {
      conn.ws.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  };

  const turnManager = new GatewayTurnManager({
    pool,
    mcpProxy,
    config,
    sendToClient,
  });

  const buildHealth = async (probe = false): Promise<GatewayHealthSnapshot> => {
    const agyVersion = probe
      ? await aux.getVersion()
      : (pool.primaryVersion() ?? aux.getCachedVersion());
    const loginStatus = probe
      ? (await aux.getLoginStatus(false)).status
      : aux.getCachedLoginStatus();
    const hostMem = readLinuxHostMemory();
    return {
      ok: true,
      gatewayMode: config.mode,
      protocolVersion: GATEWAY_PROTOCOL_VERSION,
      uptimeMs: Date.now() - startedAt,
      agyBinary: config.agyBinary,
      agyVersion,
      agyLogin: loginStatus,
      connectedClients: clients.size,
      activeTurns: turnManager.activeCount,
      detachedTurns: turnManager.detachedCount,
      maxWorkers: config.maxWorkers,
      workerConcurrency: config.workerConcurrency,
      maxOpenSessions: config.maxOpenSessions,
      workers: pool.health(),
      hostMemTotalMb: hostMem.totalMb,
      hostMemAvailableMb: hostMem.availableMb,
      gatewayRssMb: Math.round((process.memoryUsage().rss / (1024 * 1024)) * 10) / 10,
      auxStats: { ...aux.stats },
      mcpProxyPort,
      acpCapabilities: pool.primaryCapabilities(),
      authMethods: pool.primaryAuthMethods(),
      timestamp: new Date().toISOString(),
    };
  };

  const sendResponse = (clientId: string, ws: WebSocket, frame: GatewayResponseFrame): void => {
    if (ws.readyState !== WebSocket.OPEN) return;
    try {
      ws.send(JSON.stringify(frame));
    } catch {
      // Ignore write errors on dying sockets; disconnect handler handles grace.
    }
    void clientId;
  };

  const handleRequest = async (
    clientId: string,
    ws: WebSocket,
    req: GatewayRequestFrame,
  ): Promise<void> => {
    const p = req.params ?? {};
    try {
      let result: unknown;
      switch (req.method) {
        case "gateway.health":
          result = await buildHealth(Boolean(p.probe));
          break;
        case "bridge.sync_tools": {
          const payload = p as unknown as GatewaySyncToolsParams;
          const synced = mcpProxy.syncClientTools(clientId, {
            serverName: payload.serverName,
            revision: payload.revision,
            tools: Array.isArray(payload.tools) ? payload.tools : [],
          });
          result = {
            accepted: true,
            revision: payload.revision,
            toolCount: synced.toolCount,
            changed: synced.changed,
          };
          break;
        }
        case "turn.start": {
          const payload = p as unknown as GatewayTurnStartParams;
          if (payload.toolSync) {
            mcpProxy.syncClientTools(clientId, {
              serverName: payload.toolSync.serverName,
              revision: payload.toolSync.revision,
              tools: Array.isArray(payload.toolSync.tools) ? payload.toolSync.tools : [],
            });
          }
          const started = turnManager.startTurn(clientId, payload);
          result = {
            turnId: payload.turnId,
            accepted: true,
            gatewayMode: config.mode,
            workerPid: started.workerPid,
          };
          break;
        }
        case "turn.resume": {
          const turnId = String(p.turnId ?? "");
          const lastSeq = Number(p.lastSeq ?? 0);
          result = turnManager.resumeTurn(clientId, turnId, lastSeq);
          break;
        }
        case "aux.models":
          result = await aux.getModels(Boolean(p.refresh));
          break;
        case "aux.usage":
          result = await aux.getUsage(Boolean(p.refresh));
          break;
        case "aux.agents":
          result = await aux.getAgents(Boolean(p.refresh));
          break;
        case "aux.login_status":
          result = await aux.getLoginStatus(Boolean(p.refresh));
          break;
        case "conv.exists":
          result = { exists: await aux.convExists(String(p.conversationId ?? "")) };
          break;
        case "conv.steps":
          result = { steps: aux.convSteps(String(p.conversationId ?? "")) };
          break;
        case "conv.metadata":
          result = await aux.convMetadata(String(p.conversationId ?? ""));
          break;
        case "conv.title":
          result = {
            updated: await aux.convTitle(String(p.conversationId ?? ""), String(p.title ?? "")),
          };
          break;
        case "conv.delete":
          result = {
            deleted: await aux.convDelete(String(p.conversationId ?? "")),
          };
          break;
        case "conv.fork":
          result = {
            conversationId: await aux.convFork(
              String(p.conversationId ?? ""),
              typeof p.forkMessageId === "string" ? p.forkMessageId : undefined,
            ),
          };
          break;
        case "runtime.reset": {
          const cid = typeof p.conversationId === "string" ? p.conversationId : undefined;
          if (cid) {
            await pool.closeSessionIfIdle(cid);
          } else {
            await pool.closeClientSessions(clientId);
          }
          result = { ok: true };
          break;
        }
        case "runtime.recycle": {
          const force = Boolean(p.force);
          if (force || turnManager.activeCount === 0) {
            await pool.recycleAll(typeof p.cause === "string" ? p.cause : "rpc");
            result = { recycled: true };
          } else {
            await pool.closeClientSessions(clientId);
            result = { recycled: false, reason: "active-turns-present" };
          }
          break;
        }
        default:
          throw new Error(`Unknown RPC method: ${String(req.method)}`);
      }
      sendResponse(clientId, ws, { type: "res", id: req.id, ok: true, result });
    } catch (err) {
      sendResponse(clientId, ws, {
        type: "res",
        id: req.id,
        ok: false,
        error: {
          code: "GATEWAY_ERROR",
          message: err instanceof Error ? err.message : String(err),
        },
      });
    }
  };

  const httpServer: Server = createServer((req, res) => {
    const urlObj = new URL(req.url ?? "/", `http://${config.host}:${config.port}`);
    if (req.method === "GET" && urlObj.pathname === "/health") {
      const token = extractBearerToken(req);
      if (!token || !tokenMatches(token, config.tokens)) {
        res.writeHead(401, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: false, error: "Unauthorized" }));
        return;
      }
      void buildHealth().then(
        (health) => {
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify(health));
        },
        (err) => {
          res.writeHead(500, { "content-type": "application/json" });
          res.end(
            JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) }),
          );
        },
      );
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: false, error: "Not found" }));
  });

  const wss = new WebSocketServer({ noServer: true, maxPayload: 32 * 1024 * 1024 });

  httpServer.on("upgrade", (req, socket, head) => {
    const urlObj = new URL(req.url ?? "/", `http://${config.host}:${config.port}`);
    if (urlObj.pathname !== GATEWAY_DEFAULT_WS_PATH) {
      socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
      socket.destroy();
      return;
    }
    const token = extractBearerToken(req);
    if (!token || !tokenMatches(token, config.tokens)) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    const clientId = extractClientId(req);
    if (!clientId) {
      socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      socket.destroy();
      return;
    }

    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit("connection", ws, req, clientId);
    });
  });

  wss.on("connection", (ws: WebSocket, _req: IncomingMessage, clientId: string) => {
    const prev = clients.get(clientId);
    if (prev && prev.ws !== ws) {
      try {
        prev.ws.close(1000, "Superseded by newer connection");
      } catch {}
    }

    const conn: ConnectedClient = {
      clientId,
      ws,
      isAlive: true,
      connectedAt: Date.now(),
    };
    clients.set(clientId, conn);
    turnManager.onClientConnected(clientId);
    if (config.mode === "optimized" && !pool.isPrimaryWarm()) {
      void pool.prewarmPrimary().catch(() => {});
    }

    ws.on("pong", () => {
      conn.isAlive = true;
    });

    ws.on("message", (raw) => {
      let frame: GatewayClientFrame;
      try {
        frame = JSON.parse(raw.toString("utf8")) as GatewayClientFrame;
      } catch {
        return;
      }
      if (!frame || typeof frame !== "object") return;
      switch (frame.type) {
        case "req":
          void handleRequest(clientId, ws, frame);
          break;
        case "bridge.result":
          turnManager.handleBridgeResult(clientId, frame.turnId, frame.callId, frame.result);
          break;
        case "turn.cancel":
          turnManager.cancelTurn(clientId, frame.turnId);
          break;
        case "ping":
          sendToClient(clientId, { type: "pong", ts: frame.ts });
          break;
        case "pong":
          conn.isAlive = true;
          break;
      }
    });

    ws.on("close", () => {
      if (clients.get(clientId)?.ws === ws) {
        clients.delete(clientId);
        turnManager.onClientDisconnected(clientId);
      }
    });

    ws.on("error", () => {
      // Handled by close event.
    });
  });

  const heartbeat = setInterval(() => {
    for (const [clientId, conn] of clients) {
      if (!conn.isAlive) {
        clients.delete(clientId);
        turnManager.onClientDisconnected(clientId);
        try {
          conn.ws.terminate();
        } catch {}
        continue;
      }
      conn.isAlive = false;
      try {
        conn.ws.ping();
      } catch {}
    }
  }, 15_000);
  heartbeat.unref?.();

  await new Promise<void>((resolve, reject) => {
    const onError = (err: Error) => reject(err);
    httpServer.once("error", onError);
    httpServer.listen(config.port, config.host, () => {
      httpServer.off("error", onError);
      resolve();
    });
  });

  const addr = httpServer.address();
  const actualPort = addr && typeof addr === "object" ? addr.port : config.port;

  // Non-blocking prewarm in optimized mode (skipped if custom spawn fails during tests).
  void pool.prewarmPrimary().catch(() => {});

  const close = async () => {
    clearInterval(heartbeat);
    turnManager.shutdown();
    for (const conn of clients.values()) {
      try {
        conn.ws.close(1001, "Gateway shutting down");
      } catch {}
    }
    clients.clear();
    await new Promise<void>((resolve) => {
      wss.close(() => resolve());
    });
    await new Promise<void>((resolve) => {
      httpServer.close(() => resolve());
      httpServer.closeAllConnections?.();
    });
    await pool.shutdown();
    await mcpProxy.close();
  };

  return {
    port: actualPort,
    host: config.host,
    mcpProxyPort,
    config,
    close,
  };
}

const isMain =
  process.argv[1] &&
  pathToFileURL(process.argv[1]).href === import.meta.url;

if (isMain) {
  startAgyGateway()
    .then((instance) => {
      console.log(
        `[agy-gateway] listening on ws://${instance.host}:${instance.port}${GATEWAY_DEFAULT_WS_PATH} (mode=${instance.config.mode}, mcpProxy=${instance.mcpProxyPort}, maxOpenSessions=${instance.config.maxOpenSessions}, workerConcurrency=${instance.config.workerConcurrency})`,
      );
      let closing = false;
      const shutdown = (sig: string) => {
        if (closing) return;
        closing = true;
        console.log(`[agy-gateway] received ${sig}, shutting down...`);
        void instance.close().finally(() => process.exit(0));
      };
      process.on("SIGINT", () => shutdown("SIGINT"));
      process.on("SIGTERM", () => shutdown("SIGTERM"));
    })
    .catch((err) => {
      console.error("[agy-gateway] fatal startup error:", err);
      process.exit(1);
    });
}
