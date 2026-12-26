/**
 * Single loopback Streamable HTTP MCP proxy (`127.0.0.1:0`) shared by every
 * connected Windows client inside `agy-gateway`.
 *
 * Each client gets an isolated route `/mcp/<clientId>` protected by a
 * per-client secret header (`x-pi-bridge-token`). `tools/list` serves the
 * latest tool catalog synced over that client's WebSocket; `tools/call`
 * forwards back over the same WebSocket as `bridge.call` while streaming SSE
 * `notifications/progress` keepalives so `agy` never times out waiting on a
 * local Windows tool execution (or a brief disconnect/reconnect).
 */

import { createHash, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { JsonObject } from "@earendil-works/pi-ai";
import type { AcpMcpHttpServer } from "../lib/agy-acp-client.ts";
import type { BridgeCallResult } from "../lib/bridge.ts";
import type { GatewayBridgeToolEntry } from "../lib/gateway-protocol.ts";
import { REMOTE_BRIDGE_SERVER_NAME } from "./static-agents.ts";

interface ClientCatalogEntry {
  clientId: string;
  serverName: string;
  revision: string;
  secret: string;
  tools: GatewayBridgeToolEntry[];
  mcpServerName: string;
}

interface PendingMcpCall {
  callId: string;
  clientId: string;
  turnId?: string;
  name: string;
  args: JsonObject;
  resolve: (result: BridgeCallResult) => void;
  timer: NodeJS.Timeout;
}

interface JsonRpcRequest {
  id?: number | string | null;
  method?: string;
  params?: {
    protocolVersion?: string;
    name?: string;
    arguments?: JsonObject;
    _meta?: {
      progressToken?: string | number;
    };
  };
}

export type RemoteToolCallDispatcher = (call: {
  clientId: string;
  callId: string;
  name: string;
  args: JsonObject;
}) => { accepted: boolean; turnId?: string; error?: string };

function safeEquals(a: string, b: string): boolean {
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

export class RemoteMcpProxy {
  #server: Server | undefined;
  #port = 0;
  #sessionId = randomUUID();
  #clients = new Map<string, ClientCatalogEntry>();
  #pending = new Map<string, PendingMcpCall>();
  #dispatcher: RemoteToolCallDispatcher | undefined;
  readonly #callTimeoutMs: number;
  readonly #progressKeepaliveMs: number;

  constructor(options?: { callTimeoutMs?: number; progressKeepaliveMs?: number }) {
    this.#callTimeoutMs = Math.max(1_000, options?.callTimeoutMs ?? 480_000);
    this.#progressKeepaliveMs = Math.max(50, options?.progressKeepaliveMs ?? 15_000);
  }

  get port(): number {
    return this.#port;
  }

  get running(): boolean {
    return this.#server !== undefined;
  }

  get pendingCount(): number {
    return this.#pending.size;
  }

  setDispatcher(dispatcher: RemoteToolCallDispatcher): void {
    this.#dispatcher = dispatcher;
  }

  start(): Promise<number> {
    if (this.#server) return Promise.resolve(this.#port);
    const server = createServer((req, res) => this.#handleHttp(req, res));
    server.maxConnections = 128;
    this.#server = server;
    return new Promise((resolve, reject) => {
      const onError = (err: Error) => {
        this.#server = undefined;
        reject(err);
      };
      server.once("error", onError);
      server.listen(0, "127.0.0.1", () => {
        server.off("error", onError);
        const addr = server.address();
        this.#port = addr && typeof addr === "object" ? addr.port : 0;
        resolve(this.#port);
      });
    });
  }

  async close(): Promise<void> {
    const server = this.#server;
    if (!server) return;
    this.#server = undefined;
    this.#port = 0;
    for (const pending of this.#pending.values()) {
      clearTimeout(pending.timer);
      pending.resolve({
        content: "agy-gateway: proxy shut down while tool call was pending.",
        isError: true,
      });
    }
    this.#pending.clear();
    await new Promise<void>((resolve) => {
      server.close(() => resolve());
      server.closeAllConnections?.();
    });
  }

  syncClientTools(
    clientId: string,
    payload: { serverName: string; revision: string; tools: GatewayBridgeToolEntry[] },
  ): { changed: boolean; toolCount: number } {
    const existing = this.#clients.get(clientId);
    const tools = [...payload.tools];
    const toolsDigest = createHash("sha256")
      .update(JSON.stringify(tools))
      .digest("hex")
      .slice(0, 8);
    const effectiveRevision = payload.revision || toolsDigest;
    const mcpServerName = `${REMOTE_BRIDGE_SERVER_NAME}-${toolsDigest}`;
    const changed =
      !existing ||
      existing.mcpServerName !== mcpServerName ||
      existing.revision !== effectiveRevision;
    const entry: ClientCatalogEntry = {
      clientId,
      serverName: payload.serverName || REMOTE_BRIDGE_SERVER_NAME,
      revision: effectiveRevision,
      secret: existing?.secret ?? randomUUID(),
      tools,
      mcpServerName,
    };
    this.#clients.set(clientId, entry);
    return { changed, toolCount: entry.tools.length };
  }

  getClientRevision(clientId: string): string {
    return this.#clients.get(clientId)?.revision ?? "empty";
  }

  getClientMcpServers(clientId: string): AcpMcpHttpServer[] {
    if (!this.#server || !this.#port) return [];
    let entry = this.#clients.get(clientId);
    if (!entry) {
      entry = {
        clientId,
        serverName: REMOTE_BRIDGE_SERVER_NAME,
        revision: "0:0",
        secret: randomUUID(),
        tools: [],
        mcpServerName: REMOTE_BRIDGE_SERVER_NAME,
      };
      this.#clients.set(clientId, entry);
    }
    const url = `http://127.0.0.1:${this.#port}/mcp/${encodeURIComponent(clientId)}`;
    return [
      {
        type: "http",
        name: entry.mcpServerName,
        url,
        headers: [{ name: "x-pi-bridge-token", value: entry.secret }],
      },
    ];
  }

  /** Idempotent: returns true only when an awaiting call was resolved. */
  resolveCall(callId: string, result: BridgeCallResult, clientId?: string): boolean {
    const pending = this.#pending.get(callId);
    if (!pending) return false;
    if (clientId && pending.clientId !== clientId) return false;
    this.#pending.delete(callId);
    clearTimeout(pending.timer);
    pending.resolve(result);
    return true;
  }

  cancelTurnCalls(turnId: string, reason: string): number {
    let count = 0;
    for (const [callId, pending] of this.#pending) {
      if (pending.turnId !== turnId) continue;
      this.#pending.delete(callId);
      clearTimeout(pending.timer);
      pending.resolve({ content: reason, isError: true });
      count += 1;
    }
    return count;
  }

  cancelClientCalls(clientId: string, reason: string): number {
    let count = 0;
    for (const [callId, pending] of this.#pending) {
      if (pending.clientId !== clientId) continue;
      this.#pending.delete(callId);
      clearTimeout(pending.timer);
      pending.resolve({ content: reason, isError: true });
      count += 1;
    }
    return count;
  }

  getPendingCallIdsForTurn(turnId: string): string[] {
    const ids: string[] = [];
    for (const pending of this.#pending.values()) {
      if (pending.turnId === turnId) ids.push(pending.callId);
    }
    return ids;
  }

  #handleHttp(req: IncomingMessage, res: ServerResponse): void {
    const urlObj = new URL(req.url ?? "/", "http://127.0.0.1");
    const match = /^\/mcp\/([^/]+)$/.exec(urlObj.pathname);
    if (!match) {
      res.writeHead(404, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "Not found" } }));
      return;
    }
    const clientId = decodeURIComponent(match[1]!);
    const entry = this.#clients.get(clientId);
    const providedToken = Array.isArray(req.headers["x-pi-bridge-token"])
      ? req.headers["x-pi-bridge-token"][0]
      : req.headers["x-pi-bridge-token"];

    if (!entry || typeof providedToken !== "string" || !safeEquals(providedToken, entry.secret)) {
      res.writeHead(403, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "Forbidden" } }));
      return;
    }
    if (req.method !== "POST") {
      res.writeHead(405, { "content-type": "application/json" });
      res.end(
        JSON.stringify({ jsonrpc: "2.0", error: { code: -32000, message: "GET not supported" } }),
      );
      return;
    }

    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      let rpc: JsonRpcRequest;
      try {
        rpc = JSON.parse(Buffer.concat(chunks).toString("utf8")) as JsonRpcRequest;
      } catch {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(
          JSON.stringify({ jsonrpc: "2.0", error: { code: -32700, message: "Parse error" } }),
        );
        return;
      }

      const acceptHeader = Array.isArray(req.headers.accept)
        ? req.headers.accept.join(",")
        : (req.headers.accept ?? "");
      const progressToken = rpc.params?._meta?.progressToken;
      const useSseProgress =
        rpc.method === "tools/call" &&
        acceptHeader.includes("text/event-stream") &&
        (typeof progressToken === "string" || typeof progressToken === "number");

      if (useSseProgress) {
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
          "mcp-session-id": this.#sessionId,
        });
        let progress = 0;
        let keepalive: NodeJS.Timeout | undefined;
        const stopKeepalive = () => {
          if (!keepalive) return;
          clearInterval(keepalive);
          keepalive = undefined;
        };
        const sendProgress = () => {
          if (res.writableEnded || res.destroyed) {
            stopKeepalive();
            return;
          }
          const frame = {
            jsonrpc: "2.0",
            method: "notifications/progress",
            params: {
              progressToken,
              progress: progress++,
              message: "Waiting for remote Pi tool execution",
            },
          };
          res.write(`event: message\ndata: ${JSON.stringify(frame)}\n\n`);
        };
        res.once("close", stopKeepalive);
        sendProgress();
        keepalive = setInterval(sendProgress, this.#progressKeepaliveMs);
        keepalive.unref?.();

        void this.#handleRpc(clientId, entry, rpc)
          .then(
            (response) => {
              stopKeepalive();
              if (res.writableEnded || res.destroyed) return;
              if (response) {
                res.write(`event: message\ndata: ${JSON.stringify(response)}\n\n`);
              }
              res.end();
            },
            () => {
              stopKeepalive();
              if (res.writableEnded || res.destroyed) return;
              const errFrame = {
                jsonrpc: "2.0",
                id: rpc.id ?? null,
                error: { code: -32603, message: "Internal error" },
              };
              res.write(`event: message\ndata: ${JSON.stringify(errFrame)}\n\n`);
              res.end();
            },
          )
          .finally(() => {
            res.off("close", stopKeepalive);
            stopKeepalive();
          });
        return;
      }

      void this.#handleRpc(clientId, entry, rpc).then(
        (response) => {
          if (!response) {
            res.writeHead(202);
            res.end();
            return;
          }
          res.writeHead(200, {
            "content-type": "application/json",
            "mcp-session-id": this.#sessionId,
          });
          res.end(JSON.stringify(response));
        },
        () => {
          res.writeHead(500, { "content-type": "application/json" });
          res.end(
            JSON.stringify({ jsonrpc: "2.0", error: { code: -32603, message: "Internal error" } }),
          );
        },
      );
    });
  }

  async #handleRpc(
    clientId: string,
    entry: ClientCatalogEntry,
    rpc: JsonRpcRequest,
  ): Promise<Record<string, unknown> | undefined> {
    const base = { jsonrpc: "2.0", id: rpc.id ?? null };
    switch (rpc.method) {
      case "initialize":
        return {
          ...base,
          result: {
            protocolVersion: rpc.params?.protocolVersion ?? "2024-11-05",
            capabilities: { tools: {} },
            serverInfo: { name: entry.mcpServerName, version: "1.0.0" },
          },
        };
      case "notifications/initialized":
      case "notifications/cancelled":
        return undefined;
      case "tools/list": {
        const latest = this.#clients.get(clientId) ?? entry;
        return {
          ...base,
          result: {
            tools: latest.tools,
          },
        };
      }
      case "tools/call": {
        const name = rpc.params?.name ?? "";
        const args = rpc.params?.arguments ?? {};
        const result = await this.#routeCall(clientId, name, args);
        return {
          ...base,
          result: {
            content:
              typeof result.content === "string"
                ? [{ type: "text", text: result.content }]
                : result.content,
            isError: result.isError,
          },
        };
      }
      default:
        return {
          ...base,
          error: { code: -32601, message: `Method not found: ${rpc.method}` },
        };
    }
  }

  async #routeCall(
    clientId: string,
    name: string,
    args: JsonObject,
  ): Promise<BridgeCallResult> {
    const callId = `pi-bridge-${randomUUID().slice(0, 12)}`;
    const dispatched = this.#dispatcher?.({ clientId, callId, name, args });
    if (!dispatched?.accepted) {
      return {
        content:
          dispatched?.error ?? "agy-gateway: no active turn to route the remote Pi tool call into.",
        isError: true,
      };
    }
    return new Promise<BridgeCallResult>((resolve) => {
      const timer = setTimeout(() => {
        this.#pending.delete(callId);
        resolve({
          content: `agy-gateway: remote Pi tool "${name}" did not return within ${Math.round(this.#callTimeoutMs / 1000)}s.`,
          isError: true,
        });
      }, this.#callTimeoutMs);
      timer.unref?.();
      this.#pending.set(callId, {
        callId,
        clientId,
        turnId: dispatched.turnId,
        name,
        args,
        resolve,
        timer,
      });
    });
  }
}
