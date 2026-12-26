/**
 * Shared warm `agy acp` worker pool optimized for a lightweight 2C/2G server
 * serving multiple Windows Pi devices.
 *
 * Key design choices:
 * - One primary warm worker for `pi-tools-remote` (shared across all devices;
 *   each device receives its own isolated `/mcp/:clientId` server on session
 *   open/resume).
 * - Auxiliary profiles (`readonly`, `notools`, `native`) spawn on demand and
 *   auto-recycle quickly when idle so resident RSS stays minimal.
 * - Supports both `baseline` (cold spawn per turn, kill on finish) and
 *   `optimized` (persistent reuse, LRU open-session eviction, idle + RSS guard).
 * - Supports configurable `workerConcurrency` (1 = FIFO fair serialization,
 *   >1 = concurrent `session/prompt` multiplexing inside one `agy acp` process).
 */

import { spawn } from "node:child_process";
import { mkdirSync, readFileSync } from "node:fs";
import {
  AgyAcpClient,
  type AcpAuthMethod,
  type AcpChildProcess,
  type AcpSessionNotification,
  type AcpSessionState,
} from "../lib/agy-acp-client.ts";
import { killAgyTree, trackAgyChild, untrackAgyChild } from "../lib/agy-children.ts";
import { extractAgyStderrSummary, redactAgySecrets } from "../lib/agy-client.ts";
import type {
  AgyRemoteAgentKind,
  GatewayWorkerHealth,
} from "../lib/gateway-protocol.ts";
import { mergeAgyModels, type AgyModelInfo } from "../lib/models.ts";
import { modelsFromAcpSessionState } from "../lib/agy-acp-client.ts";
import { buildGatewayAgyEnv, type GatewayConfig } from "./config.ts";
import {
  REMOTE_PI_TOOLS_AGENT_NAME,
} from "./static-agents.ts";
import { PI_NO_TOOLS_AGENT_NAME, PI_READ_ONLY_AGENT_NAME } from "../lib/pi-tools-agent.ts";

export interface PoolWorkerSessionHandlers {
  onUpdate: (notification: AcpSessionNotification) => void;
  readOnlyPermissions: boolean;
  onTransportError?: (err: Error) => void;
}

export interface OpenSessionRecord {
  mcpFingerprint: string;
  clientId: string;
  lastUsedAt: number;
}

export function readLinuxProcessRssMb(pid: number | undefined): number | undefined {
  if (!pid || process.platform !== "linux") return undefined;
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = /^VmRSS:\s+(\d+)\s+kB$/m.exec(status);
    if (!match) return undefined;
    return Math.round((Number(match[1]) / 1024) * 10) / 10;
  } catch {
    return undefined;
  }
}

export function readLinuxHostMemory(): { totalMb?: number; availableMb?: number } {
  if (process.platform !== "linux") return {};
  try {
    const meminfo = readFileSync("/proc/meminfo", "utf8");
    const totalMatch = /^MemTotal:\s+(\d+)\s+kB$/m.exec(meminfo);
    const availMatch = /^MemAvailable:\s+(\d+)\s+kB$/m.exec(meminfo);
    return {
      ...(totalMatch ? { totalMb: Math.round(Number(totalMatch[1]) / 1024) } : {}),
      ...(availMatch ? { availableMb: Math.round(Number(availMatch[1]) / 1024) } : {}),
    };
  } catch {
    return {};
  }
}

export class AcpPoolWorker {
  readonly profile: AgyRemoteAgentKind;
  readonly agentName: string | undefined;
  readonly discoveryDir: string;
  readonly #config: GatewayConfig;
  readonly #isPrimary: boolean;
  #child: AcpChildProcess | undefined;
  #client: AgyAcpClient | undefined;
  #stderrTail = "";
  #rawStderrTail = "";
  #openSessions = new Map<string, OpenSessionRecord>();
  #activeHandlers = new Map<string, PoolWorkerSessionHandlers>();
  #pendingUnbound = new Set<PoolWorkerSessionHandlers>();
  #waitQueue: Array<() => void> = [];
  #activeSlots = 0;
  #spawnCount = 0;
  #submittedTurns = 0;
  #reusedTurns = 0;
  #recycleCount = 0;
  #lastRecycleReason: string | undefined;
  #lastActiveAt = Date.now();
  #state: "idle" | "starting" | "ready" | "running" | "stopping" | "dead" = "idle";
  #discoveredModels: AgyModelInfo[] | undefined;
  #idleTimer: NodeJS.Timeout | undefined;
  #generation = 0;

  constructor(
    profile: AgyRemoteAgentKind,
    discoveryDir: string,
    config: GatewayConfig,
  ) {
    this.profile = profile;
    this.discoveryDir = discoveryDir;
    this.#config = config;
    this.#isPrimary = profile === "pi-tools";
    this.agentName =
      profile === "pi-tools"
        ? REMOTE_PI_TOOLS_AGENT_NAME
        : profile === "readonly"
          ? PI_READ_ONLY_AGENT_NAME
          : profile === "notools"
            ? PI_NO_TOOLS_AGENT_NAME
            : undefined;
  }

  get pid(): number | undefined {
    return this.#child?.pid;
  }

  get rssMb(): number | undefined {
    return readLinuxProcessRssMb(this.#child?.pid);
  }

  get discoveredModels(): AgyModelInfo[] | undefined {
    return this.#discoveredModels;
  }

  get isWarm(): boolean {
    return Boolean(
      this.#child &&
        this.#client &&
        !this.#client.closed &&
        (this.#state === "ready" || this.#state === "running"),
    );
  }

  get agentVersion(): string | undefined {
    return this.#client?.initializeResult?.agentInfo?.version;
  }

  get authMethods(): AcpAuthMethod[] | undefined {
    return this.#client?.getAuthMethods();
  }

  get acpCapabilities() {
    if (!this.#client) return undefined;
    return {
      httpMcp: this.#client.supportsHttpMcp(),
      autoReview: this.#client.supportsAutoReview(),
      sessionFork: this.#client.supportsSessionFork(),
      logout: this.#client.supportsLogout(),
      turnUsage: this.#client.supportsTurnUsage(),
    };
  }

  health(): GatewayWorkerHealth {
    return {
      profile: this.profile,
      pid: this.#child?.pid,
      rssMb: this.rssMb,
      state: this.#state,
      openSessions: this.#openSessions.size,
      activeTurns: this.#activeSlots,
      spawnCount: this.#spawnCount,
      submittedTurns: this.#submittedTurns,
      reusedTurns: this.#reusedTurns,
      recycleCount: this.#recycleCount,
      lastRecycleReason: this.#lastRecycleReason,
    };
  }

  /** Acquire one execution slot (respecting `workerConcurrency` and baseline cold-start mode). */
  async acquire(): Promise<{
    client: AgyAcpClient;
    pid: number | undefined;
    reused: boolean;
    bindSession: (sessionId: string, handlers: PoolWorkerSessionHandlers) => void;
    registerPending: (handlers: PoolWorkerSessionHandlers) => void;
    unregisterPending: (handlers: PoolWorkerSessionHandlers) => void;
    touchOpenSession: (sessionId: string, meta: Omit<OpenSessionRecord, "lastUsedAt">) => void;
    getOpenSession: (sessionId: string) => OpenSessionRecord | undefined;
    deleteOpenSession: (sessionId: string) => void;
    captureSessionState: (state: AcpSessionState) => void;
    getStderrTail: () => string;
    release: (options?: { forceRecycle?: boolean; reason?: string }) => Promise<void>;
  }> {
    this.#clearIdleTimer();
    const concurrency = this.#config.mode === "baseline" ? 1 : this.#config.workerConcurrency;
    if (this.#activeSlots >= concurrency) {
      await new Promise<void>((resolve) => {
        this.#waitQueue.push(resolve);
      });
    }
    this.#activeSlots += 1;
    this.#lastActiveAt = Date.now();

    if (
      this.#child &&
      (!this.#client ||
        this.#client.closed ||
        this.#child.exitCode !== null ||
        this.#child.signalCode !== null)
    ) {
      await this.recycle("dead-connection");
    }

    const reused = Boolean(this.#child && this.#client && this.#config.mode === "optimized");
    if (!reused) {
      if (this.#child) await this.recycle(this.#config.mode === "baseline" ? "baseline-cold" : "restart");
      this.#spawn();
    }

    const client = this.#client!;
    const pid = this.#child?.pid;
    this.#submittedTurns += 1;
    if (reused) this.#reusedTurns += 1;
    this.#state = "running";

    let boundSessionId: string | undefined;
    let boundHandlers: PoolWorkerSessionHandlers | undefined;
    let released = false;

    const release = async (options?: { forceRecycle?: boolean; reason?: string }) => {
      if (released) return;
      released = true;
      if (boundSessionId && boundHandlers) {
        if (this.#activeHandlers.get(boundSessionId) === boundHandlers) {
          this.#activeHandlers.delete(boundSessionId);
        }
      }
      if (boundHandlers) this.#pendingUnbound.delete(boundHandlers);

      this.#activeSlots = Math.max(0, this.#activeSlots - 1);
      this.#lastActiveAt = Date.now();

      const shouldRecycle =
        options?.forceRecycle ||
        this.#config.mode === "baseline" ||
        (this.#activeSlots === 0 && this.#shouldRecycleOnIdleRss());

      if (this.#activeSlots === 0 && shouldRecycle) {
        await this.recycle(
          options?.reason ??
            (this.#config.mode === "baseline" ? "baseline-teardown" : "rss-high-water"),
        );
      } else if (this.#activeSlots === 0 && this.#child) {
        this.#state = "ready";
        this.#scheduleIdleTimer();
      }

      const next = this.#waitQueue.shift();
      if (next) next();
    };

    return {
      client,
      pid,
      reused,
      registerPending: (handlers) => {
        boundHandlers = handlers;
        this.#pendingUnbound.add(handlers);
      },
      unregisterPending: (handlers) => {
        this.#pendingUnbound.delete(handlers);
      },
      bindSession: (sessionId, handlers) => {
        if (boundHandlers) this.#pendingUnbound.delete(boundHandlers);
        boundSessionId = sessionId;
        boundHandlers = handlers;
        this.#activeHandlers.set(sessionId, handlers);
      },
      getOpenSession: (sessionId) => this.#openSessions.get(sessionId),
      deleteOpenSession: (sessionId) => {
        this.#openSessions.delete(sessionId);
      },
      touchOpenSession: (sessionId, meta) => {
        this.#openSessions.delete(sessionId);
        this.#openSessions.set(sessionId, { ...meta, lastUsedAt: Date.now() });
        this.#evictOverflowSessions();
      },
      captureSessionState: (state) => this.#captureModels(state),
      getStderrTail: () => this.#stderrTail,
      release,
    };
  }

  /** Run a quick ACP command (e.g. `session/fork`) using the existing warm worker if available. */
  async withClient<T>(fn: (client: AgyAcpClient) => Promise<T>): Promise<T> {
    const lease = await this.acquire();
    try {
      return await fn(lease.client);
    } finally {
      await lease.release();
    }
  }

  async closeClientSessions(clientId: string): Promise<void> {
    if (!this.#client || this.#client.closed) return;
    const toClose: string[] = [];
    for (const [sid, meta] of this.#openSessions) {
      if (meta.clientId === clientId && !this.#activeHandlers.has(sid)) {
        toClose.push(sid);
      }
    }
    for (const sid of toClose) {
      this.#openSessions.delete(sid);
      await this.#client.closeSession(sid).catch(() => {});
    }
  }

  async closeSessionIfIdle(sessionId: string): Promise<void> {
    if (this.#activeHandlers.has(sessionId)) return;
    this.#openSessions.delete(sessionId);
    if (this.#client && !this.#client.closed) {
      await this.#client.closeSession(sessionId).catch(() => {});
    }
  }

  async recycle(reason = "manual"): Promise<void> {
    this.#clearIdleTimer();
    const child = this.#child;
    const client = this.#client;
    if (!child) {
      this.#state = "idle";
      return;
    }
    this.#recycleCount += 1;
    this.#lastRecycleReason = reason;
    this.#generation += 1;
    this.#child = undefined;
    this.#client = undefined;
    this.#openSessions.clear();
    this.#state = "stopping";
    const err = new Error(`agy acp worker recycled (${reason})`);
    client?.failAll(err);
    for (const handler of [...this.#activeHandlers.values(), ...this.#pendingUnbound]) {
      handler.onTransportError?.(err);
    }
    this.#activeHandlers.clear();
    this.#pendingUnbound.clear();

    await new Promise<void>((resolve) => {
      const done = () => {
        clearTimeout(timer);
        child.off("close", done);
        untrackAgyChild(child);
        resolve();
      };
      const timer = setTimeout(done, 1_500);
      timer.unref?.();
      child.once("close", done);
      try {
        child.stdin.destroy();
      } catch {}
      killAgyTree(child);
      if (child.exitCode !== null || child.signalCode !== null) done();
    });
    this.#state = "idle";
  }

  async shutdown(): Promise<void> {
    await this.recycle("shutdown");
    this.#state = "dead";
  }

  checkIdleGuard(): void {
    if (this.#activeSlots > 0 || !this.#child) return;
    const idleLimit = this.#isPrimary
      ? this.#config.idleRecycleMs
      : this.#config.auxIdleRecycleMs;
    if (idleLimit > 0 && Date.now() - this.#lastActiveAt >= idleLimit) {
      void this.recycle("idle-timeout");
      return;
    }
    if (this.#shouldRecycleOnIdleRss()) {
      void this.recycle("rss-high-water");
    }
  }

  #shouldRecycleOnIdleRss(): boolean {
    const rss = this.rssMb;
    return rss !== undefined && rss > this.#config.maxIdleRssMb;
  }

  #scheduleIdleTimer(): void {
    this.#clearIdleTimer();
    const idleLimit = this.#isPrimary
      ? this.#config.idleRecycleMs
      : this.#config.auxIdleRecycleMs;
    if (idleLimit <= 0) return;
    this.#idleTimer = setTimeout(() => {
      if (this.#activeSlots === 0 && this.#child) {
        void this.recycle("idle-timeout");
      }
    }, idleLimit);
    this.#idleTimer.unref?.();
  }

  #clearIdleTimer(): void {
    if (this.#idleTimer) {
      clearTimeout(this.#idleTimer);
      this.#idleTimer = undefined;
    }
  }

  #evictOverflowSessions(): void {
    while (this.#openSessions.size > this.#config.maxOpenSessions) {
      let victim: string | undefined;
      for (const sid of this.#openSessions.keys()) {
        if (!this.#activeHandlers.has(sid)) {
          victim = sid;
          break;
        }
      }
      if (!victim) break;
      this.#openSessions.delete(victim);
      void this.#client?.closeSession(victim).catch(() => {});
    }
  }

  #captureModels(state: AcpSessionState): void {
    const discovered = modelsFromAcpSessionState(state);
    if (discovered?.length) {
      this.#discoveredModels = this.#discoveredModels?.length
        ? mergeAgyModels([...this.#discoveredModels, ...discovered])
        : discovered;
    }
  }

  #spawn(): void {
    mkdirSync(this.#config.workspaceDir, { recursive: true, mode: 0o700 });
    const args = ["acp", "--add-dir", this.#config.workspaceDir];
    if (this.agentName && this.discoveryDir !== this.#config.workspaceDir) {
      args.push("--add-dir", this.discoveryDir);
    }
    if (this.agentName) {
      args.push("--agent", this.agentName);
    }

    const doSpawn = this.#config.spawnOverride ?? spawn;
    const rawChild = doSpawn(this.#config.agyBinary, args, {
      cwd: this.#config.workspaceDir,
      stdio: ["pipe", "pipe", "pipe"],
      env: buildGatewayAgyEnv(this.#config),
      detached: process.platform !== "win32",
      windowsHide: true,
    });
    if (!rawChild.stdin || !rawChild.stdout || !rawChild.stderr) {
      killAgyTree(rawChild);
      throw new Error("Failed to spawn agy acp with piped stdio.");
    }
    const child = rawChild as AcpChildProcess;
    const generation = ++this.#generation;
    this.#child = child;
    this.#rawStderrTail = "";
    this.#stderrTail = "";
    this.#openSessions.clear();
    this.#spawnCount += 1;
    this.#state = "starting";
    trackAgyChild(child);

    const client = new AgyAcpClient(child, {
      onUpdate: (notification) => {
        if (generation !== this.#generation) return;
        const handler = this.#activeHandlers.get(notification.sessionId);
        if (handler) {
          handler.onUpdate(notification);
          return;
        }
        if (this.#pendingUnbound.size === 1) {
          const only = this.#pendingUnbound.values().next().value;
          only?.onUpdate(notification);
        }
      },
      onPermission: (permReq) => {
        const handler = this.#activeHandlers.get(permReq.sessionId);
        const readOnly = handler ? handler.readOnlyPermissions : this.profile !== "pi-tools" && this.profile !== "native";
        const options = Array.isArray(permReq.options) ? permReq.options : [];
        const kind = permReq.toolCall?.kind;
        const isReadOnlyTool = kind === "read" || kind === "search";
        if (readOnly && !isReadOnlyTool) {
          const rejectOpt =
            options.find((opt) => opt.kind === "reject_once") ??
            options.find((opt) => opt.kind === "reject_always");
          if (rejectOpt?.optionId) {
            return { outcome: { outcome: "selected", optionId: rejectOpt.optionId } };
          }
          return { outcome: { outcome: "cancelled" } };
        }
        const allowOpt =
          options.find((opt) => opt.kind === "allow_once") ??
          options.find((opt) => opt.kind === "allow_always") ??
          options.find((opt) => /^allow/i.test(opt.optionId) || /^allow/i.test(opt.name));
        if (allowOpt?.optionId) {
          return { outcome: { outcome: "selected", optionId: allowOpt.optionId } };
        }
        return { outcome: { outcome: "cancelled" } };
      },
      onTransportError: (err) => {
        if (generation !== this.#generation) return;
        this.#child = undefined;
        this.#client = undefined;
        this.#openSessions.clear();
        this.#state = "dead";
        untrackAgyChild(child);
        killAgyTree(child);
        for (const handler of [...this.#activeHandlers.values(), ...this.#pendingUnbound]) {
          handler.onTransportError?.(err);
        }
        this.#activeHandlers.clear();
        this.#pendingUnbound.clear();
      },
      getStderrSummary: () => extractAgyStderrSummary(this.#stderrTail),
    });
    this.#client = client;

    child.stderr.setEncoding("utf8");
    child.stderr.on("data", (chunk: string) => {
      if (generation !== this.#generation) return;
      this.#rawStderrTail = (this.#rawStderrTail + chunk).slice(-8_192);
      this.#stderrTail = redactAgySecrets(this.#rawStderrTail);
    });

    child.on("close", (code, signal) => {
      if (generation !== this.#generation) return;
      const tail = extractAgyStderrSummary(this.#stderrTail);
      const exitErr = new Error(
        `agy acp exited with code ${code ?? signal ?? "signal"}${tail ? `: ${tail}` : ""}`,
      );
      this.#child = undefined;
      this.#client = undefined;
      this.#openSessions.clear();
      this.#state = "dead";
      untrackAgyChild(child);
      client.failAll(exitErr);
      for (const handler of [...this.#activeHandlers.values(), ...this.#pendingUnbound]) {
        handler.onTransportError?.(exitErr);
      }
      this.#activeHandlers.clear();
      this.#pendingUnbound.clear();
    });

    child.on("error", (err) => {
      if (generation !== this.#generation) return;
      this.#child = undefined;
      this.#client = undefined;
      this.#openSessions.clear();
      this.#state = "dead";
      untrackAgyChild(child);
      client.failAll(err);
      for (const handler of [...this.#activeHandlers.values(), ...this.#pendingUnbound]) {
        handler.onTransportError?.(err);
      }
      this.#activeHandlers.clear();
      this.#pendingUnbound.clear();
    });
  }
}

export class AcpWorkerPool {
  readonly #workers = new Map<AgyRemoteAgentKind, AcpPoolWorker>();
  readonly #config: GatewayConfig;
  readonly #discoveryDir: string;
  #guardTimer: NodeJS.Timeout | undefined;
  #prewarmInFlight: Promise<void> | undefined;

  constructor(discoveryDir: string, config: GatewayConfig) {
    this.#discoveryDir = discoveryDir;
    this.#config = config;
    this.#guardTimer = setInterval(() => {
      for (const worker of this.#workers.values()) {
        worker.checkIdleGuard();
      }
    }, 30_000);
    this.#guardTimer.unref?.();
  }

  getWorker(profile: AgyRemoteAgentKind): AcpPoolWorker {
    let worker = this.#workers.get(profile);
    if (!worker) {
      worker = new AcpPoolWorker(profile, this.#discoveryDir, this.#config);
      this.#workers.set(profile, worker);
    }
    return worker;
  }

  isPrimaryWarm(): boolean {
    return Boolean(this.#workers.get("pi-tools")?.isWarm);
  }

  /** Pre-warm the primary `pi-tools` worker when running in optimized mode (single-flight). */
  async prewarmPrimary(): Promise<void> {
    if (this.#config.mode !== "optimized") return;
    if (this.isPrimaryWarm()) return;
    if (this.#prewarmInFlight) return this.#prewarmInFlight;
    const task = (async () => {
      const worker = this.getWorker("pi-tools");
      const lease = await worker.acquire();
      try {
        await lease.client.initialize();
      } finally {
        await lease.release();
      }
    })().finally(() => {
      if (this.#prewarmInFlight === task) {
        this.#prewarmInFlight = undefined;
      }
    });
    this.#prewarmInFlight = task;
    return task;
  }

  health(): GatewayWorkerHealth[] {
    return [...this.#workers.values()].map((w) => w.health());
  }

  primaryCapabilities() {
    return this.#workers.get("pi-tools")?.acpCapabilities;
  }

  primaryAuthMethods() {
    return this.#workers.get("pi-tools")?.authMethods;
  }

  primaryVersion(): string | undefined {
    return this.#workers.get("pi-tools")?.agentVersion;
  }

  primaryDiscoveredModels(): AgyModelInfo[] | undefined {
    return this.#workers.get("pi-tools")?.discoveredModels;
  }

  async closeClientSessions(clientId: string): Promise<void> {
    await Promise.all([...this.#workers.values()].map((w) => w.closeClientSessions(clientId)));
  }

  async closeSessionIfIdle(sessionId: string): Promise<void> {
    await Promise.all([...this.#workers.values()].map((w) => w.closeSessionIfIdle(sessionId)));
  }

  async recycleAll(reason = "manual"): Promise<void> {
    await Promise.all([...this.#workers.values()].map((w) => w.recycle(reason)));
  }

  async shutdown(): Promise<void> {
    if (this.#guardTimer) {
      clearInterval(this.#guardTimer);
      this.#guardTimer = undefined;
    }
    await Promise.all([...this.#workers.values()].map((w) => w.shutdown()));
  }
}
