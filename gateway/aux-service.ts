/**
 * Auxiliary `agy` CLI commands and `/root/.gemini` conversation queries with
 * Single-Flight deduplication and TTL caching across multiple Windows devices.
 *
 * In `baseline` mode, TTL caching and Single-Flight coalescing are bypassed so
 * A/B benchmarks measure the exact savings under concurrent multi-device load.
 */

import { spawn } from "node:child_process";
import { statSync } from "node:fs";
import { access } from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { killAgyTree, trackAgyChild, untrackAgyChild } from "../lib/agy-children.ts";
import { parseAgyLoginStatusOutput, extractAgyVersion, type AgyLoginStatus } from "../lib/agy-diagnostics.ts";
import { parseAgyAgents } from "../lib/agy-profile.ts";
import {
  deleteDisposableAgyConversation,
  readAgyConversationMetadata,
  readAgyConversationStepCount,
  syncAgyConversationTitle,
} from "../lib/conversation-metadata.ts";
import type {
  GatewayAuxAgentsResult,
  GatewayAuxLoginStatusResult,
  GatewayAuxModelsResult,
  GatewayAuxUsageResult,
} from "../lib/gateway-protocol.ts";
import { mergeAgyModels, parseAgyModels, type AgyModelInfo } from "../lib/models.ts";
import { parseAgyUsageJson, type AgyUsageReport } from "../lib/usage.ts";
import type { AcpWorkerPool } from "./acp-pool.ts";
import { buildGatewayAgyEnv, type GatewayConfig } from "./config.ts";

interface CacheSlot<T> {
  value: T;
  fetchedAt: number;
}

const TTL_MODELS_MS = 300_000;
const TTL_USAGE_MS = 120_000;
const TTL_AGENTS_MS = 120_000;
const TTL_LOGIN_MS = 1_800_000;
const TTL_VERSION_MS = 300_000;

export class GatewayAuxService {
  readonly #config: GatewayConfig;
  readonly #pool: AcpWorkerPool;
  #modelsCache: CacheSlot<{ models: AgyModelInfo[]; raw: string }> | undefined;
  #usageCache: CacheSlot<AgyUsageReport> | undefined;
  #agentsCache: CacheSlot<string[]> | undefined;
  #loginCache: CacheSlot<AgyLoginStatus | undefined> | undefined;
  #versionCache: (CacheSlot<string | undefined> & { binaryKey?: string }) | undefined;
  #cliQueue: Promise<void> = Promise.resolve();

  #modelsInFlight: Promise<{ models: AgyModelInfo[]; raw: string }> | undefined;
  #usageInFlight: Promise<AgyUsageReport> | undefined;
  #agentsInFlight: Promise<string[]> | undefined;
  #loginInFlight: Promise<AgyLoginStatus | undefined> | undefined;
  #versionInFlight: Promise<string | undefined> | undefined;

  readonly stats = {
    modelsExecCount: 0,
    modelsCacheHits: 0,
    usageExecCount: 0,
    usageCacheHits: 0,
    agentsExecCount: 0,
    agentsCacheHits: 0,
    loginExecCount: 0,
    loginCacheHits: 0,
  };

  constructor(config: GatewayConfig, pool: AcpWorkerPool) {
    this.#config = config;
    this.#pool = pool;
  }

  async #exec(
    args: readonly string[],
    timeoutMs = 20_000,
    signal?: AbortSignal,
  ): Promise<{ stdout: string; stderr: string; exitCode: number }> {
    const env = buildGatewayAgyEnv(this.#config);
    if (this.#config.auxExecOverride) {
      return this.#config.auxExecOverride(this.#config.agyBinary, args, { env, timeoutMs, signal });
    }
    return new Promise((resolve, reject) => {
      let stdout = "";
      let stderr = "";
      let settled = false;
      const child = spawn(this.#config.agyBinary, [...args], {
        cwd: this.#config.workspaceDir,
        env,
        stdio: ["ignore", "pipe", "pipe"],
        detached: process.platform !== "win32",
        windowsHide: true,
      });
      trackAgyChild(child);

      const finish = (fn: () => void) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        untrackAgyChild(child);
        fn();
      };
      const onAbort = () => {
        killAgyTree(child);
        finish(() => reject(new Error(`agy ${args[0] ?? "command"} aborted`)));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      const timer = setTimeout(() => {
        killAgyTree(child);
        finish(() => reject(new Error(`agy ${args[0] ?? "command"} timed out after ${timeoutMs}ms`)));
      }, timeoutMs);
      timer.unref?.();

      child.stdout?.setEncoding("utf8");
      child.stdout?.on("data", (chunk: string) => {
        if (stdout.length < 1_024 * 1024) stdout += chunk;
      });
      child.stderr?.setEncoding("utf8");
      child.stderr?.on("data", (chunk: string) => {
        if (stderr.length < 64 * 1024) stderr += chunk;
      });
      child.on("error", (err) => finish(() => reject(err)));
      child.on("close", (code) => {
        finish(() => resolve({ stdout, stderr, exitCode: code ?? -1 }));
      });
    });
  }

  #getBinaryKey(): string | undefined {
    try {
      const st = statSync(this.#config.agyBinary);
      return `${st.mtimeMs}:${st.size}`;
    } catch {
      return undefined;
    }
  }

  /**
   * Serialize short-lived `agy` CLI invocations so at most one 377 MB binary
   * loads into memory at a time on a 2C/1.6Gi host.
   */
  #execSerialized(
    args: readonly string[],
    timeoutMs = 20_000,
    signal?: AbortSignal,
  ): Promise<{ stdout: string; stderr: string; exitCode: number }> {
    const run = () => this.#exec(args, timeoutMs, signal);
    const result = this.#cliQueue.then(run, run);
    this.#cliQueue = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }

  getCachedVersion(): string | undefined {
    return this.#pool.primaryVersion() ?? this.#versionCache?.value;
  }

  getCachedLoginStatus(): AgyLoginStatus | undefined {
    return this.#loginCache?.value;
  }

  async getVersion(): Promise<string | undefined> {
    const useOpt = this.#config.mode === "optimized";
    if (useOpt) {
      const warmVersion = this.#pool.primaryVersion();
      if (warmVersion) {
        const binaryKey = this.#getBinaryKey();
        this.#versionCache = { value: warmVersion, fetchedAt: Date.now(), binaryKey };
        return warmVersion;
      }
      const binaryKey = this.#getBinaryKey();
      if (
        this.#versionCache &&
        (binaryKey && this.#versionCache.binaryKey === binaryKey
          ? true
          : Date.now() - this.#versionCache.fetchedAt < TTL_VERSION_MS)
      ) {
        return this.#versionCache.value;
      }
      if (this.#versionInFlight) {
        return this.#versionInFlight;
      }
    }
    const binaryKey = this.#getBinaryKey();
    const task = this.#execSerialized(["--version"], 8_000)
      .then((res) => {
        const parsed = extractAgyVersion(res.stdout, res.stderr);
        const version = parsed?.version;
        this.#versionCache = { value: version, fetchedAt: Date.now(), binaryKey };
        return version;
      })
      .catch(() => undefined)
      .finally(() => {
        if (this.#versionInFlight === task) this.#versionInFlight = undefined;
      });
    if (useOpt) this.#versionInFlight = task;
    return task;
  }

  async getModels(refresh = false): Promise<GatewayAuxModelsResult> {
    const useOpt = this.#config.mode === "optimized";
    if (useOpt && !refresh && this.#modelsCache && Date.now() - this.#modelsCache.fetchedAt < TTL_MODELS_MS) {
      this.stats.modelsCacheHits += 1;
      return {
        models: this.#modelsCache.value.models,
        raw: this.#modelsCache.value.raw,
        source: "cache",
        fetchedAt: this.#modelsCache.fetchedAt,
      };
    }
    if (useOpt && !refresh) {
      const warmModels = this.#pool.primaryDiscoveredModels();
      if (warmModels?.length) {
        this.stats.modelsCacheHits += 1;
        return {
          models: warmModels,
          source: "cache",
          fetchedAt: Date.now(),
        };
      }
    }
    if (useOpt && this.#modelsInFlight) {
      this.stats.modelsCacheHits += 1;
      const value = await this.#modelsInFlight;
      return { ...value, source: "singleflight", fetchedAt: this.#modelsCache?.fetchedAt ?? Date.now() };
    }
    const task = (async () => {
      this.stats.modelsExecCount += 1;
      const res = await this.#execSerialized(["models"], 25_000);
      if (res.exitCode !== 0 && !res.stdout.trim()) {
        throw new Error(res.stderr.trim() || `agy models exited with code ${res.exitCode}`);
      }
      const parsed = mergeAgyModels(parseAgyModels(res.stdout));
      const payload = { models: parsed, raw: res.stdout };
      this.#modelsCache = { value: payload, fetchedAt: Date.now() };
      return payload;
    })().finally(() => {
      if (this.#modelsInFlight === task) this.#modelsInFlight = undefined;
    });
    if (useOpt) this.#modelsInFlight = task;
    const value = await task;
    return { ...value, source: "live", fetchedAt: this.#modelsCache?.fetchedAt ?? Date.now() };
  }

  async getUsage(refresh = false): Promise<GatewayAuxUsageResult> {
    const useOpt = this.#config.mode === "optimized";
    if (useOpt && !refresh && this.#usageCache && Date.now() - this.#usageCache.fetchedAt < TTL_USAGE_MS) {
      this.stats.usageCacheHits += 1;
      return {
        report: this.#usageCache.value,
        source: "cache",
        fetchedAt: this.#usageCache.fetchedAt,
      };
    }
    if (useOpt && this.#usageInFlight) {
      this.stats.usageCacheHits += 1;
      const report = await this.#usageInFlight;
      return { report, source: "singleflight", fetchedAt: this.#usageCache?.fetchedAt ?? Date.now() };
    }
    const task = (async () => {
      this.stats.usageExecCount += 1;
      const res = await this.#execSerialized(["usage", "--json"], 30_000);
      if (res.exitCode !== 0 && !res.stdout.trim()) {
        throw new Error(res.stderr.trim() || `agy usage exited with code ${res.exitCode}`);
      }
      const report = parseAgyUsageJson(res.stdout);
      this.#usageCache = { value: report, fetchedAt: Date.now() };
      return report;
    })().finally(() => {
      if (this.#usageInFlight === task) this.#usageInFlight = undefined;
    });
    if (useOpt) this.#usageInFlight = task;
    const report = await task;
    return { report, source: "live", fetchedAt: this.#usageCache?.fetchedAt ?? Date.now() };
  }

  async getAgents(refresh = false): Promise<GatewayAuxAgentsResult> {
    const useOpt = this.#config.mode === "optimized";
    if (useOpt && !refresh && this.#agentsCache && Date.now() - this.#agentsCache.fetchedAt < TTL_AGENTS_MS) {
      this.stats.agentsCacheHits += 1;
      return {
        agents: this.#agentsCache.value,
        source: "cache",
        fetchedAt: this.#agentsCache.fetchedAt,
      };
    }
    if (useOpt && this.#agentsInFlight) {
      this.stats.agentsCacheHits += 1;
      const agents = await this.#agentsInFlight;
      return { agents, source: "singleflight", fetchedAt: this.#agentsCache?.fetchedAt ?? Date.now() };
    }
    const task = (async () => {
      this.stats.agentsExecCount += 1;
      const res = await this.#execSerialized(["agents"], 20_000);
      if (res.exitCode !== 0 && !res.stdout.trim()) {
        throw new Error(res.stderr.trim() || `agy agents exited with code ${res.exitCode}`);
      }
      const agents = parseAgyAgents(res.stdout);
      this.#agentsCache = { value: agents, fetchedAt: Date.now() };
      return agents;
    })().finally(() => {
      if (this.#agentsInFlight === task) this.#agentsInFlight = undefined;
    });
    if (useOpt) this.#agentsInFlight = task;
    const agents = await task;
    return { agents, source: "live", fetchedAt: this.#agentsCache?.fetchedAt ?? Date.now() };
  }

  async getLoginStatus(refresh = false): Promise<GatewayAuxLoginStatusResult> {
    const useOpt = this.#config.mode === "optimized";
    if (useOpt && !refresh && this.#loginCache && Date.now() - this.#loginCache.fetchedAt < TTL_LOGIN_MS) {
      this.stats.loginCacheHits += 1;
      return {
        status: this.#loginCache.value,
        source: "cache",
        fetchedAt: this.#loginCache.fetchedAt,
      };
    }
    if (useOpt && this.#loginInFlight) {
      this.stats.loginCacheHits += 1;
      const status = await this.#loginInFlight;
      return { status, source: "singleflight", fetchedAt: this.#loginCache?.fetchedAt ?? Date.now() };
    }
    const task = (async () => {
      this.stats.loginExecCount += 1;
      try {
        const res = await this.#execSerialized(["login", "--status"], 12_000);
        const status =
          res.exitCode === 0 || res.exitCode === 1
            ? parseAgyLoginStatusOutput(res.stdout, res.stderr, res.exitCode)
            : undefined;
        this.#loginCache = { value: status, fetchedAt: Date.now() };
        return status;
      } catch {
        this.#loginCache = { value: undefined, fetchedAt: Date.now() };
        return undefined;
      }
    })().finally(() => {
      if (this.#loginInFlight === task) this.#loginInFlight = undefined;
    });
    if (useOpt) this.#loginInFlight = task;
    const status = await task;
    return { status, source: "live", fetchedAt: this.#loginCache?.fetchedAt ?? Date.now() };
  }

  async convExists(conversationId: string): Promise<boolean> {
    if (!conversationId || !/^[0-9a-f-]{36}$/i.test(conversationId)) return false;
    const convDir =
      this.#config.conversationsDir ??
      path.join(os.homedir(), ".gemini", "antigravity-cli", "conversations");
    try {
      await access(path.join(convDir, `${conversationId}.db`));
      return true;
    } catch {
      return false;
    }
  }

  convSteps(conversationId: string): number | undefined {
    return readAgyConversationStepCount(conversationId);
  }

  async convMetadata(conversationId: string) {
    return readAgyConversationMetadata(conversationId);
  }

  async convTitle(conversationId: string, title: string): Promise<boolean> {
    return syncAgyConversationTitle(conversationId, title);
  }

  async convDelete(conversationId: string): Promise<boolean> {
    await this.#pool.closeSessionIfIdle(conversationId).catch(() => {});
    await deleteDisposableAgyConversation(conversationId);
    return true;
  }

  async convFork(conversationId: string, forkMessageId?: string): Promise<string | undefined> {
    const worker = this.#pool.getWorker("pi-tools");
    return worker.withClient(async (client) => {
      await client.initialize();
      if (!client.supportsSessionFork()) return undefined;
      const forked = await client.forkSession({
        sessionId: conversationId,
        cwd: this.#config.workspaceDir,
        ...(forkMessageId ? { forkMessageId } : {}),
      });
      await client.closeSession(forked.sessionId).catch(() => {});
      return forked.sessionId;
    });
  }
}
