/**
 * Static shared custom agent definitions materialized once inside the gateway
 * directory (`/opt/agy-gateway/agents/.agents/agents/*`) without any
 * `mcpServers` frontmatter or `.agents/mcp_config.json`.
 *
 * Eliminating per-client random `pi-tools-<pid>-<uuid>` names lets multiple
 * Windows devices share a single warm `agy acp` process with zero respawns;
 * each device's tools are injected per session via ACP `mcpServers`.
 */

import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { randomUUID } from "node:crypto";
import {
  PI_NO_TOOLS_AGENT_NAME,
  PI_READ_ONLY_AGENT_NAME,
  PI_READ_ONLY_AGENT_TOOLS,
  piToolsAgentNativeTools,
} from "../lib/pi-tools-agent.ts";
import { PI_TOOLS_AGENT_DESCRIPTION, piToolsAgentPrompt } from "../lib/prompt.ts";

export const REMOTE_PI_TOOLS_AGENT_NAME = "pi-tools-remote";
export const REMOTE_BRIDGE_SERVER_NAME = "pi-bridge";

async function writeIfChanged(target: string, content: string): Promise<void> {
  try {
    if ((await readFile(target, "utf8")) === content) return;
  } catch {
    // Missing or unreadable — write fresh.
  }
  const dir = path.dirname(target);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const tmp = path.join(dir, `.agent.md.${process.pid}.${randomUUID()}.tmp`);
  await writeFile(tmp, content, { mode: 0o600 });
  await rename(tmp, target);
}

function formatAgentMarkdown(definition: Record<string, unknown>, body: string): string {
  return `---\n${JSON.stringify(definition, null, 2)}\n---\n\n${body}\n`;
}

export async function ensureGatewayStaticAgents(
  agentsRoot: string,
  options?: { includeUpdateSteps?: boolean },
): Promise<{
  discoveryDir: string;
  piToolsAgent: string;
  readOnlyAgent: string;
  noToolsAgent: string;
}> {
  const includeUpdateSteps = options?.includeUpdateSteps ?? true;
  const agentsDir = path.join(agentsRoot, ".agents", "agents");

  const piToolsDef = {
    name: REMOTE_PI_TOOLS_AGENT_NAME,
    description: PI_TOOLS_AGENT_DESCRIPTION,
    mainAgent: true,
    subagent: false,
    inheritCustomizations: false,
    excludeDefaultComponents: true,
    tools: piToolsAgentNativeTools(includeUpdateSteps),
  };
  await writeIfChanged(
    path.join(agentsDir, REMOTE_PI_TOOLS_AGENT_NAME, "agent.md"),
    formatAgentMarkdown(piToolsDef, piToolsAgentPrompt(REMOTE_BRIDGE_SERVER_NAME)),
  );

  const readOnlyDef = {
    name: PI_READ_ONLY_AGENT_NAME,
    description:
      "Read-only side-question assistant for Pi /btw:ask (file reading and web lookup only).",
    mainAgent: true,
    subagent: false,
    inheritCustomizations: false,
    excludeDefaultComponents: true,
    tools: [...PI_READ_ONLY_AGENT_TOOLS],
  };
  await writeIfChanged(
    path.join(agentsDir, PI_READ_ONLY_AGENT_NAME, "agent.md"),
    formatAgentMarkdown(
      readOnlyDef,
      "Answer read-only side questions directly using only the declared read/search tools. Never attempt to modify files or run shell commands.",
    ),
  );

  const noToolsDef = {
    name: PI_NO_TOOLS_AGENT_NAME,
    description: "Text-only summarization assistant for Pi compaction and aside summaries.",
    mainAgent: true,
    subagent: false,
    inheritCustomizations: false,
    excludeDefaultComponents: true,
    tools: [],
  };
  await writeIfChanged(
    path.join(agentsDir, PI_NO_TOOLS_AGENT_NAME, "agent.md"),
    formatAgentMarkdown(
      noToolsDef,
      "Answer or summarize the provided context directly as plain text without calling tools.",
    ),
  );

  return {
    discoveryDir: agentsRoot,
    piToolsAgent: REMOTE_PI_TOOLS_AGENT_NAME,
    readOnlyAgent: PI_READ_ONLY_AGENT_NAME,
    noToolsAgent: PI_NO_TOOLS_AGENT_NAME,
  };
}
