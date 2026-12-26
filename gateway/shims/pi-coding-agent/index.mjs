import os from "node:os";
import path from "node:path";

export function getAgentDir() {
  const raw = process.env.PI_CODING_AGENT_DIR?.trim();
  if (!raw) return path.join(os.homedir(), ".pi", "agent");
  if (raw === "~") return os.homedir();
  if (raw.startsWith("~/") || raw.startsWith("~\\")) {
    return path.join(os.homedir(), raw.slice(2));
  }
  return path.resolve(raw);
}
