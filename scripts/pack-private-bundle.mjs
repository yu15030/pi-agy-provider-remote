/**
 * Build a self-contained, zero-config private portable extension bundle:
 * `dist/private/pi-agy-provider-portable-<version>.zip`
 *
 * Reads gateway URL, token, and CA certificate dynamically from the local
 * `~/.pi/agent/settings.json` (never hardcoded, never logged, git-ignored).
 */

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "..");

function expandHome(raw) {
  const trimmed = String(raw || "").trim();
  if (trimmed === "~") return os.homedir();
  if (trimmed.startsWith("~/") || trimmed.startsWith("~\\")) {
    return path.join(os.homedir(), trimmed.slice(2));
  }
  return trimmed;
}

function readLocalGatewayConfig() {
  const agentDir = process.env.PI_CODING_AGENT_DIR
    ? expandHome(process.env.PI_CODING_AGENT_DIR)
    : path.join(os.homedir(), ".pi", "agent");
  const settingsPath = path.join(agentDir, "settings.json");
  if (!existsSync(settingsPath)) {
    throw new Error(`Settings file not found: ${settingsPath}`);
  }
  const doc = JSON.parse(readFileSync(settingsPath, "utf8").replace(/^\uFEFF/, ""));
  const gw = doc?.antigravity?.gateway ?? doc?.["pi-agy"]?.gateway;
  const url = typeof gw?.url === "string" ? gw.url.trim() : "";
  const fallbackUrl = typeof gw?.fallbackUrl === "string" ? gw.fallbackUrl.trim() : "";
  const token = typeof gw?.token === "string" ? gw.token.trim() : "";
  let caPem = typeof gw?.caPem === "string" ? gw.caPem.trim() : "";
  if (!caPem && typeof gw?.caFile === "string" && gw.caFile.trim()) {
    const caPath = expandHome(gw.caFile);
    if (!existsSync(caPath)) {
      throw new Error(`Configured gateway CA file not found: ${caPath}`);
    }
    caPem = readFileSync(caPath, "utf8").trim();
  }
  if (!url || !token || !caPem) {
    throw new Error("Missing antigravity.gateway.{url, token, caPem/caFile} in settings.json");
  }
  return { url, ...(fallbackUrl && fallbackUrl !== url ? { fallbackUrl } : {}), token, caPem };
}

function main() {
  const pkgJson = JSON.parse(readFileSync(path.join(repoRoot, "package.json"), "utf8"));
  const version = pkgJson.version || "0.0.0";
  const { url, fallbackUrl, token, caPem } = readLocalGatewayConfig();

  const outDir = path.join(repoRoot, "dist", "private");
  mkdirSync(outDir, { recursive: true });
  const zipPath = path.join(outDir, `pi-agy-provider-portable-${version}.zip`);

  const tempDir = mkdtempSync(path.join(os.tmpdir(), "pi-agy-portable-"));
  try {
    // 1. Create clean npm tarball without gateway/, bench/, test/, etc.
    const packOut = execFileSync("npm", ["pack", "--pack-destination", tempDir], {
      cwd: repoRoot,
      shell: process.platform === "win32",
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    }).trim();
    const tgzName = packOut.split(/\r?\n/).pop()?.trim();
    if (!tgzName) {
      throw new Error("npm pack did not report an output filename");
    }
    const tgzPath = path.join(tempDir, tgzName);

    // 2. Extract into pi-agy-provider-remote/
    execFileSync("tar", ["-xzf", tgzPath, "-C", tempDir], { stdio: "inherit" });
    const extracted = path.join(tempDir, "package");
    const bundleDir = path.join(tempDir, "pi-agy-provider-remote");
    renameSync(extracted, bundleDir);

    // 3. Embed bundled-gateway.json (no clientId so every device stays isolated)
    const bundledConfig = {
      transport: "remote",
      gateway: {
        url,
        ...(fallbackUrl ? { fallbackUrl } : {}),
        token,
        caPem,
      },
    };
    writeFileSync(
      path.join(bundleDir, "bundled-gateway.json"),
      `${JSON.stringify(bundledConfig, null, 2)}\n`,
      { encoding: "utf8", mode: 0o600 },
    );

    // 4. Write concise portable README (zero secrets)
    const readme = [
      "pi-agy-provider 私有便携版",
      "==========================",
      "",
      "使用步骤（目标 Windows 电脑只需装好 Node.js 和 Pi）：",
      "1. 解压本压缩包到任意固定目录（不要解压后就删）。",
      "2. 在 PowerShell 运行：",
      "   pi install <解压后的 pi-agy-provider-remote 文件夹路径>",
      "3. 重启或 /reload Pi，即可直接使用远端模型和本机工具，无需额外配置。",
      "",
      "说明：",
      "- 每台电脑首次运行会自动生成独立的 clientId，同一台电脑多开窗口/Subagent 也会自动分配独立连接 ID，互不踢下线、不串台。",
      "- 若内置了备用线路（fallbackUrl），当直连端口被防火墙拦截或超时时会自动切换到备用 HTTPS/WSS 线路。",
      "- 此压缩包内置访问凭据和服务器公钥证书，等同于访问权限，请勿上传到公开仓库或网盘。",
      "- 若包泄露，只需在服务器更换 AGY_GATEWAY_TOKEN 并重启 agy-gateway 即可全部失效。",
      "",
    ].join("\r\n");
    writeFileSync(path.join(bundleDir, "PORTABLE-README.txt"), readme, "utf8");

    // 5. Install runtime dependencies ONLY (avoid bundling host peerDependencies)
    execFileSync(
      "npm",
      ["install", "--omit=dev", "--legacy-peer-deps", "--no-audit", "--no-fund"],
      {
        cwd: bundleDir,
        shell: process.platform === "win32",
        stdio: "inherit",
      },
    );

    // 6. Verify dependency hygiene
    const hasWs = existsSync(path.join(bundleDir, "node_modules", "ws", "package.json"));
    const hasEffect = existsSync(path.join(bundleDir, "node_modules", "effect", "package.json"));
    const hasBundled = existsSync(path.join(bundleDir, "bundled-gateway.json"));
    const hasEarendil = existsSync(path.join(bundleDir, "node_modules", "@earendil-works"));
    if (!hasWs || !hasEffect || !hasBundled || hasEarendil) {
      throw new Error(
        `Bundle verification failed: ws=${hasWs} effect=${hasEffect} bundled=${hasBundled} earendil=${hasEarendil}`,
      );
    }

    // 7. Compress into dist/private/pi-agy-provider-portable-<version>.zip
    if (existsSync(zipPath)) {
      rmSync(zipPath, { force: true });
    }
    if (process.platform === "win32") {
      execFileSync(
        "pwsh",
        [
          "-NoProfile",
          "-Command",
          `Compress-Archive -Path '${bundleDir.replace(/'/g, "''")}' -DestinationPath '${zipPath.replace(/'/g, "''")}' -Force`,
        ],
        { stdio: "inherit" },
      );
    } else {
      execFileSync("zip", ["-rq", zipPath, "pi-agy-provider-remote"], {
        cwd: tempDir,
        stdio: "inherit",
      });
    }

    const sizeMb = (statSync(zipPath).size / (1024 * 1024)).toFixed(2);
    console.log(
      `PORTABLE_BUNDLE_OK path=${zipPath} sizeMB=${sizeMb} ws=${hasWs} effect=${hasEffect} bundled=${hasBundled} earendil=${hasEarendil}`,
    );
  } finally {
    rmSync(tempDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
  }
}

main();
