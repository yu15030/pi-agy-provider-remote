param(
  [string]$TarballPath = (Join-Path (Split-Path $PSScriptRoot -Parent) "dist\pi-agy-provider-1.1.38.tgz"),
  [string]$InstallDir = (Join-Path $env:USERPROFILE ".pi\agent\packages\pi-agy-provider-remote"),
  [string]$GatewayUrl = "",
  [string]$GatewayFallbackUrl = "",
  [string]$GatewayToken = "",
  [string]$GatewayCaFile = ""
)

$ErrorActionPreference = "Stop"

if (-not (Test-Path -LiteralPath $TarballPath)) {
  throw "Tarball not found: $TarballPath"
}

$agentDir = Join-Path $env:USERPROFILE ".pi\agent"
$settingsPath = Join-Path $agentDir "settings.json"
$backupPath = "$settingsPath.bak-20261226"

New-Item -ItemType Directory -Force -Path $agentDir | Out-Null
New-Item -ItemType Directory -Force -Path (Split-Path $InstallDir -Parent) | Out-Null

# 1. Backup existing settings.json (preserve first snapshot if not already backed up)
if ((Test-Path -LiteralPath $settingsPath) -and -not (Test-Path -LiteralPath $backupPath)) {
  Copy-Item -LiteralPath $settingsPath -Destination $backupPath -Force
  Write-Host "Backed up settings.json to $backupPath"
}

# 2. Extract tarball cleanly into $InstallDir
$tempExtract = Join-Path $env:TEMP ("pi-agy-install-" + [guid]::NewGuid().ToString("N").Substring(0, 8))
New-Item -ItemType Directory -Force -Path $tempExtract | Out-Null
try {
  tar -xzf $TarballPath -C $tempExtract
  if ($LASTEXITCODE -ne 0) {
    throw "tar extraction failed with exit code $LASTEXITCODE"
  }
  $pkgRoot = Join-Path $tempExtract "package"
  if (-not (Test-Path -LiteralPath (Join-Path $pkgRoot "index.ts"))) {
    throw "Extracted archive does not contain package/index.ts"
  }
  if (Test-Path -LiteralPath $InstallDir) {
    Remove-Item -LiteralPath $InstallDir -Recurse -Force
  }
  New-Item -ItemType Directory -Force -Path $InstallDir | Out-Null
  Copy-Item -Path (Join-Path $pkgRoot "*") -Destination $InstallDir -Recurse -Force
} finally {
  Remove-Item -LiteralPath $tempExtract -Recurse -Force -ErrorAction SilentlyContinue
}

# 3. Install runtime dependencies (skip dev & peer dependencies)
Push-Location $InstallDir
try {
  npm install --omit=dev --no-audit --no-fund
  if ($LASTEXITCODE -ne 0) {
    throw "npm install failed with exit code $LASTEXITCODE"
  }
} finally {
  Pop-Location
}

$installedCaFile = ""
if ($GatewayCaFile) {
  if (-not (Test-Path -LiteralPath $GatewayCaFile)) {
    throw "Gateway CA file not found: $GatewayCaFile"
  }
  $caDir = Join-Path $agentDir "antigravity"
  New-Item -ItemType Directory -Force -Path $caDir | Out-Null
  $installedCaFile = Join-Path $caDir "gateway-ca.crt"
  Copy-Item -LiteralPath $GatewayCaFile -Destination $installedCaFile -Force
  Write-Host "Installed gateway CA certificate to $installedCaFile"
}

# 4. Update ~/.pi/agent/settings.json atomically without touching unrelated settings
$updateScript = @'
const fs = require("fs");
const path = require("path");

const settingsPath = process.env.PI_AGY_SETTINGS_PATH;
const installDir = process.env.PI_AGY_INSTALL_DIR;
const gatewayUrl = process.env.PI_AGY_GW_URL || "";
const gatewayFallbackUrl = process.env.PI_AGY_GW_FALLBACK_URL || "";
const gatewayToken = process.env.PI_AGY_GW_TOKEN || "";
const gatewayCaFile = process.env.PI_AGY_GW_CA_FILE || "";

let doc = {};
if (fs.existsSync(settingsPath)) {
  const raw = fs.readFileSync(settingsPath, "utf8").replace(/^\uFEFF/, "");
  doc = raw.trim() ? JSON.parse(raw) : {};
}

const packages = Array.isArray(doc.packages) ? [...doc.packages] : [];
const normalizedTarget = path.resolve(installDir).toLowerCase();
const hasPackage = packages.some((entry) => {
  const src = typeof entry === "string" ? entry : (entry && entry.source);
  if (typeof src !== "string" || !src.trim()) return false;
  return path.resolve(src).toLowerCase() === normalizedTarget;
});
if (!hasPackage) {
  packages.push(installDir);
}
doc.packages = packages;

if (Array.isArray(doc.enabledModels) && !doc.enabledModels.includes("antigravity/*")) {
  doc.enabledModels = [...doc.enabledModels, "antigravity/*"];
}

const agy = (doc.antigravity && typeof doc.antigravity === "object" && !Array.isArray(doc.antigravity))
  ? { ...doc.antigravity }
  : {};
agy.transport = "remote";
if (gatewayUrl || gatewayFallbackUrl || gatewayToken || gatewayCaFile) {
  const gw = (agy.gateway && typeof agy.gateway === "object" && !Array.isArray(agy.gateway))
    ? { ...agy.gateway }
    : {};
  if (gatewayUrl) gw.url = gatewayUrl;
  if (gatewayFallbackUrl) gw.fallbackUrl = gatewayFallbackUrl;
  if (gatewayToken) gw.token = gatewayToken;
  if (gatewayCaFile) gw.caFile = gatewayCaFile;
  agy.gateway = gw;
}
doc.antigravity = agy;

const tmpPath = `${settingsPath}.tmp-${process.pid}`;
fs.writeFileSync(tmpPath, JSON.stringify(doc, null, 2) + "\n", "utf8");
fs.renameSync(tmpPath, settingsPath);
console.log("SETTINGS_UPDATED_OK");
'@

$env:PI_AGY_SETTINGS_PATH = $settingsPath
$env:PI_AGY_INSTALL_DIR = $InstallDir
$env:PI_AGY_GW_URL = $GatewayUrl
$env:PI_AGY_GW_FALLBACK_URL = $GatewayFallbackUrl
$env:PI_AGY_GW_TOKEN = $GatewayToken
$env:PI_AGY_GW_CA_FILE = $installedCaFile
try {
  node -e $updateScript
  if ($LASTEXITCODE -ne 0) {
    throw "Failed to update settings.json"
  }
} finally {
  Remove-Item Env:PI_AGY_SETTINGS_PATH -ErrorAction SilentlyContinue
  Remove-Item Env:PI_AGY_INSTALL_DIR -ErrorAction SilentlyContinue
  Remove-Item Env:PI_AGY_GW_URL -ErrorAction SilentlyContinue
  Remove-Item Env:PI_AGY_GW_FALLBACK_URL -ErrorAction SilentlyContinue
  Remove-Item Env:PI_AGY_GW_TOKEN -ErrorAction SilentlyContinue
  Remove-Item Env:PI_AGY_GW_CA_FILE -ErrorAction SilentlyContinue
}

Write-Host "Installed pi-agy-provider-remote to: $InstallDir"
Write-Host "Updated settings: $settingsPath (transport=remote, gateway URL/Token configured without logging secrets)"
