param(
  [Parameter(Mandatory = $true)]
  [string]$HostAddr,
  [int]$SshPort = 22,
  [string]$User = "root",
  [string]$KeyPath = "$env:USERPROFILE\.ssh\id_ed25519",
  [int]$LocalPort = 18765,
  [int]$RemotePort = 18765
)

Write-Host "Starting SSH local tunnel: 127.0.0.1:$LocalPort -> ${HostAddr}:$RemotePort (via SSH port $SshPort)"
Write-Host "Press Ctrl+C to stop."
ssh -N `
  -L "${LocalPort}:127.0.0.1:${RemotePort}" `
  -p $SshPort `
  -i $KeyPath `
  -o ServerAliveInterval=15 `
  -o ServerAliveCountMax=3 `
  -o ExitOnForwardFailure=yes `
  "${User}@${HostAddr}"
