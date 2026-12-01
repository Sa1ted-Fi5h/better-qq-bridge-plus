# Stop local services for qq-bridge-plus. By default stops: qq-bridge, SnowLuma, GPT-SoVITS.
# DSH and QQ are left running unless -IncludeDsh / -IncludeQq is given.
# Usage: stop-all.ps1 [-IncludeDsh] [-IncludeQq] [-KeepTts] [-DryRun]
param(
  [switch]$IncludeDsh,
  [switch]$IncludeQq,
  [switch]$KeepTts,
  [switch]$DryRun
)
$ErrorActionPreference = 'Continue'
$Root = Split-Path -Parent $PSScriptRoot
$LogFile = Join-Path $Root 'state\stop-all.log'

function Write-Log([string]$msg) {
  $line = "[{0}] {1}" -f (Get-Date -Format 'HH:mm:ss'), $msg
  Write-Host $line
  try { Add-Content -Path $LogFile -Value $line -Encoding UTF8 } catch {}
}

function Get-PortPids([int]$port) {
  try {
    return @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction Stop |
      Select-Object -ExpandProperty OwningProcess -Unique)
  } catch { return @() }
}

function Stop-Tree([int]$procId, [string]$label) {
  if ($DryRun) { Write-Log "would stop: $label (PID $procId)"; return }
  try {
    & taskkill /PID $procId /T /F 2>$null | Out-Null
    Write-Log "stopped: $label (PID $procId)"
  } catch {
    Write-Log "failed: $label (PID $procId): $($_.Exception.Message)"
  }
}

Write-Log ("stop-all begin" + $(if ($DryRun) { " (dry run)" } else { "" }))

# 1) bridge: kill its console guard (start.bat loop) first, then node on 3100.
$guards = @(Get-Process cmd -ErrorAction SilentlyContinue |
  Where-Object { $_.MainWindowTitle -like '*qq-bridge-plus*' })
if ($guards.Count -gt 0) {
  foreach ($c in $guards) { Stop-Tree ([int]$c.Id) 'bridge console guard' }
} else {
  Write-Log 'bridge console guard: none found'
}
$bridgePids = Get-PortPids 3100
if ($bridgePids.Count -eq 0) { Write-Log 'qq-bridge: not running' }
foreach ($p in $bridgePids) { Stop-Tree ([int]$p) 'qq-bridge (3100)' }

# 2) SnowLuma: OneBot HTTP/WS + WebUI ports.
$snowPids = @()
foreach ($port in 3000, 3001, 5099) { $snowPids += Get-PortPids $port }
$snowPids = @($snowPids | Select-Object -Unique)
if ($snowPids.Count -eq 0) { Write-Log 'SnowLuma: not running' }
foreach ($p in $snowPids) { Stop-Tree ([int]$p) 'SnowLuma' }

# 3) GPT-SoVITS.
if ($KeepTts) {
  Write-Log 'GPT-SoVITS: keep (requested)'
} else {
  $ttsPids = Get-PortPids 9880
  if ($ttsPids.Count -eq 0) { Write-Log 'GPT-SoVITS: not running' }
  foreach ($p in $ttsPids) { Stop-Tree ([int]$p) 'GPT-SoVITS (9880)' }
}

# 4) DSH desktop (opt-in only).
if (-not $IncludeDsh) {
  Write-Log 'DSH: keep (use -IncludeDsh to stop it)'
} else {
  $dsh = @(Get-Process -Name 'DeepSeek Harness' -ErrorAction SilentlyContinue)
  if ($dsh.Count -eq 0) { Write-Log 'DSH: not running' }
  foreach ($p in $dsh) { Stop-Tree ([int]$p.Id) 'DSH' }
}

# 5) QQ (opt-in only).
if (-not $IncludeQq) {
  Write-Log 'QQ: keep (use -IncludeQq to stop it)'
} else {
  $qq = @(Get-Process -Name 'QQ' -ErrorAction SilentlyContinue)
  if ($qq.Count -eq 0) { Write-Log 'QQ: not running' }
  foreach ($p in $qq) { Stop-Tree ([int]$p.Id) 'QQ' }
}

if (-not $DryRun) {
  Start-Sleep -Milliseconds 800
  $left = @()
  foreach ($port in 3000, 3001, 3100, 5099, 9880) { if ((Get-PortPids $port).Count -gt 0) { $left += $port } }
  if ($left.Count -eq 0) { Write-Log 'service ports all closed' } else { Write-Log ("still listening: " + ($left -join ',')) }
}
Write-Log 'stop-all done'
