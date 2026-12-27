# one-click launcher for the qq-bridge-plus stack
# components: QQ / SnowLuma / GPT-SoVITS / qq-bridge / DSH
#
# usage:
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts\start-all.ps1
#   ... -Status
#   ... -SkipQq -SkipDsh -SkipTts -SkipBridge -SkipSnowLuma
param(
  [switch]$Status,
  [switch]$SkipQq,
  [switch]$SkipDsh,
  [switch]$SkipTts,
  [switch]$SkipBridge,
  [switch]$SkipSnowLuma,
  [switch]$NoBrowser
)

# 注意：下面几个路径（NodeDir / SnowLumaDir / TtsDir / DshExe / QqExe）是作者本机的安装位置。
# 别人用之前请把它们改成自己机器上对应的真实路径，否则脚本会找不到程序。
# system PATH often lacks node.exe; make it reachable for child processes
$NodeDir = '你的路径\nodejs'
if (Test-Path (Join-Path $NodeDir 'node.exe')) { $env:PATH = $NodeDir + ';' + $env:PATH }
$NodeExe = Join-Path $NodeDir 'node.exe'

$Root = Split-Path -Parent $PSScriptRoot
$StateDir = Join-Path $Root 'state'
if (-not (Test-Path $StateDir)) { New-Item -ItemType Directory -Force -Path $StateDir | Out-Null }
$LogFile = Join-Path $StateDir 'start-all.log'

$SnowLumaDir = '你的路径\SnowLuma'
$SnowLumaEntry = Join-Path $SnowLumaDir 'index.mjs'
$TtsDir = '你的路径\GPT-SoVITS'
$TtsBat = Join-Path $TtsDir 'run_api.bat'
$DshExe = '你的路径\DeepSeek Harness.exe'
$QqExe = '你的路径\QQ.exe'
$BridgeDir = $Root

function Write-Log([string]$Message) {
  $line = '[' + (Get-Date).ToString('MM-dd HH:mm:ss') + '] ' + $Message
  Write-Host $line
  try { Add-Content -LiteralPath $LogFile -Value $line -Encoding UTF8 -ErrorAction Stop } catch { }
}

# Keep only the wanted QQ uin on the 3000/3001 OneBot ports.
# SnowLuma hooks every logged-in QQ process (hookAutoLoad), and both onebot_<uin>.json
# files ask for 3000/3001 - whichever account loads first wins. Move non-target uins
# to 3010/3011 so 3000/3001 always belongs to snowluma.agentUin (or injectUin when agentUin is empty).
function Sync-SnowLumaInjection {
  param([string]$Root = $PSScriptRoot)
  $target = '你的QQ号'
  try {
    $cfgPath = Join-Path (Split-Path $Root -Parent) 'config.json'
    $cfg = Get-Content $cfgPath -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($cfg.snowluma) {
      if ($cfg.snowluma.agentUin) { $target = [string]$cfg.snowluma.agentUin }
      elseif ($cfg.snowluma.injectUin) { $target = [string]$cfg.snowluma.injectUin }
    }
  } catch {}
  $cfgDir = Join-Path $SnowLumaDir 'config'
  $files = Get-ChildItem $cfgDir -Filter 'onebot_*.json' -ErrorAction SilentlyContinue
  foreach ($f in $files) {
    if ($f.Name -notmatch 'onebot_(\d+)\.json') { continue }
    $uin = $Matches[1]
    $isTarget = $uin -eq $target
    if ($isTarget) { $httpPort = 3000; $wsPort = 3001; $wantEnabled = $true } else { $httpPort = 3010; $wsPort = 3011; $wantEnabled = $false }
    try {
      $obj = Get-Content $f.FullName -Raw -Encoding UTF8 | ConvertFrom-Json
      $changed = $false
      foreach ($srv in @($obj.networks.httpServers)) {
        if (-not $srv) { continue }
        if ([int]$srv.port -ne $httpPort) { $srv.port = $httpPort; $changed = $true }
        if (-not $srv.PSObject.Properties['enabled'] -or [bool]$srv.enabled -ne $wantEnabled) { $srv | Add-Member -NotePropertyName enabled -NotePropertyValue $wantEnabled -Force; $changed = $true }
      }
      foreach ($srv in @($obj.networks.wsServers)) {
        if (-not $srv) { continue }
        if ([int]$srv.port -ne $wsPort) { $srv.port = $wsPort; $changed = $true }
        if (-not $srv.PSObject.Properties['enabled'] -or [bool]$srv.enabled -ne $wantEnabled) { $srv | Add-Member -NotePropertyName enabled -NotePropertyValue $wantEnabled -Force; $changed = $true }
      }
      if ($changed) {
        Copy-Item $f.FullName ($f.FullName + '.bak-port') -Force
        $jsonText = ($obj | ConvertTo-Json -Depth 20)
        [System.IO.File]::WriteAllText($f.FullName, $jsonText, (New-Object System.Text.UTF8Encoding($false)))
        if ($isTarget) { Write-Log ('SnowLuma: target uin ' + $uin + ' pinned to 3000/3001') } else { Write-Log ('SnowLuma: uin ' + $uin + ' onebot disabled (no listener), target ' + $target) }
      }
    } catch { Write-Log ('[warn] sync failed for ' + $f.Name + ': ' + $_.Exception.Message) }
  }
  return $target
}

function Test-SnowLumaUin {
  param([string]$Token, [string]$Want)
  if (-not $Token -or -not $Want) { return $true }
  try {
    $r = Invoke-RestMethod -Uri 'http://127.0.0.1:3000/get_login_info' -Headers @{ authorization = ('Bearer ' + $Token) } -TimeoutSec 6
    $uin = [string]$r.data.user_id
    if ($uin -ne $Want) { Write-Log ('[warn] 3000 is uin ' + $uin + ', expected ' + $Want); return $false }
    Write-Log ('SnowLuma uin check ok: 3000 -> ' + $uin)
    return $true
  } catch {
    Write-Log ('[warn] cannot verify 3000 uin: ' + $_.Exception.Message)
    return $false
  }
}
function Test-Port([int]$Port) {
  $client = New-Object System.Net.Sockets.TcpClient
  try {
    $iar = $client.BeginConnect('127.0.0.1', $Port, $null, $null)
    if (-not $iar.AsyncWaitHandle.WaitOne(800)) { return $false }
    $client.EndConnect($iar)
    return $true
  } catch { return $false } finally { $client.Close() }
}

function Test-Proc([string]$Name) {
  try { return [bool](Get-Process -Name $Name -ErrorAction Stop) } catch { return $false }
}

function Wait-Port([int]$Port, [int]$TimeoutSec) {
  $deadline = (Get-Date).AddSeconds($TimeoutSec)
  do {
    if (Test-Port $Port) { return $true }
    Start-Sleep -Seconds 3
  } while ((Get-Date) -lt $deadline)
  return $false
}

function Start-Hidden([string]$FilePath, [string]$Arguments, [string]$WorkDir) {
  if ($Arguments) {
    Start-Process -FilePath $FilePath -ArgumentList $Arguments -WorkingDirectory $WorkDir -WindowStyle Hidden | Out-Null
  } else {
    Start-Process -FilePath $FilePath -WorkingDirectory $WorkDir -WindowStyle Hidden | Out-Null
  }
}

# SnowLuma WebUI defaults to 5099 but falls back to 5100+ when the port is taken.
function Get-SnowLumaWebPort {
  $logDir = Join-Path $SnowLumaDir 'logs'
  if (Test-Path $logDir) {
    $log = Get-ChildItem $logDir -Filter 'snowluma-*.log' -ErrorAction SilentlyContinue | Sort-Object LastWriteTime -Descending | Select-Object -First 1
    if ($log) {
      $hit = Select-String -Path $log.FullName -Pattern 'WebUI\] listening http://127\.0\.0\.1:(\d+)' -ErrorAction SilentlyContinue | Select-Object -Last 1
      if ($hit -and $hit.Matches.Count -gt 0) {
        $port = 0
        if ([int]::TryParse($hit.Matches[0].Groups[1].Value, [ref]$port)) {
          if (Test-Port $port) { return $port }
        }
      }
    }
  }
  foreach ($p in 5099..5109) { if (Test-Port $p) { return $p } }
  return 0
}

function Open-Console([string]$Url) {
  try {
    Start-Process $Url | Out-Null
    $shown = $Url
    if ($shown.Contains('?token=')) { $shown = $shown.Substring(0, $shown.IndexOf('?token=')) }
    Write-Log ('opened: ' + $shown)
  } catch {
    $shown = $Url
    if ($shown.Contains('?token=')) { $shown = $shown.Substring(0, $shown.IndexOf('?token=')) }
    Write-Log ('[warn] cannot open browser: ' + $shown)
  }
}

function Get-States {
  return [pscustomobject]@{
    QQ       = Test-Proc 'QQ'
    SnowHttp = Test-Port 3000
    SnowWs   = Test-Port 3001
    Tts      = Test-Port 9880
    Dsh      = Test-Proc 'DeepSeek Harness'
    Bridge   = Test-Port 3100
  }
}

function Write-Summary($s) {
  Write-Log ('QQ=' + $(if ($s.QQ) { 'ok' } else { 'no' }) +
    '  SnowLuma=' + $(if ($s.SnowHttp -and $s.SnowWs) { 'ok' } else { 'no' }) +
    '  TTS=' + $(if ($s.Tts) { 'ok' } else { 'no' }) +
    '  DSH=' + $(if ($s.Dsh) { 'ok' } else { 'no' }) +
    '  bridge=' + $(if ($s.Bridge) { 'ok' } else { 'no' }))
}

$s = Get-States

if ($Status) {
  Write-Log '===== status ====='
  Write-Log ('QQ         : ' + $(if ($s.QQ) { 'running' } else { 'stopped' }))
  Write-Log ('SnowLuma   : ' + $(if ($s.SnowHttp -and $s.SnowWs) { 'running (3000/3001)' } elseif ($s.SnowHttp) { 'starting (3000 only)' } else { 'stopped' }))
  Write-Log ('GPT-SoVITS : ' + $(if ($s.Tts) { 'running (9880)' } else { 'stopped' }))
  Write-Log ('DSH        : ' + $(if ($s.Dsh) { 'running' } else { 'stopped' }))
  Write-Log ('qq-bridge  : ' + $(if ($s.Bridge) { 'running (3100)' } else { 'stopped' }))
  Write-Log '=================='
  exit 0
}

Write-Log '===== one-click start ====='

# 1) DSH
if (-not $SkipDsh) {
  if ($s.Dsh) { Write-Log 'DSH already running, skip' }
  elseif (Test-Path $DshExe) { Start-Hidden $DshExe '' (Split-Path -Parent $DshExe); Write-Log 'DSH started' }
  else { Write-Log ('[warn] DSH exe not found: ' + $DshExe) }
}

# 2) QQ (must be logged in before SnowLuma can hook it)
if (-not $SkipQq) {
  if ($s.QQ) { Write-Log 'QQ already running, skip' }
  elseif (Test-Path $QqExe) {
    Start-Hidden $QqExe '' (Split-Path -Parent $QqExe)
    Write-Log 'QQ started (make sure it finishes login)'
    Start-Sleep -Seconds 10
  } else { Write-Log ('[warn] QQ exe not found: ' + $QqExe) }
}

# 3) SnowLuma: run node index.mjs directly (its launcher.bat pauses on failure),
#    hookAutoLoad=true in its config/runtime.json makes it hook QQ automatically.
if (-not $SkipSnowLuma) {
  if ($s.SnowHttp -and $s.SnowWs) { Write-Log 'SnowLuma already running, skip' }
  elseif (Test-Path $SnowLumaEntry) {
    [void](Sync-SnowLumaInjection)
    Write-Log 'starting SnowLuma...'
    Start-Hidden $NodeExe 'index.mjs' $SnowLumaDir
    if (-not (Wait-Port 3000 120)) {
      Write-Log ('[warn] SnowLuma HTTP not ready within 120 s (port 3000). Check QQ login and ' + (Join-Path $SnowLumaDir 'logs'))
    } elseif (-not (Wait-Port 3001 20)) {
      Write-Log '[warn] SnowLuma WS not ready within 20 s (port 3001)'
    } else {
      Write-Log 'SnowLuma ready (3000/3001)'
      try {
        $cfgS = Get-Content (Join-Path (Split-Path $PSScriptRoot -Parent) 'config.json') -Raw -Encoding UTF8 | ConvertFrom-Json
        [void](Test-SnowLumaUin -Token ([string]$cfgS.snowluma.accessToken) -Want ([string]$cfgS.snowluma.agentUin))
      } catch {}
    }
  } else { Write-Log ('[warn] SnowLuma not found: ' + $SnowLumaEntry) }
}

# 4) GPT-SoVITS
if (-not $SkipTts) {
  if ($s.Tts) { Write-Log 'GPT-SoVITS already running, skip' }
  elseif (Test-Path $TtsBat) {
    Write-Log 'starting GPT-SoVITS...'
    Start-Hidden 'cmd.exe' ('/c ""' + $TtsBat + '""') $TtsDir
    if (-not (Wait-Port 9880 150)) { Write-Log '[warn] GPT-SoVITS not ready within 150 s (port 9880)' }
    else { Write-Log 'GPT-SoVITS ready (9880)' }
  } else { Write-Log ('[warn] run_api.bat not found: ' + $TtsBat) }
}

# 5) qq-bridge (start.bat keeps it alive in a loop)
if (-not $SkipBridge) {
  if ($s.Bridge) { Write-Log 'qq-bridge already running, skip' }
  elseif (Test-Path (Join-Path $BridgeDir 'start.bat')) {
    Write-Log 'starting qq-bridge...'
    Start-Hidden 'cmd.exe' ('/c ""' + (Join-Path $BridgeDir 'start.bat') + '""') $BridgeDir
    if (-not (Wait-Port 3100 60)) { Write-Log '[warn] qq-bridge console not ready within 60 s (port 3100)' }
    else { Write-Log 'qq-bridge ready (3100)' }
  } else {
    Start-Hidden $NodeExe 'src\bridge.js' $BridgeDir
    if (-not (Wait-Port 3100 60)) { Write-Log '[warn] qq-bridge console not ready within 60 s (port 3100)' }
    else { Write-Log 'qq-bridge ready (3100)' }
  }
}

$s = Get-States
Write-Summary $s

# after everything is up, open the SnowLuma WebUI and the qq-bridge console
if (-not $NoBrowser) {
  $snowPort = Get-SnowLumaWebPort
  if ($snowPort -gt 0) { Open-Console ('http://127.0.0.1:' + $snowPort + '/') }
  else { Write-Log '[warn] SnowLuma WebUI port not found, skip opening' }
  if (Test-Port 3100) {
    $bridgeUrl = 'http://127.0.0.1:3100/'
    $tokenFile = Join-Path $Root 'state\console-token'
    if (Test-Path $tokenFile) {
      $consoleToken = ''
      try { $consoleToken = ([string](Get-Content -LiteralPath $tokenFile -Raw -ErrorAction Stop)).Trim() } catch { }
      if ($consoleToken) { $bridgeUrl = $bridgeUrl + '?token=' + [uri]::EscapeDataString($consoleToken) }
    }
    Open-Console $bridgeUrl
  }
  else { Write-Log '[warn] qq-bridge console (3100) not ready, skip opening' }
}

Write-Log '===== done ====='

