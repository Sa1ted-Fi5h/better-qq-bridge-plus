param(
  [ValidateSet('start','stop','prune','status')]
  [string]$Action = 'status',
  [int]$Port = 8879,
  [int]$TimeoutSeconds = 240
)
# Drama3 Studio 服务的进程托管小工具（与 GSV 的 tts-service.ps1 对齐）。
#   start  : 服务没在跑就按需拉起，等 8879 端口就绪（首次加载模型可能 1-2 分钟）
#   stop   : 只停「python.exe + windows_launcher.py」这种我们认识的进程，别的占端口的不碰
#   prune  : 把该进程工作集换出，物理内存立刻还给系统（权重仍在显存，服务不重启）
#   status : 打印运行状态与工作集大小
$ErrorActionPreference = 'Continue'
$DramaDir = 'E:\Drama3-Studio'
$Python  = Join-Path $DramaDir 'runtime\python\python.exe'
$Entry   = Join-Path $DramaDir 'tools\windows_launcher.py'
$StartBat = Join-Path $DramaDir 'start.bat'

function Get-DramaPid {
  try {
    $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop | Select-Object -First 1
    if ($conn) { return [int]$conn.OwningProcess }
  } catch { }
  return 0
}

function Test-DramaProcess([int]$procId) {
  if ($procId -le 0) { return $false }
  $p = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $procId) -ErrorAction SilentlyContinue
  if (-not $p) { return $false }
  if ($p.Name -notlike '*python*') { return $false }
  return ($p.CommandLine -like '*windows_launcher.py*')
}

switch ($Action) {
  'status' {
    $dpid = Get-DramaPid
    if ($dpid -eq 0) { Write-Output 'stopped'; break }
    $p = Get-Process -Id $dpid -ErrorAction SilentlyContinue
    if ($p) { Write-Output ('running pid={0} ws={1}MB' -f $dpid, [int]($p.WorkingSet64 / 1MB)) }
    else { Write-Output ('running pid=' + $dpid) }
  }
  'start' {
    if ((Get-DramaPid) -gt 0) { Write-Output 'already-running'; break }
    if (-not (Test-Path -LiteralPath $StartBat)) { Write-Output 'error: start.bat not found'; exit 1 }
    $env:DRAMA_NO_PAUSE = '1'
    $env:PYTHONUTF8 = '1'
    $env:PYTHONIOENCODING = 'utf-8'
    # 经 cmd /c 启动 start.bat（前台 cmd /c start.bat --no-browser 实测 6s Ready 且不弹浏览器；
    # 直接 Start-Process bat 在 Hidden 窗口下派生会秒退）。--no-browser 透传给 launcher。
    $batCmd = '/c ""' + $StartBat + '" --no-browser"'
    Start-Process -FilePath "$env:ComSpec" -ArgumentList $batCmd -WorkingDirectory $DramaDir -WindowStyle Hidden
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $TimeoutSeconds) {
      Start-Sleep -Milliseconds 800
      $dpid = Get-DramaPid
      if ($dpid -gt 0) { Write-Output ('started pid={0} after {1}s' -f $dpid, [int]$sw.Elapsed.TotalSeconds); exit 0 }
    }
    Write-Output 'start-timeout'
    exit 1
  }
  'stop' {
    $dpid = Get-DramaPid
    if ($dpid -eq 0) { Write-Output 'not-running'; break }
    if (-not (Test-DramaProcess $dpid)) { Write-Output ('skip: pid ' + $dpid + ' 不是托管的 windows_launcher.py'); break }
    Stop-Process -Id $dpid -Force -ErrorAction SilentlyContinue
    Start-Sleep -Milliseconds 500
    Write-Output ('stopped pid=' + $dpid)
  }
  'prune' {
    $dpid = Get-DramaPid
    if ($dpid -eq 0) { Write-Output 'not-running'; break }
    $typeCode = @"
using System;
using System.Runtime.InteropServices;
public static class DramaMem {
  [DllImport("psapi.dll", SetLastError = true)]
  public static extern bool EmptyWorkingSet(IntPtr hProcess);
}
"@
    Add-Type -TypeDefinition $typeCode -ErrorAction SilentlyContinue
    $p = Get-Process -Id $dpid -ErrorAction SilentlyContinue
    if (-not $p) { Write-Output 'not-running'; break }
    $before = [int]($p.WorkingSet64 / 1MB)
    [void][DramaMem]::EmptyWorkingSet($p.Handle)
    Start-Sleep -Milliseconds 400
    $p.Refresh()
    Write-Output ('pruned pid={0} {1}MB->{2}MB' -f $dpid, $before, [int]($p.WorkingSet64 / 1MB))
  }
}
