param(
  [ValidateSet('start','stop','prune','status')]
  [string]$Action = 'status',
  [int]$Port = 9880,
  [int]$TimeoutSeconds = 180
)
# GPT-SoVITS 服务的进程托管小工具（桥接与一键启动脚本共用）。
#   start  : 服务没在跑就按需拉起，等端口就绪（首次加载模型约 30-60 秒）
#   stop   : 只停「python.exe + api_v2.py」这种我们认识的进程，别的占 9880 的进程不碰
#   prune  : 把该进程的工作集（WorkingSet）换出到页面文件，物理内存立刻还给系统，
#            权重仍在显存里，下次合成时缺页装回即可，服务不重启
#   status : 打印运行状态与工作集大小
$ErrorActionPreference = 'Continue'
$TtsDir = '<GPT-SoVITS目录>'
$Python = Join-Path $TtsDir 'runtime\python.exe'
$Entry  = Join-Path $TtsDir 'api_v2.py'

function Get-TtsPid {
  try {
    $conn = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction Stop | Select-Object -First 1
    if ($conn) { return [int]$conn.OwningProcess }
  } catch { }
  return 0
}

function Test-TtsProcess([int]$procId) {
  if ($procId -le 0) { return $false }
  $p = Get-CimInstance Win32_Process -Filter ('ProcessId=' + $procId) -ErrorAction SilentlyContinue
  if (-not $p) { return $false }
  if ($p.Name -notlike '*python*') { return $false }
  return ($p.CommandLine -like '*api_v2.py*')
}

switch ($Action) {
  'status' {
    $ttsPid = Get-TtsPid
    if ($ttsPid -eq 0) { Write-Output 'stopped'; break }
    $p = Get-Process -Id $ttsPid -ErrorAction SilentlyContinue
    if ($p) { Write-Output ('running pid={0} ws={1}MB' -f $ttsPid, [int]($p.WorkingSet64 / 1MB)) }
    else { Write-Output ('running pid=' + $ttsPid) }
  }
  'start' {
    if ((Get-TtsPid) -gt 0) { Write-Output 'already-running'; break }
    if (-not (Test-Path -LiteralPath $Python)) { Write-Output 'error: python.exe not found'; exit 1 }
    $env:PYTORCH_CUDA_ALLOC_CONF = 'expandable_segments:True'
    Start-Process -FilePath $Python -ArgumentList @($Entry, '-a', '127.0.0.1', '-p', [string]$Port) -WorkingDirectory $TtsDir -WindowStyle Hidden
    $sw = [Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $TimeoutSeconds) {
      Start-Sleep -Milliseconds 800
      $ttsPid = Get-TtsPid
      if ($ttsPid -gt 0) { Write-Output ('started pid={0} after {1}s' -f $ttsPid, [int]$sw.Elapsed.TotalSeconds); exit 0 }
    }
    Write-Output 'start-timeout'
    exit 1
  }
  'stop' {
    $ttsPid = Get-TtsPid
    if ($ttsPid -eq 0) { Write-Output 'not-running'; break }
    if (-not (Test-TtsProcess $ttsPid)) { Write-Output ('skip: pid ' + $ttsPid + ' 不是托管的 api_v2.py'); break }
    Stop-Process -Id $ttsPid -Force -ErrorAction SilentlyContinue
    Start-Sleep -Milliseconds 500
    Write-Output ('stopped pid=' + $ttsPid)
  }
  'prune' {
    $ttsPid = Get-TtsPid
    if ($ttsPid -eq 0) { Write-Output 'not-running'; break }
    $typeCode = @"
using System;
using System.Runtime.InteropServices;
public static class TtsMem {
  [DllImport("psapi.dll", SetLastError = true)]
  public static extern bool EmptyWorkingSet(IntPtr hProcess);
}
"@
    Add-Type -TypeDefinition $typeCode -ErrorAction SilentlyContinue
    $p = Get-Process -Id $ttsPid -ErrorAction SilentlyContinue
    if (-not $p) { Write-Output 'not-running'; break }
    $before = [int]($p.WorkingSet64 / 1MB)
    [void][TtsMem]::EmptyWorkingSet($p.Handle)
    Start-Sleep -Milliseconds 400
    $p.Refresh()
    Write-Output ('pruned pid={0} {1}MB->{2}MB' -f $ttsPid, $before, [int]($p.WorkingSet64 / 1MB))
  }
}
