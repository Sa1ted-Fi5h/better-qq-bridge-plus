// 显卡占用探针 —— 决定这张图走本机 ComfyUI 还是走云端。
//
// 为什么需要：本机 ComfyUI 出图要独占 5~7 GB 显存，主人在打游戏或显存本来就紧的时候
// 再挤进去，会把游戏卡成一帧一帧、甚至把 ComfyUI 自己挤到换页。所以生图前先看一眼：
// 显存松、没人占着 GPU → 走本地（不花钱、画风是千问）；显存紧 / 有游戏在跑 → 走云端（快、不抢显存）。
//
// 只读探针：只跑 nvidia-smi 和列进程，不动任何东西；探测失败一律判「走云端」（宁可花钱也别卡住主机的游戏）。
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

export const GPU_DEFAULTS = {
  enabled: true,
  // 显存占用超过这个百分比就不挤进去（8 GB 卡上 75% ≈ 6.1 GB，留给本地生图约 1.9 GB，
  // 实测 Qwen-Image 2.1 在 8 GB 上要 5~6.5 GB，所以超过就别硬来）。
  maxUsedPercent: 70,
  // GPU 利用率持续偏高也算「有人在用」，避免游戏/渲染在跑的时候抢进度。
  maxUtilPercent: 60,
  // 识别游戏：默认只认「可执行文件装在游戏库目录里」这一条（最可靠，普通软件不会装那儿）。
  // 进程名名单默认留空 —— 早先写过 steam/wegame/gamesdk，实测全误报：这些启动器常年常驻，
  // 主人根本没玩游戏也会被判「在玩」，于是永远走云端。要额外认某个游戏名再往这里加。
  gameProcessNames: [],
  // 从这些目录里找正在运行的 exe，命中即算在玩游戏（Steam 库的常见位置）。
  gameDirs: [
    'D:\\Program Files (x86)\\Steam\\steamapps\\common',
    'D:\\SteamLibrary\\steamapps\\common',
    'E:\\SteamLibrary\\steamapps\\common'
  ],
  // 系统 / 常驻进程，绝不算游戏。
  ignoreNames: [
    'qq.exe', 'qqex.exe', 'wechat.exe', 'msedge.exe', 'msedgewebview2.exe', 'chrome.exe',
    'explorer.exe', 'windowsterminal.exe', 'code.exe', 'node.exe', 'python.exe',
    'nvidia overlay.exe', 'nvcontainer.exe', 'searchhost.exe', 'startmenuexperiencehost.exe',
    'textinputhost.exe', 'shellexperiencehost.exe', 'translucenttb.exe', 'lghub_system_tray.exe',
    'applicationframehost.exe', 'crossdeviceresume.exe', 'comfyui',
    'gamesdk.exe', 'gameoverlayui.exe', 'steam.exe', 'steamwebhelper.exe',
    'epicgameslauncher.exe', 'wegame.exe', 'battle.net.exe'
  ]
};

function num(v) {
  const n = Number(String(v).trim());
  return Number.isFinite(n) ? n : NaN;
}

/** 查显卡总量/已用/利用率。查不到返回 null（调用方按「走云端」处理）。 */
export async function readGpuStats(timeoutMs = 6000) {
  try {
    const { stdout } = await execFileAsync(
      'nvidia-smi',
      ['--query-gpu=memory.used,memory.total,utilization.gpu', '--format=csv,noheader,nounits'],
      { timeout: timeoutMs, windowsHide: true, encoding: 'utf8' }
    );
    const first = String(stdout || '').trim().split(/\r?\n/u)[0] || '';
    const [used, total, util] = first.split(',').map(num);
    if (!Number.isFinite(used) || !Number.isFinite(total) || total <= 0) return null;
    return {
      usedMiB: used,
      totalMiB: total,
      utilPercent: Number.isFinite(util) ? util : null,
      usedPercent: Math.round((used / total) * 1000) / 10
    };
  } catch {
    return null;
  }
}

/** 正在跑的前台进程里，有没有看起来像游戏的。只看进程名 + 可执行路径，不读窗口标题。 */
export async function readGameProcesses(cfg = {}, timeoutMs = 8000) {
  const conf = { ...GPU_DEFAULTS, ...cfg };
  const ignore = new Set((conf.ignoreNames || []).map((s) => String(s).toLowerCase()));
  const dirs = (conf.gameDirs || []).map((s) => String(s).toLowerCase().replace(/[\\/]+$/u, ''));
  let rows = [];
  try {
    const { stdout } = await execFileAsync(
      'powershell',
      ['-NoProfile', '-NonInteractive', '-Command',
        // 只要「有主窗口」的进程：后台常驻的启动器/服务没有主窗口，不会被误判成在玩游戏。
        "Get-Process | Where-Object { $_.MainWindowHandle -ne 0 } | Select-Object ProcessName,Path | ConvertTo-Json -Compress"],
      { timeout: timeoutMs, windowsHide: true, encoding: 'utf8' }
    );
    const parsed = JSON.parse(String(stdout || '[]').trim() || '[]');
    rows = Array.isArray(parsed) ? parsed : [parsed];
  } catch {
    return [];
  }
  const games = [];
  for (const row of rows) {
    const name = String(row?.ProcessName || '').toLowerCase();
    const full = String(row?.Path || '').toLowerCase();
    if (!name && !full) continue;
    if (ignore.has(name + '.exe') || ignore.has(name)) continue;
    // ① 进程名命中「游戏平台/启动器」名单（steam/wegame 之类：有窗口且不是后台服务）
    const byName = (conf.gameProcessNames || []).some((k) => name === String(k).replace(/\.exe$/u, '') || name.includes(String(k).replace(/\.exe$/u, '')));
    // ② 可执行文件在 Steam 库的 common 目录里（最可靠：普通软件不会装在那儿）
    const byPath = dirs.some((d) => d !== '' && full.startsWith(d + '\\')) && !full.includes('steamapps\\common\\steamworks');
    if (byName || byPath) games.push({ name: name + '.exe', path: String(row?.Path || '') });
  }
  return games;
}

/**
 * 综合判断这一张图该走哪条路。
 * 返回 { backend: 'comfy'|'cloud', reason, gpu, games }，任何探测异常都不抛，一律回落 cloud。
 */
export async function decideDrawBackend(rawCfg = {}) {
  const cfg = { ...GPU_DEFAULTS, ...(rawCfg || {}) };
  if (cfg.enabled === false) return { backend: 'comfy', reason: '显存检测已关闭，按本地出图', gpu: null, games: [] };
  const gpu = await readGpuStats();
  if (!gpu) return { backend: 'cloud', reason: '查不到显卡状态（nvidia-smi 不可用），走云端稳妥', gpu: null, games: [] };
  const games = await readGameProcesses(cfg);
  if (games.length) {
    return { backend: 'cloud', reason: '你在玩 ' + games.slice(0, 2).map((g) => g.name).join(' / ') + '，不抢显卡', gpu, games };
  }
  if (gpu.usedPercent >= Number(cfg.maxUsedPercent)) {
    return { backend: 'cloud', reason: '显存已占 ' + gpu.usedPercent + '%（' + Math.round(gpu.usedMiB) + '/' + Math.round(gpu.totalMiB) + ' MB），不挤进去', gpu, games };
  }
  if (gpu.utilPercent !== null && gpu.utilPercent >= Number(cfg.maxUtilPercent)) {
    return { backend: 'cloud', reason: '显卡正忙（利用率 ' + gpu.utilPercent + '%），不抢', gpu, games };
  }
  return {
    backend: 'comfy',
    reason: '显存 ' + gpu.usedPercent + '%（' + Math.round(gpu.usedMiB) + '/' + Math.round(gpu.totalMiB) + ' MB）、没在玩游戏，走本机',
    gpu,
    games
  };
}
