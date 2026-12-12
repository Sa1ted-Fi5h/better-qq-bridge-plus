/**
 * 电脑操作（computer use）：截屏 + 鼠标键盘。
 *
 * 设计约束（与桥的交付红线一致）：
 *   - 零第三方依赖：只调 Windows 自带的 powershell.exe + 项目已在用的 ffmpeg。
 *   - 不落盘残留：截图写临时目录、用完即删（和 screen-understand.mjs 同一套做法）。
 *   - 权限判定全在 bridge.js（管理员私聊 / 开关 / 审批窗口），本文件只负责"执行"。
 *
 * 为什么用 PowerShell 而不是 robotjs / nut-js：
 *   那两个都要 node-gyp 编译，交付副本"clone 下来就能跑"就破了；P/Invoke 走系统自带的
 *   .NET，代价只有 Add-Type 的编译时间（每批动作一次，约 1~3 秒）。
 *
 * 动作脚本本体是同目录的 computer-act.ps1（单独放文件，避免把 C# 塞进 JS 字符串）。
 */
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

export const COMPUTER_DEFAULTS = {
  enabled: false,
  /** 截图最大宽度（gdigrab 抓主屏后等比缩到这么宽） */
  maxWidth: 1600,
  /** ffmpeg 路径（与看屏幕一致） */
  ffmpegPath: 'E:/GPT-SoVITS/runtime/ffmpeg.exe',
  captureTimeoutMs: 30000,
  /** 一次审批窗口的有效期（毫秒） */
  approvalWindowMs: 180000,
  /** 一个窗口内最多执行多少个动作 */
  maxActionsPerWindow: 200,
  /** 单个动作批次最多包含多少个动作 */
  maxActionsPerCall: 20,
  /** 动作之间的默认间隔（毫秒） */
  intervalMs: 60,
  /** 时间冷却（毫秒）。默认 0=不用——真正管着节奏的是下面的 seeRequireAct */
  seeMinIntervalMs: 0,
  /** 两次看之间必须夹一次真实操作（她做完动作要能立刻看到结果，不该干等冷却） */
  seeRequireAct: true,
  /** 没做过动作时，两次看之间的最小间隔（毫秒）。和 requireFreshViewMs 解耦：那个只管「动手前必须刚看过」 */
  seeIdleCooldownMs: 5000,
  /** 看屏幕取图方式：describe=外部视觉模型先说一遍（默认）/ image=只给图 / text=只给文字 */
  viewMode: 'describe',
  /** 识别用的视觉模型：留空=沿用 socialV2.screen 那套（baseUrl / model / apiKey / prompt 各自独立可覆盖） */
  /** 视觉模型走哪个 DSH provider（agnes 等）；留空=不指定，用下面的手填值 */
  visionProvider: '',
  visionBaseUrl: '',
  visionModel: '',
  visionApiKey: '',
  visionPrompt: '',
  /** 动手之前必须在这么久之内看过一次屏幕（先看清他在干什么，再决定要不要打扰） */
  requireFreshViewMs: 60000,
  /** 拦掉危险组合键（Win 键 / Alt+F4 / Ctrl+Alt+Del） */
  blockDangerousKeys: true
};

/** 需要挡掉的组合键 */
const DANGEROUS_KEY_PATTERNS = [
  { re: /(^|\+)\s*(l?win|r?win|win|meta|super|cmd)\s*(\+|$)/, why: 'Win 键（会切出桌面 / 打开系统菜单）' },
  { re: /alt\s*\+\s*f4/, why: 'Alt+F4（关窗口）' },
  { re: /ctrl\s*\+\s*alt\s*\+\s*(del|delete)/, why: 'Ctrl+Alt+Del（安全序列）' },
  { re: /ctrl\s*\+\s*shift\s*\+\s*esc/, why: 'Ctrl+Shift+Esc（任务管理器）' }
];

/** 修饰键 → 虚拟键码 */
const MODIFIER_VK = { ctrl: 0x11, control: 0x11, shift: 0x10, alt: 0x12 };

/** 主键名 → 虚拟键码 */
const KEY_VK = {
  enter: 0x0d, return: 0x0d, tab: 0x09, esc: 0x1b, escape: 0x1b, space: 0x20,
  backspace: 0x08, delete: 0x2e, insert: 0x2d, home: 0x24, end: 0x23,
  // VK_LEFT=0x25 / VK_RIGHT=0x27（原先两条都写反了，左右互调）
  pageup: 0x21, pagedown: 0x22, up: 0x26, down: 0x28, left: 0x25, right: 0x27,
  capslock: 0x14, arrowup: 0x26, arrowdown: 0x28, arrowleft: 0x25, arrowright: 0x27
};
for (let i = 0; i < 12; i++) KEY_VK['f' + (i + 1)] = 0x70 + i;
for (let i = 0; i < 26; i++) KEY_VK[String.fromCharCode(97 + i)] = 0x41 + i;
for (let i = 0; i <= 9; i++) KEY_VK[String(i)] = 0x30 + i;
Object.assign(KEY_VK, {
  '-': 0xbd, '=': 0xbb, '[': 0xdb, ']': 0xdd, ';': 0xba, "'": 0xde, ',': 0xbc,
  '.': 0xbe, '/': 0xbf, '\\': 0xdc, '+': 0x6b,
  // '+' 本身就是组合键分隔符（'ctrl++' 会被拆成只有 ctrl），所以想按加号必须写 'plus'
  plus: 0x6b, vk_add: 0x6b
});

/**
 * 解析 "ctrl+shift+a" 这类组合键。返回 { mods: vk[], key: vk, label } 或抛错。
 * 解析放在 JS 侧而不是 PowerShell 侧：映射可单测，PS 只收裸数字，少一层编码风险。
 */
export function parseKeySpec(spec) {
  const raw = String(spec ?? '').trim().toLowerCase();
  if (!raw) throw new Error('keys 不能为空');
  const parts = raw.split('+').map((s) => s.trim()).filter(Boolean);
  if (parts.length === 0) throw new Error('keys 解析为空');
  const mods = [];
  let key = null;
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i];
    // 修饰键只有在不是最后一个时才算“修饰”；落在末尾就当成主键按下去。
    // 原写法把「单独按 ctrl」判成不认识（末尾特判分支让它既不进 mods 又被 KEY_VK 拒），已修。
    if (MODIFIER_VK[p] !== undefined && i < parts.length - 1) {
      mods.push(MODIFIER_VK[p]);
      continue;
    }
    if (MODIFIER_VK[p] !== undefined) {
      key = MODIFIER_VK[p];
      continue;
    }
    if (KEY_VK[p] === undefined) throw new Error('不认识的按键：' + p);
    key = KEY_VK[p];
  }
  if (key === null) throw new Error('组合键里没有主键：' + spec);
  return { mods, key, label: raw };
}

/** 危险组合键检查：命中则返回原因，否则 null。 */
export function checkDangerousKeys(spec, block = true) {
  if (!block) return null;
  const raw = String(spec ?? '').toLowerCase();
  for (const p of DANGEROUS_KEY_PATTERNS) if (p.re.test(raw)) return p.why;
  return null;
}

/** 找 powershell.exe：优先系统自带的 Windows PowerShell，不依赖 PATH。 */
export function resolvePowershell(explicit) {
  if (explicit && fs.existsSync(explicit)) return explicit;
  const root = process.env.SystemRoot || 'C:\\Windows';
  const system = path.join(root, 'System32', 'WindowsPowerShell', 'v1.0', 'powershell.exe');
  if (fs.existsSync(system)) return system;
  return 'powershell.exe';
}

const ACT_PS1_SOURCE = new URL('./computer-act.ps1', import.meta.url);

/** 把动作脚本落盘（内容不变就不重写）。 */
export function ensureActionScript(scriptDir) {
  fs.mkdirSync(scriptDir, { recursive: true });
  const file = path.join(scriptDir, 'act.ps1');
  // BOM 是给 Windows PowerShell 5.1 认的：它读无 BOM 的 .ps1 会按 ANSI 解码，
  // 脚本里一旦出现非 ASCII 字符就会乱码并让引号失配（实测是 '不支持的动作：' 那行直接报解析错）。
  const src = '\uFEFF' + fs.readFileSync(ACT_PS1_SOURCE, 'utf8').replace(/^\uFEFF/, '');
  let prev = '';
  try { prev = fs.readFileSync(file, 'utf8'); } catch {}
  if (prev !== src) fs.writeFileSync(file, src, 'utf8');
  return file;
}

/** 跑一次 PowerShell 动作，返回解析后的结果对象。 */
export function runPowerShell(psPath, scriptFile, payload, timeoutMs = 45000) {
  return new Promise((resolve, reject) => {
    const b64 = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64');
    let stdout = '';
    let stderr = '';
    let child;
    try {
      child = spawn(psPath, ['-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', scriptFile, '-B64', b64], {
        windowsHide: true,
        stdio: ['ignore', 'pipe', 'pipe']
      });
    } catch (error) { reject(error); return; }
    const timer = setTimeout(() => {
      try { child.kill('SIGKILL'); } catch {}
      reject(new Error('电脑操作超时（' + Math.round(timeoutMs / 1000) + ' 秒）'));
    }, timeoutMs);
    child.stdout.on('data', (c) => { if (stdout.length < 8000) stdout += String(c); });
    child.stderr.on('data', (c) => { if (stderr.length < 4000) stderr += String(c); });
    child.on('error', (error) => { clearTimeout(timer); reject(error); });
    child.on('exit', (code) => {
      clearTimeout(timer);
      if (code !== 0) {
        reject(new Error('PowerShell 退出码 ' + code + '：' + (stderr.trim() || stdout.trim()).slice(0, 400)));
        return;
      }
      const line = stdout.trim().split(/\r?\n/).filter(Boolean).pop() || '';
      try { resolve(JSON.parse(line)); }
      catch { reject(new Error('动作结果解析失败：' + line.slice(0, 300))); }
    });
  });
}

/** 屏幕尺寸与指针位置。动作坐标要用真实像素，所以这个必须探到。 */
export async function probeScreen({ scriptDir, psPath }) {
  const file = ensureActionScript(scriptDir);
  const res = await runPowerShell(resolvePowershell(psPath), file, { act: 'probe' }, 30000);
  const w = Number(res?.screen?.[0]) || 0;
  const h = Number(res?.screen?.[1]) || 0;
  if (w <= 0 || h <= 0) throw new Error('拿不到屏幕尺寸');
  return { width: w, height: h, cursor: { x: Number(res?.cursor?.[0]) || 0, y: Number(res?.cursor?.[1]) || 0 } };
}

/** 读 PNG 头里的宽高（ffmpeg 输出 PNG，IHDR 在前 24 字节内）。 */
export function readPngSize(file) {
  try {
    const buf = fs.readFileSync(file);
    if (buf.length < 24 || buf.toString('ascii', 1, 4) !== 'PNG') return null;
    return { width: buf.readUInt32BE(16), height: buf.readUInt32BE(20) };
  } catch { return null; }
}

/** 截屏到临时文件（调用方负责删）。 */
export function captureDesktop({ outPath, ffmpegPath = COMPUTER_DEFAULTS.ffmpegPath, maxWidth = COMPUTER_DEFAULTS.maxWidth, timeoutMs = COMPUTER_DEFAULTS.captureTimeoutMs }) {
  return new Promise((resolve, reject) => {
    const args = [
      '-y', '-loglevel', 'error',
      '-f', 'gdigrab', '-framerate', '1', '-i', 'desktop',
      '-frames:v', '1',
      '-vf', 'scale=' + Math.max(320, Number(maxWidth) || 1600) + ':-2',
      outPath
    ];
    let stderr = '';
    let child;
    try {
      child = spawn(ffmpegPath, args, { windowsHide: true, stdio: ['ignore', 'ignore', 'pipe'] });
    } catch (error) { reject(error); return; }
    const timer = setTimeout(() => {
      try { child.kill('SIGKILL'); } catch {}
      reject(new Error('截屏超时'));
    }, timeoutMs);
    child.stderr.on('data', (c) => { if (stderr.length < 4000) stderr += String(c); });
    child.on('error', (error) => { clearTimeout(timer); reject(error); });
    child.on('exit', (code) => {
      clearTimeout(timer);
      if (code === 0 && fs.existsSync(outPath) && fs.statSync(outPath).size > 1000) resolve();
      else reject(new Error('截屏失败（ffmpeg 退出码 ' + code + '）：' + stderr.trim().slice(0, 300)));
    });
  });
}

/**
 * 执行一批动作。每个动作先换算坐标（截图坐标 → 真实屏幕像素），再交给 PowerShell。
 * 返回 { executed, results[], lastError }；单个动作失败不中断整批（结果里逐条记 ok/error）。
 */
export async function runActions({ scriptDir, psPath, actions, scale = { x: 1, y: 1 }, intervalMs = COMPUTER_DEFAULTS.intervalMs, timeoutMs = 45000 }) {
  const file = ensureActionScript(scriptDir);
  const results = [];
  let executed = 0;
  let lastError = null;
  for (const raw of actions) {
    const a = raw && typeof raw === 'object' ? raw : {};
    const act = String(a.act || '').toLowerCase();
    const toX = (v) => Number.isFinite(Number(v)) ? Math.round(Number(v) * scale.x) : NaN;
    const toY = (v) => Number.isFinite(Number(v)) ? Math.round(Number(v) * scale.y) : NaN;
    let payload = null;
    let label = act;
    try {
      if (act === 'move') {
        const x = toX(a.x ?? a.fromX); const y = toY(a.y ?? a.fromY);
        if (!Number.isFinite(x) || !Number.isFinite(y)) throw new Error('move 需要 x/y');
        payload = { act, x, y }; label = 'move(' + x + ',' + y + ')';
      } else if (act === 'click' || act === 'double' || act === 'rightclick' || act === 'middleclick') {
        const x = toX(a.x); const y = toY(a.y);
        if (!Number.isFinite(x) || !Number.isFinite(y)) throw new Error(act + ' 需要 x/y');
        const button = act === 'rightclick' ? 'right' : (act === 'middleclick' ? 'middle' : (a.button === 'right' ? 'right' : (a.button === 'middle' ? 'middle' : 'left')));
        const count = act === 'double' ? 2 : Math.max(1, Math.min(3, Number(a.clicks ?? a.count ?? 1) || 1));
        payload = { act: 'click', x, y, button, count };
        label = 'click(' + x + ',' + y + ' ' + button + ' x' + count + ')';
      } else if (act === 'drag') {
        const x = toX(a.x ?? a.fromX); const y = toY(a.y ?? a.fromY);
        const x2 = toX(a.x2 ?? a.toX); const y2 = toY(a.y2 ?? a.toY);
        if (!Number.isFinite(x) || !Number.isFinite(y) || !Number.isFinite(x2) || !Number.isFinite(y2)) throw new Error('drag 需要 x/y/x2/y2');
        payload = { act: 'drag', x, y, x2, y2, steps: Math.max(2, Math.min(60, Number(a.steps) || 12)) };
        label = 'drag(' + x + ',' + y + '→' + x2 + ',' + y2 + ')';
      } else if (act === 'scroll') {
        const x = a.x !== undefined ? toX(a.x) : -1; const y = a.y !== undefined ? toY(a.y) : -1;
        const delta = Math.max(-2400, Math.min(2400, Number(a.delta ?? a.amount ?? 0) || 0));
        if (delta === 0) throw new Error('scroll 需要非零 delta');
        payload = { act, x, y, delta }; label = 'scroll(' + delta + ')';
      } else if (act === 'type') {
        const text = String(a.text ?? '');
        if (!text) throw new Error('type 需要 text');
        payload = { act, text }; label = 'type(' + text.length + '字)';
      } else if (act === 'key') {
        const spec = String(a.keys ?? a.key ?? '');
        const parsed = parseKeySpec(spec);
        payload = { act, mods: parsed.mods, key: parsed.key }; label = 'key(' + parsed.label + ')';
      } else if (act === 'wait') {
        const ms = Math.max(0, Math.min(20000, Number(a.ms) || 500));
        await new Promise((r) => setTimeout(r, ms));
        results.push({ ok: true, act: 'wait', label: 'wait(' + ms + 'ms)' });
        continue;
      } else {
        throw new Error('不支持的动作：' + (act || '（空）'));
      }
      const res = await runPowerShell(resolvePowershell(psPath), file, payload, timeoutMs);
      if (res && res.ok === false) throw new Error(String(res.error || '动作失败'));
      executed += 1;
      results.push({ ok: true, act, label });
    } catch (error) {
      lastError = (error && error.message) ? error.message : String(error);
      results.push({ ok: false, act, label, error: lastError });
    }
    if (intervalMs > 0) await new Promise((r) => setTimeout(r, intervalMs));
  }
  return { executed, results, lastError };
}
