// 本机 ComfyUI（千问 Qwen-Image 2.1）生图通道 —— 给桥的 AI 绘画加一个本地后端。
//
// 为什么单独一个文件：桥原来只认 OpenAI 兼容的 /images/generations（云端，Agnes）。
// 2026-11-15 要求给 ai 生图加上 comfyui，于是把 dsh-qwen-paint
// 插件里那套已经在跑、已经调通的 workflow 原样搬过来，两者共用同一台后端、同一批模型文件。
//
// 三条纪律（照插件那边的教训写的，别凭感觉改）：
//   ① workflow 节点与连线一个字不改 —— 那是本机实测跑通过的版本；
//   ② 只连 127.0.0.1，不出网、不要 Key；
//   ③ 关停只杀「正监听该端口 且 命令行含 comfy…main.py」的进程，认不出来就不动手。
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

export const COMFY_DEFAULTS = {
  enabled: false,
  url: 'http://127.0.0.1:8188',
  python: 'E:\\Program Files\\ComfyUI\\python_embeded\\python.exe',
  mainPy: 'E:\\Program Files\\ComfyUI\\ComfyUI\\main.py',
  workdir: 'E:\\Program Files\\ComfyUI\\ComfyUI',
  comfyOutputDir: 'E:\\ComfyUI\\Output',
  // 2026-11-16 起只用 turbo 主干（普通版 qwen_image_2.1_int8_convrot 已删）。
  // 同架构、同 CLIP/VAE，步进蒸馏过，8 步就够；不再保留普通/turbo 双轨开关。
  unet: 'qwen_image_2.1_turbo_int8_convrot.safetensors',
  steps: 8,
  clip: 'qwen3vl_8b_w4a8.safetensors',
  vae: 'qwen_image_2.1_vae_bf16.safetensors',
  megapixels: 1.0,
  startTimeoutMs: 240000,
  timeoutMs: 300000,
  autoStart: true,
  idleShutdownMs: 300000,
  // 启动时的 stdout/stderr 落盘位置（不重定向会让采样阶段的进度条 flush 抛 Errno 22）。
  logFile: 'E:\\ComfyUI\\Logs\\comfy-ui.log',
  style: '',
  // 2026-11-15 父亲反馈「云端好了，但 comfyui 还是有点 Q 版」。
  // 查下来不是风格后缀的问题（那处已清干净），而是千问 2.1 int8 在 cfg=1.0 下天然偏插画/卡通，
  // 且**负向提示词一直是空的**（bridge 三处调用都没传 negative）。
  // 负向词在 cfg=1.0 里作用有限，但压卡通倾向实测是有效的；留空 = 不加。
  negative: '卡通，动漫，插画，Q版，二次元，低多边形，塑料感，过度饱和'
};

function mergeCfg(raw) {
  return { ...COMFY_DEFAULTS, ...(raw || {}) };
}

function portOf(url) {
  try {
    const u = new URL(String(url || COMFY_DEFAULTS.url));
    return Number(u.port) || 8188;
  } catch {
    return 8188;
  }
}

async function fetchWithTimeout(url, { method = 'GET', body, timeoutMs = 8000 } = {}) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    return await fetch(url, {
      method,
      headers: body ? { 'content-type': 'application/json' } : undefined,
      body: body ? JSON.stringify(body) : undefined,
      signal: ac.signal
    });
  } finally {
    clearTimeout(timer);
  }
}

async function runPowerShell(script, timeoutMs = 30000) {
  const { stdout } = await execFileAsync(
    'powershell',
    ['-NoProfile', '-NonInteractive', '-Command', script],
    { timeout: timeoutMs, windowsHide: true, encoding: 'utf8' }
  );
  return String(stdout ?? '').trim();
}

async function assertUp(cfg) {
  const res = await fetchWithTimeout(String(cfg.url).replace(/\/+$/, '') + '/system_stats', { timeoutMs: 5000 });
  if (!res.ok) throw new Error('HTTP ' + res.status);
  return res.json();
}

export async function comfyOnline(raw) {
  const cfg = mergeCfg(raw);
  try {
    await assertUp(cfg);
    return true;
  } catch {
    return false;
  }
}

/** 探活；没开且允许自动拉起就隐藏启动并等就绪。 */
export async function ensureComfyUp(raw) {
  const cfg = mergeCfg(raw);
  try {
    await assertUp(cfg);
    return { started: false };
  } catch (error) {
    if (cfg.autoStart !== true) {
      throw new Error('连不上本机 ComfyUI（' + cfg.url + '）：' + (error?.message ?? error));
    }
  }
  const q = (s) => String(s).replace(/'/gu, "''");
  // 两处必须的细节（2026-11-15 实测踩出来的）：
  //   ① mainPy 路径含空格，Start-Process 的 -ArgumentList 是拼字符串、不做转义，
  //      不加一层双引号 python 会把 'E:\Program' 当成文件名（can't open file 'E:\Program'）。
  //   ② 隐藏窗口且不重定向时，子进程的 stderr 是无效句柄；ComfyUI 采样时 tqdm 写进度条
  //      flush 会抛 OSError [Errno 22] Invalid argument，整个 KSampler 直接失败——
  //      表现为「execution_error: [Errno 22] Invalid argument」但模型加载全都正常。
  //      所以固定把 stdout/stderr 重定向到文件。
  const logFile = String(cfg.logFile || path.join(os.tmpdir(), 'comfy-ui.log'));
  const outLog = logFile.replace(/\.log$/i, '') + '.stdout.log';
  const errLog = logFile.replace(/\.log$/i, '') + '.stderr.log';
  await runPowerShell(
    "Start-Process -FilePath '" + q(cfg.python) + "' " +
      "-ArgumentList @('-s','\"" + q(cfg.mainPy) + "\"','--windows-standalone-build','--disable-auto-launch','--output-directory','" + q(String(cfg.comfyOutputDir || COMFY_DEFAULTS.comfyOutputDir)) + "') " +
      "-WorkingDirectory '" + q(cfg.workdir) + "' -WindowStyle Hidden " +
      "-RedirectStandardOutput '" + q(outLog) + "' -RedirectStandardError '" + q(errLog) + "'",
    30000
  );
  const started = Date.now();
  const limit = Number(cfg.startTimeoutMs) || 240000;
  for (;;) {
    if (Date.now() - started > limit) {
      throw new Error(
        '已在后台启动 ComfyUI，但 ' + Math.round(limit / 1000) + ' 秒内没就绪（首次要加载 13 GB 模型，可能更久）。稍后再画一次即可。'
      );
    }
    await new Promise((r) => setTimeout(r, 3000));
    try {
      await assertUp(cfg);
      return { started: true, waitedMs: Date.now() - started };
    } catch {
      /* 还在加载 */
    }
  }
}

/** 照抄 dsh-qwen-paint 的 workflow（本机实测跑通过，节点别动）。 */
export function buildWorkflow(cfg, { prompt, negative, width, height, steps, seed, reference }) {
  const withRef = typeof reference === 'string' && reference !== '';
  const unetName = cfg.unet;
  const workflow = {
    1: { class_type: 'UNETLoader', inputs: { unet_name: unetName, weight_dtype: 'default' } },
    2: { class_type: 'CLIPLoader', inputs: { clip_name: cfg.clip, type: 'qwen_image', device: 'default' } },
    3: { class_type: 'VAELoader', inputs: { vae_name: cfg.vae } },
    5: {
      class_type: 'TextEncodeQwenImage21',
      inputs: {
        clip: ['2', 0],
        prompt: prompt ?? '',
        negative_prompt: negative ?? '',
        resolution: withRef ? Math.round(Math.sqrt(width * height)) : 1024
      }
    },
    7: { class_type: 'QwenImage21Cache', inputs: { model: ['1', 0], device: 'auto', dtype: 'default' } },
    9: { class_type: 'VAEDecode', inputs: { samples: ['8', 0], vae: ['3', 0] } },
    10: { class_type: 'SaveImage', inputs: { images: ['9', 0], filename_prefix: 'qq-draw-qwen' } }
  };
  if (withRef) {
    workflow[4] = { class_type: 'LoadImage', inputs: { image: reference } };
    workflow[5].inputs.vae = ['3', 0];
    workflow[5].inputs['images.image_1'] = ['4', 0];
  } else {
    workflow[6] = { class_type: 'EmptyLatentImage', inputs: { width, height, batch_size: 1 } };
  }
  workflow[8] = {
    class_type: 'KSampler',
    inputs: {
      model: ['7', 0],
      seed,
      steps: Math.max(1, Math.min(60, steps)),
      cfg: 1.0,
      sampler_name: 'euler',
      scheduler: 'simple',
      positive: ['5', 0],
      negative: ['5', 1],
      latent_image: withRef ? ['5', 2] : ['6', 0],
      denoise: 1.0
    }
  };
  return workflow;
}

async function uploadReference(cfg, filePath) {
  const buf = fs.readFileSync(filePath);
  // 按真实扩展名命名，别把 webp 说成 jpg，ComfyUI 的 LoadImage 会按扩展名/字节解码。
  const ext = /\.png$/i.test(filePath) ? 'png'
    : (/\.webp$/i.test(filePath) ? 'webp'
      : (/\.(jpe?g)$/i.test(filePath) ? 'jpg' : 'png'));
  const name = 'qq-draw-ref-' + Date.now() + '.' + ext;
  const form = new FormData();
  form.append('image', new Blob([buf]), name);
  const res = await fetch(String(cfg.url).replace(/\/+$/, '') + '/upload/image', { method: 'POST', body: form });
  if (!res.ok) throw new Error('参考图上传失败：HTTP ' + res.status);
  const json = await res.json();
  return String(json?.name || name);
}

async function submitPrompt(cfg, workflow) {
  const res = await fetchWithTimeout(String(cfg.url).replace(/\/+$/, '') + '/prompt', {
    method: 'POST',
    body: { prompt: workflow, client_id: 'qq-bridge-' + Math.random().toString(36).slice(2, 10) },
    timeoutMs: 20000
  });
  const text = await res.text();
  if (!res.ok) throw new Error('ComfyUI 拒绝任务：HTTP ' + res.status + ' ' + text.slice(0, 200));
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {
    throw new Error('ComfyUI 返回的不是 JSON：' + text.slice(0, 200));
  }
  if (json?.error) throw new Error('ComfyUI 报错：' + JSON.stringify(json.error).slice(0, 200));
  const id = String(json?.prompt_id || '');
  if (!id) throw new Error('ComfyUI 没给 prompt_id');
  return id;
}

async function waitForResult(cfg, promptId, timeoutMs) {
  const started = Date.now();
  const base = String(cfg.url).replace(/\/+$/, '');
  for (;;) {
    if (Date.now() - started > Number(timeoutMs || 300000)) {
      throw new Error('生图超时（>' + Math.round(Number(timeoutMs || 300000) / 1000) + ' 秒）');
    }
    await new Promise((r) => setTimeout(r, 1500));
    const res = await fetchWithTimeout(base + '/history/' + encodeURIComponent(promptId), { timeoutMs: 10000 });
    if (!res.ok) continue;
    const json = await res.json();
    const entry = json?.[promptId];
    if (!entry) continue;
    const outputs = entry?.outputs || {};
    const images = [];
    for (const nodeId of Object.keys(outputs)) {
      const list = Array.isArray(outputs[nodeId]?.images) ? outputs[nodeId].images : [];
      for (const item of list) images.push(item);
    }
    if (images.length) return images;
    const status = entry?.status;
    if (status?.status_str === 'error') throw new Error('ComfyUI 执行出错：' + JSON.stringify(status?.messages || {}).slice(0, 300));
  }
}

async function fetchImageBytes(cfg, image) {
  const base = String(cfg.url).replace(/\/+$/, '');
  const qs = new URLSearchParams({
    filename: String(image?.filename || ''),
    subfolder: String(image?.subfolder || ''),
    type: String(image?.type || 'output')
  });
  const res = await fetch(base + '/view?' + qs.toString(), {});
  if (res.ok) {
    const buf = Buffer.from(await res.arrayBuffer());
    if (buf.length) return buf;
  }
  const local = path.join(String(cfg.comfyOutputDir || COMFY_DEFAULTS.comfyOutputDir), String(image?.subfolder || ''), String(image?.filename || ''));
  if (fs.existsSync(local)) return fs.readFileSync(local);
  throw new Error('取不到生成的图片：HTTP ' + res.status);
}

// 本地出图的尺寸硬上限（2026-11-16）：8 GB 显存撑不住 2048² 以上，也不接受极端长条比例。
// 这道夹取放在 sizeToWH 里，等于给本地后端自己兜底——不管调用方是桥的 validateDrawInput、
// 房间脚本还是直调 generateLocalImage，都跑不爆显存。桥那层另有 Math.min(4, megapixels) 的校验，
// 但那是「保存配置」这一条口子；这里管的是真正出图那一刻。
const LOCAL_MAX_MP = 4;          // 总像素预算上限：4MP ≈ 2048×2048
const LOCAL_MAX_SIDE = 2048;     // 单边长上限，防 100x99999 这种比例算出 64×64760
const LOCAL_MIN_SIDE = 64;       // 单边长下限

/** 把 "2048x2048" 这类尺寸按比例缩到像素预算允许的宽高，返回 [w,h]（8 的倍数）。
 *  注意：真正决定出图大小的是 megapixels（像素预算），size 只提供宽高比例；
 *  填 1 → 约 1024×1024，填 4 → 约 2048×2048。超出上限一律夹住。 */
export function sizeToWH(size, megapixels) {
  const m = /^(\d{2,5})x(\d{2,5})$/.exec(String(size || '').trim());
  const sw = m ? Number(m[1]) : 1024;
  const sh = m ? Number(m[2]) : 1024;
  // 比例也夹一下，避免极端 size 把 w/h 拉到某一侧失控（先按合法区间求比例）
  const safeSw = Math.max(LOCAL_MIN_SIDE, Math.min(LOCAL_MAX_SIDE, sw));
  const safeSh = Math.max(LOCAL_MIN_SIDE, Math.min(LOCAL_MAX_SIDE, sh));
  const ratio = safeSw / safeSh;
  const mpNum = Number(megapixels);
  const mp = Number.isFinite(mpNum) && mpNum > 0
    ? Math.min(LOCAL_MAX_MP, Math.max(0.25, mpNum))
    : 1.0;
  const totalPx = mp * 1024 * 1024;
  const h = Math.sqrt(totalPx / ratio);
  const w = h * ratio;
  // 8 的倍数、单边夹在 [64, 2048] 内；再兜一次总像素，取整抬上去的那点余量也不许超预算太多
  const r8 = (n) => Math.max(LOCAL_MIN_SIDE, Math.min(LOCAL_MAX_SIDE, Math.round(n / 8) * 8));
  let rw = r8(w);
  let rh = r8(h);
  if (rw * rh > LOCAL_MAX_MP * 1024 * 1024 * 1.02) {
    const k = Math.sqrt((LOCAL_MAX_MP * 1024 * 1024) / (rw * rh));
    rw = r8(rw * k);
    rh = r8(rh * k);
  }
  return [rw, rh];
}

/** 空闲关停：只关自己认得出来的那个进程。 */
let idleTimer = null;
let lastActivityAt = 0;

export function touchActivity() {
  lastActivityAt = Date.now();
}

export async function findComfyProcess(raw) {
  const cfg = mergeCfg(raw);
  const port = portOf(cfg.url);
  try {
    const pidText = await runPowerShell(
      '(Get-NetTCPConnection -LocalPort ' + port + " -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1 -ExpandProperty OwningProcess)",
      20000
    );
    const pid = Number.parseInt(pidText, 10);
    if (!Number.isFinite(pid) || pid <= 0) return null;
    const cli = await runPowerShell(
      "(Get-CimInstance Win32_Process -Filter " + '"' + "ProcessId=" + "'" + " + pid + " + '"' + '"' + ").CommandLine",
      20000
    );
    const cmd = String(cli || '');
    const looksComfy = /comfy/i.test(cmd) && /main\.py/i.test(cmd);
    if (!looksComfy) return null;
    return { pid, commandLine: cmd };
  } catch {
    return null;
  }
}

export function startIdleWatch(raw, log) {
  const cfg = mergeCfg(raw);
  const idleMs = Number(cfg.idleShutdownMs);
  if (!idleMs || idleMs <= 0) return () => {};
  if (idleTimer) clearInterval(idleTimer);
  idleTimer = setInterval(async () => {
    try {
      if (!lastActivityAt) return;
      if (Date.now() - lastActivityAt < idleMs) return;
      const q = await fetchWithTimeout(String(cfg.url).replace(/\/+$/, '') + '/queue', { timeoutMs: 4000 });
      if (q.ok) {
        const data = await q.json();
        const busy = (data?.queue_running?.length || 0) + (data?.queue_pending?.length || 0);
        if (busy > 0) {
          lastActivityAt = Date.now();
          return;
        }
      }
      const proc = await findComfyProcess(cfg);
      if (!proc) return;
      await runPowerShell('Stop-Process -Id ' + proc.pid + ' -Force -ErrorAction SilentlyContinue', 15000);
      if (typeof log === 'function') log('[comfy] 空闲 ' + Math.round(idleMs / 60000) + ' 分钟，已关停 ComfyUI（pid ' + proc.pid + '）');
      lastActivityAt = 0;
    } catch {
      /* 下一轮再试 */
    }
  }, 30000);
  if (idleTimer.unref) idleTimer.unref();
  return () => {
    if (idleTimer) clearInterval(idleTimer);
    idleTimer = null;
  };
}

/** 本地出图主入口：返回 { path, bytes, model, provider, seconds, width, height, seed }。 */
export async function generateLocalImage({ prompt, size, negative, steps, seed, megapixels, style, referenceImage, outDir, raw, log }) {
  const cfg = mergeCfg(raw);
  const text = String(prompt ?? '').trim();
  if (!text) throw new Error('画什么还没说呢（prompt 不能为空）');
  const suffix = String(style ?? cfg.style ?? '').trim();
  const fullPrompt = suffix && !text.includes(suffix) ? text + '，' + suffix : text;
  // 负向词：调用方显式给了就用它的，没给就回落 cfg.negative（默认压卡通/插画倾向）。
  // 以前这里一直是空字符串，等于完全没有约束——这也是「comfyui 还是偏Q版」的一个成因。
  const negText = String(negative ?? cfg.negative ?? '').trim();
  const [width, height] = sizeToWH(size || '1024x1024', megapixels ?? cfg.megapixels);

  const up = await ensureComfyUp(cfg);
  if (up.started && typeof log === 'function') log('[comfy] 已后台拉起 ComfyUI（等了 ' + Math.round((up.waitedMs || 0) / 1000) + ' 秒）');
  touchActivity();
  startIdleWatch(cfg, log);

  let reference = '';
  if (typeof referenceImage === 'string' && referenceImage !== '' && fs.existsSync(referenceImage)) {
    reference = await uploadReference(cfg, referenceImage);
  }

  // 只用 turbo 主干：8 步左右就够，给多了不会更清楚只会更慢；调用方显式指定则尊重。
  const defaultSteps = Number(cfg.steps) || 8;
  const stepsNum = Number(steps);
  const useSteps = Number.isFinite(stepsNum) && stepsNum > 0 ? stepsNum : defaultSteps;
  const seedNum = Number(seed);
  const useSeed = Number.isFinite(seedNum) ? Math.trunc(seedNum) : Math.floor(Math.random() * 2 ** 31);
  const workflow = buildWorkflow(cfg, { prompt: fullPrompt, negative: negText, width, height, steps: useSteps, seed: useSeed, reference });

  const started = Date.now();
  const promptId = await submitPrompt(cfg, workflow);
  const images = await waitForResult(cfg, promptId, cfg.timeoutMs);
  const bytes = await fetchImageBytes(cfg, images[0]);

  const dir = outDir || path.join(process.cwd(), 'state', 'draw');
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, 'draw-' + Date.now() + '-' + Math.floor(Math.random() * 1e6) + '.png');
  fs.writeFileSync(file, bytes);
  touchActivity();

  return {
    path: file,
    bytes: bytes.length,
    model: 'qwen-image-2.1-comfy',
    provider: 'comfyui',
    seconds: Number(((Date.now() - started) / 1000).toFixed(1)),
    width,
    height,
    seed: useSeed
  };
}
