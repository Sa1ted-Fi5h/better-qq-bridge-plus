// AI 绘画（云端）——OpenAI 兼容的 images/generations 接口。
// POST {baseUrl}/images/generations，model 默认取 DSH 配置里的图像模型（见 dsh-models.mjs）；
// 兼容两类返回：{data:[{b64_json}]} 与 {data:[{url}]}（url 会再下载成文件）。
import fs from 'node:fs';
import path from 'node:path';
import { execFile } from 'node:child_process';

export const IMAGE_DEFAULTS = {
  enabled: false,
  // backend='cloud'：走下面的 OpenAI 兼容 images/generations（云端，Agnes）；
  // backend='comfy'：走本机 ComfyUI 的千问模型（src/comfy-local.mjs），不出网、不要 Key。
  // ★ 2026-11-15 主人要求「给深澜的 ai 生图功能加上这个 comfyui」——两者并存，可切换。
  backend: 'cloud',
  // source='dsh'：baseUrl / model / apiKey 从 DSH 的 profile 配置读（改 DSH 就跟着变）；
  // source='config'：只用 config.json 里手填的值（老行为，保留给不想动 DSH 的人）。
  source: 'dsh',
  dshProvider: 'agnes',
  dshProfile: 'desktop',
  provider: 'agnes',
  // 下面三项是 DSH 读不到时的兜底，不是日常生效值。
  baseUrl: 'https://api.agnes-ai.cn/v1',
  model: 'agnes-image-2.5-flash',
  size: '1024x1024',
  timeoutMs: 120000,
  apiKey: '',
  // 2026-11-15 父亲：「ai生图功能画出来的都偏向于Q版不管是云端还是comfyui都是这样咋办？」
  // 根因就是这里——原来这里硬编码了一句"扁平化插画风格…二次元美术特征"，
  // 且 withDrawStyle 在 style 为空时无条件回落到它，等于**每一张图都被强制加了二次元风格词**，
  // 云端和 ComfyUI 两条路都走这里，所以两边一样偏。
  // 现在默认留空 = 不加任何风格词，画风由调用方写在 prompt 里自己定。
  style: '',
  // 2026-12-09（本人要求）：风格提示词谁写。
  //   owner = 用控制台「风格提示词」那栏（下面 style 字段），老行为；
  //   agent = 让 AI 自己写——她调 qq_draw 时可以带自己的 style 参数，控制台那栏不生效。
  styleMode: 'owner',
  // 2026-12-09：gpt-image 系列的画质档（standard/hd/low/medium/high/auto），空=用服务端默认。
  quality: ''
};

// 2026-11-15：云端 Agnes Image 2.5 Flash 文档推荐用档位式 size（1K/2K/3K/4K），
// 配合 ratio 使用；也兼容 "1024x768" 这类历史精确尺寸写法。
// 档位→1:1 像素（取文档「输出尺寸参考」表 1:1 列），供 ComfyUI 把档位换算成实际宽高。
// 控制台里填 2K 时，云端直接把 "2K" 透传给 API；本地 ComfyUI 走 normalizeSizeTierToWH。
export const SIZE_TIERS = { '1K': 1024, '2K': 2048, '3K': 3072, '4K': 4096 };
export const SIZE_TIER_RE = /^[1-4]K$/i;
export function isSizeTier(size) { return SIZE_TIER_RE.test(String(size || '').trim()); }

// 2026-12-09（本人要求）：gpt-image 系列（Merge AI 的 gpt-image-2.6-sunburst）只认精确尺寸，
// 没有 ratio 参数。所以在切到这类模型时，把「档位 + 宽高比」换算成分辨率：
//   1K 4:3 → 1024x768；2K 16:9 → 2048x1152；4K 1:1 → 4096x4096。
// 口径：长边 = 档位像素（1K=1024/2K=2048/3K=3072/4K=4096），另一边按比例算，取 8 的倍数；
// 没给比例按 1:1。竖向比例（3:4 / 9:16 / 2:3）时长边是高。
export function isGptImageModel(model) { return /gpt-image/i.test(String(model || '')); }
export function tierToResolution(tier, ratio) {
  const edge = SIZE_TIERS[String(tier || '').trim().toUpperCase()];
  if (!edge) return '';
  const m = /(\d+)\s*[:：]\s*(\d+)/.exec(String(ratio || '1:1').trim());
  const w = m ? Number(m[1]) : 1;
  const h = m ? Number(m[2]) : 1;
  if (!w || !h) return '';
  const fit = (v) => Math.max(64, Math.round(v / 8) * 8);
  return w >= h ? edge + 'x' + fit(edge * h / w) : fit(edge * w / h) + 'x' + edge;
}

// 本地 ComfyUI 不认档位，但父亲 2026-11-15 明确「本地也要对应一下」，且「本地 comfyui 不动」= 不改那个文件。
// 解法：在桥的调用层把档位翻译成精确尺寸再交给本地，comfy-local.mjs 一行不改。
// 口径（父亲原话）：1K=1024x1024，2K=2048x2048，再往上（3K/4K）一律退回 2048x2048。
// 封顶是给 8G 显存兜底——4096² 本地必爆。云端仍原样透传全部档位，不受这里影响。
export function tierToLocalSize(size) {
  const t = /^([1-4])K$/i.exec(String(size || '').trim());
  if (!t) return String(size || '').trim();
  const px = Math.min(Number(t[1]), 2) * 1024;
  return px + 'x' + px;
}

function writeImageFile(outDir, buffer) {
  if (!buffer || !buffer.length) throw new Error('生成的图片是空文件');
  fs.mkdirSync(outDir, { recursive: true });
  const file = path.join(outDir, `draw-${Date.now()}-${Math.floor(Math.random() * 1e6)}.png`);
  fs.writeFileSync(file, buffer);
  return file;
}

// QQ/OneBot 发本地图片有 4MiB 硬上限（撤 qq_send_image 时留在 sendLocalImageV2 里的那道）。
// 云端 3K/4K 档位、本地高步数大图都可能超过它，画完发不出去。这里在**生成阶段**统一压一道：
// 两条后端共用的 generateImage 返回前都会调用，任何调用方（桥 draw 端点 / 自画表情 /
// 房间脚本 / MCP）拿到的一定是 ≤4MiB 的文件，不用各入口自己记得压。
// 策略：先按原图转 JPEG 逐步降质（尽量保住分辨率和构图），真压不下去再等比缩边；
// 每步都实测字节数、循环收敛，不假设「压一次就够了」。
export const OUT_IMAGE_MAX_BYTES = 4 * 1024 * 1024;
const FFMPEG_FALLBACK = 'E:/GPT-SoVITS/runtime/ffmpeg.exe';

function runFfmpeg(bin, args, timeoutMs) {
  return new Promise((resolve, reject) => {
    execFile(bin, args, { timeout: timeoutMs, windowsHide: true }, (error) => (error ? reject(error) : resolve(null)));
  });
}

/**
 * 把一张生成图压到 ≤ OUT_IMAGE_MAX_BYTES，返回 { path, bytes, compressed }。
 * 已经够小就原样返回（零开销、不重编码、不损画质）；压不动也不抛错，返回当前最小那份，
 * 让上层照常发（QQ 那边会自己拒，但至少不会因为这里抛异常把整次出图作废）。
 */
export async function ensureImageUnderLimit(file, { maxBytes = OUT_IMAGE_MAX_BYTES, ffmpegPath, log } = {}) {
  const src = String(file || '');
  if (!src || !fs.existsSync(src)) return { path: src, bytes: 0, compressed: false };
  const original = fs.statSync(src).size;
  if (original <= maxBytes) return { path: src, bytes: original, compressed: false };  // 绝大多数走这里

  const bin = String(ffmpegPath || process.env.FFMPEG_PATH || FFMPEG_FALLBACK);
  if (!fs.existsSync(bin)) {
    if (typeof log === 'function') log('[draw] 图超过 4MiB 但找不到 ffmpeg，没法压缩：' + bin);
    return { path: src, bytes: original, compressed: false };
  }
  const dir = path.dirname(src);
  const base = path.basename(src, path.extname(src));
  const tmp = path.join(dir, base + '-small.jpg');
  const cleanup = () => { try { fs.rmSync(tmp, { force: true }); } catch {} };
  try {
    // 第一轮：转 JPEG，质量从最好往下试（ffmpeg 的 -q:v 越小越清晰，2 最好、31 最差）。
    // 要的是「刚好压进 4MiB」而不是「压到最小」——第一档达标就停，尽量留住画质。
    for (const q of [2, 3, 4, 5, 6, 8, 10, 13, 17, 23, 31]) {
      await runFfmpeg(bin, ['-y', '-loglevel', 'error', '-i', src, '-q:v', String(q), tmp], 30000);
      const size = fs.existsSync(tmp) ? fs.statSync(tmp).size : Infinity;
      if (size <= maxBytes) {
        const finalPath = path.join(dir, base + '-' + Date.now() + '.jpg');
        fs.renameSync(tmp, finalPath);
        const out = { path: finalPath, bytes: fs.statSync(finalPath).size, compressed: true };
        if (typeof log === 'function') log(`[draw] 原图 ${(original / 1048576).toFixed(2)}MiB 超上限 → JPEG q=${q} 压到 ${(out.bytes / 1048576).toFixed(2)}MiB`);
        return out;
      }
    }
    // 第二轮：转 JPEG 还超（极少见，比如 4K 纯噪点），等比缩到 2048 长边再压
    for (const side of [2048, 1536, 1024]) {
      await runFfmpeg(bin, ['-y', '-loglevel', 'error', '-i', src,
        '-vf', `scale='if(gt(iw,ih),${side},-2)':'if(gt(iw,ih),-2,${side})'`, '-q:v', '5', tmp], 30000);
      const size = fs.existsSync(tmp) ? fs.statSync(tmp).size : Infinity;
      if (size <= maxBytes) {
        const finalPath = path.join(dir, base + '-' + Date.now() + '.jpg');
        fs.renameSync(tmp, finalPath);
        const out = { path: finalPath, bytes: fs.statSync(finalPath).size, compressed: true };
        if (typeof log === 'function') log(`[draw] 原图 ${(original / 1048576).toFixed(2)}MiB → 缩到 ${side} 长边再压，${(out.bytes / 1048576).toFixed(2)}MiB`);
        return out;
      }
    }
    cleanup();
    if (typeof log === 'function') log('[draw] 图超过 4MiB，两轮压缩后仍压不进去，原样返回');
    return { path: src, bytes: original, compressed: false };
  } catch (error) {
    cleanup();
    if (typeof log === 'function') log('[draw] 压缩失败，原样返回：' + (error?.message ?? error));
    return { path: src, bytes: original, compressed: false };
  }
}

function pickImageItem(json) {
  const list = Array.isArray(json?.data) ? json.data : (Array.isArray(json?.images) ? json.images : []);
  const first = list[0];
  if (!first) return null;
  if (typeof first === 'string') return { url: first };
  if (first.b64_json || first.b64) return { b64: first.b64_json || first.b64 };
  if (first.url) return { url: first.url };
  const nested = Array.isArray(json?.data?.images) ? json.data.images[0] : null;
  if (nested) return { url: nested };
  return null;
}

// 统一的绘画风格后缀。所有生图入口（qq_draw / 说说配图 / 世界侧 qq-self）都走这里。
// ★ 2026-11-15 改：这个常量**不再是强制默认**，只作为「调用方想用扁平化时的现成写法」保留。
//   以前 withDrawStyle 在 style 为空时无条件回落到它，导致每张图都被强制加二次元风格词，
//   用户反馈「画什么都偏Q版」根因即此。现在留空 = 不加，风格完全由 prompt / 配置决定。
export const DEFAULT_STYLE = '扁平化插画风格，平涂色块，简洁几何造型，无渐变、无立体光影、无写实质感';

// 把风格后缀拼到提示词末尾；已经带过就不再重复追加。
// **style 为空时返回原样，不再回落默认** —— 留空就是不加风格词。
export function withDrawStyle(prompt, style) {
  const base = String(prompt ?? '').trim();
  if (!base) return '';
  const suffix = String(style ?? '').trim();
  if (!suffix) return base;
  return base.includes(suffix) ? base : `${base}，${suffix}`;
}

/**
 * 生图统一入口。按 backend 分流：
 *   backend='comfy' → 本机 ComfyUI 千问（不出网、不要 Key，8 GB 显存约 73 秒/张）；
 *   其余一律走云端 images/generations（老行为，不动）。
 * comfy 分支失败不自动回落云端——两种画风差得远，静默换后端会让人拿到不认识的图。
 */
export async function generateImage(opts) {
  const backend = String(opts?.backend ?? IMAGE_DEFAULTS.backend ?? 'cloud').toLowerCase() === 'comfy' ? 'comfy' : 'cloud';
  if (backend === 'comfy') {
    const { generateLocalImage } = await import('./comfy-local.mjs');
    // 档位式 size 云端原样透传；本地不认档位，在调用层翻译成精确尺寸（1K→1024²、
    // 2K→2048²，3K/4K 封顶 2048²），comfy-local.mjs 一行不改。ratio 同理不下传。
    const isTier = isSizeTier(opts?.size);
    const localSize = tierToLocalSize(opts?.size);
    // sizeToWH 按 megapixels 缩放（边长≈1024*sqrt(mp)），不跟着档位调的话
    // 翻译出的 2048x2048 会被 mp=1 压回 1024²，档位就白填了。
    // 1K→mp1（1024²），2K/3K/4K→mp4（2048²，正好是配置允许的上限，也给 8G 显存兜了底）。
    const tierMp = /^([1-4])K$/i.exec(String(opts?.size || '').trim());
    const localMp = isTier ? Math.min(Number(tierMp[1]), 2) ** 2 : opts?.megapixels;
    const made = await generateLocalImage({
      prompt: opts?.prompt,
      size: localSize,
      megapixels: localMp,
      // 负面提示词：显式传的值优先（包括传空串 = 不加）；只有真没传（null/undefined）才回落 comfy.negative。
      // ★ 用 ?? 不用 ||：三个入口各自独立，留空 = 不加，不能被吞掉回落到老默认词。
      negative: opts?.negative ?? opts?.comfy?.negative,
      steps: opts?.steps,
      seed: opts?.seed,
      style: opts?.style,
      referenceImage: opts?.referenceImage,
      outDir: opts?.outDir,
      raw: opts?.comfy || {},
      log: opts?.log
    });
    return await finalizeOutImage(made, opts);
  }
  const made = await generateCloudImage({ ...opts, ratio: opts?.ratio });
  return await finalizeOutImage(made, opts);
}

// 两条后端共用的收尾：把成品压到 4MiB 以内，并让返回里的 path/bytes 指向压缩后那份。
// ffmpegPath 允许调用方从配置传进来；不传就走 FFMPEG_PATH 环境变量或默认路径。
async function finalizeOutImage(made, opts) {
  const shrunk = await ensureImageUnderLimit(made?.path, {
    ffmpegPath: opts?.ffmpegPath || opts?.comfy?.ffmpegPath,
    log: opts?.log
  });
  // 压缩成功会另存一份 jpg；原图（超 4MiB 的 PNG）就得在这里删掉，
  // 否则上层的 fs.rmSync(out.path) 只删压缩后那份，大图会一直堆在 state/draw。
  if (shrunk.compressed && shrunk.path !== made?.path) {
    try { fs.rmSync(String(made.path), { force: true }); } catch {}
  }
  return {
    ...made,
    path: shrunk.path,
    bytes: shrunk.bytes,
    compressed: shrunk.compressed
  };
}

// 云端接的是 OpenAI 兼容 images/generations，没有 negative 字段（本机 ComfyUI 才有真通道）。
// 所以负面提示词在云端只能折进 prompt 里，写成「不要出现：xxx」——模型对否定句的遵守度不如
// 真 negative 通道，但比不写强，且能保证三个入口（画大图/说说配图/自画表情）口径一致。
function withNegative(prompt, negative) {
  const neg = String(negative || '').trim();
  if (!neg) return prompt;
  // 已经写过就不重复追加（调用方可能自己带过）
  if (prompt.includes('不要出现：')) return prompt;
  return prompt + '。不要出现：' + neg;
}

async function generateCloudImage({ prompt, size, ratio, quality, model, baseUrl, apiKey, timeoutMs = 120000, outDir, referenceImage, style, negative }) {
  const text = withNegative(withDrawStyle(prompt, style), negative);
  if (!text) throw new Error('画什么还没说呢（prompt 不能为空）');
  if (!apiKey) throw new Error('还没配置生图 API Key（控制台 → AI 绘画）');
  const root = String(baseUrl || IMAGE_DEFAULTS.baseUrl)
    .replace(/\/+$/, '')
    .replace(/\/images\/generations$/, '')
    .replace(/\/chat\/completions$/, '');
  const url = `${root}/images/generations`;
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), Math.max(5000, Number(timeoutMs) || 120000));
  try {
    const useModel = String(model || IMAGE_DEFAULTS.model);
    const useSize = String(size || '').trim() || IMAGE_DEFAULTS.size;
    const payload = {
      model: useModel,
      prompt: text,
      n: 1,
      size: useSize,
      response_format: 'b64_json'
    };
    // 档位式 size（1K/2K/3K/4K）配合 ratio；精确尺寸（1024x768）时 ratio 无意义，不传。
    // 例外：gpt-image 系列只认精确尺寸、没有 ratio，档位先换算成宽高再发。
    if (isSizeTier(useSize)) {
      if (isGptImageModel(useModel)) {
        const dims = tierToResolution(useSize, ratio);
        if (dims) payload.size = dims;
      } else if (ratio) {
        payload.ratio = String(ratio).trim();
      }
    }
    // 画质档只有 gpt-image 系列吃；agnes 没这个参数，传了反而多余。
    if (quality && isGptImageModel(useModel)) payload.quality = String(quality).trim().toLowerCase();
    if (referenceImage && fs.existsSync(referenceImage)) {
      const buf = fs.readFileSync(referenceImage);
      // 按真实扩展名标 MIME：以前 .webp/.jpg 一律写成 jpeg，字节和声明不符，部分 API 会拒。
      const ext = /\.png$/i.test(referenceImage) ? 'png'
        : (/\.webp$/i.test(referenceImage) ? 'webp'
          : (/\.(jpe?g)$/i.test(referenceImage) ? 'jpeg' : 'png'));
      payload.image = `data:image/${ext};base64,${buf.toString('base64')}`;
    }
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: `Bearer ${apiKey}` },
      body: JSON.stringify(payload),
      signal: ac.signal
    });
    const bodyText = await res.text();
    if (res.status === 401) throw new Error('生图 Key 无效或未授权（检查控制台 → AI 绘画里的 Key）');
    if (res.status === 429) throw new Error('生图请求太频繁或额度用完了，稍后再试');
    if (!res.ok) throw new Error(`生图服务返回 ${res.status}：${bodyText.slice(0, 300)}`);
    let json;
    try { json = JSON.parse(bodyText); } catch { throw new Error(`生图服务返回的不是 JSON：${bodyText.slice(0, 200)}`); }
    const item = pickImageItem(json);
    if (!item) throw new Error('生图服务没有返回图片（响应里没有 b64_json/url）');
    let buffer = null;
    if (item.b64) {
      buffer = Buffer.from(String(item.b64).replace(/^data:image\/[a-z]+;base64,/, ''), 'base64');
    } else {
      const img = await fetch(item.url, { signal: ac.signal });
      if (!img.ok) throw new Error(`下载生成图失败：HTTP ${img.status}`);
      buffer = Buffer.from(await img.arrayBuffer());
    }
    const file = writeImageFile(outDir, buffer);
    const bytes = fs.statSync(file).size;
    return { path: file, bytes, model: model || IMAGE_DEFAULTS.model, provider: 'agnes' };
  } catch (err) {
    if (err?.name === 'AbortError') throw new Error(`生图超时（>${Math.round((Number(timeoutMs) || 120000) / 1000)} 秒）`);
    throw err;
  } finally {
    clearTimeout(timer);
  }
}
