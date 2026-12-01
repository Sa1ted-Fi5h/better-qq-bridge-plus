// Agnes Video 2.5：异步视频生成（创建任务 → 轮询 → 下载 mp4）。
// 文档：POST {base}/videos，查询 GET {base去掉/v1}/agnesapi?video_id=..&model_name=..
import fs from 'node:fs';
import path from 'node:path';

export const VIDEO_GEN_DEFAULTS = {
  enabled: false,
  source: 'dsh',
  dshProvider: 'agnes',
  dshProfile: 'desktop',
  model: '',
  mode: 'text',
  seconds: '5',
  size: '720P',
  aspectRatio: '16:9',
  timeoutMs: 600000,
  apiKey: '',
  maxVideoBytes: 52428800,
  rateLimitCount: 2,
  rateLimitMinutes: 10,
};

export const VIDEO_SIZES = ['720P', '1080P', '1K', '2K'];
export const VIDEO_ASPECT_RATIOS = ['21:9', '16:9', '4:3', '1:1', '3:4', '9:16'];

export function validateVideoOptions(raw = {}) {
  const seconds = String(raw.seconds ?? VIDEO_GEN_DEFAULTS.seconds).trim();
  if (!/^\d+$/.test(seconds) || Number(seconds) < 4 || Number(seconds) > 12) {
    throw new Error('视频时长必须是 4 ~ 12 秒');
  }
  const size = String(raw.size ?? VIDEO_GEN_DEFAULTS.size).trim().toUpperCase();
  if (!VIDEO_SIZES.includes(size)) throw new Error('分辨率只能是 720P / 1080P / 1K / 2K');
  const aspectRatio = String(raw.aspectRatio ?? VIDEO_GEN_DEFAULTS.aspectRatio).trim();
  if (!VIDEO_ASPECT_RATIOS.includes(aspectRatio)) throw new Error('画幅只能是 21:9 / 16:9 / 4:3 / 1:1 / 3:4 / 9:16');
  const mode = String(raw.mode ?? 'text').trim();
  if (!['text', 'keyframe', 'reference'].includes(mode)) throw new Error('mode 只能是 text / keyframe / reference');
  return { seconds, size, aspectRatio, mode };
}

export async function generateVideo({
  prompt,
  mode = 'text',
  seconds = VIDEO_GEN_DEFAULTS.seconds,
  size = VIDEO_GEN_DEFAULTS.size,
  aspectRatio = VIDEO_GEN_DEFAULTS.aspectRatio,
  model = VIDEO_GEN_DEFAULTS.model,
  baseUrl = '',
  apiKey = '',
  timeoutMs = VIDEO_GEN_DEFAULTS.timeoutMs,
  outDir,
  firstFrame = '',
  maxVideoBytes = VIDEO_GEN_DEFAULTS.maxVideoBytes,
} = {}) {
  const text = String(prompt || '').trim();
  if (!text) throw new Error('视频描述不能为空');
  if (!baseUrl) throw new Error('没有配置视频服务地址');
  if (!apiKey) throw new Error('没有配置视频 API Key');
  const opts = validateVideoOptions({ seconds, size, aspectRatio, mode });
  const root = String(baseUrl).replace(/\/+$/, '').replace(/\/videos$/, '');
  const apiRoot = root.replace(/\/v1$/, '');
  const started = Date.now();
  const deadline = started + Math.max(60000, Number(timeoutMs) || VIDEO_GEN_DEFAULTS.timeoutMs);

  const payload = {
    model,
    prompt: text,
    mode: opts.mode,
    seconds: opts.seconds,
    size: opts.size,
    aspect_ratio: opts.aspectRatio,
    n: 1,
  };
  if (firstFrame) payload.first_frame = firstFrame;

  const createRes = await fetch(root + '/videos', {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: 'Bearer ' + apiKey },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(60000)
  });
  const createText = await createRes.text();
  if (!createRes.ok) {
    if (createRes.status === 401) throw new Error('视频 Key 无效或未授权');
    if (createRes.status === 429) throw new Error('视频请求太频繁或额度用完了');
    throw new Error('创建视频任务失败 ' + createRes.status + '：' + createText.slice(0, 200));
  }
  let created;
  try { created = JSON.parse(createText); } catch { throw new Error('创建视频任务返回的不是 JSON：' + createText.slice(0, 120)); }
  const videoId = created.video_id || created.id || created.task_id;
  if (!videoId) throw new Error('创建视频任务没返回 video_id：' + createText.slice(0, 160));

  let last = created;
  while (Date.now() < deadline) {
    const waitMs = Math.min(3000, Math.max(1000, deadline - Date.now()));
    await new Promise((r) => setTimeout(r, waitMs));
    const q = apiRoot + '/agnesapi?video_id=' + encodeURIComponent(videoId) + '&model_name=' + encodeURIComponent(model);
    const qr = await fetch(q, { headers: { authorization: 'Bearer ' + apiKey }, signal: AbortSignal.timeout(30000) });
    const qt = await qr.text();
    if (!qr.ok) {
      if (qr.status === 429) continue;
      throw new Error('查询视频任务失败 ' + qr.status + '：' + qt.slice(0, 160));
    }
    try { last = JSON.parse(qt); } catch { continue; }
    if (last.status === 'failed') {
      const msg = last?.error?.message || last?.error || '任务失败';
      throw new Error('视频生成失败：' + String(msg).slice(0, 160));
    }
    if (last.status === 'completed') break;
  }
  if (last.status !== 'completed' || !last.url) {
    throw new Error('视频生成超时（' + Math.round((Date.now() - started) / 1000) + ' 秒，进度 ' + (last.progress ?? '?') + '%）');
  }

  const vr = await fetch(last.url, { signal: AbortSignal.timeout(180000) });
  if (!vr.ok) throw new Error('下载生成的视频失败：HTTP ' + vr.status);
  const buf = Buffer.from(await vr.arrayBuffer());
  if (!buf.length) throw new Error('服务端返回的视频是空的');
  if (buf.length > maxVideoBytes) throw new Error('生成的视频太大（' + Math.round(buf.length / 1048576) + ' MB）');

  const dir = outDir || path.join(process.cwd(), '.tmp', 'video-gen');
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, 'video-' + Date.now() + '-' + Math.random().toString(36).slice(2, 8) + '.mp4');
  fs.writeFileSync(file, buf);
  return { path: file, bytes: buf.length, ms: Date.now() - started, model, videoId, size: opts.size, seconds: opts.seconds, aspectRatio: opts.aspectRatio };
}
