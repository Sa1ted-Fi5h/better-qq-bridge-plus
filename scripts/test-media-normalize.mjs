// 媒体归一化离线回归：体积/尺寸决策、动图拼图布局、以及真实 GIF 抽帧拼图。
// 不依赖网络与配置；ffmpeg 缺失时只跳过「真实抽帧」那一条，其余纯函数断言照跑。
import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import {
  MEDIA_DEFAULTS, describeImage, normalizeImageForModel, planAnimation, planNormalization, sniffImage,
} from '../src/media-normalize.js';
import { resolveFfmpeg } from '../src/voice-core.js';

// 最小合法 PNG（1×1 灰阶），用来做静态图尺寸/放行断言
const TINY_PNG = Buffer.from(
  '89504e470d0a1a0a0000000d4948445200000001000000010800000000' +
  '3a7e9b550000000a49444154789c6360000000020001555a2b9d0000000049454e44ae426082',
  'hex'
);

function makeGif(frames, { width = 64, height = 64, fps = 10 } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'qqb-media-test-'));
  const file = path.join(dir, 'anim.gif');
  const ffmpeg = resolveFfmpeg({});
  // testsrc2 是动态画面：每一帧都不同，ffmpeg 的 GIF 编码器不会把相邻帧合并掉。
  execFileSync(ffmpeg, [
    '-v', 'error', '-y', '-f', 'lavfi',
    '-i', `testsrc2=duration=${(frames / fps).toFixed(2)}:size=${width}x${height}:rate=${fps}`,
    file,
  ], { stdio: 'ignore' });
  return { file, dir };
}

test('sniffImage recognizes PNG dimensions and single frame', () => {
  const info = sniffImage(TINY_PNG);
  assert.equal(info.format, 'png');
  assert.equal(info.width, 1);
  assert.equal(info.height, 1);
  assert.equal(info.frames, 1);
  assert.equal(info.animated, false);
  assert.match(describeImage(TINY_PNG), /png 1×1/);
  // 认不出的字节不炸，返回 null
  assert.equal(sniffImage(Buffer.from([1, 2, 3])), null);
});

test('planNormalization leaves small images untouched and shrinks big ones', () => {
  const small = { width: 100, height: 100, frames: 1, animated: false };
  assert.equal(planNormalization(small, 1024), null);
  const big = planNormalization({ width: 4000, height: 3000, frames: 1, animated: false }, 5 * 1024 * 1024);
  assert.equal(big.action, 'shrink');
  assert.equal(big.maxLongEdge, MEDIA_DEFAULTS.maxLongEdge);
  // 只按字节判：大尺寸但没超字节的原样放行（交给 DSH 的 1024 token 栅格去缩）
  assert.equal(planNormalization({ width: 4000, height: 3000, frames: 1, animated: false }, 1024 * 1024), null);
  // 动图一律走抽帧拼图
  const anim = planNormalization({ width: 64, height: 64, frames: 10, animated: true }, 4096);
  assert.equal(anim.action, 'animate');
  // 认不出的格式：能放就放，超限才拒绝
  assert.equal(planNormalization(null, 1024), null);
  assert.equal(planNormalization(null, 5 * 1024 * 1024).action, 'reject');
});

test('planAnimation picks a filled grid and a bounded frame rate', () => {
  // 默认只抽 6 帧：6→3×2、9→3×3、8→4×2、4→2×2 都要给出填满的布局。
  for (const [frames, cols, rows] of [[6, 3, 2], [4, 2, 2]]) {
    const plan = planAnimation({ frames, durationMs: frames * 100 });
    assert.equal(plan.cols, cols, `frames=${frames} 的列数`);
    assert.equal(plan.rows, rows, `frames=${frames} 的行数`);
    assert.ok(plan.fps > 0 && plan.fps <= 30);
  }
  // 想要更多帧就显式传 gifFrames：9→3×3、8→4×2
  assert.deepEqual(
    [planAnimation({ frames: 9, durationMs: 900 }, { gifFrames: 9 }).rows,
     planAnimation({ frames: 8, durationMs: 800 }, { gifFrames: 8 }).cols],
    [3, 4]
  );
  // 超过 6 帧而 gifFrames 保持默认时只抽到 6
  assert.equal(planAnimation({ frames: 9, durationMs: 900 }).sampleFrames, 6);
  // 帧数少于想要的数量就全用上，不空填
  assert.equal(planAnimation({ frames: 2, durationMs: 200 }).sampleFrames, 2);
  // 配置上限被夹到 2..12
  assert.equal(planAnimation({ frames: 200 }, { gifFrames: 999 }).sampleFrames, 12);
  assert.equal(planAnimation({ frames: 200 }, { gifFrames: -1 }).sampleFrames, 2);
});

test('small static image passes through with zero work', async () => {
  const out = await normalizeImageForModel(TINY_PNG, 'image/png', {});
  assert.equal(out.ok, true);
  assert.equal(out.buffer, TINY_PNG, '没触发归一化时应原样返回同一个 Buffer');
  assert.equal(out.note, '');
});

test('enabled:false disables normalization entirely', async () => {
  const out = await normalizeImageForModel(TINY_PNG, 'image/png', { enabled: false, maxModelBytes: 1 });
  assert.equal(out.ok, true);
  assert.equal(out.buffer, TINY_PNG);
});

test('empty bytes are refused instead of producing an empty image', async () => {
  const out = await normalizeImageForModel(Buffer.alloc(0), 'image/png', {});
  assert.equal(out.ok, false);
  assert.match(out.error, /为空/);
});

test('animated GIF becomes a frame collage (real ffmpeg)', async (t) => {
  let ffmpegAvailable = true;
  try { execFileSync(resolveFfmpeg({}), ['-version'], { stdio: 'ignore' }); }
  catch { ffmpegAvailable = false; }
  if (!ffmpegAvailable) { t.skip('本机没有 ffmpeg'); return; }
  const { file, dir } = makeGif(8);
  try {
    const buf = fs.readFileSync(file);
    const before = sniffImage(buf);
    assert.equal(before.format, 'gif');
    assert.ok(before.frames >= 8, `造出来的 GIF 应该有多帧，实际 ${before.frames}`);
    const out = await normalizeImageForModel(buf, 'image/gif', { gifFrames: 6, gifTile: 64 });
    assert.equal(out.ok, true, out.error || '');
    assert.equal(out.mimeType, 'image/jpeg', '拼图输出成 JPEG');
    const after = sniffImage(out.buffer);
    assert.equal(after.format, 'jpeg');
    assert.ok(out.note.includes('动图') && out.note.includes('网格'), out.note || '');
    assert.ok(out.buffer.length <= MEDIA_DEFAULTS.maxModelBytes);
    // 拼图比原始多帧 GIF 的「宽」更大（3 列 × 64），高度 2 行
    assert.ok(after.width >= 3 * 64 && after.height >= 2 * 64, `拼图尺寸 ${after.width}×${after.height}`);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
