# -*- coding: utf-8 -*-
"""音频可视化：频谱 + 波形，叠加音高曲线与节拍点（music_listen 用）。

输入 16bit PCM wav（单声道/立体声都行），输出：
  --spec-out  频谱图（对数频率轴 60Hz-8kHz），叠亮青色音高曲线 + 淡黄节拍竖线
  --wave-out  波形图，叠同一套音高曲线与节拍竖线
  --report    JSON 摘要（BPM、每拍秒数、节拍时刻、音高统计与走向）
"""
import argparse
import json
import math
import sys
import wave

import numpy as np
from PIL import Image, ImageDraw, ImageFont

FONT_CANDIDATES = [
    "C:/Windows/Fonts/msyh.ttc",
    "C:/Windows/Fonts/msyhbd.ttc",
    "C:/Windows/Fonts/simhei.ttf",
    "C:/Windows/Fonts/arial.ttf",
]
NOTE_NAMES = ["C", "C#", "D", "D#", "E", "F", "F#", "G", "G#", "A", "A#", "B"]
MAGMA = [
    (0, 0, 4), (20, 12, 52), (52, 16, 96), (86, 20, 118), (124, 29, 126),
    (160, 46, 122), (196, 70, 106), (226, 103, 86), (245, 143, 76), (251, 183, 96),
    (254, 222, 138), (252, 253, 191),
]


def load_font(size):
    for p in FONT_CANDIDATES:
        try:
            return ImageFont.truetype(p, size), ("msyh" in p or "simhei" in p)
        except Exception:
            pass
    try:
        return ImageFont.load_default(), False
    except Exception:
        return None, False


def read_wav(path):
    with wave.open(path, "rb") as w:
        sr = w.getframerate()
        ch = w.getnchannels()
        sw = w.getsampwidth()
        n = w.getnframes()
        raw = w.readframes(n)
    if sw != 2:
        raise ValueError("只支持 16bit PCM wav")
    x = np.frombuffer(raw, dtype="<i2").astype(np.float32) / 32768.0
    if ch > 1:
        x = x.reshape(-1, ch).mean(axis=1)
    return x, int(sr)


def band_limit(x, sr, lo=120.0, hi=900.0):
    """频域带通：音高检测只保留人声/主奏常见的 120–900Hz，压掉贝斯和鼓的干扰。"""
    if len(x) < 64:
        return x
    X = np.fft.rfft(x)
    freqs = np.fft.rfftfreq(len(x), 1.0 / sr)
    X[(freqs < lo) | (freqs > hi)] = 0
    return np.fft.irfft(X, len(x)).astype(np.float32)


def note_name(midi):
    m = int(round(float(midi)))
    return NOTE_NAMES[m % 12] + str(m // 12 - 1)


def midi_of(f):
    return 69.0 + 12.0 * math.log(f / 440.0, 2.0)


def rolling_median(vals, k=3):
    n = len(vals)
    if n == 0:
        return vals
    out = vals.copy()
    h = max(1, k // 2)
    for i in range(n):
        seg = vals[max(0, i - h):min(n, i + h + 1)]
        seg = seg[np.isfinite(seg)]
        if seg.size:
            out[i] = float(np.median(seg))
    return out


def align_octaves(vals):
    """以局部中值为参考，把偏离超过 8 个半音的点折回最近的八度（避免级联）。"""
    out = vals.copy()
    ref = rolling_median(vals, 9)
    for i in range(len(out)):
        if not (np.isfinite(out[i]) and np.isfinite(ref[i])):
            continue
        delta = out[i] - ref[i]
        if abs(delta) > 8:
            out[i] -= 12.0 * np.round(delta / 12.0)
    return out


def fold_to_mode(vals):
    """偏离主音区超过 9 个半音的帧折回最近的八度（保留真正的宽音域旋律）。"""
    good = vals[np.isfinite(vals)]
    if good.size < 8:
        return vals
    med = float(np.median(good))
    out = vals.copy()
    ok = np.isfinite(out)
    dev = out[ok] - med
    out[ok] = out[ok] - 12.0 * np.round(dev / 12.0) * (np.abs(dev) > 10)
    folded = out[np.isfinite(out)]
    bins = np.round(folded).astype(int)
    if bins.size:
        centre = med
        best = -1
        for u in np.unique(bins):
            c = int(((bins >= u - 4) & (bins <= u + 4)).sum())
            if c > best:
                best, centre = c, float(u)
        ok2 = np.isfinite(out)
        dev2 = out[ok2] - centre
        out[ok2] = out[ok2] - 12.0 * np.round(dev2 / 12.0) * (np.abs(dev2) > 7)
        out[ok2 & (np.abs(out - centre) > 9)] = np.nan
    return out


def pitch_track(x, sr):
    """YIN 基频估计：用累积均值归一化差分函数，比裸自相关抗八度错误。"""
    win = 1024
    hop = 320
    if len(x) < win:
        x = np.pad(x, (0, win - len(x)))
    frames = 1 + (len(x) - win) // hop
    idx = np.arange(win)[None, :] + hop * np.arange(frames)[:, None]
    fr = x[idx].astype(np.float64)
    fr -= fr.mean(axis=1, keepdims=True)
    energy = np.sqrt((fr ** 2).mean(axis=1)) + 1e-9
    emax = float(energy.max()) if energy.size else 0.0
    lag_min = max(2, int(sr / 1000.0))
    lag_max = min(win - 8, int(sr / 130.0))
    lags = np.arange(lag_min, lag_max + 1)
    csum = np.cumsum(fr ** 2, axis=1)
    total = csum[:, -1]
    e_head = csum[:, win - lags - 1]
    e_tau = total[:, None] - csum[:, lags - 1]
    nfft = 2048
    X = np.fft.rfft(fr, nfft, axis=1)
    R = np.fft.irfft(np.abs(X) ** 2, nfft, axis=1)
    r = R[:, lags]
    d = np.maximum(e_head + e_tau - 2.0 * r, 0.0)
    dc = np.cumsum(d, axis=1)
    cmnd = d * lags[None, :] / (dc + 1e-9)
    # 只认真正谷（左右都比它高），否则极小 lag 处分母小会假触发
    left = np.roll(cmnd, 1, axis=1)
    left[:, 0] = 1e9
    right = np.roll(cmnd, -1, axis=1)
    right[:, -1] = 1e9
    is_min = (cmnd <= left) & (cmnd <= right)
    thr = 0.16
    below = is_min & (cmnd < thr)
    has = below.any(axis=1)
    first = np.where(has, below.argmax(axis=1), -1)
    amin = cmnd.argmin(axis=1)
    sel = np.where(first >= 0, first, amin)
    rows = np.arange(frames)
    y1 = cmnd[rows, sel]
    y0 = cmnd[rows, np.clip(sel - 1, 0, len(lags) - 1)]
    y2 = cmnd[rows, np.clip(sel + 1, 0, len(lags) - 1)]
    denom = y0 - 2.0 * y1 + y2
    shift = np.where(np.abs(denom) > 1e-9, 0.5 * (y0 - y2) / denom, 0.0)
    shift = np.clip(shift, -0.5, 0.5)
    f0 = sr / (lags[sel] + shift)
    voiced = (y1 < 0.6) & (energy > emax * 0.12) & np.isfinite(f0) & (f0 >= 60) & (f0 <= 1100)
    times = (np.arange(frames) * hop + win / 2.0) / float(sr)
    return times, np.where(voiced, f0, np.nan), np.where(voiced, 1.0 - y1, 0.0)


def clean_pitch(times, f0, conf):
    midi = np.where(np.isfinite(f0) & (f0 > 60), 69.0 + 12.0 * np.log2(np.maximum(f0, 1e-6) / 440.0), np.nan)
    midi = rolling_median(midi, 3)
    midi = align_octaves(midi)
    midi = fold_to_mode(midi)
    out = midi.copy()
    n = len(out)
    for i in range(n):
        if not np.isfinite(out[i]):
            continue
        nb = []
        for d in (-2, -1, 1, 2):
            j = i + d
            if 0 <= j < n and np.isfinite(midi[j]):
                nb.append(midi[j])
        if nb and abs(out[i] - float(np.median(nb))) > 10:
            out[i] = np.nan
    out = rolling_median(out, 3)
    # 短暂气口（<=0.3 秒）线性补点，让曲线连起来而不是碎成一段段
    ok = np.isfinite(out)
    if ok.any():
        idx = np.arange(len(out))
        valid = idx[ok]
        gaps = np.diff(valid)
        dt = float(np.median(np.diff(times))) if len(times) > 1 else 0.02
        max_gap = max(1, int(0.3 / max(dt, 1e-3)))
        filled = out.copy()
        for k in range(len(valid) - 1):
            a, b = valid[k], valid[k + 1]
            if 1 < (b - a) <= max_gap and (filled[a] is not None):
                seg = np.linspace(out[a], out[b], b - a + 1)[1:-1]
                filled[a + 1:b] = seg
        out = filled
    # 再平滑一次，压掉帧间八度抖动
    for _ in range(2):
        out = rolling_median(out, 9)
    # 限速：相邻帧最多走 2 个半音，把方波状边沿磨圆（真实旋律极少 20ms 内跳更远）
    lim = out.copy()
    for i in range(1, len(lim)):
        if np.isfinite(lim[i]) and np.isfinite(lim[i - 1]):
            lim[i] = min(max(lim[i], lim[i - 1] - 2.0), lim[i - 1] + 2.0)
    return lim




def beat_track(x, sr):
    hop = 128
    frames = len(x) // hop
    if frames < 16:
        return None
    env = np.sqrt((x[:frames * hop].reshape(frames, hop) ** 2).mean(axis=1))
    env = env / (float(env.max()) + 1e-9)
    d = np.diff(env, prepend=env[0])
    d = np.maximum(d, 0.0)
    k = 5
    d = np.convolve(d, np.ones(k) / k, mode="same")
    hop_sec = hop / float(sr)
    lag_min = max(2, int(round(60.0 / 200.0 / hop_sec)))
    lag_max = min(len(d) - 2, int(round(60.0 / 50.0 / hop_sec)))
    if lag_max <= lag_min + 2:
        return None
    ac = np.correlate(d, d, mode="full")[len(d) - 1:]
    if ac[0] <= 1e-12:
        return None
    seg = ac[lag_min:lag_max + 1]
    lag = lag_min + int(seg.argmax())
    strength = float(seg.max() / ac[0])
    if strength < 0.06:
        return None
    best_phase, best_score = 0, -1.0
    for ph in range(lag):
        sc = float(env[ph::lag].sum())
        if sc > best_score:
            best_score, best_phase = sc, ph
    # 在 ±3 帧内实测包络最大处，让竖线压在能量峰上
    near = range(max(0, best_phase - 3), min(len(env), best_phase + 4))
    best_phase = max(near, key=lambda k: float(env[k]))
    beat_sec = lag * hop_sec
    bpm = 60.0 / beat_sec
    while bpm < 50.0:
        bpm *= 2.0
        beat_sec /= 2.0
    while bpm > 200.0:
        bpm /= 2.0
        beat_sec *= 2.0
    total = len(x) / float(sr)
    beats = []
    t = best_phase * hop_sec
    while t < total - 0.03:
        beats.append(round(float(t), 2))
        t += beat_sec
    if len(beats) < 2:
        return None
    return {"bpm": round(bpm, 1), "interval": round(beat_sec, 3), "beats": beats, "strength": round(strength, 3)}


def colormap_lut():
    n = len(MAGMA) - 1
    lut = np.zeros((256, 3), dtype=np.uint8)
    for i in range(256):
        v = i / 255.0 * n
        k = min(int(v), n - 1)
        f = v - k
        a, b = MAGMA[k], MAGMA[k + 1]
        lut[i] = [int(a[c] + (b[c] - a[c]) * f) for c in range(3)]
    return lut


def build_spectrum(x, sr, width, rows, fmin, fmax):
    n_fft = 1024
    hop = 256
    if len(x) < n_fft:
        x = np.pad(x, (0, n_fft - len(x)))
    frames = 1 + (len(x) - n_fft) // hop
    win = np.hanning(n_fft).astype(np.float32)
    idx = np.arange(n_fft)[None, :] + hop * np.arange(frames)[:, None]
    S = np.abs(np.fft.rfft(x[idx] * win, axis=1))
    bin_hz = sr / float(n_fft)
    # 每行一个目标频率（顶部 = fmax）
    row_pos = np.linspace(1.0, 0.0, rows)
    freqs = fmin * (fmax / fmin) ** row_pos
    bins = np.clip(np.round(freqs / bin_hz).astype(int), 1, S.shape[1] - 1)
    spec = S[:, bins].T  # rows x frames
    # 时间轴重采样到 width 列
    if frames != width:
        xs = np.clip(np.round(np.linspace(0, frames - 1, width)).astype(int), 0, frames - 1)
        spec = spec[:, xs]
    db = 20.0 * np.log10(spec + 1e-9)
    lo = float(np.percentile(db, 5))
    hi = float(np.percentile(db, 99.7))
    if hi - lo < 6:
        hi = lo + 6.0
    v = np.clip((db - lo) / (hi - lo), 0.0, 1.0)
    lut = colormap_lut()
    return lut[(v * 255).astype(np.int32)]


def wave_envelope(x, width, height):
    n = len(x)
    edges = np.linspace(0, n, width + 1).astype(int)
    out = np.zeros((width, 2), dtype=np.float32)
    for i in range(width):
        a, b = edges[i], max(edges[i] + 1, edges[i + 1])
        seg = x[a:b]
        out[i, 0] = seg.min()
        out[i, 1] = seg.max()
    return out


def draw_pitch(draw, times, midi_vals, width, rows, top, fmin, fmax, color):
    def y_of(m):
        f = 440.0 * (2.0 ** ((m - 69.0) / 12.0))
        v = math.log(max(f, fmin) / fmin, 2.0) / math.log(fmax / fmin, 2.0)
        v = min(1.0, max(0.0, v))
        return top + (1.0 - v) * (rows - 1)

    def x_of(t):
        return t * width

    pts = []
    run = []
    for t, m in zip(times, midi_vals):
        if np.isfinite(m):
            run.append((x_of(float(t)), y_of(float(m))))
        elif run:
            pts.append(run)
            run = []
    if run:
        pts.append(run)
    for run in pts:
        if len(run) >= 2:
            draw.line(run, fill=(8, 30, 40), width=4, joint="curve")
            draw.line(run, fill=color, width=2, joint="curve")


def draw_beats(draw, beats, width, total, height, top, color, strong_color):
    for i, t in enumerate(beats):
        x = int(round(float(t) / total * (width - 1))) if total > 0 else 0
        if x < 0 or x >= width:
            continue
        c = strong_color if i % 4 == 0 else color
        draw.line([(x, top), (x, top + height - 1)], fill=c, width=1)


def draw_axis(draw, total, width, y, font, color):
    marks = 5
    for i in range(marks):
        t = total * i / (marks - 1)
        x = int(round(t / max(total, 0.001) * (width - 1)))
        draw.line([(x, y), (x, y - 4)], fill=color, width=1)
        label = ("%d:%02d" % (int(t) // 60, int(t) % 60))
        tw = draw.textlength(label, font=font) if font else 0
        draw.text((min(max(0, x - tw / 2), width - tw), y + 2), label, font=font, fill=color)


def draw_beat_ticks(draw, beats, width, total, top, height, color, strong_color):
    """节拍只在面板顶部/底部画短刻度，不糊住频谱内容。"""
    for i, t in enumerate(beats):
        x = int(round(float(t) / total * (width - 1))) if total > 0 else 0
        if x < 0 or x >= width:
            continue
        strong = (i % 4 == 0)
        c = strong_color if strong else color
        h = min(height, 16 if strong else 9)
        draw.line([(x, top), (x, top + h - 1)], fill=c, width=1)
        draw.line([(x, top + height - h), (x, top + height - 1)], fill=c, width=1)


def draw_beat_lines(draw, beats, width, total, top, height, color):
    for i, t in enumerate(beats):
        x = int(round(float(t) / total * (width - 1))) if total > 0 else 0
        if 0 <= x < width:
            draw.line([(x, top), (x, top + height - 1)], fill=color, width=1)


def y_by_midi(m, lo, hi, top, height):
    v = (float(m) - lo) / max(1e-6, hi - lo)
    v = min(1.0, max(0.0, v))
    return top + (1.0 - v) * (height - 1)


def pitch_runs(times, midi_vals, width, total, top, height, lo, hi):
    """把有效音高点按连续性切成若干段，交给画线函数。"""
    runs, run = [], []
    for t, m in zip(times, midi_vals):
        if np.isfinite(m):
            x = float(t) / max(total, 1e-6) * (width - 1)
            run.append((x, y_by_midi(m, lo, hi, top, height)))
        elif run:
            runs.append(run)
            run = []
    if run:
        runs.append(run)
    return runs


def draw_pitch_panel(draw, times, midi_vals, width, total, top, height, lo, hi, font, small):
    for m in range(int(math.floor(lo)), int(math.ceil(hi)) + 1):
        y = y_by_midi(m, lo, hi, top, height)
        if m % 12 == 0:
            draw.line([(0, y), (width - 1, y)], fill=(120, 200, 230, 90), width=1)
            if font:
                ty = min(max(top + 1, y - 12), top + height - 14)
                draw.text((3, ty), note_name(m), font=small, fill=(150, 215, 235, 220))
        else:
            draw.line([(0, y), (width - 1, y)], fill=(90, 130, 160, 26), width=1)
    for run in pitch_runs(times, midi_vals, width, total, top, height, lo, hi):
        if len(run) >= 2:
            draw.line(run, fill=(8, 30, 40), width=5, joint="curve")
            draw.line(run, fill=(90, 255, 226), width=2, joint="curve")
    good = np.isfinite(midi_vals)
    if good.any() and font:
        first = int(np.argmax(good))
        last = int(len(midi_vals) - 1 - np.argmax(good[::-1]))
        hi_i = int(np.nanargmax(midi_vals))
        lo_i = int(np.nanargmin(midi_vals))
        marks = []
        if abs(float(times[hi_i]) - float(times[last])) > total * 0.03:
            marks.append((hi_i, note_name(midi_vals[hi_i]), -16))
        if abs(float(times[lo_i]) - float(times[first])) > total * 0.03:
            marks.append((lo_i, note_name(midi_vals[lo_i]), 3))
        marks.append((first, note_name(midi_vals[first]), -16))
        marks.append((last, note_name(midi_vals[last]), -16))
        placed = []
        for idx, label, dy in marks:
            px = float(times[idx]) / max(total, 1e-6) * (width - 1)
            py0 = y_by_midi(midi_vals[idx], lo, hi, top, height)
            if any(abs(px - qx) < 40 and abs(py0 - qy) < 10 for qx, qy in placed):
                continue
            placed.append((px, py0))
            py = y_by_midi(midi_vals[idx], lo, hi, top, height)
            draw.ellipse([px - 3, py - 3, px + 3, py + 3], fill=(255, 250, 200))
            tw = draw.textlength(label, font=small)
            draw.text((min(max(2, px + 5), width - tw - 3), max(top, py + dy), ), label, font=small, fill=(255, 250, 200))


def draw_axis(draw, total, width, y, font, color):
    marks = 5
    for i in range(marks):
        t = total * i / (marks - 1)
        x = int(round(t / max(total, 0.001) * (width - 1)))
        draw.line([(x, y), (x, y - 4)], fill=color, width=1)
        label = ("%d:%02d" % (int(t) // 60, int(t) % 60))
        tw = draw.textlength(label, font=font) if font else 0
        draw.text((min(max(0, x - tw / 2), width - tw), y + 2), label, font=font, fill=color)


def render(spec_png, wave_png, x, sr, spec_arr, pitches, beats_info, font, cjk):
    width = 720
    total = len(x) / float(sr)
    times, midi_vals = pitches
    good = np.isfinite(midi_vals)
    small, _ = load_font(12)

    # 音高面板纵轴：覆盖全曲，太平的话强制至少铺开一个八度
    if good.any():
        mlo = float(np.nanmin(midi_vals)) - 1.5
        mhi = float(np.nanmax(midi_vals)) + 1.5
    else:
        mlo, mhi = 45.0, 69.0
    if mhi - mlo < 12:
        mid = (mlo + mhi) / 2.0
        mlo, mhi = mid - 6, mid + 6

    head_h = 20
    spec_rows = 232
    pitch_title_h = 18
    pitch_h = 86
    axis_h = 24

    # ---- 频谱 + 音高面板 ----
    H = head_h + spec_rows + 4 + pitch_title_h + pitch_h + axis_h
    img = Image.new("RGB", (width, H), (8, 10, 16))
    img.paste(Image.fromarray(spec_arr).resize((width, spec_rows), Image.Resampling.BILINEAR), (0, head_h))
    img = img.convert("RGBA")
    over = Image.new("RGBA", img.size, (0, 0, 0, 0))
    d = ImageDraw.Draw(over)
    if beats_info:
        draw_beat_ticks(d, beats_info["beats"], width, total, head_h, spec_rows, (255, 236, 150, 170), (255, 250, 205, 235))
    pitch_top = head_h + spec_rows + 4 + pitch_title_h
    if beats_info:
        draw_beat_lines(d, beats_info["beats"], width, total, pitch_top, pitch_h, (255, 236, 150, 70))
    draw_pitch_panel(d, times, midi_vals, width, total, pitch_top, pitch_h, mlo, mhi, font, small)
    img = Image.alpha_composite(img, over)
    d = ImageDraw.Draw(img)
    d.rectangle([0, head_h, width - 1, head_h + spec_rows - 1], outline=(58, 68, 88, 255), width=1)
    d.rectangle([0, pitch_top, width - 1, pitch_top + pitch_h - 1], outline=(58, 68, 88, 255), width=1)
    d.text((8, 3), ("频谱 · 对数频率 60Hz–8kHz，越亮能量越强" if cjk else "SPECTRUM 60Hz-8kHz"), font=small, fill=(220, 232, 248, 240))
    d.text((8, pitch_top - 17), ("音高 / 旋律走向（每格一个半音）" if cjk else "PITCH"), font=small, fill=(200, 240, 250, 230))
    if beats_info:
        bt = ("BPM %.0f · 每拍 %.2f 秒 · %d 拍" % (beats_info["bpm"], beats_info["interval"], len(beats_info["beats"]))) if cjk else ("BPM %.0f" % beats_info["bpm"])
        d.text((width - 8 - d.textlength(bt, font=small), 3), bt, font=small, fill=(255, 242, 180, 235))
    draw_axis(d, total, width, pitch_top + pitch_h, small, (170, 185, 205, 235))
    img.convert("RGB").save(spec_png)

    # ---- 波形 ----
    wave_h = 150
    wtop = head_h
    wimg = Image.new("RGB", (width, wtop + wave_h + axis_h), (8, 10, 16))
    wd = ImageDraw.Draw(wimg)
    env = wave_envelope(x, width, wave_h)
    mid = wtop + wave_h // 2
    for i in range(width):
        lo = int(mid - env[i, 0] * (wave_h // 2 - 3))
        hi = int(mid - env[i, 1] * (wave_h // 2 - 3))
        wd.line([(i, min(lo, hi)), (i, max(lo, hi))], fill=(96, 165, 250), width=1)
    wimg = wimg.convert("RGBA")
    wo = Image.new("RGBA", wimg.size, (0, 0, 0, 0))
    wdd = ImageDraw.Draw(wo)
    if beats_info:
        draw_beat_ticks(wdd, beats_info["beats"], width, total, wtop, wave_h, (255, 236, 150, 190), (255, 250, 205, 240))
    for run in pitch_runs(times, midi_vals, width, total, wtop, wave_h, mlo, mhi):
        if len(run) >= 2:
            wdd.line(run, fill=(8, 30, 40, 130), width=4, joint="curve")
            wdd.line(run, fill=(90, 255, 226, 210), width=2, joint="curve")
    wimg = Image.alpha_composite(wimg, wo)
    wd = ImageDraw.Draw(wimg)
    wd.rectangle([0, wtop, width - 1, wtop + wave_h - 1], outline=(58, 68, 88, 255), width=1)
    wd.text((8, 3), ("波形 · 音量起伏（黄刻度 = 节拍，青线 = 音高）" if cjk else "WAVE  BEATS  PITCH"), font=small, fill=(220, 232, 248, 240))
    draw_axis(wd, total, width, wtop + wave_h, small, (170, 185, 205, 235))
    wimg.convert("RGB").save(wave_png)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--wav", required=True)
    ap.add_argument("--spec-out", required=True)
    ap.add_argument("--wave-out", required=True)
    ap.add_argument("--report", required=True)
    args = ap.parse_args()

    x, sr = read_wav(args.wav)
    if len(x) < sr * 0.4:
        raise ValueError("音频太短（不到 0.4 秒）")
    total = len(x) / float(sr)

    spec_arr = build_spectrum(x, sr, 720, 240, 60.0, min(8000.0, sr / 2.0))
    times, f0, conf = pitch_track(band_limit(x, sr), sr)
    midi_vals = clean_pitch(times, f0, conf)
    beats_info = beat_track(x, sr)

    font, cjk = load_font(12)
    render(args.spec_out, args.wave_out, x, sr, spec_arr, (times, midi_vals), beats_info, font, cjk)

    good = np.isfinite(midi_vals)
    pitch = {"voicedRatio": round(float(good.mean()), 3) if len(good) else 0.0}
    if good.any():
        hi_idx = int(np.nanargmax(midi_vals))
        lo_idx = int(np.nanargmin(midi_vals))
        thirds = np.array_split(np.arange(len(midi_vals)), 3)
        seg_med = []
        for part in thirds:
            seg = midi_vals[part]
            seg = seg[np.isfinite(seg)]
            seg_med.append(float(np.median(seg)) if seg.size else float("nan"))
        vals = [v for v in seg_med if np.isfinite(v)]
        trend = "flat"
        if len(vals) >= 2 and abs(vals[-1] - vals[0]) >= 1.0:
            trend = "up" if vals[-1] > vals[0] else "down"
        if len(vals) >= 3:
            if vals[1] > vals[0] + 1 and vals[1] > vals[2] + 1:
                trend = "arch"
            elif vals[1] < vals[0] - 1 and vals[1] < vals[2] - 1:
                trend = "valley"
        # 降采样给外部看走向
        pts = []
        step = max(1, len(midi_vals) // 120)
        for i in range(0, len(midi_vals), step):
            if np.isfinite(midi_vals[i]):
                pts.append([round(float(times[i]), 2), round(float(midi_vals[i]), 2)])
        pitch.update({
            "median": round(float(np.median(midi_vals[good])), 2),
            "min": round(float(np.nanmin(midi_vals)), 2),
            "max": round(float(np.nanmax(midi_vals)), 2),
            "start": round(float(midi_vals[good][0]), 2),
            "end": round(float(midi_vals[good][-1]), 2),
            "minAt": round(float(times[lo_idx]), 2),
            "maxAt": round(float(times[hi_idx]), 2),
            "trend": trend,
            "points": pts,
        })

    report = {
        "durationSec": round(total, 2),
        "bpm": beats_info["bpm"] if beats_info else 0,
        "beatInterval": beats_info["interval"] if beats_info else 0,
        "beats": beats_info["beats"] if beats_info else [],
        "pitch": pitch,
    }
    with open(args.report, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # 明确失败原因
        sys.stderr.write("audio-viz failed: " + str(exc) + "\n")
        sys.exit(1)
