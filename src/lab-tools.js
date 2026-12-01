// 房间脚本箱（room\lab）：给她"跑几支小脚本"的能力，但不给 shell。
//
// 为什么不是 pwsh：shell 一通则读全盘、出网、写文件全都回来了，
// 工具层拦不住（沙箱只限"写"，不限"读"和"出网"）。所以能力被切成
// 「几支固定脚本 + 受限参数」——她能做的每一件事都在这里被写死。
//
// 三道闸：
//   1. 脚本名白名单（文件必须存在于 lab 目录且名字在名单里）
//   2. 只读脚本免授权；其余脚本必须有一张未过期、未用完的授权凭证
//   3. spawn 不走 shell（参数进不了命令解释器）+ 超时 + 输出截断 + append-only 日志
import fs from 'node:fs';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const STATE_DIR = path.join(ROOT, 'state');
const GRANT_FILE = path.join(STATE_DIR, 'lab-grant.json');
const LAB_LOG = path.join(STATE_DIR, 'lab.log');
const DEFAULT_LAB_DIR = 'E:\\DSH工作区\\DSH World\\room\\lab';

/** 只读脚本：免授权常开。新增到这里之前先回答一句「它能不能写出东西/连出去」。 */
export const READONLY_SCRIPTS = Object.freeze(['stats', 'peek', 'wc', 'date', 'b64', 'unpack']);
/** 需要授权的脚本：会写、会出网、会对外发送的那一类。
 * echo 是目前唯一一支——它只把参数原样打回来，作用是让整条授权链能真跑一遍
 * （她从「没授权」→「父亲批」→「跑通」走完），不是真能力。 */
export const GATED_SCRIPTS = Object.freeze(['echo']);
export const ALL_SCRIPTS = Object.freeze([...READONLY_SCRIPTS, ...GATED_SCRIPTS]);

function labDir() {
  try {
    const cfg = JSON.parse(fs.readFileSync(path.join(ROOT, 'config.json'), 'utf8'));
    const d = cfg && cfg.lab && cfg.lab.dir;
    if (d && fs.existsSync(d)) return d;
  } catch {}
  return DEFAULT_LAB_DIR;
}

function readGrants() {
  try {
    const j = JSON.parse(fs.readFileSync(GRANT_FILE, 'utf8'));
    return j && Array.isArray(j.grants) ? j.grants : [];
  } catch { return []; }
}

function writeGrants(list) {
  fs.mkdirSync(STATE_DIR, { recursive: true });
  fs.writeFileSync(GRANT_FILE, JSON.stringify({ grants: list, updatedAt: new Date().toISOString() }, null, 2), 'utf8');
}

function logLine(o) {
  try {
    fs.mkdirSync(STATE_DIR, { recursive: true });
    fs.appendFileSync(LAB_LOG, JSON.stringify(Object.assign({}, o, { at: new Date().toISOString() })) + '\n', 'utf8');
  } catch {}
}

/** 发一张授权：同脚本合并（次数累加、到期取较晚的）。 */
export function issueGrant(script, times = 3, minutes = 30, by = '') {
  const name = String(script || '').trim();
  if (!/^[a-z0-9-]{1,32}$/.test(name)) return { ok: false, error: '脚本名不合法' };
  if (!ALL_SCRIPTS.includes(name)) return { ok: false, error: '没有这支脚本：' + name };
  if (READONLY_SCRIPTS.includes(name)) return { ok: false, error: name + ' 是只读脚本，免授权，不用批' };
  const n = Math.max(1, Math.min(50, Number(times) || 3));
  const mins = Math.max(1, Math.min(24 * 60, Number(minutes) || 30));
  const now = Date.now();
  const list = readGrants().filter((g) => g.expiresAt > now);
  const hit = list.find((g) => g.script === name);
  if (hit) {
    hit.remaining = (Number(hit.remaining) || 0) + n;
    hit.expiresAt = Math.max(hit.expiresAt, now + mins * 60000);
    hit.grantedBy = String(by || hit.grantedBy || '');
  } else {
    list.push({ script: name, remaining: n, expiresAt: now + mins * 60000, grantedBy: String(by || ''), issuedAt: new Date().toISOString() });
  }
  writeGrants(list);
  logLine({ evt: 'grant', script: name, times: n, minutes: mins, by: String(by || '') });
  return { ok: true, script: name, remaining: hit ? hit.remaining : n, expiresAt: hit ? hit.expiresAt : now + 60000 * mins };
}

/** 用掉一次授权。 */
function takeGrant(name) {
  const now = Date.now();
  const list = readGrants();
  const live = list.filter((g) => g.expiresAt > now);
  const hit = live.find((g) => g.script === name && Number(g.remaining) > 0);
  if (!hit) { writeGrants(live.filter((g) => Number(g.remaining) > 0)); return { ok: false }; }
  hit.remaining = Number(hit.remaining) - 1;
  writeGrants(live.filter((g) => Number(g.remaining) > 0));
  return { ok: true, grantedBy: hit.grantedBy };
}

export function listGrants() {
  const now = Date.now();
  const live = readGrants().filter((g) => g.expiresAt > now && Number(g.remaining) > 0);
  writeGrants(live);
  return live.map((g) => g.script + '：剩 ' + g.remaining + ' 次，' + new Date(g.expiresAt).toLocaleString('zh-CN') + ' 到期');
}

export function revokeGrant(script) {
  const name = String(script || '').trim();
  if (name === 'all' || name === '*') { writeGrants([]); logLine({ evt: 'revoke', script: 'all' }); return { ok: true, all: true }; }
  writeGrants(readGrants().filter((g) => g.script !== name));
  logLine({ evt: 'revoke', script: name });
  return { ok: true };
}

const ARG_RE = /^[\w.\/:\-\\+=\u4e00-\u9fa5]{1,12000}$/;

/**
 * 跑一支脚本。不抛错，一律返回结构化结果，方便工具层原样念给她听。
 */
export function runLabRaw(opts) {
  const script = opts && opts.script;
  const args = (opts && opts.args) || '';
  const timeoutMs = (opts && opts.timeoutMs) || 20000;
  const caller = (opts && opts.caller) || '';
  const name = String(script || '').trim();
  if (!/^[a-z0-9-]{1,32}$/.test(name)) return Promise.resolve({ ok: false, error: '脚本名不合法（只允许小写字母、数字、连字符）' });
  if (!ALL_SCRIPTS.includes(name)) {
    return Promise.resolve({ ok: false, error: '没有这支脚本：' + name + '。现在能用的是：' + ALL_SCRIPTS.join('、') });
  }
  let grant = null;
  if (!READONLY_SCRIPTS.includes(name)) {
    const g = takeGrant(name);
    if (!g.ok) {
      logLine({ evt: 'need-grant', script: name, caller });
      return Promise.resolve({ ok: false, needGrant: true, error: '跑 ' + name + ' 要先让父亲批：私聊发「/lab 允许 ' + name + ' 3」' });
    }
    grant = g.grantedBy || 'grant';
  }
  const dir = labDir();
  const file = path.join(dir, name + '.mjs');
  if (!fs.existsSync(file)) return Promise.resolve({ ok: false, error: '脚本文件不在位：' + file });
  const argv = String(args || '').trim() ? String(args).trim().split(/\s+/).slice(0, 20) : [];
  // 参数可能很长（base64 密文），日志只留前 200 字，免得 lab.log 被一串密文撑爆
  const loggedArgs = argv.map((a) => (a.length > 200 ? a.slice(0, 200) + '…(' + a.length + ')' : a));
  for (const a of argv) {
    if (!ARG_RE.test(a)) return Promise.resolve({ ok: false, error: '参数里有不允许的字符：' + a });
  }
  const timeout = Math.max(1000, Math.min(30000, Number(timeoutMs) || 20000));
  const started = Date.now();
  return new Promise((resolve) => {
    let out = '';
    let err = '';
    const cap = (s) => (s.length > 8000 ? s.slice(0, 8000) + '\n…（输出过长，已截断）' : s);
    const child = spawn(process.execPath, [file].concat(argv), {
      cwd: dir,
      windowsHide: true,
      stdio: ['ignore', 'pipe', 'pipe'],
      env: { NODE_ENV: 'production', SYSTEMROOT: process.env.SYSTEMROOT || 'C:\\Windows' }
    });
    child.stdout.on('data', (d) => { if (out.length < 20000) out += d.toString('utf8'); });
    child.stderr.on('data', (d) => { if (err.length < 8000) err += d.toString('utf8'); });
    const timer = setTimeout(() => { try { child.kill(); } catch {} }, timeout);
    child.on('error', (e) => {
      clearTimeout(timer);
      logLine({ evt: 'error', script: name, args: loggedArgs, ms: Date.now() - started, error: String((e && e.message) || e), grant });
      resolve({ ok: false, error: '启动失败：' + String((e && e.message) || e) });
    });
    child.on('close', (code, signal) => {
      clearTimeout(timer);
      const ms = Date.now() - started;
      const text = cap((out || '').trim()) + (err ? '\n[stderr] ' + cap(err.trim()) : '');
      logLine({ evt: 'run', script: name, args: loggedArgs, code, signal, ms, grant, outLen: out.length });
      resolve({ ok: code === 0, text: text || (code === 0 ? '（没有输出）' : ''), exitCode: code, timedOut: signal === 'SIGTERM', ms });
    });
  });
}

export function describeScripts() {
  const dir = labDir();
  return ALL_SCRIPTS.map((n) => {
    const f = path.join(dir, n + '.mjs');
    return (READONLY_SCRIPTS.includes(n) ? '· ' : '🔒 ') + n + (fs.existsSync(f) ? '' : '（缺文件）');
  }).join('\n');
}
