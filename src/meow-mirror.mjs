// 把 QQ 侧的记忆实时镜像进 meow-memory（跨会话共享库，世界侧每轮注入都能读到）
// 只读/写入方：qq-bridge 主循环调用 mirrorEvent()；也可 CLI 手动补一条。
//
// 设计要点：
//   - 确定性 id（key+ts+text 哈希）→ 重复镜像不会产生重复条目
//   - 只镜 importance >= 2 的内容（普通闲聊流水不搬，避免污染）
//   - 关键词从正文里抽，保证世界侧注入能被命中

import { DatabaseSync } from 'node:sqlite';
import { createHash } from 'node:crypto';
import fs from 'node:fs';

const DB = process.env.MEOW_DB || 'E:\\DSH工作区\\.dsh-meow\\memory.db';

// 会话 key → 显示别名。真实 QQ 号/群号属隐私，不写死在公开仓库里；
// 需要时从 state/meow-mirror-aliases.json 读（{ "group:xxx": "别名" }，该文件不入库）。
const KEY_NAMES = (() => {
  try { return JSON.parse(fs.readFileSync(new URL('../state/meow-mirror-aliases.json', import.meta.url), 'utf8')); }
  catch { return {}; }
})();

// 从正文抽中文片段做关键词（2-6 字，去停用词），最多 10 个
const STOP = new Set(['我们','你们','他们','什么','这个','那个','就是','不是','可以','现在','然后','因为','所以','但是','已经','一个','没有','自己','知道','觉得','这样','怎么','真的','时候','还是','如果','东西','事情','有点','其实','应该','可能','这些','那些','一下','一样','出来','起来']);
function keywordsOf(text, extra) {
  const out = [];
  const clean = String(text || '').replace(/\[CQ:[^\]]+\]/g, ' ').replace(/@\S+/g, ' ');
  for (const seg of clean.split(/[^\u4e00-\u9fa5A-Za-z0-9]+/)) {
    if (/^[A-Za-z][A-Za-z0-9_-]{1,}$/.test(seg)) { if (!STOP.has(seg.toLowerCase())) out.push(seg); continue; }
    if (!/^[\u4e00-\u9fa5]+$/.test(seg)) continue;
    for (let i = 0; i + 2 <= seg.length; i++) {
      const w = seg.slice(i, i + Math.min(4, seg.length - i));
      if (w.length >= 2 && !STOP.has(w) && !out.includes(w)) out.push(w);
    }
  }
  const all = [...extra.filter(Boolean), ...out];
  const uniq = [];
  for (const w of all) if (!uniq.includes(w)) uniq.push(w);
  return uniq.slice(0, 12);
}

function makeId(key, ts, text) {
  const h = createHash('sha256').update(key + '|' + ts + '|' + text).digest('hex').slice(0, 26);
  return Date.now().toString(36).padStart(9, '0') + '-' + h;
}

const LEVELS = new Set(['soul', 'user', 'project', 'fact', 'lesson', 'topic', 'rules']);

// project 用「全局」（meow-memory 的 GLOBAL_PROJECT_CANON）：只有全局条目，或 project 命中当前会话
// currentProject 的条目，才会被每轮的关键词命中注入捞出来；写死成某个项目名的话，
// 世界侧的会话（currentProject=dsh-world）永远看不到这些 QQ 记忆。
// [本地补丁 stopmirror] 2026-11-30：世界侧已分库，不再读主库，这条镜像是空转且污染主库。
// 想恢复同步把下面改成 true 即可（用户 2026-11-30 要求停掉）。
const MIRROR_ENABLED = false;

export function mirrorEvent({ key, sender, text, ts = Date.now(), importance = 2, level = 'fact', project = '全局' }) {
  if (!MIRROR_ENABLED) return { ok: false, reason: 'mirror-disabled' };
  // 去掉 CQ 码与纯占位符：这类「消息」进了记忆库只是噪音
  const body = String(text || '')
    .replace(/\[CQ:[^\]]*\]/g, ' ')
    .replace(/\[(图片|表情|视频|语音|文件|动画表情|链接|音乐|分享|聊天记录|回复)\]/g, ' ')
    // 控制字符、零宽与方向隔离符会污染记忆库，让 memory_search 整个返回非法 JSON
    .replace(/[\u0000-\u001f\u007f\u200b-\u200f\u2066-\u2069\ufeff]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  if (!body) return { ok: false, reason: 'empty-or-placeholder' };
  if (body.length < 6) return { ok: false, reason: 'too-short' };
  if (Number(importance) < 2) return { ok: false, reason: 'low-importance' };
  if (!fs.existsSync(DB)) return { ok: false, reason: 'no-meow-db' };
  const table = LEVELS.has(level) ? level : 'fact';
  const who = KEY_NAMES[key] || key;
  const d = new Date(Number(ts));
  const p = (n) => String(n).padStart(2, '0');
  const stamp = `${d.getMonth() + 1}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`;
  const content = `[QQ·${who}·${stamp}] ${sender ? sender + '：' : ''}${body}`.slice(0, 900);
  const id = makeId(key, ts, body);
  const kw = keywordsOf(body, [who, sender, 'QQ', key.split(':')[0]]);
  const now = Date.now();
  const db = new DatabaseSync(DB);
  try {
    db.exec('PRAGMA busy_timeout = 4000');
    // fact / topic / lesson / project / rules 有 project 列；soul / user 没有
    const WITH_PROJECT = new Set(['fact', 'topic', 'lesson', 'project', 'rules']);
    const hasProject = WITH_PROJECT.has(table);
    const cols = 'id,title,content,importance,keywords,status,source_session,hit_count,created_at,updated_at';
    const sql = hasProject
      ? `INSERT OR IGNORE INTO ${table} (${cols},project) VALUES (?,?,?,?,?,?,?,?,?,?,?)`
      : `INSERT OR IGNORE INTO ${table} (${cols}) VALUES (?,?,?,?,?,?,?,?,?,?)`;
    const args = [id, '', content, Number(importance) >= 3 ? 3 : 2, JSON.stringify(kw), 'active', 'qq-bridge', 0, now, now];
    if (hasProject) args.push(String(project || '全局'));
    const r = db.prepare(sql).run(...args);
    return { ok: true, changed: r.changes > 0, id, table, keywords: kw };
  } finally { db.close(); }
}

// CLI: node meow-mirror.mjs --key group:示例群号 --sender 示例名 --text "内容" [--importance 2] [--level fact]
if (process.argv[1] && process.argv[1].endsWith('meow-mirror.mjs')) {
  const a = process.argv.slice(2);
  const opt = { key: '', sender: '', text: '', importance: 2, level: 'fact', ts: Date.now() };
  for (let i = 0; i < a.length; i++) {
    if (a[i] === '--key') opt.key = a[++i];
    else if (a[i] === '--sender') opt.sender = a[++i];
    else if (a[i] === '--text') opt.text = a[++i];
    else if (a[i] === '--importance') opt.importance = Number(a[++i]) || 2;
    else if (a[i] === '--level') opt.level = a[++i];
    else if (a[i] === '--ts') opt.ts = Number(a[++i]) || Date.now();
  }
  console.log(JSON.stringify(mirrorEvent(opt)));
}
