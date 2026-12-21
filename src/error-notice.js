// 上游模型错误 → 群里的人话提示 + 冷却门控。
//
// 事故背景：529 overloaded_error 时桥接把原始 JSON（含 request_id、type":"error"）
// 连发三条到群里，机器人被管理员禁言 12 小时，而 state/bridge.log 里一条记录都没有。
// 这里只产出**固定文案**：分类结果绝不回显原文，原文由调用方单独写日志。
//
// 纯函数 + 可注入时钟，便于单测；本模块不做任何 IO、不读配置。

export const ERROR_NOTICE_COOLDOWN_MS = 300_000;

// 明确 429 先区分额度耗尽与限流；其余沿用 busy → quota → auth → other。
const BUSY_RE = /(?<!\d)529(?!\d)|overloaded|负载较高|集群/i;
const AUTH_RE = /(?<!\d)(?:401|403)(?!\d)|unauthorized|鉴权/i;
// 只把明确状态前缀或限流措辞认作429，避免把 request_id=429 当成状态。
const RATE_RE = /^\s*(?:\[[a-z0-9 _.-]{1,60}\]\s*)?(?:HTTP(?:\/\d+(?:\.\d+)?)?\s+)?429(?=\s|$|[:{])|\btoo many requests\b|\brate[\s_-]?limit(?:ed|_exceeded)?\b/i;
const LABELED_429_RE = /\[\s*429\s*\]|\b(?:[a-z]*error\s*:|http\s+status|status(?:\s*code)?|statusCode)\s*[:=]?\s*429\b/i;

// ── 额度/余额耗尽判定 ────────────────────────────────────────────────────
// 只读错误包装里允许的结构字段（code / type / status），不扫 request / body / prompt；
// 401/403/503/529 直接否决，429 只有命中下面的枚举才算耗尽（否则仍是限流）。
const REJECT_STATUSES = new Set([401, 403, 503, 529]);
const POSITIVE_CODES = new Map([
  ['insufficient_quota', 'quota'],
  ['quota_exceeded', 'quota'],
  ['usage_limit_exceeded', 'quota'],
  ['coding_plan_exhausted', 'quota'],
  ['insufficient_balance', 'billing'],
  ['credit_balance_too_low', 'billing'],
  ['billing_hard_limit_reached', 'billing']
]);
// 明确是限流/权限的结构化码：即使文本里提到 quota，也不当耗尽。
const NEGATIVE_CODES = /^(?:rate_limit(?:_error|_exceeded)?|too_many_requests|insufficient_permissions)$/;

const QUOTA_TEXT = [
  / insufficient (?:quota|usage) /,
  / quota (?:has been |is |was )?exhausted /,
  / (?:quota|credits?|balance) (?:has been |is |was |have been |are )?(?:exceeded|exhausted|depleted|used up) /,
  / exceeded (?:your |the |its |my |our )?(?:current |monthly |daily |weekly |annual )?(?:quota|balance|credits?) /,
  / (?:no|zero) (?:remaining |available )?(?:quota|credits?|balance) (?:left|remaining) /
];
const BALANCE_TEXT = [
  / insufficient (?:balance|credits?|funds) /,
  / (?:credit |account |wallet )?balance (?:is |has been |was )?(?:too low|insufficient|negative|zero|depleted|exhausted|empty) /,
  / (?:out of|ran out of) (?:remaining |available )?(?:quota|credits?|balance|funds) /,
  / (?:credits?|balance) (?:has been |is |was |have been |are )?(?:exceeded|exhausted|depleted|used up) /,
  / exceeded (?:your |the |its |my |our )?(?:current |monthly |daily |weekly |annual )?(?:balance|credits?) /,
  / billing hard (?:limit|cap) (?:has been |is |was )?(?:reached|exceeded) /
];
const USAGE_TEXT = [
  / usage limit (?:has been |is |was )?(?:reached|exceeded|hit|exhausted|used up) /,
  / (?:reached|exceeded|hit) (?:your |the |its )?(?:monthly |daily |weekly |annual |current )?(?:usage|quota) limit /,
  / coding plan (?:has been |is |was )?(?:exhausted|used up) /,
  / (?:monthly|daily|weekly|annual) (?:usage )?(?:limit|quota) (?:has been |is |was )?(?:reached|exceeded|exhausted) /,
  / quota (?:has been |is |was )?exhausted /
];
// 分钟/秒/小时级限流与泛化限流不算余额耗尽。
const RATE_TEXT = [
  / per (?:second|minute|hour) /,
  / (?:this|current|one) (?:second|minute|hour) /,
  / rate limit /,
  / rate limited /,
  / too many requests /,
  / requests per /,
  / rpm /,
  / qps /,
  / throttl/
];
const ZH_FORWARD_TEXT = /(?:余额|额度|配额|用量|使用量|调用量)[^，。；;！!？?\s]{0,6}(?:不足|耗尽|用尽|用完|用光|见底|为零|为0|已达上限|已达到上限|达到上限|超出上限|超过上限|超限|超出限制|超过限制)/;
const ZH_OVER_LIMIT_TEXT = /(?:超出|超过|达到|已达|已超)(?:本月|当月|每日|每周|当前|可用|剩余)?(?:额度|配额|用量|使用量)(?:上限|限制|限额)/;
const ZH_RATE_TEXT = /每分钟|每秒|每小时|频率|限流|限频|请求过快/;
const ZH_BALANCE_SUBJECT = /余额/;

function safeGet(target, key) {
  try {
    if (target === null || target === undefined) return undefined;
    const kind = typeof target;
    return kind === 'object' || kind === 'function' ? target[key] : undefined;
  } catch { return undefined; }
}

function rejectStatus(value) {
  if (typeof value === 'number') return REJECT_STATUSES.has(value);
  if (typeof value !== 'string') return false;
  const t = value.trim();
  return /^\d{3}$/.test(t) && REJECT_STATUSES.has(Number(t));
}

// 收集「可用证据」：允许的结构化 code 与文本；遇到否决状态就直接判非耗尽。
function collectEvidence(failure, depth, acc) {
  if (depth > 5 || acc.rejected) return;
  if (failure === null || failure === undefined) return;
  const kind = typeof failure;
  if (kind === 'string' || kind === 'number' || kind === 'bigint') {
    const text = String(failure).trim();
    if (!text) return;
    const start = text.indexOf('{');
    const array = text.indexOf('[');
    const at = start < 0 ? array : array < 0 ? start : Math.min(start, array);
    if (at < 0) { if (acc.texts.length < 24) acc.texts.push(text); return; }
    const probe = text.slice(0, at);
    if (rejectStatus(probe)) { acc.rejected = true; return; }
    if (probe.trim() && acc.texts.length < 24) acc.texts.push(probe);
    if (text.length - at > 8192) return;
    let parsed;
    try { parsed = JSON.parse(text.slice(at)); } catch { return; }
    collectEvidence(parsed, depth + 1, acc);
    return;
  }
  if (kind !== 'object' && kind !== 'function') return;
  if (acc.seen.has(failure)) return;
  acc.seen.add(failure);
  if (Array.isArray(failure)) {
    for (const entry of failure.slice(0, 8)) collectEvidence(entry, depth + 1, acc);
    return;
  }
  if (rejectStatus(safeGet(failure, 'status')) || rejectStatus(safeGet(failure, 'statusCode'))) {
    acc.rejected = true;
    return;
  }
  for (const field of ['code', 'type']) {
    const raw = safeGet(failure, field);
    if (typeof raw === 'string' || typeof raw === 'number') {
      const s = String(raw).trim().toLowerCase();
      if (s && s.length <= 120 && acc.codes.length < 16) acc.codes.push(s);
    }
  }
  for (const field of ['error', 'message', 'cause']) {
    collectEvidence(safeGet(failure, field), depth + 1, acc);
  }
}

function normalizeEnglish(raw) {
  const text = raw.toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
  return text.length === 0 ? '' : ' ' + text + ' ';
}

function classifyQuotaText(raw) {
  const value = String(raw || '');
  if (ZH_RATE_TEXT.test(value)) return null;
  const zh = ZH_FORWARD_TEXT.exec(value) || ZH_OVER_LIMIT_TEXT.exec(value);
  if (zh !== null) return ZH_BALANCE_SUBJECT.test(zh[0]) ? 'billing' : 'quota';
  const text = normalizeEnglish(value);
  if (!text) return null;
  if (RATE_TEXT.some((p) => p.test(text))) return null;
  if (QUOTA_TEXT.some((p) => p.test(text))) return 'quota';
  if (BALANCE_TEXT.some((p) => p.test(text))) return 'billing';
  if (USAGE_TEXT.some((p) => p.test(text))) return 'quota';
  return null;
}

// 返回 'quota' | 'billing' | null：只有明确的结构化码或文本才算耗尽。
export function classifyQuotaFailure(failure) {
  try {
    const acc = { rejected: false, codes: [], texts: [], seen: new Set() };
    collectEvidence(failure, 0, acc);
    if (acc.rejected) return null;
    for (const code of acc.codes) {
      if (NEGATIVE_CODES.test(code)) return null;
      const hit = POSITIVE_CODES.get(code);
      if (hit) return hit;
    }
    for (const text of acc.texts) {
      const hit = classifyQuotaText(text);
      if (hit) return hit;
    }
    return null;
  } catch { return null; }
}

function failureStatus(failure, depth = 0) {
  if (depth > 4 || !failure) return null;
  try {
    if (typeof failure === 'string') {
      const value = failure.trim().replace(/^\[[a-z0-9 _.-]{1,60}\]\s*/i, '');
      const object = value.indexOf('{'), array = value.indexOf('[');
      const start = object < 0 ? array : array < 0 ? object : Math.min(object, array);
      if (value.length <= 8192 && start >= 0) return failureStatus(JSON.parse(value.slice(start)), depth + 1);
      return null;
    }
    if (typeof failure !== 'object') return null;
    if (Array.isArray(failure)) {
      for (const entry of failure.slice(0, 8)) {
        const status = failureStatus(entry, depth + 1);
        if (status !== null) return status;
      }
      return null;
    }
    const raw = failure.status ?? failure.statusCode;
    if (typeof raw === 'number' && Number.isInteger(raw)) return raw;
    if (typeof raw === 'string' && /^\d{3}$/.test(raw.trim())) return Number(raw.trim());
    // 仅沿允许的错误包装取状态，忽略request/headers/body/prompt。
    for (const field of ['error', 'cause', 'message']) {
      const status = failureStatus(failure[field], depth + 1);
      if (status !== null) return status;
    }
  } catch { return null; }
  return null;
}

// 固定文案：QQ 侧只允许出现这里面的字符串。
export const ERROR_NOTICE_TEXTS = Object.freeze({
  busy: '⚠️ 模型服务这会儿有点挤，我过一会儿再试。',
  quota: '⚠️ 额度用完了，换个模型或者等一会儿。额度空空，AI 饿饿，该投喂一点额度了。',
  billing: '⚠️ 账户余额不足了，得充点钱或者换个模型。当前状态：智商在线，余额离线。',
  auth: '⚠️ 模型鉴权出问题了，需要检查配置。',
  rate: '请求过于频繁，请稍后再试',
  other: '⚠️ 处理出错了，细节记在日志里。'
});

// 失败点说明：仍然只产出**固定短句**，绝不回显原文、模型名或路径。
// 目的：让会话那边看得出「卡在哪一步」，而不是只有一句「细节记在日志里」。
const DETAIL_RULES = [
  { match: /has no configured model|UNKNOWN_MODEL/i, text: '配置里没有这个名字的模型' },
  { match: /context[_\s-]?length|context window|maximum context|token limit/i, text: '这一轮内容超出上下文上限' },
  { match: /timed?\s?out|ETIMEDOUT|timeout/i, text: '上游太久没回话' },
  { match: /ECONNRESET|ECONNREFUSED|ENOTFOUND|EAI_AGAIN|socket hang up|fetch failed|network error/i, text: '卡在连上游服务这一步' },
  { match: /tool[_\s-]?call|工具调用|function call/i, text: '工具那一步没走通' }
];
// 只认上游自带的 code=大写下划线常量，且跳过泛型码（它们说明不了位置）。
const ERROR_CODE_RE = /\bcode=([A-Z][A-Z0-9_]{2,40})\b/;
const GENERIC_CODES = new Set(['SERVER', 'UNKNOWN', 'ERROR', 'INTERNAL', 'FAILED']);

export function describeAgentError(rawText, kind) {
  const value = typeof rawText === 'string' ? rawText : String(rawText ?? '');
  for (const rule of DETAIL_RULES) {
    if (rule.match.test(value)) return rule.text;
  }
  const code = ERROR_CODE_RE.exec(value)?.[1];
  if (code && !GENERIC_CODES.has(code)) return `错误码 ${code}`;
  return '';
}

// 把上游错误文本归类成人话。返回值里的 text 永远来自 ERROR_NOTICE_TEXTS，
// 因此调用方即使把 text 直接发到 QQ，也不可能带出原始 JSON / request_id。
// detail 同样是固定短句，可选附加在 text 之后，用来说明卡在哪一步。
export function classifyAgentError(rawText, failure) {
  const value = typeof rawText === 'string' ? rawText : String(rawText ?? '');
  const status = failureStatus(failure ?? rawText);
  if (status === 429 || (status === null && (RATE_RE.test(value) || LABELED_429_RE.test(value)))) {
    // 429 本身不证明额度耗尽：只有严格分类器命中才算，否则仍是限流。
    const quotaKind = classifyQuotaFailure(failure ?? value);
    if (quotaKind) return { kind: quotaKind, text: ERROR_NOTICE_TEXTS[quotaKind], detail: '' };
    return { kind: 'rate', text: ERROR_NOTICE_TEXTS.rate, detail: '' };
  }
  const quotaKind = classifyQuotaFailure(failure ?? value);
  if (quotaKind) return { kind: quotaKind, text: ERROR_NOTICE_TEXTS[quotaKind], detail: '' };
  const kind = BUSY_RE.test(value) ? 'busy'
    : AUTH_RE.test(value) ? 'auth'
      : 'other';
  return { kind, text: ERROR_NOTICE_TEXTS[kind], detail: describeAgentError(value, kind) };
}

// 限流去重：同一 key + 同一 kind 在 cooldownMs 内只放行一次，
// 不同 kind / 不同 key 各自独立计时。now 注入成返回毫秒时间戳的函数，测试可拨表。
export function createErrorNoticeGate({ now = Date.now, cooldownMs = ERROR_NOTICE_COOLDOWN_MS } = {}) {
  if (typeof now !== 'function') throw new TypeError('createErrorNoticeGate：now 必须是函数');
  const lastSentAt = new Map(); // key → Map(kind → 上次发送时刻)
  return {
    shouldSend(key, kind) {
      const at = now();
      const bucket = String(key ?? '');
      let byKind = lastSentAt.get(bucket);
      if (!byKind) {
        byKind = new Map();
        lastSentAt.set(bucket, byKind);
      }
      const last = byKind.get(kind);
      if (last !== undefined && at - last < cooldownMs) return false;
      byKind.set(kind, at);
      return true;
    }
  };
}

// 桥接进程内共享的实例：冷却状态必须跨回合累积，否则每次报错都会重新计数。
export const defaultErrorNoticeGate = createErrorNoticeGate();
