#!/usr/bin/env node
// 额度/余额错误占位的识别、剔除与【系统提示·近期异常】注入（需求第 4~8 节验收用例）。
//
// 手法：与 test-notice-p1-integration.mjs 相同的真实桥接边界（busyHarness = 临时目录 +
// 假 DSH / 假 QQ，全部离线）；不连真实 QQ/DSH、不读线上配置。
import test from 'node:test';
import assert from 'node:assert/strict';
import { busyHarness, feedFrames, frameOf, waitFor, sleep } from './busy-watchdog-harness.mjs';
import { ERROR_NOTICE_TEXTS } from '../src/error-notice.js';

const KEY = 'private:123';
const QQ = 123;
const PROVIDER = 'fixture-p';
const MODEL = 'fixture-m';
const QUOTA_TEXT = ERROR_NOTICE_TEXTS.quota;
const BILLING_TEXT = ERROR_NOTICE_TEXTS.billing;
const EXCLUDE_TYPES = ['quota_exhausted', 'billing_exhausted'];

let SEQ = 0;
const frame = (sid, type, data) => frameOf(sid, { seq: (SEQ += 1), type, data });
const openTurn = (sid, turn) => [
  frame(sid, 'turn/start', { turn }),
  frame(sid, 'step/start', { turn, step: 1 }),
  frame(sid, 'model/selection', { turn, step: 1, provider: PROVIDER, model: MODEL, selection: { provider: PROVIDER, model: MODEL } }),
  frame(sid, 'request/header', { header: { config: { provider: PROVIDER, model: MODEL } } }),
];
const endError = (sid, failure, turn) => frame(sid, 'turn/end', { turn, reason: { kind: 'error', error: failure } });
const textsFor = (h) => h.calls.sent.filter((row) => row.kind === 'private' && Number(row.id) === QQ).map((row) => row.text);

const baseConfig = (extra = {}) => ({
  sendDelayMs: 0,
  dsh: { provider: PROVIDER, model: MODEL },
  allow: { private: [QQ], groups: [456] },
  socialV2: { proactive: { enabled: false }, ...extra },
});

async function harnessWith(extraSocial = {}) {
  const h = await busyHarness({ config: baseConfig(extraSocial) });
  h.setMode('reserved2');
  return h;
}

test('quota 耗尽：发 quota 固定文案，并写入带标记的原始事件与日志', async () => {
  const h = await harnessWith();
  try {
    const sid = await h.ensureSession(KEY);
    h.wakeConfigUpdatedKeys.add(KEY);
    const failure = { status: 402, code: 'ACCOUNT_QUOTA', message: 'Insufficient Balance' };
    await feedFrames(h, [...openTurn(sid, 1), endError(sid, failure, 1)], 60);
    assert.ok(await waitFor(() => textsFor(h).length >= 1, 4000, 25), `应发出提示，实际 ${JSON.stringify(h.calls.sent)}`);
    await sleep(150);
    // 分类：402 + ACCOUNT_QUOTA + Insufficient Balance → 余额不足（billing）
    assert.deepEqual(textsFor(h).slice(0, 1), [BILLING_TEXT]);
    const events = h.getMemoryStore().listEvents(KEY, { limit: 10, source: 'self' }).items;
    const placeholder = events.find((e) => Number(e.bridge_generated) === 1);
    assert.ok(placeholder, '原始事件应保留并被标记 bridge_generated');
    assert.equal(Number(placeholder.turn_failed), 1, '应标记 turn_failed');
    assert.equal(placeholder.error_type, 'billing_exhausted');
    assert.equal(placeholder.error_reason, '金额不足');
    assert.ok(/^notice-/.test(String(placeholder.message_id)), `message_id 应写入，实际 ${placeholder.message_id}`);
    const logText = h.readLog();
    assert.ok(logText.includes('type=billing_exhausted'), `日志应含失败原因与类型：${logText}`);
    assert.ok(logText.includes(`id=${placeholder.message_id}`), '日志应含消息 ID');
  } finally { await h.close(); }
});

test('过滤默认开启：桥生成的消息进不了记忆层，其他用户同文本照常保留', async () => {
  const h = await harnessWith();
  try {
    const flt = h.memoryPlaceholderFilter();
    assert.equal(flt.enabled, true, '过滤默认启用');
    assert.equal(JSON.stringify(flt.types), JSON.stringify(EXCLUDE_TYPES), 'errorTypes 仍默认 quota/billing（只决定异常提示挑哪些）');

    h.getMemoryStore().addEvent({ key: KEY, ts: 1000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', messageId: 'notice-a' });
    h.getMemoryStore().addEvent({ key: KEY, ts: 2000, kind: 'message', sender: '我', text: BILLING_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'billing_exhausted', messageId: 'notice-b' });
    h.getMemoryStore().addEvent({ key: KEY, ts: 3000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'other', messageId: 'notice-c' });
    h.getMemoryStore().addEvent({ key: KEY, ts: 3500, kind: 'message', sender: '我', text: '⚠️ 消息未被接受：busy', importance: 1, source: 'self', bridgeGenerated: true, turnFailed: false, errorType: null, messageId: 'notice-d' });
    h.getMemoryStore().addEvent({ key: KEY, ts: 4000, kind: 'message', sender: '别人', userId: '9', text: QUOTA_TEXT, importance: 3, source: 'qq', bridgeGenerated: false });
    h.getMemoryStore().addEvent({ key: KEY, ts: 5000, kind: 'message', sender: '我', text: '正常消息', importance: 1, source: 'self' });

    const selfRows = h.getMemoryStore().recentSelf(KEY, 10, { excludeTypes: flt.types });
    const ids = selfRows.map((r) => r.message_id).filter(Boolean);
    assert.ok(!ids.includes('notice-a'), 'quota 占位应被剔除');
    assert.ok(!ids.includes('notice-b'), 'billing 占位应被剔除');
    assert.ok(!ids.includes('notice-c'), 'other 类桥生成占位也应被剔除');
    assert.ok(!ids.includes('notice-d'), '桥发的系统提示（turn_failed=false）也应被剔除');
    assert.ok(selfRows.some((r) => r.text === '正常消息'), '正常消息应保留');
    // 被剔的仍留在原始记录里（按标记过滤，不删行）
    const raw = h.getMemoryStore().listEvents(KEY, { limit: 20, source: 'self' }).items.map((r) => r.message_id);
    assert.ok(raw.includes('notice-a') && raw.includes('notice-b'), '被剔除的记录仍保留在原始事件里');
    const important = h.getMemoryStore().recentImportant(KEY, { minImportance: 1, limit: 10, excludeTypes: flt.types });
    const otherUser = important.find((r) => r.source === 'qq');
    assert.ok(otherUser, '其他用户发送的同文本必须保留');
    assert.equal(otherUser.text, QUOTA_TEXT);
  } finally { await h.close(); }
});

test('sendToQQ 默认把桥自己的系统文案标成桥生成，智能体主动回复显式不标', async () => {
  const h = await harnessWith();
  try {
    await h.sendToQQ(KEY, '⚠️ 测试系统提示：非智能体主动说的');
    await h.sendToQQ(KEY, '智能体主动回复', { memoryMeta: { bridgeGenerated: false } });
    const rows = h.getMemoryStore().listEvents(KEY, { limit: 20, source: 'self' }).items;
    const sys = rows.find((r) => r.text === '⚠️ 测试系统提示：非智能体主动说的');
    const agent = rows.find((r) => r.text === '智能体主动回复');
    assert.ok(sys && Number(sys.bridge_generated) === 1, '默认调用应标 bridge_generated=1');
    assert.ok(agent && Number(agent.bridge_generated) === 0, '主动回复应标 bridge_generated=0');
    const flt = h.memoryPlaceholderFilter();
    const selfs = h.getMemoryStore().recentSelf(KEY, 10, { excludeTypes: flt.types });
    assert.ok(!selfs.some((r) => r.text === '⚠️ 测试系统提示：非智能体主动说的'), '系统提示应被过滤');
    assert.ok(selfs.some((r) => r.text === '智能体主动回复'), '主动回复应保留');
  } finally { await h.close(); }
});

test('errorTypes 只影响异常提示：只配 quota 时 billing 占位仍被过滤，但异常提示只挑 quota', async () => {
  const h = await harnessWith({ memory: { errorPlaceholderFilter: { errorTypes: ['quota_exhausted'] } } });
  try {
    const flt = h.memoryPlaceholderFilter();
    assert.equal(JSON.stringify(flt.types), JSON.stringify(['quota_exhausted']));
    const nowTs = Date.now();
    h.getMemoryStore().addEvent({ key: KEY, ts: nowTs - 600000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', messageId: 'n1' });
    h.getMemoryStore().addEvent({ key: KEY, ts: nowTs - 300000, kind: 'message', sender: '我', text: BILLING_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'billing_exhausted', messageId: 'n2' });
    const rows = h.getMemoryStore().recentSelf(KEY, 10, { excludeTypes: flt.types });
    assert.ok(!rows.some((r) => r.message_id === 'n2'), 'billing 属桥生成，仍应被过滤');
    assert.ok(!rows.some((r) => r.message_id === 'n1'), '列入的 quota 占位应剔除');
    const notice = h.buildAnomalyNoticeLine(KEY);
    assert.ok(notice.includes('n1') && !notice.includes('n2'), `异常提示只挑配置的类型：${notice}`);
  } finally { await h.close(); }
});

test('过滤关掉时占位仍留在记忆层', async () => {
  const h = await harnessWith({ memory: { errorPlaceholderFilter: { enabled: false } } });
  try {
    const flt = h.memoryPlaceholderFilter();
    assert.equal(flt.enabled, false);
    h.getMemoryStore().addEvent({ key: KEY, ts: 1000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', messageId: 'n1' });
    const rows = h.getMemoryStore().recentSelf(KEY, 10, { excludeTypes: [] });
    assert.ok(rows.some((r) => r.message_id === 'n1'), '关闭过滤时占位应保留');
  } finally { await h.close(); }
});

test('滚动摘要跳过占位：只含正常消息的摘要才成段', async () => {
  const h = await harnessWith();
  try {
    const old = Date.now() - 3_600_000;
    h.getMemoryStore().addEvent({ key: KEY, ts: old, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', messageId: 'n1' });
    h.getMemoryStore().addEvent({ key: KEY, ts: old + 1000, kind: 'message', sender: '别人', userId: '9', text: '在吗', importance: 1, source: 'qq' });
    h.getMemoryStore().addEvent({ key: KEY, ts: old + 2000, kind: 'message', sender: '我', text: '在的', importance: 1, source: 'self' });
    h.maybeRollSummaries();
    const sums = h.getMemoryStore().recentSummaries(KEY, 5).map((s) => s.text);
    assert.ok(sums.length >= 1, '应生成中期摘要');
    for (const s of sums) assert.ok(!s.includes(QUOTA_TEXT), `中期摘要不得包含失败占位：${s}`);
    assert.ok(sums.some((s) => s.includes('在吗')), '正常消息应进入摘要');
  } finally { await h.close(); }
});

test('【系统提示·近期异常】：含时间/原因/曾发文案/已剔除，连续唤醒去重', async () => {
  const h = await harnessWith();
  try {
    h.getMemoryStore().addEvent({ key: KEY, ts: Date.now() - 600000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', errorReason: 'API 额度用完', messageId: 'notice-x' });
    h.getMemoryStore().addEvent({ key: KEY, ts: Date.now() - 300000, kind: 'message', sender: '我', text: BILLING_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'billing_exhausted', errorReason: '金额不足', messageId: 'notice-y' });
    const first = h.buildMemoryLayersLine(KEY);
    assert.ok(first.includes('【系统提示·近期异常】'), `应注入异常提示：${first}`);
    assert.ok(first.includes('金额不足'), '默认 N=1：应含最近一条的失败原因');
    assert.ok(first.includes(BILLING_TEXT), '应含曾发送的错误文案');
    assert.ok(first.includes('已从你的中期记忆中剔除'), '应说明已剔除');
    assert.ok(first.includes('notice-y'), '应含最近一条的消息 ID');
    assert.ok(!first.includes(QUOTA_TEXT), 'N=1 时不列出更早那条的文案');
    const second = h.buildMemoryLayersLine(KEY);
    assert.ok(!second.includes('【系统提示·近期异常】'), '同一失败窗口内应去重，不重复注入');
    // 同一 key 的异常提示不应进入中期记忆池（summaries）也不发 QQ
    assert.equal(h.calls.sent.length, 0, '异常提示不得发到 QQ');
  } finally { await h.close(); }
});

test('N 可配置：N=2 时合并最近两条', async () => {
  const h = await harnessWith({ memory: { anomalyNoticeCount: 2 } });
  try {
    h.getMemoryStore().addEvent({ key: KEY, ts: Date.now() - 500000, kind: 'message', sender: '我', text: QUOTA_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'quota_exhausted', messageId: 'n-old' });
    h.getMemoryStore().addEvent({ key: KEY, ts: Date.now() - 200000, kind: 'message', sender: '我', text: BILLING_TEXT, importance: 1, source: 'self', bridgeGenerated: true, turnFailed: true, errorType: 'billing_exhausted', messageId: 'n-new' });
    const line = h.buildMemoryLayersLine(KEY);
    assert.ok(line.includes('n-old') && line.includes('n-new'), `N=2 应合并两条：${line}`);
  } finally { await h.close(); }
});
