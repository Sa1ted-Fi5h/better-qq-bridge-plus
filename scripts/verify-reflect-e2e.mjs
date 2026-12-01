// 端到端验证：11-16 08:13 反思文本被安全拦截的治标兜底（隔离 harness，不连真实 QQ/DSH）
// 对照：带路径无内部标记 → 走审计发 ⚠️；实验：真实反思文本 → 审计前静默丢弃。
import assert from 'node:assert/strict';
import { busyHarness, SCALED, withWatchdog, seedStaleCollector, feedFrames } from './busy-watchdog-harness.mjs';

const PATH = 'E:\\DSH工作区\\qq-bridge-plus\\state\\agents\\.dsh-meow\\memory.db';
const PLAIN_PATH = '我在整理记忆，数据库在 ' + PATH + '，记一下路径。';
const REAL_REFLECT = '[meow-dream-group 3/3 项目总结]\n本组整理完成。原子记忆与 topic 已归档，库在 ' + PATH + '。';

let pass = 0, fail = 0;
async function check(name, fn) {
  try { await fn(); console.log('OK   ' + name); pass++; }
  catch (e) { console.error('FAIL ' + name + '\n     ' + (e?.message ?? e)); fail++; }
}
async function runTurn(text) {
  const h = await busyHarness({ config: withWatchdog(SCALED) });
  try {
    h.setMode('reserved2');
    const key = 'private:123';
    const sid = await h.ensureSession(key);
    seedStaleCollector(h, sid, 10, text);
    await feedFrames(h, [
      { type: 'session/event', sessionId: sid, event: { type: 'turn/end', data: { turn: 10, reason: { kind: 'completed' } } } },
    ], 350);
    return { log: h.readLog(), sent: h.calls.sent.slice() };
  } finally { await h.close(); }
}

await check('对照组：带路径无内部标记 → 走到审计并发出 ⚠️ 拦截提示', async () => {
  const { log, sent } = await runTurn(PLAIN_PATH);
  const warns = sent.filter((m) => String(m.text).includes('⚠️'));
  assert.ok(warns.length > 0, '对照组必须真的发出 ⚠️，否则夹具没走到审计分支；sent=' + JSON.stringify(sent));
  assert.match(log, /回复被安全策略拦截/);
});

await check('实验组：真实反思文本 → 审计前静默丢弃，不发任何 QQ 消息', async () => {
  const { log, sent } = await runTurn(REAL_REFLECT);
  assert.equal(sent.length, 0, '反思文本不得发出任何 QQ 消息（含 ⚠️）；sent=' + JSON.stringify(sent));
  assert.match(log, /内部反思文本，静默丢弃不转发/, '日志须记录静默丢弃');
  assert.doesNotMatch(log, /回复被安全策略拦截/, '不得走到审计分支');
});

console.log('\n结果：' + pass + ' 通过，' + fail + ' 失败');
if (fail) process.exitCode = 1;
