// MCP 冒烟测试：起一个真的 stdio server，走 initialize → tools/call，验证「不是只过了语法」。
// 用法：node scripts/smoke-music.mjs ["查询词"]
// 为什么需要它：node --check 只查语法，ReferenceError（如 musicCover / musicClock 未定义）
// 要到真正调用这条路径才炸；本脚本就是那条路径。
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, '..');
const query = process.argv[2] || '万能青年旅店 秦皇岛';

const child = spawn(process.execPath, [path.join(root, 'src/mcp-snowluma-safe.js')], {
  cwd: root, stdio: ['pipe', 'pipe', 'pipe'],
});
let buf = '';
const lines = [];
child.stdout.on('data', (d) => {
  buf += d.toString();
  let i;
  while ((i = buf.indexOf('\n')) >= 0) {
    const line = buf.slice(0, i).trim();
    buf = buf.slice(i + 1);
    if (line) lines.push(line);
  }
});
child.stderr.on('data', (d) => process.stderr.write('[server] ' + d.toString().slice(0, 300)));
const send = (obj) => child.stdin.write(JSON.stringify(obj) + '\n');
async function waitFor(id, ms) {
  const t0 = Date.now();
  while (Date.now() - t0 < ms) {
    const hit = lines.find((l) => { try { return JSON.parse(l).id === id; } catch { return false; } });
    if (hit) return JSON.parse(hit);
    await new Promise((r) => setTimeout(r, 200));
  }
  return null;
}
send({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'smoke', version: '0' } } });
const init = await waitFor(1, 20000);
if (!init) { console.log('INIT: TIMEOUT'); child.kill(); process.exit(1); }
console.log('INIT: ok', JSON.stringify(init.result?.serverInfo ?? {}));
child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
send({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'music_search', arguments: { query, limit: 3, lyricLines: 4, comments: 2 } } });
const res = await waitFor(2, 60000);
child.kill();
if (!res) { console.log('CALL: TIMEOUT'); process.exit(1); }
const text = res.result?.content?.map((c) => c.text).join('\n') ?? JSON.stringify(res);
const failed = res.result?.isError === true || /is not defined|ReferenceError/.test(text);
console.log('CALL isError=', res.result?.isError === true, failed ? 'FAIL' : 'PASS');
console.log(text.slice(0, 700));
process.exit(failed ? 1 : 0);
