// 通用 MCP 冒烟：node scripts/smoke-tool.mjs <工具名> '<JSON参数>'
// 例：node scripts/smoke-tool.mjs music_listen '{"query":"万能青年旅店 秦皇岛","startSec":360}'
// 为什么要它：node --check 只查语法，ReferenceError / 403 / 路径缺失这些要到真调用才炸。
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
const tool = process.argv[2];
const args = JSON.parse(process.argv[3] || '{}');
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const child = spawn(process.execPath, [path.join(root, 'src/mcp-snowluma-safe.js')], { cwd: root, stdio: ['pipe', 'pipe', 'pipe'] });
let buf = ''; const lines = [];
child.stdout.on('data', (d) => { buf += d.toString(); let i; while ((i = buf.indexOf('\n')) >= 0) { const l = buf.slice(0, i).trim(); buf = buf.slice(i + 1); if (l) lines.push(l); } });
child.stderr.on('data', (d) => process.stderr.write('[srv] ' + d.toString().slice(0, 200)));
const send = (o) => child.stdin.write(JSON.stringify(o) + '\n');
const waitFor = async (id, ms) => { const t0 = Date.now(); while (Date.now() - t0 < ms) { const h = lines.find((l) => { try { return JSON.parse(l).id === id; } catch { return false; } }); if (h) return JSON.parse(h); await new Promise((r) => setTimeout(r, 200)); } return null; };
send({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'smoke', version: '0' } } });
if (!await waitFor(1, 20000)) { console.log('INIT TIMEOUT'); process.exit(1); }
child.stdin.write(JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' }) + '\n');
send({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: tool, arguments: args } });
const res = await waitFor(2, 150000);
child.kill();
if (!res) { console.log('TIMEOUT'); process.exit(1); }
const text = res.result?.content?.map((c) => c.text).filter(Boolean).join('\n') ?? JSON.stringify(res).slice(0, 500);
const imgs = (res.result?.content || []).filter((c) => c.type === 'image').length;
console.log('isError=', res.result?.isError === true, 'images=', imgs);
console.log(text.slice(0, 1600));
process.exit(res.result?.isError === true ? 2 : 0);