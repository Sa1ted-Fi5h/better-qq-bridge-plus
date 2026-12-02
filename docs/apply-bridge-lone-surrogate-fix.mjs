/**
 * 把 stripLoneSurrogates 补丁套到指定仓库的 src/bridge.js 上。
 *
 * 用法：
 *   node apply-bridge-lone-surrogate-fix.mjs --dry                预演（默认）
 *   node apply-bridge-lone-surrogate-fix.mjs --apply <仓库路径>    真正写入
 *   例：node apply-bridge-lone-surrogate-fix.mjs --apply <仓库根目录>
 *
 * 特点：幂等（已打过会跳过）、自动备份、带命中校验（锚点对不上就拒绝，不乱改）。
 */
import fs from 'node:fs'
import path from 'node:path'

const FN = `  /**
   * 把字符串里的孤立代理项（lone surrogate）替换成 U+FFFD。
   * 为什么需要：上游消息里 emoji 被任意 \`.slice(n)\` 切断时会留下半个代理项（如 \\ud83d），
   * 这种字符串 JSON.stringify 后变成残缺的 \\ud83d 转义，deepseek 等通道解析请求体时
   * 会报 "unexpected end of hex escape" 直接 400，整轮对话卡死。
   * 2026-12-02 实锤：session-示例0001 因 QQ 消息「@某群友 <半个emoji>；」卡了 17 轮。
   * 在投递入口统一兜一道，避免逐个 slice 点去打补丁（几十处，容易漏）。
   */
  function stripLoneSurrogates(input) {
    const s = String(input ?? '');
    let out = '';
    for (let i = 0; i < s.length; i++) {
      const c = s.charCodeAt(i);
      if (c >= 0xd800 && c <= 0xdbff) {
        const next = s.charCodeAt(i + 1);
        if (next >= 0xdc00 && next <= 0xdfff) { out += s[i] + s[i + 1]; i++; continue; }
        out += '\\uFFFD';
        continue;
      }
      if (c >= 0xdc00 && c <= 0xdfff) { out += '\\uFFFD'; continue; }
      out += s[i];
    }
    return out;
  }

`

const ANCHOR_HEAD = `  // 实际的 DSH prompt 投递（不再直接对外暴露，统一走 promptQueues 串行队列）。
  async function deliverPromptNow(key, promptText, opts = {}) {
    if (!isSessionAllowedInCurrentMode(key)) throw new Error(\`当前模式不允许会话 \${key}\`);`

const REPLACEMENT_HEAD = `  // 实际的 DSH prompt 投递（不再直接对外暴露，统一走 promptQueues 串行队列）。
${FN}  async function deliverPromptNow(key, promptText, opts = {}) {
    // 统一清洗孤立代理项（见 stripLoneSurrogates 注释），防止半个 emoji 撑爆请求体。
    if (typeof promptText === 'string') promptText = stripLoneSurrogates(promptText);
    if (!isSessionAllowedInCurrentMode(key)) throw new Error(\`当前模式不允许会话 \${key}\`);`

const args = process.argv.slice(2)
const apply = args.includes('--apply')
const repoArg = args.find(a => !a.startsWith('--'))
const repo = repoArg || 'E:\\DSH工作区\\qq-bridge-plus-repo'
const file = path.join(repo, 'src', 'bridge.js')

if (!fs.existsSync(file)) {
  console.error('找不到文件: ' + file)
  process.exit(1)
}

let src = fs.readFileSync(file, 'utf8')

if (src.includes('stripLoneSurrogates')) {
  console.log('已经打过补丁（检测到 stripLoneSurrogates），跳过。')
  process.exit(0)
}

const hits = src.split(ANCHOR_HEAD).length - 1
if (hits !== 1) {
  console.error(`锚点命中 ${hits} 次（期望 1 次），拒绝修改。请手工核对 deliverPromptNow 附近代码。`)
  process.exit(1)
}

const out = src.replace(ANCHOR_HEAD, REPLACEMENT_HEAD)

// 校验：替换后应恰好含 1 个函数定义 + 1 处调用
const fnCount = out.split('function stripLoneSurrogates').length - 1
const callCount = out.split('promptText = stripLoneSurrogates(promptText)').length - 1
if (fnCount !== 1 || callCount !== 1) {
  console.error(`校验失败：函数定义 ${fnCount} 处、调用 ${callCount} 处（期望各 1）。未写入。`)
  process.exit(1)
}

if (!apply) {
  console.log('预演通过：锚点命中 1 次，替换后校验正常。加 --apply 才会写入。')
  process.exit(0)
}

const bak = file + '.bak-lonesurrogate-' + new Date().toISOString().replace(/[:.]/g, '-')
fs.copyFileSync(file, bak)
fs.writeFileSync(file, out, 'utf8')
console.log('已写入: ' + file)
console.log('备份: ' + bak)
console.log('下一步：node --check src/bridge.js 然后重启桥接进程。')
