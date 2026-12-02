# 补丁：修复孤立代理项导致的请求体 JSON 解析失败

> 目标文件：`src/bridge.js`
> 适用范围：只需改这一个文件，无新增依赖、无配置变更、无需改动其他模块
> 日期：2026-12-02

---

## 一、问题现象

QQ 会话在部分模型通道上整轮对话卡死，报错：

```
Failed to parse the request body as JSON:
messages[N].content[0].text: unexpected end of hex escape at line 1 column X
(request_id: ...)
```

- 换模型（如从 deepseek-flash 换到 workbuddy）后恢复正常
- 报错的 `column X` 每次都固定不变
- 清理会话重复内容、压缩上下文都无效
- 同一通道下，更大的会话反而正常

## 二、根因

会话里存在**孤立代理项（lone surrogate）**——被截断的半个 emoji。

具体成因链：

1. QQ 群里有人发了带 emoji 的消息
2. 桥在拼接引用/状态文本时，对消息做了 `.slice(n)` 之类的截断
3. 截断点恰好落在一个 emoji 的**两个 UTF-16 码元中间**
4. 于是字符串里留下半个代理项（如 `U+D83D`），后面直接跟中文标点
5. `JSON.stringify` 把它序列化成残缺的 `\ud83d` 转义（缺配对的低位代理）
6. deepseek 通道解析请求体时，遇到 `\ud83d` 期待后续低位代理却读到别的字符 → 报 `unexpected end of hex escape`，整轮 400

实锤样本（2026-12-02，session-示例0001）：

```
@某群友 \ud83d；你上次发言 93 分钟前
        ^^^^^^ 孤立高位代理，后面直接跟中文分号
```

**对照实验**（证明与请求体大小无关）：

| 会话 | 请求体大小 | 孤立代理项 | deepseek-flash 表现 |
|---|---|---|---|
| session-示例0001 | 2.0 MB | 2 处 | 反复报错 17 轮 |
| session-示例0002 | 3.3 MB | 0 处 | 一直正常 |

结论：**不是请求体超限，是单个坏字符**。3.3 MB 的会话只要没有孤立代理项，同通道完全正常。

## 三、修复方案

在**投递入口**统一清洗，而不是逐个 `.slice()` 点打补丁。

**为什么选入口**：`bridge.js` 里有几十处 `.slice()` 都可能切断 emoji，逐个加保护既繁琐又容易漏；`deliverPromptNow` 是所有消息投递的必经点，在这里兜一次，无论哪个环节切坏的都能拦住。

## 四、代码改动

### 4.1 新增函数（放在 `deliverPromptNow` 之前）

找到这一行：

```js
  // 实际的 DSH prompt 投递（不再直接对外暴露，统一走 promptQueues 串行队列）。
  async function deliverPromptNow(key, promptText, opts = {}) {
```

在注释与函数之间插入：

```js
  /**
   * 把字符串里的孤立代理项（lone surrogate）替换成 U+FFFD。
   * 为什么需要：上游消息里 emoji 被任意 `.slice(n)` 切断时会留下半个代理项（如 \ud83d），
   * 这种字符串 JSON.stringify 后变成残缺的 \ud83d 转义，deepseek 等通道解析请求体时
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
        out += '\uFFFD';
        continue;
      }
      if (c >= 0xdc00 && c <= 0xdfff) { out += '\uFFFD'; continue; }
      out += s[i];
    }
    return out;
  }

```

### 4.2 在 `deliverPromptNow` 开头调用

找到：

```js
  async function deliverPromptNow(key, promptText, opts = {}) {
    if (!isSessionAllowedInCurrentMode(key)) throw new Error(`当前模式不允许会话 ${key}`);
```

改成：

```js
  async function deliverPromptNow(key, promptText, opts = {}) {
    // 统一清洗孤立代理项（见 stripLoneSurrogates 注释），防止半个 emoji 撑爆请求体。
    if (typeof promptText === 'string') promptText = stripLoneSurrogates(promptText);
    if (!isSessionAllowedInCurrentMode(key)) throw new Error(`当前模式不允许会话 ${key}`);
```

**要点**：清洗必须放在函数**最开头**，早于任何早退分支（`isSessionAllowedInCurrentMode`、`wakeBlocked` 等），否则某些路径会绕过清洗。

## 五、验证

### 5.1 语法检查

```bash
node --check src/bridge.js
```

### 5.2 函数单元测试

```js
function stripLoneSurrogates(input) {
  const s = String(input ?? '')
  let out = ''
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i)
    if (c >= 0xd800 && c <= 0xdbff) {
      const next = s.charCodeAt(i + 1)
      if (next >= 0xdc00 && next <= 0xdfff) { out += s[i] + s[i + 1]; i++; continue }
      out += '\uFFFD'
      continue
    }
    if (c >= 0xdc00 && c <= 0xdfff) { out += '\uFFFD'; continue }
    out += s[i]
  }
  return out
}

// 检查输出是否还有孤立代理项
function hasLone(s) {
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i)
    if (c >= 0xd800 && c <= 0xdbff) {
      const n = s.charCodeAt(i + 1)
      if (!(n >= 0xdc00 && n <= 0xdfff)) return true
      i++
    } else if (c >= 0xdc00 && c <= 0xdfff) return true
  }
  return false
}

const cases = [
  ['半个高位代理', '@某群友 \ud83d；你上次发言 93 分钟前'],
  ['完整emoji', '你好 \ud83d\ude00 世界'],
  ['半个低位代理', '测试 \ude00 结尾'],
  ['正常中文', '完全没有问题的中文'],
  ['emoji在末尾', '结尾是 \ud83d'],
]
for (const [name, input] of cases) {
  const out = stripLoneSurrogates(input)
  const ok = !hasLone(out) && (() => { try { JSON.stringify({ t: out }); return true } catch { return false } })()
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}`)
}
```

预期：5 条全部 PASS，完整 emoji 保持原样不被破坏。

### 5.3 重启桥后实测

重启桥接进程，然后在群里发一条带 emoji 的消息（或引用一条带 emoji 的消息），确认：

- 不再出现 `unexpected end of hex escape`
- 正常回复

## 六、存量会话修复（可选，但建议做）

补丁只防新数据，已经被写坏的会话仍需单独清理，否则那个会话继续报错。

判定方法：扫描会话里所有字符串，找 `charCodeAt` 落在 `0xD800–0xDBFF` 但后一个码元不在 `0xDC00–0xDFFF` 的字符。

修复步骤：

1. 备份原文件
2. 把所有孤立代理项替换成 `U+FFFD`
3. 按 DSH v4 契约逐行重新分帧（**每行一个独立 zstd 帧，第一帧恰好一行 header + `\n`**，绝不能整文件压成单帧）
4. 校验：帧数 = 记录数、seq 从 0 连续、第一帧只有一行、文件可解压

## 七、影响面

- 只改 `src/bridge.js` 一个文件
- 无新增依赖
- 无配置项变更
- 不改 DSH 本体
- 正常文本（含完整 emoji）不受影响，只在检测到孤立代理项时才替换

## 八、排查备忘

以后遇到 `unexpected end of hex escape`，按这个顺序查：

1. **先查孤立代理项**（本补丁的场景）——最高频
2. 查会话里有没有超长单条消息
3. 最后才怀疑请求体大小

不要一上来就归因"上下文太大"或"请求体超限"——已证明 3.3 MB 的干净会话走同通道完全正常。
