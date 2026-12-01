// 本地文本文件解码（qq_read_local_file 用）。
// 背景：2026-11-02 她读一个 12.6MB 的中文老文件，整片乱码——源文件是 GBK 存的，按 UTF-8 解就是废字。
// 做法：先按 UTF-8 解；若替换字符 U+FFFD 过多（说明源文件多半不是 UTF-8），改用 GB18030（GBK 超集）再解一次，
// 解出来更干净就用它。解码用 Node 内置的 TextDecoder（官方构建带 full ICU，支持 gb18030），不依赖第三方包。
// 注意：本模块是 ESM，不要在这里用 require —— 之前就是 require('iconv-lite') 在 .mjs 里抛 ReferenceError，
// 被 try/catch 吞成「iconv-lite 不可用」，她那边看到的就是这句。

const SUSPECT_RATIO = 0.02;   // U+FFFD 占比超过这个值就认为不是 UTF-8
const SUSPECT_MIN = 4;        // 至少这么多个才算（避免超短文件的误判）
const ACCEPT_RATIO = 0.005;   // GB18030 解出来的乱码占比要低于这个才算「解干净了」

export function supportsEncoding(label) {
  try {
    new TextDecoder(label);
    return true;
  } catch {
    return false;
  }
}

function countSuspect(s) {
  let n = 0;
  for (const ch of s) if (ch === '\uFFFD') n++;
  return n;
}

export function decodeBuffer(buf, encoding = 'auto') {
  const mode = String(encoding || 'auto').toLowerCase();
  if (mode === 'utf-8' || mode === 'utf8') {
    return { text: buf.toString('utf8'), encoding: 'utf-8', note: null };
  }
  if (mode === 'gb18030' || mode === 'gbk' || mode === 'gb2312') {
    if (!supportsEncoding('gb18030')) {
      return { text: buf.toString('utf8'), encoding: 'utf-8', note: '这个 Node 没编进 GB18030，退回 UTF-8' };
    }
    const text = new TextDecoder('gb18030').decode(buf);
    const bad = countSuspect(text);
    return { text, encoding: 'gb18030', note: bad > 0 ? ('按 GB18030 解还有 ' + bad + ' 个解不出的字符') : null };
  }
  // auto
  const u8 = buf.toString('utf8');
  const suspect = countSuspect(u8);
  if (buf.length < 64 || suspect === 0) return { text: u8, encoding: 'utf-8', note: null };
  if (suspect <= Math.max(SUSPECT_MIN, Math.floor(buf.length * SUSPECT_RATIO))) {
    return { text: u8, encoding: 'utf-8', note: '有几个字符解不出（' + suspect + ' 个），可能混了别的编码' };
  }
  if (!supportsEncoding('gb18030')) {
    return { text: u8, encoding: 'utf-8(有乱码)', note: '这个 Node 没编进 GB18030，只能按 UTF-8 出' };
  }
  const alt = new TextDecoder('gb18030').decode(buf);
  const altSuspect = countSuspect(alt);
  if (altSuspect < suspect && altSuspect <= Math.max(SUSPECT_MIN, Math.floor(alt.length * ACCEPT_RATIO))) {
    return { text: alt, encoding: 'gb18030', note: 'UTF-8 有 ' + suspect + ' 个解不出的字符，改按 GB18030（GBK 超集）重解，正常' };
  }
  return { text: u8, encoding: 'utf-8(有乱码)', note: '既不是干净的 UTF-8 也不是干净的 GB18030，可能需要手动确认编码' };
}
