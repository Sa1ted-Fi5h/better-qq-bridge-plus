// 控制台里粘贴进来的目录/文件路径的清洗。
//
// 为什么需要：管理员从资源管理器「复制文件地址」或在聊天里贴路径时，常常带着一层引号
// （`"E:\书\小说"`、`"E:\书\小说\"`，甚至 Windows 的 `"E:\书\小说\"` 反斜杠转义写法）。
// 旧实现直接把这段原样 path.resolve()，于是相对路径被拼到桥的工作目录上，报出一个
// 看起来莫名其妙的路径：`<项目目录>\"<工作区目录>\机器人的自我认知\"`。
// 这里统一剥掉成对的引号与末尾多余的路径分隔符，让用户看到的是"加了/没加"，
// 而不是自己翻译一遍自己粘错了什么。
const QUOTE_PAIRS = [
  ['"', '"'],
  ["'", "'"],
  ['“', '”'],
  ['‘', '’'],
  ['「', '」'],
];

/**
 * 清洗一条用户输入的路径。
 * @param {unknown} raw 原始输入
 * @returns {{ value: string, changed: boolean }} 清洗结果与"是否发生过改动"
 */
export function cleanPathInput(raw) {
  const original = String(raw ?? '').trim();
  let s = original;
  // 反复剥：有些粘贴会带两层（引号里再包一层引号）。
  for (let guard = 0; guard < 3; guard += 1) {
    let hit = false;
    for (const [a, b] of QUOTE_PAIRS) {
      if (s.length >= 2 && s.startsWith(a) && s.endsWith(b)) {
        s = s.slice(1, -1).trim();
        hit = true;
      }
    }
    if (!hit) break;
  }
  // 末尾多余的 \ 或 / 去掉，但盘符根（C:\、D:/）要保留。
  if (!/^[A-Za-z]:[\\/]$/.test(s)) s = s.replace(/[\\/]+$/, '');
  return { value: s, changed: s !== original };
}

/** 是不是一个绝对路径（Windows 盘符形式或 UNC）。 */
export function isAbsolutePath(p) {
  const s = String(p ?? '');
  return /^[A-Za-z]:[\\/]/.test(s) || s.startsWith('\\\\');
}
