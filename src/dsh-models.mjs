// 从 DSH 的 profile 配置里读一个 LLM provider 的 baseURL / API Key / 图像模型。
//
// 为什么要有这个文件：AI 绘画原来把服务地址、模型名、Key 全部抄在 config.json 的
// socialV2.draw 里，换一次服务商就要手改三处。DSH 自己已经把 provider（例如 agnes）
// 配在 profiles/<profile>/cordis.patch.yml 的 llm-pi-ai 条目里，Key 放在
// .credentials.yaml 的 refs 段——这里只做只读解析，绘画功能直接复用那份配置。
//
// 只读：本文件不写 DSH 的任何一个文件。解析失败返回 { ok: false, error }，由调用方
// 回落到 config.json 里手填的值，不允许抛异常把绘画整条链路带崩。
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import yaml from 'js-yaml';

export const DSH_HOME = process.env.DSH_HOME || path.join(os.homedir(), '.dsh');

function readYaml(file) {
  try {
    const text = fs.readFileSync(file, 'utf8');
    return yaml.load(text);
  } catch {
    return null;
  }
}

// ── dsh-image-gen 插件（设置 → 插件里的生图面板）─────────────────────────
// 它和 llm-pi-ai 的 providers 不是同一套：条目 id 是 image-gen，provider='openai-compat'
// 时才是一条可调的 OpenAI 兼容出图通道。默认渠道用扁平字段（openaiCompatBaseURL /
// openaiCompatModel），额外渠道写在 openaiCompatChannels 里、由 openaiCompatActiveChannel
// 指定。Key 的 ref 名由插件自己算：默认渠道固定 DSH_IMAGE_GEN_OPENAI_COMPAT_KEY，
// 其它渠道是它 + 大写渠道 id（非字母数字换成下划线）。本段全部只读。
export const IMAGE_GEN_PROVIDER_ID = 'image-gen';
const IMAGE_GEN_PROVIDER_IDS = new Set(['image-gen', 'dsh-image-gen', 'imagegen']);
export const IMAGE_GEN_KEY_ENV = 'DSH_IMAGE_GEN_OPENAI_COMPAT_KEY';

function readImageGenEntry(profile) {
  const baseDir = path.join(DSH_HOME, 'profiles', profile);
  for (const file of [path.join(baseDir, 'cordis.patch.yml'), path.join(baseDir, 'cordis.yml')]) {
    const doc = readYaml(file);
    if (!Array.isArray(doc)) continue;
    for (const entry of doc) {
      if (!entry || typeof entry !== 'object') continue;
      if (entry.id === IMAGE_GEN_PROVIDER_ID || entry.name === 'dsh-image-gen') {
        return { config: entry.config && typeof entry.config === 'object' ? entry.config : {}, sourceFile: file };
      }
    }
  }
  return null;
}

function imageGenKeyRef(channelId) {
  const id = String(channelId || '').trim();
  if (!id || id === 'default') return IMAGE_GEN_KEY_ENV;
  return IMAGE_GEN_KEY_ENV + '_' + id.replace(/[^A-Za-z0-9]/g, '_').toUpperCase();
}

function readDshImageGenProvider({ profile = 'desktop', kind = 'image' } = {}) {
  const empty = { ok: false, provider: IMAGE_GEN_PROVIDER_ID, baseUrl: '', apiKey: '', apiKeyEnv: '', model: '', models: [], sourceFile: '', error: '' };
  if (kind === 'video') return { ...empty, error: 'dsh-image-gen 只出图，没有视频模型' };
  const found = readImageGenEntry(profile);
  if (!found) return { ...empty, error: 'DSH 配置里没找到 image-gen 条目（先装 dsh-image-gen 插件）' };
  const cfg = found.config;
  const current = String(cfg.provider || '').trim();
  if (current !== 'openai-compat') {
    return { ...empty, sourceFile: found.sourceFile, error: 'image-gen 当前 provider 是 ' + (current || '（未设置）') + '，只有 openai-compat 渠道能从桥接调用' };
  }
  const legacy = {
    id: 'default',
    baseURL: String(cfg.openaiCompatBaseURL || ''),
    model: String(cfg.openaiCompatModel || ''),
    models: Array.isArray(cfg.openaiCompatModels) ? cfg.openaiCompatModels : []
  };
  const channels = [legacy];
  for (const ch of Array.isArray(cfg.openaiCompatChannels) ? cfg.openaiCompatChannels : []) {
    if (!ch || typeof ch !== 'object') continue;
    channels.push({
      id: String(ch.id || ''),
      baseURL: String(ch.baseURL || ''),
      model: String(ch.model || ''),
      models: Array.isArray(ch.models) ? ch.models : []
    });
  }
  const activeId = String(cfg.openaiCompatActiveChannel || '').trim() || 'default';
  const active = channels.find((c) => c.id === activeId) || legacy;
  const baseUrl = active.baseURL.trim().replace(/\/+$/, '');
  const model = active.model.trim();
  const modelIds = Array.from(new Set([...(active.models || []).map((m) => String(m || '').trim()), model].filter(Boolean)));
  const modelChoices = modelIds.map((id) => ({ id, name: id }));
  const apiKeyEnv = imageGenKeyRef(active.id);
  const cred = readYaml(path.join(DSH_HOME, '.credentials.yaml'));
  const rawKey = cred?.refs?.[apiKeyEnv];
  const apiKey = typeof rawKey === 'string' ? rawKey.trim() : '';
  const error = !baseUrl
    ? 'image-gen 渠道缺 baseURL'
    : (!model ? 'image-gen 渠道缺模型名' : (!apiKey ? '凭据里没有 ' + apiKeyEnv : ''));
  return {
    ok: !!baseUrl && !!model,
    provider: IMAGE_GEN_PROVIDER_ID,
    baseUrl,
    apiKey,
    apiKeyEnv,
    model,
    models: modelChoices,
    sourceFile: found.sourceFile,
    error
  };
}

/**
 * 读取某个 provider 的运行时配置。
 * @param {{ providerId?: string, profile?: string, kind?: 'image'|'video' }} opts
 * @returns {{ ok: boolean, provider: string, baseUrl: string, apiKey: string,
 *   apiKeyEnv: string, model: string, models: Array<{id:string,name:string}>,
 *   sourceFile: string, error: string }}
 */
export function readDshProvider({ providerId = 'agnes', profile = 'desktop', kind = 'image', model: wantedModel = '' } = {}) {
  // dsh-image-gen 是另一套配置（见上面那段），先分流。
  if (IMAGE_GEN_PROVIDER_IDS.has(String(providerId || '').trim())) {
    return readDshImageGenProvider({ profile, kind });
  }
  const baseDir = path.join(DSH_HOME, 'profiles', profile);
  const candidates = [path.join(baseDir, 'cordis.patch.yml'), path.join(baseDir, 'cordis.yml')];
  let providers = null;
  let sourceFile = '';
  for (const file of candidates) {
    const doc = readYaml(file);
    if (!Array.isArray(doc)) continue;
    for (const entry of doc) {
      const p = entry?.config?.providers;
      if (p && typeof p === 'object' && p[providerId]) { providers = p; sourceFile = file; break; }
    }
    if (providers) break;
  }
  if (!providers) {
    return { ok: false, provider: providerId, baseUrl: '', apiKey: '', apiKeyEnv: '', model: '', models: [], sourceFile: '', error: `DSH 配置里没找到 provider：${providerId}` };
  }
  const p = providers[providerId] || {};
  const baseUrl = String(p.baseURL || p.baseUrl || '').trim().replace(/\/+$/, '');
  const apiKeyEnv = String(p.apiKeyEnv || '').trim();
  const models = Array.isArray(p.models)
    ? p.models.map((m) => ({ id: String(m?.id || '').trim(), name: String(m?.name || m?.id || '').trim() })).filter((m) => m.id)
    : [];
  // 模型挑选：provider 里同时有对话模型、图像模型、视频模型（agnes-2.5-flash / agnes-image-2.5-flash /
  // agnes-video-2.5），生图必须挑名字里带 image 的、生视频挑带 video 的，挑错接口会 400。
  // kind='chat' 是给「拿通用对话模型看图」这种场合用的：agnes 这类 provider 里
  // 名字带 image 的是生图接口，喂给 chat/completions 会 400，必须排除掉。
  const want = kind === 'video' ? /video/i : (kind === 'chat' ? null : /image/i);
  let modelChoices = want
    ? models.filter((m) => want.test(m.id))
    : models.filter((m) => !/(image|video)/i.test(m.id));
  // 显式指定了模型名且 provider 里确实有，就用它——视觉识别要挑具体模型，不能靠猜第一个。
  const explicit = String(wantedModel || '').trim();
  if (explicit) {
    const hit = models.find((m) => m.id === explicit);
    if (hit) modelChoices = [hit, ...modelChoices.filter((m) => m.id !== explicit)];
  }
  const picked = modelChoices[0] || null;
  let apiKey = '';
  if (apiKeyEnv) {
    const cred = readYaml(path.join(DSH_HOME, '.credentials.yaml'));
    const v = cred?.refs?.[apiKeyEnv];
    if (typeof v === 'string') apiKey = v.trim();
  }
  const label = kind === 'video' ? '视频' : (kind === 'chat' ? '对话' : '图像');
  const error = !baseUrl ? 'DSH provider 缺 baseURL' : (!picked ? `DSH provider 里没有${label}模型` : '');
  return {
    ok: !!baseUrl && !!picked,
    provider: providerId,
    baseUrl,
    apiKey,
    apiKeyEnv,
    model: picked?.id || '',
    models: modelChoices,
    sourceFile,
    error
  };
}

/**
 * 列出 DSH 里所有能出图的通道，供控制台「云端模型」下拉用：
 *   ①llm-pi-ai 各 provider 里名字带 image 的模型（如 agnes 的 agnes-image-2.5-flash）；
 *   ②dsh-image-gen 的 openai-compat 渠道（如 Merge AI 的 gpt-image-2.6-sunburst）。
 * 每项带 provider / baseUrl / models / keySet，选中哪个就按哪个的地址和 Key 发请求。
 */
/**
 * 列出 DSH 配置里所有 provider 及其全部模型（控制台下拉用）。
 * 与 readDshProvider 的区别：这里不按 image/video 过滤，原样给全，由界面自己分组。
 */
export function listDshProviders({ profile = 'desktop' } = {}) {
  const baseDir = path.join(DSH_HOME, 'profiles', profile);
  const candidates = [path.join(baseDir, 'cordis.patch.yml'), path.join(baseDir, 'cordis.yml')];
  let providers = null;
  for (const file of candidates) {
    const doc = readYaml(file);
    if (!Array.isArray(doc)) continue;
    for (const entry of doc) {
      const p = entry?.config?.providers;
      if (p && typeof p === 'object' && Object.keys(p).length) { providers = p; break; }
    }
    if (providers) break;
  }
  if (!providers) return [];
  const cred = readYaml(path.join(DSH_HOME, '.credentials.yaml'));
  const refs = cred?.refs && typeof cred.refs === 'object' ? cred.refs : {};
  return Object.entries(providers)
    .map(([id, p]) => {
      const apiKeyEnv = String(p?.apiKeyEnv || '').trim();
      const hasKey = !!(apiKeyEnv && typeof refs[apiKeyEnv] === 'string' && refs[apiKeyEnv].trim());
      const models = Array.isArray(p?.models) ? p.models.map((m) => String(m?.id || '').trim()).filter(Boolean) : [];
      return { id, displayName: String(p?.displayName || id), baseUrl: String(p?.baseURL || p?.baseUrl || '').trim(), apiKeyEnv, hasKey, models };
    })
    .sort((a, b) => String(a.id).localeCompare(String(b.id)));
}

export function listDshImageChannels({ profile = 'desktop', includeImageGen = false } = {}) {
  const out = [];
  const baseDir = path.join(DSH_HOME, 'profiles', profile);
  for (const file of [path.join(baseDir, 'cordis.patch.yml'), path.join(baseDir, 'cordis.yml')]) {
    const doc = readYaml(file);
    if (!Array.isArray(doc)) continue;
    for (const entry of doc) {
      const providers = entry?.config?.providers;
      if (!providers || typeof providers !== 'object') continue;
      for (const [pid, p] of Object.entries(providers)) {
        const ids = (Array.isArray(p?.models) ? p.models : [])
          .map((m) => String(m?.id || '').trim())
          .filter((id) => id && /image/i.test(id));
        if (!ids.length) continue;
        const r = readDshProvider({ providerId: pid, profile, kind: 'image' });
        out.push({ provider: pid, label: String(p?.displayName || pid), baseUrl: r.baseUrl, model: r.model, models: ids, keySet: !!r.apiKey, ok: r.ok, error: r.error });
      }
    }
  }
  // image-gen 是 DSH 本体生图用的通道，桥默认不列它；本人明确要时才带进来。
  const ig = includeImageGen ? readDshImageGenProvider({ profile, kind: 'image' }) : null;
  if (ig && ig.baseUrl) {
    out.push({ provider: IMAGE_GEN_PROVIDER_ID, label: 'image-gen 中转站', baseUrl: ig.baseUrl, model: ig.model, models: ig.models.map((m) => m.id), keySet: !!ig.apiKey, ok: ig.ok, error: ig.error });
  }
  return out;
}

/** 兼容旧调用：只要图像模型。 */
export function readDshImageProvider({ providerId = 'agnes', profile = 'desktop' } = {}) {
  return readDshProvider({ providerId, profile, kind: 'image' });
}
