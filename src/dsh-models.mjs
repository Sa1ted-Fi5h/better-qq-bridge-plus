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

/**
 * 读取某个 provider 的运行时配置。
 * @param {{ providerId?: string, profile?: string, kind?: 'image'|'video' }} opts
 * @returns {{ ok: boolean, provider: string, baseUrl: string, apiKey: string,
 *   apiKeyEnv: string, model: string, models: Array<{id:string,name:string}>,
 *   sourceFile: string, error: string }}
 */
export function readDshProvider({ providerId = 'agnes', profile = 'desktop', kind = 'image' } = {}) {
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
  const want = kind === 'video' ? /video/i : /image/i;
  const modelChoices = models.filter((m) => want.test(m.id));
  const picked = modelChoices[0] || null;
  let apiKey = '';
  if (apiKeyEnv) {
    const cred = readYaml(path.join(DSH_HOME, '.credentials.yaml'));
    const v = cred?.refs?.[apiKeyEnv];
    if (typeof v === 'string') apiKey = v.trim();
  }
  const label = kind === 'video' ? '视频' : '图像';
  const error = !baseUrl ? 'DSH provider 缺 baseURL' : (!picked ? `DSH provider 里没有${label}模型（名字带 ${kind} 的模型）` : '');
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

/** 兼容旧调用：只要图像模型。 */
export function readDshImageProvider({ providerId = 'agnes', profile = 'desktop' } = {}) {
  return readDshProvider({ providerId, profile, kind: 'image' });
}
