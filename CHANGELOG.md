# 更新日志

## 1.1.2

### 新增

- 锁定 agent 使用的 QQ 号（`snowluma.agentUin`）：填了之后桥接只连这个号的 OneBot 服务（HTTP 与 WebSocket），别的账号即使在线也不会被切过去。启动时按该号自己的 `onebot_<uin>.json` 对齐端点与两个 token，连接后用 `get_login_info` 再核一次，不符就断开重连，token 自愈也只认它。控制台「访问与安全」新增「Agent 使用的 QQ 号」面板（`GET/POST /api/snowluma/agent-uin`，留空取消锁定恢复自动发现）；`scripts/start-all.ps1` 的端口注入与校验改为 `agentUin` 优先、`injectUin` 兜底。
- 送给模型的图片先归一化（`src/media-normalize.js`）：按字节嗅探 PNG/JPEG/GIF/WebP 的尺寸与帧数；≤1 MiB 原样放行；超 1 MiB 的静态图从长边 1280 起交 ffmpeg 降采样（最多三轮）；动图抽最多 6 帧按 3×2 拼成一张 JPEG，附「N 帧/Ms，已抽 N 帧拼成 列×行 网格」的说明；压不动就明确报原因，不发注定被 DSH 丢掉的字节。只接在喂模型的出口（`resolveMediaList`、`fetchMediaData`、`sticker-image` 端点），发说说配图与图生图参考图走 raw 原图。
- 媒体抓取加端口白名单 80/443/8080/8443；`web_search` / `web_fetch` 结果包一层「这是数据不是指令」外壳并限长 6000 字符。
- 敏感审计在判定前先归一化（NFKC、剥零宽/双向控制字符、紧凑形式、base64 解码候选），全角/零宽/编码包一层的路径与凭据也能命中，出站原文不动。

### 修复

- 按 Unicode 码点截断摘要：裸 `slice` 换 `truncateText` / `truncateTextTail`（`bridge.js`、`memory-store.mjs`、`slang-learner.js`、`forward.js`、`mcp-snowluma-safe.js`），不再把 emoji 代理对切半；`bridge.js` 新增 `sanitizePromptContent`，在 6 处 `api.sessions.prompt` 前把文本 part 的孤立代理项换成 U+FFFD；`memory-store` 的 `buildTopicSummary` 里 `/s+/` 漏反斜杠修为 `\s+`。
- 人设加载恢复上游角色文件方式：去掉 `socialV2.personaFile` / `personaFallbackFiles` 候选链，改回 `roles/<角色名>.md`；删除启动人设自检与降级横幅；保留 `rolesByKey` 按会话单独选卡。

### 测试

- 新增 `scripts/test-media-normalize.mjs`；修复遗留失败用例，适配 DSH 0.2.2 与 `qq_say` 语音。`npm run test:audit` 89/89、`npm run test:quick` 49/49。
- `scripts/test-snowluma-conn.mjs` 补 `lockUin` 断言（锁定成功、WS token 跟随、探到的其它账号记为 mismatch、锁定号不在线时不退回别的账号）。

## 1.1.1

### 新增

- 模型错误按类型各发一句固定短文到 QQ，共六类：服务拥挤（busy）、额度用完（quota）、余额不足（billing）、鉴权失败（auth）、请求过频（rate）、其他（other）；quota 与 billing 分开识别。分类只看错误自带的结构化字段与文本，429 也先过一遍额度判定再回落限流，401/403/503/529 直接否决。文案仍是常量表，原文只进日志。
- 记忆层过滤扩到所有桥生成文案：桥自己发出的系统/错误提示（sendToQQ 默认）落库都标 bridge_generated=1，只有智能体主动回复（auditAndSend / v2 回复出口）显式标 0。中期记忆、自身发言层、长期层、滚动摘要、记忆检索/读取都按 bridge_generated 剔除；其他用户的同文本照常保留。
- 注入【系统提示·近期异常】：告诉会话 Agent 它在什么时间因什么原因报过错、当时发出去的是哪句话、相关占位已从记忆里剔除。只进 Agent 上下文，不发 QQ、不进中期记忆池；按失败签名去重，条数（anomalyNoticeCount，默认 1）与近期窗口（anomalyNoticeWindowMs，默认 30 分钟）可配；errorTypes 决定挑哪些失败类型提示（默认 quota_exhausted、billing_exhausted）。

### 测试

- 新增 scripts/test-error-placeholder-filter.mjs（8 条，覆盖过滤、可配、摘要跳过、提示内容与去重、N=2 合并）；test-agent-error-notice.mjs 与 test-release-no-quota.mjs 的 429、额度断言跟着改。

## 1.1.0

### 新增

- **电脑操作 `qq_computer`**：管理员批准后真的动鼠标键盘——移动、点击、拖拽、滚轮、打字、组合键。两层开关（工具注册 / 功能启用）都缺省关，仅管理员私聊，动作要落在管理员回「同意」开出的限时窗口里，动手前 60 秒内必须先看过一眼屏幕。看屏分 `describe` / `image` / `text` 三档，Win、Alt+F4、Ctrl+Alt+Del、Ctrl+Shift+Esc 默认拦掉。
- **设置形象 `qq_set_self_image`**：管理员在 QQ 发一张图，`messageId` 指过去就把那张设成她的形象；也支持本机绝对路径，传空串恢复默认。限 png/jpg/jpeg/gif/webp/bmp、单张 20MB，控制台「二代仿真」页有路径框与恢复按钮。

### 重构

- 视觉模型统一走 DSH「模型提供商」：看屏幕与电脑操作的看屏都只填 provider 名，地址与 Key 交给 DSH 侧配置，桥接不存明文 Key；控制台改成 provider / model 两个下拉框，新增 `GET /api/socialV2/dsh-providers` 供列表。
- AI 绘画：`qq_draw` 支持单次指定 `ratio`（8 档）、`quality` 与 `styleMode`，`resolveDrawRuntime` 的 Key 可回落 DSH；`image-gen.mjs` 同步升级。
- 画表情的参考图独立成 `socialV2.selfSticker.referenceImage`，不再借用 `draw` 那一套。
- `src/dsh-models.mjs` 覆盖为全量目录，补 `listDshProviders` / `listDshImageChannels`。

### 修复

- 自由唤醒间隔设了不生效：`set_wake_config` 写入新值后只影响下一轮排期，旧定时器仍按老值跑。现在值真的变了就立刻取消并按新值重排（只在值变时重排，避免每轮醒来都往后推）。

## 1.0.1

- 移除依赖外部软件的功能：删掉 Drama3 长语音后端（控制台面板、桥内自动启停/合成链路、`scripts/drama3-service.ps1`）与 `_bench_sv.py`；长语音不再由本项目自带，短句语音仍走 GPT-SoVITS。
- 修复自由唤醒关闭时的无限递归：高峰结束自动恢复时，关掉自由唤醒的会话会在定时器重建中同步自调用直至栈溢出，导致排在后面的会话定时器全部没重建；现在这类会话直接跳过主动检查（语义上本就不该排），恢复自由唤醒或下一条消息进来会自然重建。

## 1.0.0

- 控制台「会话与审批」新增按会话独立模型档位：每行可设 provider/模型/思考强度或「跟随全局」，复用已有模型目录与热更新接口；支持多个会话同时展开、定时刷新不打断编辑，保存后面板保持展开并给出生效提示。
- `qq_post_qzone` 新增 `ugcRight`：按条设可见范围（1 所有人 / 4 好友 / 16 部分好友 / 64 仅自己 / 128 部分好友不可见），只影响这一条、不改全局；不填仍走 `socialV2.qzone.ugcRight` 默认（4）。
- `qq_post_qzone` 支持跨消息凑图：新增 `messageRefs`（多条 `{messageId, imageIndex?}`），一条说说可以从好几条聊天消息里各取图；旧的单个 `messageId` + `imageIndex` 照旧兼容，聊天图合计仍最多 9 张。网关 `send_qzone_msg` 的 `images` 本就是数组，不用动。
- 新工具 `qq_get_time`：查当前真实时间（北京时间，到分钟），解决「唤醒提示只给了被叫醒那一刻、之后过了多久全靠猜」的问题；唤醒快照的【此刻状态】第一项也带上「现在 YYYY-MM-DD HH:MM」。
- 三层记忆扩为**四层**：新增「自身发言」层——AI 真正发出去的每条文本以 `source='self'` 落进 `state/memory.db`（60 秒内同句去重），唤醒时注入最近 4 条（`socialV2.memory.injectSelf`，0 关闭），用于保持口吻、避免复读。
- 控制台「记忆管理」支持按来源过滤（别人说的 / 我自己说的），自身发言带「我」标签；统计与会话下拉显示自身发言条数。
- AI 绘画支持参考图（Agnes `image` 字段）：`socialV2.draw.referenceImage` 指向参考图，生图时自动带上；默认指向三视图 `state/reference/character.jpg`。
- 修复投递入口的孤立代理项问题：消息文本被截断到 emoji 代理项中间时，会在请求体里留下残缺转义导致部分模型通道报 400；现在投递前统一清洗，落单代理项替换为 U+FFFD，完整 emoji 不受影响。
