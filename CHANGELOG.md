# 更新日志

## 未发布

- `qq_post_qzone` 新增 `ugcRight`：按条设可见范围（1 所有人 / 4 好友 / 16 部分好友 / 64 仅自己 / 128 部分好友不可见），只影响这一条、不改全局；不填仍走 `socialV2.qzone.ugcRight` 默认（4）。
- `qq_post_qzone` 支持跨消息凑图：新增 `messageRefs`（多条 `{messageId, imageIndex?}`），一条说说可以从好几条聊天消息里各取图；旧的单个 `messageId` + `imageIndex` 照旧兼容，聊天图合计仍最多 9 张。网关 `send_qzone_msg` 的 `images` 本就是数组，不用动。
- 新工具 `qq_get_time`：查当前真实时间（北京时间，到分钟），解决「唤醒提示只给了被叫醒那一刻、之后过了多久全靠猜」的问题；唤醒快照的【此刻状态】第一项也带上「现在 YYYY-MM-DD HH:MM」。
- 三层记忆扩为**四层**：新增「自身发言」层——AI 真正发出去的每条文本以 `source='self'` 落进 `state/memory.db`（60 秒内同句去重），唤醒时注入最近 4 条（`socialV2.memory.injectSelf`，0 关闭），用于保持口吻、避免复读。
- 控制台「记忆管理」支持按来源过滤（别人说的 / 我自己说的），自身发言带「我」标签；统计与会话下拉显示自身发言条数。
- AI 绘画支持参考图（Agnes `image` 字段）：`socialV2.draw.referenceImage` 指向参考图，生图时自动带上；默认指向三视图 `state/reference/character.jpg`。
- 控制台「会话与审批」新增按会话独立模型档位：每行可设 provider/模型/思考强度或「跟随全局」，复用已有模型目录与热更新接口。
- 修复投递入口的孤立代理项问题：消息文本被截断到 emoji 代理项中间时，会在请求体里留下残缺转义导致部分模型通道报 400；现在投递前统一清洗，落单代理项替换为 U+FFFD，完整 emoji 不受影响。
