# QQ Bridge Plus

![version](https://img.shields.io/badge/version-1.1.0-blue)
![license](https://img.shields.io/badge/license-MIT-green)
![platform](https://img.shields.io/badge/platform-Windows%2011%20x64-lightgrey)
![dsh 0.2.1-rc.2](https://img.shields.io/badge/DSH-0.2.1--rc.2-orange) ![dsh 0.2.2-rc5](https://img.shields.io/badge/DSH-0.2.2--rc5-orange)
[![upstream](https://img.shields.io/badge/upstream-adj18311%2Fqq--bridge--plus-informational)](https://github.com/adj18311/qq-bridge-plus)

只在 Windows 11 x64 + DSH Desktop 0.2.1-rc.2 和 0.2.2-rc5 上做过实机验证。DSH 0.3.0-rc.2 是更新的版本，但相对 0.2.2 有破坏性改动，本版没在它上面验过，升级前请先看 [兼容性与支持范围](docs/COMPATIBILITY.md)。这是 [qq-bridge-plus](https://github.com/adj18311/qq-bridge-plus) 的衍生项目（最上游为 [qq-bridge](https://github.com/Derpyu520/qq-bridge)），上游和致谢见下文。

## 这是什么

QQ Bridge Plus 把一台真实登录的 QQ 账号接到 DeepSeek Harness（下称 DSH）上，让 DSH 里的智能体用这个号在群聊和私聊里说话。

具体点说。用一个 OneBot v11 网关（SnowLuma 或 NeroNet，二选一）把 QQ 消息推给本项目的桥接进程。桥接按白名单挑出要处理的会话，把消息整理成提示词送进 DSH 的会话。智能体处理完，通过桥接注册的一组 MCP 工具把回复、表情、图片、拍一拍发回 QQ。中间那层桥接是 Node 写的，跑在你自己的机器上，不经过任何中转服务器。当然，模型调用还是走你在 DSH 里配的那个 provider。

它不是你想象中那种“收到消息就调一次 API 回一段文本”的转发脚本。智能体可以选择不说话：有沉睡、唤醒条件、沉睡前的观察窗口，有主动开口的概率和时间窗，有发送节奏和分条上限。群聊里它会先等 3 秒，看看对方是不是还有下半句，再决定接不接。这些行为由配置和 DSH 侧的人格预设共同决定，模型本身也在做判断。同一套配置在不同模型上，表现会不一样。

会话状态、消息映射、共享记忆、黑话词库、收藏表情这些落盘在 `state/`。本地还有一个控制台（默认 `http://127.0.0.1:3100`），能看会话和连接状态、切模式、换人格卡、逐个开关工具、看日志，还能设置语音合成、视频理解、看屏幕、定时开关、自我表达和三层记忆，并按群绑定人格。模型按会话选：可以在「会话与审批」里给每个会话单独指定，也可以双击 `模型管理.bat` 用终端界面改，列表都直接从 DSH 的模型目录读。

适合谁：手边有一台常年开着的 Windows 机器、已经在用 DSH Desktop、想让自己的智能体在 QQ 群里有个身份的人。只想跑个自动回复机器人，用不上这么重的东西。

## 一条消息的旅程

从 QQ 里有人说话，到智能体回一句，大致是这样：

1. 网关（SnowLuma 或 NeroNet）把消息通过 WebSocket 推给桥接（默认 `ws://127.0.0.1:3001`）。
2. 桥接检查 `allow.private` / `allow.groups`。默认两个都是空数组，`allowAllWhenEmpty` 是 `false`。装完不配白名单，它对谁都不响应。这是有意的。
3. 消息进本地队列，写进 `state/`。同一个会话短时间内的多条消息会合并成一批，群聊的合并窗口被压过：@、点名、提问这类明确触发最多等 2 秒，其它触发最多 4 秒。配置里写 60 秒也压得住。
4. 唤醒策略决定要不要叫醒智能体：被 @、被叫名字、命中关键词、被提问、被拍一拍、指定发言人发言、按概率随机。没叫醒就继续潜水。
5. 叫醒了，桥接把上下文和未读消息交给 DSH 里跑 `qq-chat-v2` 预设的会话，等它调用工具。
6. 智能体调 `qq_send_message`、`qq_reply`、`qq_send_sticker`、`qq_wait_for_messages`、`qq_memory_append` 之类，桥接把调用翻译成 OneBot 请求发回去。发送有条数、字数、每分钟和每小时的上限。
7. 群聊里还想再等等，就用 `qq_wait_for_messages`。群聊的静默固定 3 秒，首条新消息之后最多再等 6 秒，后续消息不能无限延长。

## 衍生项目与致谢

这是一个衍生项目，不是从零写的。直接上游是 [adj18311/qq-bridge-plus](https://github.com/adj18311/qq-bridge-plus)，本项目从它的 `v1.1.0` 分叉而来；[Derpyu520/qq-bridge](https://github.com/Derpyu520/qq-bridge) 则是最上游的源头，升级说明里用的对照基线 `v0.2.0-r3`（提交 `9df6a7e`）就出自这一系。

接入 SnowLuma、跟 DSH 的会话协议打交道、控制台、人格预设、二代仿真那一整套骨架，基本都是上游打的底子。这些东西不好写。DSH 的鉴权、slash-RPC、`remote.mux` 那一串协议，加上 OneBot 各种消息段和事件顺序的坑，作者是一个一个趟出来的。本项目能站在上面改，是因为上游把这些脏活干完了。谢谢 Derpyu520，也谢谢给上游提过 issue、补过 PR、写过文档的人。直接上游 adj18311/qq-bridge-plus 在贴吧、小黑盒、QQ 空间、巡逻等方向做了大量拓展，这里一并致谢。

改动之后本项目已经和上游差得比较远，尤其是 `src/core/` 的拆分。所以：遇到问题请提到[本仓库的 Issues](https://github.com/Sa1ted-Fi5h/better-qq-bridge-plus/issues)，别拿去打扰上游。想用最接近上游的版本，直接去用上游。

代码用 MIT 许可，见 [LICENSE](LICENSE)，里面的版权行仍然是上游和贡献者的。SnowLuma、DSH 及其他依赖有各自的许可，用之前自己读一遍。`npm ci` 的 `postinstall` 会修补本机安装的 SnowLuma SDK/MCP 副本，这一步会动到你 `node_modules` 里的东西。介意的话先看 [LICENSE](LICENSE) 里的说明。

## 相对直接上游 qq-bridge-plus（v1.1.0）改了什么

只列这一版修改了的东西：

- ~~贴吧页面读取~~ —— 已移除（百度概率性拦截，无法稳定交付）。
- ~~图片发送（按 URL）~~ —— 随贴吧功能一起移除。
- ~~原有语音包（包根 `audio/` 放预置音频）~~ —— 已移除，由 `qq_say`（GPT-SoVITS 实时合成）取代，不再依赖随包附带的音频素材；GPT-SoVITS 需要自己部署和配置。
- 按会话选模型 + 控制台模型管理。全局默认在控制台「运行总览」的「DSH 模型与思考强度」区改；每个会话在「会话与审批」点「改模型」单独指定提供方、模型和思考强度，没指定的跟随全局，支持多个会话同时展开、定时刷新不打断编辑。`模型管理.bat` 是终端备用入口，菜单从 DSH 模型目录动态读，改完原子写回 `config.json` 并尝试热生效，失败会如实说“需要重启”。
- 语音：`qq_say`（GPT-SoVITS 合成语音条）与 `qq_voice_text`（QQ 自带转写优先，失败退回本地 Whisper）。
- 视频理解 `qq_get_video`：抽帧交视觉模型 + ffmpeg 提音轨交 Whisper 转写，兼容视频段/伪装成图片的 mp4/文件形式的 mp4。
- 看屏幕 `qq_see_screen`：gdigrab 截图 + 视觉模型，仅管理员私聊可用；视觉模型可统一引用 DSH「模型提供商」的名字，控制台从模型目录里选。
- 电脑操作 `qq_computer`：管理员批准后真的动鼠标键盘——移动、点击、拖拽、滚轮、打字、组合键。仅管理员私聊，动手前要求先看一眼屏幕，做完能立刻再看一眼核对结果。
- 设置形象 `qq_set_self_image`：管理员在 QQ 发一张图就行，智能体用那条消息的 `messageId` 把它设成自己的形象；也能直接给本机路径，传空串恢复默认。
- 查当前时间 `qq_get_time`：返回真实北京时间（到分钟），解决唤醒快照只给了被叫醒那一刻、之后过了多久全靠猜的问题。
- 投递前清洗孤立代理项：消息文本被截断到 emoji 代理对中间时，会在请求体里留下残缺转义、导致部分模型通道报 400；现在落单的代理项统一换成 U+FFFD，完整 emoji 不受影响。
- 四层记忆：SQLite 长期事件 + 滚动摘要 + 自身发言记录 + 唤醒注入，附 `qq_memory_recall` / `qq_memory_remember` 与控制台「记忆管理」。
- 定时开关：按周几/时段/法定节假日自动暂停，暂停期间不唤醒、不提取黑话，不消耗 token。
- 自我表达：`qq_set_signature` / `qq_post_qzone`，以及签名/说说两组独立的「自己想起来发」机会。
- 群管理踢人 `qq_kick_member`：管理员本人在群里或私聊下达；可选「自主踢人」开关与限定群列表。
- 群管理禁言 `qq_mute_member`：独立的禁言群白名单、可设时长（0 为解除）、可选「自主禁言」开关与限定群列表。
- 按群人格：`socialV2.rolesByKey` 让不同群/私聊用不同角色卡，控制台可视化绑定。
- Windows 下自动发现 DSH Desktop 端点。DSH Desktop 重启后可能换随机端口，桥接会找本机 DSH 进程的监听端口，通过鉴权并核验 `qq-mode` 命名空间之后才切过去。验证不通过就保留原连接继续重试。设 `dsh.autoDiscoverDesktop` 为 `false` 可以关掉，手动固定地址。

**这一版没有额度提醒，也没有额度保护。** 余额耗尽、额度为零这类专项检测、提醒、请求阻断、自动恢复都不在发布范围里。额度类错误不会被单独识别，普通的 429 按限流处理。别把上游文档或别处的描述套到这上面来。

## 环境与依赖

| 组件 | 要求 | 说明 |
|---|---|---|
| 操作系统 | Windows 11 x64 | 唯一实机验证过的平台。macOS / Linux 没上过真机，自动发现端点只对 Windows 生效 |
| Node.js | `24.22.1 或更高` | SnowLuma 2.4.2 要求 ^24.22.1 或 >=26.12.1；npm 跟着 Node 一起来 |
| DSH | Desktop 0.2.1-rc.2 和 0.2.2-rc5 | 不支持 0.20；0.2.1 的改动之后没再跑 0.20 的回归。0.3.0-rc.2 未验证（相对 0.2.2 有破坏性改动） |
| QQ 网关 | SnowLuma 或 NeroNet（OneBot v11） | 二选一；要开 OneBot 的 HTTP 服务端和 WebSocket 服务端，默认 3000 / 3001。用官方发布的 win-x64 包 |
| 可选 | 7-Zip / Bandizip | 下 zip 发布包时需要。Windows 自带解压对中文文件名支持很差，容易乱码 |

依赖包由 `npm ci` 装，主要是 `@snowluma/sdk` / `@snowluma/mcp`（^1.14.20）、`@modelcontextprotocol/sdk`、`zod`、`js-yaml`，外加几个 DSH 侧的包。DSH 和 SnowLuma 本体不随本项目分发，自己去装。

## 安装步骤

以下命令都在 PowerShell 里跑，路径按自己的改。

1. 装 Node.js 24.22.1 或更高（SnowLuma 2.4.2 要求 ^24.22.1 或 >=26.12.1），确认可用：

   ```powershell
   node --version
   npm --version
   ```

2. 装并启动 DSH Desktop，在里面配好一个能用的模型和凭据。默认端点 `http://127.0.0.1:3080`，换过就记下来。

3. 选一个 OneBot v11 网关装好并启动（SnowLuma：https://github.com/XingYunStar/snowluma ，NeroNet：https://github.com/RinkaSK/NeroNet/releases ，二选一），按它的引导登录 QQ。打开 OneBot 的 HTTP 和 WebSocket 服务端，记下地址、端口和 access token（如果设了）。这两个端口别填反。

4. 拿代码。可以 clone，也可以下发布包解压。解压路径建议纯英文、不带空格，比如 `D:\qq-bridge`。

   ```powershell
   git clone https://github.com/Sa1ted-Fi5h/better-qq-bridge-plus.git
   cd qq-bridge-plus
   ```

5. 装依赖。**必须先装依赖再启动**，直接 `npm start` 会在 import 阶段报错：

   ```powershell
   npm ci
   ```

6. 复制配置模板。已经有自己的 `config.json` 就别覆盖，先备份再手动合并：

   ```powershell
   Copy-Item config.example.json config.json
   ```

7. 编辑 `config.json`，至少改这几处：

   - `dsh.baseUrl`：DSH 实际地址；`dsh.provider`、`dsh.model`、`dsh.reasoningEffort` 要和 DSH 里能用的模型对得上。
   - `snowluma.wsUrl` / `snowluma.httpUrl`：OneBot 的 WebSocket 和 HTTP 地址；设了 token 就填 `snowluma.accessToken`。字段名是历史遗留，SnowLuma 和 NeroNet 都按这个填。
   - `ownerQQ`：你自己的 QQ 号。
   - `allow.private` / `allow.groups`：先只填自己的私聊，确认通了再放开群。**默认是空的，空着它一句话都不会回。**
   - `consolePort`：控制台端口，模板是 3100，冲突就换。

8. 把预设和 MCP 装进 DSH：

   ```powershell
   node scripts/setup-dsh.mjs
   ```

   这一步会改本机的 DSH profile 和插件链接，已有的 DSH 环境建议先备份。脚本会打印它做了什么。别把它报的错当成“跳过也行”。

9. **重启 DSH Desktop。** 不重启，新装的预设和 MCP 不生效。

10. 启动桥接。双击 `start.bat`（守护模式，窗口关了就不再拉起），或者在项目目录跑：

    ```powershell
    npm start
    ```

11. 打开 `http://127.0.0.1:3100`，用启动日志里的控制台令牌登录。然后在白名单里的 QQ 私聊发一条消息，看有没有回复。通了再去测群聊、人格卡、记忆、模型切换。

12. 可选自检：

    ```powershell
    npm run test:quick
    ```

    这只是离线回归，代替不了真实收发。正式发布前跑的是 `npm run test:audit`（目前 87 项 full）和 `npm run test:quick`（目前 47 项 quick），都在实机上过过。

## 视频教程

跟随 Bilibili 视频教程可以配置好大部分功能（视频来自最上游）:https://www.bilibili.com/video/BV1ss8R6zERG/

装环境、配 `config.json`、跑 `setup-dsh.mjs`、启动这些常规流程，B 站上有现成的视频。跟着做比自己啃文档快。

先把视频里的流程走通、确认 QQ 能正常收发，再回来看下面那些相对上游新增的能力。

## 按会话换模型：给不同会话配不同的大脑

都在控制台里改（默认 `http://127.0.0.1:3100`）。全局默认在「运行总览」的「DSH 模型与思考强度」区：选好提供方、模型、思考强度点「保存模型与强度」，新建会话沿用；切换时桥接会写 `config.json` 的 `dsh.provider` / `dsh.model`，也可能同步写 DSH 的全局默认（`~/.dsh/settings.yaml`），界面会提示这个副作用。单个会话在「会话与审批」：每行点「改模型」展开提供方、模型、思考强度三个下拉，选好点「保存覆盖」，下一条消息生效；支持多个会话同时展开、各自独立编辑，定时刷新不会打断你正在选的下拉，保存后面板保持展开并显示生效提示。想让某个会话回到全局档位，点「跟随全局」清掉它自己的覆盖即可。

列表不是写死的。它问 DSH 要模型目录（`GET /api/dsh/models`），DSH 里配了哪些 provider、每个 provider 下面有哪些模型，这里就列什么。所以只要某个第三方模型 API 能在 DSH 桌面版里配置成功、目录里列得出来，这里就能选，不用在别处再登记一遍。

什么时候用得上：主模型额度紧的时候，把闲聊的群切到便宜那只，把要紧的会话留给贵的；不同群对能力要求不一样，可以分开配；怀疑某个模型抽风了，临时切到另一家对比一下。切换是热生效的，不用重启桥接。

配置分三处：

- 全局默认，存 `config.json` 的 `dsh.provider` / `dsh.model`，新建的会话沿用（在控制台「运行总览」改）；
- 单个会话，存 `dsh.modelOverrides`，键是 `private:QQ号` 或 `group:群号`；
- 推理强度 `reasoningEffort`，跟着模型一起切；目标模型不支持那个强度时，回落到它自己的默认值。

备用入口：目录里的 `模型管理.bat` 是终端界面版，同样能改 `dsh.modelOverrides` 和全局默认，一边是会话一边是可选模型；改之前会校验目录里有没有这个组合，再备份 `config.json`、原子替换、回读确认。日常用控制台就够了，没有浏览器可用时再拿它应急。

几个边界：模型 ID 要完全一致，`MiniMax-M3` 和 `MiniMax-M3.1-Flash-Preview` 是两个东西；DSH 目录拉不到时界面会显示降级状态和原因，不会假装支持所有模型；它只改桥接这边的会话选择，不动 DSH 应用自己用的模型。
## 相对上游新增能力（详细）

以下能力是在上游基础上补的，全部通过控制台或 `config.json` 开关，默认不会越过你设的边界。

### 语音合成 `qq_say`（GPT-SoVITS）

- GPT-SoVITS 需要自己部署和配置（本项目不附带）：本地起服务 `python api_v2.py -a 127.0.0.1 -p 9880`，参考音频 3~10 秒、单人、无 BGM，`prompt_text` 与音频逐字一致效果最好。
- 控制台「语音合成」面板可以配好这几样：服务地址（默认 `http://127.0.0.1:9880`）和接口路径、参考音频路径（GPT-SoVITS 所在机器上的本地路径）、参考音频里说的那句话（`prompt_text`）、文本语言、语速、单次最大字数、超时、是否保留合成文件（勾上会把每次合成的 wav 都留在 `state/tts/` 不删、越攒越多，默认不勾即发完就删）；下面还有 `topK` / `topP` / `temperature` / `repetitionPenalty` / `fragmentInterval`、随机种子（🎲 可摇一个再固定）、每分钟/每小时发语音条限流。改完点「保存语音合成设置」，用「测试合成」生成一句、再点旁边的「播放测试音频」试听——它只留最近这一份（下次测试覆盖），不影响正常发语音。
- 三处开关都要开：`socialV2.voice.enabled` → `socialV2.tts.enabled`（面板里的「启用语音合成」）→ `socialV2.tools.ttsVoice`（「工具开关」里的 `qq_say`）；少一个工具都不注册。
- 自然度提升顺序：①参考音频（干净人声、情绪贴近、prompt_text 逐字对应）②语速 0.95~1.05 ③temperature 0.8~1.0 + top_p 0.6~0.8。跨语言会音素错乱：`textLang` 与 `promptLang` 不一致时桥接自动忽略 `prompt_text` 退回 zero-shot，日志会写 `[tts] 参考音频语言(...)与合成语言(...)不同`。QQ 语音条是 SILK 压缩，别追求高采样率。
- `qq_say` 需要重启 DSH 才会出现在 AI 的工具清单里。

### 语音转文字 `qq_voice_text`

- 优先用 QQ 自带转写（`fetch_ptt_text`），失败再用 `get_record` 取音频交给本地 faster-whisper（CPU / int8 / small 模型）。faster-whisper 需要自己安装配置，本项目不随包附带（QQ 自带转写可用时则用不到它）。
- 支持两种形态：直接发的语音，以及「引用某条语音」再说话。
- 依赖：`<GPT-SoVITS目录>\runtime\python.exe` + `.whisper\pylibs`（faster-whisper）+ `.whisper\models\small`（可用 `scripts/download-whisper-model.py` 从 ModelScope 拉取）。

### 视频理解 `qq_get_video`

- 下载视频 → ffmpeg 抽帧（1~32 帧，默认 8）交视觉模型；再提音轨交 Whisper 转写，画面与声音一起给。
- 兼容 QQ 的三种上报形态：`video` 段、伪装成 `image` 的 `.mp4`（`orgfmt=t264`）、`file` 段（走 `get_group_file_url` / `get_private_file_url` 兜底取直链）。
- 限制：单视频 ≤30MB、同一会话每分钟最多 2 次、需要 ffmpeg 与可用的视觉模型。

### 看屏幕 `qq_see_screen`

- 用 ffmpeg gdigrab 截当前屏幕（最大宽 1600）→ 视觉模型，用文字说明屏幕上是什么。
- **仅管理员私聊可用**，群里会被拒。
- 视觉模型走 DSH：`socialV2.screen.provider` 填 provider 名（agnes / qianfan / volc-ark / merge-ai …），地址与 Key 由 DSH 那份配置给，桥接不存明文 Key；留空才回落到手填的 `baseUrl` / `model` / `apiKey` 或环境变量 `DEEPSEEK_API_KEY`。
- 控制台「看屏幕」面板的提供方与模型是两个下拉框，列表直接从 DSH 模型目录读；截图用完即删，不落盘。

### 电脑操作 `qq_computer`

- 截图（看屏那套）→ 视觉模型先说成一段话 → 模型据此给动作，桥接按像素坐标下发。一批最多 20 个动作、间隔 60ms。
- **四重闸**：①`socialV2.tools.computer` 打开才注册工具，`socialV2.computer.enabled` 打开才真能执行，两个都缺省关；②只有管理员私聊；③动作必须落在管理员回「同意」时开出的一段限时窗口里（默认 3 分钟 / 200 个动作，内存态，重启桥即失效），智能体可以建议时长，管理员的「同意 N 分钟」优先；④动手前 60 秒内必须先看过一眼屏幕。
- 看屏不审批、不耗额度；连续看要夹一次真实操作，没做过动作时两次看最小间隔 5 秒。`viewMode` 三档：describe（默认，先说成一段话）/ image（只给图）/ text（只给文字，省 token）。
- Win / Alt+F4 / Ctrl+Alt+Del / Ctrl+Shift+Esc 默认拦掉。功能开关在控制台「电脑操作」面板，注册开关在工具开关组，改完要重启 DSH 才刷新工具清单。

### 设置形象 `qq_set_self_image`

- 管理员在 QQ 发一张图，智能体把那条消息设成自己的形象：桥接按 `messageId` 自己取字节（不把消息里的原始地址交给网关），存进 `state/self-image.<ext>`，`socialV2.selfImagePath` 指向它。
- 也支持给本机绝对路径；传空串恢复默认（`assets/deepseek娘.png`）。限 png / jpg / jpeg / gif / webp / bmp，单张 20MB。
- 控制台「二代仿真」页有路径输入框、设置与恢复默认按钮。

### 四层记忆

- AI 可主动读取：`qq_memory_read`（scope=summary/long/self/all，可按关键词搜）\n- 短期 = DSH 会话上下文；中期 = **话题摘要**（按话题 / 事件切分，话题结束才压一段，存在 `state/memory.db` 的 `summaries` 表，不按固定条数）；长期 = 重要事件（`events` 表，importance 1~3）；自身层 = 自己发出去的话（`events` 表 `source='self'`，唤醒时注入最近几条，保持口吻、避免复读）。
- 唤醒时自动注入最近摘要与重要事件（【中期记忆·之前发生过的】【长期记忆·重要的事】）；`qq_memory_recall` 主动检索、`qq_memory_remember` 主动记下。
- 控制台「记忆管理」：按会话查看/搜索/删除/清空、手动添加、查看摘要。
- 与自带「记忆快照」的区别：快照只管共享记忆桶（话题/人物印象）的备份与回滚，不参与注入；四层记忆记对话内容，参与注入。

### 定时开关 `schedule`

- 按周几 + 时段（支持跨午夜、多段）+ 法定节假日配置「高峰时段自动暂停」；暂停期间消息入口、主动机会、黑话提取全部跳过，不唤醒、不消耗 token。
- 控制台「定时开关」面板可视化编辑；`config.json` 顶层 `schedule` 每 60 秒热重载，改完不用重启。

### 自我表达（签名 / 空间说说）

- `qq_set_signature`（≤80 字，1 次/小时）、`qq_post_qzone`（≤500 字，2 次/小时，可见范围可配，默认 4），仅管理员私聊。
- 自主表达机会 `socialV2.selfExpression.signature` / `.qzone`：各自开关、概率、最小间隔、每日上限；到点后 AI 自己决定发不发，也可以什么都不做。

### 群管理踢人 `qq_kick_member`

- 管理员本人在群里说「踢了某人」或私聊下达；目标必须是真实群成员、不能是管理员自己或机器人、群要在白名单内。
- `socialV2.tools.groupKick` 总开关；打开 `groupKickAutonomous` 后 AI 可自主判断（此时 `reason` 必填，会写进审计日志）；`kickAutonomousGroups` 可限定只在这些群自主踢。

### 群管理禁言 `qq_mute_member`

- 管理员本人在群里说「禁言某人」，或私聊下达；群友发这种话会被拒。与踢人同一套 owner 判定（该群最近一条入站消息必须是管理员本人发的）。
- 独立群白名单：`socialV2.muteGroups`（留空则跟随 `allow.groups`）；自主禁言限定群：`socialV2.muteAutonomousGroups`。
- 时长：`durationSeconds` 默认 600 秒，`0` 表示解除禁言，上限 2592000 秒（30 天）。
- `socialV2.tools.groupMute` 总开关；打开 `groupMuteAutonomous` 后 AI 可自主判断（此时 `reason` 必填，写审计日志），但不会禁言管理员本人或机器人自己。
- 目标必须是群内真实成员；控制台「工具开关」里有对应勾选框与两个群列表输入框。

### AI 绘画 `qq_draw`

- 默认 **服务地址和图像模型从 DSH 配置读**：取自 `~/.dsh/profiles/<profile>/cordis.patch.yml` 里 `llm-pi-ai` 的 `providers.<provider>`（默认 `agnes`）。在 DSH 里换服务商或换模型，桥接重启后自动跟着变。
- 图像模型自动挑：provider 的 `models` 里名字带 `image` 的那个；控制台「AI 绘画」面板的模型是**下拉框**，只列 DSH 里同类的图像模型（列表由你在 DSH 里配的模型决定），选「（自动挑）」就用 DSH 的第一个。
- **API Key 用自己配置里的**：`socialV2.draw.apiKey`（控制台「AI 绘画」面板填），不读 DSH 的 `.credentials.yaml`。想换 Key 就改这里，重启桥接或不重启都行（每次生成现读）。
- 想完全手填：控制台「AI 绘画」面板把「配置来源」切成「手动填写」（对应 `socialV2.draw.source = "config"`），服务地址/模型也改用面板里的值。

### AI 视频 `qq_make_video`

- 规则与绘画一致：**服务地址和视频模型从 DSH 配置读**（provider 的 `models` 里名字带 `video` 的那个），**API Key 用自己配置里的** `socialV2.videoGen.apiKey`。控制台「AI 视频」面板的模型同样是**下拉框**，只列视频模型（由你在 DSH 里配的模型决定）。
- 接口是异步的：`POST {地址}/videos` 拿 `video_id`，再 `GET {根地址}/agnesapi?video_id=..&model_name=..` 轮询到 `completed` 后下载 mp4。
- 参数：时长 4~12 秒、分辨率 720P/1080P/1K/2K、画幅 16:9 / 9:16 / 1:1 / 4:3 / 3:4 / 21:9；同一会话每 10 分钟最多 2 条。按秒计费（720P 约 ¥0.15/秒），别拿它当玩具刷。
- 第一次用前先在控制台「AI 视频」面板把开关打开（`socialV2.videoGen.enabled=true`），否则接口直接 403。

### 按群人格 `rolesByKey`

- `socialV2.rolesByKey = {"group:群号": "角色名"}`，键也支持裸群号与 `private:QQ号`；配套的 `presetsByKey` 可以给不同会话换不同的 preset（工具面）。
- 控制台「人格与角色」页有绑定表，改完即时生效，不用重启桥接。

### 控制台新增设置

工具开关、语音合成、视频理解、看屏幕、电脑操作（注册工具与启用功能两层开关、审批窗口）、形象路径、AI 绘画（配置来源可选「读 DSH 配置」或「手动填写」）、AI 视频（同上）、自我表达、定时开关、人格绑定、记忆管理，都在 `http://127.0.0.1:3100` 的侧栏里。

## 已知限制

- 只在 Windows 11 x64 + DSH Desktop 0.2.1-rc.2 和 0.2.2-rc5 上验过。0.20 不支持，macOS 和 Linux 没上过真机。DSH 0.3.0-rc.2 相对 0.2.2 有破坏性改动，本版没在它上面验过。换别的 DSH 构建、模型供应商或网络环境，不保证端到端跑得通。
- 缺 `config.json` 是直接报错退出，不会引导你去复制模板。第一次装容易卡在这。
- 非正常退出会留下 `state/bridge.lock`，里面是死掉的 PID。下次启动前删掉即可。
- `npm ci` 会报几个传递依赖的漏洞（1 moderate / 1 high / 1 critical），这一版没处理。
- 图片发送只放行白名单里的图床域名，本机路径、内网地址、base64 串一律拒绝。这不是限制没做完，是故意的。
- 语音合成默认关闭，需要自己部署 GPT-SoVITS（`python api_v2.py -a 127.0.0.1 -p 9880`）并填参考音频；视频/语音转写需要 ffmpeg 与本地 Whisper 模型（`scripts/download-whisper-model.py` 可拉取）。
- 多个 DSH 实例共享同一个 `DSH_HOME` 时，端点自动发现分不清目标，可能选错。这种情况把 `dsh.autoDiscoverDesktop` 设成 `false`，手动指定地址。
- 529/503 的提示依赖 DSH 真的发出并送达重试事件。桥接只旁观，不自己重放回合，也不能保证每次上游抽风都有提示。
- 没有全局的 offline / dry-run 开关。想在没网关的情况下试启动，只能把 `snowluma.wsUrl` 指向一个没人听的端口，同时关掉 `followDiscoveredEndpoint`。
- 模板里的主动机会时间窗是 7:00–23:00。窗口外只是不主动开口，不等同于完全不响应消息。

## QQ 空间图片的补充说明

- 空间评论里的图片/表情包：SnowLuma 默认丢弃；本仓库带 `scripts/patch-snowluma-qzone-pics.mjs` 补丁，跑 `node scripts/patch-snowluma-qzone-pics.mjs "<SnowLuma安装目录>"`（如 `"D:/apps/SnowLuma"`）即可给 `qq_get_qzone_detail` 补上附图，让 AI 看得到。升级 SnowLuma 后补丁会被覆盖，需重跑。
- QQ 空间助手（qq_qzone_visit）：评论里的附图会一起丢给助手看，每张标［图N］，助手要在 summary/points 里写明画面是什么；轮到「自动回评论」时只看文字、不看图（避免看错图回错话）

## 文档、反馈与致谢

仓库地址：https://github.com/Sa1ted-Fi5h/better-qq-bridge-plus

**开发者**：Sa1ted-Fi5h（本项目）· Derpyu520（最上游 qq-bridge）· adj18311（分支改进版 qq-bridge-plus）

更多细节在这些文件里：

- [安装与使用](docs/INSTALL.md)
- [修改说明：相对上游分支 v1.1.0](docs/UPGRADE.md)
- [兼容性与支持范围](docs/COMPATIBILITY.md)
- [已知限制](docs/LIMITATIONS.md)
- [更新日志](CHANGELOG.md)
- [使用规则](RULES.md)
- [许可](LICENSE)

遇到问题去 [Issues](https://github.com/Sa1ted-Fi5h/better-qq-bridge-plus/issues) 提，附上版本、复现步骤和相关日志片段。贴日志之前先检查有没有 QQ 号、群号、Cookie、访问令牌、聊天内容，这些都不该出现在公开的 issue 里。配置文件和 `state/` 目录整体也不要上传。

最后再谢一次上游作者 Derpyu520、分支改进版作者 adj18311，以及所有给 qq-bridge 贡献过代码、文档、issue 的人。这个项目能省下大量摸索的时间，靠的是他们把路先走了一遍。
