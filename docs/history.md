# agent-bridge

> **归档说明**：本文是历史记录归档，混有 Node 版时期、已退役或未移植功能（MCP、飞书/钉钉、Firefox 等）的实现细节与实测笔记，仅供追溯。当前功能状态以 [README.md](../README.md) 和代码为准；本文与 README/代码冲突时，以 README/代码为准。agent 接入用法见 [skills/agent-bridge/SKILL.md](../skills/agent-bridge/SKILL.md)。

无模型的本地 Hub：通过 Browse 扩展遥控你自己浏览器里已登录的 **hark.com / muse.ai**，以「站点任务」为中心收发消息、读转录、改名/归档/删除，提供 Web 控制台。

**一个 2.4 MB 的 `agent-bridge.exe`，两个角色**：不带参数 = supervisor（单实例、健康检查、挂了重启、**自动更新**）；`--hub` = hub 本体。Rust 实现，运行时不需要 Node（Node 只在 CI 里做 JS 语法检查）。仓库里已没有 Node hub 的源码；下文若提到 `src/*.ts`，那是 Node 版时期的历史记录。

## 功能状态（Rust hub，以代码为准）

✅ 已实现 · 🟡 已实现、待实机验证 · ❌ 未移植（Node 版有、Rust 版没有）。下文的长篇记录含 Node 版时期的实现细节，与本表冲突时以本表为准。

| 功能 | 状态 | 说明 |
|---|---|---|
| supervisor（单实例、健康检查、退避重启）+ hub + 系统托盘 + 自更新 + install.ps1 | ✅ | 托盘菜单「复制 Dashboard URL」为 🟡 待实机验证 |
| hark.com / muse.ai：任务列表、打开、发送+等待回复、转录（含向上加载历史）、activity / 额度 blocked | ✅ | 经 Browse 扩展驱动已登录的 Chromium 标签页 |
| muse 新建 side chat、重命名 / 归档 / 恢复归档 / 删除 | 🟡 | hark 页面上没有这些操作，`caps` 全 false |
| 审批 / 选择卡片代点（`decide`） | 🟡 | 未在真实 hark 审批上验证（见下文） |
| Web 控制台：对话 / 配置 / 诊断 / 节点、SSE、主题、响应式 | ✅ | 配置表单可保存，「保存并重启 hub」/「重启 hub」（`POST /api/restart`，🟡 待实机验证）；「重载渠道」是空操作（渠道未移植） |
| 控制台多 tab 钉选会话（≤8，跨站点/节点）、agent 状态栏、lastPing、需重新登录横幅 | 🟡 | |
| 附件上传（控制台 multipart，附件按钮 / Ctrl+V 粘贴图片与文件 / 拖拽到对话区，图片芯片带缩略图）/ 附件下载 / 停止生成（`/api/session/stop`） | 🟡 | 粘贴/拖拽 v0.3.66，待实机验证 |
| HTTP API：`/api/ask`、`/api/tasks`、`/api/session/*`、`/api/status`、`/api/config`、`/api/health[/browser]`、SSE | ✅ | `/api/simulate` 未移植，回 501 |
| 多浏览器（Edge / Helium / Chrome 等 Chromium，`站点@浏览器`） | ✅ | 每浏览器每站点一个标签页，重复标签自动清理 |
| 多机有向远程访问（访问链接、远程站点读写；PIN 配对 v0.3.61 删除） | ✅ | 见下文「多台机器」；v0.3.59，待实机验证 |
| 页面心跳 `heartbeatSeconds`、等待回复防睡眠 `preventSleep`、relay 保活 `heartbeatMinutes` | 🟡 | |
| CI（`.github/workflows/ci.yml`：JS 语法检查 + `cargo check` / `cargo test`） | 🟡 | 待首次在 GitHub 上运行验证；打包/发版仍是 release.yml |
| **MCP**（`POST /mcp`） | ✅ | Streamable HTTP、无状态；工具 ask/list_tasks/read_transcript/send/status/create_task/decide，接入见 SKILL.md §0 |
| **飞书 / 钉钉** IM 通道（含 `/tasks` `/use` 等指令） | ❌ 未移植 | `channels:` 配置段只解析不生效 |
| **Runner** 渠道、**stdin REPL**（`console` 渠道） | ❌ 未移植 | |
| **主动通知**轮询推送、**孤儿标签页**提醒 | ❌ 未移植 | `notify:` 配置段只解析不生效，`/api/status.notify` 恒为 null |
| **Firefox**（BiDi 路线） | ❌ 未移植 / 已退役 | 只支持 Chromium 系 + Browse 扩展；下文 Firefox 记录为历史 |
| pi 扩展命令（`/muse` `/hark` 等） | — | 不在本仓库（本机 `~/.pi` 扩展）；其依赖的 `/api/ask` 与 MCP 入口（上一行）均已实现 |

## 前置
- Windows 10/11 + PowerShell 5.1（系统自带）；**不需要 Node**
- 一个 Chromium 浏览器（Edge / Chrome / Helium…）+ **Browse 扩展**，并在里面登录 hark.com、muse.ai
- 从源码构建才需要 `cargo`；Release 里有现成的 zip

## 安装（推荐：一条命令）
以普通用户开 PowerShell：
```powershell
irm https://raw.githubusercontent.com/o3ku/agent-browse-bridge/main/install.ps1 | iex
```
[install.ps1](install.ps1) 会依次做完（每步已完成就跳过，可反复运行）：
0. **如果已有 agent-bridge 在跑**，先问「stop it and continue? [Y/n]」——不答就什么都不改；`-Force` 不问直接停。停的时机很重要：Windows 上不能覆盖正在运行的 exe
1. 从 GitHub Releases 下载最新版，装到 `%LOCALAPPDATA%\agent-bridge`（`-Dir` 改位置；在解压好的 zip 里跑 `./install.ps1` 就不下载）
2. **检查 `browse.exe`**：没有就调官方安装器 `https://opencode.ai/browse/install.ps1`（`--no-setup`，只装二进制）
3. **检查 Browse 扩展**：`browse status --json` 看到扩展已连到浏览器就过；否则打开 Chrome 应用商店页面，并 `browse install --wait-seconds 180` 等你装好配对（等不到也继续，hub 启动后会自己重试）
4. 生成 `config.yaml`（从 `.example` 复制，**自动生成固定 token** 写进 `web.token`，控制台地址从此不变；已有的 config 不动）
5. 开机自启：`AgentBridge.vbs` + `agent-bridge-root.txt` 放进 Startup 目录；若别的目录已占了自启位且仍是有效安装，**保留它并提示**，不抢
6. 立即启动 hub（supervisor，隐藏窗口），等到 `/api/health` 回 ok，打印控制台地址

`-Uninstall` 删 Startup 条目并停掉进程（文件留着）；`-NoStart` / `-NoAutostart` 用于测试或第二份安装；`-Force` 跳过停进程确认。

### 手动 / 从源码
```sh
cd rs/hub && cargo build --release          # -> rs/hub/target/release/agent-bridge.exe
copy config.yaml.example config.yaml        # 填 web.token；站点/标签页 id 见下
agent-bridge.exe --hub                      # 只跑 hub（前台）
agent-bridge.exe                            # supervisor：拉起自己的 --hub 并守护（开机自启用这个）
```
启动日志会打印 `web console: http://127.0.0.1:3220/#token=…`。开机自启在 Release 布局下就是把 `AgentBridge.vbs` 复制到 Startup、旁边放一个写着安装目录的 `agent-bridge-root.txt`（install.ps1 第 5 步就是这么做的）；VBS 在安装目录找 `agent-bridge.exe`，在 git checkout 里找 `scripts\agent-bridge.exe`。supervisor 读 exe 同目录的 `hub-cmd.txt`（空 = 守护自己）。

### 更新
hub 启动 30 s 后及之后每 6 h 查一次 GitHub Releases；控制台页头显示 `v0.2.4`，有新版本时变成 `v0.2.4 → v0.2.5` 的胶囊并出现提示条。点它 → hub 从 Release 下载 `agent-bridge-<ver>-windows-x86_64.zip` → 解出 exe 写到 `agent-bridge.new.exe` → 留下 `agent-bridge.update` 标记 → supervisor 发现标记后 kill 子进程、把 `.new` 换成 `.exe`、重启 hub（实测 0.2.2 → 0.2.3 **17 s**，含下载；控制台 4 s 后自动刷新）。
公开仓库不需要任何配置。**私有仓库**要配 `web.releaseToken`（或环境变量 `AGENT_BRIDGE_RELEASE_TOKEN`，一个有 repo 读权限的 GitHub token）：GitHub 对匿名请求一律 404，且 `browser_download_url` 对私有仓库永远 404，所以下载走 `api.github.com/…/releases/assets/<id>` + `Accept: application/octet-stream`（两条路径代码都走，有无 token 自动切换）。
CI：每次 push / PR → [ci.yml](.github/workflows/ci.yml)（windows-latest：`node scripts/check-js.mjs` 查 `page/**/*.js` 与控制台内嵌 JS 语法，`cargo check` + `cargo test`）；推 `v*` tag → [release.yml](.github/workflows/release.yml) 构建（`--locked`，改版本号记得让 Cargo.lock 跟上）、冒烟（`--hub` 在 :3299 回答 health）、打包（exe + page + public + config.example + scripts）、发 Release。首个正式包是 `v0.2.5`（0.2.0–0.2.3 是验证更新链路时的中间版本，可删）。公开仓库匿名更新实测 0.2.3 → 0.2.4：32 s。

## Web 控制台（单文件 HTML，无前端依赖）
启动后日志打印带 token 的地址（可用 `web.token` 或环境变量 `AGENT_BRIDGE_WEB_TOKEN` 固定 token）。仅监听 127.0.0.1，API 需要 `Authorization: Bearer <token>`。
| 页签 | 功能 |
|---|---|
| 状态 | Browse relay / 扩展 / 浏览器；各渠道连接状态；标签页；每个会话的绑定与已见会话；运行时长 |
| 布局：顶部 tab = 状态 / 对话 / 日志 / Browser 调用（带未读计数，打开即清零）/ 渠道配置；原来的底部日志条已移除；高度不再是 `calc(100vh - Npx)` 估算：body → main → section → .debug 是一条 flex 列，对话列始终贴到视口真实底部（手机上 body 高度跟随 `--vvh` = visualViewport.height，键盘弹出时随之收缩）。对话标题栏「☰ 隐藏列表」可收起左侧任务列表让对话占满宽度（持久化 `agent_bridge_hidelist`；手机上列表与对话本就互斥，不显示该按钮）。Browser 调用面板显示所有 relay 调用：发送引起的带 chatKey（鼠标悬停工具名可见），控制台自己的读取/状态轮询不带 chatKey，一律显示。

对话 | **以站点任务为中心**：左栏按 hark.com / muse.ai 分组列出任务（IM 会话以标签形式挂在所绑定的任务上）；选中即加载该任务在网页上的对话（角色/时间/日期分隔/附件芯片），向上滚动自动加载更早历史（localStorage 缓存，避免重复读取）；底部输入框直接发送；底部“日志 / Browser 调用”面板默认折叠，点开展开为两个 tab |
| 渠道配置 | 表单编辑 config.yaml（渠道开关、飞书/钉钉凭据、白名单、默认任务、tracker、端口），保存生效（渠道相关项要等渠道移植后才起作用，「保存并重载渠道 / 仅重载渠道」目前是空操作）；密钥以掩码显示，掩码或留空 = 保留原值 |

主题：页头 ☀/☾ 切换 Light / Dark，跟随系统偏好，选择记在 localStorage。

局域网访问：`web.host: 0.0.0.0`（默认 127.0.0.1 仅本机）。启动日志会列出每个网卡的可访问地址，例如 `http://192.168.1.100:3220/#token=…`。首次需放行 Windows 防火墙（管理员 PowerShell）：
```powershell
New-NetFirewallRule -DisplayName 'agent-bridge console (TCP 3220)' -Direction Inbound -Action Allow -Protocol TCP -LocalPort 3220 -Profile Private,Public -RemoteAddress LocalSubnet
```
安全边界：控制台只监听 3220，**不带 token 或 token 错误直接显示 403 页，不弹输入框、不重试**；API 必须带 token（URL 片段 `#token=` 不会发给服务器）；Browse relay 19988 始终只绑 127.0.0.1，不会暴露到局域网。token 在 HTTP 下是明文，只在可信局域网使用；要收回时改回 `host: 127.0.0.1` 并重载。

过程信息：`/api/session/read` 附带 `activity: {text, busy}`——hark 读输入框上方 `[data-testid=live-run-pill]`（run narration，如 "Using my computer"、"<任务>: Waiting for the build to finish"，旧标签带 aria-hidden 会先剔除；没有时退回消息气泡里的 `[role=status]` 如 "Waiting for connection"），muse 只有 `hatch-chat-typing-indicator` → "正在输入"。控制台等待回复的气泡显示当前活动文案，并把最近几步以 "A → B" 列在后面。

按钮语义：选中任务即让站点标签页切换到该任务（导航现有标签页，不开新页），期间显示“正在让浏览器页面切换到这个任务…”；只有你自己把浏览器标签页导航到别处时，才出现“切回此任务”横幅。对话标题栏不再有「在页面上打开」「刷新」按钮；任务列表标题栏「刷新」保留（重新列举任务，列表不自动重拉，因为列举要打开 hark 抽屉 / muse 侧栏）。自动刷新：对话转录在对话页可见时每 5 秒轮询一次（发送后等待回复期间 3 秒），SSE reply 事件也会触发；状态栏每 5 秒。`Sessions.read` 不走站点锁（发送后等回复会持锁数分钟，否则轮询会被卡住）。

发送反馈：点发送后控制台立刻上屏自己的消息（乐观副本 `local:true`，页面里的真身出现后按文本/附件名匹配替换），并显示「正在输入」三点气泡；期间每 3 秒轮询转录，直到该消息之后出现助手回复（或 15 分钟超时）停止，SSE reply 事件也会触发刷新。

输入框：复刻 muse.ai 的 composer（32px 圆角半透明外壳 + 36px 背景模糊 + 浮层阴影、左侧 32px 圆形附件按钮、15/24 文本、有内容时才出现的 32px 圆形发送按钮，Enter 发送 / Shift+Enter 换行，自动增高到 192px）。

响应式 / iOS：≤760px 单列——任务列表与对话互斥（选中任务进入对话，标题栏「‹ 任务」返回），头部两行、隐藏路径/运行时长；触摸设备输入框 16px（iOS 对 <16px 的输入框聚焦会自动放大）、图标按钮 36px；`viewport-fit=cover` + `env(safe-area-inset-bottom)`；列高 `calc(var(--vvh) - 190px)`，`--vvh` 跟随 `visualViewport.height`（iOS 弹出键盘不改变 vh），支持 `dvh` 的浏览器用作回退。未使用 iOS 15 不支持的 API（无 `.at()`/`structuredClone`/`:has()`/`<dialog>`；`backdrop-filter`/`mask-image` 带 `-webkit-` 前缀，flex `gap` 需 iOS 14.1+）。用 Chromium 390×844 触摸仿真验证过布局，未在真机 WebKit 上验证。

任务切换竞态：readTx/loadOlder 在 await 前记住 `selected`/`tx`，返回后若已切换任务则丢弃结果（之前慢读取会把 muse 的消息追加到刚切过去的 hark 窗口，并写进缓存——缓存键升到 tx4）。附件芯片：名字单独放 `.nm`（省略号截断，芯片最宽 520px），“打开/下载/预览” 不再被挤到下一行。

转录合并：控制台缓存与页面窗口的重叠按 id 或模糊键（角色+日期+时间+附件名+正文前 50 字）识别；重叠之后不再保留缓存尾巴（那是页面已重绘/丢弃的旧渲染），所以 Hub 对某条消息的解析改进（如 summary 卡从空变成正文）不会出现两份。缓存键 `agent_bridge_tx3_…`。

当前打开高亮：`/api/status` 带 `current`（每站标签页正在显示的任务，`adapter.currentTask()` 读页面 URL/DOM，不走站点锁、6 秒超时），控制台任务列表里对应项加 `●` 标记与底色（与选中态独立）；不在列表里的显示为“页面当前显示：…”。hark 项目页本身不显示项目名，但抽屉每行有 `data-project-id`，`listTasks` 据此给每个任务补上 URL（`showsTask`/`openTask` 也因此可以按 URL 精确判断）。

节省往返：`/api/session/open` 直接带回转录+activity（控制台选中后不再另发一次 read）；`read` 先取页面转录签名（行数+末行长度/id），未变化且不忙时返回 `unchanged:true` 不重读全文，控制台不重绘不重写缓存；`readState` 只返回计数与用户消息之后的文本（原来每 3s 把整段转录文本搬回来）；同一站点快速连续选中时，排队的旧 open 在拿到锁后发现已被更新的选中取代就不再驱动页面；控制台标签页隐藏时暂停转录/状态轮询，回到前台立即读一次；muse 的 typing indicator 不再被当成一条空消息。

页面加载次数：hark 的项目列表面板（`[data-project-id]` 行）在 /chat 和项目页都已渲染，`listTasks` 直接读 DOM，不再点「Projects」（那个点击会导航到上次项目再导航回来）；控制台选中任务时带着 URL，`resolve` 不再触发列举；`ensureReady` 的 `waitComposer` 探 `readyState|composer`，页面加载中或 relay 忙时耐心等待（45s），只有页面 complete 且 15s 内一直没有输入框才 reload。实测：刷新任务列表 0 次页面加载，切换 hark 会话每次恰好 1 次（目标项目页本身），muse 0 次（客户端路由）。

授权（审批）卡片：hark 的转录行 `data-entry-kind="ask"`（bundle 里 `kind:"ask"`，`displayHint` ∈ secure_screen / secret_fill_approval / …）是代理在等用户授权的请求，行内按钮是可选项。转录里它成为一条带 `approval:{messageId, summary, options}` 的助手消息，`PageState.approval` 只在仍待回答（按钮可用）时出现。控制台渲染成卡片，点按钮 → `POST /api/session/decide {site,name,messageId,option}` → 适配器用快照 ref 做可信点击（找不到 ref 时 DOM click 兜底）。IM：等待回复时发现 approval → 停止等待、推送「🔔 请求授权：… 选项：…」，该会话下一条消息若是「同意/允许/批准/yes/approve」或「拒绝/不同意/no/deny」或某个选项名，Hub 代点并继续等回复；其它文字则提示先处理授权。**未在真实 hark 审批上验证**（2026-12-11 hark 月度额度用尽，12-18 重置）。

muse 的选择（choices）：助手消息末尾的全宽虚线按钮（「本地修 / 先放着」」这类，无 testid/aria-label，判定 = 气泡内 `button.rounded-10.w-full` 且父容器 `items-stretch`），点一个 = 以用户身份把该文案发出去；之后整组禁用、被选中的带 `data-selected=true`。转录里该消息带 `approval{kind:'choice', options, selected?, yesOption=第一个, noOption=最后一个}`；`readState.approval` 只在它是转录最后一条且未回答、页面不在生成时出现（选项还在 "Loading options" 时算 busy）。`decide()` 先 DOM click、9 秒内没变成已选再用快照 ref 可信点击，返回被选文案作为等待回复的 marker（回复跟在这条新用户消息后面）。IM：🔔「请你选择」带全文和选项，「同意/拒绝」= 第一个/最后一个选项，也可直接回选项名；回别的文字则当作正常消息发给代理（选择不是闸门）。回复定位改为「基线（发送前最后一条用户消息 id）之后的第一条相应用户消息」，避免把更早的同文案消息当成刚发的那条。

历史消息的读法（muse）：页面刷新后从历史加载的气泡在 `.sr-only` 里带一份屏幕阅读器副本（"Assistant message: <正文>"），`textContent` 会把它带出来（控制台里每条前面多一截、回复正文翻倍）。现在 `textOf()` 取可见文本，没有可见文本时才用副本去掉标签前缀；悬浮操作条的 aria-label（React / Reply / More options…）也不再进入回复。

**同一标签页一次只跑一个调用**：Browse relay 对同一 tab 的并发调用直接报 "is busy: another call is running in that tab"。控制台轮询读取不持站点锁，会和 Hub 自己的发送/跟踪撞车（实测一次发送就这样失败过）。`BrowseClient.call` 现在按 tab 串成链（先到先得），遇到 busy 再按 200ms–1s 退避重试最多 8 秒。

muse 的外链经过跳转器 `https://l.meta.ai/?u=<编码后的地址>&h=…`：`directLinks()` 在文本、附件名/链接、回复离开页面的地方统一换成直链（只认 `l.meta.ai` 这一个 host，解不出 http(s) 地址就原样保留）。

显示设置（仅桌面）：表头的「气泡 520/640/760/960」改 CSS 变量 `--bw`，气泡、选项卡片、附件芯片和对话栏宽度（`--bw + 248px`）一起变，按浏览器存 localStorage；手机上该项隐藏，气泡仍按屏幕百分比。Browser 调用记录：时间、工具名、耗时固定单行，只有参数列在内容长时才换行。

【Node 版工具，不在本仓库】`scripts/readstate-check.ts`：不发消息，直接把 muse 适配器的 activity / readState / readTranscript 页面 JS 跑在真实标签页上（`npx tsx scripts/readstate-check.ts <marker> [baselineId]`），改适配器后先跑它。

额度/付费墙：两站 `activity()` 用 `elementFromPoint` 探输入框中心是否被别的元素盖住，盖住且文本含 limit/upgrade/reset/quota 等 → `activity.blocked` = 那段文案；控制台显示红色横幅并把输入框占位改成「暂时无法发送」；`send()` 先查 blocked，直接抛「无法发送——<原因>」（之前会表现为 fill 聚焦失败，等 10 分钟超时）。发送现在有确认：提交后 8 秒内转录必须出现新行且含该文本，否则重试一次，再失败就报错。Hub 处理消息的异常现在同时进日志并以 ⚠️ toast 显示在控制台。

**消息日期**：`TranscriptMessage` 现在带 `date`（"Dec 11"，非当年带年份）、`time`（"9:32 PM"）和 `ts`（能算出来时的 epoch）。hark 每条消息有 ISO `datetime` 属性，直接用（表头只写 "Yesterday" 也能得到真实日期）；muse 的分隔条今天显示 "7:38 AM"、之后显示 "Dec 11, 9:32 PM"，`parseDisplayTime()` 两种都解析成日期（纯时间按今天算，算出来在未来一小时以上就算昨天；带月日算出来在未来一天以上就算去年），所以消息 id 跨天也稳定。控制台：每个时间组一行表头「Dec 11, 9:32 PM」（日期和时间同一行），不再在每条气泡下面重复时间；本地缓存升到 v5（旧的只有裸时间，丢弃）。**`unchanged`捷径**：Hub 对签名没变的页面回 `unchanged:true` + 空列表，控制台自己没有消息时必须带 `full:true`（已做），否则新缓存永远是空的。顺带修了 hark `readState` 里的 `s is not defined`（12-12 审批补丁用了不存在的变量 `s`，应该是 `__sc`——hark 的回复跟踪从那之后一直是坏的，被额度封锁掩盖了），以及 `cleanText` 里粘在正文后面的日期头（"pongDec 11"）。

**会话管理：重命名 / 归档 / 恢复归档 / 删除**（2026-12-15，muse 实装，hark 页面上没有这些操作）：都是**改站点上的真实会话**（hub 不存副本），走站点自己的右键菜单。控制台：任务行悬停出现 `⋯` → 菜单；重命名弹输入框，归档弹确认，**删除要输入会话名才能点按钮**；Main chat 不显示 `⋯`；适配器没有对应方法的站点显示「这个站点不支持」（`/api/status.caps`）。API `POST /api/session/rename{newName}|archive|unarchive|delete`，都走站点锁、之后清任务缓存，删除还会把绑定到它的 IM 会话退回默认任务。
- muse 页面机制（全部实测）：行在侧边栏 `data-testid=hatch-thread-row`，**Radix 右键菜单要用完整指针序列打开**（`pointerdown→mousedown→pointerup→mouseup→contextmenu`，合成 `contextmenu` 单发不够，键盘 ContextMenu 键又会被"行被面板自身覆盖"挡住）；菜单项 Pin / Rename / Archive / Delete；Rename 是行内输入 `hatch-thread-rename-input` + **DOM `keydown Enter`**（trusted press 会报"被覆盖"）；Archive 立即执行无确认（"Successfully archived"）；Delete 弹 "Delete side chat?" 要点 Delete；归档的会话在 `Side chat options → Show archived chats` 视图里，行菜单变 "Restore from archive"，恢复后 **reload** 一次让侧边栏回到正常列表（那个视图是会话内切换，没有可靠的返回按钮）。
- **同名会话**：muse 允许两个 side chat 同名，而 hub 按名字寻址；`listTasks()` 给第 2、3 个加**稳定序号** `Set up Muse.ai mail #2`（控制台显示成 `(2)`），**绝不用行尾的时间 caption**（`22m → Thu → Nov 28` 天天变，会把绑定/通知/threadUrls 全部打乱——第一版就犯了这个错）。页面侧 `splitOrdinal()` 剥掉 `#N` 取第 N 行（`sideChatRef`、`openRowMenu`、`unarchive`、`delete` 都走它）；`openTask` 打开行用完整指针序列（面板自己的容器盖住行的下半，trusted click 报 covered），打开后 URL 进 `threadUrls`，之后直接按 URL 导航。
- `BrowseClient.click/press` 第二个参数现在既接受快照 ref（`e12`）也接受 CSS 选择器。
- **别名类改名的教训**：任何“hub 给页面名字加东西”的方案都要先问三句：页面匹配怎么办、这个后缀会不会随时间变、真实名字里有没有同样形状的东西。稳定序号 + 只在匹配时剥离是唯一没副作用的。
- **代码评审修的 5 处同步缺陷（2026-12-15 下午）**：
  1. **hark `readState` 改结构化行**：原来拿 body 全文 `lastIndexOf(needle)` 再 `cleanText()` 剥时间戳——回复里的 "12:42" 会被当时间戳删掉（muse 那次 "15:45" 变空、追踪器超时是同一类 bug）。现在按 `._1rkfhlb6` 行 + `data-message-role`/对齐判角色，`after` 只收用户行之后、**下一个用户行之前**的助手行（hark 一条回复常拆成「写好了…」+ 正文两行，之前会把后面别的用户消息也拼进来）；`send()` 记 `baseline` 行 id，`readState` 只从它之后找。
  2. **muse `readState`/`readTranscript`/`signature` 只认消息行**：`[role=log]` 里还有日期分隔（`.text-center`）、typing 指示器、`chat-pagination-spinner-slot`（翻页失败时是「Something went wrong」错误框，之前被当成一条助手消息）。`hasRoles` 时只收 `data-message-role=user|assistant`。
  3. **muse `busy` 误判**：`[data-hatch-connection-status-announcer]` 是常驻的 sr-only 状态「MaoMao is idle」，之前算进 `statuses` → `busy` 永远 true → `session.read` 永远不走 `unchanged`、追踪器 `quiet` 永远归零。`activity()`/`readState()` 都排除它；`readState.busy` 补上 `typing`。
  4. **signature 用内容哈希**：两边都改成「行数 | 最后 3 行文本 FNV 哈希 | 末行 id」，最后一条被编辑/流式长度不变也能察觉；之前「末行文本长度」太粗。
  5. **控制台 `mergeTx` 的 `fkey` 不再截断 50 字**：同一分钟内两条前 50 字相同的消息会被去重掉一条。
- **同名会话的身份（续）**：`#N` 标签只在 `listTasks()` 生成时登记到 `ordinals`（名字 → 基名 + 行号），页面侧一律查这张表；真实叫「Foo #2」的会话不再被误剥。行操作（改名/归档/删除）前 `prepareRowTarget()` 先把该会话打开（URL 入缓存、行带 `aria-current`），右键菜单按 **active 行** 定位而不是行号（侧栏顺序随活跃度变）；两条同名又都没打开 → 明确报「无法确认是哪一条」而不是猜。`listTasks()` 用页面 active 行 + 当前 URL 给同名组重新分配 URL；改名撞名时不覆盖对方的 URL。删除验证改「同名行数减少」。
- **归档/恢复的两个坑**：① 被 archive 的线程页面**没有 composer**，`ensureReady()` 会 reload → 「composer not found after reload」，之后 `listTasks` 返回空；现在 thread 页无 composer 直接回 Main chat，archive 完也主动离开。② 恢复归档时该会话不在列表里，`resolve()` 会抛「没有任务」——`unarchive` 改为直接用传入的 name/url 构造 Task；归档区行标题是原名，输入「Name #2」也能匹配。

**输入框与会话列同宽**（2026-12-15）：`.col .ft`（composer 容器）和 `.pending` 用与 `.txcol` 相同的 `max-width:min(calc(var(--bw) + 248px),100%)` + `margin:0 auto` + 相同的水平 padding（24px / 移动端 10px），所以输入框的左右边缘和上面的气泡列严格对齐，并随顶栏的宽度选择器一起变。

**顶栏**：`● agent-bridge | 控制台  ·  运行 2h 15m` + 分段式页签（对话 · 配置 · 诊断）；「诊断」页上面是状态卡片，下面左右分栏是日志 | 调用记录（各带「清空」）。三张卡：Hub（relay 连接 · 配置文件 · 主动通知）占 4 列、渠道与会话（渠道连接表 + 会话→任务绑定表）占 8 列同在一行，标签页整行；≤1500px 半宽、≤820px 全宽+ 右侧三个小控件：🔔 通知（开启后高亮）、气泡宽度（纯数字）、☀/☾ 主题（图标即当前主题，悬停看提示）。配置文件路径挪到「状态」页的「Hub 与 relay」卡片；桌面 48px 单行，≤820px 时页签独占第二行。整体：12px 圆角 + 柔和阴影、细滚动条、键盘焦点环、任务列表按站点拆成 hark.com / muse.ai 两张卡片（各自带条数和 ↻ 刷新），没有「任务」总标题，更新时间在列表底部小字。

**诊断页「标签页」卡片**：列出 Hub 管着的站点标签页（muse / hark，带「站点」标签、Edge 标签组名、常显/常开/借出中）和 relay 看得到的其他标签页（含本控制台页，带「控制台」标签），非站点标签页每行有「关闭」按钮 → `POST /api/tabs/close {tab:<数字 id>}`（只收数字 id，站点标签页不可从这里关）。不自动关：控制台本身就开在浏览器标签页里，按地址自动关会误伤。

【Node 版，未移植】**stdin REPL 通道**（渠道 id `console`，`you>` 提示符）只在交互式终端里启动（`npm run console` 或手动 `npx tsx src/index.ts`，判定 `process.stdin.isTTY`）；supervisor 拉起的 Hub 没有终端，不再注册这个通道，诊断页「渠道」卡片在 IM 启用前显示「无」。

**Firefox 上的并发 = 同一条 BiDi 连接（重复发送的根因，2026-12-15）**：BiDi 一条连接一次只跑一个命令；同一 Firefox 里 muse 的 send 排在前面时，hark 的 send 确认轮询（`signature()` + `readState()`）在 8s 窗口内得不到回答 → `waitFor` 把异常当"还没到" → **第二次 fillSubmit → 重复消息**。两层修：① `BrowseClient.call()` 对 `tabBrowser` 已知的 tab 再按 **浏览器** 链一条（`tabChains['browser:<id>']`），同一 Firefox 的两个 tab 不再并发；② hark/muse 的 `send()` 重试前先 `readState().sawUser`，页面已有这条就当成功（读超时不该让用户吃一条重复）。
**muse 在 Firefox 上发不出去（未解决）**：`fill+submit`、`press Enter`、点它自己的 Send 按钮都一样——气泡永远 "Still sending"（`aria-busy=true`），**没有任何 fetch/WS 发出**（Edge 上发送会打 `/api/hatch/vm/wake`，Firefox 上从未调用），bundle 里没有 `navigator.webdriver` 字样。读完全正常（40 条、markdown 都有）。结论：Firefox 的 muse 只读；要发用 Edge 的 muse。Firefox 的 hark 发送正常，且**额度独立于 Edge**（那边 9% 已用，Edge 那边已耗尽）——所以是两个不同账号或不同额度池。

**muse 选择改为「点了就发」**（2026-12-15）：muse 改了交互——点选项按钮**不再自动发消息，只是把选项文字填进输入框**，要用户自己回车（页面实测：输入框里躺着上次点的「推分支，跑 macOS verify」，选项仍 pending）。hub 的 `decide()` 现在是：点按钮 → 等 4s 看页面自己发没发（兼容旧行为）→ 输入框里正好是选项文字就 `press Enter`（用 `browse press` 不用 `fill`，fill 会替换内容）→ 等 `data-selected`。控制台点选项 = 直接发出。

**hark 表格卡片**（2026-12-15）：hark 的 "16 封未读邮件" 这类回复是 `data-testid="table-card"`（artifact card），正文不是 `<table>` 而是 CSS grid 的 `<span data-column=N>`（行主序，列数在 `style="--x: repeat(N, auto)"`，首行是表头），标题在 `[data-testid="card-title-stack"]`。`readTranscript` 把它重建成 `<p><strong>标题</strong></p><table><thead>…</thead><tbody>…</tbody></table>`（单元格文本转义），走和 summary-card 一样的 `sanitize` → 控制台 `.bubble.md table` 渲染；IM 文本版是制表符分隔的行。缓存键 v7。
**「等待回复…」不再卡住**：控制台 `clearAwaited()` 在新鲜读和 `unchanged` 读两条路径都跑（原来 unchanged 提前 return 会跳过清除）；`isOurSend` 容忍页面上粘在正文后的时钟戳（`查 gmail 未读1:45 PM`）。
**页内 JS 转义铁律**（这次踩了三回）：TS 模板字符串里的页面 JS，正则里的 `\/` 要写成 **`\/`**（三道：TS 吃掉一道 → 页面拿到 `\/`），写 `\/`（两道）会被 TS 收敛成 `/` 直接结束正则；字符串字面量里的 `\t`/`\n` 要写 **两道**。改完用 `new Function(expr)` 本地 parse 一遍再重启。

**muse 回复的 markdown 格式**：muse 把回复渲染成真正的 HTML（`<div class="… flex flex-col gap-5"><p>…<strong>…</strong>…<ul><li>`），之前 `textOf()` 只拼文本节点 → 控制台一段没格式、换行全丢。现在 `types.ts` 的 `RICH`（共享页内 JS：`sanitize()` 白名单 + `htmlToText()` 保留段落/列表换行 + `richRoot()` = 气泡内所有块元素的最低公共祖先）让 muse 助手消息带 `html`（控制台 `.bubble.md` 渲染），`text` 带换行（IM 端飞书也按行显示）。纯文本气泡（无块元素，如历史加载的 `.sr-only` 消息）走原路径。hark 的 summary-card 用同一个 `sanitize`。本地缓存升到 v6。

**muse 投递状态不入正文**：用户气泡下面的 `.text-caption-1` 小字（Still sending / Sent / Failed）是站点的投递状态，`textOf()` 跳过它；之前「状态如何Still sending」就是这样粘进正文的（消息 id 随之变化，还会让同一条消息重复出现）。hark 没有这种元素。

**不打断选区**：状态卡片（relay / 渠道 / 标签页 / 绑定）只在内容变化时写 DOM（`setHtml`/`setText`），「上次 Ns前」相对时间由 1s 定时器只改那个 span；对话区 `renderTx` 先算一个可见状态 key（消息 id/文本/附件/审批、显示标志、等待状态、已决定的审批），没变就不重建，只原地更新 typing 文字和输入框占位；日志 / 调用记录只在本来就贴底时才跟随新行。实测 12s 内 1 次对话轮询 + 2 次状态轮询，405 字选区完好、行节点未被替换。

**Hub 日志落盘**：`bus.sink` 把每条 `bus.log` 写到 stdout → supervisor 收进 `logs/hub-<日期>.log`（之前只有启动横幅，Hub 死掉的原因查不到）；`unhandledRejection` / `uncaughtException` / `main()` 失败带时间戳打 `fatal` 后 exit 1；supervisor.log 记 `hub exit code=… after Ns`。

**Edge 会话恢复的孤儿页**：Edge「继续上次打开的页面」会把历史标签页原样带回，Browse 不认它们（新 tabId、无 debugger），`tabs close` 对它们无效；**扩展的接管入口只有一个：用户站在那个页上点工具栏的 browse 按钮（`chrome.action.onClicked` → `toolbar.clicked`），没有 URL 匹配、没有「接管全部」**，这是它的安全边界。Edge 的 UIAutomation 只暴露标签标题和用户起的组名（没有 tabId / URL），所以 Hub 自己的页和恢复的孤儿页在脚本眼里**无法区分**——按标题关过一次，把 Hub 的页一起关了。Node 版 `src/orphans.ts`（**未移植**，Rust hub 没有孤儿页提醒）：启动 45s 后及之后每 10 分钟，用 `scripts/count-site-tabs.mjs`（UIAutomation 数「Chat · Hark / Chat — 豆包」标题的标签页）和 `browse listTabs()` 的数量比对，多出来的只**提醒**（控制台 toast + 浏览器通知 + 日志「Edge 恢复了 N 个旧的站点页面，请在 Edge 里关掉」），不动手关。

【Node 版，未移植】**Runner 渠道**（`src/channels/runner.ts`，config `channels.runner: { enabled, missions: [id…], allow, cli }`）：Runner 没有 mission 外进程可读的 inbox（`msg read` 仅成员可用），但 `mission feed <id> --watch --since <offset> --types message` 对外部开放、按行推 JSON，`msg post --mission <id>` 以用户身份写 feed。渠道跟指定 mission 的 feed，消息里含 `@agent-bridge` 即为命令，正文 = mention 之后的文本（`hey @agent-bridge /tasks` → `/tasks`；`/tasks @agent-bridge` 亦可）；chatKey `runner:<mission>`，每个 mission 独立绑定任务。回复 `msg post`（发信人是成员 handle 时带 `--to`，`human` 则直接进 feed）。**Runner 拒绝开头的 `@<非成员 handle>`**（"is not a message recipient"），所以触发词必须放句中；要想用 `@agent-bridge` 开头，把 Hub 注册成 crew 成员。启动时先取各 mission 的最新 offset，历史不当命令重放；feed 结束（mission 归档/停止）10s 后重连。端到端实测：`hey @agent-bridge /tasks` → 2s 回任务列表。

【Node 版原文；Rust hub 已移植为 `POST /mcp`，工具集见文首表】**Hub 自带 MCP**（`src/mcp.ts`，`POST http://127.0.0.1:3220/mcp`，Streamable HTTP、无状态、JSON body，鉴权同控制台 Bearer）：任何会说 MCP 的 agent 配一个 URL + token 就得到 `list_tasks`（带 主对话 / project / side chat 标注）/ `chat({text, site?, task?, timeoutMs?})` / `read_task({task, site?, limit?})`（把浏览器切到该任务并返回最近 N 条转录，默认 12、最多 60，每条截 600 字）/ `list_sessions`。`chat` 发一条并等回复（Hub 内部 `ask()`：先 router.set 绑定再 hub.handle，收集回复后返回，`outcome` done|timeout，上限 15 分钟），和 `POST /api/ask` 共用同一逻辑。接入：pi `~/.pi/agent/mcp.json` → `{"url":"http://127.0.0.1:3220/mcp","headers":{"Authorization":"Bearer <token>"}}`（已配）；Claude Code `claude mcp add --transport http agent-bridge http://127.0.0.1:3220/mcp --header "Authorization: Bearer <token>"`；Codex `~/.codex/config.toml` → `[mcp_servers.agent-bridge] url = "http://127.0.0.1:3220/mcp"` + `http_headers`。只支持 stdio 的 agent 用 `scripts/mcp-server.mjs`：stdin/stdout ↔ `/mcp` 的薄代理（env `AGENT_BRIDGE_TOKEN`），不再复制工具逻辑。另带 agent skill `skills/agent-bridge/SKILL.md`（装到 `~/.agents/skills/agent-bridge/`）：Claude Code / Codex / Droid 等读到就知道入口、token 来源和「默认只读」规则。

**pi 扩展命令（推荐的日常入口）**：`~/.pi/agent/extensions/agent-bridge.ts` 注册 8 个斜杠命令（muse / hark 两组对称），**不经过模型**，直接调 Hub：`/muse <消息>`、`/muse-chat <任务名>：<消息>`（任务名到 `：`/`:`/`|` 为止，含空格用「」）、`/muse-read <任务名> [条数]`（看转录，不发送）、`/muse-tasks`；`/hark <消息>`、`/hark-chat <项目名>：<消息>`、`/hark-read [项目名] [条数]`、`/hark-tasks`。`*-tasks` 只列本站并重新编号。

**当前线程**：每站一个，默认 Main chat。`/<site>-use <编号|名字>` 切换（编号 = `/<site>-tasks` 的编号，列表里当前线程标 `*`）、`/<site>-cur` 查看、`/<site>-main` 回主对话；`/<site> <消息>` 发到当前线程，`/<site>-chat <名字>：<消息>` 发送并切换，`/<site>-read` 不带名字读当前线程（单个数字 = 条数）。`/<site>-use` 和 `/<site>-main` 切换后会把目标线程**最后 2 条上屏**（接的是哪句话一目了然；`/<site>-chat` 不预览，回复马上就来）。**编号是稳定的**：主对话固定 1，其余按名字排序——站点按最近活动列线程，若按站点顺序编号，每用一次都会漂移（实测 SongBird 用过一次就从 3 跳到 2）。状态写进会话条目（`pi.appendEntry('agent-bridge-state')`，`session_start` 时恢复），`/reload`、`/resume` 后保留。pi 命令参数用空格分隔（`/muse-use 3`，不是冒号）。命令输出进 LLM 上下文并落盘（自定义消息 `display:true`），命令行本身不记；所以模型下一轮能看到 muse 的回复。回复用 `pi.sendMessage({customType:'agent-bridge-muse', display:true}, {deliverAs:'followUp', triggerTurn:false})` 进会话：显示成一条消息、进 LLM 上下文、不触发模型回合；等待期间页脚 `⏳ 等待 muse:… 回复…`。token/URL 从 `~/.pi/agent/mcp.json` 的 agent-bridge 条目读（或 env `AGENT_BRIDGE_TOKEN`/`AGENT_BRIDGE_URL`）。在**任何** pi chat 里可用（Runner 或终端），包括 muse role 的 chat——想确定性行为就用命令，想自然语言就用 role 中继。rpc 模式验证：`/muse-read Automation test ping 2` → 1s 转录；`/muse-chat Automation test ping：…` → 发一次、13s 回、零模型调用。测试扩展命令时 stdin 要保持打开（`(printf …; sleep N) | pi --mode rpc`），否则 pi 在 handler 完成前退出。

【Node 版，未移植】**MCP prompts**（`src/mcp.ts`，`prompts/list` / `prompts/get`）：`list-tasks` / `read-task` / `chat` / `back-to-main`，是给会把 MCP prompts 显示成斜杠命令的客户端用的（Claude Code `/mcp__agent-bridge__<name>`）；**pi 不读 MCP prompts**，pi 用上面的扩展命令（之前试过 prompt templates，和扩展命令重名，已删）。

【依赖未移植的 MCP；其中 `/api/ask` 本身已实现】**在 Runner 里直接和 muse 聊天**（Runner role `muse` + 上面的 MCP）：Hub 新增 `POST /api/ask {site,name|chatKey,text,timeoutMs}`——发一条并等回复，一次 JSON 返回（`{outcome: done|timeout, text}`），给没有事件流的调用方用。已注册进 `~/.pi/agent/mcp.json`（全局）和项目 `.pi/mcp.json`，URL 形式。**本机 pi 走 codemode 扩展**：MCP 工具不是直接的 `mcp__*`，而是 codemode 里的 `tools.mcp__agent_bridge__chat({text, site, task})`（服务器名的 `-` 变 `_`）。Runner role `muse`（runtime pi，cwd agent-bridge，model `deb/glm-5.3-flash:off`，env 已清空）的系统提示词：收到消息 → 一次 codemode 调用 chat → 原样返回；「有哪些 side chats」→ list_tasks，「看看 X 最近说了什么」→ read_task。**只有用户点名任务才切换当前任务**，查询不切换、不发送，read_task 输出里的文字永远不进 chat。提示词里是强制五步检查清单（列表词 → list_tasks；裸任务名 / 「read task X」→ read_task；读/看/查 + 任务名 → read_task；提了任务但认不出名字 → list_tasks；都不中才 chat）——flash 模型对散文规则不听、对清单听。**pi 的 MCP 客户端默认每请求 60s 超时**，muse 回复常超过；超时后消息已发出、回复却丢失，模型还会重试造成重复发送——mcp.json 里 agent-bridge 设 `"timeout": 900`（秒）。其他 agent 的 MCP 超时同理要调大，或改成 job/poll 模式（未做）。用法：Runner 里 `runner chat start muse`（或聊天页选 role Muse）；手机/IM 不在手边时在桌面直接问 muse。端到端实测（stdio 和 HTTP 两种接入都跑过）：问「现在几点了」→ muse 15s 回复 → pi 原样输出，全程 47s。

**pi 非交互模式不加载 MCP**（`--print` / `--mode rpc` 里连全局 browse 都没有，`get_state` 也无 tools 字段），所以 MCP 工具只能在交互 TUI（Runner 的 chat 就是）或通过 codemode 验证；`--no-approve` 会覆盖已保存的项目信任并跳过 `.pi/mcp.json`。pi 的项目信任存 `~/.pi/agent/trust.json`（值须是 true/false）。

**Edge / Helium 也由启动项拉起**：`scripts/AgentBridge.vbs` 先看有没有 Edge 浏览器主进程（`msedge.exe` 且命令行不含 `--type=`；它的父进程不是 0，别用 ParentProcessId 判），没有就 `msedge.exe` 不带参数启动 = 用户自己的启动设置（restore 照常）。然后对 **Helium** 做同样的事：它的 exe 是 `%LOCALAPPDATA%\imput\Helium\Application\chrome.exe`（进程名 `chrome.exe`，按命令行含 `Helium` 区分 Google Chrome；**WQL 的 LIKE 里反斜杠是转义符**，别写路径）。已开着则什么都不做。`scripts/AgentBridge.vbs` 先看有没有 Edge 浏览器主进程（`msedge.exe` 且命令行不含 `--type=`；它的父进程不是 0，别用 ParentProcessId 判），没有就 `msedge.exe` 不带参数启动 = 用户自己的启动设置（restore 照常）。已开着则什么都不做。

**浏览器不可用提醒**：`OrphanWatch.checkBrowser()`（启动 45s 后 + 每 10 分钟）看 `browse status` 的 `connected` + `extension.browserConnected`；不满足 → 日志 + 控制台通知「⚠️ 浏览器不可用：relay 未连接 / 扩展未连接（Edge 没开，或扩展未配对）」，每次断连只报一次，恢复时记一条 `browser watch: back`。`GET /api/health/browser`（无鉴权）返回 200/503，给外部探活用。

**多浏览器（Edge + Helium 同时接，2026-12-15 起）**：第二个浏览器是 **Helium**（Chromium），走和 Edge 完全一样的 browse 扩展路线：`browse status` 里是 `helium-this-computer`（`cdp-extension`），后台页 `visible`、`navigator.webdriver=false`、每 tab 独立并发、流式正常——muse 发送实测 17s 回复。config：`defaultBrowser: edge` + `tabs: { hark, muse, "hark@helium-this-computer", "muse@helium-this-computer" }` + `browsers: { helium-this-computer: { connect: false } }`（扩展路线不需要 hub 拉起）。**relay 的 tab id = 站点键的 slug**（`muse`、`muse-helium-this-computer`；config 里的值已不用，relay 只收小写 slug），每个调用都带 `browser`（`edge`/`helium-this-computer` → relay 的 `edge-dell`/`helium-dell`）。**为什么必须这样（2026-12-21 事故）**：relay 的 tab 注册表只按 id 查，`tabs new {id: muse, browser: edge-dell}` 会直接返回任何浏览器里已占有 `muse` 的 tab（`existed: true`）而不会在 Edge 里新建；Edge 被杀重启后，一个没带 browser 的 `ensure_tab` 把 `muse`/`hark` 建到了 relay 的默认浏览器 Helium 里，从此 Edge 的两个站点永远 `relay error`，从 HP 看就是「默认浏览器上只有主节点」。另外：窗口在 RDP 离屏状态下建的 tab 可能永远 0×0（Chromium 不给后台 tab 布局），坐标点击报「X is on top of it」——`ensure_ready` 会检测 `innerWidth==0` 并重开一次，仍 0 则明确报「窗口最小化」。**链接不再单独列行**：muse/hark 消息里的 `<a>` 留在气泡 html 里（hark 普通消息现在也发 html），和站点原样一致；`kind: 'link'` 附件已去掉（文件/图片卡片保留）。**消息 id = 站点自己的消息 id**（muse `data-message-id` / hark `data-bubble-id` 的 hash；0.3.37 起，无 id 的老布局才回退到内容 hash）——之前按内容 hash，一条长回复在半渲染和完整渲染时读出两个 id，控制台的合并去重认不出是同一条，刷新后显示两份；transcript 本地缓存升到 `tx8` 并清掉 v1–v7。muse 的 `read_transcript` 读取前先等已挂载气泡的 html 稳定（最多 3×120 ms）并**总是重抓**已挂载行，缓存只给已卸载的行用。**每浏览器每站点只留一个标签页**（0.3.36）：启动 3 s 后和每个站点首次 `ensure_tab` 时，关掉本组（`group`）里、同一浏览器、同一站点 host、但 id 不是当前站点 id 的 tab（配置改名的旧 id、浏览器重启丢的、0×0 重开剩的）；用户自己的 tab（无 group / `lent`）永不碰。Helium 里登录的是另一套 muse/hark 账号（MaoMao），和 Edge 的（豆包）互不影响。**Firefox 路线已退役**：BiDi 下后台页永远 `hidden`（渲染器节流、不流式、muse 发不出、同浏览器 tab 串行导致过重复发送、relay 重启 tab 全丢），用户已断开；`browse firefox` 代码路径保留在 `connectFirefox()` 但不在 config 里。

**旧的 Firefox 接入记录（已退役）**：站点键从 `hark`/`muse` 扩成 `站点@浏览器`（`muse@firefox-2`），锁、tab、绑定、通知轮询、控制台卡片都按这个键——两个浏览器互不阻塞。配置：`browsers: { firefox-2: { connect: true, app: <firefox.exe 路径> } }` + `tabs: { muse@firefox-2: muse-ff }`（键 = relay 分配的浏览器 id，`browse status` 看；**scoop 装的 Firefox 必须给 `--app`**，browse 只认注册表/Program Files）。hub 启动时 `browse firefox --app …`：已接管 → 0s 返回；Firefox 在跑但没远程控制 → browse **不会替你杀 Firefox**（可能丢表单），hub 不阻塞，通知一次「请在 Firefox 里退出一次」并每 30s 后台重试。注意 Firefox 接管后 `navigator.webdriver = true`（muse/hark 实测都不管）。你装的 `opencode-browser@vymalo.com` 是另一套产品的桥（ws://4517），和 browse relay 不通，可以卸掉。tab id 必须是小写 slug（`muse_ff` 不行）。

**孤儿页按浏览器数**：`count-site-tabs.mjs --browser edge|firefox`（Firefox 走 UIA 类 `MozillaWindowClass`，标题是裸的 "Chat · Hark" / 加载中的 "Muse"），`OrphanWatch` 对每个浏览器各比一次「标签栏站点页数 vs Browse 管理的该浏览器 tab 数」，多了就通知「🧹 Firefox 里有 N 个…」。**relay 重启会让 Firefox 的站点页变孤儿**（BiDi 只认自己创建的 tab，旧 tab 还在窗口里但 relay 看不见，hub 会开新的 → 重复页；Edge 的扩展是重连所以没事）。`browse restart` 之后要在 Firefox 里手动关旧的。

**任务状态灯**（卡片里每个任务行首的小灯，只对「页面当前显示的那个任务」有意义——hub 只看得见打开着的那个）：空心 = 空闲；实心脉冲 = 正在回复（`activity().busy`：hark 的 run-narration 胶囊 / stop 按钮，muse 的 typing 指示）；橙色菱形 = 等待用户（muse 有未答的选择 `awaiting:'choice'` / hark 有 ask 行 `awaiting:'approval'`）；灰实心带斜线 = 无法发送（无额度）。数据来自 `Sessions.activities()`（每实例 5s 缓存的只读 `activity()`，`/api/status.activity`），悬停显示页面原话。**Firefox 限制**：BiDi 下 hub 的标签页在未聚焦窗口里永远是 `document.hidden`，渲染器被节流——回复**不流式**（DOM 31s 不动然后整段出现），所以"正在回复"灯在 Firefox 上基本看不到，完成判定也慢；Edge 的 keepVisible 让后台页保持 `visible`，没这问题。新开窗口也 `hidden`（Firefox 非焦点窗口就算 hidden），没法绕。

**侧栏卡片顺序 + 无额度标记**：muse 组在前、hark 组在后；组内 Edge 在前 Firefox 在后，**无额度的排到组尾**（`siteKeys()` 排序，配置页下拉同序；`status.blocked` 变化时侧栏重排）。标题大写（12px/700/字距 .06em），标题栏按站点着色：muse 混一点 accent（`color-mix` 14%），hark 用 `--panel2`。`Sessions.blocked()` 每 15s 对每个站点实例跑一次只读 `activity()`，取 `blocked`（hark 的 "monthly limit" 角落卡片 / muse 的额度卡）→ `/api/status.blocked[site]`；控制台卡片变灰底 + 任务名变灰 + 「无额度」badge（title 是页面原话），仍可点进去看。注意它反映的是**页面上此刻有没有那张卡**：Firefox 的 hark 在 `/chat` 页没显示限额卡，所以不会标——额度本身是按账号的。

**pi 不再需要 `browse mcp` 子进程**：hub 的 HTTP MCP（`:3220/mcp`）现在多了 `browse_status` / `browse_tabs` / `browse_execute` 三个工具，直接转发给 relay（schema 从 `browse mcp` 的 `tools/list` 倒出来存 `mcp-browse-tools.json`，browse 升级后重倒）。`~/.pi/agent/mcp.json` 里的 stdio `browse` 可以 `"enabled": false`——每个 pi 会话少一个 browse.exe。`execute` 和 CLI 的一样：`code` 是 async 函数体，有 `page`（Playwright 风格）和 `browse.tabs.*`。

**开机自启**：Startup 目录的 `AgentBridge.vbs`（install.ps1 放的，旁边 `agent-bridge-root.txt` 写着安装目录）登录后隐藏拉起 supervisor（同一个 `agent-bridge.exe`，不带参数），supervisor 再 spawn 自己的 `--hub`。它单实例（占 127.0.0.1:3221），子进程 stdout/stderr 追加到 `logs/hub-<日期>.log`，hub 退出 10s 后重拉（连续快速崩溃退避到 60s），每 30s 探 `GET /api/health`（无需鉴权，只回 uptime），连续 3 次失败就 kill 重拉——对不是它拉起的 hub 也一样管。**改了 Hub 代码后的重启方法：`taskkill /f /t /pid <3220 的 PID>`，等 ~12s**。日志在 `logs/supervisor.log`。

【Node 版，未移植——Rust hub 不轮询、不推送】**主动通知**（`src/notify.ts`，config `notify: { enabled, pollMs }`，默认开、20s）：空闲时（站点锁空闲才看，发送/等待回复期间不看，之后静默重取基线，所以 Hub 自己送过的回复不会重复）看每个站点当前打开的对话：签名变化且页面已安静一轮 → 读转录算新消息 → 助手新消息推「💬 新回复」；最后一条带未答选项/审批 → 推「🔔」（和 Hub 等待时同一段文案），并给绑定了该任务的每个 chatKey（`web:<site>:<task>` + router 里的 IM 绑定）在 Hub 里登记待决问题，所以在 IM/控制台里回「同意/拒绝/选项名」会走同一条代点流程（等待的 marker = 最新一条用户消息）；输入框被盖（额度）→ 推「⚠️ 暂时无法发送」。送达：控制台走 SSE（页面可见且正看着该对话就不弹，否则 toast + 浏览器系统通知——表头「🔔 通知」按钮授权）；IM 走该 chatKey 进来时的 channel.send。状态页「主动通知」卡片看每站上次轮询和最后一条通知。只在当前打开的对话上生效：别的线程里代理主动发的消息要等它被打开。

**Browse 版本**：2026-12-13 从 0.3.1 升到 0.4.0（`browse update`，3 秒；relay 用 `browse restart` 切换，扩展仍是商店里的 0.3.1，协议 3 兼容）。0.4.0 修的正是我们撞到的坑：「取消的调用和挂起请求会在 relay 里自行清理」（0.3.1 里调用方超时放弃后标签页永久 busy）和「execute 跨标签页调用不再死锁」。0.4.0 把浏览器 id 从 `edge-dell` 改成了 `edge-this-computer`，Hub 不依赖它。注意 `browse restart … | tail` 会挂住：新 relay 继承了 stdout 管道，重启命令的输出别接管道。

**卡死标签页自愈**：relay 对某个标签页会进入永久的 busy（浏览器重连后新建的 hark 标签页出现过，busy 了一整夜；`browse restart` 不清，按别名 `tabs close` 也被拒，只有按数字 tab id 能关）。Hub 现在记录每个标签页连续 busy 的起点：一次调用等 busy 最多 20s，连续 busy 超过 90s 就按数字 id 关掉并用 remembered options（`ensureTab` 时记下的 url/group/keepOpen）重开，日志里能看到「标签页 hark 已经 busy Ns，关闭后重开」。配套：控制台的任务列表和状态不再无限排队——任务列表等站点锁最多 15s、整站最多 45s，超时就报错并显示上次的列表；状态里的「当前任务」最多 3s+6s。

自愈：Browse relay 是独立进程（Windows 上通过 `cmd /c start /b` 拉起，否则它会挂在 Hub 进程树里，`taskkill /t` 重启 Hub 时一起被杀），页面卡死会把它自己的 runtime 拖死并退出（relay.log 里是 `relay.runtime.stuck`），之后 Hub 对它的请求报 `fetch failed`。Hub 现在对连接级错误自动 `browse serve` 拉起 relay（可用 `browseCli` 指定可执行文件），relay 恢复后对每个站点标签页做 8 秒探活，无响应就关闭重开；适配器 `ensureReady` 在 reload 也超时（渲染进程挂死）时同样走重开标签页。心跳（`heartbeatMinutes`）也会触发自愈。

附件下载（Rust 版已实现，🟡 待实机验证；下述机制细节为 Node 版记录，可能与现实现不完全一致）：`GET /api/attachment?site&name&file[&inline=1]`——Hub 让页面点开附件卡片，经 Browse `execute` 沙箱分块搬出并 `files.write` 到 `%LOCALAPPDATA%\Temp`，再由 Hub 以 attachment 流式转发、转发后删临时文件。
- hark：点 `Open preview for <名>` 取弹窗里的一次性直链 `/api/files/<项目>/artifact?key=…`，页面上下文带 cookie `fetch`。
- hark 的 **summary 卡片**（`[data-testid=summary-card]`，标题 + markdown 预览）：转录里作为一条助手消息，消息带 `text`（纯文本，IM 渠道用）和 `html`（页面渲染好的 markdown 经 Hub 白名单净化：只留 h1-6/p/ul/ol/li/strong/em/code/pre/blockquote/table/a[href=http(s)] 等，去掉其它属性），控制台用 `.bubble.md` 按文档样式渲染（标题/加粗/代码/表格/引用），超过 300px 高度折叠，展开状态按消息 id 记在页面内存里、重绘不丢；+ 一个 `card` 附件；下载先试页面里的 `GET /api/messages/<id>/pdf`（hark 没生成 PDF 时返回 422），失败则把预览正文存成 `.md` 返回。
- muse：文件卡片（`[data-testid^=hatch-chat-file-card-]` / 用户上传 `button[aria-label="名, 类型"]`）点开是页内文件编辑器，`More actions → Download` 在页面主世界用 blob 锚点下载（没有可重放的 HTTP 请求；页面直连 Hub 会被 CSP/PNA 拦）。做法：往主世界注入钩子，仅当 `<div id=ab-dl data-state=armed>` 存在时截获这一次锚点下载，把 blob 按 48 KB 分块 base64 写进该隐藏节点的子元素（DOM 跨世界共享），沙箱轮询取回。用户手动点下载不受影响。

附件上传（Rust 版已实现，🟡 待实机验证）：`POST /api/session/send` 支持 `multipart/form-data`（字段 `ref`=任务 JSON、`text`、若干 `file`）。Hub 把文件落到 `%LOCALAPPDATA%\Tempgent-bridge-upload-<ts>-<rand>\<原名>`（必须是 Browse relay 的文件根目录之内，路径上传无大小限制），适配器用 Browse `upload` 放进页面的 `input[type=file]`，等站点渲染出待发送附件芯片（hark：`Remove <名>` 按钮；muse：`Remove attachment` 按钮）后再发文本；只传文件不写文本时点站点的发送按钮。发送完成后清理暂存目录。

任务 API：`GET /api/tasks` · `POST /api/session/open|read|older|send {site,name,text}`（read 返回结构化转录；older 让页面滚到顶部触发历史加载后再读）

API：`GET /api/status` · `GET/PUT /api/config` · `POST /api/ask {site,task,text,timeoutMs}` · `GET /api/history?chatKey=` · `GET /api/events`（SSE）· `GET /api/health[/browser]` · `POST /api/tabs/close` · `GET /api/version` / `POST /api/update`。`POST /api/channels/reload` 是空操作（渠道未移植）；`POST /api/simulate` 未移植，回 501；`POST /mcp` 已实现（见文首表）。

配置：复制 `config.yaml.example` 为 `config.yaml`，放在 hub 根目录（exe / `page/` / `public/` 同级，或用 `AGENT_BRIDGE_ROOT` 指到该目录）；没有 `~/.config` 备用位置，也没有 `--config` 参数。
环境变量：`AGENT_BRIDGE_WEB_TOKEN`（控制台 token）、`AGENT_BRIDGE_RELEASE_TOKEN`（私有仓库自更新）、`AGENT_BRIDGE_PORT`、`BROWSE_CLI`。飞书/钉钉的 `FEISHU_*` / `DINGTALK_*` 未移植，不会被读。

## 指令（IM 里发）— 阶段 3 待移植
飞书 / 钉钉通道（`/tasks` `/use` `/cur` `/status` 等）在 Node 版里已实现并验证，**Rust 版尚未移植**（`config.yaml` 里的 `channels:` 段保留，移植后直接生效）。

## 结构
```
rs/hub/src/
  main.rs        角色分流：--hub = hub；其它 = supervisor
  supervisor.rs  单实例 :3221、30 s health、退避重启、应用更新（.new/.update 换文件）
  update.rs      版本、GitHub Releases 检查、下载解压、给 supervisor 留标记
  browse.rs      Browse relay HTTP 客户端：per-tab 串行链、busy 重试、卡死标签页恢复、relay 拉起
  pages.rs       页内 JS 加载器：读 page/ 目录（热重载），{{name}}→JSON 字面量，{{=name}}→原样插入
  adapter.rs     SiteAdapter trait + 共享助手（cleanText / parseDisplayTime / wait_for）
  muse.rs hark.rs  两个站点的 adapter：列表/打开/发送确认/转录/状态/decide/改名归档删除
  hub.rs         每站点互斥锁、审批登记、wait_reply 完成判定、事件总线（SSE）
  session.rs     任务缓存 60 s、open 超越、签名 unchanged 读取、5 s 活动缓存
  web.rs         /api/* 路由 + SSE（重放后发 live 标记）；/api/simulate 回 501（未移植）；/mcp 为 MCP 入口（mcp.rs 协议层）
  federate.rs    多机有向远控：访问密钥、远程站点转发
  tray.rs        系统托盘图标 + 菜单（打开控制台 / 复制 Dashboard URL / 退出）
page/            页内 JS（浏览器里执行，hub 只当字符串发送；站点改版改这里，不用重编）
  _shared/       _rich（markdown 消毒）_choices _pick_scroller _text_walk
  muse/ hark/    一个文件一个动作：list_tasks / read_transcript / activity / open_side_chat …
public/index.html  控制台（单文件）
scripts/         AgentBridge.vbs（自启；Release 布局下在根目录）、check-js.mjs（CI 的 JS 语法检查）
.github/workflows/  ci.yml（push/PR：JS 检查 + cargo check/test）、release.yml（main/tag：构建+冒烟+打包+发版）
install.ps1      安装器（见上）
test/console_smoke.py   Playwright 冒烟（AGENT_BRIDGE_URL / AGENT_BRIDGE_WEB_TOKEN 指向任一 hub）
```
消息 id 用与 Node 版相同的 FNV-1a + base36 和同样的时间解析，所以两个 hub 的转录 id 逐一相同，控制台缓存通用。

## 多台机器：有向远程访问（federation）

v0.3.59 起默认模型是**有向**的：被控端发密钥，主控端粘贴链接。没有 PIN 仪式，也不要求反向信任——
典型三台机器 a/b/c：b 控 c、a 控 b 与 c，c 不控任何人。

```
c（被控）──生成访问链接（标签 b）──▶ b 粘贴添加 ──▶ b 看到 c 的站点 muse@<浏览器>@<c的id>
c（被控）──生成访问链接（标签 a）──▶ a 粘贴添加 ──▶ a 也能控 c；b 同理给 a 一条
```

**流程**（控制台「远程节点」页）：
1. 被控端「本机远程访问」填主控端标签（如 `b`）→ 生成链接（host 可改，默认探测局域网 IP）→ 复制。
   前提：被控端 `web.host: 0.0.0.0`（或局域网/Tailscale 地址）且防火墙放行 TCP 3220。
2. 主控端「远程节点（我控制的）」粘贴链接 → hub 用密钥调对方 `fed/info` 验证身份后存入
   config.yaml `remotes`，立即出现在节点 tab。重复添加同一节点是更新（地址/密钥刷新），不产生重复条目；
   对方换 IP 时在列表里「改地址」，不用重新添加。
3. 每台主控端一把独立密钥（32 字节系统随机），存被控端 config.yaml `remoteAccess.keys`。
   吊销/轮换后旧链接立即失效，且不影响其他主控端。链接也可直接用浏览器打开：受限身份进入控制台
   （能看/发会话，无设置入口）。
4. 关系存 config.yaml 而非 `.runtime`：重装保留 config 即保留关系，不再因换安装目录丢配对。

**权限边界**：远程密钥只能驱动会话（读/发/停止/审批/附件/状态/事件/受限触发自更新），
**不能**读改 config、重启、直达 update、生成/吊销密钥、添加远程节点——这些是控制台 token 专属。
局域网 HTTP 下密钥明文传输；跨网络走 Tailscale。

**PIN 配对已删除（v0.3.61）**：旧的对称双向 PIN 配对（`.runtime/peers.json`）不再读取，
只靠 PIN 配对的节点升级后互通断开，需在被控端生成访问链接、主控端粘贴重新添加。文件本身保留不动。

协议：`GET /api/fed/info`、`GET /api/fed/peers`（控制台：remotes+密钥+局域网地址候选）、
`POST /api/fed/{access-keys,access-keys/revoke,access-keys/rotate,remotes,remotes/addr,remotes/remove}`（控制台）、
`GET /api/fed/{status,events}`、`POST /api/fed/update`（受限）。旧 PIN 端点已删除（404）。
站点键 `site[@browser]@node`，无浏览器写 `site@@node` 保证两个 `@`。

## 已知限制 / 待做
- **IM 通道未移植**（飞书 / 钉钉 / Runner / stdin REPL，见上）；主动通知轮询、孤儿标签页提醒、Firefox 也未移植。完整清单见文首功能状态表
- 完成判定：文本静默 3 次轮询；长回复中途停顿 >9 s 会提前判定
- 同站两个任务同时实时显示需要第二个标签页；跨站天然可以
- Windows 二进制；源码跨平台但 supervisor 的 netstat/taskkill 是 Windows 专用

## CDP 驱动（driver: cdp，cdp-driver 分支）

> **已移除（v0.3.65）**：实机验证发现两条硬伤——① `--remote-debugging-port` 无鉴权，本机任何进程都能操控该浏览器；② 在用微软账号登录的 Windows 上，Edge 会把任何新建 profile **隐式签入**同一账号并自动开同步（策略 `ImplicitSignInEnabled`，用户 pref 挡不住），密码/自动填充随之下到这个裸露的 profile。站点登录态迁移本身可行（Helium → 专用 profile 复制 Cookies/LocalStorage + `os_crypt` key 即可），但上述两点不满足需求，整条链路删除，恒走 Browse relay + 扩展。`driver:`/`cdp:` 段残留时启动会警告。替代方案评估见 [extension-driver.md](extension-driver.md)。以下为历史记录。

与 Browse 驱动并存的第二条链路：hub 直连专用 Edge profile 的 `--remote-debugging-port`（独立 `--user-data-dir`，窗口可见/可最小化），省掉 Browse relay 进程与扩展。裸 CDP（不用 Playwright、不加 `--enable-automation`，`navigator.webdriver` 不置位）；WebSocket 客户端为手写最小 RFC 6455（仅 ws://127.0.0.1，零新依赖，CI `--locked` 不受影响）。上层经 `driver.rs` 的 `Driver` enum 抽象，page adapter JS 不变；snapshot 由 Accessibility.getFullAXTree 转成与 relay 相同的 outline 文本格式，ref 映射到 backendDOMNodeId。config：`driver: browse|cdp`（默认 browse）+ `cdp:` 段（port/profileDir/exePath/autoLaunch/startMinimized）。把现有 Edge User Data 复制到 profileDir 可免重登。实机验证待做：Edge CDP 连接、upload、snapshot 格式、浏览器拉起。

- v0.3.44 控制台重设计：顶栏瘦身（图标+对话/设置+状态点菜单），设置单页分区（驱动与连接/节点配对/诊断/关于与更新），标题行与 agent 状态合并一行，配置分组+高级折叠，删原始 YAML/刷新按钮/概览装饰。v0.3.45 CDP 多 profile：`cdp.profiles` 列表按站点 @后缀路由（无后缀用第一个，port 9222 起递增，旧单 profile 兼容且默认目录不变），设置页 profile 列表编辑。均待实机验证。

- v0.3.56 CDP 页面事件推送：CDP 会话改后台读任务分发响应/事件，注入 MutationObserver（指纹门控+200ms 节流，addBinding 回调，导航自动重注入），事件经 SSE `page` 推控制台触发重读，远程经 `GET /api/fed/events` 长连接转发（旧 peer 404 降级）；前端转录轮询改链式（busy 读完+400ms，事件驱动时 5s 校准，idle 本地 5s/远程 8s 不变），Browse 模式靠链式兜底。待实机验证段感改善。

- v0.3.60 手机适配审计（Chromium 真渲染 360/390/430 + 横屏 + 桌面回归，mock API）：触摸目标统一 ≥36–44px、输入框 16px 防 iOS 聚焦缩放、节点名截断、更新条/横幅换行、远程节点表改换行行、访问链接行换行、安全区（刘海/横屏）、设置/弹窗跟随 visualViewport（键盘）、横屏矮屏回收垂直空间；修 `[hidden]` 被 display:grid 覆盖导致远程身份仍显示设置/诊断图标。桌面布局不变。待真机验证：iOS Safari 键盘/安全区、Android Chrome、手势滚动。

- v0.3.103（扩展 0.4.16）接口版转向（April 定：一个方案执行到极致，不要兜底）：hark 纯接口版——页面内 fetch REST（conversations 列表/新建/改名/归档/删除、messages/history 分页、messages/send、conversations/status、files presign→S3→finalize 上传、附件下载），hark DOM 适配器与 page/hark/*.js 抓取脚本全删，接口失败直接报错不降级；hark 审批 decide 无已观测 REST 端点，明确报错待探针。muse 对象定位探针：探针开关开时注册 document_start 内容脚本，赶在页面脚本前 hook WebSocket 构造/send 与 auth/check，记录调用栈/实例特征/全局新增键，只记结构不记正文/token，[locate] 行进诊断日志；muse DOM 适配器在定位结果回来前暂时保留（借页面连接尚未定位，删了 muse 功能即不可用），定位成功后删除。
- v0.3.104（扩展 0.4.17）muse 探针二期：April 一期日志定位 __hatch_store__（zustand）/__HATCH_GATEWAY_INIT__/__hatchEarlyGatewayRuntimeState/__HATCH_GATEWAY_QUERY_QUEUE__，但键名/action 未知，不足以直接借页面连接。探针新增 [store] 结构转储（state 顶层键+逐键骨架深度3、函数清单 path=fn:name/arity、候选路径、gateway 三全局骨架、activeRuntime 原型方法；只记键名/类型/函数名/容器大小/字符串长度，敏感键只记类型，无正文/token/id/标题）+ store.subscribe 变更键上报（切换/发送时哪些顶层键变），加载后 8s/30s 转储（相同行合并）；诊断日志环 200→600 防 [store] 分块行被 [api] 挤出。muse DOM 适配器仍暂保留，待 [store] 日志确认会话列表/当前会话/发送 action 后实现借页面连接并删除。
- v0.3.105（扩展 0.4.18）muse 探针三期：April 二期日志确认 store 纯状态无 action（fns(0)；composer/chat/activity 等 18 顶层键），但 chat.messageIds/messagesById/threadTitlesBySession 转储时为空，消息对象形态未知，读路径结构不足、写路径不在 store，故不实现读路径、不删 muse DOM。探针三期深挖：descriptors map 方法清单（request.method 名+params 键+resultMode+queryKey/clientParams/dependency 键）、activeRuntime.getSnapshot() 骨架+函数清单、填充后 chat 样本（轮询至消息加载/订阅变更时采样 message[0]/[last] 骨架深度5、threadTitlesBySession、chat/activity 全键）；id 形态对象键（uuid/长 hex）全局脱敏为 :id。只记结构，method/resultMode 短枚举除外无值泄漏。
- v0.3.106（扩展 0.4.19）muse 探针四期：April 三期日志定位写入口——activeRuntime.getSnapshot() 含 sendRequest anon/3、onEvent anon/2、onClientInvoke anon/2、ensureLiveConnection/isConnected/connectionState；descriptors 仅 onboarding.pages.start 与 chat.history（params limit/transcript_mode/session_id，resultMode=hatch_gateway_result）；store chat 仍空、无 populated 样本。发送方法名/参数形态未知，结构不足以实现读+写，muse DOM 仍暂保留。探针四期透明包装 sendRequest/onEvent/onClientInvoke（snapshot 对象原地包装 + activeRuntime.getSnapshot/subscribe 拦截重取的 snapshot + 轮询防 runtime 被替换，stop 还原），记录每次调用 method/事件名、params 键、三参骨架、返回值/回调载荷骨架；populated 采样放宽（轮询 10 分钟、节流 5s、订阅变更/sendRequest 完成/事件触发即采，空 chat 每分钟报各 slice 大小）。只记结构，method/事件名短枚举除外无正文/token/id/标题泄漏。
- v0.3.107（扩展 0.4.20）muse 借页面连接读路径（April 四期日志：sessions.list/chat.history/chat.subscribe/chats.warmup/session.delete 方法与 delta.presentation 完整消息对象已确认；发送方法未出现、sessions.list/chat.history 返回骨架未贴全、新建方法未知）。page/muse/api.js 经 getSnapshot().sendRequest 调 sessions.list/chat.history（view/transcript_mode 枚举值未观测，省略不猜；expectedGatewayTargetKey 镜像页面）、store 读 activity（isStreaming/pendingApprovals）、onEvent 订阅 delta.presentation/sessions.updated/approvals.snapshot/activity.updated 事件环；形状不识别时报错带顶层键，不空转成功。hub muse 读路径全切借连接（list/history/activity/probe/signature/read_state/last_messages/current 名），删 DOM 读脚本 list_tasks/read_transcript/activity/probe；ensure_ready 改 gateway ping。写路径（send/create/rename/archive/delete/decide/stop/upload）保留 DOM 并明说：chat.stream 仅 BotArk 文档形态、未实测，api send 明确报错等待探针确认，不猜参数发真实消息。探针五期：sessions.list/chat.history/chat.stream/session.*/chats.* 的调用与 result 骨架优先不限流、深度+1（四期 result 被限流/粘贴截断丢失）。
- v0.3.108（扩展 0.4.21）muse 探针六期（April 清空日志、刷新、切 chat、发送消息，日志只有重连/订阅洪流、无发送 sendRequest）：根因排查三处——① SW 探针门 120 行/分钟被刷新重连洪流（onEvent/onClientInvoke 注册、ui.navigate.* 等）数秒吃满，发送行被静默丢弃；② 页面可能在 1s 轮询包装前捕获 sendRequest 函数引用，事后替换 snapshot 属性拦截不到；③ runtime/snapshot 替换后新实例未包装。修复：chat.*/chats.*/session.* 发送类调用与 result/reject/throw 永不限流，SW 探针门与 logbook ring 淘汰对发送类+[store] 诊断行豁免（非 claim 行不再吃额度、首次丢弃报 diag 行），注册行降为每名首条、非优先参数骨架降深度以缩洪流；document_start 赋值陷阱 __hatchEarlyGatewayRuntimeState/__hatch_store__/__HATCH_GATEWAY_QUERY_QUEUE__ 与 state.activeRuntime，runtime 发布瞬间即包装（stop 还原），250ms 轮询+候选全局扫描兜底其他 runtime/snapshot 实例，每实例 rt#/snap# 诊断行（安装来源/包装状态/替换）；store 订阅检测 composer.pendingSend/isExpectingBotResponse 翻转报 send-signal（pendingSend 骨架）与 1s 后无 chat.* 的 send-miss? 未命中诊断。只记结构，无正文/token/id/标题。待 April 复测发送行。
- v0.3.109（扩展 0.4.21 不变）muse 发送借页面连接+删剩余 DOM（April 六期日志确认 chat.stream{message,node_id,capabilities,session_id,timezone,metadata,message_hint_id}->{channel,is_thread,message_id,reply_to_message_id,session_id}、sessions.list/chat.history 返回骨架、widgets.state.set 选择卡）。page/muse/api.js 新增 send/create/decide/delete：chat.stream 发送（Main 经 sessions.list is_primary 解析真实 session_id；node_id/capabilities 不猜枚举——捕获 tap 包装 sendRequest 记录页面自己 chat.stream/node.register/chat.subscribe 的值并持久化 localStorage，未捕获时尝试省略并在报错里提示先在页面发一条）、create=chat.stream 无 session_id 且校验未落 Main（落 Main 明确报错披露）、decide=选项原文 chat.stream（approve/deny 审批方法未确认明确报错）、delete=session.delete{session_id} 后列表复核。hub muse.rs 全借连接重写：open 按 thread id 导航校验、send 以 message_id 为准不重试防重复；page/muse/ 只剩 api.js，DOM 写脚本与孤儿 page/_shared/* 全删，adapter download_via_page 死代码删。未确认方法（rename/archive/unarchive/stop/upload/附件下载）caps 关+明确报错，不猜参数。探针默认关保留。mock-hub 57 组（含 ctx 捕获/持久化不记正文、send/create 落 Main 报错/decide/delete）、check-js 15、console_contract 54、cargo 70 过；未实机验证，一次性清单见发布说明。
- v0.3.112 三项：① muse/hark 助手消息 markdown 渲染（April：display_text 原文显示 - 列表/**加粗**）——控制台安全渲染器（先转义再规则，列表/加粗/代码块/表格/链接/引用，javascript: 链接拒绝），助手文本与文档卡统一走渲染，用户气泡保持原文。② hark 远端页面未被控制切换 project：远端同步改共享 spawn_remote_sync——已在目标则跳过导航（避免重载破坏借连接调用），导航后轮询校验远端 current id，成败都打 op=remote_sync 结构化日志（此前失败只软日志、不可见）。③ muse gateway runtime not found：runtime 多候选查找（缓存/已知全局/__HATCH_GATEWAY_INIT__/hatch|gateway 命名全局扫描）、等待上限 6s→10s 轮询、报错带 URL/readyState/候选全局诊断。回归：console_contract md 样例 10 测、Rust remote_matches 测。未实机验证。
- v0.3.113 muse list runtime not found 实测修复（April：首页 readyState=complete、globals 齐全但 no runtime candidate，14.3s 失败）：activeRuntime idle 释放为 null 且 __HATCH_GATEWAY_INIT__ 非普通对象（函数型全局被 typeof object 检查跳过）。api.js 改：函数型全局纳入候选、无候选时主动唤醒（INIT() 调用结果作候选、state/runtime 的 start/prepare/retain/retainForDocument 守卫调用，1s 节流）、找到后 retainForDocument 防 idle 再释放、断连 ensureLiveConnection、activity/probe 未命中后台唤醒；失败诊断带 activeRuntime/INIT 形态、started、wakeAttempts/wakeError。回归 mock-hub 新增组（INIT 安装 runtime / INIT 返回 runtime / 无可唤醒诊断形态），58 组过。未实机验证。
- v0.3.114（扩展 0.4.23）muse 后台保活（April 补充：手动切换到 muse 窗口后列表才刷新——后台/失焦 runtime 被释放或页面节流，聚焦才唤醒）：claim tab 本已 autoDiscardable=false，缺的是页面自身 idle 释放的对抗。page-observer（MAIN world 常驻）加 20s 心跳：runtime 在则 retainForDocument（每实例一次）+ isIdle 时 prepare，已释放（activeRuntime null）则调 __HATCH_GATEWAY_INIT__/state start|prepare|retain 唤醒，stop 清心跳；SW 1 分钟 alarm 另加 tabs.keepaliveMuse eval poke 兜底后台 timer 深度节流。不模拟 visibility/focus、不改 visibilityState。回归 mock-hub observer keepalive 组（retain 一次/idle prepare/释放后 INIT/stop 清除）。未实机验证：需 April 更新 hub+扩展后 muse 窗口失焦放置再 hub 刷列表。
- v0.3.111 修 hark Main chat open 仍 429（April 扩展已 0.4.22 实机）。审计全部 history 调用方：open 预读+终读、console busy 轮询 3s 与 3s 缓存临界几乎每轮都打、wait_reply read_state 每 poll_ms(1.5s)、load_older 绕过缓存、无单飞并发各打一份。修复：全局 history 预算门（所有调用方单飞合并、拿到门后复查缓存）、每会话最小间隔 5s 缓存复用、实际 fetch 全局间隔 2s、429 退避改 8s 且无缓存时等待退避自动重试一次并打等待提示日志（不再直接 open 失败，有缓存仍显示缓存）、load_older 同走预算门；console hark 轮询只在 busy 时 5s、idle 15s 状态校准。回归：Rust history 预算决策 + 模拟 429 open 等待重试序列 2 测。未实机验证。
- v0.3.110（扩展 0.4.22）修 muse 打开 side chat 超时 25s + widget 假卡/选项不显示（April 实机：打开「Deploy updated Cloudflare worker」一致性校验失败重试、gateway runtime not found，耗满控制台 25s）。根因：open 整页导航到 thread URL 后 app 重启、runtime 未就绪就校验/调用，ensure_ready 20s+reload+20s 与 eval_long 120s 叠加。修复：muse 改 hark 式 current 绑定——open 只按 session_id 绑定、history/send 经借连接按 id 读发、永不导航；远端页面延迟 1.5s 异步同步（代次取消，快速切换只导航最终目标，失败只记日志）；probe.task=已绑定会话、current_task 仍报远端页面会话（橙圈不被 hub 焦点劫持）；api.js 等 runtime 就绪上限 6s、activity/probe 在 runtime 缺失时容忍作答；单 op 预算 history/list 15s、write 30s、quick 8s，报错分段带 op 名与耗时；ensure_ready 单次 10s 不再 reload 重等。widget：chat.history 事件不再生成「交互式内容无法在此显示」假卡——空/占位/display_text 未就绪/hidden/state_updated 事件跳过，有真实文本作普通消息；真选项选择器从 data/widget 的 options/choices/buttons（字符串或 label/text/title/value）解析选项原文渲染可点选择卡（approval kind=choice，含 selectedText 已选态），点击经既有 decide 以 chat.stream 发选项原文。回归：Rust muse 绑定/寻址 3 测、mock-hub widget/选项用例；hark 同类修复：open 按 conversation id 绑定读历史、远端页面异步导航同步（此前从不导航），shows_task 改严格 id 相等（此前按名匹配假 showing，April 日志两次 result=showing 约 4s 但 hub/远端都没切），probe 改单次 status 调用（签名由 status/unread 派生，不再每次拉全历史，open 不再叠四次历史+ensure_ready），api 预算/分段报错同 muse，console 对 showing 但 id 不一致 toast 并恢复选中。hark history 429 节流：同会话 3s 内复用缓存、429 退避 30s 不重试（有缓存显示缓存）、console hark 忙时轮询 400ms→3s。cargo 77、mock-hub 57、console_contract 55、check-js 15 过。favicon：hark 组头灰块根因 hark.com/favicon.ico 未登录 401 控制台直取失败，改扩展 tabs 上报 favIconUrl（hub 校验本站 host 后透传），无上报用 hub 内置 /favicon/{muse,hark}.svg 兜底，离线灰化保留。未实机验证。
- v0.3.115（扩展 0.4.24）修 muse list eval timeout 15s（April 日志：扩展 0.4.23 连 hub 0.3.112 未更新、探针开着洪流 440 行、页面自身 sessions.list 成功、hub eval h-32/h-53 各卡满 17s）。根因：api.js sendRequest 无超时，gateway 重连期 promise 可永久挂起；hub per-tab FIFO 链上 list 排在 activity/probe 轮询后；探针非优先结果 depth-4 骨架（vm.health 20 块）洪流。修复：api.js 每 call 6s 超时竞速（报错带 connectionState/isConnected），幂等读（sessions.list/get、chat.history）超时后新 snapshot+ensureLiveConnection 重试一次，写不重试防重复发送，waitSnapshot 10s→6s 使总耗时落 15s 预算；hub per-tab 链改两级优先级门（eval_timeout 用户 op 高道跳过排队轮询，持有者不抢占），排队超时报错带 holder/等待数；探针非优先结果只报顶层键一行、优先行正则收窄（探针默认关本就零注入，April 日志是开着）。回归：mock-hub hung sendRequest 组、Rust tab_gate 优先级/诊断测。未实机验证：April 需先把 hub 更新到 v0.3.115（当时 hub 还在 0.3.112，api.js 由 hub 下发）+ 扩展 0.4.24，并关探针。
- v0.3.116（扩展 0.4.25）修 muse eval 后台连续 timeout（April 13:41 日志 cap 9999/16999/11010，hark 正常，聚焦 muse 窗口即恢复）。根因：后台 tab 定时器深度节流（hidden>5min setTimeout 压到约 1/min），api.js 轮询/超时竞速全靠 setTimeout，eval 挂满 cap；observer 保活 interval 同样被节流。修复：api.js 等待改 MessageChannel macrotask+墙钟（不受定时器节流）；保活改 SW 每 20s 经常驻 bridge 消息驱动 observer（eval poke 兜底）。tab 休眠核查：claim 已设 autoDiscardable=false 但未验证读回、discarded/frozen 未上报、eval 前不检测——现读回校验并日志、tabs payload 带 discarded/frozen/autoDiscardable、eval 前 discarded 自动 reload 唤醒。回归：mock-hub 62 组（setTimeout 永不触发仍完成、discarded 唤醒）。未实机验证。

- v0.3.136（扩展 0.4.34，协议 v3）muse 睡眠 debugger 兜底 + 站点图标闪动 + options 版本号（April 2026-12-25 批准/报告）。debugger 只作最后一级：普通 eval/keepalive、never-created marker 后 hub reload 一次重试仍 gateway runtime not found，或连续 ≥3 次 executeScript 本身 timeout（renderer frozen、tab.discarded 未报，April 13:25–13:34 日志几十次 eval timeout 堆积）才短暂 attach，CDP 尝试 Page.setWebLifecycleState active + Emulation.setFocusEmulationEnabled（不支持逐条记录继续、不抢焦点），探针失败在 attach 状态 reload 再探针，结束尽快 detach；单飞+60 s 冷却，结构化 op=debugger_recovery 日志带触发计数/CDP 结果/reload/probe/detach/tab discarded/frozen/active/lastAccessed。写操作仅 runtime-not-found 证明未到达 gateway 才重试，eval timeout 后结果未知不重发。熔断：muse activity/probe timeout 后断路器 5→60 s 回 stale/unknown，session 快照探针失败指数退避 2→60 s 保留 stale，不再每约 2 s 堆积 eval。图标闪动根因：侧栏每次轮询重渲染全量重建 favicon img、reported favIconUrl 短暂消失与内置 fallback 来回切换、失败 src 每轮重试、可用抖动切 grayscale；修复为缓存复用图标节点、sticky src（新 src 持续 4 s 才采用）、失败 src 记忆、灰化状态 4 s 迟滞、固定 16×16。options 页标题旁显示运行时 manifest 版本（禁硬编码）。回归：mock-hub 66 组、console_contract 161、cargo 新增触发/退避测。未实机验证：Vivaldi CDP lifecycle/focus 支持与长 hidden/冻结真恢复、图标真机观感。
- v0.3.137（扩展 0.4.34 不变）修 debugger 恢复后 hub 仍不显示可用 muse（April 2026-12-25 22:04 实机：recovery recovered lifecycle/focus/probe ok、504 ms、页面 sessions.list 恢复，但侧栏仍无可用 muse）。根因：恢复只清 adapter eval 熔断，Sessions 快照 retry-throttle/退避与控制台 taskLists 失败 error 无人通知，分别等退避与 60 s/失败退避任务定时器。修复：adapter 经 Bus 发布 page recovered/recovery_failed 事件；Sessions 收到 recovered 清 throttle/offline 并立即 fresh-probe activity/current + 任务列表，控制台收到 recovered 立即 loadTasks(true) 清 error 回第一档；recovery_failed 不清退避，恢复后 hub eval/list 仍失败时快照保持 stale、任务 error 保留，不假报可用。同批缩短启动→attach（April 追问：SW 启动 14:00:19→attach 14:03:27 共 3m07s、恢复本身 504 ms，延迟在 hub 迟迟未探 muse+旧退避+3 次 timeout 计数间隔）：扩展重连/claim 后 node_back_online 立即 fresh-probe activity/current+任务列表并通知控制台重读，不等 status/task 定时器；熔断 stale 不再叠加 snapshot throttle 双重退避；熔断前两步 5/10s→2/5s（阈值仍 3 次不误 attach，hung poll 约 15s 达阈值）。回归：Rust debugger_recovery_propagates_to_snapshot_and_task_list（timeout 退避+list error→recovered→fresh snapshot/任务缓存；仍失败不假报）+ reconnect_fresh_probes_immediately_and_breaker_stale_adds_no_throttle + console_contract recovered/reconnected 重读/第一档断言。未实机验证。
- v0.3.138（扩展 0.4.35）：启动健康检查（April：SW 启动+claim 后约 8 分钟无 muse eval/debugger、runtime connectionState 非 connected；插件更新不刷新页面是否生效）。扩展 claim/重连立即 startup_check：tab discarded/frozen、bridge/observer 强制新 generation（带扩展版本）重注入并双 world 验证替换孤儿、muse runtime 短超时 ping；健康不 attach（普通 SW 回收不无条件 debugger），失败/timeout 立即 debugger lifecycle/focus 恢复+重注入验证、仍失败才 reload；install/update/version-change 强制检查，document_start probe 旧 hook 需刷新才换新并以 probe_needs_reload 明示；status 暴露 observerGeneration/startupChecks 区分 inject_failed。Hub claim/open 成功回调立即 fresh probe/list（register 探测抢在 claim 前失败退避不再拖数分钟，30s 去重）。日志 op=startup_check result/reason/ms。回归 mock-hub startup check 组。未实机验证。
- v0.3.139（扩展 0.4.36）控制台左右布局 + 全心跳缩短（April 2026-12-25 22:16–22:22）。布局：左栏通顶（橙 AH logo+搜索+折叠 icon），折叠为 64px 窄栏隐藏搜索/文字、保留 favicon/状态点/橙圈/tooltip、持久化并迁移旧 hide-list、折叠清隐藏过滤；右栏顶序=会话名→节点名→agent 状态→空白→连接状态（心跳多久前）→日志→设置，长名截断、移动端列表/会话互斥且入口可达；单列表/四档排序/气泡色/favicon 防闪/配对卡/设置 modal 不变，不恢复 tabbar/关注列表。心跳：hub↔扩展 WS ping 20s→5s、3×判死 60s→15s（只加快连接判活，不验 muse runtime；扩展默认/回退 5s、上限保留 25s 兼容旧 hub 20s ping；退避只在稳定 60s 后清零防虚拟网卡抖动重连风暴）；hub→页面默认 60s→15s 低优先级（heartbeatSeconds 显式配置优先、0=关），muse 升级为 gateway runtime 快照健康检查（connected/connectionState，runtime-not-found 首次即 reload/debugger 阶梯、eval timeout 进熔断计数），hark 轻量 status，近期真实调用/忙碌跳过，首次失败即 heartbeat_failed 标 stale+5s 确认、第三次 recover，多节点并发单站防堆积；SW→muse keepalive 20s→10s、1min alarm 保留，控制台 2s+SSE 不变；10min heartbeatMinutes recover 评估为重复扰动，改为仅页面心跳关闭时最后兜底。回归：console_contract 176、mock-hub 68（含 flapping 退避）。未实机验证：真机布局观感/折叠切换/窄窗口/移动端、虚拟网卡抖动误断、睡眠恢复时延。
- v0.3.140（扩展 0.4.37）基础链修复（April 2026-12-25 实机日志+截图验收，Browse 基本体验为基线：发送后用户消息/回复/选择卡数秒内、顺序与原页一致、切换不串话、睡眠恢复有界；方案可行、此前是实现叠加陈旧缓存/退避/事件链断裂）。claim：hub 页面方法等 claim ack 并主动分配、重复 claim 去重，扩展 eval 早到短等自愈，dispatch 日志带 eval_op/queue/run/tab 状态。hark：startup 真 status ping（auth 不 attach、睡眠 debugger 阶梯），eval timeout 熔断+stale 轮询+≥3 恢复+事件传播，读恢复后重试、写超时不重发，ensure_ready 有界 ping 不假健康。transcript：observer generation 与 runtime/snapshot 替换重 tap、尾 delta trailing、缓存 runtime 不再优先于页面当前 runtime、awaiting 1s 轮询（隐藏继续、失败封顶 5s、read 25s 有界+延迟日志）、签名 unchanged 10s 过期且 transcript 事件/send/decide 失效、merge 简化为 fresh 原序为准（只留重叠前旧前缀+本地回显，无重叠替换不猜 append/prepend，删模糊同分钟去重）修“已压缩/下一步”颠倒与整轮消失；单选项虚线选择卡解析+decide 后本地回显/awaiting 快速轮询。debugger attach 4s 有界、detach reject inflight（借鉴 anomalyco/browse MIT 思路未复制代码；常驻 attach 未采用，横幅/DevTools 代价待 April 决定）。回归：mock-hub 69、console_contract 188、cargo 124。未实机验证：截图场景复测、hark 长 hidden、Vivaldi/Edge 睡眠恢复时延。
- v0.3.141（扩展 0.4.37 不变）控制台实机测试夜修（2026-12-25 23:00–，hub 0.3.140 / 扩展 0.4.36 / Edge edge-dell，当晚代理上游抖动放大了全部问题）。① 浏览器错误页自愈：claim 页停在 chrome-error（scripting 回 `Frame with ID 0 is showing error page`）时 muse/hark list/open/read 立刻永久失败、poll 探针每 ~500 ms 打一次死页——现在识别该错误→常规 reload 一次（每站 30 s 一次）→等文档→重试（op 未到达页面 JS，写操作也可重试）→仍失败给点名原因的文案；② 快速失败也熔断：poll op 连续 3 次非超时失败按 timeout 同曲线退避（`op=*_fast_fail_circuit`）；③ 用户操作不再被熔断拒绝：`Lane::{User,Poll,Heartbeat}`，probe/open/read/send 走 User 车道（自有预算），只有 Poll 车道回 stale（此前点击会话得 `probe stale (eval circuit breaker open)` 502 直到熔断衰减，hark 45 s 一轮）；hark `signature()` 改 Poll 车道不借 probe；④ 睡眠恢复先常规 reload：eval timeout streak≥3 → 先 `chrome.tabs.reload`+ping 探针（每站 60 s 一次，无需 debugger、冻结页可用、旧扩展也能做），不够再 `recover_runtime`；扩展不支持时错误文案注明已先 reload（hark + ext<0.4.37 不再只剩 unknown_method）；⑤ `/api/update` 在 latest=None（上次检查失败）时先重新检查再决定，不再误报 no newer release；⑥ 调用记录带站点：trace 新增 `tab`（hark-edge-dell），控制台显示 `eval @hark 3508 ms`；⑦ MCP：list_tasks 全站失败回 isError=true；status 的 known=false/stale 显示 `unknown (page not answering)` 而非 idle。⑧ hark ask 永不完成：`/api/conversations/status` 只列有活动的会话，空闲的 Main chat 无条目，hub 把「无条目」当 unknown → 每次都等到 timeout（实测回复 6 s 到、ask 247 s timeout）；现在 status 调用成功且有 map 即 known，无条目=空闲；⑨ open 探针与远端同步的全页导航竞态（`eval interrupted by navigation (target closed)`）：verify_page/read 先 `settle_navigation`（等 NavSync pending 清空，上限 12 s）；⑩ hark status poll 合并：activity+signature 两个 poll 相隔 ~2 s 各打一次 status，慢网下互相排队 3.5 s 超时——2.5 s 内的新鲜结果直接复用；错误页 reload 单飞（在途时其它 op 等待而不是再 reload 一次把加载打断）。⑪ muse gateway 断连自愈：页面 reload 后 gateway 实时链路（Noise）停在 error，所有 op 回「Too many requests queued before Noise connected」十分钟不自愈；heartbeat 发现 connectionState≠connecting 与 list/read 遇到该错误时各做一次常规 reload（60 s 窗口），读操作重试一次、写操作不重发。⑫ 重连宽限：扩展（重）握手后 25 s 内 eval 超时不计入熔断/恢复阶梯——那是扩展自己的 startup check 在注入观察器/探针（hub 每次重启后 muse list 三连超时→reload 阶梯把扩展正在拉起的页面又拆掉，00:20）；⑬ muse 页面刚被 hub 导航落地（45 s 内）就遇到 runtime never-created 时跳过常规 reload 直接进 debugger 恢复（刚加载的页再 reload 只浪费 20 s 和窗口，恢复链 90 s→~15 s）。⑭ muse 落地自启：remote sync 全页导航落地 1.5 s 后探一次 ping，runtime 未创建就立刻跑 debugger 启动（独立 15 s 冷却，不受 60 s 通用冷却牵制——快速切换会话时每次全页导航都把 runtime 清掉，用户 op 不必先失败一次）；恢复被跳过时错误文案改为「页面刚切换，gateway 正在恢复」而不是再去 reload 刚加载的页。⑮ hark 附件下载修复：真实 history 的附件对象是 `{id,name,mediaType,size,s3Key,path,downloadUrl}`（camelCase、相对路径），page/hark/api.js 只认 snake_case `download_url` → href 永远 null、「has no download URL in history」；现在两种形态都认（实测 57 B 文件 5.2 s 下载正确）；旧附件（12-11 之前上传的）本身没有 downloadUrl，错误文案照旧。
- v0.3.142（扩展 0.4.37 不变）实机次晨续修（2026-12-26 06:00–08:30）：muse 自 06:00 起停在浏览器错误页近两小时无人自愈——根因是 poll 车道的 activity op 在 4 s 外层超时下把 15 s 的错误页 reload future 丢掉，`error_page_busy`/`recovery_running` 两个标志停在 true（标志用普通赋值，取消不回收），之后所有 heal 都「在途」、所有 poll 都 stale。① `heal.rs`：`begin_error_page_reload` 返回 RAII 守卫（Drop 清 busy），新增 `spawn_error_page_reload`（后台单飞 reload+等文档，带 op= 日志）；muse/hark 只有 User 车道内联等待 reload，Poll/Heartbeat 车道改为触发后台自愈并立即回 stale/错误；② `run_debugger_recovery`/`run_hark_recovery` 的 `recovery_running` 用 `OnDrop` 守卫，被取消也回收；③ #17 open/read 在 web 层 22 s 内作答：超时回「页面正在恢复…请稍候再点一次」而不是让控制台 25 s 盲等（恢复在后台继续）；④ #18 日志文件名改本地日期。另记：muse 页 gateway（Noise）每约 10 分钟断一次（后台标签页不重连），每次走 Noise reload→never-created→debugger 启动一轮，这是 muse 页面侧行为。⑤ 续：`run_debugger_recovery`/`run_hark_recovery` 的恢复改为独立 task（`spawn_recovery`）再 await——调用方被 22 s/4 s 上限取消时恢复照常跑完并写日志（08:26 实测：被取消的尝试把 landing 槽留在冷却里，没有任何人真正恢复页面）；修复我前一版把 `drop(running_guard)` 放在 `health.lock()` 作用域内导致的同线程 parking_lot 重入死锁（08:00 muse 全部 op 卡死一小时，cdb -pv 看栈定位）；Noise 判定扩展到 `connectionState=error`/`gateway reconnecting`；有 hub 导航在途时不再叠一个 reload（08:31 reload+navigate 竞态 21 s）；release 构建加 `debug = 1` 行表（PDB 12.8 MB）便于下次 cdb 读栈。环境记录：hark.com 对 PH丨菲律宾1 出口 IP 回 403（Cloudflare 拦截页），切 PH丨菲律宾2 后 curl 401 正常，浏览器已建连接需等其自然回收。
- v0.3.143（扩展 0.4.37 不变，2026-12-26 09:00–09:30 用户反馈）：muse 带选择器的回复在控制台拆成两行且正文末尾露出 `[[hatch_widget:widget-…]]`——那不是 hub 的调试标记，是 muse 页面嵌小组件用的占位锚点（页面会原地替换成选择器），hub 逐字带了 display_text；选择器本身是 muse 的下一条 chat event（hub 按 approval/choice 卡处理，decide 需要它的 message id）。现在 page/muse/api.js 把锚点 token 去掉，并把紧跟其后的选择器 event 折叠进同一条消息（一行 = 正文 + 虚线选择卡，和页面一致；卡片自己的正文 >80 字时仍单独成行；widget_id 对不上不折叠；找不到 widget event 的孤立锚点只去 token）；mock-hub 用例覆盖。另：用户自己点开/刷新 muse 线程（手动全页导航）后 runtime 同样 never-created，之前只有 hub 发起的导航才会主动启动——现在 `navigated` 事件（muse.ai 主机）同样触发 landing boot。
- v0.3.144（2026-12-26 09:40 续验）：0.3.143 折叠选择卡后，控制台里 SongBird 仍有 38 处 `[[hatch_widget` ——两边的 `unchanged` 快捷路径按 muse 页面签名判「没变」，旧映射生成的行（带 token、拆行）继续从 hub 的 sig 缓存和浏览器 localStorage 转录缓存里拿出来。修：muse `sigOf` 前缀映射版本 `r2|`（映射一变签名全变，强制重读），控制台转录缓存键 tx13→tx14 并清掉 ≤tx13 的旧键。 续：折叠后卡片 caption（muse 把整条正文又放进 widget 的 title/question）仍把 token 带进 `.approval .q`——caption 只在是卡片自己的短问题（≠正文、≤160 字）时保留，否则清空；所有卡的 summary 都去 token。实测 SongBird 200 条/38 卡：DOM 中 token 0 处，38 卡全部与正文同行。
- v0.3.145（2026-12-26 09:45 续验）：landing boot 在导航落地 1.5 s 就探针，撞上 muse app 自己还在建 runtime，debugger 阶梯把刚加载的页 reload 回 never-created，再被 15 s landing 冷却挡成一片「恢复中」（09:35 实录：34 s 才恢复）。改为先给 app 时间（轮询 ping 最多 10 s，自己起来了就不动），仍 never-created 才进 debugger；api 路径落地 12 s 内遇到 never-created 也先等（≤8 s）而不是立刻 boot。
- v0.3.146（2026-12-26 09:55 续验）：landing boot 与 open 在同一张 never-created 页上撞车（09:45：输家直接把 open 判成「恢复中」失败，赢家 2 s 后把页面救活）——`run_debugger_recovery`/`run_hark_recovery` 遇到 `recovery_running` 不再立刻失败，而是等它跑完（≤45 s）再按页面探针判定（`stage=joined`）；控制台 34 项 + 选择卡同行用例全过。
- v0.3.147（扩展 **0.4.38**，2026-12-26 10:05 续验）：连续两次 hub 导航相隔 <60 s 时，第二次落地后的启动被**扩展**的 recover_runtime 60 s 冷却挡住（14 ms 回 skipped），页面 never-created 最长一分钟、用户的 open 22 s 后报「恢复中」（10:00 实录 17 s 才恢复）。扩展：claim 页文档级导航（`tab navigated`）时清掉该站点的恢复冷却（在途恢复不清，单飞不变）；同文档 pushState 不清。mock-hub 用例覆盖。需用户刷新扩展到 0.4.38 才生效（hub 0.3.147 自带 bundled 0.4.38，控制台会提示）。
- v0.3.148（2026-12-26 10:30，扩展 0.4.38 已刷新后复测）：hub 自己的 15 s landing 冷却也挡了连续导航——扩展放行后，第二次落地 3 s 内的启动仍被 hub 侧判冷却（10:29:49 skipped → 重试 4 s 后才恢复，open 16.6 s）。改为**按落地次数门控**（NavSync `landed_count`，每次文档级落地 +1，含手动导航）：新文档可立刻启动，同一文档 15 s 内不重复；muse 手动导航也计入落地。 同版把落地后的等待从 10 s 缩到 3 s：恢复本身走 `probe_after_reload`（attach 下 reload + focus 模拟），等 app 自举没有意义；连续导航 open 14.7 s → 10.3–11.8 s，4/4 恢复、无冷却跳过；控制台 34 项全过。
- v0.3.149（2026-12-26 10:55，用户反馈「切到 o3ku/RdpBox 页面正常、控制台一直正在切换」）：一次落地后的 open 12.5 s 拆解——落地 2.4 s、等 app 自举 ~6 s（ping 轮询每次 waitMs 2000，说好的 3 s 实际 7 s）、恢复 1.3–3 s、历史读取 3–5.5 s（200 条长线程 chat.history 慢）；用户的点击再叠上预读/校验/读取三次探针就撞 22 s 上限，页面已好而控制台仍「正在切换」。改：落地等待轮询 waitMs 500 + api 路径落地后 1 s 即进恢复（与启动任务 join）；muse 初始历史窗口 200 → 60 条（加载更早翻倍 120/240/…，上限 2000）。
- v0.3.150（10:58 续）：落地 3 s 内的 history 调用拿到的是不带 `runtimeState=never-created` 的通用「gateway runtime not found」（标记要页面年龄 >8 s），hub 当普通错误 9.6 s 失败。① muse api.js：隐藏标签页（`visibilityState=hidden`）且页面年龄 >1.5 s、有 INIT 对象、无 wake 钩子 → 直接回 never-created 标记（后台标签页里 runtime 永远不自建，轮询 6 s 只是推迟启动）；② hub 落地 45 s 内「runtime not found」任意形态都走启动/join 路径。
- v0.3.151（扩展 **0.4.39**，2026-12-26 11:10，用户选定三项）：① 扩展自更新：hub 握手后比对连接的扩展版本与自带 `extension/manifest.json`，更低则经 WS 发 `reload_extension`，扩展回响应后 0.8 s `chrome.runtime.reload()` 从磁盘重载（ID/令牌不丢，2–3 s 重连）；每 hub 进程每浏览器一次，旧扩展回 unknown_method 时日志提示手动刷新——**0.4.39 本身仍需用户手动刷一次**，之后自动。② `/api/tasks` 45 s 上限 → 22 s（控制台 25 s 就放弃了），错误文案点名原因。③ hark 空闲轮询降频：activity 快照按连续空闲样本拉长 TTL 1.5 s → 4 → 10 → 30 s（页内事件和用户操作即重置、page event 直接失效快照），控制台开着时 hark status 调用从 ~27 次/分降到 ~3 次/分；muse 探针是 store 读，不降。
- v0.3.152（12:15，用户「切换依然卡住」复现：旧控制台页 + 新 hub）：恢复成功 detach 后 muse 会重新评估隐藏状态、重建 runtime 对象 1–2 s，期间探针短暂「runtime not found」；我在 0.3.150 加的隐藏页快速失败把这个瞬态当成 never-created，又请求一次启动，被扩展 60 s 冷却拒绝 → op 失败重试，open 拖到 15–22 s。修：① api.js 快速失败只在 **10 s 内没见过 runtime** 时生效（页面记 `__abMuseRuntimeSeenAt`），瞬态改回轮询；② hub 恢复成功后先等 1.5 s 再探一次（`stage=settle`），所有调用方（含 join）都等到稳定再继续。
- v0.3.153（扩展 **0.4.40**，12:25–12:40）：「切换依然卡住」复现（旧控制台页 + 新 hub）：恢复成功 → detach → muse 4 s 后又 never-created → 再启动被扩展 60 s 冷却拒 → op 失败/重试拖满 22 s；0.3.152 的 10 s 瞬态判定和 settle 只减轻了一半。根因是 muse 在隐藏标签页里会在 debugger 离开的瞬间把 runtime 再拆掉，唯一能稳住它的是 focus emulation。扩展 0.4.40 `recover_runtime` 加 `keepAttachedMs`：恢复成功后不 detach、focus emulation 保持、空闲 detach 取 max(8 s, 窗口)；用户切到该标签页 / 导航 / release 立即 detach；hub（muse）传 10 min，hark 传 0。mock-hub 71 组（新增 keep/detach 用例）、Rust 130。代价：muse 在用期间 Edge 顶上有「正由自动测试软件控制」横幅。
- v0.3.154（12:45）：0.3.153 的 `keepAttachedMs` 被 hub 的 relay 词表映射（`ext_request`）丢掉，扩展收不到 → 仍 detach；补上映射 + 单测。另：读操作撞上导航（muse 自己的加载后重定向 / hub 同步晚提交，「eval interrupted by navigation (target closed)」）时等导航落地重试一次（写操作不重发，§7）。
- v0.3.155（扩展 **0.4.41**，12:55，用户问「切换时间能否再缩短」）：muse 线程切换改走**页面路由**而不是整页重载——扩展 `navigate{mode:"spa"}`：没有侧栏锚点时 `history.pushState` + `popstate`（等价于前进/后退，router 原地重渲染），文档和 gateway runtime 都保留，不再需要 landing boot/debugger；hub 用页面 store 的 `activity.currentChatSessionId` 核对**视图**确实切了过去（pushState 会改 URL 即使 router 没跟），没切就回落整页导航。hark 不变。mock-hub 72。
- v0.3.156（14:50）：SPA 切换实测 open 0.8–2.7 s（原 3.5–5.8 s），但空闲两小时后的第一次切换撞上 Noise 断连：api 路径看到 `connectionState=error` 就整页 reload，和已在跑的 debugger 恢复撞车、页面重新落地，open 拖满 22 s。改：Noise 断连先等/跑 debugger 恢复（文档不动、~1 s），恢复失败才 reload；心跳路径也不再自行 reload 用户页面，改为后台恢复。
- v0.3.157（15:35，用户问「muse 选择器 / 授权卡片支持了吗」）：核查时发现 **`/api/session/older` 自 v0.3.142 起 404「unknown session op」**——加 22 s 预算那次编辑把 dispatch 表里的 `older` 一行删掉了，控制台「加载更早」按钮一直报错（muse 初始窗口改成 60 条后这个按钮才常驻）。补回 + 路由表回归测试（older/open/read 必须不被 404，未知 op 仍 404）。选择器：渲染/校验路径真机验证（错误选项、过期卡、approve/deny 字面量、缺字段全部拒绝且不发送）；真实点击路径 = 观察到的 widget-option 流（chat.stream 发选项原文），等用户点一张待选卡验证。授权卡片：**未实现**——hark 的审批卡在 `/api/messages/history` 里没有独立形态（近 5 个项目 151 条全是 `kind=message`，审批请求若存在应藏在 `toolCalls[].status` 里，未观察到 pending 样本），hub 的 hark `decide` 明确报「无观察到的 REST 端点」；muse 的 approve/deny 卡能识别（`awaiting: approval`）但 decide 方法未确认。
- v0.3.158（18:05，用户问「选择器现在还是 2 条消息」）：数据层自 v0.3.150 起已把 `[[hatch_widget:<id>]]` 锚点的下一个选择器事件折进同一条消息（SongBird 200 条里 38 张卡 38 条折叠），但控制台 `renderMsg` 把卡片 `appendChild` 到 `.row`，和正文气泡是**并排的两个盒子**（卡片还比气泡宽：100% vs 92%），看起来就是两条消息。改：有正文的卡片渲染进气泡内部（`.bubble > .approval.inline`：去宽度/阴影/背景，正文下 12 px，圆角 14），没有正文的独立卡仍独占一行；仍待作答的卡加 `.live`（accent 虚线边框 + 7% 底色 + 「等你选择」小标），已答/过期保持安静。CARD 用例改为断言 38/38 内嵌、0 独立、live 标签（实测 38/38）。顺带提交 muse 页面脚本里的 `__abMuseRuntimeSeenAt`（hub 刚 boot 完 1–2 s 内页面重建 runtime 对象的瞬态不再触发第二次 boot）。
- v0.3.159（18:50，用户「先做图片和文件显示，新建一个测试会话让 muse 生成图片/markdown/pdf/docx」）：① **muse 新建会话**改走页面自己的「New side chat」入口（DOM 摸底：`[data-testid=hatch-chat-compose]` → 路由 `/thread/new`，那里 composer 的第一条消息创建线程，URL 变 `/thread/<id>`），hub 用真输入（click → fill+Enter，协议 §4）复现，不再碰无 session_id 的 chat.stream；`caps.create=true`，实测 2.2 s 建出 `d2b1b6a1…`，muse 随后自动起名「Generate test file attachments」。② **muse 图片/文件显示**：附件在 `delta.presentation` 事件的 `payload.data` 里（`payload.kind` = image → `data.images[]`，file → `data.file`；各有 label/mime/byte_len/path `sandbox://workspace/…`/variants.original），旧代码读的是顶层 `m.data`（从不存在）所以一直是空。现在解析成 attachments（name=文件名、label、mime、size、path）。`variants.original` 那台 `*.metaaivm.com` 对任何非页面客户端直接关 TLS（curl/代理/headless Edge 全失败，页面自己也 fetch 不到），页面拿字节走网关 **`fs.raw {path}` → Blob**（缩略图 `fs.thumbnail`，≤600 KB jpeg）；hub 新增 muse `download_attachment`（页面 op `download` → fs.raw → base64 → 临时文件），`caps.download=true`，`/api/attachment` 实测 md 67 B / pdf 601 B / docx 934 B 字节正确。控制台：带 `path` 的图片经 `/api/attachment` 取 blob 预览（64×64 实测），文件芯片显示 label · 文件名 · 大小 + 下载/预览。诊断方法：临时给安装目录 `page/muse/api.js` 的 history op 加只对测试线程生效的 `[DIAGRAW]` base64 回传（用完还原）。
- v0.3.160（19:20，用户「muse 删除会话提示没有实现接口？」）：删除接口早就有（`session.delete`），但 muse 页面新版要求参数里回显 `method:"/api/session/delete"`（页面 bundle：先 `chat.cancel` 取消进行中的 run，再 `session.delete {method, session_id}`，结果看 `ok`），hub 只传 `session_id` → 网关回「`method` must be `/api/session/delete`」，控制台 toast 出来像是没实现。补 `method` 回显 + 先 cancel + 结果 `deleted|ok` 任一即算成功；实测测试线程 4.0 s 删除、列表消失。
- v0.3.161（20:10，用户「开」→ 开 muse 改名/归档；**附带一次严重事故**）：① 页面 bundle 确认 `session.rename {session_id, title} → {ok, error}`（无 `method` 回显，"not available on this VM" 是 ok:false）、`session.archive/unarchive {method:"/api/session/archive"|"…/unarchive", session_id}`；hub 的 muse `rename_task/archive_task/unarchive_task` 实现，`caps.rename/archive=true`（unarchive 关：归档线程离开 sessions.list，控制台无从入口）。实测改名 410 ms、归档 380 ms。② **事故**：验证时 `create` 返回的是页面正停着的 **SongBird** 线程——v0.3.159 的 `create_task` 只在 URL 没有线程 id 时才点「New side chat」，页面停在现有线程上就跳过点击、把测试提示词填进了 SongBird 的输入框，然后我拿这个 id 接着改名/归档/删除，**SongBird 线程被永久删除**（bundle 里只有 `session.delete`，没有 restore/trash）。修复：只有页面已在 `/thread/new` 才跳过点击；输入前两次核对 URL 是 `/thread/new`；发送后落到的 id 若在发送前的 sessions.list 里 → 清掉绑定并报错「发进了已有线程」，绝不把它当新建结果返回。复测：从现有线程出发 7.7 s 新建、id 不在旧列表，改名/归档/删除只作用于新线程，其余线程逐项不变。
- v0.3.162（扩展 **0.4.43**，22:45，用户「muse 页控制是否还可以优化」→「继续」）：① **hub 重启后 1–2 分钟「页面正在恢复」**——根因是 hub 进程重启/扩展重载后，新连接不持有任何 debugger 附着，隐藏的 muse 标签页随即断 Noise，再走 eval 超时→熔断→恢复链。改：`SiteAdapter::on_ext_reconnect()`（ext `on_register` → `sessions.node_back_online` 触发，register+claim 各报一次，hub 侧 15 s 去重、不拿站点锁），muse 实现为握手后立即 `recover_runtime{reason:"ext_reconnect", keepAttachedMs:600000, skipIfActive:true}`；扩展 0.4.42 加 `skipIfActive`（`tab.active` 时 `{skipped, stage:"tab_active"}`，不附着、不占冷却——不能用 `document.visibilityState` 判断，保持附着时它被仿真成 visible），0.4.43 加 `ext_reconnect` reason（冷却 10 s 而非 60 s）。实测：`/api/restart` → 首条真实转录 **46.5 s → 10.3 s**（其中 ~5 s 是 supervisor 重启 hub 本身），握手当刻 `attach=attached detach=kept_attached ms=111`。心跳路径（15 s）本就对 `connectionState=error` 后台恢复，未改。扩展自更新两次验证：0.4.41→0.4.42→0.4.43 各 ~1 s。mock-hub 72、Rust 130。
- v0.3.163（扩展 **0.4.44**，23:05）：① muse **停止生成**：`chat.cancel {session_id} → {cancelled}`（页面 bundle 里删除 side chat 前和停止按钮都用它），hub `stop()` + `caps.stop=true`，控制台 busy 时显示「停止」；实测 RPC 通、`cancelled=false` 时明确报「没有进行中的生成」（真取消未验：两次让 muse 跑 120 s 的线程都没把 activity.busy 置真）。② 新建会话输入加固：`/thread/new` 的 composer 在路由落地后会被重新挂载，`fill+Enter` 一把梭时文字进了正在销毁的实例、Enter 发到空框（22:50/22:57 两次「页面没有跳到 /thread/<id>」安全失败）；改为 fill 不提交 → 读 textarea.value 核对一致（最多 3 次、间隔 700 ms）→ 再核对 URL 仍为 /thread/new → 单独 `press Enter`。复测 1.9 s 新建。③ 扩展 0.4.44：对**已保持附着**的会话再次 keep 时延长窗口（原来只对新 attach 的会话 keep，reused 的留给 8 s 空闲 detach——hub 重启后扩展附着其实还在，却被当成没附着又拆掉）。
- v0.3.164（23:40）：muse **上传附件**——不改 RPC：`upload_files` 把文件放进 composer 自己的 `<input type=file>`（扩展 `upload` = DOM.setFileInputFiles，页面跑自己的上传并显示芯片），随后带附件的 `send` 走**真输入**（fill 不提交 → 核对输入框 → Enter），再在新鲜 history 里按「不在发送前集合里且文本包含所输文字」找到刚发出的用户消息（页面会把文本改写成 `[image:image/png workspace/user/media_library/image/ab_test.png]\n[file:text/markdown workspace/user/files/ab_test.md]\n…`，精确匹配找不到——第一版就因此 15 s 超时，但消息实际已发出、muse 正确描述了两个文件）。`caps.upload=true`，控制台 muse 的附件按钮/粘贴/拖拽可用。转录：用户消息里的 `[image:…]/[file:…]` 内联标记解析成附件并从正文剥掉，`fs.raw` 同样能取回（png 187 B / md 87 B 实测）。页面侧形状线索（bundle）：`chat.stream` 的 items[] 有 `image|file|file_ref|video` 类型 + `mime_type`，composer 发送带 `media_paths`/`media_type`；上传 RPC 名未捕获（页面 UI 用的 runtime 实例没被 capture 包装）。测试线程已删。
- v0.3.165（12-27 07:50）：muse 页面在网关长时间不可达后，页面自己的 gateway 客户端会**放弃重连**（错误文案「Automatic gateway reconnect attempts exhausted」），之后每个 op 都 0.0 s 立刻失败；这个文案不在 hub 的「网关断连」判定里，debugger 恢复又救不了它（客户端已停止尝试），只有整页 reload 能回来——早上 07:30 hub 重启后 list 就这样卡了 10 分钟。改：该文案归入网关断连分支但**直接 reload**（用户 op 同步 reload + 重试读；poll/心跳后台 reload），心跳路径记 `disconnected_beats`，连续 2 次非 connecting 的断连（中间已恢复过一次）就后台 reload。实测 reload 后 list 立刻恢复。
- v0.3.166（12-27 08:05）：**muse 转录读取缓存**。控制台开着时每 3 s（忙时 0.4–3 s）一次 `read`，每次都是整段 `chat.history`（长线程 0.5–1.4 s，还占 eval 队列）。sessions.list 的每项带 `updated_at_ms`（diag 实测），把它当变更戳：`list_tasks` 记住每个会话的戳；`read_transcript` 在线程**空闲**（activity.busy=false）且戳未变时直接返回 `tx_cache` 里的上一次结果，戳变了/忙时/发送·选择后（主动失效）才真正拉。戳本身随任务列表刷新（空闲 TTL ~30 s），所以缓存命中超过 20 s 就后台单飞刷一次 sessions.list（只更新戳）。实测：RdpBox 连续 read 17–67 ms（原 500–1400 ms）；端到端：send 后立刻能看到自己的消息（411 ms，已失效）、回复 ~9 s 内出现、空闲后 36 ms。ask 的 `read_state` 仍走新鲜 history，不受影响。
- v0.3.167（扩展 **0.4.45**，12-27 08:20）：小项三件。① 控制台诊断抽屉「标签页」表加「页面」列：站点标签页显示网关连接状态（activity 新增 `connection_state/connected`，来自页面快照）和 debugger 是否附着——之前只能从 hub 日志猜「页面正在恢复」是怎么回事。② 新建会话后 8 s / 20 s 各刷一次任务列表（muse 几秒后才给线程自动起名，之前要等下一次手动刷新）。③ 扩展 0.4.45：握手后把**现存**的附着会话回放一次 `attach` 事件——hub 的 `attached` 列表只由 attach 事件拼成，hub 重启后扩展附着其实还在时它一直显示 `[]`。
- v0.3.168（12-27 08:25）：握手去重 15 s → 3 s。扩展自动重载会在 ~4 s 后再次握手，而 SW 重启已经丢掉全部附着，15 s 去重正好把这次必需的重新附着吞掉（08:14 实测：0.4.44→0.4.45 重载后 attached 又空了）。现在 hub 重启 → 握手当刻 `attach=attached detach=kept_attached`，`/api/status` 立刻 `attached:["muse"]`。
- v0.3.169（12-27 08:35）：Cloudflare 拦截页（hark.com「Attention Required! | Cloudflare」，页面自己的 API fetch 回 403 + 那段 HTML）纳入 `heal::is_error_page`，走和 chrome-error 页一样的 reload 自愈（30 s 限速）——早上换代理出口后 hark 标签页就停在这页，之前 hub 当成普通 API 错误，只报不治。控制台 CARD 用例改为动态挑一个当前带选择卡的 muse 线程（SongBird 已不在）。环境记录：`节点选择` 当时是 HK 节点被 hark.com 封（curl 403），`proxy_pick.py apply` 切到 KR丨韩国2 后 curl 变 401（正常未登录），但 Edge 里 hark 标签页仍是拦截页，需用户在浏览器里过一下。
- v0.3.170（12-27 09:00，用户「网络有问题就先做不依赖网络的部分，问题报给我」）：控制台错误提示人话化——8 处 toast（打开/发送/新建/改名/管理/停止/附件/加载更早）经 `friendlyError()`：页面正在恢复、刚切换过、网关断连、扩展未连接、Cloudflare 拦截、站点打不开、超时、正忙、列表已变化 各映射成「发生了什么 + 要不要你操作」的一句话，原文进日志面板（诊断 → 日志）；未知文案原样透传。`window.__abFriendlyError` 暴露给测试，新增离线用例 ERR。#preference 用户明示不要再动他的 mihomo 节点：`proxy_pick.py apply` 现在需要 `ALLOW_PROXY_SWITCH=1`，默认拒绝。
- v0.3.171（扩展 **0.4.47**，12-28，Mary 派 P0 四项）：① 控制台鉴权失败限流（30 次/60 s/IP，超限拒绝并日志；随机持久化 token 此前已落地）。② 附件暂存绑定目标会话+operation id：异会话发送 fail closed、Enter 前失败保留、Enter 后 unknown 清除防重复带附件；muse 下载绑目标、hark older cursor 按会话绑定不回退、前端附件缓存键带 session id。③ 写操作 accepted/rejected/unknown 结构化语义（hub/API/MCP/控制台透传 unknown+doNotResend）、扩展 abandoned 旧写操作不再落点、幂等键 hub 生成透传。④ debugger session 绑 navigation generation：站外导航同步失效 detach、不可逆动作前复查 site。
- v0.3.172（12-28 20:30，扩展 **0.4.48**）：页面恢复与调试暂停——第一阶段稳定性整改（S1–S6）+ E0/E1。
- Muse 扩展重连：同一连接的注册、认领通知只启动一次调试恢复；等待网关稳定期间继续去重，新连接替换旧连接。只有验证成功才记 3 秒成功窗口。Muse 心跳、落地和重连复用同一适配器的调试恢复结果；Hark 使用同一套并发控制，仍按需附着。
- 用户取消浏览器调试提示后，该标签页暂停自动重附与刷新。扩展选项页可逐个恢复。扩展自己的 detach 若没有回声，随后到达的取消事件按「先核实新会话是否仍附着」处理，核实失败即暂停；暂停状态写入失败时保留暂停并重试，恢复写入失败则不生效。自动刷新在扩展实际执行前复查活动状态，避免使用几分钟前的标签页状态。详见 [扩展协议](ext-protocol.md)。
- Hub 的文档刷新按 `op=page_reload` 成对记录启动与终态。区分请求已发出（`issued`）、文档就绪（`ready`）和探针结果，失败、超时、取消不再误记成功；不把页面内容或驱动错误原文放进该日志。扩展内部刷新也在扩展诊断日志中记录。
- 目标标签页一致性：Hub 以「已确认的 claim」生成恢复纪元，排队中的 `reload` / `recover_runtime` 带纪元与 `expectedTabId` 下发，扩展执行前核对，期间发生 A→B→A 切换时旧结果作废（`claim_changed`），读取重试遇切换即报错、已确认的写入直接返回不重放；切换后的适配器丢弃旧标签页的熔断、冷却、轮询缓存与恢复结论。Muse「自动重连耗尽」不再固定等待 4 秒，改为与快路径共用预算并验证网关连通后才重试读取。
- Muse 用户快路径：移除串行的文档就绪等待，首次状态探测、等待客户端、请求刷新和验证网关共享 9 秒恢复预算。「自动重连耗尽」不再固定等待 4 秒，同样验证网关连通后才重试读取。这个预算不包括原操作及网关恢复后的单次读重试；结果不确定的写入不自动重发。旧版实测有一次 17.05 秒后列表仍失败，新版端到端耗时待网关可用时复测。
- 心跳受控刷新阈值仍为 120 秒。仅在当前故障有恢复失败记录、网关处于 error、页面不活跃等条件成立时尝试，保留 10 分钟限频。单拍不同时触发调试恢复和刷新。
- 真机验证（本机 Hub 装本地构建，只读）：两轮都观察到 ext_reconnect 3 次 settle 均 runtime_gone_again → 如实记 failed（旧版记 recovered）→ 约 80 s 后心跳恢复真跑一次并验证失败 → 故障满 120 s 触发一次 gateway_exhausted 受控刷新（result=issued，成对日志）。当时 Muse 网关在该网络上确实不可达，控制台如实显示「1 个站点读取失败」。门槛：Rust 157/157、扩展 mock-hub 79 组、check-js 15、console-contract 188。
- 扩展通信：外层取消即清理待响应记录。已交给连接的请求超时标记为已发送；迟到响应不交给后续请求。新增回环模拟扩展、脚本化驱动与取消、换连接、超时、暂停、同连接切页测试。
