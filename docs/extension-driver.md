# 专用扩展 + WebSocket 驱动：方案评估

> 状态：评估稿（2026-12-23）。CDP 驱动已在 v0.3.65 移除（原因见 [history.md](history.md)「CDP 驱动」一节）；本文评估替代路线：agent-bridge **自带一个浏览器扩展**，扩展用 **WebSocket 直连 hub**，取代 browse.exe relay + 第三方扩展。

## 0. 结论

**可行，且是当前约束下最合理的路线。** 它保留 Browse 模式的核心价值——直接用日常浏览器里已登录的 muse/hark 标签页，不建新 profile、不开调试端口、没有账号隐式签入问题——同时去掉 relay 这一跳，以及第三方扩展的配对流程、标签页归属歧义、孤儿页、relay 自停等一堆已知痛点。hub 侧 ≈ 1–1.5k 行 Rust，扩展 ≈ 1–1.3k 行 JS，可与 Browse 模式并存（`driver: extension`）分阶段切换。主支持 Edge + Vivaldi（April 2026-12-23 定），所需的 MV3 能力全部可用；协议规格见 [ext-protocol.md](ext-protocol.md)。

## 1. 目标 / 非目标

**目标**
- 不开 `--remote-debugging-port`、不建专用 profile：浏览器对 localhost 不暴露任何新端口。
- hub ↔ 浏览器一跳（loopback WebSocket），请求/响应 + 事件推送在同一连接上。
- 标签页归属显式化：每个（浏览器, 站点）恰好一个 claim，由 hub 分配、扩展执行，浏览器重启/会话恢复后按 URL 重新发现。
- 原语面与现有 `SiteAdapter` 一致，page 脚本（`page/**/*.js`）不改。

**非目标**
- 身份/指纹隔离：和 Browse 一样是用户的日常浏览器，muse/hark 看到的仍是同一设备同一账号。
- Firefox（BiDi）支持。

## 2. 架构

```
hub (Rust)                                 browser（Edge / Vivaldi）
┌────────────────────────────┐            ┌──────────────────────────────────┐
│ /api/*  控制台             │            │ agent-bridge 扩展（MV3）          │
│ /api/ext  WebSocket 服务端 │◄───────────┼─ service worker：WebSocket 客户端 │
│   扩展令牌鉴权              │  JSON 帧   │   ├ chrome.tabs      清单/claim │
│ ExtensionDriver             │  req/rsp   │   ├ chrome.scripting eval/观察器 │
│   = SiteAdapter 的 browse   │  event     │   ├ chrome.debugger  AX/真实输入│
│ page 事件 → bus.page_event  │◄───────────┼─ content script（MAIN world）    │
│   → SSE "page"             │            │   MutationObserver → SW → hub   │
└────────────────────────────┘            └──────────────────────────────────┘
```

- **连接方向**：扩展 → hub（扩展不能监听 TCP）。hub 在控制台同一端口开 `/api/ext`，用独立的**扩展令牌**鉴权（不是控制台 token；未配对扩展在用户于选项页点「配对/连接」后才连 hub 发 `pair_request`，控制台确认后 hub 经该连接下发长期密钥（不做 6 位一次性码、无配对链接粘贴，见 ext-protocol.md §2.1），存 `chrome.storage.local`，可吊销）。
- **协议**：每帧一个 JSON：请求 `{id, method, params}`、响应 `{id, ok, result|error}`、事件 `{event, params}`（`claim`/`release` 是 hub→扩展的请求；hub→扩展事件只有 `ping`）。每个浏览器一条连接；每标签页的串行化（tab chain）仍在 hub 侧，与现在一致。
- **保活**：MV3 service worker 空闲 30 s 会被杀，但 **WebSocket 收发会重置计时**（Chrome 116+）。hub 每 5 s 发 ping（15 s 无帧判死，只证连接存活不证 muse runtime）；断线后 SW 指数退避重连（稳定 60 s 才清退避，防虚拟网卡抖动重连风暴），`chrome.alarms` 作兜底唤醒。连接断开期间 hub 把该浏览器标为 offline，`ensure_tab` 等重连。

## 3. 原语映射（CDP driver 的代码大部分能搬）

| 原语 | Browse relay（现状） | 扩展驱动 |
|---|---|---|
| `eval` | relay `eval` | `chrome.scripting.executeScript({world:'MAIN', func, args})`——**不挂调试器**，返回的 promise 会被等待 |
| `navigate` / `reload` | relay | `chrome.tabs.update` / `chrome.tabs.reload` |
| `tabs new` / 认领 | relay `tabs new`（只按 id，跨浏览器歧义的根源） | 扩展上报 `{browser, tabs[]}`，hub 按（浏览器, 站点）分配 claim；tab id 是真实的 `chrome.tabs` id，天然按连接隔离 |
| `snapshot`（AX outline + ref） | relay `snapshot` | `chrome.debugger` → `Accessibility.getFullAXTree`，复用 cdp.rs 的 `ax_outline()`（格式与 relay 一致，`ref_of` 不变） |
| `click(ref)`（可信点击） | relay `click` | `DOM.scrollIntoViewIfNeeded` + `DOM.getBoxModel` + 视口校验 + `Input.dispatchMouseEvent`，DOM click 兜底（搬 `click_backend`） |
| `click(selector)` | relay | 与 ref 一样是**可信点击**（selector 先解析为 backendDOMNodeId），DOM click 只作兜底 |
| `press` / `fill` | relay | `Input.dispatchKeyEvent` / `Input.insertText`（React 受控 composer 友好） |
| `upload` | relay `upload` | `DOM.setFileInputFiles` + 点附件按钮兜底（同 now） |
| 页面事件 | 无（轮询） | content script（MAIN world，`registerContentScripts` 跨导航持久）装观察器（复用 `OBSERVER_JS` 的指纹门控 + 节流）→ `chrome.runtime.sendMessage` → SW → WS `event: page` → hub `bus.page_event` → SSE "page" |
| `download` | 页内 `download.js` | 同一段页内脚本，经 `scripting` 注入 |
| `status` | relay status | SW 上报 `{browserId, extVersion, tabs, attachedSites}` |

**调试器挂载策略**：只在需要时 attach（AX 快照、真实输入、上传），eval/观察器/导航走 `scripting`/`tabs`。被动路径既没有「正在调试此浏览器」提示条，也没有 `Runtime.enable` 的可探测副作用——**比 Browse 和 CDP 都更不易被风控识别**。

## 4. 标签页所有权（Browse 的老问题怎么解）

- 配置不变：`tabs: { hark, muse, muse@vivaldi }` + `defaultBrowser`。每个扩展连接声明自己的浏览器 id（`vivaldi-dell`，配对确认时在控制台定，默认 `<浏览器>-<机器名>` 与现有 `browser_id_for` 规则一致），`@后缀` 路由与今天一致——不再有「谁先认领 id 就归谁」。
- claim 流程：扩展按 URL 模式（`https://muse.ai/*`、`https://hark.com/*`）上报候选标签页 → hub 选一个（优先已有 claim，其次最近活跃）并下发 `claim{site, tabId}` → 扩展用 `chrome.storage.session` 打标记（会话恢复后按 URL 重新发现，不需要「用户手点工具栏按钮」那种接管步骤）。
- `chrome.tabs.onRemoved / onUpdated` → hub 更新 claim；`prune_duplicates` 变成「关掉同一浏览器同一 host 的未认领标签页」——注意这次是**日常浏览器**，要像 Browse 路径一样只关带自己标记的（组名/`storage.session` 标记），不动用户手开的页。
- 窗口最小化 / 0x0 布局：content script 量 `innerWidth/innerHeight`；hub 可让扩展 `chrome.windows.update({state:'normal'})` 或用 `Emulation.setDeviceMetricsOverride` 给虚拟视口——两种能力都有，不再需要 relay 侧的 `emulate` 补丁。

## 5. 安全模型

- **不开调试端口**：浏览器对 localhost 暴露面为零新增；能被驱动的只有扩展声明的能力，而且只经 hub 的 `/api/ext`，须持扩展令牌。
- **权限最小化**：`storage`、`tabs`、`scripting`、`debugger`、`webNavigation`，`host_permissions` 只写 muse.ai / hark.com → 协议再通用也开不了别的站点。
- **配对**：手动发起 + 控制台确认（ext-protocol.md §2.1）：扩展发 `pair_request`，控制台卡片确认（可改节点名、看来源 IP）后 hub 下发 `rand_hex(32)` 长期密钥；待确认限流 + 超时，拒绝长退避。hub 为每个浏览器签发独立密钥，可单独吊销，吊销后扩展停在未配对，重新配对需手动点「配对/连接」。信任边界 = 持有扩展令牌的本机进程能驱动 muse/hark 标签页——与今天的控制台 token 等价，严格小于 CDP 的「任何本机进程」。
- `chrome.debugger` 的提示条只在 attach 期间出现（用户可见，页面不可见）。

## 6. 与 Browse 的取舍

- `driver: browse | extension` 并存到功能对等，之后删掉 browse.exe 依赖（install.ps1 第 2、3 步整段消失，安装不再依赖 Chrome Web Store 上的第三方扩展）。
- 功能上预期无损失；Browse 的「借出标签页」语义被显式 claim 取代。
- 多浏览器：每个浏览器装一份扩展，各自连接、各报 id——和今天「每个浏览器装 Browse 扩展」一样，只是少了 relay。

## 7. 实施拆分

| 阶段 | 内容 | 规模 |
|---|---|---|
| 1 传输 | hub WebSocket 服务端（`tokio-tungstenite` 约 +2 个 crate；或复用 cdp.rs 的帧编解码 + 手写 SHA-1 握手保持零依赖）、`/api/ext` 鉴权、连接注册表、请求关联、`ExtensionDriver` 骨架 | ~400 行 Rust |
| 2 只读 | manifest、SW（WS 客户端 + 重连 + ping）、tabs 清单/claim、`eval`/`navigate`/`reload`/`status` → 控制台 status/tasks/transcript 可用 | ~500 行 JS |
| 3 真实输入 | 按需 attach、AX 快照 + ref、click/press/fill/upload → ask/send/create/stop/decide 可用 | ~400 行 JS + 200 Rust |
| 4 事件 | content script 观察器 → `page` 事件（管线已在），链式轮询保留兜底 | ~200 行 |
| 5 收尾 | 配对码 UI、`extension/` 打进 Release zip、load-unpacked / 商店安装文档、删 Browse | ~200 行 |

合计约 3–5 个专注工作日。风险：MV3 SW 生命周期的边角（老 Chromium < 116 不行）；`chrome.debugger` 提示条的观感；Vivaldi 的 SW 保活/debugger 提示条/load-unpacked 行为要实测。

## 8. 为什么不选别的

- **Native messaging host**：hub 注册为原生消息宿主，扩展 `connectNative`，连 loopback 端口都不用开。但宿主进程由浏览器拉起、生命周期绑在浏览器上，Vivaldi 支持不确定，多一层 stdio 转发才到 hub；收益只是「少一个 loopback 端口」。作为 WS 保活不稳时的备选。
- **继续用 Browse**：现状，痛点都在。
- **CDP**：已移除。

## 9. 待确认

- Vivaldi 对 MV3 load-unpacked、SW 保活、debugger 提示条的支持（实测）。
- Browse 模式是保留为 `driver: browse` 还是直接替换。
- 扩展分发：已定不走商店，随 Release zip load-unpacked（manifest 固定 `key`）。

## 10. 进度

- **hub 侧阶段 1（传输 + 只读面）已落地**：`rs/hub/src/ext.rs`——`/api/ext` 升级（Origin 必须是 `chrome-extension://<id>`，id 由 manifest 固定 `key` 推导，常量 `EXPECTED_EXT_ID`）、首帧 `hello` 校验（令牌 / 协议区间 / browserId 字符集 / 令牌绑定浏览器）、同 browserId 同令牌顶旧（4001）异令牌拒绝（`duplicate_browser`）、`welcome`（sites / claims / policy）、请求关联 + hub 截止 + 迟到丢弃、`tabs` 事件驱动的 claim 分配（上次 URL → marked → lastAccessed；无候选 `open` 站点首页）、`tab`/`page` 事件接到 `bus.page_event`、ping/pong 与 3× 判活、令牌存储在 config `extension.tokens`（与远程访问密钥同形状、同脱敏/回写规则）。`browse::Browse` 按 `driver: extension` 把适配器的 relay 词表翻译成协议方法（`ext_request`），适配器零改动；`not_connected` → relay_down（等扩展连上再试一次），`timeout`/渲染进程死 → tab_hung，幂等方法遇 `not_claimed`/`tab_gone` 重分配一次。
- 测试：`ext::ws_tests` 用 tokio-tungstenite 客户端扮演扩展，对真实 `/api/ext` 处理器跑握手 / claim / 往返 / 错误码 / 迟到丢弃 / 403 / 顶旧 / duplicate_browser / 令牌绑定与吊销 / 保活超时。
- 实现中踩到的坑：**hyper 1.13 起 `serve_connection` 不再自动完成升级**，必须 `.with_upgrades()`，否则 `OnUpgrade` 得到 "upgrade expected but low level API in use"（web.rs 的服务循环已改）；`hyper::upgrade::Upgraded` 不实现 tokio 的 AsyncRead/Write，要经 `hyper_util::rt::TokioIo`（hyper-tungstenite 已代劳）；tungstenite 0.26 的 `connect_async(Request)` 要求调用方自己带齐握手头。
- 控制台：「设置 → 专用扩展」列出浏览器连接与配对令牌（生成 / 复制链接 / 吊销），API `GET /api/ext`、`POST /api/ext/tokens`、`POST /api/ext/tokens/revoke`。
- **PR #6 评审（iiwu，Request Changes）后修订**：`/api/status` 不再带令牌（`status_json` 无 tokens，`console_json` 仅 `GET /api/ext`）；`close_tab` 按 tabId 反查浏览器；握手「校验令牌 + 绑定 + 顶旧/拒绝 + 注册」收进注册锁（并发 hello 只注册一个，吊销后 hello 被拒）；claim/open 乐观落账失败回滚；一次调用全程共用一个 deadline（等待/重试都吃剩余预算）；`eval` 的幂等性按调用点判定——只有心跳探针（`call_heartbeat`）重发，其余 eval 与所有非幂等方法「写出后断线 = 结果未知不重发」（hub 内部码 `not_connected` 未写出 / `disconnected` 已写出，已进协议 §9）；超限出站帧直接 `too_large` 不入队；`lastAccessed` 按 f64；事件面只认 muse|hark 与三种 kind，未知名字净化后进日志；`persist()` 解析失败拒写 + 串行 + 临时文件 rename；WS 层上限放宽到 64 MiB 让 16 MiB 以上的帧按 §1 丢弃不断连；判活按 `last_rx + 3×interval` 的截止而非 tick；无站点绑定时 `connected()` 为 false 且 `wait_connected` 报配置问题；`welcome.protoVersion` = 协商值；`extVersion` 截断；配对链接用实际监听端口；`console_only_route` 登记 `/api/ext`；控制台只显示脱敏链接。
- 待办：阶段 2 的实机联调（等 PR #5 的扩展 + CSP eval 兜底）；`click/press/fill/upload/snapshot` 走扩展（阶段 3）；hub 侧 `ensure_tab` 等 `open` 的 restoreWindow 透传；控制台状态卡在 extension 模式下的细节。
