# hub ↔ 专用扩展通信协议

> 状态：规格稿（2026-12-23，经 issue #4 评审修订；2026-12-25 升 v3，见变更记录），对应 issue #4。架构与取舍见 [extension-driver.md](extension-driver.md)；本文只定 hub 与扩展之间的**通信合同**：帧格式、握手、方法面、事件面、保活/重连、错误与重试语义。hub 与扩展是两个独立更新的组件（扩展 load-unpacked 手动更新，版本必然错位），协议版本协商是合同的一部分，不是实现细节。

## 0. 已定取舍（不随实现漂移）

- **分发**：不走商店。扩展随 Release zip 分发，load-unpacked 安装；主支持 **Edge + Vivaldi**。manifest 固定 `key`，使扩展 ID 不随解压/安装目录变化——否则换目录重装即换 ID，`storage.local` 里的令牌/地址丢失。
- **debugger 不长占**：按需 attach + 空闲 5–10 s 超时 detach（扩展侧计时，hub 在 `welcome.policy` 下发策略；空闲定义见 §6）；一次发送流程（snapshot→click→fill）共用一次 attach。`eval` / `navigate` / 事件观察不走 debugger；唯一例外是 muse/hark 睡眠最后一级恢复 `recover_runtime`（§4/§6/§8），短暂 attach 后立即 detach，不常驻、不抢焦点。
- **不做广播式自动发现**：不扫端口、不 mDNS。未配对扩展不自动连接任何地址（2026-12-24 April 定）：用户在 options 页填 hub IP/端口并点「配对/连接」后才发起；已配对后自动连接 + 断线重连（地址存 `chrome.storage.local`）。hub 侧靠连接注册表发现浏览器。
- **配对（手动发起 + 控制台确认）**：未配对扩展在用户点「配对/连接」后连上并发 `pair_request`（浏览器类型/扩展版本/随机请求 ID，无令牌）；hub 控制台出现待确认卡片（可改节点名，默认 `edge-<机器名>`，显示来源 IP），确认后 hub 生成 `rand_hex(32)` 长期密钥经该连接下发，扩展落盘后回 `pair_ack`、再走 `hello` 自动重连（hub 以 `pair_ack` 为送达判据，无 ack 回滚令牌）。**令牌只对配对时的 scheme://host:port 有效**：options 页改 hub 地址 = 与旧 hub 断开、清除旧配对；向新地址 `pair_request` 需再点「配对/连接」，旧令牌永不发给新地址。**不做** 6 位一次性码，也不再有配对链接粘贴；确认闸门就是安全边界——待确认请求限流（总数/单 IP/每分钟）+ 10 分钟超时，拒绝后扩展长退避不刷卡片。每浏览器一把独立密钥，可单独吊销；吊销后扩展清除令牌、回到待配对。旧配对链接签发的令牌继续可用。
- **多浏览器 / 单 hub 跨机**：每浏览器一条 WS 连接，浏览器可以在局域网其它机器上（扩展 options 页填能连通 hub 的 IP/端口（局域网/虚拟网卡地址或主机名均可；hub 不猜测/枚举地址，配对身份是扩展持久化 requestId，来源 IP 仅为实际 TCP peer、只作显示与限流，虚拟网卡/NAT 下可变或多机共享），hub 需 `web.host: 0.0.0.0` + 防火墙放行）；hub 按（浏览器, 站点）分配 claim。`@后缀` 是**完整 browserId、原样路由**（配对确认时定的节点名，如 `muse@edge-5`、`muse@c`）；只有裸浏览器产品名（`edge`/`vivaldi`/…，含 `defaultBrowser: edge`）与旧 `name-this-computer` 形式展开为本机 `<产品>-<机器名>`。这样三台机器只跑一个 hub、每台只装扩展（旧 federation/有向远程节点已移除）。

## 1. 传输与帧格式

- 传输：WebSocket，hub 控制台同端口 `/api/ext`（本机 loopback 或局域网，见 §0 单 hub 跨机；局域网为明文 `ws://`，跨网走 Tailscale）。本机不新增任何无鉴权端口；浏览器侧不监听 TCP。hub 校验升级请求 `Origin` 必须是 `chrome-extension://<id>`（http/https/null → 403），防任意本机网页发起升级占握手槽（WebSocket 不受 CORS 约束）。期望 `<id>` 由 manifest 固定 `key` 推导（SHA-256 前 16 字节映射 a–p），hub 按推导值严格比对，不接受任意扩展 origin。
- 每帧一个 JSON 文本帧，三种形态：

```jsonc
{ "id": "h-123", "method": "eval", "params": { … } }          // 请求
{ "id": "h-123", "ok": true,  "result": { … } }                // 成功响应
{ "id": "h-123", "ok": false, "error": { "code": "tab_gone", "message": "…" } } // 失败响应
{ "event": "page", "params": { … } }                            // 事件（无响应）
```

- **双向可发请求**，但扩展 → hub 的请求只有首帧的 `hello` / `pair_request`（§2）；其余扩展主动信息一律走事件（配对决定 `pair_result` / `pair_rejected` 是 hub → 扩展事件）。`id` 命名空间防撞：hub 发起的请求 id 以 `h-` 前缀，扩展发起的以 `x-` 前缀，各自单调递增；响应回原 id。重连是新连接，id 空间随之重置（hello 恒为 `x-0`）。
- **帧大小上限非对称**：hub → 扩展 ≤ 1 MiB（只有表达式/文本）；扩展 → hub ≤ 16 MiB（转录 html，长转录可超 1 MiB）。接收方收到超限帧 → 扩展侧回 `too_large` 错误、hub 侧丢弃该帧并记日志，**不断开连接**；只有握手前的非 hello/pair_request 帧才断开（§2）。下载内容按 `page/_shared/download.js` 的 256 KiB 切片**在应用层**分块（每片一次 `eval`，结果帧 ≈ 350 KiB），帧层不做分片/重组。
- **未知 method**：回 `error.code = "unknown_method"`（message 带扩展版本与「请升级扩展」提示），不静默忽略、不执行；hub 对 `upload_*` 的 `unknown_method` 同样映射为可操作的升级提示。未知 event 忽略并记日志（向前兼容；hub → 扩展方向同理，扩展忽略未知 hub 事件并记日志）。
- 每标签页的串行化（tab chain）仍在 hub 侧，协议层不做请求排序保证；扩展可并发处理不同 tab 的请求，同一 tab 的请求 hub 保证串行下发。**事件与响应无顺序保证**：`click` 触发的 `page` 事件可能先于 `click` 响应到达；hub 把事件当提示，不当状态。

## 2. 连接与握手

连接方向恒为扩展 → hub。已配对走 `hello`（下述流程）；未配对走 §2.1 手动配对，拿到令牌后同样走 `hello`。

1. service worker 启动（浏览器启动、扩展重载、alarms 唤醒、content script 消息唤醒）后**直接发起 WS 连接**，不做 HTTP 探活——WS 连接失败本身就说明 hub 没起。
2. 连上后扩展发首帧 `hello`（请求形态，id `x-0`）：

```jsonc
{ "id": "x-0", "method": "hello", "params": {
    "browserId": "edge-dell",        // options 页标签 + 主机名，沿用 browser_id_for 规则
    "extVersion": "0.1.0",
    "protoVersion": 1,
    "token": "…"                      // 扩展独立令牌，只在首帧出现，不进 URL
} }
```

令牌不进 URL、也不进 header：JS `WebSocket` 不能设自定义头，首帧是唯一位置。

3. hub 校验令牌与协议版本，通过后回 `welcome`（即 hello 的成功响应）：

```jsonc
{ "id": "x-0", "ok": true, "result": {
    "hubVersion": "0.3.66",
    "protoVersion": 3,                // 协商版本 = min(扩展, hub)，hub 只对协商版本 ≥ 引入版本的方法发起调用
    "pingIntervalMs": 5000,
    "sites": ["muse", "hark"],        // 本浏览器在 hub 配置中承担的站点族名（可为空，见下）
    "claims": [ { "site": "muse", "url": "https://muse.ai/thread/…" } ],
                                      // hub 记住的上一连接各站点最后 URL（不含 tabId，仅诊断/匹配用）
    "policy": { "debuggerIdleDetachMs": 8000, "heartbeatMs": 15000 }
} }
```

4. **版本不兼容明确拒绝**：`protoVersion` 超出 hub 支持区间时回 `error.code = "proto_mismatch"`，`message` 写明哪边需要更新（扩展太旧 → 提示更新扩展文件夹；hub 太旧 → 提示升级 hub），然后断开。不静默降级出怪行为。hub 兼容旧一版扩展：旧版扩展连上时正常工作，控制台提示有新版扩展可更新。
5. **令牌错误/已吊销**：回 `error.code = "unauthorized"` 并断开；扩展停止快速重试，退避拉长到 alarms 周期，options 页显示「令牌无效，请重新配对」，不静默狂重试。令牌在首次 hello 成功时绑定 `browserId`，之后该令牌报其它 `browserId` → `unauthorized`（防持一把令牌冒充另一浏览器接管其 claim）。
6. **同 `browserId` 再连**：**令牌相同 → 替换**（hub 向旧连接发 close(code 4001, "superseded") 后接受新连接，claim 按新连接的 `tabs` 重建）——休眠唤醒/SW 重启后旧 TCP 未及时关闭时合法重连不被拒；**令牌不同**（另一 profile 装了同一标签）→ 拒绝后连（`error.code = "duplicate_browser"`），控制台报错提示改标签，避免 claim 在两个 profile 间跳。
7. **browserId 不映射任何配置站点**（标签打错等）：接受连接，但 hub 日志 + 控制台提示「浏览器 X 已连接但没有站点使用它」，不静默无用；`welcome.sites` 为空数组即此情形。

**收到首个 `tabs` 事件前，hub 不下发任何请求**（`claim`/`open` 都要先看候选清单）。扩展除首帧（`hello` / `pair_request`）外不发请求帧（`tabs` 事件在 hello 成功后发）。握手超时 5 s，超时断开（配对等待确认的连接除外，见 §2.1）。

### 2.1 手动配对（未配对扩展）

1. 扩展无令牌（新装、吊销后、选项页「重新配对」）时，连默认地址 `ws://127.0.0.1:3220/api/ext` 或上次成功地址，首帧发 `pair_request`（id `x-0`）：

```jsonc
{ "id": "x-0", "method": "pair_request", "params": {
    "browserKind": "edge",            // edge | vivaldi | chrome | chromium | brave | opera | arc | unknown
    "extVersion": "0.2.0",
    "protoVersion": 1,
    "requestId": "…"                  // 随机 ID，决定事件回带，防串话
} }
```

2. hub 校验协议版本与请求 ID 形态、过限流（待确认总数 ≤ 8、单来源 IP ≤ 4、单 IP 每分钟 ≤ 12 次，超限回 `error.code = "pair_rate_limited"` 并断开（close 4008），扩展 60 s 后重试），然后 ack 并把连接挂起：

```jsonc
{ "id": "x-0", "ok": true, "result": { "pending": true, "requestId": "…",
    "suggestedName": "edge-dell", "expiresInMs": 600000 } }
```

   控制台出现待确认卡片：浏览器类型、扩展版本、**来源 IP**、可改的节点名（默认 `<kind>-<机器名>`；非 loopback 来源 hub 不知道对方机器名，默认 `<kind>-<IP 末段>`；重名自动加 `-2` 后缀）。挂起期间 hub 照常发 `ping` 保活 service worker，扩展回 `pong`，不发其它帧；hub 对挂起连接同样做 3×`pingIntervalMs` 无帧判活（半开连接不占待确认名额到 TTL）。
3. **确认**：hub 生成令牌并绑定节点名（与已绑定令牌/已连接浏览器重名 → 控制台报错，请求保持待确认可改名重试），落盘后经该连接发事件并断开（close 4006）：

```jsonc
{ "event": "pair_result", "params": { "requestId": "…", "token": "…", "browserId": "edge-dell" } }
```

   扩展存储 `token` / `browserId` / 本次 `hubUrl` / `pairedHost`（配对的 scheme://host:port，§10），落盘成功后回事件 `{ "event": "pair_ack", "params": { "requestId": "…" } }`，hub 收到才算送达并断开（close 4006），扩展立即重连走 `hello`。令牌只经这条连接下发一次，不进任何 HTTP 响应、控制台列表或日志；3 s 内无 `pair_ack`（连接已死、SW 被回收、落盘失败）hub 回滚该令牌，不留占名孤儿——扩展若其实已存下，回滚后 hello 会得 `unauthorized`，清令牌后等用户在选项页手动重新配对。节点名确认时小写化；裸产品名（`edge`/`helium`/…）与 `x-this-computer` 后缀会被路由改写，确认时 400 拒绝并提示用完整节点名。
4. **拒绝 / 超时**：控制台拒绝或 10 分钟无人确认 → hub 发 `{ "event": "pair_rejected", "params": { "requestId": "…", "reason": "rejected" | "timeout" } }` 并断开（close 4007）。拒绝后扩展退避 5 分钟才再请求（选项页「重新配对」可立即再问），超时后 60 s 再请求（卡片会回来，浏览器不会永久未配对）。
5. **吊销回待配对**：已连接时吊销 → hub close 4003；hub 重启后拿旧令牌 hello → `unauthorized`。两种情况扩展都清除本地令牌并停在未配对，不自动发 `pair_request`；重新配对需在选项页点「配对/连接」。选项页「断开配对」同样清令牌并暂停。
6. options 页只剩 hub IP/端口（默认 `127.0.0.1:3220`）、状态、断开/重新配对；浏览器标签不再由用户填，节点名由控制台确认时定。**改地址 = 与旧 hub 断开、清除旧配对**，向新地址重新 `pair_request`（`pairedHost` 与当前地址 scheme://host:port 不一致时扩展在连接层同样清配对，绝不把旧令牌 hello 给新主机；无 `pairedHost` 的旧配对也重新配对一次）。「重新配对」只清本地令牌，旧令牌仍在 hub 控制台占着旧节点名，须在那里吊销。

## 3. 标签页 claim

- **claim 的唯一触发源是 `tabs` 事件**（hello 后必发，变化时按 §5 节流重发）。hub 对配置里每个属于该浏览器的站点（`browser_id_for(site) == browserId`）在收到 `tabs` 后（重新）下发 `claim`，优先级：上次记录的 URL 精确匹配 → 带标记的候选（`marked: true`）→ `lastAccessed` 最新；无候选 → 按站点配置 `open`。每个（浏览器, 站点）恰好一个 claim。`claim` 对同一 tab 幂等（no-op）：每次 `tabs` 事件后 hub 可重复下发同一 claim，扩展不重复打标记/不抖动，只在需要换页时才换。
- `claim` 成功时扩展打标记（见下），并 `chrome.tabs.update(tabId, {autoDiscardable: false})` 防 Sleeping Tabs 丢弃。
- `open`：该（浏览器, 站点）已有 claim → 直接返回 `{tabId}`（no-op）。无 claim → 先在最新候选清单里按 URL 匹配，匹配到则 `claim` 它；否则 `chrome.tabs.create({url, active: active ?? false})`，**立即打标记并登记为该站点的 claim**（open 隐含 claim，避免与 `prune` 竞争）。`fresh: true` = 先关掉现有 claim 页再新建（`reopen` 语义，供 `require_layout`/`recover` 用）。`restoreWindow: true` 时另 `chrome.windows.update({state: "normal"})` 恢复最小化窗口，供 `require_layout` 用。
- `close`：关掉当前 claim 页并清标记、清 claim。
- `release`：hub 主动释放 claim（站点下线、切换浏览器等）；扩展清标记。
- **标记**：扩展维护 `chrome.storage.session` 的 `abTabs: {<tabId>: {site, url}}`，在 `claim`/`open` 成功时写入，`release`/`close`/`tab closed` 时删除。`prune {site}` 只关 **id 在 `abTabs` 中、host 属于该站点、且不是该站点当前 claim** 的页（当前 claim 同样持久化在 `storage.session` 的 `abClaims`，与 `abTabs` 同生命周期：SW 重启后 `prune` 先于重新 `claim` 到达也不能关掉上一连接的 claim 页）；不在 `abTabs` 中的页无论 URL 一律不碰。Edge/Chrome 上 `open` 新建的页另放入 `agent-bridge` 标签组（随会话恢复保留），仅用于提示「上次遗留 N 页」，不作 prune 依据（Vivaldi 对标签组支持待实测）。会话恢复后 `abTabs` 为空 → 遗留页按用户页对待，由用户自行关闭。
- **重启/重连后不依赖旧 tab id**：hub 用上一连接的最后 URL 在新清单里重新发现。tab id 只在单条连接生命周期内有效。
- claim 的 tab 被关闭/导航到站外：扩展发 `tab` 事件（§5），hub 更新 claim 或重新分配；期间打到旧 tab 的原语请求回 `tab_gone` / `not_claimed`。

## 4. 方法面（hub → 扩展）

与现有 `SiteAdapter` 原语一一对应，`page/**/*.js` 不改。`site` 在协议里恒为**站点族名**（`muse` | `hark`），不是 hub 站点键（`muse@vivaldi`）。hub 按（连接的 browserId, 族名）用 `browser_id_for` 反查站点键，再用于 `bus.page_event`、claim 表与日志；扩展不认站点名以外的路由。

**超时 = 扩展侧执行的上限**（到期回 `error.code = "timeout"`，不再等待页内脚本）。hub 侧每调用点自定更短截止，并以帧字段 `deadlineMs` 下发：扩展 dispatch 计时取 min(方法上限, deadlineMs + 2 s)，到期回 timeout 并放弃该 handler（eval 另在页面导航中断时提前放弃）；hub 到期放弃并**静默丢弃**该 id 的迟到响应（记 debug 日志）；hub 截止 ≤ 扩展上限。

`target` 拆成显式 `ref` | `selector` 两字段（二选一），不用 ref 形态启发式判定。

| method | params | result | 超时 | 幂等 |
|---|---|---|---|---|
| `eval` | `{site, expression}` | `{value}` | 120 s | 视脚本而定，hub 按调用点判定 |
| `navigate` | `{site, url}` | `{url}`（提交后的 URL） | 30 s | 是 |
| `reload` | `{site, expectedTabId?, skipIfActive?}`（Hub 填 `expectedTabId`：执行时 claim 已换到别的 tab 则回 `claim_changed`，不会刷新到新标签页；0.4.48 起 Hub 自动刷新传 `skipIfActive:true`，执行前重新核对 tab.active） | `{url}` | 30 s | 是 |
| `recover_runtime` | `{site:"muse"|"hark", reason, triggerCount, probeExpression, probeAfterReloadExpression, keepAttachedMs?, skipIfActive?}` | 结构化恢复结果（见语义细节；`keepAttachedMs>0` 且恢复成功时 `detach:"kept_attached"`；`keepAttachedMs >= 2147483647`（0.4.46，hub 常量 `KEEP_PERMANENT_MS`）= 永久保持：直到 claim 结束/标签页关闭/用户取消横幅或 DevTools 接管/Hub 断开 2 分钟（`KEEP_HUB_GONE_MS`），结果多出 `keepPermanent:true`；旧扩展按 30 分钟窗口处理；`skipIfActive:true`（0.4.42）遇到 `tab.active` 直接 `{skipped:true, stage:"tab_active"}`，不附着、不占冷却；0.4.46 起用户聚焦 claim 标签页不再 detach） | 45 s | 否（单飞+60 s 冷却防风暴，不自动重发） |
| `claim_changed` | 请求排队或执行期间，站点的 claim 换到了另一个标签页 | 本次不作用于新标签页；Hub 丢弃旧结果，读取可由调用方重新发起，写入不自动重放 | false |
| `snapshot` | `{site, maxItems?: 200, within?: <selector>}` | `{outline}`（AX outline + ref，格式见 §4.1） | 60 s | 是 |
| `click` | `{site, ref? \| selector?}` | `{via?: "dom"}` | 60 s | **否** |
| `press` | `{site, ref? \| selector?, key}` | `{}` | 30 s | **否** |
| `fill` | `{site, ref? \| selector?, value, submit, force}` | `{}` | 60 s | **否**（含 submit 时） |
| `upload` | `{site, files: [本机绝对路径…], selector?: "input[type=file]"}` | `{}` | 120 s | **否** |
| `upload_begin` | `{site, files: [{name, size, type?}], selector?}` | `{uploadId}` | 30 s | 否 |
| `upload_chunk` | `{site, uploadId, fileIndex, offset, data: <base64>}` | `{received}` | 30 s | 是（已覆盖分片重发为 no-op） |
| `upload_commit` | `{site, uploadId}` | `{}` | 120 s | **否** |
| `upload_abort` | `{site, uploadId}` | `{}` | 5 s | 是 |
| `status` | `{}` | `{browserId, extVersion, tabs, attachedSites: ["muse"], pausedDebuggerTabs?: [{tabId, site}], evalVia: {muse: "direct" \| "nonce"}}` | 5 s | 是 |
| `open` | `{site, url, active?: bool, fresh?: bool, restoreWindow?: bool}` | `{tabId}` | 15 s | 是 |
| `close` | `{site}` | `{}` | 5 s | 是 |
| `close_tab` | `{tabId}`（仅 muse/hark host） | `{}` | 5 s | 是 |
| `claim` | `{site, tabId}` | `{site, tabId}` | 5 s | 是 |
| `release` | `{site}` | `{}` | 5 s | 是 |
| `prune` | `{site}` | `{closed: n}` | 10 s | 是 |
| `reload_extension` | `{}`（site 参数忽略） | `{ok, reloadInMs, version}` | 5 s | 是 |

语义细节：

- `eval` 走 `scripting.executeScript` MAIN world，不 attach；`expression` 须为 **expression**（现有 page 脚本都是 IIFE）。先直接间接 eval；页面 CSP 无 `'unsafe-eval'`（muse.ai）时捕获 `EvalError` 后走 **nonce 注入兜底**：仍在 MAIN world 的静态注入函数里取 `document.querySelector('script[nonce]')?.nonce`，把表达式作带 nonce 的 inline `<script>` 正文插入（`'strict-dynamic'` 下合法），结果经 `window.__abR` 带回，Promise 同样等待 settle。不退 ISOLATED world（下载钩子须 patch 页面原型），不用 `Runtime.evaluate`。最近一次 eval 走的路径（`direct` / `nonce`）在 `status.evalVia` 按站点暴露。结果序列化：`undefined` → `null`；不可克隆（DOM 节点/函数）→ `eval_error`；页内抛错 → `eval_error`；scripting API 侧错误按 §9 分类（tab 消失 → `tab_gone`，frame 移除/丢弃 → `internal`）。
- `navigate`：`chrome.tabs.update` 后，在该 tab `webNavigation.onCommitted`（frameId 0）或 `onHistoryStateUpdated`（同文档）时返回 `{url: 提交后的 URL}`；5 s 内未提交也返回当前 URL（soft）。`reload` 同理。
- `click`：`ref` 或 `selector` **都是可信点击**（按需 attach → `DOM.scrollIntoViewIfNeeded` + `DOM.getBoxModel` + 视口/遮挡校验 + `Input.dispatchMouseEvent`；selector 先 `DOM.querySelector` 解析为 backendDOMNodeId）。DOM click 只作 CDP 失败时的兜底，且 result 标 `via: "dom"`。被遮挡/不可见 → `not_actionable`（§9）。`click` 因此在 §6 的 attach 列表内。
- `press`：`key` 集合至少 `Enter, Escape, Tab, Shift+Tab, Backspace, Delete, ArrowUp/Down/Left/Right, Home, End, PageUp, PageDown, a-z, 0-9`，其它 → `invalid_params`。`ref`/`selector` 可解析则先 focus；`selector: "body"` 不 focus。
- `fill`：focus → `Input.insertText(value)`（多行原样）→ `submit: true` 对焦点元素 dispatch Enter（keyDown 带 `text: "\r"` + keyUp）；`force: true` 跳过可见/可用检查但仍须可编辑，否则 `not_actionable`，且 `force` 同时替换原有内容（focus 后全选 + Backspace 再插入，与 relay/旧驱动一致）。
- `upload`（本机浏览器，连接来源为 loopback）：按需 attach → `DOM.setFileInputFiles({files, nodeId})`（nodeId 由 selector 解析）；selector 解析不到时先在 MAIN world 点附件按钮（`Attach file`/`Add attachment`）等 800 ms 再查一次（hark 的 input 按需创建），仍无才 `invalid_params`。文件由**浏览器进程**直接读取 hub 所在机器上的本机绝对路径，内容不经扩展、不过 WS（快路径）；大小上限沿用现有 32/64 MiB（单文件/总）。
- **跨机 upload**（连接来源非 loopback，单 hub + 局域网扩展；**proto v2 方法**，v1 扩展的局域网浏览器 hub 直接报「请升级那台机器上的扩展」，不发请求）：hub 的临时路径在被控机上不存在，扩展也不能写临时文件供 `setFileInputFiles`。hub 先以文件 metadata 判上限（文件数/单文件/总大小，超限不读内容），再异步读文件走 `upload_begin`（声明 `[{name,size,type}]`，`type` 为 hub 按扩展名猜的 MIME，commit 构造 `File` 时带上；≤16 文件、单文件 ≤32 MiB、总 ≤64 MiB）→ `upload_chunk` 顺序分片（384 KiB 原始字节/片，base64 后 ≈512 KiB，守 1 MiB 帧上限；offset 必须等于已收字节，已覆盖分片重发为 no-op，其它乱序 `invalid_params`）→ `upload_commit`。扩展把分片累积在页面 MAIN 世界（`window.__abUpload`，5 分钟过期），commit 时构造 `File` 对象经 `DataTransfer` 赋给 selector 的 input 并派发 `input`/`change` 事件（input 不存在时同样先点附件按钮等 800 ms）；`upload_abort` 清页面累积。清理不靠下一次调用：扩展每分钟 alarm 清扫过期累积、连接断开时本地 abort 全部在途累积、`upload_begin` 失败时本地 abort 刚建的累积。任一步失败 hub 尽力 abort；整笔 upload 仍非幂等（§7）。页面导航会丢累积，commit 回 `invalid_params` 需整笔重来。注：loopback 判定看 TCP 来源——经本机端口转发/SSH 隧道连入的远端扩展会被当本机走路径直传、拿到不存在的本机路径，此拓扑请改填局域网地址直连。
- `recover_runtime`（**proto v3 方法**，hub 只对协商 v3 连接发送，旧扩展直接得升级提示、不发请求）：muse 睡眠/runtime 拆除的最后一级恢复。触发必须收窄且由 hub 证明：`reason=runtime_never_created_after_reload`（never-created marker 后常规 reload 自愈重试仍 gateway runtime not found）、`reason=eval_timeout_streak`（连续 ≥3 次 executeScript 本身 timeout，renderer frozen/页面睡眠但 tab.discarded 未报）或 `reason=ext_reconnect`（0.4.42：hub 进程重启/扩展重载后它不再持有任何附着，握手后立即要回保持附着，配 `skipIfActive:true`，冷却 10 s 而非 60 s，hub 侧 15 s 去重）；普通业务/登录/参数错误永不触发，扩展侧再校验 site=muse|hark 与 reason 枚举（hark 需扩展 0.4.37+，旧扩展 hub 不下发并提示升级）。流程：短暂 attach（复用既有 on-demand 基础设施）→ CDP 尝试 `Page.setWebLifecycleState({state:"active"})` 与 `Emulation.setFocusEmulationEnabled({enabled:true})`（不支持时逐条记录 `unsupported` 并继续，不假装成功；不默认 `Page.bringToFront` 抢焦点）→ hub 下发的站点 api ping 探针（muse gateway ping / hark status ping） → 仍失败则在 attach 状态 reload、重apply 两条 CDP、再探针 → 清理 focus emulation 后尽快 detach（attach 事件 reason=`recovery_done`；恢复前已 attach 的会话留给空闲 detach）。单飞+60 s 冷却；结果结构化返回 `{recovered, stage, attach, commands[], probes[], reload, detach, tab:{discarded,frozen,active,lastAccessed}, error?}`，hub 与扩展都打 `op=debugger_recovery` 结构化日志（触发原因/计数、CDP 结果、reload、probe、detach、tab 睡眠状态）。写操作安全：只有 runtime-not-found 证明原 op 未到达 gateway 时 hub 才在恢复后重试；eval timeout 后写结果未知，恢复成功也不自动重发。DevTools 占用时结果 `error.code=debugger_busy` 并提示关闭 DevTools，不循环 attach。
- `status`：hub 以连接/attach/tabs 事件维护状态，`status` 只在「诊断」刷新时调用，不随控制台 2 s 轮询。
- `close_tab` 供控制台「关闭遗留页」用（现 `POST /api/tabs/close`）；只关 muse/hark host 的页，其它 host → `invalid_params`。

扩展 → hub 的请求只有首帧 `hello` / `pair_request`（§2）。其余扩展主动信息一律走事件。

### 4.1 outline 文本格式（`snapshot` 结果）

行文法写死，适配器正则即契约：

```
<缩进>- <role> "<name>"[ [level=N]][ [disabled]][ …] [ref=<id>]
```

- 缩进按 AX 树深度（每级 2 空格）；`role`/`name` 与 AX 节点一致；可选标记如 `[level=N]`、`[disabled]` 在 ref 之前。
- ref 形态 `e\d+ | a\d+ | f[0-9a-f]+`，同一次 attach 内稳定（有效期见 §6）。
- `maxItems` 截断输出行数（默认 200）；`within: <selector>` 只输出该子树。
- **趁 relay 还在**，把 muse/hark 5–8 个页面状态的 relay `snapshot` 输出存成 golden 夹具（`test/fixtures/snapshots/*.txt`），扩展 `ax_outline` 以此做回归；适配器现有正则（`ref_of` 等）列入格式契约测试。

## 5. 事件面（扩展 → hub）

| event | params | 说明 |
|---|---|---|
| `pong` | `{}` | 回 hub 的 `ping`（§7），必须回 |
| `pair_ack` | `{requestId}` | 配对挂起连接上：`pair_result` 的令牌已落盘（§2.1），hub 以此为送达判据 |
| `page` | `{site, kind}`，`kind ∈ {"transcript"（消息行/指纹变化）, "activity"（活动芯片/状态变化）, "navigated"（文档级导航提交或 SPA 路径变化，SW 对与 `tab navigated` 重叠部分去重）}` | 观察器指纹变化；hub 转发 `bus.page_event(<站点键>, kind)` → SSE / fed-events。只报「变了」，不带页面内容 |
| `tabs` | `{tabs: [{tabId, url, title, active, lastAccessed, marked, debuggerPaused?}]}` | 候选清单（仅 muse.ai / hark.com 域名）；`marked` = 是否在 `abTabs`。hello 后必发；URL、加载、创建/关闭/激活、暂停与恢复变更合并后 500 ms 尾沿发送，内容相同不发 |
| `tab` | `{site, tabId, change: "closed" \| "navigated", url}` | claim 的 tab 发生**任何**文档级导航（含 hub 发起的 `navigate`/`reload`、用户点链接）→ `navigated`（`url` 必填）；关闭 → `closed`（`url` 为该 tab 最后记录的 URL）；claim 被换页/导航站外/`close`/`close_tab`/`open fresh` 结束 claim 时同样发 `closed`。hub 收到 `navigated` 时同时发 `bus.page_event(<站点键>, "navigated")`。`site` 为族名 |
| `attach` | `{site, attached: bool, reason?}` | debugger attach/detach 状态变化；`reason ∈ idle_detach \| devtools \| canceled_by_user \| tab_gone \| release \| recovery_done`。`site` 为族名 |

观察器装在 MAIN 世界（复用 OBSERVER_JS 指纹门控 + 节流，另观察 `aria-label`/`disabled` 属性变化），经 `postMessage`/`CustomEvent` 交给 ISOLATED 世界脚本再 `runtime.sendMessage` 到 SW（MAIN 世界没有 `chrome.runtime`，CDP 的 `addBinding` 传输不能复用）；SW 不在线时丢弃不缓存。SW 对 `page` 事件按 tab 限流合并：200 ms 窗口内首个直发、其余合并为一个尾沿事件（kind 优先级 navigated > transcript > activity），页面脚本伪造 postMessage 洪泛不能钉住 SW/hub；hub 收到 `page` 本就是重读状态的提示，合并无损。

hub → 扩展的事件有 `ping`（§7）与配对决定 `pair_result` / `pair_rejected`（§2.1，仅配对挂起连接）；其余 hub 主动动作都走请求，以便拿到确认。

## 6. debugger 挂载策略

- **按需 attach**：只有 `snapshot`、`click`（ref 与 selector 都是）、`press`、`fill`、`upload` 需要；`eval`/`navigate`/`reload`/事件观察永不 attach。唯一例外 `recover_runtime`：muse/hark 睡眠最后一级恢复短暂 attach（§4），恢复结束立即 detach，不常驻、不替代日常 eval、不抢焦点，单飞+60 s 冷却。
- **空闲超时 detach**：空闲 = 该 tab **没有任何请求**（含 eval）持续 `policy.debuggerIdleDetachMs`（初定 8 s，区间 5–10 s）；任何请求重置计时。**扩展侧计时**，hub 只下发策略。一次发送流程内的多次操作（含其间 eval 轮询）共用同一次 attach，不反复闪现提示条。
- **ref 有效期**：ref 只在**同一次 attach 且未发生导航**期间有效；失效/未知 ref 回 `error.code = "stale_ref"`（扩展不重试；hub 侧沿用「新 outline 重取一次」逻辑）。
- 0.4.48 起，浏览器报告用户取消（`canceled_by_user`，不包括扩展主动 detach 的回声）后，按 tab 暂停调试附着，阻止同 tab 的新 claim、调试恢复、自动唤醒和刷新。已有 claim 不等于恢复授权。暂停 tab 列表保存在 `storage.session`，可跨 service worker 回收和 Hub 重连；关 tab 时清理，不承诺跨扩展重载、更新或浏览器重启。只有用户在扩展选项页点「恢复调试附着」才能在该会话内解除，不提供 Hub 解锁 RPC。已有 claim 的普通脚本读取不要求 debugger，不等于断开整个站点。
- attach 失败（如用户正用 DevTools 调试该 tab）回 `error.code = "debugger_busy"`，`message` 提示「关闭 DevTools 后重试」，hub 明确报错不重试；`eval` 路径不受影响。**已知限制**：DevTools 开在 claim 页期间 `fill`/`press`/`snapshot` 全失败，send/decide 不可用，安装文档注明（JS 兜底 fill/press 作阶段 3 可选项，muse 是否接受合成 Enter 未经实测）。
- 扩展自己的 detach 可能没有 `onDetach` 回声（目标本就 detached）。之后的 `canceled_by_user` 事件若能对上一个待消费的回声，而该 tab 已有新的附着会话，扩展先用只读 CDP 命令核实该会话是否仍附着：仍附着 = 确为迟到回声，忽略；命令失败或 1.5 s 无响应 = 按用户取消处理（暂停 + 清理会话）。核实期间该 tab 视为暂停，不重附、不刷新。
- attach/detach 每次变化发 `attach` 事件，控制台诊断可见。

## 7. 保活、断线与重连

- **保活**：hub 每 `pingIntervalMs`（5 s）发 `ping` 事件帧；扩展**必须**回 `pong` 事件帧（`{"event":"pong","params":{}}`）。WS 收发重置 MV3 service worker 空闲计时（Chrome 116+，Edge/Vivaldi 待实测确认）。hub 以最近一次收到任意上行帧判活，`3 × pingIntervalMs`（15 s）无帧才判 offline 并断开；扩展侧对称：15 s 未收到 `ping` → 主动 close 并按退避重连。扩展默认值/非法值回退 5 s，上限保留 25 s 兼容旧 hub 的 20 s ping（下限钳制会误杀旧 hub）。WS ping 只证明连接存活，不验证 muse runtime/页面健康（见 §8 页面心跳）。虚拟网卡抖动/中断超过 15 s 会判死重连，退避见下。
- **断线重连**：WS close/error 后扩展指数退避重试：1 s 起、翻倍、**封顶 10 s**、带随机抖动（防多浏览器同时重连撞车）。退避计数只在连接稳定存活 60 s 后清零：虚拟网卡抖动下短命连接（hello 成功数秒即断）继续翻倍退避，不以约 16 s 周期反复 claim/startup_check 形成重连风暴；手动 restart/配对立即重连不受影响。
- **兜底唤醒**：worker 仍被回收时，`chrome.alarms` 每分钟唤醒检查连接状态，没连就重连。
- **在途请求语义**：断线时未收到响应的请求，hub 按幂等性处理——幂等方法（`status`/`snapshot`/`navigate`/`reload`/`claim`/`open`/`close` 等）可在重连后重试；**非幂等方法（`click`/`press`/`fill`/`upload`，及上层 send）结果未知**（可能已生效），不重发，hub 必须先读页面状态（如 muse `read_state.saw_user`）再决定是否重试，避免重复发送。`eval` 由调用点声明幂等性。
- **写操作 outcome（P0-5）**：accepted=已确认成功；rejected=证明未生效（未发出/排队过期/明确拒绝），可重试；unknown=已发出但未确认（写出后超时/断线、页面 gateway/服务端超时或 5xx），**禁止自动重发**，先读转录确认。扩展 dispatch 超时回 `error:{code:"timeout", outcome:"unknown"}` 并置 abandoned：handler 后续步骤（navigate 的 full navigation、eval 的 discarded 重试、click/fill/press/upload 等）必须在副作用前查 abandoned 并抛错，排队超时的旧写操作不得再落点；有副作用的 eval expression 不自动重试（只读 op 才可 discarded-wake 重试一次）。hub API 层透传结构化 `outcome:"unknown"`（`/api/ask`、session 写路由、MCP structuredContent），不降级为普通失败。幂等键由 hub 为每条逻辑消息生成并透传（hark `idempotencyKey`/`responseMessageId`、muse `message_hint_id`），page api 优先用传入值，hub 侧证明未到达的重试复用同一键。
- **验收目标**（阶段 2 实测校准；hub 沿用 `on_call` trace 记录每调用点）：

| 场景 | 目标 |
|---|---|
| hub 重启（supervisor 拉起约 10 s） | 最坏约 20 s 连上，典型 10–15 s |
| 浏览器重启且恢复了 muse/hark 标签页 | 1–3 s（content script 唤醒 worker） |
| 浏览器重启无相关标签页 | 最长约 60 s（alarms 兜底）；打开控制台/muse 页即触发连接，hub 侧 `open` 补页 |
| 机器休眠唤醒 | 最坏约 10 s（退避封顶；同令牌替换旧连接，见 §2.6） |
| 单次调用时延（本机 SPA，空闲页） | `eval` p50/p95 ≤ 50/150 ms；`snapshot` ≤ 300/1000 ms；`navigate`→commit ≤ 500 ms |

## 8. 睡眠三层

1. **扩展 service worker 回收**：对策为 §7 的 ping/pong 保活 + alarms 兜底。极端情况（省电模式、系统休眠、浏览器更新）仍可能断，恢复时间见 §7 表格；断开期间 hub 把该浏览器标 offline，`ensure_tab` 等重连，不丢消息。
2. **被驱动标签页睡眠**（Edge Sleeping Tabs / Vivaldi 标签休眠）：claim 成功即 `autoDiscardable: false`（§3）从源头防丢弃；仍被冻结时观察器停、`page` 事件中断，hub 侧表现为事件静默——**不等于页面无变化**，链式轮询校准保留兜底。对策：hub 页面心跳默认 15 s（`heartbeatSeconds`，显式配置优先、0=关）低优先级 eval——muse 查 gateway runtime 快照健康（connected/connectionState，runtime-not-found 首次失败即进 reload/debugger 阶梯），hark 轻量 status；近期真实调用/站点忙碌跳过，首次失败即 `heartbeat_failed` 标快照 stale 并 5 s 后确认、第三次 recover，多节点并发且单站防堆积、muse 熔断计数。SW→muse keepalive 10 s + 1 min alarm 兜底；控制台 2 s+SSE 不变。`heartbeatMinutes`（默认 10）recover 只在页面心跳关闭时作最后兜底，心跳开启时不跑以免重复扰动；安装文档建议把 muse.ai/hark.com 加入睡眠例外并 pin 住标签页。页面被 discard 后首次操作触发重载，hub 等 composer 就绪再继续（沿用现有 ensure_ready 语义），表现为第一次操作慢几秒。
3. **muse 页面内睡眠**（tab 看似正常、JS 可执行，但 gateway runtime 已被拆除，或 renderer frozen 使 executeScript 本身挂住且 tab.discarded 未报）：浏览器 API 看不见这一层，靠页内探针（runtime 全局/visibility/pageAge）与连续 eval timeout 计数判定。恢复阶梯：普通 eval + keepalive retain/prepare → never-created marker 后 hub reload 一次重试 → 仍失败（或连续 ≥3 次 eval timeout）才 `recover_runtime` debugger 兜底（§4）。熔断：muse 轮询 op（activity/probe）timeout 后开断路器（5 s 起翻倍、60 s 封顶）回 stale/unknown，不再每约 2 s 堆积 eval；session 快照探针失败同样指数退避（2→60 s）保留 stale 显示，避免可用状态抖动闪烁。

## 9. 错误码

ExtensionDriver 按 `code` 直接置标志、不走 message 字符串匹配。映射列为与现有 `BrowseError::classify` 语义的对应（`tab_hung` 决定重开，`relay_down` 决定等重连）。

| code | 含义 | hub 处理 | 映射 |
|---|---|---|---|
| `unauthorized` | 令牌错误/已吊销/令牌与 browserId 不符 | 断开；扩展清令牌回未配对，手动重新配对（§2.1） | — |
| `pair_rate_limited` | 待确认配对请求超限（总数/单 IP/每分钟，§2.1） | 断开（close 4008），扩展 60 s 后重试 | — |
| `proto_mismatch` | 协议版本不兼容 | 断开，message 指明哪边更新 | — |
| `duplicate_browser` | 同 browserId 已有连接且令牌不同 | 拒绝后连，控制台报错 | — |
| `unknown_method` | 方法不存在 | 记日志，视为版本错位；message 提示升级扩展，`upload_*` 尤其如此 | false |
| `invalid_params` | target 不解析 / key 不支持 / close_tab 非 muse/hark host 等 | 明确失败，记日志 | false |
| `not_claimed` | 该（浏览器, 站点）无 claim | 重新分配 claim 后重试（幂等前提下） | tab_hung=false，走重新 claim |
| `tab_gone` | claim 的 tab 已关闭/导航 | 更新 claim；幂等可重试，非幂等结果未知（§7） | tab_hung=false，走重新 claim |
| `debugger_busy` | DevTools 占用等导致 attach 失败 | 明确报错（message 提示关闭 DevTools），不重试 | false |
| `debugger_paused` | 用户已取消调试附着 | 不自动重附或刷新，提示用户在扩展选项页恢复 | false |
| `tab_active` / `claim_changed` | 自动刷新时页面处于前台、活动状态不明或目标改变 | 跳过，不将其当作页面卡死 | false |
| `stale_ref` | ref 已失效/未知（detach 或导航后） | 新 outline 重取一次 | false |
| `not_actionable` | 遮挡/不可见/不可编辑；message **必含** `hidden` 或 `covered` | 按调用点语义处理（如 hark 重开抽屉） | false |
| `eval_error` | 页面脚本抛错 | 按调用点语义处理，不自动重试 | false |
| `too_large` | 帧超限（§1） | 丢弃/明确失败，不断开连接 | false |
| `timeout` | 方法超时（§4）；message 写 `timed out after N ms waiting for page` | 幂等可重试一次；非幂等结果未知（§7） | **tab_hung=true** |
| `internal` | 扩展内部错误 | 记日志，明确失败 | false；message 含 `target closed\|renderer\|is busy` 时 tab_hung=true |
| `not_connected` | hub 内部码：请求发出时该浏览器没有连接（§2.7） | relay_down：等扩展连上后在同一截止内重试一次；仅限尚未写出的请求 | relay_down=true |
| `disconnected` | hub 内部码：请求已写出后连接断开（顶旧/吊销/判活超时） | 结果未知，不重发（§7 非幂等语义对一切方法生效） | false |

连接断开（WS close / 判活超时）→ `relay_down=true`。

错误响应统一 `{id, ok:false, error:{code, message, outcome?}}`；`outcome:"unknown"` 仅 dispatch 超时（已发出未确认，§7）；`message` 面向诊断日志，不含页面正文与令牌；异常 message 截断 500 字。

## 10. 安全

- **扩展独立令牌**：与控制台 token 分离；每浏览器一把，可单独吊销。令牌只在 `pair_result`（下发一次）与 `hello` 首帧出现，不进 URL、不进 HTTP 响应/控制台列表、不进日志；配对时即绑定节点名，旧链接令牌首次 hello 绑定（§2.5）。**令牌只对配对时的 scheme://host:port 有效**（扩展存 `pairedHost` 并在连接层校验）：改 hub 地址 = 断开旧 hub、清旧配对、向新地址重新配对，填错 IP / 换机器不会把令牌明文送给另一台主机。局域网为明文 `ws://`，跨网段走 Tailscale/SSH 隧道，不要把端口暴露到不可信网络。
- **配对确认闸门**：`pair_request` 本身无凭据（Origin 校验只挡网页，本机进程可伪造该头），所以它只能产生一张待确认卡片——令牌的签发必须经控制台确认（控制台 token 鉴权，远程访问密钥够不着 approve/reject 路由）。卡片显示实际连接来源 IP 供人核对（虚拟网卡/NAT 时为转发地址，不代表主机局域网 IP）；待确认限流 + 10 分钟超时防刷屏；拒绝长退避。局域网来源同样只产生卡片，不自动通过。
- **升级请求校验**：`/api/ext` 升级请求 `Origin` 必须是 `chrome-extension://<id>`，否则 403（§1）；`<id>` 由 manifest 固定 `key` 推导、严格比对，不接受任意扩展 origin。
- **权限最小化**：`storage`、`tabs`、`scripting`、`debugger`、`tabGroups`、`webNavigation`、`alarms`（`debugger`/`tabGroups` 自首版即声明，避免阶段 3/5 更新新增权限时 load-unpacked 扩展被禁用等用户重新确认）；`host_permissions` 仅 `https://muse.ai/*`、`https://hark.com/*`——协议再通用也开不了别的站点。
- **无新增暴露面**：不开 `--remote-debugging-port`、不建新 profile、本机不新增无鉴权端口；`/api/ext` 与控制台同端口、令牌鉴权。
- **帧级防护**：帧上限非对称 1/16 MiB（§1）；握手前除 hello/pair_request 外的帧直接断开；未知 method 拒绝；`browserId`/`site` 做字符集校验后再进日志与注册表。
- 信任边界：持有扩展令牌的本机进程能驱动 muse/hark 标签页——与控制台 token 等价，严格小于 CDP 的「任何本机进程」。
- **已接受的风险（明示）**：`web.host` 开放时，两个来源 IP 即可长期占满 8 个待确认名额让合法扩展持续 `pair_rate_limited`（唯一缓解是卡片/toast 显示来源 IP 供人识别，限流与 3×ping 判活只防刷屏与半开占用）；扩展对远端 hub 无任何认证（明文 ws、对方答什么信什么），`pairedHost` 绑定防的是令牌外泄到错的主机，不防局域网中间人冒充 hub——跨网走 Tailscale。

## 11. 版本演进

- `protoVersion` 为整数，破坏性变更才 +1；新增可选字段/事件不升版（接收方忽略未知字段）；**新增方法 = 升版**。
- hub 支持区间 `[max(1, N-1), N]`：兼容旧一版扩展并在控制台提示更新；`welcome.protoVersion` 回显协商版本，hub 只对协商版本 ≥ 引入版本的方法发起调用。扩展遇到更高版 hub 的未知 method 回 `unknown_method`，hub 据此提示升级扩展。
- 每次升版在本文件末尾追加变更记录，并同步 issue #4。v3（2026-12-25）：新增方法 `recover_runtime`（muse 睡眠 debugger 兜底），按「新增方法 = 升版」升版。hub 接受 v1+v2+v3（协商取 min）；hub 只对协商 v3 连接发 `recover_runtime`，旧扩展直接得到可操作的升级提示、不发请求；新扩展（v3）对旧 hub 会被 `proto_mismatch` 明确拒绝并提示升级 hub，hub 与扩展须同批更新。

## 变更记录

- v1（2026-12-23）：首版规格。帧格式、hello/welcome 握手、多浏览器注册表与 claim、方法面/事件面、debugger 按需 attach+空闲 detach、保活/重连参数与验收目标、睡眠两层、错误码、安全模型。
- v1 修订（2026-12-23，issue #4 评审必修 14 + 建议 15 + nit，协议版本仍为 1）：补 `open`/`close`/`close_tab` 原语；`site` 恒为族名、`page.kind` 枚举；`upload` 传本机路径；`click` selector 也是可信点击；ping 必须回 pong；claim 唯一触发源为 `tabs` 事件、`welcome.claims` 只带最后 URL；同 browserId 同令牌替换；超时为扩展侧上限、eval 120 s；帧上限非对称 1/16 MiB；snapshot 格式 §4.1 + golden 夹具；ref 有效期与 `stale_ref`；错误码映射列与四新码；`abTabs` 标记定义；`navigate` 以 onCommitted 返回。建议项：Origin 校验、令牌绑 browserId、配对码取舍、时延预算、tabs 节流、press/fill 语义与显式 ref|selector、DevTools 已知限制、welcome 回显协商版本、manifest 固定 key、autoDiscardable + restoreWindow、无站点提示、tabs `marked`、非幂等结果未知、status 不轮询、观察器 MAIN→ISOLATED 桥。
- v1 修订（2026-12-24，自动发现配对，协议版本仍为 1）：删除配对链接粘贴；未配对扩展自动连默认/上次地址发 `pair_request`（浏览器类型/扩展版本/随机请求 ID），hub 控制台待确认卡片（可改节点名默认 `edge-<机器名>`、显示来源 IP）确认后经该连接下发令牌，扩展存储后 hello 重连；待确认限流（8/4/12）+ 10 分钟超时、拒绝长退避；吊销后扩展清令牌回待配对；options 页只剩 IP/端口 + 状态 + 断开/重新配对；旧链接令牌兼容。新增 close 码 4006/4007/4008 与错误码 `pair_rate_limited`。
- v2（2026-12-24，PR #9 评审）：跨机分块上传四方法 + `pair_ack` 升版（hub 兼容 v1，`upload_*` 只发协商 v2 的局域网连接，旧扩展得升级提示）；令牌绑定配对 scheme://host:port（`pairedHost`），改 hub 地址清配对重新请求；`pair_ack` 为令牌送达判据、无 ack 回滚；配对挂起连接 3×ping 判活；节点名小写化、裸产品名/`-this-computer` 确认时 400；upload 上限先 metadata 判、异步读、MIME 传递、页面累积 alarm 清扫/断开 abort；§10 明示明文 ws 与待确认名额占用等已接受风险。
- v3（2026-12-25）：新增 `recover_runtime`——muse 睡眠/runtime 拆除最后一级 debugger 恢复（短暂 attach、CDP lifecycle/focus 尝试且不支持逐条记录、探针、attach 内 reload、尽快 detach；触发收窄为 reload 自愈后仍 runtime not found 或连续 ≥3 次 eval timeout；单飞+60 s 冷却；写操作仅在证明未到达 gateway 时重试）。hub 兼容 v1/v2，`recover_runtime` 只发协商 v3。

- v3 修订（2026-12-25，hub v0.3.140 / 扩展 0.4.37）：`recover_runtime` 扩到 hark 睡眠恢复（同为已证明睡眠原因、单飞+60s 冷却、短暂 attach、写超时不重发；hark 需扩展 0.4.37+）。claim 确认门控：hub 页面方法等扩展 claim ack（tabs 已知无 inflight 时主动分配、重复 tabs/reallocate 去重），扩展 eval 早于 claim 短暂等待自愈；dispatch 日志带 eval_op/queue_wait_ms/run_ms/phase=queued 与 tab discarded/frozen/active/lastAccessed。startup_check hark 真实 status ping（auth 区分不 attach、睡眠进 debugger 阶梯），不再 ping=unknown 假健康。attach 4s 有界、detach 立即 reject inflight CDP（借鉴 anomalyco/browse，MIT，未复制代码；常驻 attach 未采用——横幅/DevTools 代价与 April 最后一级边界冲突）。
- v3 修订（2026-12-26，hub v0.3.147 / 扩展 0.4.38）：`recover_runtime` 的扩展侧 60 s 冷却在 claim 页**文档级导航**（`tab navigated`）时清除——新文档是新的 runtime 局面，hub 的落地启动（每次全页导航后 muse runtime 都未创建）不能被上一次的冷却挡住；在途恢复不清（单飞不变），同文档 pushState 不清。
- v3 修订（2026-12-26，hub v0.3.151 / 扩展 0.4.39）：新增 hub → 扩展方法 `reload_extension`——hub 自更新把更新的 `extension/` 同步到安装目录后，握手时发现连接的扩展版本低于自带 manifest 就请求它 `chrome.runtime.reload()`（等同扩展页「重新加载」：固定 key 保 id、配对令牌在 chrome.storage 不丢），每个 hub 进程对每个浏览器只发一次；旧扩展回 unknown_method 则日志提示手动刷新。无需新权限。
- v3 修订（2026-12-26，hub v0.3.153 / 扩展 0.4.40）：`recover_runtime` 新增可选 `keepAttachedMs`——muse 在隐藏标签页里会在 debugger 离开的瞬间把 runtime 再拆掉（实测：恢复成功 → detach → 4 s 后又 never-created），所以 hub 要求恢复成功后**不 detach**、focus emulation 保持，空闲 detach 取 max(策略 8 s, 窗口)（hub 传 10 min，扩展上限 30 min）；用户切到该标签页（`tabs.onActivated`，页面可见后自己能保住 runtime）、导航、`release` 都立即 detach。这是 §6「debugger 不长占」的有界例外：期间浏览器显示「正由自动测试软件控制」横幅。旧扩展忽略该字段。
- v3 修订（2026-12-28，扩展 0.4.48）：`reload` 新增可选 `expectedTabId`，`recover_runtime` 同样接受并在 attach 前核对；Hub 对两者附带纪元并在发送前/收到回复后各核对一次，期间 claim 变化回 `claim_changed`。旧扩展忽略该字段。
