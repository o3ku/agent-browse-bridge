# hub ↔ 专用扩展通信协议

> 状态：规格稿（2026-12-23），对应 issue #4。架构与取舍见 [extension-driver.md](extension-driver.md)；本文只定 hub 与扩展之间的**通信合同**：帧格式、握手、方法面、事件面、保活/重连、错误与重试语义。hub 与扩展是两个独立更新的组件（扩展 load-unpacked 手动更新，版本必然错位），协议版本协商是合同的一部分，不是实现细节。

## 0. 已定取舍（不随实现漂移）

- **分发**：不走商店。扩展随 Release zip 分发，load-unpacked 安装；主支持 **Edge + Vivaldi**。
- **debugger 不长占**：按需 attach + 空闲 5–10 s 超时 detach（扩展侧计时，hub 在 `welcome.policy` 下发策略）；一次发送流程（snapshot→click→fill）共用一次 attach。`eval` / `navigate` / 事件观察不走 debugger。
- **不做广播式自动发现**：不扫端口、不 mDNS。扩展默认连 `ws://127.0.0.1:3220/api/ext`；配对码/链接带实际地址（hub 改过端口也不怕），options 页填一次存 `chrome.storage.local`，之后自动连接 + 断线重连。hub 侧靠连接注册表发现浏览器。
- **多浏览器**：每浏览器一条 WS 连接；hub 按（浏览器, 站点）分配 claim，`@后缀` 路由、无后缀走 `defaultBrowser`，与现有 `browser_id_for` 规则一致。

## 1. 传输与帧格式

- 传输：loopback WebSocket，hub 控制台同端口 `/api/ext`。本机不新增任何无鉴权端口；浏览器侧不监听 TCP。
- 每帧一个 JSON 文本帧，三种形态：

```jsonc
{ "id": "h-123", "method": "eval", "params": { … } }          // 请求
{ "id": "h-123", "ok": true,  "result": { … } }                // 成功响应
{ "id": "h-123", "ok": false, "error": { "code": "tab_gone", "message": "…" } } // 失败响应
{ "event": "page", "params": { … } }                            // 事件（无响应）
```

- **双向可发请求**：hub 调原语（§4），扩展也可发请求（如上报 tabs 清单变化后请求重新分配 claim）。`id` 命名空间防撞：hub 发起的请求 id 以 `h-` 前缀，扩展发起的以 `x-` 前缀，各自单调递增；响应回原 id。
- **帧大小上限**：单帧 ≤ 1 MiB，超限直接断开并记日志。附件/下载内容沿用现有 256 KiB base64 分块（`page/_shared/download.js` 的切片方式），不塞进单帧。
- **未知 method**：回 `error.code = "unknown_method"`，不静默忽略、不执行。未知 event 忽略并记日志（向前兼容）。
- 每标签页的串行化（tab chain）仍在 hub 侧，协议层不做请求排序保证；扩展可并发处理不同 tab 的请求，同一 tab 的请求 hub 保证串行下发。

## 2. 连接与握手

连接方向恒为扩展 → hub。流程：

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

3. hub 校验令牌与协议版本，通过后回 `welcome`（即 hello 的成功响应）：

```jsonc
{ "id": "x-0", "ok": true, "result": {
    "hubVersion": "0.3.66",
    "pingIntervalMs": 20000,
    "claims": [ { "site": "muse", "tabId": 123 }, … ],   // 本浏览器当前 claim（可为空）
    "policy": { "debuggerIdleDetachMs": 8000, "heartbeatMs": 60000 }
} }
```

4. **版本不兼容明确拒绝**：`protoVersion` 超出 hub 支持区间时回 `error.code = "proto_mismatch"`，`message` 写明哪边需要更新（扩展太旧 → 提示更新扩展文件夹；hub 太旧 → 提示升级 hub），然后断开。不静默降级出怪行为。hub 兼容旧一版扩展：旧版扩展连上时正常工作，控制台提示有新版扩展可更新。
5. **令牌错误/已吊销**：回 `error.code = "unauthorized"` 并断开；扩展停止快速重试，退避拉长到 alarms 周期，options 页显示「令牌无效，请重新配对」，不静默狂重试。
6. **同 `browserId` 重复连接**（同一浏览器两个 profile 都装了、或标签填重了）：**拒绝后连**（`error.code = "duplicate_browser"`），先连的保持；控制台报错提示改标签，避免 claim 在两个 profile 间跳。

握手完成前，hub 不下发任何原语请求；扩展除 `hello` 外不发任何帧。握手超时 5 s，超时断开。

## 3. 标签页 claim

- 扩展在 hello 后立即上报候选标签页（`tabs` 事件，§5），之后清单变化随时上报。
- hub 按（浏览器, 站点）选一个 tab（优先已有 claim，其次最近活跃），下发 `claim` 请求；扩展用 `chrome.storage.session` 打标记并回确认。每个（浏览器, 站点）恰好一个 claim。
- `release`：hub 主动释放 claim（站点下线、切换浏览器等）；扩展清标记。
- `prune`：只关带自己标记的同 host 未认领页，不动用户手开的页。
- **重启/重连后不依赖旧 tab id**：重新 hello → 上报清单 → hub 按 URL 重新发现并重新分配 claim。tab id 只在单条连接生命周期内有效。
- claim 的 tab 被关闭/导航到站外：扩展发 `tab` 事件（§5），hub 更新 claim 或重新分配；期间打到旧 tab 的原语请求回 `tab_gone` / `not_claimed`。

## 4. 方法面（hub → 扩展）

与现有 `SiteAdapter` 原语一一对应，`page/**/*.js` 不改。除注明外，`params` 都带 `site`（`muse` / `hark`，claim 由 hub 解析，扩展不认站点名以外的路由）。

| method | params | result | 超时 | 幂等 |
|---|---|---|---|---|
| `eval` | `{site, expression}` | `{value}` | 30 s | 视脚本而定，hub 按调用点判定 |
| `navigate` | `{site, url}` | `{url}` | 30 s | 是 |
| `reload` | `{site}` | `{}` | 30 s | 是 |
| `snapshot` | `{site}` | `{outline}`（AX outline + ref，格式与 relay 一致） | 15 s | 是 |
| `click` | `{site, target}`（ref 或 selector） | `{}` | 15 s | **否** |
| `press` | `{site, target, key}` | `{}` | 10 s | **否** |
| `fill` | `{site, target, value, submit, force}` | `{}` | 15 s | **否**（含 submit 时） |
| `upload` | `{site, files: [{name, size, chunks…}]}`（256 KiB 分块） | `{}` | 60 s | **否** |
| `status` | `{}` | `{browserId, extVersion, tabs, attached}` | 5 s | 是 |
| `claim` | `{site, tabId}` | `{site, tabId}` | 5 s | 是 |
| `release` | `{site}` | `{}` | 5 s | 是 |
| `prune` | `{site}` | `{closed: n}` | 10 s | 是 |

实现映射（细节见 extension-driver.md §3）：`eval` 走 `scripting.executeScript` MAIN world；`navigate`/`reload` 走 tabs API；`snapshot`/`click(ref)`/`press`/`fill`/`upload` 按需 attach `chrome.debugger`（§6）；`click(selector)` 走 scripting DOM click。

扩展 → hub 的请求只有两类：`hello`（§2）和 `request_claims`（清单变化后请求 hub 重新分配，params 为最新候选清单）。其余扩展主动信息一律走事件。

## 5. 事件面（扩展 → hub）

| event | params | 说明 |
|---|---|---|
| `page` | `{site, kind}` | MAIN-world 观察器指纹变化（复用 OBSERVER_JS 门控+节流）；hub 转 `bus.page_event` → SSE / fed-events。只报「变了」，不带页面内容 |
| `tabs` | `{tabs: [{tabId, url, title, active, lastAccessed}]}` | 候选清单（仅 muse.ai / hark.com 域名）；hello 后必发，变化时再发 |
| `tab` | `{site, tabId, change: "closed"\|"navigated", url?}` | claim 的 tab 关闭或导航 |
| `attach` | `{site, attached: bool, reason?}` | debugger attach/detach 状态变化（含空闲超时 detach、被 DevTools 抢占） |

hub → 扩展的事件只有 `ping`（§7）；其余 hub 主动动作都走请求，以便拿到确认。

## 6. debugger 挂载策略

- **按需 attach**：只有 `snapshot`、`click(ref)`、`press`、`fill`、`upload` 需要；`eval`/`navigate`/`reload`/事件观察永不 attach。
- **空闲超时 detach**：最后一次 debugger 操作后空闲 `policy.debuggerIdleDetachMs`（初定 8 s，区间 5–10 s）自动 detach，**扩展侧计时**，hub 只下发策略。一次发送流程内的多次操作共用同一次 attach，不反复闪现提示条。
- attach 失败（如用户正用 DevTools 调试该 tab）回 `error.code = "debugger_busy"`，hub 明确报错不重试；`eval` 路径不受影响。
- attach/detach 每次变化发 `attach` 事件，控制台诊断可见。

## 7. 保活、断线与重连

- **保活**：hub 每 20 s 发 `ping` 事件帧；WS 收发重置 MV3 service worker 空闲计时（Chrome 116+，Edge/Vivaldi 待实测确认）。扩展收到 ping 不必回复（帧到达本身即活动）；hub 以「最近一次收到扩展帧」判活，60 s 无任何帧判 offline 并断开。
- **断线重连**：WS close/error 后扩展指数退避重试：1 s 起、翻倍、**封顶 10 s**、带随机抖动（防多浏览器同时重连撞车）。本机连接重试成本极低，封顶取小值换恢复速度。
- **兜底唤醒**：worker 仍被回收时，`chrome.alarms` 每分钟唤醒检查连接状态，没连就重连。
- **在途请求语义**：断线时未收到响应的请求，hub 按幂等性处理——幂等方法（`status`/`snapshot`/`navigate`/`reload`/`claim` 等）可在重连后重试；**非幂等方法（`click`/`press`/`fill`/`upload`，及上层 send）明确失败、不重发**，避免重复发送。`eval` 由调用点声明幂等性。
- **连接状态验收目标**（阶段 2 实测校准）：

| 场景 | 目标 |
|---|---|
| hub 重启（supervisor 拉起约 10 s） | 最坏约 20 s 连上，典型 10–15 s |
| 浏览器重启且恢复了 muse/hark 标签页 | 1–3 s（content script 唤醒 worker） |
| 浏览器重启无相关标签页 | 最长约 60 s（alarms 兜底）；打开控制台/muse 页即触发连接 |
| 机器休眠唤醒 | 最坏约 10 s（退避封顶） |

## 8. 睡眠两层

1. **扩展 service worker 回收**：对策为 §7 的 ping 保活 + alarms 兜底。极端情况（省电模式、系统休眠、浏览器更新）仍可能断，恢复时间见 §7 表格；断开期间 hub 把该浏览器标 offline，`ensure_tab` 等重连，不丢消息。
2. **被驱动标签页睡眠**（Edge Sleeping Tabs / Vivaldi 标签休眠）：页面冻结后观察器停、`page` 事件中断，hub 侧表现为事件静默——**不等于页面无变化**，链式轮询校准保留兜底。对策：hub 60 s 页面心跳（只读 eval，沿用现有 heartbeat）；安装文档建议把 muse.ai/hark.com 加入睡眠例外并 pin 住标签页。页面被 discard 后首次操作触发重载，hub 等 composer 就绪再继续（沿用现有 ensure_ready 语义），表现为第一次操作慢几秒。

## 9. 错误码

| code | 含义 | hub 处理 |
|---|---|---|
| `unauthorized` | 令牌错误/已吊销 | 断开，控制台提示重新配对 |
| `proto_mismatch` | 协议版本不兼容 | 断开，message 指明哪边更新 |
| `duplicate_browser` | 同 browserId 已有连接 | 拒绝后连，控制台报错 |
| `unknown_method` | 方法不存在 | 记日志，视为版本错位 |
| `not_claimed` | 该（浏览器, 站点）无 claim | 重新分配 claim 后重试（幂等前提下） |
| `tab_gone` | claim 的 tab 已关闭/导航 | 更新 claim；幂等可重试，非幂等明确失败 |
| `debugger_busy` | DevTools 占用等导致 attach 失败 | 明确报错，不重试 |
| `eval_error` | 页面脚本抛错（message 带页面侧错误） | 按调用点语义处理，不自动重试 |
| `timeout` | 方法超时（§4） | 幂等可重试一次；非幂等明确失败 |
| `internal` | 扩展内部错误 | 记日志，明确失败 |

错误响应统一 `{id, ok:false, error:{code, message}}`；`message` 面向诊断日志，不含页面内容与令牌。

## 10. 安全

- **扩展独立令牌**：与控制台 token、远程访问密钥三者分离；每浏览器一把，复用远程访问密钥的生成/吊销 UX（控制台生成、options 页填入、可单独吊销）。令牌只在 `hello` 首帧出现，不进 URL、不进日志。
- **权限最小化**：`storage`、`tabs`、`scripting`、`debugger`、`webNavigation`、`alarms`；`host_permissions` 仅 `https://muse.ai/*`、`https://hark.com/*`——协议再通用也开不了别的站点。
- **无新增暴露面**：不开 `--remote-debugging-port`、不建新 profile、本机不新增无鉴权端口；`/api/ext` 与控制台同端口、令牌鉴权。
- **帧级防护**：单帧上限 1 MiB；握手前除 hello 外的帧直接断开；未知 method 拒绝；`browserId`/`site` 做字符集校验后再进日志与注册表。
- 信任边界：持有扩展令牌的本机进程能驱动 muse/hark 标签页——与控制台 token 等价，严格小于 CDP 的「任何本机进程」。

## 11. 版本演进

- `protoVersion` 为整数，破坏性变更才 +1；新增可选字段/事件不升版（接收方忽略未知字段）。
- hub 支持区间 `[N-1, N]`：兼容旧一版扩展并在控制台提示更新；扩展遇到更高版 hub 的未知 method 回 `unknown_method`，hub 据此提示升级扩展。
- 每次升版在本文件末尾追加变更记录，并同步 issue #4。

## 变更记录

- v1（2026-12-23）：首版规格。帧格式、hello/welcome 握手、多浏览器注册表与 claim、方法面/事件面、debugger 按需 attach+空闲 detach、保活/重连参数与验收目标、睡眠两层、错误码、安全模型。
