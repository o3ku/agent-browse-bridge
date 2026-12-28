# Agent Bridge 扩展（issue #4）

hub 自带的专用扩展，取代 browse.exe relay：扩展用 WebSocket 直连本机 hub
（`ws://127.0.0.1:3220/api/ext`），驱动日常浏览器里已登录的 muse.ai /
hark.com 标签页。通信合同见 [docs/ext-protocol.md](../docs/ext-protocol.md)。

## 安装（load-unpacked，不走商店）

1. Edge/Vivaldi 打开扩展管理页，开启开发者模式，「加载已解压的扩展」选本目录
   （随 Release zip 分发时选 zip 里的 `extension/`）。
2. 打开扩展选项页，填 hub 地址（本机默认 `127.0.0.1:3220`）点「配对/连接」；到 hub 控制台
   控制台主界面顶部（或「设置 → 专用扩展」）确认待配对卡片（可改节点名，默认
   `edge-<机器名>`，须与 hub 配置一致）即可，无需粘贴链接。hub 改过端口或
   在局域网另一台机器上时，在扩展选项页改 IP/端口——改地址即与旧 hub
   断开、清除旧配对，向新地址重新请求配对（令牌只对配对地址有效）。
3. 建议把 muse.ai / hark.com 加入浏览器睡眠例外并 pin 住标签页。

选项页有「显示诊断日志」开关（默认关）：打开后显示最近 200 条
连接/配对/请求错误/debugger attach-detach 事件（同类错误合并计数、
令牌脱敏、storage.session 持久化，浏览器关闭后清空），可复制/清空；
日志一直在后台记录，开关只控制显示。

选项页另有「接口观测探针」开关（默认关）：开启后向 claim tab 注入
`src/api-probe.js`（MAIN world hook fetch/XHR/WebSocket/EventSource），
把接口形态以 `[api]` 行记入诊断日志——URL 路径（id 段折叠为 `:id`、
查询只记参数名）、方法、状态、JSON 结构骨架（键名/类型/字符串长度），
不记正文、token、cookie（不读 headers）。用于评估网络接口能否替代
DOM 抓取；开启后刷新 muse/hark 页面可抓初始请求，关闭即停探针并恢复
页面原函数。

扩展 ID 由 manifest 固定 `key` 决定（`oioobjpeceegppmpkkbgbhipgfhcaiip`），
换目录重装不丢配对；hub 按该 ID 严校验升级请求的 Origin。令牌被吊销后
重新配对需在选项页手动点「配对/连接」；选项页可断开/重新配对。用户取消浏览器调试提示后，扩展会按 tab 暂停所有自动 debugger 重附（包括恢复、重载和同 tab 重新 claim），状态会显示在选项页；只有点击「恢复调试附着」才清除暂停。Hub 对暂停 tab 收到 `debugger_paused` 错误码，Hub 的普通重连/claim 不会替代用户授权。

## 状态

阶段 1+2（传输 + 只读面）：hello/welcome 握手、ping/pong 保活、退避重连、
alarms 兜底、tabs 清单、claim/release/open/close/close_tab/prune、
eval（MAIN world，页面 CSP 拦截时 nonce 注入兜底，路径见 status.evalVia）、
navigate/reload、status。
阶段 3（debugger 真实输入）：`snapshot`（AX outline + ref，格式见协议
§4.1）、`click`（ref/selector 都是可信点击，遮挡/不可见回
`not_actionable`，CDP 失败 DOM 兜底标 `via:"dom"`）、`press`、`fill`、
`upload`。debugger 按需 attach，空闲 `policy.debuggerIdleDetachMs`
（默认 8 s，含 eval 在内的任何请求重置计时）后 detach，状态经 `attach`
事件上报；DevTools 占用 claim 页时这些方法回 `debugger_busy`，关闭
DevTools 后重试（eval 不受影响）。
阶段 4（页面事件观察器）：MAIN 世界观察器（`src/page-observer.js`，
指纹门控 + 200 ms 合并，源自已移除 CDP 驱动的 OBSERVER_JS；另观察
`aria-label`/`disabled` 属性变化，Send→Stop、ask 启用不漏报）经 ISOLATED
桥（`src/page-bridge.js`）把 `page` 事件（transcript/activity/navigated，
只报「变了」不带内容）送到 SW 转发 hub。观察器由 SW 程序化注入、**只进
claim tab**（非 manifest content script，非 claim 页不注入），文档导航
提交后重注入，claim 结束时停止；注入/停止按 tab 串行，SW 每代的
generation token 种入两世界，新代替换扩展重载后的孤儿桥/观察器（继承
指纹基线，事件不断流）且注入后校验两世界确实装上。SW 侧对 `page`
事件限流合并（200 ms 窗口，伪造 postMessage 洪泛不钉 SW/hub）。信任层级
说明：MAIN 世界与页面脚本同级，页面脚本可以伪造 page 事件、也可以发
`__abPageObserverStop` 停掉观察器——两者都只是自损这条提示通道（hub
收到事件只重读状态、轮询校准兜底），不构成越权；
SW/hub 离线时事件直接丢弃不排队，hub 轮询校准兜底。注入状态见
`status.observerSites`（注入失败不假报）。

## 测试

```sh
node extension/test/mock-hub.mjs
```

mock hub 按协议模拟 hub 侧（握手、令牌绑定、同令牌顶旧 4001、ping、
请求关联），扩展核心逻辑（`src/connection.js`、`src/tabs.js`、`src/debugger.js`）与 chrome
API 解耦，在 node 下直接跑一致性测试；观察器/桥脚本以 node:vm + fake DOM
跑真实文件。
