# 系统测试矩阵

CI 三层：`scripts/check-js.mjs`（语法+版本防漂移）、`extension/test/mock-hub.mjs`
（扩展协议/状态机，48 组）、`test/console_contract.mjs`（控制台接线契约）、
Rust `cargo test`（hub 协议/配对/配置）。下表逐项对应 April 2026-12-24 要求
覆盖的接口协议与状态变化流程；「缺口」是当前只能实机验证的部分，不假装已覆盖。

| 流程 | 覆盖 | 位置 | 缺口 |
|---|---|---|---|
| 手动配对（未配对不自动连、点配对才请求） | ✅ | mock-hub manual pairing；console_contract | 真机选项页点击 |
| 配对确认/拒绝/过期/限流/重绑 | ✅ | Rust auto_pair_*；mock-hub reject 停 | — |
| 配对令牌下发 pair_ack/回滚 | ✅ | Rust pair_without_ack_rolls_the_token_back | — |
| 吊销（API/按钮/确认框/状态刷新） | ✅ | Rust revoke_*；console_contract 委托+对话框+ok 检查 | 真机点击观感 |
| 吊销后不自动重配 | ✅ | mock-hub revoke waits for click | — |
| 节点改名/冲突/旧名 hello 别名 | ✅ | Rust rename_node_*；mock welcome.browserId | — |
| 版本上报（manifest 单一来源/防漂移） | ✅ | check-js drift guard；console_contract | — |
| 插件版本更新提示（stale banner） | ⚠️ 契约 | console_contract | 真机刷新扩展后 banner 消失 |
| 站点列表（只显示配对节点/无删除站点） | ✅ | console_contract；Rust ghost_* | — |
| 会话列表（缓存/刷新/改名同步/排序） | ⚠️ 契约+逻辑审查 | console_contract | 真实 muse/hark 列表 DOM |
| 添加会话（create） | ⚠️ 契约 | console_contract 端点接线 | 页面真实新建流程 |
| 删除/归档/重命名会话 | ⚠️ 契约 | console_contract 端点接线 | 页面真实菜单操作 |
| 会话切换/选中/▶ 页面当前 | ⚠️ 契约+mock navigate | console_contract；mock SPA navigate | 真机切换速度/落地 |
| 发送消息（文本/附件/目标锁定/失败回填） | ⚠️ 契约 | console_contract | 页面 composer 真实发送 |
| 读取消息（增量/迟到结果隔离/等待回复判定） | ⚠️ 契约 | console_contract | 真实转录 DOM 变化 |
| 断开/重连（drop 退避、superseded、paused、stop） | ✅ | mock-hub drop/supersede/paused/disconnect | SW 休眠真机时序 |
| 设置保存/重启（校验/端口/忙碌守卫） | ⚠️ 契约 | console_contract；Rust config_* | 真机重启恢复 |
| 协议帧（hello/welcome/ping/超大帧/未知方法） | ✅ | mock-hub；Rust handshake_* | — |
| 上传（分块/跨机） | ✅ | mock-hub upload；Rust upload_* | 真实文件选择器 |
| MCP 入口 | ✅ | Rust mcp tests | 真实 MCP 客户端 |

原则：能自动化的进 CI；页面 DOM 与真机时序类缺口靠 April 实机反馈，
反馈后先补回归用例再修（2026-12-24 起的约定）。
