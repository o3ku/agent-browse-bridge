# 系统测试矩阵

CI 三层：`scripts/check-js.mjs`（语法+版本防漂移）、`extension/test/mock-hub.mjs`
（扩展协议/状态机，68 组）、`test/console_contract.mjs`（控制台接线契约）、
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
| 添加会话（create） | ✅ hark 契约；muse 已关闭 | console_contract 入口守卫行为 + Rust HTTP create 报错 + mock-hub create 零网关调用 | hark 页面真实新建流程 |
| 删除/归档/重命名会话 | ⚠️ 契约 | console_contract 端点接线 | 页面真实菜单操作 |
| 会话切换/选中/▶ 页面当前 | ⚠️ 契约+mock navigate | console_contract；mock SPA navigate | 真机切换速度/落地 |
| 发送消息（文本/附件/目标锁定/失败回填原会话草稿） | ✅ 行为 | console_contract 实际 send 函数 + 延迟拒绝 apiForm（切 B 后失败不污染 B、新输入不被覆盖）；Rust ask 基线划界 | 页面 composer 真实发送 |
| 读取消息（增量/迟到结果隔离/等待回复判定） | ✅ 行为 | Rust ask：同文问题/同文回复/历史滞后/基线失败/旧已选卡/新卡 awaiting/sent_id；console_contract | 真实转录 DOM 变化 |
| 断开/重连（drop 退避、superseded、paused、stop；WS ping 5s/15s 判死、短命连接不清退避、稳定 60s 清零防重连风暴） | ✅ | mock-hub drop/supersede/paused/disconnect/flapping | SW 休眠/虚拟网卡抖动真机时序 |
| 控制台左右布局（左栏通顶 logo/搜索/折叠、折叠窄栏隐藏搜索与文字保留状态点/tooltip/持久化、右栏会话→节点→agent→空白→连接心跳→日志→设置顺序、长名截断、移动端列表/会话互斥） | ✅ 契约+本地渲染截图 | console_contract 布局组；stub 桌面/折叠/移动截图 | 真机窄窗口/折叠切换/移动设备观感 |
| 页面心跳（默认 15s 低优先级、muse runtime 快照/hark status、近期调用/忙碌跳过、首次失败 stale+5s 确认、第三次 recover、多节点并发防堆积、SW keepalive 10s+alarm、heartbeatMinutes 仅心跳关时兜底） | ⚠️ 契约+逻辑 | Rust muse poll-op/熔断；console_contract 心跳文案 | 真机睡眠恢复时延/多节点 eval 队列 |
| 设置保存/重启（校验/端口/忙碌守卫） | ⚠️ 契约 | console_contract；Rust config_* | 真机重启恢复 |
| 协议帧（hello/welcome/ping/超大帧/未知方法） | ✅ | mock-hub；Rust handshake_* | — |
| 上传（分块/跨机） | ✅ | mock-hub upload；Rust upload_* | 真实文件选择器 |
| MCP 入口 | ✅ | Rust mcp tests | 真实 MCP 客户端 |
| 频繁切换（60 次轮换）/并发切换 last-wins | ✅ | Rust stress_tests（并发用 open 门闩同步：旧请求进 open_task 后重选当前会话，单独跑 20 次全过）；mock-hub stress | 真机页面加载时序 |
| 切换中发送（目标锁定串行） | ✅ | Rust send_during_switch | 真实 composer |
| 断开重连中切换 | ✅ | Rust disconnect_mid_switch；mock drop+reconnect navigate | SW 休眠真机时序 |
| 改名/删除后切换（id 主键/已不存在报错） | ✅ | Rust rename_then_switch/delete | 页面真实菜单 |
| 旧扩展版本（unknown_method 升级提示/id-only ref） | ✅ | mock stress old extension；Rust collapsed/id-only | 真机旧扩展 |
| 侧栏收起/首页态（name 不可读、SPA 无锚点整页兜底） | ✅ | Rust collapsed_sidebar；mock home full-nav via=full | 真实 muse DOM |
| 结构化日志（op/site/id/ms/result/err，脱敏） | ✅ | hub Bus::op + 扩展 dispatch op=；stress 断言日志行 | — |
| TabGate 排队取消（issue #13 项1：外层 timeout/abort 高低队首与非队首、内部超时、后续可完成队列归零） | ✅ | Rust tab_gate_*（WaitGuard Drop 清理） | 真机 activity 4s 外层超时复现 |
| 消息归属/并发切换（issue #13 项2：A→B→C→A 最终绑定 A、旧卡拒绝、失败草稿回原会话） | ✅ | Rust concurrent_a_b_c_a + ask 边界/旧卡 + muse validate_decide；console_contract 草稿 | 真机快速连点 |
| 每站点快照/事件一次消费（issue #13 项3/4：invalidate 只清单站、慢节点不拖状态读、Hub 消费 page 事件无 SSE 亦刷新、并发 poll 合并探针） | ✅ | Rust per_site_current_snapshot_and_hub_event_consumption（探针计数+慢节点 300ms） | 多机实测 P95（项17 基准） |
| 快照规模 1/5/10 节点（PR #14 移植：热读零探测、单站 invalidate 只重探该站、10 节点含 500ms 慢节点过期读 <150ms 且各恰一次后台刷新）；节点重连清退避 | ✅ | Rust snapshot_scale_* + node_back_online_* | 真实节点数 P95/P99（项17） |
| muse 睡眠 debugger 兜底（recover_runtime：常规成功不 attach、runtime 拆除+reload 仍失败/连续 eval timeout 才 attach、CDP 不支持降级记录、attach 失败/DevTools 占用明确错误、恢复成功 detach、失败不循环、并发单飞/冷却、写操作 timeout 不重发、轮询熔断+快照指数退避回 stale；恢复成功事件传播清退避+fresh probe/list+控制台重读回第一档、恢复后仍失败不假报可用；重连立即 fresh probe/list、熔断 stale 不叠加退避、熔断前两步 2/5s 使启动/首次失败→attach 尽量 <60s；claim/重连 startup_check 健康不 attach/失败 debugger 恢复/update 强制重注入验证/inject_failed 区分、hub claim 成功立即 fresh probe） | ✅ 行为 | mock-hub debugger recovery 组；Rust muse 触发分类/写安全 + session 退避/恢复传播 + browse 映射；console_contract recovered 重读 | Vivaldi 实机：CDP lifecycle/focus 是否支持、长 hidden runtime 拆除/冻结 renderer 真恢复、提示条短暂出现 |
| 站点图标稳定（轮询重渲染复用节点、reported favicon 消失/交替不换 src、失败 src 记忆、可用抖动不闪 grayscale、固定 16×16） | ✅ 行为 | console_contract provider-icon 提取运行 | 真机侧栏多轮轮询观感 |
| 扩展 options 版本显示（运行时 manifest、禁硬编码） | ✅ | check-js guard；console_contract | 真机重载扩展后标题版本 |
| 页面跟随（PR #14 移植：hark ask/send/upload/download 不抢页面、muse ask/send 跟随、decide/older 不切页；muse 活动按会话作用域，未知 known=false 不判完成、Main bound 不串话；NavSync pending 按 seq 清） | ✅ 行为 | Rust ask_send_follow_rule_* + adapter NavSync seq 测试；mock-hub muse activity session-scoped（s2/Main 未知、delta 证明 busy、过期 delta 未知） | 非当前会话专项真机（项18）：muse 非当前完成判定、hark 后台 ask 实机 |

| claim 竞态/去重（eval 等 claim ack、主动分配、重复 claim 去重、扩展短等自愈、dispatch eval_op/queue/tab 状态日志） | ✅ 行为 | Rust handshake claim 门控；mock-hub eval-before-claim | 真机 SW 重启时序 |
| hark 睡眠（startup 真 ping/auth 区分、eval timeout 熔断 stale、≥3 debugger 恢复、读重试/写不重发、recovered 事件传播） | ✅ 行为 | mock-hub startup hark ok/auth/recovered；Rust hark 分类/熔断/写安全 | 真机 hark 长 hidden 恢复 |
| transcript 新鲜度/顺序/选择卡（事件 tap generation/runtime 替换重订阅、尾 delta trailing、awaiting 1s 轮询+隐藏继续+失败封顶 5s、本地回显保留、fresh 原序胜缓存颠倒/同分钟无时间戳、单选项虚线卡 decide 后快速轮询） | ✅ 行为 | mock-hub observer/muse api；console_contract merge-tx 提取运行 | April 截图场景真机复测 |
原则：能自动化的进 CI；页面 DOM 与真机时序类缺口靠 April 实机反馈，
反馈后先补回归用例再修（2026-12-24 起的约定）。

## 日志样例（结构化 op 行）

```
# hub 控制台诊断/日志（Bus::op，同时进 traces）
op=open site=muse@116.vivaldi id=d2d0f334-… name="Deploy updated Cloudflare worker" ms=842 result=showing
op=open site=muse@116.vivaldi id=003819dd-… name="Fix Word…" ms=120 result=superseded
op=send site=muse@116.vivaldi id=d2d0f334-… name="Deploy…" ms=3100 result=sent files=0
op=open site=muse@116.vivaldi id=ccc name="Gamma" ms=45 result=error err="[muse@116.vivaldi] 会话「Gamma」已不存在…"
op=ext_connect site=116.vivaldi id=- name="ext 0.4.12 sites=muse,hark" ms=0 result=connected
# 扩展选项页诊断日志（dispatch）
op=navigate req=h-42 site=muse ms=318 result=ok via=spa
op=navigate req=h-43 site=muse ms=1904 result=ok via=full
op=eval req=h-44 site=muse ms=30012 result=timeout cap=32000
op=eval req=h-45 site=hark ms=61 result=error code=not_claimed err="…"
op=muse_eval_circuit site=muse@116.vivaldi muse_op=activity streak=3 breaker_ms=20000 result=open
op=debugger_recovery site=muse@116.vivaldi muse_op=list reason=eval_timeout_streak trigger_count=3 result=recovered stage=probe_after_reload attach=attached lifecycle=ok focus=unsupported reload=true probe=ok detach=detached discarded=false frozen=true active=false lastAccessed=123 ms=8420
```

不记录：消息正文、eval 表达式、token（脱敏：Bearer/token=/长 hex 掩码）。

- 站点增删热生效：配对/吊销/改名/配置保存后适配器热重建、driver 热切换，无需重启 hub（ext 测试断言 restartNeeded=false；仅监听地址/端口变更仍需重启）。

| hark 纯接口版（list/create/rename/delete/history/send/status/upload/download） | ⚠️ mock fetch 形态 | mock-hub hark api script | 真实 hark 账号全流程（一次性验证清单） |
| muse 纯借页面连接（list/history/activity/send/decide/delete；node_id/capabilities 捕获 tap 持久化；create 已关闭零网关调用；rename/archive/stop/upload/download 未确认 caps 关） | ⚠️ mock vm | mock-hub muse api script（ctx 捕获、send 参数逐字复用、Main 解析、create 关闭/decide/delete） | 真实 muse 一次性清单：hub 发 Main+side chat、选择卡、删测试会话、列表/历史角色与标题（新建语义确认前 create 保持关闭） |
| muse 对象定位+store 探针（document_start hook WS 栈；__hatch_store__/gateway 结构骨架、函数清单、候选路径、订阅变更键；三期 descriptors 方法清单/getSnapshot 骨架/填充后 chat 样本、id 键脱敏；四期 sendRequest/onEvent/onClientInvoke 透明包装（method 名/params 键/三参/返回值/回调载荷骨架，getSnapshot/subscribe 拦截+原地包装，stop 还原）+populated 采样放宽；五期 sessions.list/chat.history/chat.stream/session.*/chats.* 调用与 result 骨架优先不限流；六期发送漏记修复（SW 120/min 探针门+logbook 淘汰对 chat.* 诊断行豁免、注册行每名首条、document_start 赋值陷阱即时包装所有 runtime/snapshot 实例+rt#/snap# 诊断、pendingSend send-signal/send-miss? 未命中诊断）；只记键名/类型/函数名/字符串长度，无正文/token/id） | ⚠️ mock vm | mock-hub muse locate+store probe（57 组含 muse api 借连接、探针门豁免、runtime 替换陷阱、chat.* 不限流、send-miss） | 真实 muse 页面刷新+切换/发送后 [store] 日志（重点 sendRequest name=chat.* / send-signal / send-miss?） |
