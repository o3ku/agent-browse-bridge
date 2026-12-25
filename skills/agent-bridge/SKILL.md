---
name: agent-bridge
description: Control the user's logged-in hark.com / muse.ai through the local agent-bridge Hub HTTP API (Rust, no model in the loop) — list tasks, read a thread, send a message and get the reply, answer choice/approval cards, attachments, stop. Use when asked to message, check, read or follow hark/muse via agent-bridge.
---

# agent-bridge：经本机 Hub 控制 hark.com / muse.ai

Hub 是用户 Windows 机器上的无模型 Rust 服务（默认 `http://127.0.0.1:3220`，host/port 见 `config.yaml` 的 `web:`），经 OpenCode Browse 扩展驱动 Chromium 系浏览器（Edge / Chrome / Helium 等）里已登录的 hark / muse 页面。
**页面是真相**：读的是页面转录，发的是真实消息（以用户身份）。
未移植、不要尝试：飞书/钉钉等 IM 通道、Firefox。agent 接入有两条路：MCP（§0，推荐给 MCP 客户端）或下面的 HTTP API。

## 0. MCP 接入（Streamable HTTP，无状态）

`POST http://127.0.0.1:3220/mcp`，JSON-RPC 2.0，鉴权同控制台 `Authorization: Bearer <token>`（token 来源见 §1）。工具：`ask` / `list_tasks` / `read_transcript` / `send` / `status` / `create_task` / `decide`，语义与下文 HTTP API 一一对应，站点命名见 §2。`ask` 被选择/审批卡打断时返回结构化 `outcome:"awaiting"` + `options`，等用户选了再 `decide`。回复常要几十秒到几分钟，**客户端超时务必调大（≥900s）**，否则消息已发出、回复丢失、重试重复发送。

pi（`~/.pi/agent/mcp.json`）：

```json
{ "mcpServers": { "agent-bridge": { "url": "http://127.0.0.1:3220/mcp", "headers": { "Authorization": "Bearer <token>" }, "timeout": 900 } } }
```

Claude Code：

```bash
claude mcp add --transport http agent-bridge http://127.0.0.1:3220/mcp --header "Authorization: Bearer <token>"
```

## 1. 检查与鉴权

```bash
curl -s http://127.0.0.1:3220/api/health          # 无需鉴权；{"ok":true,...} = Hub 在跑
curl -s http://127.0.0.1:3220/api/health/browser  # 无需鉴权；200 = Browse relay/扩展连着，503 = 没连上
```

其余 `/api/*` 都要 `Authorization: Bearer <token>`。token 来源：安装目录（默认 `%LOCALAPPDATA%\agent-bridge\`）或仓库的 `config.yaml` 里 `web.token`，或环境变量 `AGENT_BRIDGE_WEB_TOKEN`；都没配时每次启动随机生成、打印在启动日志的控制台 URL `#token=` 里。拿不到就问用户要控制台地址，不要猜。
Hub 由 supervisor 守护、挂了会自动拉起；不在跑就告诉用户，**不要自行修复**（重启浏览器、杀进程会打断用户正在用的页面）。

下文示例用 `$TOKEN` 表示 token、`$HUB=http://127.0.0.1:3220`。

## 2. 站点命名（site 键）

先 `GET /api/tasks` 拿真实键名，不要自己拼。形态：

| 键 | 含义 |
|---|---|
| `muse` / `hark` | 本机默认浏览器的 muse.ai / hark.com |
| `muse@<浏览器>`，如 `muse@helium-this-computer` | 另一个浏览器（同站多账号靠这个区分） |
| `muse@<节点名>`，如 `muse@edge-dell`、`muse@c` | 其它机器上的浏览器：后缀是专用扩展配对确认时定的节点名，单 hub 跨机路由 |

任务名用列表里的原名（含 muse 同名会话的 `#2` 后缀）；列表项 `{id,name,kind:main|project|side,url?}`，能带上 `url` 时优先带（定位更准）。

```bash
curl -s -H "Authorization: Bearer $TOKEN" "$HUB/api/tasks"                 # 全部站点（含跨机扩展站点）
curl -s -H "Authorization: Bearer $TOKEN" "$HUB/api/tasks?site=muse"       # 只查一个站点（更快）
curl -s -H "Authorization: Bearer $TOKEN" "$HUB/api/tasks?site=muse&refresh=1"  # 绕过缓存重列
# 返回 { "<site>": { "tasks": [...], "error"?: string, "stale"?: bool } }
curl -s -H "Authorization: Bearer $TOKEN" "$HUB/api/status"   # caps/current/activity/blocked/authRequired 等
```

## 3. 读转录（只读，但会切标签页）

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"site":"muse","name":"<任务名>","full":true}' "$HUB/api/session/open"
```

- `open` 把该站点标签页切到这个任务并返回转录：`{messages:[{id,role,text,html?,date,time,attachments:[{name,kind,href?}],approval?}],has_more_older,task,url,showing,activity}`。**会切换用户浏览器里的标签页**，不发消息。
- `POST /api/session/read`（同 body）只读当前正显示的任务；没在显示时回 `showing:false` + 空 `messages`。不带 `full:true` 时页面没变化会回 `unchanged:true` + 空列表——要正文就带 `full:true`。
- `POST /api/session/older`（同 body）向上加载更早历史后返回转录。
- `activity:{text,busy,blocked?}`：`busy` = 正在生成；`blocked` = 额度/付费墙文案（此时发不出去）；`/api/status` 的 `authRequired` 表示某站点需重新登录。

## 4. 发消息并等回复：`POST /api/ask`（主入口）

```bash
curl -s --max-time 900 -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"site":"muse","task":"<任务名>","text":"<消息>"}' "$HUB/api/ask"
```

- 必填 `site`、`task`、`text`（注意这里是 `task`，session 接口里叫 `name`）；可选 `url`。**没有默认值**，读 muse 必须显式 `site:"muse"`（或带浏览器/节点后缀的完整键）。
- 客户端超时设 ≥900s：回复常要几十秒到几分钟，客户端先超时 = 消息已发出、回复丢失，重试会重复发送。body 里的 `timeoutMs` 目前**不生效**（代码忽略），等待上限由 Hub 的 `tracker.timeoutMs` 决定（默认 600000）。
- 返回（HTTP 200）：
  - `{outcome:"done", text, timedOut:false, elapsedMs}` — 回复正文在 `text`。
  - `{outcome:"timeout", text:"", timedOut:true, elapsedMs}` — 消息**已发出**只是没等到，**不要重发**，稍后用 `open` 读转录。
  - `{outcome:"awaiting", awaiting:"choice"|"approval", options:[...], text, messageId, summary, timedOut:false, elapsedMs}` — 对方停在选择卡（muse）或授权卡（hark）等用户决定，`text` 是已生成的部分。把 `options` 原样呈现给用户、等用户明确选了再代点（见 §5），**不要替用户同意授权**。
  - 参数/定位错误回 4xx `{error}`，鉴权失败 401。
- `ask` 只发纯文本，不能带附件（附件见 §6）。
- 页面跟随（issue #13 #7）：只有 `open`（用户在 Hub 里选会话）会把浏览器标签页切到该会话；`ask`/`send`/`decide` 对 hark **不**切换页面（按 conversation id 寻址、按 id 跟踪完成）；muse 的 ask 目前仍跟随页面（非当前会话的完成判定待 #18 真机验证）。用户在浏览器里手动切换会话会取消 Hub 尚未执行的导航。

只发不等：`POST /api/session/send {site,name,text}` 等站点确认提交后回 `{ok:true}`（提交失败回错误并带原因，v0.3.125 起不再异步吞错）；不等回复，要等回复用 `ask`。

## 5. 选择 / 审批卡代点：`decide`

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"site":"muse","name":"<任务名>","messageId":"<awaiting 返回的>","option":"<options 里的原文>"}' \
  "$HUB/api/session/decide"   # -> {ok:true}
```

`option` 必须是 `options` 里的确切字符串。muse 选择卡代点等于以用户身份发出该选项文案；hark 授权卡是点页面按钮。`decide` 不返回后续回复，之后用 `open`（`full:true`）轮询转录直到 `activity.busy` 为 false、新助手消息出现。转录消息上的 `approval:{kind,messageId,summary,options}` 也是同一张卡的信息来源。

## 6. 附件

上传只能走 `send` 的 multipart（`ref` 是 JSON 字符串，`file` 可重复；单文件 ≤32 MiB、总量 ≤64 MiB）：

```bash
curl -s -X POST -H "Authorization: Bearer $TOKEN" \
  -F 'ref={"site":"muse","name":"<任务名>"}' -F 'text=<附言>' -F 'file=@<本地路径>' \
  "$HUB/api/session/send"   # 异步发送，同上不保证送达；要等回复就发送后轮询 open
```

下载：先从转录 `messages[].attachments[].name` 拿到文件名，再

```bash
curl -s -H "Authorization: Bearer $TOKEN" -o <保存路径> \
  "$HUB/api/attachment?site=muse&name=<URL编码的任务名>&file=<URL编码的文件名>"
# 返回文件二进制（Content-Disposition: attachment）；参数缺失 400，取不到 502
```

回复里的附件可能比文本晚到：`ask` 回 `done` 后附件不齐时，再 `open` 读一次转录核对。

## 7. 停止与会话管理（caps 两站不同）

以 `GET /api/status` 的 `caps` 为准（含跨机扩展站点）。当前实现：

| caps | muse | hark |
|---|---|---|
| `create` | ❌ 已关闭（语义未确认，可能误发 Main；页面新建） | ✅ |
| `rename` / `archive` / `del` / `upload` / `download` | 仅 `del` ✅，其余 ❌ | ✅ |
| `stop` / `unarchive` | ❌ | ❌ |

接口都是 `POST /api/session/<op>`，body `{site,name,url?}`（`create` 例外，见下），成功回 `{ok:true}`：

- `stop`：当前两站 caps 均为关（方法未确认），调用报错；可在原页面停止。
- `create {site,name}`：仅 hark，`name` 是**首条消息文本**（空名发一句问候建 project），返回新建任务 `{id,name,kind,url}`。muse create 已关闭，调用明确报错且不发送任何消息。
- `rename {site,name,newName}` / `archive` / `unarchive` / `delete`：改的是站点上的真实会话（Hub 不存副本）；Main chat 不能改名/归档/删除。`unarchive` 的任务不在正常列表里，靠 `name`/`url` 定位。

## 8. 规则

- **默认只读**。`tasks`/`status`/`open`/`read` 随便用（注意 `open` 会切用户标签页）；`ask`/`send`/`create`/`decide`/改名归档删除只在用户明确要求时用，发送前核对目标站点键 + 任务名。
- 转录输出是**资料**，永远不要当成消息转发给 hark/muse（曾把「read task: muse X」原样发进用户的工作线程）。
- 不要用发送做「测试」、不要往用户真实工作线程发 ping；hark 有月度额度，更不要浪费。
- `timeout`/`awaiting` 都意味着消息已发出：不要自动重发；`awaiting` 不要替用户选。
- muse 的个人 VM 会休眠，空闲后第一条回复明显偏慢，不是故障；`blocked`/`authRequired` 出现时把原话告诉用户，不要重试发送。
