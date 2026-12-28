//! Streamable HTTP MCP endpoint (POST /mcp): JSON-RPC 2.0, stateless.
//!
//! The protocol layer here is pure (request Value in, response Value out) so it is unit-testable without a
//! hub; web.rs owns auth and the async tool dispatch, reusing the same session logic as /api/*.
//! Stateless by design: no Mcp-Session-Id is issued or required (a client that sends one is accepted and
//! ignored), every POST is self-contained, and there is no server-initiated stream — GET /mcp answers 405,
//! which the Streamable HTTP spec explicitly allows for servers that do not offer an SSE stream.
use serde_json::{json, Value};

/// Protocol revisions this endpoint speaks. initialize negotiates: echo the client's version when it is one
/// of these, otherwise answer with the newest we support (the client then decides whether to proceed).
pub const PROTOCOL_VERSIONS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];

const SITE_DESC: &str = "Site key: \"muse\" or \"hark\" (default browser), or \"muse@<browser>\" for another browser/account/machine (e.g. \"muse@helium-this-computer\", \"muse@edge-dell\", \"muse@c\" — the suffix is the paired extension's node name). Call list_tasks/status first to learn the real keys; never guess.";
const TASK_DESC: &str = "Task (conversation) name exactly as list_tasks reports it, including any \" #2\" suffix for same-name muse chats. \"Main chat\" is the main conversation.";

fn site_schema() -> Value { json!({ "type": "string", "description": SITE_DESC }) }
fn task_schema() -> Value { json!({ "type": "string", "description": TASK_DESC }) }
fn url_schema() -> Value { json!({ "type": "string", "description": "Optional task URL from list_tasks; when present it locates the task more reliably than the name." }) }

/// The tool catalogue served by tools/list. Descriptions carry the site-naming rules because an MCP client
/// sees nothing else of this hub.
pub fn tools() -> Value {
    json!([
        {
            "name": "ask",
            "description": "Send a message to a hark.com / muse.ai task as the user and wait for the reply. Returns the reply text; if a muse agent stops on a choice card, returns structured JSON with outcome=\"awaiting\" and the options (present them to the user, then call decide); hark approval cards are not yet supported. outcome=\"timeout\" means the message WAS sent but no reply arrived in time: do not resend, read_transcript later. outcome=\"unknown\" means the send was issued but unconfirmed and may already have landed: do NOT resend, check read_transcript first. Replies often take tens of seconds to minutes; set a generous client timeout (>= 900 s).",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(), "task": task_schema(), "url": url_schema(),
                "text": { "type": "string", "description": "Message text to send." },
                "timeoutMs": { "type": "integer", "minimum": 0, "description": "Accepted for compatibility; currently ignored — the hub tracker timeout (default 600000 ms) governs the wait." }
            }, "required": ["site", "task", "text"] }
        },
        {
            "name": "list_tasks",
            "description": "List tasks (conversations) per site. Without site, lists every site; with site, only that one (faster). Each entry: {id, name, kind: main|project|side, url?}. Read-only, but listing may read the site's page.",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(),
                "refresh": { "type": "boolean", "description": "Bypass the 60 s task-list cache and re-read the page." }
            } }
        },
        {
            "name": "read_transcript",
            "description": "Read the most recent messages of a task as plain text (role-prefixed, attachments and pending muse choice cards noted). This switches that site's browser tab to the task; it sends nothing.",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(), "task": task_schema(), "url": url_schema(),
                "limit": { "type": "integer", "minimum": 1, "maximum": 60, "description": "How many recent messages to return (default 12, max 60)." }
            }, "required": ["site", "task"] }
        },
        {
            "name": "send",
            "description": "Send a message to a task WITHOUT waiting for the reply. structuredContent outcome=\"accepted\" confirms submission; outcome=\"unknown\" means it may already have been sent — do NOT resend, check read_transcript first. Prefer ask when the reply matters.",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(), "task": task_schema(), "url": url_schema(),
                "text": { "type": "string", "description": "Message text to send." }
            }, "required": ["site", "task", "text"] }
        },
        {
            "name": "status",
            "description": "Per-site agent state: activity (busy/text/awaiting/blocked quota), authRequired (site needs re-login), lastPing heartbeat, current task, caps. Read-only.",
            "inputSchema": { "type": "object", "properties": {} }
        },
        {
            "name": "create_task",
            "description": "Create a new hark project (muse create is DISABLED until its semantics are confirmed — a muse call errors explicitly and sends nothing; create muse chats in the muse page). name/text is the FIRST MESSAGE sent into it (hark: empty sends a greeting). Returns the created task; the tab is left showing it.",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(),
                "name": { "type": "string", "description": "First message text (same as text; name wins when both are given)." },
                "text": { "type": "string", "description": "First message text (alias of name)." }
            }, "required": ["site"] }
        },
        {
            "name": "decide",
            "description": "Answer a pending muse choice card (hark approval decide is not supported yet and errors explicitly) in a task by picking one of its options, exactly as reported by ask (outcome=awaiting) or read_transcript. Only call after the user has explicitly chosen; never approve on the user's behalf. Returns no follow-up reply — poll read_transcript/status afterwards. outcome=\"unknown\" means the option may already have been sent: do NOT decide again, check read_transcript first.",
            "inputSchema": { "type": "object", "properties": {
                "site": site_schema(), "task": task_schema(), "url": url_schema(),
                "option": { "type": "string", "description": "The exact option string from the card." },
                "messageId": { "type": "string", "description": "Card message id from ask/read_transcript; optional — when omitted the pending card is located from the transcript." }
            }, "required": ["site", "task", "option"] }
        }
    ])
}

pub fn is_tool(name: &str) -> bool {
    matches!(name, "ask" | "list_tasks" | "read_transcript" | "send" | "status" | "create_task" | "decide")
}

/// What the transport should do with one JSON-RPC message.
pub enum Action {
    /// Answer with this JSON-RPC response object.
    Reply(Value),
    /// A notification (or a client response): answer 202 with no body.
    Accepted,
    /// tools/call: dispatch (name, arguments) and answer with tool_result / tool_error under this id.
    Call { id: Value, name: String, args: Value },
}

fn result(id: Value, v: Value) -> Value { json!({ "jsonrpc": "2.0", "id": id, "result": v }) }
fn error(id: Value, code: i64, message: &str) -> Value { json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } }) }

/// Parse and route one JSON-RPC message. Pure: no hub access, never panics on malformed input.
pub fn handle_message(msg: &Value) -> Action {
    let Some(obj) = msg.as_object() else {
        return Action::Reply(error(Value::Null, -32600, "invalid request: expected a JSON-RPC object"));
    };
    // A message with result/error and no method is a client response to a server request; we never send
    // server requests, so just accept it.
    let Some(method) = obj.get("method").and_then(|m| m.as_str()) else {
        if obj.contains_key("result") || obj.contains_key("error") { return Action::Accepted; }
        return Action::Reply(error(obj.get("id").cloned().unwrap_or(Value::Null), -32600, "invalid request: method missing"));
    };
    let id = obj.get("id").cloned();
    // Notifications have no id and must never be answered (JSON-RPC), whatever the method.
    let Some(id) = id else { return Action::Accepted; };
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    match method {
        "initialize" => {
            let want = params.get("protocolVersion").and_then(|v| v.as_str()).unwrap_or("");
            let version = if PROTOCOL_VERSIONS.contains(&want) { want } else { PROTOCOL_VERSIONS[PROTOCOL_VERSIONS.len() - 1] };
            Action::Reply(result(id, json!({
                "protocolVersion": version,
                "capabilities": { "tools": { "listChanged": false } },
                "serverInfo": { "name": "agent-bridge", "version": crate::update::CURRENT },
                "instructions": "Drives the user's logged-in hark.com / muse.ai pages through their local browser. Default to read-only tools (list_tasks, read_transcript, status); ask/send/create_task/decide act as the user and need their explicit request. Site keys: muse/hark, muse@<browser> (suffix = paired extension node name, incl. other machines) — learn real keys from list_tasks/status."
            })))
        }
        "ping" => Action::Reply(result(id, json!({}))),
        "tools/list" => Action::Reply(result(id, json!({ "tools": tools() }))),
        "tools/call" => {
            let name = params.get("name").and_then(|n| n.as_str()).unwrap_or("").to_string();
            if name.is_empty() { return Action::Reply(error(id, -32602, "tools/call: params.name is required")); }
            if !is_tool(&name) { return Action::Reply(error(id, -32602, &format!("unknown tool: {name}"))); }
            let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
            if !args.is_object() { return Action::Reply(error(id, -32602, "tools/call: params.arguments must be an object")); }
            Action::Call { id, name, args }
        }
        _ => Action::Reply(error(id, -32601, &format!("method not found: {method}"))),
    }
}

/// Validate tool arguments (the part that needs no hub). Returns a human-readable problem, or None.
pub fn validate_args(name: &str, args: &Value) -> Option<String> {
    let req_str = |key: &str| -> Option<String> {
        match args.get(key).and_then(|v| v.as_str()) {
            Some(s) if !s.trim().is_empty() => None,
            _ => Some(format!("{name}: \"{key}\" (non-empty string) is required")),
        }
    };
    let opt_str = |key: &str| -> Option<String> {
        match args.get(key) { None | Some(Value::Null) => None, Some(v) if v.is_string() => None, Some(_) => Some(format!("{name}: \"{key}\" must be a string")) }
    };
    match name {
        "ask" | "send" => req_str("site").or_else(|| req_str("task")).or_else(|| req_str("text")).or_else(|| opt_str("url"))
            .or_else(|| match args.get("timeoutMs") { None | Some(Value::Null) => None, Some(v) if v.as_u64().is_some() => None, Some(_) => Some(format!("{name}: \"timeoutMs\" must be a non-negative integer")) }),
        "read_transcript" => req_str("site").or_else(|| req_str("task")).or_else(|| opt_str("url"))
            .or_else(|| match args.get("limit") { None | Some(Value::Null) => None, Some(v) if v.as_u64().is_some_and(|n| (1..=60).contains(&n)) => None, Some(_) => Some("read_transcript: \"limit\" must be an integer in 1..=60".into()) }),
        "decide" => req_str("site").or_else(|| req_str("task")).or_else(|| req_str("option")).or_else(|| opt_str("url")).or_else(|| opt_str("messageId")),
        "create_task" => req_str("site").or_else(|| opt_str("name")).or_else(|| opt_str("text")),
        "list_tasks" => opt_str("site")
            .or_else(|| match args.get("refresh") { None | Some(Value::Null) => None, Some(v) if v.is_boolean() => None, Some(_) => Some("list_tasks: \"refresh\" must be a boolean".into()) }),
        "status" => None,
        _ => Some(format!("unknown tool: {name}")),
    }
}

/// A successful tools/call result: text content, plus structuredContent when the payload is JSON-shaped.
pub fn tool_result(id: Value, text: String, structured: Option<Value>) -> Value {
    let mut r = json!({ "content": [{ "type": "text", "text": text }], "isError": false });
    if let Some(s) = structured { r["structuredContent"] = s; }
    result(id, r)
}

/// A failed tool execution: MCP convention is a result with isError=true (the model can read and react),
/// not a JSON-RPC protocol error.
pub fn tool_error(id: Value, message: &str) -> Value {
    result(id, json!({ "content": [{ "type": "text", "text": message }], "isError": true }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reply(a: Action) -> Value { match a { Action::Reply(v) => v, _ => panic!("expected Reply") } }

    #[test]
    fn initialize_negotiates_version() {
        for want in PROTOCOL_VERSIONS {
            let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": { "protocolVersion": want, "capabilities": {}, "clientInfo": { "name": "t", "version": "0" } } })));
            assert_eq!(r["result"]["protocolVersion"], want);
            assert_eq!(r["result"]["serverInfo"]["name"], "agent-bridge");
            assert!(r["result"]["capabilities"]["tools"].is_object());
        }
        // Unknown/future version: answer with our newest instead of failing.
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": "x", "method": "initialize", "params": { "protocolVersion": "2999-01-01" } })));
        assert_eq!(r["id"], "x");
        assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
        // Missing params entirely must not panic.
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 2, "method": "initialize" })));
        assert_eq!(r["result"]["protocolVersion"], "2025-06-18");
    }

    #[test]
    fn notifications_and_ping() {
        assert!(matches!(handle_message(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })), Action::Accepted));
        assert!(matches!(handle_message(&json!({ "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": 1 } })), Action::Accepted));
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 3, "method": "ping" })));
        assert_eq!(r["result"], json!({}));
    }

    #[test]
    fn tools_list_shape() {
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 4, "method": "tools/list" })));
        let tools = r["result"]["tools"].as_array().unwrap();
        let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
        assert_eq!(names, ["ask", "list_tasks", "read_transcript", "send", "status", "create_task", "decide"]);
        for t in tools {
            assert_eq!(t["inputSchema"]["type"], "object", "{}", t["name"]);
            assert!(t["description"].as_str().is_some_and(|d| d.len() > 40), "{}", t["name"]);
        }
        let ask = &tools[0];
        assert_eq!(ask["inputSchema"]["required"], json!(["site", "task", "text"]));
    }

    #[test]
    fn unknown_method_and_malformed() {
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 5, "method": "resources/list" })));
        assert_eq!(r["error"]["code"], -32601);
        let r = reply(handle_message(&json!([1, 2, 3])));
        assert_eq!(r["error"]["code"], -32600);
        assert_eq!(r["id"], Value::Null);
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 6 })));
        assert_eq!(r["error"]["code"], -32600);
        // Client response: accepted silently.
        assert!(matches!(handle_message(&json!({ "jsonrpc": "2.0", "id": 7, "result": {} })), Action::Accepted));
    }

    #[test]
    fn tools_call_routing() {
        match handle_message(&json!({ "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": { "name": "ask", "arguments": { "site": "muse", "task": "Main chat", "text": "hi" } } })) {
            Action::Call { id, name, args } => { assert_eq!(id, 8); assert_eq!(name, "ask"); assert_eq!(args["text"], "hi"); }
            _ => panic!("expected Call"),
        }
        // No arguments object at all: defaults to {} (validation then reports what's missing).
        match handle_message(&json!({ "jsonrpc": "2.0", "id": 9, "method": "tools/call", "params": { "name": "status" } })) {
            Action::Call { args, .. } => assert_eq!(args, json!({})),
            _ => panic!("expected Call"),
        }
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": { "name": "nope", "arguments": {} } })));
        assert_eq!(r["error"]["code"], -32602);
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": { "arguments": {} } })));
        assert_eq!(r["error"]["code"], -32602);
        let r = reply(handle_message(&json!({ "jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": { "name": "ask", "arguments": "x" } })));
        assert_eq!(r["error"]["code"], -32602);
    }

    #[test]
    fn ask_arg_validation() {
        assert!(validate_args("ask", &json!({ "site": "muse", "task": "Main chat", "text": "hi" })).is_none());
        assert!(validate_args("ask", &json!({ "site": "muse", "task": "Main chat", "text": "hi", "timeoutMs": 1000 })).is_none());
        for bad in [
            json!({ "task": "Main chat", "text": "hi" }),
            json!({ "site": "muse", "text": "hi" }),
            json!({ "site": "muse", "task": "Main chat" }),
            json!({ "site": "", "task": "Main chat", "text": "hi" }),
            json!({ "site": "muse", "task": "Main chat", "text": "  " }),
            json!({ "site": "muse", "task": "Main chat", "text": 42 }),
            json!({ "site": "muse", "task": "Main chat", "text": "hi", "timeoutMs": -1 }),
            json!({ "site": "muse", "task": "Main chat", "text": "hi", "url": 7 }),
        ] {
            assert!(validate_args("ask", &bad).is_some(), "{bad}");
        }
        assert!(validate_args("status", &json!({})).is_none());
        assert!(validate_args("create_task", &json!({ "site": "hark" })).is_none());
        assert!(validate_args("read_transcript", &json!({ "site": "muse", "task": "x", "limit": 61 })).is_some());
        assert!(validate_args("decide", &json!({ "site": "muse", "task": "x" })).is_some());
        assert!(validate_args("list_tasks", &json!({ "refresh": "yes" })).is_some());
    }

    #[test]
    fn tool_result_shapes() {
        let r = tool_result(json!(1), "hello".into(), Some(json!({ "outcome": "done" })));
        assert_eq!(r["result"]["content"][0]["text"], "hello");
        assert_eq!(r["result"]["structuredContent"]["outcome"], "done");
        assert_eq!(r["result"]["isError"], false);
        let r = tool_error(json!(2), "boom");
        assert_eq!(r["result"]["isError"], true);
        assert_eq!(r["result"]["content"][0]["text"], "boom");
    }
}
