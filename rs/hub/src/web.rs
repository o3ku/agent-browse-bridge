//! Built-in web console (src/web/server.ts): serves public/index.html and a JSON + SSE API under /api/*.
//! Auth: bearer token (or ?token= for SSE).
use crate::config::Config;
use crate::federate::{ct_eq, node_of, Federate};
use crate::ext;
use crate::hub::Hub;
use crate::session::Sessions;
use crate::session::TaskRef;
use anyhow::Result;
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_stream::wrappers::ReceiverStream;

/// MCP tool calls currently executing. A hub restart interrupts them, so the restart endpoint refuses
/// (409) while any are in flight unless the console confirms with `force` — the check must be
/// server-side, or a call starting between the console's busy check and the restart slips through.
static MCP_IN_FLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
struct McpGuard;
impl McpGuard {
    fn new() -> Self { MCP_IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst); Self }
}
impl Drop for McpGuard {
    fn drop(&mut self) { MCP_IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst); }
}
fn mcp_in_flight() -> usize { MCP_IN_FLIGHT.load(std::sync::atomic::Ordering::SeqCst) }

pub struct WebDeps {
    pub cfg: Config,
    pub cfg_path: PathBuf,
    pub token: String,
    pub hub: Arc<Hub>,
    pub sessions: Arc<Sessions>,
    pub browse: Arc<crate::browse::Browse>,
    pub started_at: std::time::Instant,
    pub public_dir: PathBuf,
    pub sites: Vec<(String, String, Option<String>)>, // (site, tab, browser)
    pub updater: Arc<crate::update::Updater>,
    pub fed: Arc<Federate>,
    pub ext: Arc<ext::ExtRegistry>,
    /// The port actually listened on (env override included); the ext console card and config reloads use it.
    pub port: Arc<Mutex<u16>>,
}

pub async fn serve(deps: Arc<WebDeps>, addr: SocketAddr, log: Arc<dyn Fn(String) + Send + Sync>) -> Result<()> {
    spawn_peer_event_subscriptions(deps.clone());
    let listener = TcpListener::bind(addr).await?;
    (log)(format!("web console listening on {addr}"));
    loop {
        let (stream, peer) = listener.accept().await?;
        let d = deps.clone();
        tokio::spawn(async move {
            // with_upgrades: hyper 1.13 hands the 101's IO to the request's OnUpgrade only on this path (the
            // plain Connection answers an upgrade with "low level API in use"). /api/ext depends on it.
            // `peer` rides along for the pending-pair card's source IP + pairing rate limits.
            let _ = hyper::server::conn::http1::Builder::new().keep_alive(true).serve_connection(TokioIo::new(stream), service_fn(move |req| handle(req, d.clone(), peer))).with_upgrades().await;
        });
    }
}

fn bearer_of(req: &Request<Incoming>) -> &str {
    req.headers().get("authorization").and_then(|v| v.to_str().ok())
        .and_then(|h| h.strip_prefix("Bearer ")).unwrap_or("")
}

/// Console token only (header or ?token=). Config read/write, restart and update are console-only:
/// a remote access key must not reach them — key -> PUT config (releaseRepo) ->
/// restart/update was a privilege chain into code execution on this node (review, security).
fn console_authorized(deps: &WebDeps, req: &Request<Incoming>, query: &str) -> bool {
    console_token_ok(&deps.token, bearer_of(req), query)
}

/// Pure core of console_authorized: only the console token itself passes — a remote key,
/// however valid for the session surface, never does.
fn console_token_ok(token: &str, bearer: &str, query: &str) -> bool {
    if token.is_empty() { return false; }
    ct_eq(bearer, token) || query_token(query).is_some_and(|v| ct_eq(&v, token))
}

fn query_token(query: &str) -> Option<String> {
    query.split('&').find_map(|kv| kv.split_once('=').filter(|(k, _)| *k == "token").map(|(_, v)| urldecode(v)))
}

/// Routes a directed remote key must never reach: reconfiguring this hub,
/// restarting/updating it directly, and managing who may control it. Everything else on the
/// session surface (tasks/session/ask/attachment/status/events/fed status+events+restricted
/// update) is the grant. This is the auth matrix in one place; handlers also check console
/// themselves where they live (fed_handle), so a route added here fails closed.
fn console_only_route(method: &Method, path: &str) -> bool {
    matches!((method.as_str(), path),
        ("GET", "/api/config") | ("PUT", "/api/config")
        | ("POST", "/api/restart") | ("POST", "/api/update")
        | ("GET", "/api/fed/peers")
        // Dedicated extension: token list, pending pair requests + their approve/reject, revoke. (The
        // /api/ext WebSocket upgrade is matched earlier and authenticates by Origin + first frame.)
        | ("GET", "/api/ext") | ("POST", "/api/ext/pair/approve") | ("POST", "/api/ext/pair/reject")
        | ("POST", "/api/ext/tokens/revoke") | ("POST", "/api/ext/open-dir"))
        || path.starts_with("/api/fed/access-keys") || path.starts_with("/api/fed/remotes")
}

fn authorized(deps: &WebDeps, req: &Request<Incoming>, query: &str) -> bool {
    if console_authorized(deps, req, query) { return true; }
    // A directed remote key works for the session/federation surface:
    // the grant is driving sites, not reconfiguring or restarting this hub (console_only_route
    // is enforced by the handlers). Bearer header, or ?token= for EventSource (browser opening
    // an access link enters as this restricted identity).
    let t = bearer_of(req);
    if deps.fed.remote_key_matches(t) { return true; }
    query_token(query).is_some_and(|v| deps.fed.remote_key_matches(&v))
}

/// True when the caller holds a directed remote key (not the console token).
fn remote_authorized(deps: &WebDeps, bearer: &str) -> bool {
    deps.fed.remote_key_matches(bearer)
}

fn json_resp(status: StatusCode, v: Value) -> Response<Full<Bytes>> {
    Response::builder().status(status).header("content-type", "application/json; charset=utf-8").body(Full::new(Bytes::from(v.to_string()))).unwrap()
}
fn err_resp(status: StatusCode, msg: &str) -> Response<Full<Bytes>> { json_resp(status, json!({ "error": msg })) }
/// Binary-safe attachment response (the old from_utf8_lossy path corrupted every non-text file).
fn binary_resp(mime: &str, file_name: &str, bytes: Vec<u8>) -> Response<Boxed> {
    let mime = if mime.is_empty() { "application/octet-stream" } else { mime };
    // RFC 5987 filename* for non-ASCII names, plus a quoted ASCII fallback for older clients.
    let ascii: String = file_name.chars().map(|c| if c.is_ascii_graphic() && c != '"' { c } else { '_' }).collect();
    let disp = format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{}", urlencode(file_name));
    Response::builder().status(StatusCode::OK)
        .header("content-type", mime)
        .header("content-disposition", disp)
        .header("content-length", bytes.len().to_string())
        .body(Full::new(Bytes::from(bytes))).unwrap().map(|b| b.boxed())
}

/// Land one uploaded file in a temp path the page upload can read; returns the path.
fn temp_upload(name: &str, bytes: &[u8]) -> Result<String, String> {
    let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    // Unique directory, original basename: the site names the attachment after the uploaded file's basename.
    let dir = std::env::temp_dir().join(format!("ab-up-{}-{stamp}", std::process::id()));
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let path = dir.join(crate::adapter::safe_file_name(name, ""));
    std::fs::write(&path, bytes).map_err(|e| e.to_string())?;
    Ok(path.to_string_lossy().into_owned())
}

/// Parse the console's multipart upload: ref=<json {site,name,url}>, text=, file=<binary> (repeated).
/// Returns the JSON shape the session ops already consume plus the temp paths of the file parts.
/// Hand-rolled (no multipart crate in the tree); the boundary split is exact, part bodies are binary-safe.
fn parse_multipart(content_type: &str, body: &[u8]) -> Result<(Value, Vec<String>), String> {
    let boundary = content_type.split(';').filter_map(|kv| kv.trim().strip_prefix("boundary=")).next()
        .map(|b| b.trim().trim_matches('"').to_string()).filter(|b| !b.is_empty())
        .ok_or("multipart: boundary missing")?;
    let delim = format!("--{boundary}").into_bytes();
    let mut v = json!({});
    let mut files = Vec::new();
    let mut total = 0usize;
    for part in split_bytes(body, &delim) {
        let part = match part.strip_prefix(b"\r\n") { Some(p) => p, None => part };
        if part.is_empty() || part.starts_with(b"--") { continue; }
        let part = part.strip_suffix(b"\r\n").unwrap_or(part);
        let Some(split) = find_bytes(part, b"\r\n\r\n") else { continue };
        let (head, data) = (&part[..split], &part[split + 4..]);
        let head = String::from_utf8_lossy(head).to_lowercase();
        let field = |key: &str| -> Option<String> {
            let at = head.find(&format!("{key}=\""))? + key.len() + 2;
            let rest = &head[at..];
            Some(rest[..rest.find('"')?].to_string())
        };
        // filename keeps its original case/characters: re-read it from the raw header, not the lowered copy.
        let raw_head = String::from_utf8_lossy(&part[..split]).into_owned();
        let filename = raw_head.to_lowercase().find("filename=\"").map(|at| {
            let rest = &raw_head[at + 10..];
            rest[..rest.find('"').unwrap_or(rest.len())].to_string()
        });
        match field("name").as_deref() {
            Some("ref") => { if let Ok(r) = serde_json::from_slice::<Value>(data) { v = r; } }
            Some("text") => { v["text"] = Value::String(String::from_utf8_lossy(data).into_owned()); }
            Some("file") => {
                total += data.len();
                if data.len() > 32 * 1024 * 1024 || total > 64 * 1024 * 1024 { for f in &files { let _ = std::fs::remove_file(f); } return Err("上传文件过大（单文件上限 32 MiB，总量 64 MiB）".into()); }
                match temp_upload(filename.as_deref().unwrap_or("upload"), data) { Ok(p) => files.push(p), Err(e) => { for f in &files { let _ = std::fs::remove_file(f); } return Err(e); } }
            }
            _ => {}
        }
    }
    Ok((v, files))
}

fn find_bytes(hay: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || hay.len() < needle.len() { return None; }
    hay.windows(needle.len()).position(|w| w == needle)
}

fn split_bytes<'a>(hay: &'a [u8], needle: &[u8]) -> Vec<&'a [u8]> {
    let mut out = Vec::new();
    let mut rest = hay;
    while let Some(at) = find_bytes(rest, needle) {
        out.push(&rest[..at]);
        rest = &rest[at + needle.len()..];
    }
    out.push(rest);
    out
}

/// Peer-forwarded uploads: [{name, data(base64)}] -> local temp paths.
fn decode_files_b64(arr: &[Value]) -> Result<Vec<String>, String> {
    use base64::Engine;
    let mut files = Vec::new();
    let mut total = 0usize;
    for f in arr {
        let name = f["name"].as_str().unwrap_or("upload");
        let data = base64::engine::general_purpose::STANDARD.decode(f["data"].as_str().unwrap_or("")).map_err(|e| format!("filesB64 解码失败: {e}"))?;
        total += data.len();
        if data.len() > 32 * 1024 * 1024 || total > 64 * 1024 * 1024 { for x in &files { let _ = std::fs::remove_file(x); } return Err("上传文件过大（单文件上限 32 MiB，总量 64 MiB）".into()); }
        match temp_upload(name, &data) { Ok(p) => files.push(p), Err(e) => { for x in &files { let _ = std::fs::remove_file(x); } return Err(e); } }
    }
    Ok(files)
}

/// Local temp uploads -> [{name, data(base64)}] for forwarding to a peer hub.
fn encode_files_b64(paths: &[String]) -> Result<Value, String> {
    use base64::Engine;
    let mut out = Vec::new();
    for p in paths {
        let bytes = std::fs::read(p).map_err(|e| e.to_string())?;
        let name = std::path::Path::new(p).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "upload".into());
        out.push(json!({ "name": name, "data": base64::engine::general_purpose::STANDARD.encode(bytes) }));
    }
    Ok(Value::Array(out))
}

/// Hard cap on request bodies. filesB64 uploads top out at 64 MiB decoded (~85 MiB of JSON);
/// 100 MiB leaves headroom while keeping a peer/console from OOMing the hub with one request.
pub const MAX_BODY: usize = 100 * 1024 * 1024;

/// Err(()) = over the cap (caller answers 413). Limited aborts the collect as soon as the cap is
/// exceeded, so the oversized body is never fully buffered.
async fn read_body(req: Request<Incoming>) -> Result<Vec<u8>, ()> {
    Limited::new(req.into_body(), MAX_BODY).collect().await
        .map(|c| c.to_bytes().to_vec()).map_err(|_| ())
}

type Boxed = http_body_util::combinators::BoxBody<Bytes, Infallible>;

async fn handle(req: Request<Incoming>, deps: Arc<WebDeps>, peer: SocketAddr) -> Result<Response<Boxed>, Infallible> {
    match handle_inner(req, deps, peer).await {
        Ok(r) => Ok(r),
        Err(e) => Ok(err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()).map(|b| b.boxed())),
    }
}

async fn handle_inner(req: Request<Incoming>, deps: Arc<WebDeps>, peer: SocketAddr) -> Result<Response<Boxed>, anyhow::Error> {
    fn jresp(s: StatusCode, v: Value) -> Response<Boxed> { json_resp(s, v).map(|b| b.boxed()) }
    fn eresp(s: StatusCode, m: &str) -> Response<Boxed> { err_resp(s, m).map(|b| b.boxed()) }
    // (body uses j/e so every branch yields the same boxed body type)
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().unwrap_or("").to_string();
    let method = parts.method.clone();
    let content_type = parts.headers.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
    // MCP is stateless here (see mcp.rs): a client-sent session id is accepted and echoed, never required.
    let mcp_session = parts.headers.get("mcp-session-id").and_then(|v| v.to_str().ok()).map(String::from);
    let req = Request::from_parts(parts.clone(), body);
    let q: HashMap<String, String> = query.split('&').filter_map(|kv| kv.split_once('=').map(|(k, v)| (k.to_string(), urldecode(v)))).collect();

    // Public: health, the page itself (the token lives in the URL fragment and is checked by the page script).
    if method == Method::GET && path == "/api/health" {
        return Ok(jresp(StatusCode::OK, json!({ "ok": true, "uptimeSec": deps.started_at.elapsed().as_secs() })));
    }
    if method == Method::GET && path == "/api/health/browser" {
        let st = deps.browse.status().await;
        let ok = st.get("connected").and_then(|c| c.as_bool()).unwrap_or(false) || st.get("extension").and_then(|e| e.get("browserConnected")).and_then(|b| b.as_bool()).unwrap_or(false);
        return Ok(jresp(if ok { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE }, json!({ "ok": ok })));
    }
    if (method == Method::GET || method == Method::HEAD) && (path == "/" || path == "/index.html" || path == "/favicon.ico") {
        match std::fs::read(deps.public_dir.join("index.html")) {
            // Never let the browser cache the console page: a self-update swaps this file, and a cached copy keeps
            // serving the previous version's JS (seen on a peer: exe 0.3.9, page 0.3.7, "waiting for reply" forever).
            Ok(html) => return Ok(Response::builder().status(StatusCode::OK).header("content-type", "text/html; charset=utf-8").header("cache-control", "no-store, max-age=0").body(Full::new(Bytes::from(html))).unwrap().map(|b| b.boxed())),
            Err(_) => return Ok(eresp(StatusCode::NOT_FOUND, "index.html missing")),
        }
    }

    // ---- dedicated extension (issue #4): WebSocket upgrade on /api/ext, console-only pairing ----
    // The upgrade carries no bearer token by design (a page's WebSocket cannot set headers): the Origin must be
    // the extension's and the first frame is hello (token) or pair_request (see ext::session).
    if path == "/api/ext" || path.starts_with("/api/ext/") {
        if path == "/api/ext" && req.headers().get("sec-websocket-version").is_some() {
            let mut req = req;
            return Ok(match ext::ws_upgrade_response(&mut req) {
                Ok((resp, ws_future)) => { let r = deps.ext.clone(); tokio::spawn(ext::session(r, ws_future, peer)); resp.map(|b| b.boxed()) }
                Err((status, msg)) => eresp(status, msg),
            });
        }
        if !console_authorized(&deps, &req, &query) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        // Token list + pending pair requests live only here (console token): /api/status, which a directed
        // remote key may read, gets the token-free status_json (review of PR #6, must-fix 1).
        if method == Method::GET && path == "/api/ext" {
            // The pairing card shows where extension/ lives on THIS machine (next to the exe) so the user can
            // copy it into the browser's "Load unpacked" dialog; a missing folder is a 0.3.62->0.3.67 jump
            // (the old updater did not stage it) or a pre-0.3.67 zip.
            let mut v = deps.ext.console_json();
            let dir = deps.public_dir.parent().map(|r| r.join("extension")).unwrap_or_else(|| PathBuf::from("extension"));
            v["extensionDir"] = json!(dir.to_string_lossy());
            v["extensionPresent"] = json!(dir.join("manifest.json").is_file());
            v["bundledExtVersion"] = json!(std::fs::read_to_string(dir.join("manifest.json")).ok()
                .and_then(|t| serde_json::from_str::<Value>(&t).ok())
                .and_then(|m| m["version"].as_str().map(|x| x.to_string())));
            return Ok(jresp(StatusCode::OK, v));
        }
        let body = match read_body(req).await { Ok(b) => serde_json::from_slice::<Value>(&b).unwrap_or(Value::Null), Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        // Auto-pairing decision (protocol §2.1): approve mints the token and delivers it over the waiting
        // extension connection; the key itself never appears in any HTTP response.
        if method == Method::POST && path == "/api/ext/open-dir" {
            // One-click "open extension folder" for load-unpacked / updating the unpacked extension.
            let dir = deps.public_dir.parent().map(|r| r.join("extension")).unwrap_or_else(|| PathBuf::from("extension"));
            if !dir.is_dir() { return Ok(eresp(StatusCode::NOT_FOUND, "extension/ 目录不存在")); }
            let (cmd, arg) = if cfg!(windows) { ("explorer", dir.as_os_str()) } else if cfg!(target_os = "macos") { ("open", dir.as_os_str()) } else { ("xdg-open", dir.as_os_str()) };
            return Ok(match std::process::Command::new(cmd).arg(arg).spawn() {
                Ok(_) => jresp(StatusCode::OK, json!({ "ok": true })),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            });
        }
        if method == Method::POST && path == "/api/ext/pair/approve" {
            let id = body["id"].as_str().unwrap_or("");
            let name = body["name"].as_str().unwrap_or("");
            let source_ip = body["sourceIp"].as_str().and_then(|x| x.parse::<std::net::IpAddr>().ok());
            return Ok(match deps.ext.approve_pair_from(id, name, source_ip).await {
                Ok(v) => jresp(StatusCode::OK, v),
                Err((status, msg)) => eresp(status, &msg),
            });
        }
        if method == Method::POST && path == "/api/ext/pair/reject" {
            return Ok(if deps.ext.reject_pair(body["id"].as_str().unwrap_or("")) {
                jresp(StatusCode::OK, json!({ "ok": true }))
            } else {
                eresp(StatusCode::NOT_FOUND, "配对请求不存在或已过期")
            });
        }
        if method == Method::POST && path == "/api/ext/tokens/revoke" {
            return Ok(match deps.ext.revoke_token(body["id"].as_str().unwrap_or("")).await {
                Ok(v) if v["ok"].as_bool() == Some(true) => jresp(StatusCode::OK, v),
                Ok(_) => eresp(StatusCode::NOT_FOUND, "no such token"),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            });
        }
        return Ok(eresp(StatusCode::NOT_FOUND, "unknown /api/ext op"));
    }

    // ---- federation (peer hubs) ----
    // ---- federation (peer hubs) ----
    // These answer without the console token: controllers authenticate with their remote access key.
    if path.starts_with("/api/fed/") {
        let op = path.trim_start_matches("/api/fed/").to_string();
        return Ok(fed_handle(deps.clone(), &method, &op, &q, req).await);
    }
    if !authorized(&deps, &req, &query) {
        return Ok(eresp(StatusCode::UNAUTHORIZED, "unauthorized"));
    }

    if method == Method::GET && path == "/api/events" {
        return Ok(sse(deps, false));
    }
    if method == Method::GET && path == "/api/status" {
        return Ok(jresp(StatusCode::OK, status(deps.clone(), q.get("remote").map(|v| v == "1").unwrap_or(false)).await));
    }
    if method == Method::GET && path == "/api/version" {
        // Force a fresh check (the console's "check for updates" button).
        let u = deps.updater.clone();
        let _ = u.check().await;
        return Ok(jresp(StatusCode::OK, u.snapshot()));
    }
    if method == Method::POST && path == "/api/update" {
        if !console_authorized(&deps, &req, &query) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        // Download the latest release and hand it to the supervisor, which swaps it in and restarts the hub.
        return Ok(match deps.updater.install().await {
            Ok(v) => jresp(StatusCode::OK, json!({ "ok": true, "installing": v, "note": "supervisor restarts the hub into the new version" })),
            Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
        });
    }
    if method == Method::POST && path == "/api/restart" {
        if !console_authorized(&deps, &req, &query) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        // Busy guard (race-proof half; the console checks reply-busy itself and asks): an MCP call in
        // flight or a pending pair request would be cut by the restart, so refuse unless the console
        // confirmed with {force:true} after naming what is busy. Pending pairs re-request after the
        // restart, MCP calls do not.
        let force = read_body(req).await.ok()
            .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
            .and_then(|v| v["force"].as_bool()).unwrap_or(false);
        let (mcp, pending) = (mcp_in_flight(), deps.ext.pending_count());
        if !force && (mcp > 0 || pending > 0) {
            return Ok(jresp(StatusCode::CONFLICT, json!({ "ok": false, "error": "hub busy: restart would interrupt in-flight work",
                "mcpInFlight": mcp, "pendingPairs": pending })));
        }
        // Console "save & restart": answer first, then exit so the supervisor relaunches the hub with the
        // new config (port/token changes only take effect at startup). Console-only (above):
        // a remote key must not restart this hub. The supervisor's relaunch
        // delay for a long-running hub is ~10 s (existing backoff, unchanged). A hub started manually
        // with --hub (no supervisor) will NOT come back on its own.
        tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            std::process::exit(0);
        });
        return Ok(jresp(StatusCode::OK, json!({ "ok": true, "note": "supervisor 约 10 秒后重启 hub；手动 --hub 前台运行则不会自动回来" })));
    }
    if method == Method::GET && path == "/api/tasks" {
        if q.get("cached").map(|v| v == "1").unwrap_or(false) {
            let mut lists = deps.sessions.cached_lists();
            // Paired peers: a stale, empty entry per peer so the console fetches it like any stale site.
            for p in deps.fed.remotes() { lists.insert(format!("@{}", p.node), crate::types::TaskListEntry { tasks: vec![], error: None, stale: Some(true) }); }
            return Ok(jresp(StatusCode::OK, serde_json::to_value(lists).unwrap_or(Value::Null)));
        }
        let refresh = q.get("refresh").map(|v| v == "1").unwrap_or(false);
        if let Some(site) = q.get("site") {
            if let Some(node) = site.strip_prefix('@') {
                // The peer's placeholder: answer with its sites under node-qualified keys (and NOT the placeholder
                // itself, so the console drops the "@node" entry and paints the real groups).
                let mut out = std::collections::BTreeMap::new();
                let peer_path = if refresh { "tasks?refresh=1" } else { "tasks" };
                match deps.fed.call_timeout(node, "GET", peer_path, None, Some(std::time::Duration::from_secs(45))).await {
                    Ok(v) => if let Some(m) = v.as_object() {
                        for (s, e) in m { if is_own_site_key(s) {
                            let tasks: Vec<crate::types::Task> = e["tasks"].as_array().map(|a| a.iter().filter_map(|t| serde_json::from_value(t.clone()).ok()).collect()).unwrap_or_default();
                            out.insert(crate::federate::Federate::qualify(s, node), crate::types::TaskListEntry { tasks, error: e["error"].as_str().map(String::from), stale: Some(false) });
                        } }
                    },
                    Err(e) => { let name = deps.fed.remotes().iter().find(|p| p.node == node).map(|p| p.name.clone()).unwrap_or_default(); out.insert(format!("@{node}"), crate::types::TaskListEntry { tasks: vec![], error: Some(format!("{name} 离线：{e}")), stale: None }); }
                }
                return Ok(jresp(StatusCode::OK, serde_json::to_value(out).unwrap_or(Value::Null)));
            }
            if let Some(node) = node_of(site) {
                let local = crate::federate::unqualify(site).to_string();
                let entry = match deps.fed.call_timeout(node, "GET", &format!("tasks?site={}", urlencode(&local)), None, Some(std::time::Duration::from_secs(45))).await {
                    Ok(v) => crate::types::TaskListEntry { tasks: v["tasks"].as_array().map(|a| a.iter().filter_map(|t| serde_json::from_value(t.clone()).ok()).collect()).unwrap_or_default(), error: None, stale: Some(false) },
                    Err(e) => crate::types::TaskListEntry { tasks: vec![], error: Some(format!("{} 离线：{e}", deps.fed.remotes().iter().find(|p| p.node == node).map(|p| p.name.clone()).unwrap_or_default())), stale: None },
                };
                let mut out = std::collections::BTreeMap::new(); out.insert(site.clone(), entry);
                return Ok(jresp(StatusCode::OK, serde_json::to_value(out).unwrap_or(Value::Null)));
            }
            if !deps.hub.sites().iter().any(|s| s == site) { return Ok(eresp(StatusCode::BAD_REQUEST, "unknown site")); }
            return Ok(jresp(StatusCode::OK, serde_json::to_value(deps.sessions.task_list(site, refresh).await).unwrap_or(Value::Null)));
        }
        // Local sites and peers concurrently; one request per peer. The old cached-first dance cost a cold
        // peer two round trips, and the peer's own /api/tasks already serves its 60 s task cache, so asking
        // directly is one trip and never staler than the cached answer was.
        // Peers' sites appear with a node suffix (muse@helium@<node>); an unreachable peer yields an error entry, never a hang.
        let (mut lists, peer_results) = futures::future::join(
            deps.sessions.task_lists(refresh),
            futures::future::join_all(deps.fed.remotes().into_iter().map(|p| {
                let fed = deps.fed.clone();
                async move {
                    let got = fed.call_timeout(&p.node, "GET", "tasks", None, Some(std::time::Duration::from_secs(45))).await;
                    (p, got)
                }
            })),
        ).await;
        for (p, got) in peer_results {
            match got {
                Ok(v) => {
                    if let Some(m) = v.as_object() {
                        for (site, entry) in m { if is_own_site_key(site) { lists.insert(crate::federate::Federate::qualify(site, &p.node), serde_json::from_value(entry.clone()).unwrap_or_default()); } }
                    }
                }
                Err(e) => { lists.insert(format!("@{}", p.node), crate::types::TaskListEntry { tasks: vec![], error: Some(format!("{} 离线：{e}", p.name)), stale: Some(true) }); }
            }
        }
        return Ok(jresp(StatusCode::OK, serde_json::to_value(lists).unwrap_or(Value::Null)));
    }
    if method == Method::GET && path == "/api/history" {
        let ck = q.get("chatKey").cloned().unwrap_or_default();
        let mut items: Vec<Value> = deps.hub.bus.inbounds.lock().iter().filter(|e| e["chatKey"] == ck.as_str()).cloned().collect();
        items.extend(deps.hub.bus.replies.lock().iter().filter(|e| e["chatKey"] == ck.as_str()).cloned());
        items.sort_by_key(|e| e["ts"].as_i64().unwrap_or(0));
        return Ok(jresp(StatusCode::OK, json!({ "items": items })));
    }
    if method == Method::GET && path == "/api/config" {
        if !console_authorized(&deps, &req, &query) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        let cfg = std::fs::read_to_string(&deps.cfg_path).unwrap_or_default();
        let mut v: Value = serde_yaml::from_str(&cfg).unwrap_or(Value::Null);
        mask_secrets(&mut v);
        return Ok(jresp(StatusCode::OK, json!({ "path": deps.cfg_path, "config": v })));
    }
    if method == Method::PUT && path == "/api/config" {
        if !console_authorized(&deps, &req, &query) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let Ok(mut v) = serde_json::from_slice::<Value>(&body) else { return Ok(eresp(StatusCode::BAD_REQUEST, "bad json")) };
        if let Some(repo) = v.pointer("/web/releaseRepo").and_then(|x| x.as_str()) {
            if !repo.trim().is_empty() && !crate::update::valid_release_repo(repo.trim()) {
                return Ok(eresp(StatusCode::BAD_REQUEST, "web.releaseRepo must be owner/repo"));
            }
        }
        // The console round-trips the masked GET /api/config shape; a masked secret coming back
        // means "unchanged", so restore the file's real value instead of persisting the mask
        // (which broke the console/relay tokens on the next restart — review #4).
        let old: Value = serde_yaml::from_str(&std::fs::read_to_string(&deps.cfg_path).unwrap_or_default()).unwrap_or(Value::Null);
        restore_masked_secrets(&mut v, &old);
        // The registries own their sections: a console page that loaded its config before a key was
        // revoked (or rotated) would otherwise PUT the stale list back and resurrect it (review of
        // PR #2). Whatever the payload says, the live access keys / remotes / extension tokens win.
        overlay_managed_sections(&mut v, deps.fed.access_keys(), deps.fed.remotes(), deps.ext.extension_cfg());
        let yaml = serde_yaml::to_string(&v).unwrap_or_default();
        if let Err(e) = std::fs::write(&deps.cfg_path, yaml) { return Ok(eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string())); }
        // Keep directed-access state in sync with what was just saved (the overlay above made the
        // file say what the registries already say, so this is a no-op in practice).
        if let Ok(cfg) = serde_json::from_value::<Config>(v.clone()) {
            deps.fed.init_remote(&cfg, deps.cfg_path.clone());
            deps.ext.init(&cfg, deps.cfg_path.clone(), *deps.port.lock(), if cfg.driver_is_extension() { "extension" } else { "browse" });
        }
        return Ok(jresp(StatusCode::OK, json!({ "ok": true, "path": deps.cfg_path })));
    }
    if method == Method::POST && path == "/api/channels/reload" {
        return Ok(jresp(StatusCode::OK, json!({ "channels": [] , "note": "IM channels are not part of the Rust hub yet" })));
    }
    if method == Method::POST && path == "/api/tabs/close" {
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let Ok(v) = serde_json::from_slice::<Value>(&body) else { return Ok(eresp(StatusCode::BAD_REQUEST, "bad json")) };
        let Some(tab) = v["tab"].as_i64() else { return Ok(eresp(StatusCode::BAD_REQUEST, "tab must be a numeric tab id")) };
        if tab <= 0 || deps.sites.iter().any(|(_, t, _)| t == &tab.to_string()) { return Ok(eresp(StatusCode::BAD_REQUEST, "refusing to close")); }
        let r = deps.browse.call("tabs", json!({"action":"close","tab":tab}), 15_000).await;
        return Ok(match r { Ok(_) => jresp(StatusCode::OK, json!({"ok":true})), Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()) });
    }

    // ---- session API ----
    if method == Method::POST && path.starts_with("/api/session/") {
        let op = path.trim_start_matches("/api/session/").to_string();
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        // The console sends attachments as multipart/form-data (ref=<json>, text=, file=<binary>...);
        // everything else is JSON. Normalise multipart into the JSON shape, landing file parts in temp
        // files the send path uploads from (owned_files: deleted once the send finishes / after forwarding).
        let mut owned_files: Vec<String> = Vec::new();
        let v: Value = if content_type.starts_with("multipart/form-data") {
            match parse_multipart(&content_type, &body) {
                Ok((mut v, files)) => { owned_files = files.clone(); v["files"] = json!(files); v }
                Err(e) => return Ok(eresp(StatusCode::BAD_REQUEST, &e)),
            }
        } else {
            serde_json::from_slice(&body).unwrap_or(Value::Null)
        };
        // A peer hub forwards console uploads as filesB64 (its temp paths mean nothing here): decode to
        // local temp files the same way.
        let mut v = v;
        if let Some(arr) = v.get("filesB64").and_then(|f| f.as_array()).cloned() {
            match decode_files_b64(&arr) {
                Ok(files) => { owned_files.extend(files.iter().cloned()); let mut all: Vec<String> = v.get("files").and_then(|f| f.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default(); all.extend(files); v["files"] = json!(all); }
                Err(e) => { for f in &owned_files { let _ = std::fs::remove_file(f); } return Ok(eresp(StatusCode::BAD_REQUEST, &e)); }
            }
            if let Some(o) = v.as_object_mut() { o.remove("filesB64"); }
        }
        let r: TaskRef = serde_json::from_value(v.clone()).unwrap_or_default();
        // create addresses a site, not an existing task, so name may be empty (also on the federated path).
        if r.site.is_empty() || (r.name.is_empty() && op != "create") { for f in &owned_files { let _ = std::fs::remove_file(f); } return Ok(eresp(StatusCode::BAD_REQUEST, "site and name are required")); }
        // Federated site: forward to the peer with the node suffix stripped. Uploaded temp files are local
        // to this hub, so they cross as filesB64 instead of paths.
        if let Some(node) = node_of(&r.site) {
            let mut v2 = v.clone(); v2["site"] = Value::String(crate::federate::unqualify(&r.site).to_string());
            if !owned_files.is_empty() {
                match encode_files_b64(&owned_files) {
                    Ok(enc) => { v2["filesB64"] = enc; v2["files"] = json!([]); }
                    Err(e) => { for f in &owned_files { let _ = std::fs::remove_file(f); } return Ok(eresp(StatusCode::BAD_REQUEST, &e)); }
                }
            }
            let out = match deps.fed.call(node, "POST", &format!("session/{op}"), Some(v2)).await { Ok(x) => jresp(StatusCode::OK, x), Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()) };
            for f in &owned_files { let _ = std::fs::remove_file(f); }
            return Ok(out);
        }
        // Validate before the match so these 400s still clean up owned_files (early returns inside
        // the match arms skipped the cleanup below — review, medium/low).
        if op == "decide" && (v.get("messageId").and_then(|m| m.as_str()).unwrap_or("").is_empty()
            || v.get("option").and_then(|m| m.as_str()).unwrap_or("").is_empty()) {
            for f in &owned_files { let _ = std::fs::remove_file(f); }
            return Ok(eresp(StatusCode::BAD_REQUEST, "site, name, messageId, option are required"));
        }
        if op == "rename" && v.get("newName").and_then(|m| m.as_str()).unwrap_or("").trim().is_empty() {
            for f in &owned_files { let _ = std::fs::remove_file(f); }
            return Ok(eresp(StatusCode::BAD_REQUEST, "newName is required"));
        }
        let result: anyhow::Result<Value> = match op.as_str() {
            "open" => deps.sessions.open(&r).await.map(|v| serde_json::to_value(v).unwrap_or(Value::Null)),
            "read" => deps.sessions.read(&r).await.map(|v| serde_json::to_value(v).unwrap_or(Value::Null)),
            "older" => deps.sessions.older(&r).await,
            "send" => {
                let text = v.get("text").and_then(|t| t.as_str()).unwrap_or("").to_string();
                let files: Vec<String> = v.get("files").and_then(|f| f.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
                deps.hub.bus.log("info", format!("web/web:{}:{} -> {}:{}: {}", r.site, r.name, r.site, r.name, text.chars().take(80).collect::<String>()));
                let d = deps.clone(); let rr = r.clone(); let owned = owned_files.clone();
                tokio::spawn(async move { let _ = d.sessions.send(&rr, &text, files).await; for f in &owned { let _ = std::fs::remove_file(f); } });
                Ok(json!({"ok": true}))
            }
            "decide" => {
                let mid = v.get("messageId").and_then(|m| m.as_str()).unwrap_or("").to_string();
                let opt = v.get("option").and_then(|m| m.as_str()).unwrap_or("").to_string();
                deps.sessions.decide(&r, &mid, &opt).await.map(|_| json!({"ok":true}))
            }
            // name = first message text (hark: empty gets a greeting; muse: empty leaves an empty side chat).
            "create" => deps.sessions.create(&r.site, &r.name).await.map(|t| serde_json::to_value(t).unwrap_or(Value::Null)),
            "stop" => deps.sessions.stop(&r).await.map(|_| json!({"ok":true})),
            "rename" | "archive" | "delete" | "unarchive" => {
                let res = match op.as_str() {
                    "rename" => { let n = v.get("newName").and_then(|m| m.as_str()).unwrap_or("").to_string(); deps.sessions.rename(&r, n.trim()).await }
                    "archive" => deps.sessions.archive(&r).await,
                    "unarchive" => deps.sessions.unarchive(&r).await,
                    _ => deps.sessions.remove(&r).await,
                };
                res.map(|_| json!({"ok":true}))
            }
            _ => Ok(Value::Null),
        };
        if op != "send" { for f in &owned_files { let _ = std::fs::remove_file(f); } }
        return Ok(match result { Ok(v) if !v.is_null() => jresp(StatusCode::OK, v), Ok(_) => eresp(StatusCode::NOT_FOUND, "unknown session op"), Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()) });
    }
    if method == Method::POST && path == "/api/ask" {
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let r = TaskRef { site: v["site"].as_str().unwrap_or("").into(), name: v["task"].as_str().unwrap_or("").into(), url: v["url"].as_str().map(String::from), full: None };
        let text = v["text"].as_str().unwrap_or("");
        let timeout = v["timeoutMs"].as_u64();
        let _ = timeout;
        if r.site.is_empty() || r.name.is_empty() || text.is_empty() { return Ok(eresp(StatusCode::BAD_REQUEST, "site, task, text are required")); }
        // Federated site: the peer runs the ask and its own bus emits the reply; mirror it here so this console's SSE sees it too.
        if let Some(node) = node_of(&r.site) {
            let mut v2 = v.clone(); v2["site"] = Value::String(crate::federate::unqualify(&r.site).to_string());
            let site = r.site.clone(); let name = r.name.clone(); let d = deps.clone();
            let res = match d.fed.call_timeout(node, "POST", "ask", Some(v2), Some(std::time::Duration::from_millis(d.hub.tracker.timeout_ms + 30_000))).await {
                Ok(x) => { let text = x["text"].as_str().unwrap_or("").to_string(); let to = x["timedOut"].as_bool().unwrap_or(false);
                    d.hub.bus.reply(json!({ "ts": crate::hub::Bus::now(), "channel": "web", "chatKey": format!("web:{}:{}", site, name), "text": text, "timedOut": to, "outcome": x["outcome"], "awaiting": x["awaiting"], "options": x["options"], "messageId": x["messageId"], "site": site, "task": name })); x }
                Err(e) => json!({ "outcome": "error", "error": e.to_string() }),
            };
            return Ok(jresp(StatusCode::OK, res));
        }
        return Ok(match deps.sessions.ask(&r.into(), text, vec![], timeout).await { Ok(v) => jresp(StatusCode::OK, v), Err(e) => eresp(StatusCode::BAD_REQUEST, &e.to_string()) });
    }
    if method == Method::GET && path == "/api/attachment" {
        let r = TaskRef { site: q.get("site").cloned().unwrap_or_default(), name: q.get("name").cloned().unwrap_or_default(), url: q.get("url").cloned(), full: None };
        let file = q.get("file").cloned().unwrap_or_default();
        if r.site.is_empty() || r.name.is_empty() || file.is_empty() { return Ok(eresp(StatusCode::BAD_REQUEST, "site, name, file are required")); }
        // Federated site: the peer downloads through its page and streams the bytes back verbatim.
        if let Some(node) = node_of(&r.site) {
            let local = crate::federate::unqualify(&r.site);
            let peer_path = format!("attachment?site={}&name={}&file={}", urlencode(local), urlencode(&r.name), urlencode(&file));
            return Ok(match deps.fed.call_bytes(node, &peer_path).await {
                Ok((mime, bytes)) => binary_resp(&mime, &file, bytes),
                Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
            });
        }
        return Ok(match deps.sessions.download(&r, &file).await {
            Ok(f) => { let bytes = std::fs::read(&f.path).unwrap_or_default(); let _ = std::fs::remove_file(&f.path); binary_resp(&f.mime, &f.file_name, bytes) }
            Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
        });
    }
    if path == "/mcp" {
        // Streamable HTTP MCP, stateless (mcp.rs). Auth already checked above, same token as /api/*.
        // No server-initiated stream is offered, so GET (and DELETE session teardown) answer 405, which
        // the spec allows; clients then work POST-only. Batch arrays are not part of current MCP revisions.
        if method != Method::POST {
            let mut resp = eresp(StatusCode::METHOD_NOT_ALLOWED, "MCP endpoint is POST-only (stateless, no SSE stream)");
            resp.headers_mut().insert("allow", "POST".parse().unwrap());
            return Ok(resp);
        }
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let msg: Value = match serde_json::from_slice(&body) {
            Ok(v) => v,
            Err(e) => return Ok(jresp(StatusCode::BAD_REQUEST, json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": format!("parse error: {e}") } }))),
        };
        let out: Option<Value> = match crate::mcp::handle_message(&msg) {
            crate::mcp::Action::Reply(v) => Some(v),
            crate::mcp::Action::Accepted => None,
            crate::mcp::Action::Call { id, name, args } => Some(match crate::mcp::validate_args(&name, &args) {
                Some(problem) => crate::mcp::tool_error(id, &problem),
                None => { let _guard = McpGuard::new(); mcp_call(deps.clone(), id, &name, &args).await }
            }),
        };
        return Ok(match out {
            None => {
                let mut resp = Response::builder().status(StatusCode::ACCEPTED).body(Full::new(Bytes::new())).unwrap().map(|b| b.boxed());
                if let Some(s) = &mcp_session { if let Ok(h) = s.parse() { resp.headers_mut().insert("mcp-session-id", h); } }
                resp
            }
            Some(v) => {
                let mut resp = jresp(StatusCode::OK, v);
                if let Some(s) = &mcp_session { if let Ok(h) = s.parse() { resp.headers_mut().insert("mcp-session-id", h); } }
                resp
            }
        });
    }
    if path == "/api/simulate" {
        return Ok(eresp(StatusCode::NOT_IMPLEMENTED, "not ported yet"));
    }
    Ok(eresp(StatusCode::NOT_FOUND, "not found"))
}


// ---- MCP tool dispatch (protocol layer in mcp.rs; everything below reuses session/federation logic) ----

fn mcp_ref(args: &Value) -> TaskRef {
    TaskRef {
        site: args["site"].as_str().unwrap_or("").into(),
        name: args["task"].as_str().unwrap_or("").into(),
        url: args["url"].as_str().map(String::from),
        full: Some(true),
    }
}

/// Forward one call to the peer that owns a federated site, with the node suffix stripped — the same
/// forwarding /api/ask and /api/session/* do, so MCP tools work on remote sites unchanged.
async fn mcp_fed(deps: &WebDeps, site: &str, path: &str, body: Value) -> Result<Value, String> {
    let node = node_of(site).ok_or("not a federated site")?;
    let mut b = body;
    b["site"] = Value::String(crate::federate::unqualify(site).to_string());
    let timeout = std::time::Duration::from_millis(deps.hub.tracker.timeout_ms + 30_000);
    deps.fed.call_timeout(node, "POST", path, Some(b), Some(timeout)).await.map_err(|e| e.to_string())
}

fn mcp_truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max { s.to_string() } else { format!("{}…", s.chars().take(max).collect::<String>()) }
}

/// Render a transcript (ReadOut JSON) as compact role-prefixed text for an MCP client, plus a structured
/// copy with html/thumbnails stripped (they would swamp a model context and mean nothing to it).
fn mcp_transcript(v: &Value, limit: usize) -> (String, Value) {
    let msgs = v["messages"].as_array().cloned().unwrap_or_default();
    let tail: Vec<&Value> = msgs.iter().rev().take(limit).collect::<Vec<_>>().into_iter().rev().collect();
    let mut lines = Vec::new();
    let mut structured = Vec::new();
    for m in &tail {
        let role = m["role"].as_str().unwrap_or("?");
        let time = m["time"].as_str().unwrap_or("");
        let mut text = m["text"].as_str().unwrap_or("").trim().to_string();
        if text.is_empty() && m["kind"].as_str() == Some("widget") { text = format!("[widget card: {}]", m["title"].as_str().unwrap_or("")); }
        let atts: Vec<String> = m["attachments"].as_array().map(|a| a.iter().filter_map(|x| x["name"].as_str().map(|n| format!("[attachment: {n}]"))).collect()).unwrap_or_default();
        if !atts.is_empty() { text = format!("{text} {}", atts.join(" ")).trim().to_string(); }
        if let Some(ap) = m.get("approval").filter(|a| !a.is_null()) {
            let opts: Vec<&str> = ap["options"].as_array().map(|a| a.iter().filter_map(|o| o.as_str()).collect()).unwrap_or_default();
            text = format!("{text}\n[pending {} card messageId={} options: {}]", ap["kind"].as_str().unwrap_or("choice"), ap["messageId"].as_str().unwrap_or(""), opts.join(" | ")).trim().to_string();
        }
        lines.push(format!("[{role}{}] {}", if time.is_empty() { String::new() } else { format!(" {time}") }, mcp_truncate(&text, 2000)));
        let mut sm = (*m).clone();
        if let Some(o) = sm.as_object_mut() {
            o.remove("html");
            if let Some(a) = o.get_mut("attachments").and_then(|a| a.as_array_mut()) {
                for x in a { if let Some(xo) = x.as_object_mut() { xo.remove("thumb"); } }
            }
        }
        structured.push(sm);
    }
    let head = format!("task: {} ({}) · showing: {} · activity: {}", v["task"]["name"].as_str().unwrap_or(""), v["url"].as_str().unwrap_or(""),
        v["showing"].as_bool().unwrap_or(false), v["activity"]["text"].as_str().filter(|t| !t.is_empty()).unwrap_or(if v["activity"]["busy"].as_bool() == Some(true) { "busy" } else { "idle" }));
    (format!("{head}\n\n{}", lines.join("\n\n")), json!({ "task": v["task"], "url": v["url"], "showing": v["showing"], "activity": v["activity"], "messages": structured }))
}

async fn mcp_call(deps: Arc<WebDeps>, id: Value, name: &str, args: &Value) -> Value {
    let site = args["site"].as_str().unwrap_or("").to_string();
    let federated = node_of(&site).is_some();
    if name == "list_tasks" && !site.is_empty() && !federated && !deps.hub.sites().iter().any(|s| s == &site) {
        return crate::mcp::tool_error(id, &format!("unknown site: {site} (call status or list_tasks without site to learn the keys)"));
    }
    let r = mcp_ref(args);
    let outcome: Result<(String, Option<Value>), String> = async {
        match name {
            "ask" => {
                let text = args["text"].as_str().unwrap_or("");
                let v = if federated {
                    mcp_fed(&deps, &site, "ask", json!({ "task": r.name, "url": r.url, "text": text, "timeoutMs": args["timeoutMs"] })).await?
                } else {
                    deps.sessions.ask(&r, text, vec![], args["timeoutMs"].as_u64()).await.map_err(|e| e.to_string())?
                };
                match v["outcome"].as_str().unwrap_or("") {
                    "done" => Ok((v["text"].as_str().filter(|t| !t.is_empty()).unwrap_or("(empty reply)").to_string(), Some(v))),
                    "awaiting" => Ok((format!("The agent stopped on a {} card and is waiting for a decision. Options: {}. Partial text:\n{}\nPresent the options to the user; after they choose, call decide with messageId={}.",
                        v["awaiting"].as_str().unwrap_or("choice"),
                        v["options"].as_array().map(|a| a.iter().filter_map(|o| o.as_str()).collect::<Vec<_>>().join(" | ")).unwrap_or_default(),
                        v["text"].as_str().unwrap_or(""), v["messageId"].as_str().unwrap_or("")), Some(v))),
                    "timeout" => Ok(("Timed out waiting for the reply. The message WAS sent — do not resend; use read_transcript later.".to_string(), Some(v))),
                    _ => Err(v["error"].as_str().map(String::from).unwrap_or_else(|| format!("ask failed: {v}"))),
                }
            }
            "send" => {
                let text = args["text"].as_str().unwrap_or("");
                if federated {
                    mcp_fed(&deps, &site, "session/send", json!({ "name": r.name, "url": r.url, "text": text })).await?;
                } else {
                    deps.sessions.send(&r, text, vec![]).await.map_err(|e| e.to_string())?;
                }
                Ok((format!("Sent to {}:{} (not waiting for a reply).", site, r.name), None))
            }
            "list_tasks" => {
                let refresh = args["refresh"].as_bool().unwrap_or(false);
                let lists: Value = if site.is_empty() {
                    // Same merge as GET /api/tasks: local sites + each peer under node-qualified keys.
                    let (mut lists, peer_results) = futures::future::join(
                        deps.sessions.task_lists(refresh),
                        futures::future::join_all(deps.fed.remotes().into_iter().map(|p| {
                            let fed = deps.fed.clone();
                            async move { let got = fed.call_timeout(&p.node, "GET", "tasks", None, Some(std::time::Duration::from_secs(45))).await; (p, got) }
                        })),
                    ).await;
                    for (p, got) in peer_results {
                        match got {
                            Ok(v) => if let Some(m) = v.as_object() {
                                for (s, entry) in m { if is_own_site_key(s) { lists.insert(crate::federate::Federate::qualify(s, &p.node), serde_json::from_value(entry.clone()).unwrap_or_default()); } }
                            },
                            Err(e) => { lists.insert(format!("@{}", p.node), crate::types::TaskListEntry { tasks: vec![], error: Some(format!("{} 离线：{e}", p.name)), stale: Some(true) }); }
                        }
                    }
                    serde_json::to_value(lists).unwrap_or(Value::Null)
                } else if federated {
                    let node = node_of(&site).unwrap();
                    let local = crate::federate::unqualify(&site);
                    let v = deps.fed.call_timeout(node, "GET", &format!("tasks?site={}{}", urlencode(local), if refresh { "&refresh=1" } else { "" }), None, Some(std::time::Duration::from_secs(45))).await.map_err(|e| e.to_string())?;
                    json!({ site.clone(): v })
                } else {
                    // Unknown local site already rejected in mcp_call before dispatch.
                    json!({ site.clone(): serde_json::to_value(deps.sessions.task_list(&site, refresh).await).unwrap_or(Value::Null) })
                };
                let mut lines = Vec::new();
                if let Some(m) = lists.as_object() {
                    for (s, entry) in m {
                        if let Some(e) = entry["error"].as_str() { lines.push(format!("{s}: ERROR {e}")); continue; }
                        for t in entry["tasks"].as_array().cloned().unwrap_or_default() {
                            lines.push(format!("{s} · {} [{}]{}", t["name"].as_str().unwrap_or(""), t["kind"].as_str().unwrap_or(""),
                                t["url"].as_str().map(|u| format!(" {u}")).unwrap_or_default()));
                        }
                    }
                }
                Ok((if lines.is_empty() { "(no tasks)".to_string() } else { lines.join("\n") }, Some(lists)))
            }
            "read_transcript" => {
                let limit = args["limit"].as_u64().unwrap_or(12).clamp(1, 60) as usize;
                let v = if federated {
                    mcp_fed(&deps, &site, "session/open", json!({ "name": r.name, "url": r.url, "full": true })).await?
                } else {
                    serde_json::to_value(deps.sessions.open(&r).await.map_err(|e| e.to_string())?).unwrap_or(Value::Null)
                };
                let (text, structured) = mcp_transcript(&v, limit);
                Ok((text, Some(structured)))
            }
            "status" => {
                let s = status(deps.clone(), false).await;
                let subset = json!({
                    "activity": s["activity"], "authRequired": s["authRequired"], "lastPing": s["lastPing"],
                    "heartbeatSeconds": s["heartbeatSeconds"], "current": s["current"], "caps": s["caps"],
                    "sites": s["sites"], "remote": s["remote"], "relay": s["relay"], "uptimeSec": s["uptimeSec"],
                });
                let mut lines = Vec::new();
                if let Some(m) = subset["activity"].as_object() {
                    for (site_key, a) in m {
                        let state = if subset["authRequired"][site_key].as_bool() == Some(true) { "needs re-login".to_string() }
                            else if let Some(b) = a["blocked"].as_str().filter(|b| !b.is_empty()) { format!("blocked: {b}") }
                            else if let Some(w) = a["awaiting"].as_str() { format!("awaiting {w}") }
                            else if a["busy"].as_bool() == Some(true) { format!("busy: {}", a["text"].as_str().unwrap_or("")) }
                            else { "idle".to_string() };
                        let cur = subset["current"][site_key]["name"].as_str().unwrap_or("-");
                        lines.push(format!("{site_key}: {state} · current: {cur} · lastPing: {}", subset["lastPing"][site_key]));
                    }
                }
                Ok((if lines.is_empty() { "(no sites)".to_string() } else { lines.join("\n") }, Some(subset)))
            }
            "create_task" => {
                let first = args["name"].as_str().filter(|s| !s.is_empty()).or_else(|| args["text"].as_str()).unwrap_or("");
                let v = if federated {
                    mcp_fed(&deps, &site, "session/create", json!({ "name": first })).await?
                } else {
                    serde_json::to_value(deps.sessions.create(&site, first).await.map_err(|e| e.to_string())?).unwrap_or(Value::Null)
                };
                Ok((format!("Created on {site}: {} [{}]{}", v["name"].as_str().unwrap_or(""), v["kind"].as_str().unwrap_or(""),
                    v["url"].as_str().map(|u| format!(" {u}")).unwrap_or_default()), Some(v)))
            }
            "decide" => {
                let option = args["option"].as_str().unwrap_or("");
                let mut mid = args["messageId"].as_str().unwrap_or("").to_string();
                if mid.is_empty() {
                    // Locate the pending card from the transcript (the console always passes messageId;
                    // an MCP caller may only have the option text).
                    let v = if federated {
                        mcp_fed(&deps, &site, "session/open", json!({ "name": r.name, "url": r.url, "full": true })).await?
                    } else {
                        serde_json::to_value(deps.sessions.open(&r).await.map_err(|e| e.to_string())?).unwrap_or(Value::Null)
                    };
                    let msgs = v["messages"].as_array().cloned().unwrap_or_default();
                    let card = msgs.iter().rev().find(|m| {
                        m.get("approval").filter(|a| !a.is_null()).is_some_and(|ap|
                            ap["options"].as_array().is_some_and(|o| o.iter().any(|x| x.as_str() == Some(option))))
                    }).or_else(|| msgs.iter().rev().find(|m| m.get("approval").filter(|a| !a.is_null()).is_some()));
                    if let Some(m) = card { mid = m["approval"]["messageId"].as_str().unwrap_or("").to_string(); }
                }
                if mid.is_empty() {
                    Err(format!("no pending choice/approval card found in {}:{}", site, r.name))
                } else {
                if federated {
                    mcp_fed(&deps, &site, "session/decide", json!({ "name": r.name, "url": r.url, "messageId": mid, "option": option })).await?;
                } else {
                    deps.sessions.decide(&r, &mid, option).await.map_err(|e| e.to_string())?;
                }
                Ok((format!("Decided \"{option}\" in {}:{}. Poll read_transcript/status for the follow-up.", site, r.name), None))
                }
            }
            _ => Err(format!("unknown tool: {name}")),
        }
    }.await;
    match outcome {
        Ok((text, structured)) => crate::mcp::tool_result(id, text, structured),
        Err(e) => crate::mcp::tool_error(id, &e),
    }
}

/// Federation endpoints (all under /api/fed/).
/// Directed remote access (console token manages; remote key drives):
///   POST access-keys {label, host?}        -> issue a per-controller key + link
///   POST access-keys/revoke {id}           -> revoke (links handed out stop working)
///   POST access-keys/rotate {id, host?}    -> new secret, same id/label
///   POST remotes {link}                    -> add/update a node this hub controls (verified via its fed/info)
///   POST remotes/addr {node, addr}         -> edit a remote's address (IP changed; no re-adding)
///   POST remotes/remove {node}             -> stop controlling it (grants it nothing here either way)
/// Shared:
///   GET  info   -> { node, paired, auth }  (anyone: identity check; auth says how the caller authenticated)
///   GET  peers  -> console only: remotes + access keys + LAN host candidates
///   GET  status / events -> this node's own site state / page events (console or remote key)
///   POST update -> console {node} forwards; remote caller triggers this node's own restricted update
/// (PIN pairing endpoints pair/join/accept/unpair/forget were removed in v0.3.61 — they 404 now.)
async fn fed_handle(deps: Arc<WebDeps>, method: &Method, op: &str, q: &HashMap<String, String>, req: Request<Incoming>) -> Response<Boxed> {
    fn jresp(s: StatusCode, v: Value) -> Response<Boxed> { json_resp(s, v).map(|b| b.boxed()) }
    fn eresp(s: StatusCode, m: &str) -> Response<Boxed> { err_resp(s, m).map(|b| b.boxed()) }
    let fed = deps.fed.clone();
    let me = fed.node_info();
    let bearer = req.headers().get("authorization").and_then(|v| v.to_str().ok()).and_then(|h| h.strip_prefix("Bearer ")).unwrap_or("").to_string();
    let console = console_token_ok(&deps.token, &bearer, "");
    let peer = remote_authorized(&deps, &bearer);
    let port = deps.cfg.web.as_ref().and_then(|w| w.port).unwrap_or(3220);

    if *method == Method::GET && op == "info" {
        let auth = if console { "console" } else if fed.remote_key_matches(&bearer) { "remote" } else { "none" };
        return jresp(StatusCode::OK, json!({ "node": me, "paired": peer, "auth": auth, "version": crate::update::CURRENT }));
    }
    if *method == Method::GET && op == "peers" {
        if !console { return eresp(StatusCode::UNAUTHORIZED, "console token required"); }
        let remotes: Vec<Value> = fed.remotes().into_iter().map(|r| json!({ "node": r.node, "name": r.name, "addr": r.addr, "addedAt": r.added_at, "lastSeen": r.last_seen })).collect();
        // `peers` mirrors remotes for the console's node tabs (same list; no legacy entries any more).
        let peers = remotes.clone();
        let hosts = crate::federate::lan_hosts();
        let default_host = hosts.first().cloned().unwrap_or_else(|| "127.0.0.1".into());
        let access_keys: Vec<Value> = fed.access_keys().into_iter().map(|k| json!({
            "id": k.id, "label": k.label, "createdAt": k.created_at,
            "link": crate::federate::remote_link(&default_host, port, &k.key, &me),
        })).collect();
        return jresp(StatusCode::OK, json!({ "node": me, "peers": peers, "remotes": remotes, "accessKeys": access_keys,
            "lanHosts": hosts, "port": port }));
    }
    if *method == Method::GET && op == "status" {
        // A controller asks how THIS node's sites are doing (activity/auth/ping) so its dashboard can show
        // remote state truthfully. Local sites only, never our own `remote` merge: nodes asking each other
        // must not recurse. The access key is the credential, same as every other federated call.
        if !console && !peer { return eresp(StatusCode::UNAUTHORIZED, "not a controller"); }
        return jresp(StatusCode::OK, local_peer_status(&deps).await);
    }
    if *method == Method::GET && op == "events" {
        // A controller subscribes to THIS node's page-change events (page observer) so its console can
        // re-read remote transcripts near-realtime instead of waiting out the poll cadence. Page events
        // only — no logs/traces/replies cross this channel, and only for our own sites (the subscriber
        // qualifies the site key with our node id; our peers' events are never re-forwarded).
        if !console && !peer { return eresp(StatusCode::UNAUTHORIZED, "not a controller"); }
        return sse(deps, true);
    }
    let body = match read_body(req).await { Ok(b) => serde_json::from_slice::<Value>(&b).unwrap_or(Value::Null), Err(()) => return eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large") };
    // ---- directed remote access management (console only: a remote key must never mint/revoke
    // keys or add remotes — that would turn one-way control into self-service privilege) ----
    if op.starts_with("access-keys") || op.starts_with("remotes") {
        if !console { return eresp(StatusCode::UNAUTHORIZED, "console token required"); }
        let host_of = |body: &Value| body["host"].as_str().map(|h| h.trim().to_string()).filter(|h| !h.is_empty())
            .unwrap_or_else(|| crate::federate::lan_hosts().into_iter().next().unwrap_or_else(|| "127.0.0.1".into()));
        if *method == Method::POST && op == "access-keys" {
            let label = body["label"].as_str().unwrap_or("").trim();
            if label.is_empty() { return eresp(StatusCode::BAD_REQUEST, "label required（填主控端机器名，如 b）"); }
            return match fed.create_access_key(label) {
                Ok(k) => jresp(StatusCode::OK, json!({ "id": k.id, "label": k.label, "createdAt": k.created_at,
                    "link": crate::federate::remote_link(&host_of(&body), port, &k.key, &me) })),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        if *method == Method::POST && op == "access-keys/revoke" {
            let Some(id) = body["id"].as_str() else { return eresp(StatusCode::BAD_REQUEST, "id required") };
            return match fed.revoke_access_key(id) {
                Ok(true) => jresp(StatusCode::OK, json!({ "ok": true })),
                Ok(false) => eresp(StatusCode::NOT_FOUND, "no such key"),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        if *method == Method::POST && op == "access-keys/rotate" {
            let Some(id) = body["id"].as_str() else { return eresp(StatusCode::BAD_REQUEST, "id required") };
            return match fed.rotate_access_key(id) {
                Ok(Some(k)) => jresp(StatusCode::OK, json!({ "id": k.id, "label": k.label, "createdAt": k.created_at,
                    "link": crate::federate::remote_link(&host_of(&body), port, &k.key, &me) })),
                Ok(None) => eresp(StatusCode::NOT_FOUND, "no such key"),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        if *method == Method::POST && op == "remotes" {
            let Some(link) = body["link"].as_str() else { return eresp(StatusCode::BAD_REQUEST, "link required") };
            let parsed = match crate::federate::parse_remote_link(link) {
                Ok(p) => p,
                Err(e) => return eresp(StatusCode::BAD_REQUEST, &e.to_string()),
            };
            // Verify before storing: the key must authenticate as "remote" on that node, and the
            // node id in the link (when present) must be the node that answers.
            let info = match fed.call_probe(&parsed.addr, "GET", "fed/info", None, Some(&parsed.key)).await {
                Ok((200, v)) => v,
                Ok((code, v)) => return eresp(StatusCode::BAD_GATEWAY, &format!("对方返回 {code}：{}", v["error"].as_str().unwrap_or(""))),
                Err(e) => return eresp(StatusCode::BAD_GATEWAY, &format!("连不上 {}：{e}", parsed.addr)),
            };
            if info["auth"].as_str() != Some("remote") {
                return eresp(StatusCode::BAD_GATEWAY, "密钥未被对方接受（已吊销/轮换，或对方版本不支持远程访问链接）");
            }
            let node = serde_json::from_value::<crate::federate::NodeInfo>(info["node"].clone()).unwrap_or_default();
            if node.id.is_empty() { return eresp(StatusCode::BAD_GATEWAY, "对方未返回节点 id"); }
            if node.id == me.id { return eresp(StatusCode::BAD_REQUEST, "不能添加自己"); }
            if let Some(want) = &parsed.node {
                if want != &node.id { return eresp(StatusCode::BAD_GATEWAY, "链接里的节点 id 与实际应答的节点不一致"); }
            }
            let name = if node.name.is_empty() { parsed.name.clone().unwrap_or_else(|| node.id.clone()) } else { node.name.clone() };
            let entry = crate::config::RemoteNodeCfg { node: node.id.clone(), name: name.clone(), addr: parsed.addr.clone(),
                key: parsed.key.clone(), added_at: chrono::Local::now().timestamp_millis(), last_seen: None };
            return match fed.upsert_remote(entry) {
                Ok(updated) => jresp(StatusCode::OK, json!({ "ok": true, "updated": updated,
                    "remote": { "node": node.id, "name": name, "addr": parsed.addr }, "version": info["version"] })),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        if *method == Method::POST && op == "remotes/addr" {
            let (Some(node), Some(addr)) = (body["node"].as_str(), body["addr"].as_str()) else {
                return eresp(StatusCode::BAD_REQUEST, "node and addr required");
            };
            let key = fed.remotes().into_iter().find(|r| r.node == node).map(|r| r.key);
            let Some(key) = key else { return eresp(StatusCode::NOT_FOUND, "no such remote") };
            // Save first (the old address is presumably dead — that is why it is being edited),
            // then report whether the new address answers with the stored key.
            return match fed.update_remote_addr(node, addr) {
                Ok(true) => {
                    let norm = crate::federate::normalize_addr(addr).unwrap_or_else(|_| addr.to_string());
                    let verified = matches!(fed.call_probe(&norm, "GET", "fed/info", None, Some(&key)).await,
                        Ok((200, v)) if v["auth"].as_str() == Some("remote") && v["node"]["id"].as_str() == Some(node));
                    jresp(StatusCode::OK, json!({ "ok": true, "addr": norm, "verified": verified }))
                }
                Ok(false) => eresp(StatusCode::NOT_FOUND, "no such remote"),
                Err(e) => eresp(StatusCode::BAD_REQUEST, &e.to_string()),
            };
        }
        if *method == Method::POST && op == "remotes/remove" {
            let Some(node) = body["node"].as_str() else { return eresp(StatusCode::BAD_REQUEST, "node required") };
            return match fed.remove_remote(node) {
                Ok(true) => jresp(StatusCode::OK, json!({ "ok": true })),
                Ok(false) => eresp(StatusCode::NOT_FOUND, "no such remote"),
                Err(e) => eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
            };
        }
        return eresp(StatusCode::NOT_FOUND, "unknown remote op");
    }
    if *method == Method::POST && op == "update" {
        // Two callers: the console with {node} forwards to that remote; a controller (no node) asks
        // THIS node to check + install its own latest release. Restricted form (review, security):
        // the caller's body is ignored entirely — it cannot name a repo, version or asset; the source
        // is this node's own validated web.releaseRepo, which only the console token can change
        // (PUT /api/config is console-only). A controller can thus only trigger, at a time of its
        // choosing, the same update this node would install from its own configured repo.
        if console {
            if let Some(node) = body["node"].as_str() {
                return match fed.call_timeout(node, "POST", "fed/update", Some(json!({})), Some(std::time::Duration::from_secs(120))).await {
                    Ok(v) => jresp(StatusCode::OK, v),
                    Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
                };
            }
        }
        if !console && !peer { return eresp(StatusCode::UNAUTHORIZED, "not a controller"); }
        let _ = deps.updater.check().await;
        return match deps.updater.install().await {
            Ok(v) => jresp(StatusCode::OK, json!({ "ok": true, "installing": v, "from": crate::update::CURRENT })),
            Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
        };
    }
    let _ = q;
    eresp(StatusCode::NOT_FOUND, "unknown fed op")
}


/// True for a site key a peer reports as ITS OWN: `family` or `family@browser`, where the browser segment is not a
/// 16-hex node id (an older peer build mis-qualifies its own peers' sites as `site@node`; never re-aggregate those).
fn is_own_site_key(s: &str) -> bool {
    if s.starts_with('@') || crate::federate::node_of(s).is_some() { return false; }
    match s.split_once('@') { Some((_, b)) => !(b.len() == 16 && b.bytes().all(|c| c.is_ascii_hexdigit())), None => true }
}
fn urlencode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() { match b { b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char), _ => out.push_str(&format!("%{b:02X}")) } }
    out
}
fn urldecode(s: &str) -> String {
    let b = s.as_bytes(); let mut out = Vec::new(); let mut i = 0;
    while i < b.len() {
        match b[i] { b'%' if i + 2 < b.len() => { if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) { out.push(v); i += 3; continue } out.push(b'%'); i += 1 } b'+' => { out.push(b' '); i += 1 } c => { out.push(c); i += 1 } }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Config keys whose values are credentials. releaseToken was missing here, so GET /api/config
/// returned the GitHub token in plaintext (review #4); the suffix/substring rules cover the
/// encryptKey/apiKey family and future additions of the same shape.
fn is_secret_key(k: &str) -> bool {
    const KEYS: &[&str] = &["appSecret", "clientSecret", "relayToken", "token", "releaseToken",
        "encryptKey", "encryptionKey", "apiKey", "api_key", "secret", "password", "privateKey",
        // Directed-access credentials: remoteAccess.keys[].key and remotes[].key.
        "key"];
    if KEYS.contains(&k) { return true; }
    let l = k.to_ascii_lowercase();
    l.contains("secret") || l.contains("password") || l.ends_with("token") || l.ends_with("apikey")
}

fn mask_secrets(v: &mut Value) {
    fn walk(v: &mut Value) {
        match v {
            Value::Object(m) => { for (k, x) in m.iter_mut() { if is_secret_key(k) { if let Some(s) = x.as_str() { if !s.is_empty() { *x = Value::String(format!("********{}", &s[s.len().saturating_sub(4)..])); } } } else { walk(x) } } }
            Value::Array(a) => a.iter_mut().for_each(walk),
            _ => {}
        }
    }
    walk(v);
}

/// A value in the masked shape mask_secrets produces (`********` + last 4). Seven-plus leading
/// stars is the review's suggested test; a real secret literally starting with 7 stars would be
/// treated as unchanged — acceptable, and the console never lets the user type one back.
fn is_masked(s: &str) -> bool {
    s.len() >= 7 && s.starts_with("*******")
}

/// PUT /api/config: wherever the incoming config carries a masked secret, restore the existing
/// file's value (or drop the key when the file has none — persisting the mask itself is the bug).
/// Replace the sections the registries own (`remoteAccess`, `remotes`, `extension`) with the live lists,
/// dropping them when empty. Keys/tokens are only ever minted or revoked through their own APIs, so a
/// config PUT carrying an older list must never decide what the file says (PR #2 review: that resurrected
/// revoked keys; the same path would have resurrected revoked extension tokens).
fn overlay_managed_sections(v: &mut Value, access_keys: Vec<crate::config::RemoteKeyCfg>, remotes: Vec<crate::config::RemoteNodeCfg>, ext_cfg: crate::config::ExtensionCfg) {
    let Some(map) = v.as_object_mut() else { return };
    if access_keys.is_empty() { map.remove("remoteAccess"); }
    else if let Ok(x) = serde_json::to_value(crate::config::RemoteAccessCfg { keys: access_keys }) { map.insert("remoteAccess".into(), x); }
    if remotes.is_empty() { map.remove("remotes"); }
    else if let Ok(x) = serde_json::to_value(&remotes) { map.insert("remotes".into(), x); }
    if ext_cfg.tokens.is_empty() && ext_cfg.auto_tabs.is_empty() && !ext_cfg.auto_driver { map.remove("extension"); }
    else if let Ok(x) = serde_json::to_value(&ext_cfg) { map.insert("extension".into(), x); }
}

fn restore_masked_secrets(new: &mut Value, old: &Value) {
    // No original (new array entry / missing section): a masked value must be dropped, never persisted.
    if old.is_null() {
        match new {
            Value::Object(nm) => {
                nm.retain(|k, x| !(is_secret_key(k) && x.as_str().is_some_and(is_masked)));
                for x in nm.values_mut() { restore_masked_secrets(x, &Value::Null); }
            }
            Value::Array(na) => for x in na.iter_mut() { restore_masked_secrets(x, &Value::Null); },
            _ => {}
        }
        return;
    }
    match (new, old) {
        (Value::Object(nm), Value::Object(om)) => {
            let masked: Vec<String> = nm.iter()
                .filter(|(k, x)| is_secret_key(k) && x.as_str().is_some_and(is_masked))
                .map(|(k, _)| k.clone()).collect();
            for k in masked {
                match om.get(&k) {
                    Some(v) => { nm.insert(k, v.clone()); }
                    None => { nm.remove(&k); }
                }
            }
            for (k, x) in nm.iter_mut() {
                // Sections absent from the old file recurse against Null so masked values drop.
                restore_masked_secrets(x, om.get(k).unwrap_or(&Value::Null));
            }
        }
        (Value::Array(na), Value::Array(oa)) => {
            // Match entries by identity (access-key id / remote node) when present, so a reordered
            // list cannot restore one controller's key into another's slot; else by index.
            for (i, x) in na.iter_mut().enumerate() {
                let ident = |v: &Value| v.get("id").or_else(|| v.get("node")).and_then(|v| v.as_str()).map(String::from);
                let matched = ident(x).and_then(|id| oa.iter().find(|o| ident(o).as_deref() == Some(id.as_str())));
                if let Some(o) = matched.or_else(|| oa.get(i)) { restore_masked_secrets(x, o); }
                else { restore_masked_secrets(x, &Value::Null); }
            }
        }
        _ => {}
    }
}

/// This node's own site state, for a controller's dashboard (GET /api/fed/status). Site keys are LOCAL
/// (`muse@helium`); the asking peer qualifies them with our node id when merging. Deliberately no `remote`
/// field and no relay/config detail: a peer needs site state, not our console internals, and peers polling
/// each other must never recurse into each other's merges.
async fn local_peer_status(deps: &WebDeps) -> Value {
    let (current, activities) = tokio::join!(deps.sessions.current(), deps.sessions.activities());
    let blocked: Value = activities.iter().map(|(k, v)| (k.clone(), json!(v.blocked.clone().unwrap_or_default()))).collect::<serde_json::Map<String, Value>>().into();
    let caps: Value = deps.hub.sites().iter().map(|s| { let c = deps.hub.adapter(s).map(|a| a.caps()).unwrap_or_default(); (s.clone(), json!({"create": c.create, "stop": c.stop, "rename": c.rename, "archive": c.archive, "unarchive": c.unarchive, "del": c.del})) }).collect::<serde_json::Map<String, Value>>().into();
    let sites: Vec<Value> = deps.sites.iter().map(|(s, t, b)| json!({"site": s, "tab": t, "browser": b})).collect();
    json!({
        "node": deps.fed.node_info(),
        "version": crate::update::CURRENT,
        "activities": activities,
        "authRequired": deps.hub.auth_required(),
        "lastPing": deps.hub.last_ping(),
        "heartbeatSeconds": deps.cfg.heartbeat_seconds.unwrap_or(60),
        "blocked": blocked,
        "caps": caps,
        "current": current,
        "sites": sites,
    })
}

// ---- remote peer status (dashboard truth for federated sites) ----
// /api/status must never wait on a peer: it answers from this cache and refreshes stale entries in the
// background (stale-while-revalidate). A dead peer costs one background fetch per backoff window, never
// console latency. First poll after pairing/startup shows the placeholder; the next 2 s poll has data.
struct RemoteEntry {
    /// The per-peer object exactly as served under status.remote[<nodeId>] (site keys already qualified).
    value: Value,
    next_refresh: std::time::Instant,
    refreshing: bool,
}

fn remote_cache() -> &'static Mutex<HashMap<String, RemoteEntry>> {
    static CACHE: std::sync::OnceLock<Mutex<HashMap<String, RemoteEntry>>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn remote_placeholder(name: &str) -> Value {
    json!({ "name": name, "online": false, "error": "pending", "fetchedAt": null, "heartbeatSeconds": null,
            "activities": {}, "authRequired": {}, "lastPing": {}, "blocked": {}, "caps": {}, "current": {}, "sites": [] })
}

/// Re-key a peer-reported site map with the peer's node suffix (`muse@helium` -> `muse@helium@<node>`),
/// dropping anything that is not the peer's own site (its peers' sites must never be re-aggregated).
fn qualify_map(v: &Value, node: &str) -> Value {
    let mut out = serde_json::Map::new();
    if let Some(m) = v.as_object() {
        for (s, x) in m { if is_own_site_key(s) { out.insert(Federate::qualify(s, node), x.clone()); } }
    }
    Value::Object(out)
}

/// Normalise a peer's fed/status answer (or an older peer's /api/status, whose map is `activity`) into the
/// status.remote[<nodeId>] shape, with qualified site keys throughout.
fn normalize_remote(name: &str, node: &str, v: &Value) -> Value {
    let acts = if v.get("activities").is_some() { &v["activities"] } else { &v["activity"] };
    let sites: Vec<Value> = v["sites"].as_array().map(|a| a.iter()
        .filter(|s| s["site"].as_str().map(is_own_site_key).unwrap_or(false))
        .map(|s| json!({ "site": Federate::qualify(s["site"].as_str().unwrap_or(""), node), "tab": s["tab"], "browser": s["browser"] }))
        .collect()).unwrap_or_default();
    json!({
        "name": name,
        "online": true,
        "error": null,
        "fetchedAt": chrono::Local::now().timestamp_millis(),
        "heartbeatSeconds": v["heartbeatSeconds"],
        "version": v["version"].as_str().map(|x| json!(x)).unwrap_or_else(|| v["version"]["current"].clone()),
        "activities": qualify_map(acts, node),
        "authRequired": qualify_map(&v["authRequired"], node),
        "lastPing": qualify_map(&v["lastPing"], node),
        "blocked": qualify_map(&v["blocked"], node),
        "caps": qualify_map(&v["caps"], node),
        "current": qualify_map(&v["current"], node),
        "sites": sites,
    })
}

async fn refresh_remote(deps: Arc<WebDeps>, node: String, name: String) {
    let fed = deps.fed.clone();
    // 5 s is generous for a LAN read whose legs are cached peer-side, and it only ever runs in background.
    let got = match fed.call_timeout(&node, "GET", "fed/status", None, Some(std::time::Duration::from_secs(5))).await {
        Ok(v) => Ok(v),
        // An older peer build has no fed/status; its /api/status already accepts the pair token and carries
        // the same site maps (and predates the remote merge, so asking it cannot recurse).
        Err(e) if e.to_string().contains("404") => fed.call_timeout(&node, "GET", "status", None, Some(std::time::Duration::from_secs(5))).await,
        Err(e) => Err(e),
    };
    if let Some(e) = remote_cache().lock().get_mut(&node) {
        e.refreshing = false;
        match got {
            Ok(v) => { e.value = normalize_remote(&name, &node, &v); e.next_refresh = std::time::Instant::now() + std::time::Duration::from_secs(2); }
            // Keep the last good maps under remote[] for diagnosis, but online=false stops the top-level
            // merge below from presenting stale busy/auth state as current truth.
            Err(err) => { e.value["online"] = json!(false); e.value["error"] = json!(err.to_string()); e.next_refresh = std::time::Instant::now() + std::time::Duration::from_secs(10); }
        }
    }
}

/// status.remote: { <peerNodeId>: { name, online, error, fetchedAt, heartbeatSeconds,
///   activities: {<qualifiedSite>: activity}, authRequired: {<qualifiedSite>: bool},
///   lastPing: {<qualifiedSite>: epochSec}, blocked/caps/current likewise, sites: [{site, tab, browser}] } }
/// Synchronous and cache-only; stale entries refresh in the background.
fn remote_status(deps: &Arc<WebDeps>, force: bool) -> Value {
    let peers = deps.fed.remotes();
    let mut out = serde_json::Map::new();
    let mut spawn: Vec<(String, String)> = Vec::new();
    {
        let mut cache = remote_cache().lock();
        cache.retain(|node, _| peers.iter().any(|p| &p.node == node));
        for p in &peers {
            let e = cache.entry(p.node.clone()).or_insert_with(|| RemoteEntry { value: remote_placeholder(&p.name), next_refresh: std::time::Instant::now(), refreshing: false });
            e.value["name"] = json!(p.name);
            if !e.refreshing && (force || std::time::Instant::now() >= e.next_refresh) { e.refreshing = true; spawn.push((p.node.clone(), p.name.clone())); }
            out.insert(p.node.clone(), e.value.clone());
        }
    }
    for (node, name) in spawn { let d = deps.clone(); tokio::spawn(async move { refresh_remote(d, node, name).await; }); }
    Value::Object(out)
}

/// Fold online peers' qualified site keys into a top-level status map (activity/authRequired/...), so the
/// console's existing per-site lookups work for remote sites unchanged. Local keys always win (qualified
/// keys cannot collide with them anyway); offline peers contribute nothing here.
fn merge_remote(remote: &Value, dst: &mut Value, key: &str) {
    let (Some(peers), Some(dst)) = (remote.as_object(), dst.as_object_mut()) else { return };
    for p in peers.values() {
        if p["online"].as_bool() != Some(true) { continue; }
        if let Some(m) = p[key].as_object() { for (s, x) in m { dst.entry(s.clone()).or_insert_with(|| x.clone()); } }
    }
}

async fn status(deps: Arc<WebDeps>, force_remote: bool) -> Value {
    // The three legs are independent (relay state / current tasks / activity); run them concurrently
    // instead of serially. Per-tab relay calls still serialize inside browse, so this mainly overlaps
    // relay status with page evals and sites with each other. Remote peer state comes from the cache
    // (remote_status never blocks on a peer).
    let (relay, current, activities) = tokio::join!(deps.browse.status(), deps.sessions.current(), deps.sessions.activities());
    let remote = remote_status(&deps, force_remote);
    let mut activity: Value = serde_json::to_value(&activities).unwrap_or_else(|_| json!({}));
    let mut blocked: Value = activities.iter().map(|(k, v)| (k.clone(), json!(v.blocked.clone().unwrap_or_default()))).collect::<serde_json::Map<String, Value>>().into();
    let mut caps: Value = deps.hub.sites().iter().map(|s| { let c = deps.hub.adapter(s).map(|a| a.caps()).unwrap_or_default(); (s.clone(), json!({"create": c.create, "stop": c.stop, "rename": c.rename, "archive": c.archive, "unarchive": c.unarchive, "del": c.del})) }).collect::<serde_json::Map<String, Value>>().into();
    let sites: Vec<Value> = deps.sites.iter().map(|(s, t, b)| json!({"site": s, "tab": t, "browser": b})).collect();
    let mut current: Value = serde_json::to_value(&current).unwrap_or_else(|_| json!({}));
    let mut auth_required: Value = serde_json::to_value(deps.hub.auth_required()).unwrap_or_else(|_| json!({}));
    let mut last_ping: Value = serde_json::to_value(deps.hub.last_ping()).unwrap_or_else(|_| json!({}));
    merge_remote(&remote, &mut activity, "activities");
    merge_remote(&remote, &mut blocked, "blocked");
    merge_remote(&remote, &mut caps, "caps");
    merge_remote(&remote, &mut current, "current");
    merge_remote(&remote, &mut auth_required, "authRequired");
    merge_remote(&remote, &mut last_ping, "lastPing");
    json!({
        "uptimeSec": deps.started_at.elapsed().as_secs(),
        "version": deps.updater.snapshot(),
        "relay": relay,
        "channels": [],
        "tabs": null,
        "bindings": [],
        "seenChats": [],
        "defaultTask": {"site": "hark", "name": "Main chat"},
        "tracker": {"pollMs": deps.hub.tracker.poll_ms, "quietPolls": deps.hub.tracker.quiet_polls, "timeoutMs": deps.hub.tracker.timeout_ms},
        "current": current,
        "activity": activity,
        "authRequired": auth_required,
        "lastPing": last_ping,
        "heartbeatSeconds": deps.cfg.heartbeat_seconds.unwrap_or(60),
        "blocked": blocked,
        "caps": caps,
        "sites": sites,
        "remote": remote,
        "configPath": deps.cfg_path,
        "mcpInFlight": mcp_in_flight(),
        "notify": null,
        "counts": {"logs": deps.hub.bus.logs.lock().len(), "traces": deps.hub.bus.traces.lock().len(), "inbound": deps.hub.bus.inbounds.lock().len(), "replies": deps.hub.bus.replies.lock().len()},
    })
}

/// Qualify a peer-reported page event for the local console; None when the site is not the peer's own
/// (never re-aggregate a peer-of-peer) or the kind is unknown.
fn qualify_page_event(node: &str, e: &Value) -> Option<(String, &'static str)> {
    let site = e["site"].as_str()?;
    if !is_own_site_key(site) { return None; }
    let kind = match e["kind"].as_str() {
        Some("transcript") => "transcript",
        Some("activity") => "activity",
        Some("navigated") => "navigated",
        _ => return None,
    };
    Some((Federate::qualify(site, node), kind))
}

/// Keep one SSE subscription per remote node (GET /api/fed/events) and re-emit its page events locally
/// under node-qualified site keys, so a remote page observer updates the console like a local one.
/// Reconnects with backoff; an older peer without fed/events (404) backs off to a minute and the
/// console simply keeps chained polling for that node. State changes log once, not per retry.
fn spawn_peer_event_subscriptions(deps: Arc<WebDeps>) {
    tokio::spawn(async move {
        // node -> (addr+key fingerprint, task)
        let mut tasks: HashMap<String, (String, tokio::task::JoinHandle<()>)> = HashMap::new();
        loop {
            let peers = deps.fed.remotes();
            tasks.retain(|node, (_, h)| {
                let keep = peers.iter().any(|p| &p.node == node);
                if !keep { h.abort(); }
                keep
            });
            for peer in peers {
                let fp = format!("{}|{}", peer.addr, peer.key);
                let stale = tasks.get(&peer.node).map(|(f, h)| f != &fp || h.is_finished()).unwrap_or(true);
                if stale {
                    if let Some((_, h)) = tasks.remove(&peer.node) { h.abort(); }
                    let d = deps.clone();
                    let handle = tokio::spawn(peer_event_loop(d, peer.node.clone(), peer.name.clone(), peer.addr.clone(), peer.key.clone()));
                    tasks.insert(peer.node.clone(), (fp, handle));
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        }
    });
}

async fn peer_event_loop(deps: Arc<WebDeps>, node: String, name: String, addr: String, token: String) {
    let http = reqwest::Client::builder().connect_timeout(std::time::Duration::from_secs(5)).build().unwrap_or_default();
    let mut backoff = std::time::Duration::from_secs(3);
    let mut state = String::new();
    let mut note = |deps: &Arc<WebDeps>, state: &mut String, next: String| {
        if *state != next {
            deps.hub.bus.log("info", format!("fed events from {name}: {next}"));
            *state = next;
        }
    };
    loop {
        let url = format!("http://{addr}/api/fed/events");
        let got = http.get(&url).header("User-Agent", "agent-bridge-fed").bearer_auth(&token).send().await;
        match got {
            Ok(mut resp) if resp.status().is_success() => {
                note(&deps, &mut state, "live".into());
                backoff = std::time::Duration::from_secs(3);
                let mut buf = String::new();
                let mut event = String::new();
                'stream: loop {
                    match resp.chunk().await {
                        Ok(Some(chunk)) => {
                            buf.push_str(&String::from_utf8_lossy(&chunk));
                            while let Some(i) = buf.find('\n') {
                                let line = buf[..i].trim_end_matches('\r').to_string();
                                buf.drain(..=i);
                                if let Some(ev) = line.strip_prefix("event:") { event = ev.trim().to_string(); }
                                else if let Some(data) = line.strip_prefix("data:") {
                                    if event == "page" {
                                        if let Ok(v) = serde_json::from_str::<Value>(data.trim()) {
                                            if let Some((site, kind)) = qualify_page_event(&node, &v) {
                                                // Fresh remote activity on the next status poll, not after the cache window.
                                                if let Some(e) = remote_cache().lock().get_mut(&node) { e.next_refresh = std::time::Instant::now(); }
                                                deps.hub.bus.page_event(&site, kind);
                                            }
                                        }
                                    }
                                } else if line.is_empty() { event.clear(); }
                            }
                        }
                        _ => break 'stream,
                    }
                }
                note(&deps, &mut state, "disconnected, retrying (chained polling covers the gap)".into());
            }
            Ok(resp) if resp.status().as_u16() == 404 => {
                note(&deps, &mut state, "peer has no fed/events (older build); chained polling only".into());
                backoff = std::time::Duration::from_secs(60);
            }
            Ok(resp) => {
                note(&deps, &mut state, format!("peer said {}; retrying", resp.status()));
            }
            Err(e) => {
                note(&deps, &mut state, format!("unreachable ({e}); retrying"));
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(std::time::Duration::from_secs(60));
    }
}

fn sse(deps: Arc<WebDeps>, page_only: bool) -> Response<Boxed> {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<hyper::body::Frame<Bytes>, Infallible>>(64);
    let mut sub = deps.hub.bus.subscribe();
    tokio::spawn(async move {
        let frame = |event: &str, data: &Value| -> Result<hyper::body::Frame<Bytes>, Infallible> { Ok(hyper::body::Frame::data(Bytes::from(format!("event: {event}\ndata: {data}\n\n")))) };
        // Replay the recent tail, then mark live: the console raises notices only for events after "live".
        let tail = |b: &Mutex<Vec<Value>>, n: usize| -> Vec<Value> { b.lock().iter().rev().take(n).rev().cloned().collect() };
        let (logs, traces, inbounds, replies) = if page_only { (vec![], vec![], vec![], vec![]) }
            else { (tail(&deps.hub.bus.logs, 100), tail(&deps.hub.bus.traces, 100), tail(&deps.hub.bus.inbounds, 50), tail(&deps.hub.bus.replies, 50)) };
        for e in logs { if tx.send(frame("log", &e)).await.is_err() { return; } }
        for e in traces { if tx.send(frame("trace", &e)).await.is_err() { return; } }
        for e in inbounds { if tx.send(frame("inbound", &e)).await.is_err() { return; } }
        for e in replies { if tx.send(frame("reply", &e)).await.is_err() { return; } }
        if tx.send(Ok(hyper::body::Frame::data(Bytes::from_static(b"event: live\ndata: {}\n\n")))).await.is_err() { return; }
        let mut ping = tokio::time::interval(std::time::Duration::from_secs(20));
        loop {
            tokio::select! {
                Ok((kind, e)) = sub.recv() => {
                    if page_only && kind != "page" { continue; }
                    // Only our own sites cross to a peer: a page event whose site already carries a node
                    // suffix came FROM a peer and must never bounce back or onward.
                    if page_only && e["site"].as_str().map(|site| node_of(site).is_some()).unwrap_or(true) { continue; }
                    let ev = match kind { "log" => "log", "trace" => "trace", "inbound" => "inbound", "page" => "page", _ => "reply" };
                    if tx.send(frame(ev, &e)).await.is_err() { return; }
                }
                _ = ping.tick() => { if tx.send(Ok(hyper::body::Frame::data(Bytes::from_static(b": ping\n\n")))).await.is_err() { return; } }
            }
        }
    });
    let stream = ReceiverStream::new(rx);
    let body: Boxed = http_body_util::combinators::BoxBody::new(http_body_util::StreamBody::new(stream));
    Response::builder().status(StatusCode::OK).header("content-type", "text/event-stream").header("cache-control", "no-store").header("connection", "keep-alive").body(body).unwrap()
}

#[cfg(test)]
mod remote_status_tests {
    use super::*;
    #[test]
    fn peer_page_events_qualify_like_task_keys() {
        assert_eq!(qualify_page_event("abc", &json!({"site":"muse@edge-dell","kind":"transcript"})),
                   Some(("muse@edge-dell@abc".to_string(), "transcript")));
        assert_eq!(qualify_page_event("abc", &json!({"site":"hark","kind":"activity"})),
                   Some(("hark@@abc".to_string(), "activity")));
        // A peer-of-peer site or an unknown kind never re-aggregates.
        assert_eq!(qualify_page_event("abc", &json!({"site":"muse@helium@def","kind":"transcript"})), None);
        assert_eq!(qualify_page_event("abc", &json!({"site":"muse","kind":"bogus"})), None);
    }

    #[test]
    fn normalize_and_merge_keys_align_with_task_list_keys() {
        // Peer reports local keys; task lists qualify them the same way (qualify), so the merged
        // activity keys must equal the selected.site keys the console holds.
        let v = json!({
            "version": "0.3.54",
            "activities": { "muse@edge-dell": {"busy": true, "text": "working"}, "hark": {"busy": false} },
            "authRequired": {}, "lastPing": {}, "blocked": {},
            "caps": { "muse@edge-dell": {"stop": true} },
            "current": { "muse@edge-dell": {"name": "runner"} },
            "sites": [{"site": "muse@edge-dell", "tab": "muse", "browser": "edge-dell"}],
        });
        let node = "0123456789abcdef";
        let remote = json!({ node: normalize_remote("DELL", node, &v) });
        let mut activity = json!({});
        merge_remote(&remote, &mut activity, "activities");
        assert_eq!(activity["muse@edge-dell@0123456789abcdef"]["busy"], json!(true));
        assert!(activity.get("hark@@0123456789abcdef").is_some());
        // Same keys the task-list path produces for the selected task.
        assert_eq!(Federate::qualify("muse@edge-dell", node), "muse@edge-dell@0123456789abcdef");
        assert_eq!(Federate::qualify("hark", node), "hark@@0123456789abcdef");
        let mut caps = json!({});
        merge_remote(&remote, &mut caps, "caps");
        assert_eq!(caps["muse@edge-dell@0123456789abcdef"]["stop"], json!(true));
    }
    #[test]
    fn normalize_old_peer_status_activity_field() {
        // Older peers have no fed/status; their /api/status map is `activity`, version is an object.
        let v = json!({ "version": {"current": "0.3.37"}, "activity": { "muse": {"busy": true} }, "sites": [] });
        let n = normalize_remote("HP", "node1", &v);
        assert_eq!(n["version"], json!("0.3.37"));
        assert_eq!(n["activities"]["muse@@node1"]["busy"], json!(true));
    }
    #[test]
    fn own_site_key_filter() {
        assert!(is_own_site_key("muse"));
        assert!(is_own_site_key("muse@edge-dell"));
        assert!(is_own_site_key("muse@main")); // a browser segment named "main"
        assert!(!is_own_site_key("muse@0123456789abcdef")); // mis-qualified peer-of-peer
        assert!(!is_own_site_key("muse@edge@0123456789abcdef"));
        assert!(!is_own_site_key("@0123456789abcdef"));
    }

    #[test]
    fn masked_secrets_round_trip_restores_originals() {
        let old = json!({"web": {"token": "console-secret-1234", "releaseToken": "ghp_abcdef", "port": 3220},
                         "relayToken": "relay-xyz", "encryptKey": "enc-1"});
        let mut shown = old.clone();
        mask_secrets(&mut shown);
        // Every credential is masked, including releaseToken (the review #4 leak).
        for path in ["/web/token", "/web/releaseToken", "/relayToken", "/encryptKey"] {
            let v = shown.pointer(path).and_then(|x| x.as_str()).unwrap();
            assert!(is_masked(v) && !old.pointer(path).unwrap().as_str().unwrap().eq(v), "{path} masked: {v}");
        }
        assert_eq!(shown["web"]["port"], json!(3220));
        // Console edits an unrelated field and PUTs the masked shape back: secrets restored.
        let mut incoming = shown.clone();
        incoming["web"]["port"] = json!(3221);
        restore_masked_secrets(&mut incoming, &old);
        assert_eq!(incoming, json!({"web": {"token": "console-secret-1234", "releaseToken": "ghp_abcdef", "port": 3221},
                                    "relayToken": "relay-xyz", "encryptKey": "enc-1"}));
        // A genuinely new secret typed by the user is kept; a masked key with no original is dropped.
        let mut incoming2 = json!({"web": {"token": "brand-new-token", "releaseToken": "********cdef"}});
        restore_masked_secrets(&mut incoming2, &json!({"web": {}}));
        assert_eq!(incoming2, json!({"web": {"token": "brand-new-token"}}));
    }

    #[test]
    fn secret_key_detection_covers_token_family() {
        for k in ["token", "relayToken", "releaseToken", "appSecret", "encryptKey", "apiKey", "dbPassword"] {
            assert!(is_secret_key(k), "{k}");
        }
        for k in ["port", "host", "releaseRepo", "exePath", "driver"] {
            assert!(!is_secret_key(k), "{k}");
        }
    }

    #[test]
    fn remote_key_auth_matrix() {
        // Denied for a directed remote key: hub administration.
        for (m, path) in [(Method::GET, "/api/config"), (Method::PUT, "/api/config"),
                          (Method::POST, "/api/restart"), (Method::POST, "/api/update"),
                          (Method::GET, "/api/fed/peers"),
                          (Method::POST, "/api/fed/access-keys"), (Method::POST, "/api/fed/access-keys/revoke"),
                          (Method::POST, "/api/fed/access-keys/rotate"), (Method::POST, "/api/fed/remotes"),
                          (Method::POST, "/api/fed/remotes/addr"), (Method::POST, "/api/fed/remotes/remove"),
                          (Method::GET, "/api/ext"), (Method::POST, "/api/ext/pair/approve"), (Method::POST, "/api/ext/pair/reject"), (Method::POST, "/api/ext/tokens/revoke")] {
            assert!(console_only_route(&m, path), "{m} {path} must be console-only");
        }
        // The grant: session surface + federation status/events/restricted update.
        for (m, path) in [(Method::GET, "/api/tasks"), (Method::POST, "/api/session/open"),
                          (Method::POST, "/api/session/send"), (Method::POST, "/api/session/stop"),
                          (Method::POST, "/api/session/decide"), (Method::POST, "/api/ask"),
                          (Method::GET, "/api/attachment"), (Method::GET, "/api/status"),
                          (Method::GET, "/api/events"), (Method::GET, "/api/fed/info"),
                          (Method::GET, "/api/fed/status"), (Method::GET, "/api/fed/events"),
                          (Method::POST, "/api/fed/update")] {
            assert!(!console_only_route(&m, path), "{m} {path} is the remote grant");
        }
        // Empty credentials never authenticate, in header or query.
        assert!(!console_token_ok("tok", "", "token="));
        assert!(!console_token_ok("", "", "token="));
        assert_eq!(query_token("token=abc&x=1").as_deref(), Some("abc"));
    }

    #[test]
    fn config_put_cannot_resurrect_revoked_keys_or_tokens() {
        // A console page loaded before key k2 and token t2 were revoked PUTs its stale copy back.
        let mut incoming = json!({
            "tabs": { "muse": "muse" },
            "remoteAccess": {"keys": [
                {"id": "k1", "label": "live", "key": "aaaa1111bbbb2222", "createdAt": 1},
                {"id": "k2", "label": "revoked", "key": "cccc3333dddd4444", "createdAt": 2}]},
            "remotes": [{"node": "n1", "name": "gone", "addr": "192.168.1.5:3220", "key": "eeee5555ffff6666", "addedAt": 3}],
            "extension": {"tokens": [
                {"id": "t1", "label": "live", "key": "aaaa1111bbbb2222", "createdAt": 1, "browser": "vivaldi-dell"},
                {"id": "t2", "label": "revoked", "key": "cccc3333dddd4444", "createdAt": 2}]}
        });
        let live_keys = vec![crate::config::RemoteKeyCfg { id: "k1".into(), label: "live".into(), key: "aaaa1111bbbb2222".into(), created_at: 1 }];
        let live_ext = crate::config::ExtensionCfg {
            tokens: vec![crate::config::ExtTokenCfg { id: "t1".into(), label: "live".into(), key: "aaaa1111bbbb2222".into(), created_at: 1, browser: Some("vivaldi-dell".into()) }],
            auto_tabs: vec!["muse@vivaldi-dell".into()], auto_driver: true };
        overlay_managed_sections(&mut incoming, live_keys, vec![], live_ext);
        let keys = incoming["remoteAccess"]["keys"].as_array().unwrap();
        assert_eq!(keys.len(), 1); assert_eq!(keys[0]["id"], "k1");
        assert!(incoming.get("remotes").is_none(), "no remote left -> section gone, not resurrected");
        let tokens = incoming["extension"]["tokens"].as_array().unwrap();
        assert_eq!(tokens.len(), 1); assert_eq!(tokens[0]["id"], "t1"); assert_eq!(tokens[0]["browser"], "vivaldi-dell");
        assert_eq!(incoming["extension"]["autoTabs"], json!(["muse@vivaldi-dell"]), "auto-provision provenance survives a config save");
        assert_eq!(incoming["extension"]["autoDriver"], true);
        assert_eq!(incoming["tabs"]["muse"], "muse", "the user's own edits survive");
        // Nothing live at all: every managed section is dropped, whatever the payload carried.
        let mut fresh = json!({ "remoteAccess": {"keys": [{"id": "k9", "label": "x", "key": "zzzz"}]}, "extension": {"tokens": []} });
        overlay_managed_sections(&mut fresh, vec![], vec![], crate::config::ExtensionCfg::default());
        assert!(fresh.get("remoteAccess").is_none() && fresh.get("extension").is_none());
    }

    #[test]
    fn masked_remote_keys_in_arrays_round_trip_by_identity() {
        let old = json!({
            "remoteAccess": {"keys": [
                {"id": "k1", "label": "b", "key": "aaaa1111bbbb2222", "createdAt": 1},
                {"id": "k2", "label": "a", "key": "cccc3333dddd4444", "createdAt": 2}]},
            "remotes": [{"node": "n1", "name": "c", "addr": "192.168.1.5:3220", "key": "eeee5555ffff6666", "addedAt": 3}],
        });
        let mut shown = old.clone();
        mask_secrets(&mut shown);
        for path in ["/remoteAccess/keys/0/key", "/remoteAccess/keys/1/key", "/remotes/0/key"] {
            let v = shown.pointer(path).and_then(|x| x.as_str()).unwrap();
            assert!(is_masked(v), "{path} masked: {v}");
        }
        // Reordered keys array + an unrelated edit: identity matching restores each key to its own slot.
        let mut incoming = shown.clone();
        incoming["remoteAccess"]["keys"].as_array_mut().unwrap().reverse();
        incoming["remotes"][0]["addr"] = json!("192.168.1.9:3220");
        restore_masked_secrets(&mut incoming, &old);
        assert_eq!(incoming["remoteAccess"]["keys"][0]["key"], json!("cccc3333dddd4444"));
        assert_eq!(incoming["remoteAccess"]["keys"][1]["key"], json!("aaaa1111bbbb2222"));
        assert_eq!(incoming["remotes"][0]["key"], json!("eeee5555ffff6666"));
        assert_eq!(incoming["remotes"][0]["addr"], json!("192.168.1.9:3220"));
        // A masked key with no original (section absent in file) is dropped, never persisted.
        let mut incoming2 = json!({"remoteAccess": {"keys": [{"id": "kx", "label": "x", "key": "********9999"}]}});
        restore_masked_secrets(&mut incoming2, &json!({}));
        assert!(incoming2["remoteAccess"]["keys"][0].get("key").is_none());
        assert!(is_secret_key("key"));
    }

    #[test]
    fn console_only_gate_rejects_remote_keys() {
        assert!(console_token_ok("console-tok", "console-tok", ""));
        assert!(console_token_ok("console-tok", "", "token=console-tok"));
        // A remote access key is not the console token, in header or query.
        assert!(!console_token_ok("console-tok", "remote-key", ""));
        assert!(!console_token_ok("console-tok", "", "token=remote-key"));
        assert!(!console_token_ok("console-tok", "", ""));
        assert!(!console_token_ok("", "", ""));
    }

    #[tokio::test]
    async fn body_cap_aborts_oversized_collect() {
        // read_body's mechanism: Limited errors once the cap is exceeded instead of buffering all.
        let body = Full::new(Bytes::from(vec![b'x'; 1024]));
        assert!(Limited::new(body, 100).collect().await.is_err());
        let body = Full::new(Bytes::from(vec![b'x'; 50]));
        assert_eq!(Limited::new(body, 100).collect().await.unwrap().to_bytes().len(), 50);
        assert_eq!(MAX_BODY, 100 * 1024 * 1024);
    }
}
