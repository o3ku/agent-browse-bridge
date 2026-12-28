//! Built-in web console (src/web/server.ts): serves public/index.html and a JSON + SSE API under /api/*.
//! Auth: bearer token (or ?token= for SSE).
use crate::config::Config;
use crate::util::ct_eq;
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
    pub sites: Arc<Mutex<Vec<(String, String, Option<String>)>>>, // (site, tab, browser), hot-reloaded
    pub reload_sites: Arc<dyn Fn() + Send + Sync>,
    pub updater: Arc<crate::update::Updater>,
    pub ext: Arc<ext::ExtRegistry>,
    /// The port actually listened on (env override included); the ext console card and config reloads use it.
    pub port: Arc<Mutex<u16>>,
}

pub async fn serve(deps: Arc<WebDeps>, addr: SocketAddr, log: Arc<dyn Fn(String) + Send + Sync>) -> Result<()> {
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

/// Console token only (header or ?token= for SSE): the one credential for every /api/* route
/// and /mcp. (Directed remote keys were removed with federation; cross-machine browsers pair
/// through the dedicated extension instead, which authenticates on /api/ext by its own token.)
/// Failed console auth attempts per peer IP: (window start, failures).
/// Brute-forcing the console token gets throttled and logged.
static AUTH_FAILS: Mutex<Option<HashMap<std::net::IpAddr, (std::time::Instant, u32)>>> = Mutex::new(None);

/// Max failed console auth attempts per peer IP per 60 s window; beyond it
/// every attempt from that IP is refused (even with the right token) until
/// the window expires, so online guessing is capped at ~30/min/IP.
const AUTH_FAIL_LIMIT: u32 = 30;

fn console_authorized(deps: &WebDeps, req: &Request<Incoming>, query: &str, peer: SocketAddr) -> bool {
    let now = std::time::Instant::now();
    {
        let mut guard = AUTH_FAILS.lock();
        let map = guard.get_or_insert_with(HashMap::new);
        if let Some(entry) = map.get_mut(&peer.ip()) {
            if now.duration_since(entry.0) > std::time::Duration::from_secs(60) {
                *entry = (now, 0);
            } else if entry.1 >= AUTH_FAIL_LIMIT {
                return false;
            }
        }
        // Bound the map: drop expired windows once it grows past a LAN's worth of peers.
        if map.len() > 1024 {
            map.retain(|_, (start, _)| now.duration_since(*start) <= std::time::Duration::from_secs(60));
        }
    }
    if console_token_ok(&deps.token, bearer_of(req), query) { return true; }
    let mut guard = AUTH_FAILS.lock();
    let map = guard.get_or_insert_with(HashMap::new);
    let entry = map.entry(peer.ip()).or_insert((now, 0));
    if now.duration_since(entry.0) > std::time::Duration::from_secs(60) { *entry = (now, 0); }
    entry.1 += 1;
    if entry.1 == AUTH_FAIL_LIMIT {
        eprintln!("web: console auth throttled for {} ({} failures in 60s, possible token brute force)", peer.ip(), entry.1);
    }
    false
}

/// Pure core of console_authorized: only the console token itself passes; an empty
/// configured token never authenticates anyone.
fn console_token_ok(token: &str, bearer: &str, query: &str) -> bool {
    if token.is_empty() { return false; }
    ct_eq(bearer, token) || query_token(query).is_some_and(|v| ct_eq(&v, token))
}

fn query_token(query: &str) -> Option<String> {
    query.split('&').find_map(|kv| kv.split_once('=').filter(|(k, _)| *k == "token").map(|(_, v)| urldecode(v)))
}

fn json_resp(status: StatusCode, v: Value) -> Response<Full<Bytes>> {
    Response::builder().status(status).header("content-type", "application/json; charset=utf-8").body(Full::new(Bytes::from(v.to_string()))).unwrap()
}
fn err_resp(status: StatusCode, msg: &str) -> Response<Full<Bytes>> { json_resp(status, json!({ "error": msg })) }
/// Write-outcome error body (P0-5): an unknown write (issued but
/// unconfirmed) is structured outcome="unknown" + doNotResend, never
/// a plain failure a caller might blindly retry. Rejected writes keep
/// the ordinary {error} shape.
fn write_err_body(e: &anyhow::Error) -> Value {
    if crate::browse::is_write_unknown(e) {
        json!({ "ok": false, "outcome": "unknown", "error": e.to_string(), "doNotResend": true })
    } else {
        json!({ "error": e.to_string() })
    }
}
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

/// Hard cap on request bodies. Multipart uploads top out at 64 MiB of file parts;
/// 100 MiB leaves headroom while keeping a console from OOMing the hub with one request.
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
    // Hub built-in site icons: fallback when no extension-reported
    // favIconUrl is available (external favicon.ico fetches fail:
    // hark.com answers 401 unauthenticated). Same-origin, no CSP issue.
    if method == Method::GET && (path == "/favicon/muse.svg" || path == "/favicon/hark.svg") {
        let svg = if path.contains("muse") {
            "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'><rect width='32' height='32' rx='8' fill='#7c5cd6'/><circle cx='11' cy='11' r='3' fill='#fff'/><circle cx='21' cy='11' r='3' fill='#fff' opacity='.65'/><circle cx='16' cy='21' r='3' fill='#fff' opacity='.85'/></svg>"
        } else {
            "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 32 32'><rect width='32' height='32' rx='8' fill='#0e8a7b'/><path d='M9 23V9h4v5h6V9h4v14h-4v-5h-6v5z' fill='#fff'/></svg>"
        };
        return Ok(Response::builder().status(StatusCode::OK).header("content-type", "image/svg+xml").header("cache-control", "public, max-age=86400").body(Full::new(Bytes::from(svg))).unwrap().map(|b| b.boxed()));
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
        // Any WebSocket-ish header routes to the upgrade handler (which validates Origin + upgrade and
        // answers 403/400): a handshake must never fall through to console auth, whose 401 makes Chrome
        // report "HTTP Authentication failed; no valid credentials available" and hides the real cause.
        // Some virtual-NIC/proxy paths strip individual headers, so do not key on just one.
        let h = req.headers();
        let ws_like = h.get("sec-websocket-version").is_some() || h.get("sec-websocket-key").is_some()
            || h.get("upgrade").and_then(|v| v.to_str().ok()).is_some_and(|v| v.eq_ignore_ascii_case("websocket"))
            || h.get("connection").and_then(|v| v.to_str().ok()).is_some_and(|v| v.to_ascii_lowercase().contains("upgrade"));
        if path == "/api/ext" && ws_like {
            let mut req = req;
            return Ok(match ext::ws_upgrade_response(&mut req) {
                Ok((resp, ws_future)) => { let r = deps.ext.clone(); tokio::spawn(ext::session(r, ws_future, peer)); resp.map(|b| b.boxed()) }
                Err((status, msg)) => {
                    (deps.ext.log)(format!("ext: /api/ext 握手被拒（来源 {peer}，{status} {msg}，Origin {:?}）",
                        req.headers().get("origin").and_then(|o| o.to_str().ok()).unwrap_or("")));
                    eresp(status, msg)
                }
            });
        }
        if !console_authorized(&deps, &req, &query, peer) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        // Token list + pending pair requests live only here (console token): /api/status gets the
        // token-free status_json (review of PR #6, must-fix 1).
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
            let request_id = body["requestId"].as_str();
            return Ok(match deps.ext.approve_pair_from(id, name, request_id).await {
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
        if method == Method::POST && path == "/api/ext/nodes/rename" {
            let old = body["browser"].as_str().unwrap_or("");
            let new = body["name"].as_str().unwrap_or("");
            return Ok(match deps.ext.rename_node(old, new).await {
                Ok(v) => jresp(StatusCode::OK, v),
                Err((status, msg)) => eresp(status, &msg),
            });
        }
        return Ok(eresp(StatusCode::NOT_FOUND, "unknown /api/ext op"));
    }

    if !console_authorized(&deps, &req, &query, peer) {
        return Ok(eresp(StatusCode::UNAUTHORIZED, "unauthorized"));
    }

    if method == Method::GET && path == "/api/events" {
        return Ok(sse(deps));
    }
    if method == Method::GET && path == "/api/status" {
        return Ok(jresp(StatusCode::OK, status(deps.clone()).await));
    }
    if method == Method::GET && path == "/api/version" {
        // Force a fresh check (the console's "check for updates" button).
        let u = deps.updater.clone();
        let _ = u.check().await;
        return Ok(jresp(StatusCode::OK, u.snapshot()));
    }
    if method == Method::POST && path == "/api/update" {
        if !console_authorized(&deps, &req, &query, peer) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        // Download the latest release and hand it to the supervisor, which swaps it in and restarts the hub.
        return Ok(match deps.updater.install().await {
            Ok(v) => jresp(StatusCode::OK, json!({ "ok": true, "installing": v, "note": "supervisor restarts the hub into the new version" })),
            Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()),
        });
    }
    if method == Method::POST && path == "/api/restart" {
        if !console_authorized(&deps, &req, &query, peer) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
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
        // Console "save & restart": answer first, then exit with RESTART_EXIT_CODE so the
        // supervisor relaunches the hub immediately (no crash backoff) with the new config
        // (port/token changes only take effect at startup). A hub started manually with
        // --hub (no supervisor) will NOT come back on its own.
        tokio::spawn(async {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            std::process::exit(crate::supervisor::RESTART_EXIT_CODE);
        });
        return Ok(jresp(StatusCode::OK, json!({ "ok": true, "note": "supervisor 立即重启 hub（约 1 秒恢复）；手动 --hub 前台运行则不会自动回来" })));
    }
    if method == Method::GET && path == "/api/tasks" {
        if q.get("cached").map(|v| v == "1").unwrap_or(false) {
            return Ok(jresp(StatusCode::OK, serde_json::to_value(deps.sessions.cached_lists()).unwrap_or(Value::Null)));
        }
        let refresh = q.get("refresh").map(|v| v == "1").unwrap_or(false);
        if let Some(site) = q.get("site") {
            if !deps.hub.sites().iter().any(|s| s == site) { return Ok(eresp(StatusCode::BAD_REQUEST, "unknown site")); }
            return Ok(jresp(StatusCode::OK, serde_json::to_value(deps.sessions.task_list(site, refresh).await).unwrap_or(Value::Null)));
        }
        return Ok(jresp(StatusCode::OK, serde_json::to_value(deps.sessions.task_lists(refresh).await).unwrap_or(Value::Null)));
    }
    if method == Method::GET && path == "/api/history" {
        let ck = q.get("chatKey").cloned().unwrap_or_default();
        let mut items: Vec<Value> = deps.hub.bus.inbounds.lock().iter().filter(|e| e["chatKey"] == ck.as_str()).cloned().collect();
        items.extend(deps.hub.bus.replies.lock().iter().filter(|e| e["chatKey"] == ck.as_str()).cloned());
        items.sort_by_key(|e| e["ts"].as_i64().unwrap_or(0));
        return Ok(jresp(StatusCode::OK, json!({ "items": items })));
    }
    if method == Method::GET && path == "/api/config" {
        if !console_authorized(&deps, &req, &query, peer) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        let cfg = std::fs::read_to_string(&deps.cfg_path).unwrap_or_default();
        let mut v: Value = serde_yaml::from_str(&cfg).unwrap_or(Value::Null);
        // Removed federation sections never round-trip: not shown, and the console's next
        // save drops them from the file instead of resurrecting dead keys.
        strip_dead_config_keys(&mut v);
        mask_secrets(&mut v);
        return Ok(jresp(StatusCode::OK, json!({ "path": deps.cfg_path, "config": v })));
    }
    if method == Method::PUT && path == "/api/config" {
        if !console_authorized(&deps, &req, &query, peer) { return Ok(eresp(StatusCode::UNAUTHORIZED, "console token required")); }
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let Ok(mut v) = serde_json::from_slice::<Value>(&body) else { return Ok(eresp(StatusCode::BAD_REQUEST, "bad json")) };
        // Same lock as ext persist: a save racing a pair mint/revoke must not
        // interleave read-overlay-write with the registry's own write.
        let _cfg_guard = deps.ext.config_lock();
        // The console round-trips the masked GET /api/config shape; a masked secret coming back
        // means "unchanged", so restore the file's real value instead of persisting the mask
        // (which broke the console/relay tokens on the next restart — review #4).
        let old: Value = serde_yaml::from_str(&std::fs::read_to_string(&deps.cfg_path).unwrap_or_default()).unwrap_or(Value::Null);
        restore_masked_secrets(&mut v, &old);
        // The registry owns its section: a console page that loaded its config before a token was
        // revoked would otherwise PUT the stale list back and resurrect it (review of PR #2).
        // Whatever the payload says, the live extension tokens win; the removed federation
        // sections (remoteAccess/remotes) are stripped, never resurrected.
        overlay_managed_sections(&mut v, deps.ext.extension_cfg());
        let yaml = serde_yaml::to_string(&v).unwrap_or_default();
        if let Err(e) = std::fs::write(&deps.cfg_path, yaml) { return Ok(eresp(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string())); }
        if let Ok(cfg) = serde_json::from_value::<Config>(v.clone()) {
            deps.ext.init(&cfg, deps.cfg_path.clone(), *deps.port.lock(), if cfg.driver_is_extension() { "extension" } else { "browse" });
        }
        // Site/driver changes hot-reload; only listen host/port need restart.
        (deps.reload_sites)();
        return Ok(jresp(StatusCode::OK, json!({ "ok": true, "path": deps.cfg_path })));
    }
    if method == Method::POST && path == "/api/channels/reload" {
        return Ok(jresp(StatusCode::OK, json!({ "channels": [] , "note": "IM channels are not part of the Rust hub yet" })));
    }
    if method == Method::POST && path == "/api/tabs/close" {
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let Ok(v) = serde_json::from_slice::<Value>(&body) else { return Ok(eresp(StatusCode::BAD_REQUEST, "bad json")) };
        // Integral floats accepted; fractions/strings/bools are a caller bug.
        let Some(tab) = crate::util::tab_id_of(v.get("tab")) else { return Ok(eresp(StatusCode::BAD_REQUEST, "tab must be a numeric tab id")) };
        if tab <= 0 || deps.sites.lock().iter().any(|(_, t, _)| t == &tab.to_string()) { return Ok(eresp(StatusCode::BAD_REQUEST, "refusing to close")); }
        // Tab ids repeat across browsers: carry the browser when named.
        let browser = match v.get("browser") {
            None | Some(Value::Null) => None,
            Some(Value::String(b)) if crate::config::valid_browser_id(&b.to_ascii_lowercase()) => Some(b.to_ascii_lowercase()),
            Some(_) => return Ok(eresp(StatusCode::BAD_REQUEST, "browser must be a browser id string")),
        };
        let r = deps.browse.call("tabs", json!({"action":"close","tab":tab,"browser":browser}), 15_000).await;
        return Ok(match r { Ok(_) => jresp(StatusCode::OK, json!({"ok":true})), Err(e) => eresp(StatusCode::BAD_GATEWAY, &e.to_string()) });
    }
    // ---- session API ----
    if method == Method::POST && path.starts_with("/api/session/") {
        let op = path.trim_start_matches("/api/session/").to_string();
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        // The console sends attachments as multipart/form-data (ref=<json>, text=, file=<binary>...);
        // everything else is JSON. Normalise multipart into the JSON shape, landing file parts in temp
        // files the send path uploads from (owned_files: deleted once the send finishes).
        let mut owned_files: Vec<String> = Vec::new();
        let v: Value = if content_type.starts_with("multipart/form-data") {
            match parse_multipart(&content_type, &body) {
                Ok((mut v, files)) => { owned_files = files.clone(); v["files"] = json!(files); v }
                Err(e) => return Ok(eresp(StatusCode::BAD_REQUEST, &e)),
            }
        } else {
            serde_json::from_slice(&body).unwrap_or(Value::Null)
        };
        let r: TaskRef = serde_json::from_value(v.clone()).unwrap_or_default();
        // create addresses a site, not an existing task, so name may be empty.
        if r.site.is_empty() || (r.name.is_empty() && op != "create") { for f in &owned_files { let _ = std::fs::remove_file(f); } return Ok(eresp(StatusCode::BAD_REQUEST, "site and name are required")); }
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
            // The console gives open/read 25 s (issue #17: a read that stacked reload + debugger recovery
            // ran 56 s; the console had already shown 请求超时 and restored the old selection). Answer
            // within 22 s with the reason instead — the adapter's recovery guards make the dropped
            // future safe, the page keeps recovering in the background, the next click succeeds.
            "open" => within_console_budget(deps.sessions.open(&r), &r.site).await.map(|v| serde_json::to_value(v).unwrap_or(Value::Null)),
            "read" => within_console_budget(deps.sessions.read(&r), &r.site).await.map(|v| serde_json::to_value(v).unwrap_or(Value::Null)),
            // (re-added 2026-12-26: dropped by the v0.3.142 edit above — "加载更早" answered 404 since)
            "older" => within_console_budget(deps.sessions.older(&r), &r.site).await,
            "send" => {
                let text = v.get("text").and_then(|t| t.as_str()).unwrap_or("").to_string();
                let files: Vec<String> = v.get("files").and_then(|f| f.as_array()).map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
                deps.hub.bus.log("info", format!("web/web:{}:{} -> {}:{}: {}", r.site, r.name, r.site, r.name, text.chars().take(80).collect::<String>()));
                let out = deps.sessions.send(&r, &text, files).await.map(|_| json!({"ok": true}));
                for f in &owned_files { let _ = std::fs::remove_file(f); }
                out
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
        return Ok(match result { Ok(v) if !v.is_null() => jresp(StatusCode::OK, v), Ok(_) => eresp(StatusCode::NOT_FOUND, "unknown session op"), Err(e) => jresp(StatusCode::BAD_GATEWAY, write_err_body(&e)) });
    }
    if method == Method::POST && path == "/api/ask" {
        let body = match read_body(req).await { Ok(b) => b, Err(()) => return Ok(eresp(StatusCode::PAYLOAD_TOO_LARGE, "request body too large")) };
        let v: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        let r = TaskRef { site: v["site"].as_str().unwrap_or("").into(), name: v["task"].as_str().unwrap_or("").into(), id: v["id"].as_str().map(String::from), url: v["url"].as_str().map(String::from), full: None };
        let text = v["text"].as_str().unwrap_or("");
        let timeout = v["timeoutMs"].as_u64();
        let _ = timeout;
        if r.site.is_empty() || r.name.is_empty() || text.is_empty() { return Ok(eresp(StatusCode::BAD_REQUEST, "site, task, text are required")); }
        return Ok(match deps.sessions.ask(&r.into(), text, vec![], timeout).await {
            Ok(v) => jresp(StatusCode::OK, v),
            // Unknown write outcome is an outcome, not a 400 (P0-5).
            Err(e) if crate::browse::is_write_unknown(&e) => jresp(StatusCode::OK,
                json!({ "outcome": "unknown", "text": "", "error": e.to_string(), "doNotResend": true, "timedOut": false })),
            Err(e) => eresp(StatusCode::BAD_REQUEST, &e.to_string()),
        });
    }
    if method == Method::GET && path == "/api/attachment" {
        let r = TaskRef { site: q.get("site").cloned().unwrap_or_default(), name: q.get("name").cloned().unwrap_or_default(), id: q.get("id").cloned(), url: q.get("url").cloned(), full: None };
        let file = q.get("file").cloned().unwrap_or_default();
        if r.site.is_empty() || r.name.is_empty() || file.is_empty() { return Ok(eresp(StatusCode::BAD_REQUEST, "site, name, file are required")); }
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


// ---- MCP tool dispatch (protocol layer in mcp.rs; everything below reuses the session logic) ----

fn mcp_ref(args: &Value) -> TaskRef {
    TaskRef {
        site: args["site"].as_str().unwrap_or("").into(),
        name: args["task"].as_str().unwrap_or("").into(),
        id: args["id"].as_str().map(String::from),
        url: args["url"].as_str().map(String::from),
        full: Some(true),
    }
}

/// The pending card in transcript JSON, same scope rule as
/// types::pending_card (issue #12 item 6): the LAST card, unselected,
/// with no user message after it (a later user message = cross-round
/// expired). Returns the card message itself. Shared by the MCP
/// decide omitted-messageId lookup and transcript pending marking,
/// so neither can resurrect an expired card ask/decide reject.
fn pending_card_json(msgs: &[Value]) -> Option<&Value> {
    let (idx, m) = msgs.iter().enumerate().rev()
        .find(|(_, m)| m.get("approval").is_some_and(|a| !a.is_null()))?;
    if !m["approval"]["selected"].is_null() { return None; }
    if msgs[idx + 1..].iter().any(|x| x["role"].as_str() == Some("user")) { return None; }
    Some(m)
}

fn mcp_truncate(s: &str, max: usize) -> String {
    if s.chars().count() <= max { s.to_string() } else { format!("{}…", s.chars().take(max).collect::<String>()) }
}

/// Render a transcript (ReadOut JSON) as compact role-prefixed text for an MCP client, plus a structured
/// copy with html/thumbnails stripped (they would swamp a model context and mean nothing to it).
fn mcp_transcript(v: &Value, limit: usize) -> (String, Value) {
    let msgs = v["messages"].as_array().cloned().unwrap_or_default();
    // Pending scope is judged on the WHOLE transcript, not the shown
    // tail: a user message beyond the tail still expires the card.
    let pending_ptr = pending_card_json(&msgs).map(|m| m as *const Value);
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
            let state = if !ap["selected"].is_null() { "selected" }
                else if pending_ptr == Some(*m as *const Value) { "pending" }
                else { "expired" };
            text = format!("{text}\n[{state} {} card messageId={} options: {}]", ap["kind"].as_str().unwrap_or("choice"), ap["messageId"].as_str().unwrap_or(""), opts.join(" | ")).trim().to_string();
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

/// Open/read answer the console within its own budget (25 s) or say why (issue #17). The page-side
/// recovery the adapter started keeps running; its guards reset the flags when this future is dropped.
const CONSOLE_OP_BUDGET_MS: u64 = 22_000;

async fn within_console_budget<T>(fut: impl std::future::Future<Output = anyhow::Result<T>>, site: &str) -> anyhow::Result<T> {
    match tokio::time::timeout(std::time::Duration::from_millis(CONSOLE_OP_BUDGET_MS), fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::anyhow!("[{site}] 页面正在恢复（重新加载/启动中），{CONSOLE_OP_BUDGET_MS} ms 内未完成；页面会在后台继续恢复，请稍候再点一次")),
    }
}

async fn mcp_call(deps: Arc<WebDeps>, id: Value, name: &str, args: &Value) -> Value {
    let site = args["site"].as_str().unwrap_or("").to_string();
    if name == "list_tasks" && !site.is_empty() && !deps.hub.sites().iter().any(|s| s == &site) {
        return crate::mcp::tool_error(id, &format!("unknown site: {site} (call status or list_tasks without site to learn the keys)"));
    }
    let r = mcp_ref(args);
    let outcome: Result<(String, Option<Value>), String> = async {
        match name {
            "ask" => {
                let text = args["text"].as_str().unwrap_or("");
                let v = deps.sessions.ask(&r, text, vec![], args["timeoutMs"].as_u64()).await.map_err(|e| e.to_string())?;
                match v["outcome"].as_str().unwrap_or("") {
                    "done" => Ok((v["text"].as_str().filter(|t| !t.is_empty()).unwrap_or("(empty reply)").to_string(), Some(v))),
                    "awaiting" => Ok((format!("The agent stopped on a {} card and is waiting for a decision. Options: {}. Partial text:\n{}\nPresent the options to the user; after they choose, call decide with messageId={}.",
                        v["awaiting"].as_str().unwrap_or("choice"),
                        v["options"].as_array().map(|a| a.iter().filter_map(|o| o.as_str()).collect::<Vec<_>>().join(" | ")).unwrap_or_default(),
                        v["text"].as_str().unwrap_or(""), v["messageId"].as_str().unwrap_or("")), Some(v))),
                    "timeout" => Ok(("Timed out waiting for the reply. The message WAS sent — do not resend; use read_transcript later.".to_string(), Some(v))),
                    "unknown" => Ok((format!("Send outcome UNKNOWN: the message may already have been sent — do NOT resend. Check read_transcript first. Detail: {}", v["error"].as_str().unwrap_or("")), Some(v))),
                    _ => Err(v["error"].as_str().map(String::from).unwrap_or_else(|| format!("ask failed: {v}"))),
                }
            }
            "send" => {
                let text = args["text"].as_str().unwrap_or("");
                match deps.sessions.send(&r, text, vec![]).await {
                    Ok(()) => Ok((format!("Sent to {}:{} (not waiting for a reply).", site, r.name), Some(json!({ "outcome": "accepted" })))),
                    // Unknown is a result, not a tool error (P0-5): an
                    // isError invites an automatic resend/duplicate.
                    Err(e) if crate::browse::is_write_unknown(&e) => Ok((
                        format!("Send outcome UNKNOWN: the message may already have been sent to {}:{} — do NOT resend. Check read_transcript first. Detail: {e}", site, r.name),
                        Some(json!({ "outcome": "unknown", "error": e.to_string(), "doNotResend": true })))),
                    Err(e) => Err(e.to_string()),
                }
            }
            "list_tasks" => {
                let refresh = args["refresh"].as_bool().unwrap_or(false);
                let lists: Value = if site.is_empty() {
                    serde_json::to_value(deps.sessions.task_lists(refresh).await).unwrap_or(Value::Null)
                } else {
                    // Unknown local site already rejected in mcp_call before dispatch.
                    json!({ site.clone(): serde_json::to_value(deps.sessions.task_list(&site, refresh).await).unwrap_or(Value::Null) })
                };
                let mut lines = Vec::new();
                let mut sites_seen = 0usize;
                if let Some(m) = lists.as_object() {
                    for (s, entry) in m {
                        sites_seen += 1;
                        if let Some(e) = entry["error"].as_str() { lines.push(format!("{s}: ERROR {e}")); continue; }
                        for t in entry["tasks"].as_array().cloned().unwrap_or_default() {
                            lines.push(format!("{s} · {} [{}]{}", t["name"].as_str().unwrap_or(""), t["kind"].as_str().unwrap_or(""),
                                t["url"].as_str().map(|u| format!(" {u}")).unwrap_or_default()));
                        }
                    }
                }
                // Every site failed to list: that is a tool failure (isError=true), not an empty success —
                // a model reading `isError:false` took "ERROR ..." lines for a listing (2026-12-25 night).
                let all_failed = sites_seen > 0 && lines.len() == sites_seen && lines.iter().all(|l| l.contains(": ERROR "));
                if all_failed { return Err(format!("no site could list its tasks:\n{}", lines.join("\n"))); }
                Ok((if lines.is_empty() { "(no tasks)".to_string() } else { lines.join("\n") }, Some(lists)))
            }
            "read_transcript" => {
                let limit = args["limit"].as_u64().unwrap_or(12).clamp(1, 60) as usize;
                let v = serde_json::to_value(deps.sessions.open(&r).await.map_err(|e| e.to_string())?).unwrap_or(Value::Null);
                let (text, structured) = mcp_transcript(&v, limit);
                Ok((text, Some(structured)))
            }
            "status" => {
                let s = status(deps.clone()).await;
                let subset = json!({
                    "activity": s["activity"], "authRequired": s["authRequired"], "lastPing": s["lastPing"],
                    "heartbeatSeconds": s["heartbeatSeconds"], "current": s["current"],
                    "currentStale": s["currentStale"], "currentAgeMs": s["currentAgeMs"],
                    "activityStale": s["activityStale"], "activityAgeMs": s["activityAgeMs"], "caps": s["caps"],
                    "sites": s["sites"], "relay": s["relay"], "uptimeSec": s["uptimeSec"],
                });
                let mut lines = Vec::new();
                if let Some(m) = subset["activity"].as_object() {
                    for (site_key, a) in m {
                        let state = if subset["authRequired"][site_key].as_bool() == Some(true) { "needs re-login".to_string() }
                            else if let Some(b) = a["blocked"].as_str().filter(|b| !b.is_empty()) { format!("blocked: {b}") }
                            else if let Some(w) = a["awaiting"].as_str() { format!("awaiting {w}") }
                            else if a["busy"].as_bool() == Some(true) { format!("busy: {}", a["text"].as_str().unwrap_or("")) }
                            // known=false: the page did not answer (stale/breaker) — never dress that up as idle.
                            else if a["known"].as_bool() == Some(false) || subset["activityStale"][site_key].as_bool() == Some(true) { "unknown (page not answering)".to_string() }
                            else { "idle".to_string() };
                        let cur = subset["current"][site_key]["name"].as_str().unwrap_or("-");
                        lines.push(format!("{site_key}: {state} · current: {cur} · lastPing: {}", subset["lastPing"][site_key]));
                    }
                }
                Ok((if lines.is_empty() { "(no sites)".to_string() } else { lines.join("\n") }, Some(subset)))
            }
            "create_task" => {
                let first = args["name"].as_str().filter(|s| !s.is_empty()).or_else(|| args["text"].as_str()).unwrap_or("");
                match deps.sessions.create(&site, first).await {
                    Ok(task) => {
                        let v = serde_json::to_value(task).unwrap_or(Value::Null);
                        Ok((format!("Created on {site}: {} [{}]{}", v["name"].as_str().unwrap_or(""), v["kind"].as_str().unwrap_or(""),
                            v["url"].as_str().map(|u| format!(" {u}")).unwrap_or_default()), Some(v)))
                    }
                    Err(e) if crate::browse::is_write_unknown(&e) => Ok((
                        format!("Create outcome UNKNOWN on {site}: it may already have been created — do NOT retry create. Check list_tasks first. Detail: {e}"),
                        Some(json!({ "outcome": "unknown", "error": e.to_string(), "doNotResend": true })))),
                    Err(e) => Err(e.to_string()),
                }
            }
            "decide" => {
                let option = args["option"].as_str().unwrap_or("");
                let mut mid = args["messageId"].as_str().unwrap_or("").to_string();
                if mid.is_empty() {
                    // Locate the pending card from the transcript (the console always passes messageId;
                    // an MCP caller may only have the option text).
                    let v = serde_json::to_value(deps.sessions.open(&r).await.map_err(|e| e.to_string())?).unwrap_or(Value::Null);
                    let msgs = v["messages"].as_array().cloned().unwrap_or_default();
                    // Same pending scope as ask/decide (pending_card_json):
                    // last card, unselected, no user message after it.
                    // A cross-round expired card is never located here;
                    // option validity is validate_decide's job downstream.
                    if let Some(m) = pending_card_json(&msgs) {
                        mid = m["approval"]["messageId"].as_str().unwrap_or("").to_string();
                    }
                }
                if mid.is_empty() {
                    Err(format!("no pending choice/approval card found in {}:{}", site, r.name))
                } else {
                match deps.sessions.decide(&r, &mid, option).await {
                    Ok(()) => Ok((format!("Decided \"{option}\" in {}:{}. Poll read_transcript/status for the follow-up.", site, r.name), Some(json!({ "outcome": "accepted" })))),
                    Err(e) if crate::browse::is_write_unknown(&e) => Ok((
                        format!("Decide outcome UNKNOWN in {}:{}: the option may already have been sent — do NOT decide again. Check read_transcript first. Detail: {e}", site, r.name),
                        Some(json!({ "outcome": "unknown", "error": e.to_string(), "doNotResend": true })))),
                    Err(e) => Err(e.to_string()),
                }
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
        // Extension pairing tokens: extension.tokens[].key.
        "key"];
    if KEYS.contains(&k) { return true; }
    let l = k.to_ascii_lowercase();
    l.contains("secret") || l.contains("password") || l.ends_with("token") || l.ends_with("apikey")
}

fn mask_secrets(v: &mut Value) {
    fn walk(v: &mut Value) {
        match v {
            Value::Object(m) => { for (k, x) in m.iter_mut() { if is_secret_key(k) { if let Some(s) = x.as_str() { if !s.is_empty() { let tail: String = s.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect(); *x = Value::String(format!("********{tail}")); } } } else { walk(x) } } }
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
/// Replace the section the registry owns (`extension`) with the live list, dropping it when
/// empty, and strip the removed federation sections (`remoteAccess`, `remotes`) outright.
/// Tokens are only ever minted or revoked through their own APIs, so a config PUT carrying an
/// older list must never decide what the file says (PR #2 review: that resurrected revoked
/// keys; the same path would resurrect revoked extension tokens — or dead remote keys).
/// Dead config keys never round-trip through GET/PUT: removed federation
/// sections and `web.releaseRepo` (self-update fixed to upstream) are
/// stripped, so the console's next save cleans them out of the file.
fn strip_dead_config_keys(v: &mut Value) {
    let Some(map) = v.as_object_mut() else { return };
    map.remove("remoteAccess");
    map.remove("remotes");
    if let Some(web) = map.get_mut("web").and_then(|w| w.as_object_mut()) { web.remove("releaseRepo"); }
}

fn overlay_managed_sections(v: &mut Value, ext_cfg: crate::config::ExtensionCfg) {
    strip_dead_config_keys(v);
    let Some(map) = v.as_object_mut() else { return };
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
            // Match entries by identity (extension token id) when present, so a reordered
            // list cannot restore one token's key into another's slot; else by index.
            for (i, x) in na.iter_mut().enumerate() {
                let ident = |v: &Value| v.get("id").and_then(|v| v.as_str()).map(String::from);
                let matched = ident(x).and_then(|id| oa.iter().find(|o| ident(o).as_deref() == Some(id.as_str())));
                if let Some(o) = matched.or_else(|| oa.get(i)) { restore_masked_secrets(x, o); }
                else { restore_masked_secrets(x, &Value::Null); }
            }
        }
        _ => {}
    }
}

async fn status(deps: Arc<WebDeps>) -> Value {
    // The three legs are independent (relay state / current tasks / activity); run them concurrently
    // instead of serially. Per-tab relay calls still serialize inside browse, so this mainly overlaps
    // relay status with page evals and sites with each other.
    // Value+meta under one cache lock per kind (issue #13 E):
    // a refresh landing between separate reads marked old values fresh.
    let (relay, (current, current_meta), (activities, activity_meta)) = tokio::join!(
        deps.browse.status(), deps.sessions.current_with_meta(), deps.sessions.activities_with_meta());
    let stale_of = |m: &HashMap<String, (bool, Option<u64>)>| -> Value {
        m.iter().map(|(k, (stale, _))| (k.clone(), json!(stale))).collect::<serde_json::Map<String, Value>>().into()
    };
    let age_of = |m: &HashMap<String, (bool, Option<u64>)>| -> Value {
        m.iter().map(|(k, (_, age))| (k.clone(), json!(age))).collect::<serde_json::Map<String, Value>>().into()
    };
    let activity: Value = serde_json::to_value(&activities).unwrap_or_else(|_| json!({}));
    let blocked: Value = activities.iter().map(|(k, v)| (k.clone(), json!(v.blocked.clone().unwrap_or_default()))).collect::<serde_json::Map<String, Value>>().into();
    // Serialize Caps whole: hand-picking fields dropped upload/download
    // (issue #12 review), so the console's `caps.upload === false`
    // checks saw undefined and every attachment entry stayed enabled.
    let caps: Value = deps.hub.sites().iter().map(|s| { let c = deps.hub.adapter(s).map(|a| a.caps()).unwrap_or_default(); (s.clone(), serde_json::to_value(c).unwrap_or(Value::Null)) }).collect::<serde_json::Map<String, Value>>().into();
    let sites: Vec<Value> = deps.sites.lock().iter().map(|(s, t, b)| json!({"site": s, "tab": t, "browser": b})).collect();
    let current: Value = serde_json::to_value(&current).unwrap_or_else(|_| json!({}));
    let auth_required: Value = serde_json::to_value(deps.hub.auth_required()).unwrap_or_else(|_| json!({}));
    let last_ping: Value = serde_json::to_value(deps.hub.last_ping()).unwrap_or_else(|_| json!({}));
    let tabs = relay.get("tabList").cloned().filter(|t| t.is_array())
        .or_else(|| relay.get("tabs").cloned().filter(|t| t.is_array()))
        .unwrap_or_else(|| json!([]));
    json!({
        "uptimeSec": deps.started_at.elapsed().as_secs(),
        "version": deps.updater.snapshot(),
        "relay": relay,
        "channels": [],
        "tabs": tabs,
        "bindings": [],
        "seenChats": [],
        "defaultTask": {"site": "hark", "name": "Main chat"},
        "tracker": {"pollMs": deps.hub.tracker.poll_ms, "quietPolls": deps.hub.tracker.quiet_polls, "timeoutMs": deps.hub.tracker.timeout_ms},
        "current": current,
        "currentStale": stale_of(&current_meta),
        "currentAgeMs": age_of(&current_meta),
        "activity": activity,
        "activityStale": stale_of(&activity_meta),
        "activityAgeMs": age_of(&activity_meta),
        "authRequired": auth_required,
        "lastPing": last_ping,
        "heartbeatSeconds": deps.cfg.heartbeat_seconds(),
        "blocked": blocked,
        "caps": caps,
        "sites": sites,
        "configPath": deps.cfg_path,
        "mcpInFlight": mcp_in_flight(),
        "notify": null,
        "counts": {"logs": deps.hub.bus.logs.lock().len(), "traces": deps.hub.bus.traces.lock().len(), "inbound": deps.hub.bus.inbounds.lock().len(), "replies": deps.hub.bus.replies.lock().len()},
    })
}

fn sse(deps: Arc<WebDeps>) -> Response<Boxed> {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<hyper::body::Frame<Bytes>, Infallible>>(64);
    let mut sub = deps.hub.bus.subscribe();
    tokio::spawn(async move {
        let frame = |event: &str, data: &Value| -> Result<hyper::body::Frame<Bytes>, Infallible> { Ok(hyper::body::Frame::data(Bytes::from(format!("event: {event}\ndata: {data}\n\n")))) };
        // Replay the recent tail, then mark live: the console raises notices only for events after "live".
        let tail = |b: &Mutex<Vec<Value>>, n: usize| -> Vec<Value> { b.lock().iter().rev().take(n).rev().cloned().collect() };
        let (logs, traces, inbounds, replies) = (tail(&deps.hub.bus.logs, 100), tail(&deps.hub.bus.traces, 100), tail(&deps.hub.bus.inbounds, 50), tail(&deps.hub.bus.replies, 50));
        for e in logs { if tx.send(frame("log", &e)).await.is_err() { return; } }
        for e in traces { if tx.send(frame("trace", &e)).await.is_err() { return; } }
        for e in inbounds { if tx.send(frame("inbound", &e)).await.is_err() { return; } }
        for e in replies { if tx.send(frame("reply", &e)).await.is_err() { return; } }
        if tx.send(Ok(hyper::body::Frame::data(Bytes::from_static(b"event: live\ndata: {}\n\n")))).await.is_err() { return; }
        let mut ping = tokio::time::interval(std::time::Duration::from_secs(20));
        loop {
            tokio::select! {
                Ok((kind, e)) = sub.recv() => {
                    // Page events are consumed ONCE by the hub itself
                    // (Sessions' bus consumer invalidates that site's
                    // snapshot, issue #13 item 4); SSE clients only
                    // forward them, so cache state no longer depends
                    // on a console being connected.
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
mod tests {
    use super::*;
    #[test]
    fn write_err_body_structures_unknown_only() {
        let unknown = anyhow::anyhow!(crate::browse::WriteError::unknown("send timed out"));
        let body = write_err_body(&unknown);
        assert_eq!(body["outcome"], "unknown");
        assert_eq!(body["doNotResend"], true);
        assert_eq!(body["ok"], false);
        let rejected = anyhow::anyhow!("unauthorized");
        let body = write_err_body(&rejected);
        assert_eq!(body, json!({ "error": "unauthorized" }), "rejected keeps plain shape");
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
    fn mask_secrets_multibyte_tail_does_not_panic() {
        let mut v = json!({"web": {"token": "秘密秘密秘密"}});
        mask_secrets(&mut v);
        assert_eq!(v["web"]["token"], "********秘密秘密");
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
    fn console_token_gate() {
        // The console token is the only credential: header or ?token= (SSE), nothing else.
        assert!(console_token_ok("console-tok", "console-tok", ""));
        assert!(console_token_ok("console-tok", "", &format!("{}=console-tok", "token")));
        assert!(!console_token_ok("console-tok", "some-other-key", ""));
        assert!(!console_token_ok("console-tok", "", &format!("{}=some-other-key", "token")));
        assert!(!console_token_ok("console-tok", "", ""));
        // Empty credentials never authenticate, in header or query; an empty configured
        // token authenticates nobody.
        assert!(!console_token_ok("tok", "", &format!("{}=", "token")));
        assert!(!console_token_ok("", "", &format!("{}=", "token")));
        assert!(!console_token_ok("", "", ""));
        assert_eq!(query_token(&format!("{}=abc&x=1", "token")).as_deref(), Some("abc"));
    }

    #[test]
    fn config_put_cannot_resurrect_revoked_tokens_or_dead_sections() {
        // A console page loaded before token t2 was revoked PUTs its stale copy back, and an
        // old config still carries the removed federation sections.
        let mut incoming = json!({
            "tabs": { "muse": "muse" },
            "web": { "host": "0.0.0.0", "port": 3220, "releaseRepo": "iiwu/agent-browse-bridge" },
            "remoteAccess": {"keys": [
                {"id": "k1", "label": "b", "key": "aaaa1111bbbb2222", "createdAt": 1}]},
            "remotes": [{"node": "n1", "name": "c", "addr": "192.168.1.5:3220", "key": "eeee5555ffff6666", "addedAt": 3}],
            "extension": {"tokens": [
                {"id": "t1", "label": "live", "key": "aaaa1111bbbb2222", "createdAt": 1, "browser": "vivaldi-dell"},
                {"id": "t2", "label": "revoked", "key": "cccc3333dddd4444", "createdAt": 2}]}
        });
        let live_ext = crate::config::ExtensionCfg {
            tokens: vec![crate::config::ExtTokenCfg { id: "t1".into(), label: "live".into(), key: "aaaa1111bbbb2222".into(), created_at: 1, browser: Some("vivaldi-dell".into()), prev_browser: None }],
            auto_tabs: vec!["muse@vivaldi-dell".into()], auto_driver: true, local_browsers: vec![] };
        overlay_managed_sections(&mut incoming, live_ext);
        assert!(incoming.get("remoteAccess").is_none(), "removed section stripped, not resurrected");
        assert!(incoming.get("remotes").is_none(), "removed section stripped, not resurrected");
        assert!(incoming["web"].get("releaseRepo").is_none(), "fork self-update repo stripped; update is fixed upstream");
        assert_eq!(incoming["web"]["port"], json!(3220), "live web fields survive dead-key stripping");
        let tokens = incoming["extension"]["tokens"].as_array().unwrap();
        assert_eq!(tokens.len(), 1); assert_eq!(tokens[0]["id"], "t1"); assert_eq!(tokens[0]["browser"], "vivaldi-dell");
        assert_eq!(incoming["extension"]["autoTabs"], json!(["muse@vivaldi-dell"]), "auto-provision provenance survives a config save");
        assert_eq!(incoming["extension"]["autoDriver"], true);
        assert_eq!(incoming["tabs"]["muse"], "muse", "the user's own edits survive");
        // Nothing live at all: every managed/dead section is dropped, whatever the payload carried.
        let mut fresh = json!({ "remoteAccess": {"keys": [{"id": "k9", "label": "x", "key": "zzzz"}]},
                                "remotes": [{"node": "n9"}], "extension": {"tokens": []} });
        overlay_managed_sections(&mut fresh, crate::config::ExtensionCfg::default());
        assert!(fresh.get("remoteAccess").is_none() && fresh.get("remotes").is_none() && fresh.get("extension").is_none());
    }

    #[test]
    fn masked_token_keys_in_arrays_round_trip_by_identity() {
        let old = json!({
            "extension": {"tokens": [
                {"id": "t1", "label": "vivaldi-dell", "key": "aaaa1111bbbb2222", "createdAt": 1},
                {"id": "t2", "label": "edge-c", "key": "cccc3333dddd4444", "createdAt": 2}]},
        });
        let mut shown = old.clone();
        mask_secrets(&mut shown);
        for path in ["/extension/tokens/0/key", "/extension/tokens/1/key"] {
            let v = shown.pointer(path).and_then(|x| x.as_str()).unwrap();
            assert!(is_masked(v), "{path} masked: {v}");
        }
        // Reordered tokens array: identity matching restores each key to its own slot.
        let mut incoming = shown.clone();
        incoming["extension"]["tokens"].as_array_mut().unwrap().reverse();
        restore_masked_secrets(&mut incoming, &old);
        assert_eq!(incoming["extension"]["tokens"][0]["key"], json!("cccc3333dddd4444"));
        assert_eq!(incoming["extension"]["tokens"][1]["key"], json!("aaaa1111bbbb2222"));
        // A masked key with no original (section absent in file) is dropped, never persisted.
        let mut incoming2 = json!({"extension": {"tokens": [{"id": "tx", "label": "x", "key": "********9999"}]}});
        restore_masked_secrets(&mut incoming2, &json!({}));
        assert!(incoming2["extension"]["tokens"][0].get("key").is_none());
        assert!(is_secret_key("key"));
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

    // Issue #12 review: /api/status must carry the WHOLE Caps
    // (upload/download included) over real HTTP, and muse create
    // must error explicitly without sending anything.
    struct CapsFake { site: String, caps: crate::adapter::Caps }
    #[async_trait::async_trait]
    impl crate::adapter::SiteAdapter for CapsFake {
        fn site(&self) -> &crate::types::SiteId { &self.site }
        fn tab_id(&self) -> &str { "fake" }
        async fn ensure_ready(&self) -> anyhow::Result<()> { Ok(()) }
        async fn activity(&self) -> anyhow::Result<crate::types::Activity> { Ok(Default::default()) }
        async fn recover(&self) -> anyhow::Result<()> { Ok(()) }
        async fn current_task(&self) -> anyhow::Result<Option<crate::types::Task>> { Ok(None) }
        async fn list_tasks(&self) -> anyhow::Result<Vec<crate::types::Task>> { Ok(vec![]) }
        async fn open_task(&self, _t: &crate::types::Task) -> anyhow::Result<()> { Ok(()) }
        async fn send(&self, _t: &str) -> anyhow::Result<Option<String>> { Ok(None) }
        async fn read_state(&self, _u: &str, _b: Option<&crate::types::AskBoundary>, _s: Option<&str>)
            -> anyhow::Result<crate::types::PageState> { Ok(Default::default()) }
        async fn signature(&self) -> anyhow::Result<String> { Ok(String::new()) }
        async fn read_transcript(&self) -> anyhow::Result<crate::types::Transcript> { Ok(Default::default()) }
        async fn load_older(&self) -> anyhow::Result<bool> { Ok(false) }
        async fn shows_task(&self, _t: &crate::types::Task) -> anyhow::Result<bool> { Ok(false) }
        async fn download_attachment(&self, _t: &crate::types::Task, _n: &str)
            -> anyhow::Result<crate::types::DownloadedFile> { anyhow::bail!("n/a") }
        async fn upload_files(&self, _t: &crate::types::Task, _p: &[String]) -> anyhow::Result<()> { Ok(()) }
        async fn decide(&self, _t: &crate::types::Task, _m: &str, _o: &str) -> anyhow::Result<String> { anyhow::bail!("n/a") }
        async fn last_messages(&self, _n: usize) -> anyhow::Result<Vec<String>> { Ok(vec![]) }
        fn caps(&self) -> crate::adapter::Caps { self.caps }
    }

    #[test]
    fn pending_card_json_cross_round_scope() {
        let card = |id: &str, selected: Value| json!({ "id": id, "role": "assistant", "text": "选哪个？",
            "approval": { "kind": "choice", "messageId": id, "summary": "选哪个？",
                "options": ["方案 A", "方案 B"], "selected": selected,
                "yesOption": "方案 A", "noOption": "方案 B" } });
        let user = |id: &str| json!({ "id": id, "role": "user", "text": "q" });
        let asst = |id: &str| json!({ "id": id, "role": "assistant", "text": "answer" });
        // Old unselected -> new user question -> assistant answer: expired.
        let crossed = vec![user("u1"), card("old", Value::Null), user("u2"), asst("a2")];
        assert!(pending_card_json(&crossed).is_none(), "cross-round card not located");
        // Current-round card located; transcript marks old expired, new pending.
        let mut current = crossed.clone();
        current.push(card("cur", Value::Null));
        assert_eq!(pending_card_json(&current).unwrap()["approval"]["messageId"], "cur");
        let (text, _) = mcp_transcript(&json!({ "messages": current, "task": {"name": "T"},
            "url": "", "showing": true, "activity": {} }), 12);
        assert!(text.contains("[expired choice card messageId=old"), "{text}");
        assert!(text.contains("[pending choice card messageId=cur"), "{text}");
        // Selected last card: nothing pending.
        let selected = vec![card("early", Value::Null), card("late", json!("方案 A"))];
        assert!(pending_card_json(&selected).is_none());
    }

    /// Regression (2026-12-26): the v0.3.142 budget edit dropped the `older` arm from the session-op
    /// dispatch, so the console's 加载更早 answered 404 "unknown session op" for ten versions.
    #[tokio::test]
    async fn session_ops_route_table_covers_older_open_read() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let bus = Arc::new(crate::hub::Bus::default());
        let mut adapters: HashMap<String, Arc<dyn crate::adapter::SiteAdapter>> = HashMap::new();
        adapters.insert("muse".into(), Arc::new(CapsFake { site: "muse".into(), caps: crate::adapter::Caps::default() }));
        let hub = Hub::new(adapters, crate::types::TrackerOptions::default(), bus.clone());
        let sessions = Sessions::with_prevent_sleep(hub.clone(), false);
        let browse = Arc::new(crate::browse::Browse::new("http://127.0.0.1:1".into(), String::new(), None, false, Arc::new(|_| {})));
        let ext = ext::ExtRegistry::new(Arc::new(|_| {}), Some(bus));
        *browse.ext.lock() = Some(ext.clone());
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let deps = Arc::new(WebDeps {
            cfg: Config::default(), cfg_path: PathBuf::from("config.yaml"), token: "test-token".into(),
            hub, sessions, browse, started_at: std::time::Instant::now(),
            public_dir: PathBuf::from("public"),
            sites: Arc::new(Mutex::new(vec![("muse".into(), "muse".into(), None)])),
            reload_sites: Arc::new(|| {}), updater: crate::update::Updater::new(), ext,
            port: Arc::new(Mutex::new(port)),
        });
        tokio::spawn(serve(deps, format!("127.0.0.1:{port}").parse().unwrap(), Arc::new(|_| {})));
        let http = |req: String| async move {
            for _ in 0..50 {
                if let Ok(mut c) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
                    c.write_all(req.as_bytes()).await.unwrap();
                    let mut out = String::new();
                    tokio::time::timeout(std::time::Duration::from_secs(5), c.read_to_string(&mut out)).await.expect("http response").unwrap();
                    return out;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            panic!("hub did not start on {port}");
        };
        for op in ["older", "open", "read"] {
            let body = format!("{{\"site\":\"muse\",\"name\":\"Main chat\"}}");
            let resp = http(format!("POST /api/session/{op} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer test-token\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())).await;
            let status = resp.lines().next().unwrap_or("");
            assert!(!status.contains(" 404"), "{op} must be routed (404 = dropped from the dispatch table): {status}");
            assert!(!resp.contains("unknown session op"), "{op}: {resp}");
        }
        let body = "{\"site\":\"muse\",\"name\":\"Main chat\"}";
        let resp = http(format!("POST /api/session/bogus HTTP/1.1\r\nhost: x\r\nauthorization: Bearer test-token\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len())).await;
        assert!(resp.contains("unknown session op"), "genuinely unknown ops still say so: {resp}");
    }

    async fn status_http_carries_full_caps_and_muse_create_errors() {
        use crate::adapter::Caps;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let bus = Arc::new(crate::hub::Bus::default());
        let mut adapters: HashMap<String, Arc<dyn crate::adapter::SiteAdapter>> = HashMap::new();
        adapters.insert("muse".into(), Arc::new(CapsFake { site: "muse".into(),
            caps: Caps { del: true, ..Caps::default() } }));
        adapters.insert("hark".into(), Arc::new(CapsFake { site: "hark".into(),
            caps: Caps { create: true, rename: true, archive: true, del: true, upload: true, download: true, ..Caps::default() } }));
        let hub = Hub::new(adapters, crate::types::TrackerOptions::default(), bus.clone());
        let sessions = Sessions::with_prevent_sleep(hub.clone(), false);
        let browse = Arc::new(crate::browse::Browse::new("http://127.0.0.1:1".into(), String::new(), None, false, Arc::new(|_| {})));
        let ext = ext::ExtRegistry::new(Arc::new(|_| {}), Some(bus));
        *browse.ext.lock() = Some(ext.clone());
        let port = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let deps = Arc::new(WebDeps {
            cfg: Config::default(), cfg_path: PathBuf::from("config.yaml"), token: "test-token".into(),
            hub, sessions, browse, started_at: std::time::Instant::now(),
            public_dir: PathBuf::from("public"),
            sites: Arc::new(Mutex::new(vec![("muse".into(), "muse".into(), None), ("hark".into(), "hark".into(), None)])),
            reload_sites: Arc::new(|| {}), updater: crate::update::Updater::new(), ext,
            port: Arc::new(Mutex::new(port)),
        });
        tokio::spawn(serve(deps, format!("127.0.0.1:{port}").parse().unwrap(), Arc::new(|_| {})));
        let http = |req: String| async move {
            for _ in 0..50 {
                if let Ok(mut c) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await {
                    c.write_all(req.as_bytes()).await.unwrap();
                    let mut out = String::new();
                    tokio::time::timeout(std::time::Duration::from_secs(5), c.read_to_string(&mut out))
                        .await.expect("http response").unwrap();
                    return out;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            panic!("hub did not start on {port}");
        };
        let resp = http(format!("GET /api/status HTTP/1.1\r\nhost: x\r\nauthorization: Bearer test-token\r\nconnection: close\r\n\r\n")).await;
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        let body: Value = serde_json::from_str(resp.split("\r\n\r\n").nth(1).unwrap()).unwrap();
        assert_eq!(body["caps"]["muse"], json!({"create": true, "stop": true, "rename": true,
            "archive": true, "unarchive": false, "del": true, "upload": true, "download": true}), "{body}");
        assert_eq!(body["caps"]["hark"], json!({"create": true, "stop": false, "rename": true,
            "archive": true, "unarchive": false, "del": true, "upload": true, "download": true}), "{body}");
        // SWR staleness fields per site (issue #13 items 1/2).
        for field in ["currentStale", "currentAgeMs", "activityStale", "activityAgeMs"] {
            assert!(body[field].get("muse").is_some() && body[field].get("hark").is_some(),
                "{field} per site: {body}");
        }
        assert_eq!(body["currentStale"]["muse"], json!(false), "just probed cold: fresh: {body}");
        // muse create over HTTP: explicit error, nothing sent/created.
        let payload = json!({"site": "muse", "name": "new chat please"}).to_string();
        let resp = http(format!("POST /api/session/create HTTP/1.1\r\nhost: x\r\nauthorization: Bearer test-token\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}", payload.len())).await;
        assert!(resp.starts_with("HTTP/1.1 502"), "{resp}");
        assert!(resp.contains("已关闭") && resp.contains("Main"), "{resp}");
    }
}
