//! Dedicated-extension driver, hub side — `docs/ext-protocol.md` v1 (issue #4).
//!
//! The MV3 extension in `extension/` opens one loopback WebSocket per browser to `/api/ext` (same port and
//! console as everything else; no new listener — the upgrade request is checked for the extension's Origin and
//! the first frame carries the extension token). From then on the hub sends requests (`h-<n>` ids) and the
//! extension answers plus sends events (`tabs`, `tab`, `page`, `attach`, `pong`).
//!
//! This module owns the token store (config `extension.tokens`, same shape as directed-access keys), the
//! connection registry (one per browserId; a same-token reconnect supersedes the old socket with close 4001,
//! a different token for the same browserId is refused as `duplicate_browser`), claim allocation per
//! (browser, site) from every `tabs` event, and request/response correlation with hub-side deadlines.
//! `browse::Browse` routes the adapters' relay-shaped calls here when `driver: extension`; the adapters
//! themselves do not change.
//!
//! Two shapes of status: [`ExtRegistry::console_json`] carries the pairing tokens (links included) and is served
//! only on the console-token route `GET /api/ext`; [`ExtRegistry::status_json`] is what `/api/status` exposes —
//! reachable with a directed remote key — and therefore never carries a token.
use crate::browse::BrowseError;
use crate::config::{Config, ExtTokenCfg};
use crate::federate::{ct_eq, rand_hex};
use crate::hub::Bus;
use crate::types;
use anyhow::{anyhow, Result};
use futures::{SinkExt, StreamExt};
use hyper::header::HeaderMap;
use hyper::{Request, Response, StatusCode};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;

pub const PROTO_VERSION: u64 = 1;
pub const PING_INTERVAL_MS: u64 = 20_000;
/// One deadline for the whole handshake (upgrade + first frame), protocol §2.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Close codes on top of the protocol's 4001 (superseded): 4003 token refused/revoked, 4004 proto_mismatch,
/// 4005 duplicate_browser, 4000 liveness timeout.
pub const CLOSE_SUPERSEDED: u16 = 4001;
pub const CLOSE_UNAUTHORIZED: u16 = 4003;
pub const CLOSE_PROTO_MISMATCH: u16 = 4004;
pub const CLOSE_DUPLICATE: u16 = 4005;
pub const CLOSE_PING_TIMEOUT: u16 = 4000;
/// Extension id derived from the fixed `key` in `extension/manifest.json` (sha256 of the DER public key,
/// first 32 hex nibbles mapped 0-9a-f -> a-p). The upgrade request's Origin must be exactly this.
pub const EXPECTED_EXT_ID: &str = "oioobjpeceegppmpkkbgbhipgfhcaiip";
/// hub -> extension frames carry only expressions/text (1 MiB); the other way carries transcript html (16 MiB).
/// An oversized frame is dropped with a log, never a disconnect (§1): the socket-level cap is therefore far
/// above 16 MiB so tungstenite does not tear the connection down before `on_frame` gets to discard.
pub const MAX_TO_EXT_BYTES: usize = 1024 * 1024;
pub const MAX_FROM_EXT_BYTES: usize = 16 * 1024 * 1024;
pub const SOCKET_CAP_BYTES: usize = 64 * 1024 * 1024;
/// Extension-side execution caps (protocol §4). The hub's own deadline is the caller's, clamped to these.
pub fn ext_cap_ms(method: &str) -> u64 {
    match method {
        "eval" | "upload" => 120_000,
        "snapshot" | "click" | "fill" => 60_000,
        "press" | "navigate" | "reload" => 30_000,
        "open" => 15_000,
        "prune" => 10_000,
        _ => 5_000,
    }
}
fn family_host(family: &str) -> Option<&'static str> {
    match family { "muse" => Some("muse.ai"), "hark" => Some("hark.com"), _ => None }
}
fn family_home(family: &str) -> Option<&'static str> {
    match family { "muse" => Some("https://muse.ai/"), "hark" => Some("https://hark.com/chat"), _ => None }
}
fn host_in_url(url: &str, host: &str) -> bool {
    (url.starts_with("https://") || url.starts_with("http://")) && url.split('/').nth(2) == Some(host)
}
fn now_ms() -> i64 { chrono::Local::now().timestamp_millis() }
/// Free text from the extension that ends up in a log line: bounded and single-line.
fn sanitize_for_log(s: &str, max: usize) -> String {
    s.chars().filter(|c| !c.is_control()).take(max).collect()
}

/// A failed extension method (protocol §9). `sent` says whether the request reached a live socket: after
/// that, a failure means the result is unknown and the call must not be repeated (§7).
#[derive(Clone, Debug)]
pub struct ExtError {
    pub code: String,
    pub message: String,
    pub sent: bool,
}
impl ExtError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), message: message.into().chars().take(500).collect(), sent: false }
    }
    /// Hub-generated: no connection for that browser, the request was never written.
    pub fn not_connected(browser: &str) -> Self {
        Self::new("not_connected", format!("专用扩展未连接（浏览器 {browser}）：请在浏览器里加载扩展并用控制台的配对链接配对"))
    }
    /// Hub-generated: the socket went away after the request was written (supersede, revoke, liveness).
    pub fn disconnected(browser: &str) -> Self {
        let mut e = Self::new("disconnected", format!("专用扩展连接已断开（浏览器 {browser}），请求结果未知"));
        e.sent = true;
        e
    }
    /// `timeout` is tab_hung; so is `internal` whose message says the renderer or frame died (§9 mapping
    /// column). `not_connected` is relay_down (the adapters wait for the driver to come back).
    pub fn to_browse(&self, tool: &str) -> BrowseError {
        let m = self.message.to_ascii_lowercase();
        let tab_hung = self.code == "timeout"
            || (self.code == "internal" && (m.contains("target closed") || m.contains("renderer") || m.contains("is busy")));
        BrowseError { tool: tool.to_string(), message: format!("{}: {}", self.code, self.message), relay_down: self.code == "not_connected", tab_hung }
    }
}
impl std::fmt::Display for ExtError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}: {}", self.code, self.message) }
}

#[derive(Clone, Debug)]
pub struct SiteBinding {
    pub site: String,
    pub family: String,
    pub browser: String,
}

enum Out {
    Text(String),
    Close(u16, String),
}

enum SendRefused {
    TooLarge,
    Closed,
}

/// One live connection (= one browser). Every field is shared; clones are handles to the same socket.
#[derive(Clone)]
pub struct Conn {
    pub browser_id: Arc<str>,
    pub token_id: Arc<str>,
    pub generation: u64,
    pub ext_version: Arc<str>,
    pub proto_version: u64,
    pub connected_at: Instant,
    tx: tokio::sync::mpsc::UnboundedSender<Out>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<std::result::Result<Value, ExtError>>>>>,
    next_id: Arc<AtomicU64>,
    /// Last `tabs` payload (array), the family -> url claims this hub believes in, and the tab id claimed.
    pub tabs: Arc<Mutex<Vec<Value>>>,
    pub claims: Arc<Mutex<HashMap<String, String>>>,
    pub claim_tab: Arc<Mutex<HashMap<String, i64>>>,
    pub attached: Arc<Mutex<Vec<String>>>,
    tabs_seen: Arc<Mutex<bool>>,
    last_rx: Arc<Mutex<Instant>>,
}

impl Conn {
    fn send_out(&self, out: Out) -> bool { self.tx.send(out).is_ok() }
    /// Err(TooLarge) when over the hub -> extension cap (dropped, not queued, §1); Err(Closed) when the
    /// writer is gone (nothing was written).
    fn send_text(&self, text: &str) -> Result<(), SendRefused> {
        if text.len() > MAX_TO_EXT_BYTES { return Err(SendRefused::TooLarge); }
        if self.send_out(Out::Text(text.to_string())) { Ok(()) } else { Err(SendRefused::Closed) }
    }
    pub fn close(&self, code: u16, reason: &str) -> bool { self.send_out(Out::Close(code, reason.to_string())) }

    /// One request against an absolute deadline: allocate an `h-<n>` id, register the oneshot, send, await the
    /// remaining budget. A late answer (after the deadline) finds no pending entry and is dropped (§4).
    pub async fn call(&self, method: &str, params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        let cap = Instant::now() + Duration::from_millis(ext_cap_ms(method));
        let deadline = deadline.min(cap);
        // Budget spent before the write (tab-chain queueing, waiting for the first `tabs`): the request is
        // NOT sent — a non-idempotent method must not run after the caller gave up on it.
        if Instant::now() >= deadline {
            return Err(ExtError::new("timeout", format!("timed out after {} ms waiting for page", ext_cap_ms(method))));
        }
        let id = format!("h-{}", self.next_id.fetch_add(1, Ordering::SeqCst));
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id.clone(), tx);
        match self.send_text(&json!({ "id": id, "method": method, "params": params }).to_string()) {
            Ok(()) => {}
            Err(SendRefused::TooLarge) => {
                self.pending.lock().remove(&id);
                return Err(ExtError::new("too_large", format!("{method}: request frame exceeds the 1 MiB hub -> extension cap")));
            }
            Err(SendRefused::Closed) => {
                self.pending.lock().remove(&id);
                return Err(ExtError::not_connected(&self.browser_id));
            }
        }
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ExtError::disconnected(&self.browser_id)),
            Err(_) => {
                self.pending.lock().remove(&id);
                Err(ExtError::new("timeout", format!("timed out after {} ms waiting for page", ext_cap_ms(method))))
            }
        }
    }
    /// Requests that depend on the candidate list wait for the first `tabs` event (§2), within the deadline.
    pub async fn call_after_tabs(&self, method: &str, params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        if !*self.tabs_seen.lock() {
            let seen = self.tabs_seen.clone();
            let _ = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), async move { while !*seen.lock() { tokio::time::sleep(Duration::from_millis(25)).await; } }).await;
        }
        self.call(method, params, deadline).await
    }
    async fn wait_tabs_seen(&self, deadline: Instant) -> bool {
        if *self.tabs_seen.lock() { return true; }
        let seen = self.tabs_seen.clone();
        tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), async move { while !*seen.lock() { tokio::time::sleep(Duration::from_millis(25)).await; } }).await.is_ok()
    }
    /// Fire-and-forget variant for claim allocation; `on_done` hears about the outcome so the optimistic
    /// bookkeeping can be rolled back when the extension refused.
    fn spawn_call(&self, method: &'static str, params: Value, log: Arc<dyn Fn(String) + Send + Sync>, on_done: impl FnOnce(std::result::Result<Value, ExtError>) + Send + 'static) {
        let this = self.clone();
        tokio::spawn(async move {
            let r = this.call(method, params, Instant::now() + Duration::from_millis(ext_cap_ms(method))).await;
            if let Err(e) = &r { if e.code != "not_connected" { log(format!("ext: {method} on {}: {e}", this.browser_id)); } }
            on_done(r);
        });
    }
    fn resolve(&self, id: &str, r: std::result::Result<Value, ExtError>) {
        if let Some(tx) = self.pending.lock().remove(id) { let _ = tx.send(r); }
        else { tracing::debug!(target: "ext", "late/unknown response {id} from {} dropped", self.browser_id); }
    }
    fn fail_all(&self, e: ExtError) {
        for (_, tx) in self.pending.lock().drain() { let _ = tx.send(Err(e.clone())); }
    }
}

pub struct ExtRegistry {
    pub log: Arc<dyn Fn(String) + Send + Sync>,
    pub bus: Option<Arc<Bus>>,
    pub on_call: Option<Arc<dyn Fn(&str, u64, bool, Option<&str>) + Send + Sync>>,
    tokens: Mutex<Vec<ExtTokenCfg>>,
    cfg_path: Mutex<Option<PathBuf>>,
    port: Mutex<u16>,
    driver: Mutex<String>,
    /// Serializes "validate token + bind + supersede/duplicate check + register" against concurrent hellos and
    /// revocations, and every config.yaml write against the others.
    register_lock: tokio::sync::Mutex<()>,
    persist_lock: parking_lot::Mutex<()>,
    conns: Mutex<HashMap<String, Arc<Conn>>>,
    sites: Mutex<Vec<SiteBinding>>,
    /// Last URL per (browser, family) remembered across connections — `welcome.claims` and the claim priority.
    last_urls: Mutex<HashMap<String, HashMap<String, String>>>,
    status_cache: Arc<Mutex<Option<(Instant, Value)>>>,
    generation: AtomicU64,
    pub ping_interval: Mutex<Duration>,
}

impl ExtRegistry {
    pub fn new(log: Arc<dyn Fn(String) + Send + Sync>, bus: Option<Arc<Bus>>) -> Arc<Self> {
        Arc::new(Self {
            log, bus, on_call: None,
            tokens: Mutex::new(Vec::new()), cfg_path: Mutex::new(None), port: Mutex::new(3220), driver: Mutex::new("browse".into()),
            register_lock: tokio::sync::Mutex::new(()), persist_lock: parking_lot::Mutex::new(()),
            conns: Mutex::new(HashMap::new()), sites: Mutex::new(Vec::new()), last_urls: Mutex::new(HashMap::new()),
            status_cache: Arc::default(), generation: AtomicU64::new(1), ping_interval: Mutex::new(Duration::from_millis(PING_INTERVAL_MS)),
        })
    }

    /// Tokens + site bindings from config (startup, and after a console config save). A site whose browser
    /// cannot be resolved (`defaultBrowser` missing and no `@suffix`) is unbound and shows up nowhere here.
    /// `port` is the port actually listened on (env override included) so pairing links are right; `driver`
    /// is only reported. Two sites of one family in one browser (`muse` and `muse@x` on the same browser) are
    /// one claim: the first binding wins and the other gets a log line.
    pub fn init(&self, cfg: &Config, cfg_path: PathBuf, port: u16, driver: &str) {
        *self.tokens.lock() = cfg.extension.as_ref().map(|e| e.tokens.clone()).unwrap_or_default().into_iter().filter(|t| !t.key.trim().is_empty()).collect();
        *self.cfg_path.lock() = Some(cfg_path);
        *self.port.lock() = port;
        *self.driver.lock() = driver.to_string();
        let mut sites: Vec<SiteBinding> = Vec::new();
        for (site, _) in cfg.tabs.iter() {
            let Some(b) = cfg.browser_id_for(site) else { continue };
            let family = types::family_of(site).to_string();
            if family_host(&family).is_none() { continue; }
            if sites.iter().any(|s| s.browser == b && s.family == family) {
                (self.log)(format!("ext: 站点 {site} 与同浏览器 {b} 的另一个 {family} 站点重复：(browser, family) 只保留一个 claim，{site} 不走扩展"));
                continue;
            }
            sites.push(SiteBinding { site: site.clone(), family, browser: b });
        }
        sites.sort_by(|a, b| a.site.cmp(&b.site));
        *self.sites.lock() = sites;
        *self.status_cache.lock() = None;
    }

    // ---- tokens (the console-only API in web.rs wraps these) ----

    pub fn tokens(&self) -> Vec<ExtTokenCfg> { self.tokens.lock().clone() }
    pub fn create_token(&self, label: &str) -> Result<ExtTokenCfg> {
        let t = ExtTokenCfg { id: rand_hex(8), label: label.trim().to_string(), key: rand_hex(32), created_at: now_ms(), browser: None };
        self.tokens.lock().push(t.clone());
        if let Err(e) = self.persist() { self.tokens.lock().retain(|x| x.id != t.id); return Err(e); }
        *self.status_cache.lock() = None;
        Ok(t)
    }
    /// Revoke: links handed out stop working; a browser connected with this token is closed (4003). Under the
    /// registration lock so a hello that validated the token a moment ago cannot register after this.
    pub async fn revoke_token(&self, id: &str) -> Result<bool> {
        let _g = self.register_lock.lock().await;
        let before = self.tokens.lock().clone();
        self.tokens.lock().retain(|x| x.id != id);
        if self.tokens.lock().len() == before.len() { return Ok(false); }
        if let Err(e) = self.persist() { *self.tokens.lock() = before; return Err(e); }
        for c in self.conns.lock().values() { if &*c.token_id == id { c.close(CLOSE_UNAUTHORIZED, "token revoked"); } }
        *self.status_cache.lock() = None;
        Ok(true)
    }
    pub fn pair_link(&self, key: &str) -> String { format!("http://127.0.0.1:{}/#pair={key}", *self.port.lock()) }
    fn find_token(&self, key: &str) -> Option<ExtTokenCfg> { self.tokens.lock().iter().find(|t| ct_eq(&t.key, key)).cloned() }
    /// Bind a token to the browser that first used it (§2.5); later hellos with another browserId fail.
    fn bind_token_in_memory(&self, id: &str, browser: &str) -> bool {
        let mut ts = self.tokens.lock();
        let Some(t) = ts.iter_mut().find(|t| t.id == id) else { return false };
        if t.browser.as_deref() == Some(browser) { return false; }
        t.browser = Some(browser.to_string());
        true
    }
    /// Undo an in-memory binding made for a hello whose welcome never went out.
    fn unbind_token_in_memory(&self, id: &str) -> bool {
        let mut ts = self.tokens.lock();
        let Some(t) = ts.iter_mut().find(|t| t.id == id) else { return false };
        t.browser = None;
        true
    }

    /// Persist tokens into config.yaml's `extension:` section, preserving every other key. A file that does
    /// not parse is an error (never overwritten with a bare `extension:` section); writes are serialized and
    /// land through a temp file + rename so a crash mid-write leaves the previous file intact.
    fn persist(&self) -> Result<()> {
        let _g = self.persist_lock.lock();
        let path = self.cfg_path.lock().clone().ok_or_else(|| anyhow!("config path unknown"))?;
        // Only a missing file counts as "empty"; a permission / IO / encoding error must never be taken for
        // a blank config that then gets overwritten with a bare `extension:` section.
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(e) => return Err(anyhow!("config.yaml 读取失败，拒绝改写（{e}）")),
        };
        let mut root: serde_yaml::Value = if text.trim().is_empty() { serde_yaml::Value::Mapping(Default::default()) } else {
            serde_yaml::from_str(&text).map_err(|e| anyhow!("config.yaml 解析失败，拒绝改写（{e}）"))?
        };
        if !matches!(root, serde_yaml::Value::Mapping(_)) { anyhow::bail!("config.yaml 顶层不是映射，拒绝改写"); }
        let map = root.as_mapping_mut().unwrap();
        let tokens = self.tokens.lock().clone();
        if tokens.is_empty() { map.remove("extension"); }
        else { map.insert("extension".into(), serde_yaml::to_value(crate::config::ExtensionCfg { tokens })?); }
        let tmp = path.with_extension("yaml.tmp-ext");
        std::fs::write(&tmp, serde_yaml::to_string(&root)?)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    }

    // ---- registry ----

    pub fn sites(&self) -> Vec<SiteBinding> { self.sites.lock().clone() }
    pub fn browsers(&self) -> Vec<String> {
        let mut v: Vec<String> = self.sites.lock().iter().map(|s| s.browser.clone()).collect();
        v.sort(); v.dedup(); v
    }
    pub fn conn(&self, browser: &str) -> Option<Arc<Conn>> { self.conns.lock().get(browser).cloned() }
    /// The browser whose connection lists or claims this tab id (for `close_tab`, which is addressed by tab).
    pub fn browser_for_tab(&self, tab_id: i64) -> Option<String> {
        // Tab ids are only unique within one browser: a claimed tab wins over a mere listing.
        let conns = self.conns.lock();
        let claimed = conns.iter().find(|(_, c)| c.claim_tab.lock().values().any(|t| *t == tab_id));
        let listed = conns.iter().find(|(_, c)| c.tabs.lock().iter().any(|t| t.get("tabId").and_then(|x| x.as_i64()) == Some(tab_id)));
        claimed.or(listed).map(|(b, _)| b.clone())
    }
    /// The site key (config `tabs` key) for a (browser, family) pair — hub-side routing of events and logs.
    pub fn site_key_for(&self, browser: &str, family: &str) -> Option<String> {
        self.sites.lock().iter().find(|s| s.browser == browser && s.family == family).map(|s| s.site.clone())
    }
    /// Default browser for a family: the binding whose site is that family (`muse`), else the first `muse@x`.
    pub fn browser_for(&self, family: &str) -> Option<String> {
        let sites = self.sites.lock();
        sites.iter().find(|s| s.family == family && s.site == family).or_else(|| sites.iter().find(|s| s.family == family)).map(|s| s.browser.clone())
    }
    /// Every configured browser connected and past its first `tabs` event — the extension-mode
    /// `ensure_relay`: adapters call it when a request found no connection. Without any binding there is
    /// nothing to wait for: that is a config problem, said so.
    pub async fn wait_connected(&self, timeout: Duration) -> Result<()> {
        let t0 = Instant::now();
        loop {
            let missing: Vec<String> = self.browsers().into_iter().filter(|b| self.conn(b).is_none()).collect();
            if missing.is_empty() {
                if self.browsers().is_empty() {
                    return Err(anyhow!("driver: extension 但 config.yaml 的 tabs 里没有站点能解析出浏览器：给站点加 defaultBrowser 或 站点@浏览器 后缀（扩展选项页的浏览器标签要与之相同）"));
                }
                let pending: Vec<Arc<Conn>> = self.conns.lock().values().cloned().collect();
                for c in pending {
                    let _ = c.wait_tabs_seen(Instant::now() + timeout.saturating_sub(t0.elapsed())).await;
                }
                return Ok(());
            }
            if t0.elapsed() >= timeout {
                return Err(anyhow!("专用扩展未连接（{}）：在浏览器里加载 extension/（load-unpacked），打开选项页粘贴控制台生成的配对链接，浏览器标签填 {}", missing.join(", "), self.browsers().join(" 或 ")));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    /// True when at least one browser is bound and every bound browser has a live connection.
    pub fn connected(&self) -> bool {
        let b = self.browsers();
        !b.is_empty() && b.iter().all(|x| self.conns.lock().contains_key(x))
    }

    /// One method call on the browser that owns `family` (§4): the extension only ever sees the family name;
    /// the hub resolves (browser, family) to its site key for events and logs. `deadline` is the caller's
    /// absolute budget; the claim-type methods wait for the first `tabs` inside it.
    pub async fn call(&self, browser: &str, family: &str, method: &str, mut params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        let conn = self.conn(browser).ok_or_else(|| ExtError::not_connected(browser))?;
        if let Some(o) = params.as_object_mut() { o.insert("site".into(), Value::String(family.to_string())); }
        if matches!(method, "claim" | "open" | "prune" | "close" | "release") { conn.call_after_tabs(method, params, deadline).await }
        else { conn.call(method, params, deadline).await }
    }
    /// `close_tab {tabId}` is addressed by tab, not by site: route to whichever browser lists it.
    pub async fn call_on_tab(&self, tab_id: i64, method: &str, params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        let browser = self.browser_for_tab(tab_id).ok_or_else(|| ExtError::new("tab_gone", format!("no connected browser lists tab {tab_id}")))?;
        let mut params = params;
        if let Some(o) = params.as_object_mut() { o.insert("tabId".into(), json!(tab_id)); }
        self.conn(&browser).ok_or_else(|| ExtError::not_connected(&browser))?.call(method, params, deadline).await
    }

    /// Claim allocation from a `tabs` event (§3): for every site bound to this browser, pick the candidate by
    /// last URL -> marked -> most recently accessed, `claim` it (idempotent on the extension side; we skip when
    /// nothing changed), or `open` the site's home when there is no candidate. Bookkeeping is optimistic and
    /// rolled back if the extension refuses, so the next `tabs` event re-decides.
    fn allocate_claims(&self, conn: &Conn) {
        let tabs = conn.tabs.lock().clone();
        let last = self.last_urls.lock().get(&*conn.browser_id).cloned().unwrap_or_default();
        let bindings: Vec<SiteBinding> = self.sites.lock().iter().filter(|s| s.browser == *conn.browser_id).cloned().collect();
        for b in bindings {
            let Some(host) = family_host(&b.family) else { continue };
            let cands: Vec<&Value> = tabs.iter().filter(|t| t.get("url").and_then(|u| u.as_str()).is_some_and(|u| host_in_url(u, host))).collect();
            let current = conn.claims.lock().get(&b.family).cloned();
            match pick_claim(&cands, last.get(&b.family).or(current.as_ref()).map(String::as_str)) {
                Some(t) => {
                    let tab_id = t.get("tabId").and_then(|x| x.as_i64()).unwrap_or(0);
                    let url = t.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
                    let unchanged = conn.claim_tab.lock().get(&b.family) == Some(&tab_id) && current.as_deref() == Some(url.as_str());
                    if unchanged { continue; }
                    conn.claims.lock().insert(b.family.clone(), url.clone());
                    conn.claim_tab.lock().insert(b.family.clone(), tab_id);
                    self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(b.family.clone(), url);
                    let (c2, fam, cache) = (conn.clone(), b.family.clone(), self.status_cache.clone());
                    conn.spawn_call("claim", json!({ "site": b.family, "tabId": tab_id }), self.log.clone(), move |r| {
                        if r.is_err() { rollback_claim(&c2, &fam, Some(tab_id), &cache); }
                    });
                }
                None => {
                    let home = family_home(&b.family).unwrap_or("").to_string();
                    if current.as_deref() == Some(home.as_str()) { continue; }
                    conn.claims.lock().insert(b.family.clone(), home.clone());
                    conn.claim_tab.lock().remove(&b.family);
                    let (c2, fam, cache) = (conn.clone(), b.family.clone(), self.status_cache.clone());
                    conn.spawn_call("open", json!({ "site": b.family, "url": home, "active": false }), self.log.clone(), move |r| match r {
                        Ok(v) => {
                            // Only if this open is still the family's claim (a newer claim/open may have won).
                            let still_open = c2.claims.lock().get(&fam).is_some_and(|u| Some(u.as_str()) == family_home(&fam));
                            if let (true, Some(id)) = (still_open, v.get("tabId").and_then(|x| x.as_i64())) { c2.claim_tab.lock().insert(fam, id); }
                        }
                        Err(_) => rollback_claim(&c2, &fam, None, &cache),
                    });
                }
            }
        }
    }
    /// Re-run allocation for a browser from its last `tabs` payload (after `not_claimed` / `tab_gone`).
    pub fn reallocate(&self, browser: &str) {
        if let Some(c) = self.conn(browser) { c.claim_tab.lock().clear(); self.allocate_claims(&c); }
    }

    // ---- events from the extension ----

    fn on_event(&self, conn: &Conn, event: &str, params: Value) {
        // Only known families/kinds reach the registries and the bus (§10); names are sanitized before logs.
        match event {
            "pong" => {}
            "tabs" => {
                *self.status_cache.lock() = None;
                *conn.tabs.lock() = params.get("tabs").and_then(|t| t.as_array()).cloned().unwrap_or_default();
                let live: Vec<i64> = conn.tabs.lock().iter().filter_map(|t| t.get("tabId").and_then(|x| x.as_i64())).collect();
                conn.claim_tab.lock().retain(|_, id| live.contains(id));
                self.allocate_claims(conn);
                *conn.tabs_seen.lock() = true;
            }
            "tab" => {
                let Some(family) = known_family(params.get("site").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                let change = params.get("change").and_then(|s| s.as_str()).unwrap_or("");
                let url = params.get("url").and_then(|s| s.as_str()).unwrap_or("").to_string();
                if change == "navigated" {
                    if host_in_url(&url, family_host(family).unwrap_or("")) {
                        conn.claims.lock().insert(family.to_string(), url.clone());
                        self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(family.to_string(), url);
                    } else {
                        conn.claims.lock().remove(family);
                        conn.claim_tab.lock().remove(family);
                    }
                } else if change == "closed" {
                    // The extension also reports `closed` when a claim is switched to another tab: only drop our
                    // bookkeeping when the closed tab is the one we believe claimed (PR #5 dropClaim).
                    let tab_id = params.get("tabId").and_then(|x| x.as_i64());
                    if tab_id.is_none() || conn.claim_tab.lock().get(family) == tab_id.as_ref() {
                        conn.claims.lock().remove(family);
                        conn.claim_tab.lock().remove(family);
                    }
                } else {
                    return;
                }
                *self.status_cache.lock() = None;
                if let Some(bus) = &self.bus {
                    if let Some(site) = self.site_key_for(&conn.browser_id, family) { bus.page_event(&site, if change == "navigated" { "navigated" } else { "activity" }); }
                }
            }
            "page" => {
                let Some(family) = known_family(params.get("site").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                let Some(kind) = known_kind(params.get("kind").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                if let Some(bus) = &self.bus {
                    if let Some(site) = self.site_key_for(&conn.browser_id, family) { bus.page_event(&site, kind); }
                }
            }
            "attach" => {
                let Some(family) = known_family(params.get("site").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                let on = params.get("attached").and_then(|b| b.as_bool()).unwrap_or(false);
                let mut a = conn.attached.lock();
                a.retain(|f| f != family);
                if on { a.push(family.to_string()); }
            }
            other => (self.log)(format!("ext: 未知事件 {} 来自 {}", sanitize_for_log(other, 32), conn.browser_id)),
        }
    }

    fn status_locked(&self, with_tokens: bool) -> Value {
        let sites = self.sites.lock().clone();
        let mut ids = self.browsers();
        for b in self.conns.lock().keys() { if !ids.contains(b) { ids.push(b.clone()); } }
        let browsers: Vec<Value> = ids.iter().map(|b| {
            let my_sites: Vec<String> = sites.iter().filter(|s| &s.browser == b).map(|s| s.site.clone()).collect();
            match self.conn(b) {
                Some(c) => json!({ "id": b, "connected": true, "extVersion": &*c.ext_version, "protoVersion": c.proto_version,
                    "sinceSec": c.connected_at.elapsed().as_secs(), "sites": my_sites, "claims": c.claims.lock().clone(), "attached": c.attached.lock().clone(), "tabs": c.tabs.lock().len() }),
                None => json!({ "id": b, "connected": false, "sites": my_sites }),
            }
        }).collect();
        let newest: Option<String> = self.conns.lock().values().map(|c| c.ext_version.to_string()).max();
        let mut v = json!({
            "driver": *self.driver.lock(), "extensionDriver": *self.driver.lock() == "extension", "expectedOrigin": format!("chrome-extension://{EXPECTED_EXT_ID}"),
            "connected": self.connected(), "relay": { "endpoint": "/api/ext", "connected": self.connected() },
            "extension": { "browserConnected": self.connected(), "version": newest.clone().unwrap_or_else(|| "无连接".into()),
                "browsers": browsers.iter().map(|b| json!({ "id": b["id"], "connected": b["connected"] })).collect::<Vec<_>>() },
            "browsers": browsers,
        });
        if with_tokens {
            v["tokens"] = Value::Array(self.tokens.lock().iter().map(|t| json!({ "id": t.id, "label": t.label, "createdAt": t.created_at, "browser": t.browser, "link": self.pair_link(&t.key) })).collect());
        }
        v
    }
    /// What `/api/status` exposes (reachable with a directed remote key): browsers and connection state only.
    pub fn status_json(&self) -> Value {
        if let Some((at, v)) = self.status_cache.lock().as_ref() { if at.elapsed() < Duration::from_secs(2) { return v.clone(); } }
        let v = self.status_locked(false);
        *self.status_cache.lock() = Some((Instant::now(), v.clone()));
        v
    }
    /// Console-only (`GET /api/ext`): the status plus the pairing tokens with their links.
    pub fn console_json(&self) -> Value { self.status_locked(true) }

    /// Tests: bind sites directly (no config file / host name involved) and point persist at a scratch file.
    #[cfg(test)]
    fn test_setup(&self, sites: Vec<SiteBinding>, cfg_path: PathBuf) {
        *self.sites.lock() = sites;
        *self.cfg_path.lock() = Some(cfg_path);
    }

    // ---- connection lifecycle ----

    fn register(&self, conn: &Arc<Conn>) {
        self.conns.lock().insert(conn.browser_id.to_string(), conn.clone());
        let fams: Vec<String> = self.sites.lock().iter().filter(|s| s.browser == *conn.browser_id).map(|s| s.family.clone()).collect();
        if let Some(bus) = &self.bus {
            if fams.is_empty() { bus.log("warn", format!("ext: 浏览器 {} 已连接但没有站点使用它（config.yaml 的 tabs 没有解析到这个标签）", conn.browser_id)); }
            else { bus.log("info", format!("ext: 浏览器 {} 已连接（扩展 {}，站点 {}）", conn.browser_id, conn.ext_version, fams.join(","))); }
        }
        *self.status_cache.lock() = None;
    }
    fn unregister(&self, conn: &Conn) {
        let mut c = self.conns.lock();
        if c.get(&*conn.browser_id).is_some_and(|x| x.generation == conn.generation) { c.remove(&*conn.browser_id); }
        drop(c);
        if let Some(bus) = &self.bus { bus.log("info", format!("ext: 浏览器 {} 已断开", conn.browser_id)); }
        *self.status_cache.lock() = None;
    }
}

fn known_family(s: &str) -> Option<&'static str> {
    match s { "muse" => Some("muse"), "hark" => Some("hark"), _ => None }
}
fn known_kind(s: &str) -> Option<&'static str> {
    match s { "transcript" => Some("transcript"), "activity" => Some("activity"), "navigated" => Some("navigated"), _ => None }
}
/// Undo the optimistic claim/open bookkeeping when the extension refused, but only if it is still ours.
fn rollback_claim(conn: &Conn, family: &str, tab_id: Option<i64>, cache: &Arc<Mutex<Option<(Instant, Value)>>>) {
    let mine = match tab_id { Some(t) => conn.claim_tab.lock().get(family) == Some(&t), None => conn.claim_tab.lock().get(family).is_none() };
    if !mine { return; }
    conn.claims.lock().remove(family);
    conn.claim_tab.lock().remove(family);
    *cache.lock() = None;
}

/// Claim priority (§3): exact last URL, then a marked candidate, then the most recently accessed
/// (`lastAccessed` is a float in Chrome's API; `lastAccessed` ties break on the active tab).
fn pick_claim<'a>(cands: &[&'a Value], last_url: Option<&str>) -> Option<&'a Value> {
    if cands.is_empty() { return None; }
    if let Some(l) = last_url { if let Some(t) = cands.iter().find(|t| t.get("url").and_then(|u| u.as_str()) == Some(l)) { return Some(t); } }
    if let Some(t) = cands.iter().find(|t| t.get("marked").and_then(|m| m.as_bool()).unwrap_or(false)) { return Some(t); }
    let access = |t: &Value| t.get("lastAccessed").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let active = |t: &Value| t.get("active").and_then(|x| x.as_bool()).unwrap_or(false);
    cands.iter().copied().max_by(|a, b| access(a).partial_cmp(&access(b)).unwrap_or(std::cmp::Ordering::Equal).then_with(|| active(a).cmp(&active(b))))
}

type Ws = hyper_tungstenite::HyperWebsocketStream;
/// What `hyper_tungstenite::upgrade` hands back: the stream once the 101 has been written.
pub type WsFuture = hyper_tungstenite::HyperWebsocket;

/// The hub side of the handshake, after the HTTP 101 (see [`ws_upgrade_response`]): the first frame must be the
/// `hello` (id `x-0`) with a valid token; a refused hello gets its error frame and a close. Validation, token
/// binding, the supersede/duplicate decision and registration happen under one lock so two concurrent hellos
/// cannot both register and a revoked token cannot slip in between. Then one loop: responses to pending `h-`
/// ids and events in, the hub's own `ping` every `ping_interval` with a 3x liveness check out (§7). The
/// socket ends when the extension closes, the hub times it out, a same-token reconnect supersedes it (4001)
/// or its token is revoked (4003).
pub async fn session(registry: Arc<ExtRegistry>, ws_future: WsFuture) {
    let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
    let Ok(Ok(mut ws)) = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), ws_future).await else { return };
    // ---- hello ----
    let first = match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), ws.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => t.to_string(),
        _ => { let _ = ws.close(None).await; return; }
    };
    if first.len() > 64 * 1024 {
        let _ = refuse(&mut ws, "invalid_params", "hello frame too large", CLOSE_UNAUTHORIZED).await;
        return;
    }
    let (Some(id), Some(p)) = parse_hello(&first) else {
        let _ = refuse(&mut ws, "invalid_params", "first frame must be the x-0 hello", CLOSE_UNAUTHORIZED).await;
        return;
    };
    let browser = p.get("browserId").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let ext_version = sanitize_for_log(p.get("extVersion").and_then(|x| x.as_str()).unwrap_or(""), 64);
    let proto = match p.get("protoVersion") { Some(Value::Number(n)) => n.as_u64().unwrap_or(0), _ => 0 };
    let token = p.get("token").and_then(|x| x.as_str()).unwrap_or("");
    if !valid_browser_id(&browser) {
        let _ = refuse(&mut ws, "invalid_params", "browserId: letters, digits, dot, underscore, dash only (<= 64)", CLOSE_UNAUTHORIZED).await;
        return;
    }
    if proto == 0 {
        let _ = refuse(&mut ws, "invalid_params", "protoVersion must be a positive integer", CLOSE_PROTO_MISMATCH).await;
        return;
    }
    if proto > PROTO_VERSION {
        let _ = refuse(&mut ws, "proto_mismatch", "hub 太旧：请升级 hub（或换回旧版扩展）", CLOSE_PROTO_MISMATCH).await;
        return;
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Out>();
    // ---- validate + bind + supersede/duplicate + register, atomically ----
    // The lock guards bookkeeping only; the refusal write happens after it is released, so a hello whose
    // socket never drains cannot hold the lock against other registrations or a revoke.
    let verdict = admit_hello(&registry, &browser, token, &ext_version, proto, tx).await;
    let (conn, newly_bound) = match verdict {
        Ok(v) => v,
        Err((code, message, close)) => {
            let _ = tokio::time::timeout(HANDSHAKE_TIMEOUT, refuse(&mut ws, code, &message, close)).await;
            return;
        }
    };
    let my_sites: Vec<String> = registry.sites.lock().iter().filter(|s| s.browser == browser).map(|s| s.family.clone()).collect();
    let claims: Vec<Value> = registry.last_urls.lock().get(&browser).map(|m| m.iter().map(|(f, u)| json!({ "site": f, "url": u })).collect()).unwrap_or_default();
    let welcome = json!({ "id": id, "ok": true, "result": {
        "hubVersion": crate::update::CURRENT, "protoVersion": proto.min(PROTO_VERSION), "pingIntervalMs": registry.ping_interval.lock().as_millis() as u64,
        "sites": my_sites, "claims": claims, "policy": { "debuggerIdleDetachMs": 8000, "heartbeatMs": 60000 } } });
    if ws.send(Message::text(welcome.to_string())).await.is_err() {
        registry.unregister(&conn);
        if newly_bound { registry.unbind_token_in_memory(&conn.token_id); }
        return;
    }
    // §2.5: the binding is kept once the hello succeeded (welcome delivered), not before.
    if newly_bound { if let Err(e) = registry.persist() { (registry.log)(format!("ext: 令牌绑定保存失败：{e}")); } }
    (registry.log)(format!("ext: 浏览器 {browser} 已握手（扩展 {ext_version}，协议 {proto}）"));

    // ---- reader + pinger loop ----
    let ping_every = *registry.ping_interval.lock();
    let mut next_ping = tokio::time::Instant::now() + ping_every;
    loop {
        let silent_deadline = tokio::time::Instant::from_std(*conn.last_rx.lock() + ping_every * 3);
        tokio::select! {
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Text(t))) => { *conn.last_rx.lock() = Instant::now(); on_frame(&registry, &conn, &t); }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(_)) => *conn.last_rx.lock() = Instant::now(),
                    Some(Err(e)) => { (registry.log)(format!("ext: 浏览器 {browser} 连接错误：{e}")); break; }
                }
            }
            out = rx.recv() => {
                let Some(out) = out else { break };
                match out {
                    Out::Close(code, reason) => {
                        let _ = ws.close(Some(CloseFrame { code: code.into(), reason: reason.into() })).await;
                        break;
                    }
                    Out::Text(text) => { if ws.send(Message::text(text)).await.is_err() { break; } }
                }
            }
            _ = tokio::time::sleep_until(next_ping.min(silent_deadline)) => {
                if Instant::now() >= *conn.last_rx.lock() + ping_every * 3 {
                    (registry.log)(format!("ext: 浏览器 {browser} 3×pingInterval 无帧，断开"));
                    let _ = ws.close(Some(CloseFrame { code: CLOSE_PING_TIMEOUT.into(), reason: "ping timeout".into() })).await;
                    break;
                }
                if tokio::time::Instant::now() >= next_ping {
                    if ws.send(Message::text(json!({ "event": "ping", "params": {} }).to_string())).await.is_err() { break; }
                    next_ping = tokio::time::Instant::now() + ping_every;
                }
            }
        }
    }
    conn.fail_all(ExtError::disconnected(&browser));
    registry.unregister(&conn);
}

/// Validate the hello's token, bind it to this browser, supersede a same-token connection or refuse a
/// different token, and register the new connection — all under the registry lock. The refusal (code,
/// message, close code) is returned, never written to the socket here.
async fn admit_hello(registry: &Arc<ExtRegistry>, browser: &str, token: &str, ext_version: &str, proto: u64, tx: tokio::sync::mpsc::UnboundedSender<Out>) -> std::result::Result<(Arc<Conn>, bool), (&'static str, String, u16)> {
    let _g = registry.register_lock.lock().await;
    let tok = match registry.find_token(token) {
        Some(t) => t,
        None => {
            (registry.log)(format!("ext: 浏览器 {browser} 的令牌无效，拒绝"));
            return Err(("unauthorized", "令牌无效或已吊销：请在 hub 控制台重新生成配对链接".to_string(), CLOSE_UNAUTHORIZED));
        }
    };
    if let Some(b) = tok.browser.as_deref().filter(|b| *b != browser) {
        (registry.log)(format!("ext: 令牌已绑定浏览器 {b}，{browser} 被拒绝"));
        return Err(("unauthorized", "令牌已绑定另一个浏览器标签".to_string(), CLOSE_UNAUTHORIZED));
    }
    match registry.conn(browser) {
        Some(old) if &*old.token_id == tok.id => {
            (registry.log)(format!("ext: 浏览器 {browser} 重新连接，取代旧连接"));
            registry.conns.lock().remove(browser);
            old.fail_all(ExtError::disconnected(browser));
            old.close(CLOSE_SUPERSEDED, "superseded");
        }
        Some(_) => {
            (registry.log)(format!("ext: 浏览器 {browser} 已用另一把令牌连接，拒绝（duplicate_browser）"));
            return Err(("duplicate_browser", "同一浏览器标签已被另一把令牌占用：请改选项页的浏览器标签".to_string(), CLOSE_DUPLICATE));
        }
        None => {}
    }
    let newly_bound = registry.bind_token_in_memory(&tok.id, browser);
    let conn = Arc::new(Conn {
        browser_id: browser.to_string().into(), token_id: tok.id.clone().into(), generation: registry.generation.fetch_add(1, Ordering::SeqCst), ext_version: ext_version.to_string().into(), proto_version: proto, connected_at: Instant::now(),
        tx, pending: Arc::default(), next_id: Arc::new(AtomicU64::new(1)),
        tabs: Arc::default(), claims: Arc::default(), claim_tab: Arc::default(), attached: Arc::default(), tabs_seen: Arc::default(), last_rx: Arc::new(Mutex::new(Instant::now())),
    });
    registry.register(&conn);
    Ok((conn, newly_bound))
}

/// `(id, params)` of a well-formed first frame: the `hello` request with id `x-0`.
fn parse_hello(text: &str) -> (Option<String>, Option<Value>) {
    let Ok(frame) = serde_json::from_str::<Value>(text) else { return (None, None) };
    let id = frame.get("id").and_then(|x| x.as_str()).filter(|i| *i == "x-0").map(String::from);
    let is_hello = frame.get("method").and_then(|m| m.as_str()) == Some("hello");
    (if is_hello { id } else { None }, if is_hello { frame.get("params").cloned() } else { None })
}

async fn refuse(ws: &mut Ws, code: &str, message: &str, close: u16) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let frame = json!({ "id": "x-0", "ok": false, "error": { "code": code, "message": message } });
    // Bounded: a peer that never reads must not pin this task (or, historically, register_lock) forever.
    let write = async {
        ws.send(Message::text(frame.to_string())).await?;
        ws.close(Some(CloseFrame { code: close.into(), reason: code.to_string().into() })).await
    };
    match tokio::time::timeout(Duration::from_secs(2), write).await {
        Ok(r) => r,
        Err(_) => Ok(()),
    }
}

fn on_frame(registry: &Arc<ExtRegistry>, conn: &Conn, text: &str) {
    if text.len() > MAX_FROM_EXT_BYTES {
        // §1: drop the oversized frame with a log, keep the connection.
        (registry.log)(format!("ext: 来自 {} 的帧超过 16 MiB（{} 字节），丢弃", conn.browser_id, text.len()));
        return;
    }
    let Ok(frame) = serde_json::from_str::<Value>(text) else { (registry.log)(format!("ext: 来自 {} 的非 JSON 帧已丢弃", conn.browser_id)); return; };
    if let Some(id) = frame.get("id").and_then(|x| x.as_str()) {
        if frame.get("ok").is_some() && id.starts_with("h-") {
            let r = if frame.get("ok").and_then(|o| o.as_bool()).unwrap_or(false) { Ok(frame.get("result").cloned().unwrap_or(Value::Object(Default::default()))) }
                else {
                    let code = frame.pointer("/error/code").and_then(|c| c.as_str()).filter(|c| c.len() <= 32 && c.chars().all(|ch| ch.is_ascii_lowercase() || ch == '_')).unwrap_or("internal");
                    Err(ExtError::new(code, frame.pointer("/error/message").and_then(|m| m.as_str()).unwrap_or("")))
                };
            conn.resolve(id, r);
            return;
        }
        if frame.get("method").is_some() {
            // Only hello may be a request and the handshake consumed it; anything else is a protocol violation
            // (§2) — say so, but never act on it.
            let _ = conn.send_text(&json!({ "id": id, "ok": false, "error": { "code": "invalid_params", "message": "unexpected request after hello" } }).to_string());
            return;
        }
    }
    if let Some(ev) = frame.get("event").and_then(|e| e.as_str()) {
        registry.on_event(conn, ev, frame.get("params").cloned().unwrap_or(Value::Null));
        return;
    }
    (registry.log)(format!("ext: 来自 {} 的无法识别的帧已忽略", conn.browser_id));
}

fn valid_browser_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64 && id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric()) && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
}

/// The HTTP 101 for `GET /api/ext`: the Origin must be the extension's (a page or a script on this machine must
/// not be able to hold a handshake slot — WebSocket upgrades are not subject to CORS) and the request a proper
/// upgrade. Returns the response to send and the upgraded stream to hand to [`session`].
pub fn ws_upgrade_response(req: &mut Request<hyper::body::Incoming>) -> std::result::Result<(Response<http_body_util::Full<bytes::Bytes>>, WsFuture), (StatusCode, &'static str)> {
    let headers: &HeaderMap = req.headers();
    let origin = headers.get("origin").and_then(|o| o.to_str().ok()).unwrap_or("");
    if origin != format!("chrome-extension://{EXPECTED_EXT_ID}") {
        tracing::warn!(target: "ext", "rejected /api/ext upgrade with Origin {origin:?}");
        return Err((StatusCode::FORBIDDEN, "origin not allowed"));
    }
    let upgrade = headers.get("connection").and_then(|v| v.to_str().ok()).is_some_and(|v| v.to_ascii_lowercase().contains("upgrade"))
        && headers.get("upgrade").and_then(|v| v.to_str().ok()).is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    if !upgrade { return Err((StatusCode::BAD_REQUEST, "not a websocket upgrade")); }
    let mut cfg = WebSocketConfig::default();
    cfg.max_message_size = Some(SOCKET_CAP_BYTES);
    cfg.max_frame_size = Some(SOCKET_CAP_BYTES);
    hyper_tungstenite::upgrade(req, Some(cfg)).map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "upgrade"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_priority_last_url_marked_then_recent() {
        let t = |id: i64, url: &str, marked: bool, last: f64| json!({ "tabId": id, "url": url, "marked": marked, "lastAccessed": last, "active": false });
        let a = t(1, "https://muse.ai/thread/a", false, 10.25);
        let b = t(2, "https://muse.ai/thread/b", true, 5.5);
        let c = t(3, "https://muse.ai/thread/c", false, 99.125);
        let all = vec![&a, &b, &c];
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/a")).unwrap()["tabId"], 1);
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/zzz")).unwrap()["tabId"], 2, "marked wins over recent when no URL match");
        assert_eq!(pick_claim(&[&a, &c], None).unwrap()["tabId"], 3, "most recent (float lastAccessed, as Chrome sends it) without marks");
        assert!(pick_claim(&[], Some("x")).is_none());
    }

    #[test]
    fn host_match_is_exact() {
        assert!(host_in_url("https://muse.ai/thread/x", "muse.ai"));
        assert!(host_in_url("https://muse.ai/", "muse.ai"));
        assert!(!host_in_url("https://evil.example/muse.ai/", "muse.ai"));
        assert!(!host_in_url("https://muse.ai.evil.example/", "muse.ai"));
    }

    #[test]
    fn ext_error_flags() {
        assert!(ExtError::new("timeout", "timed out").to_browse("eval").tab_hung);
        assert!(ExtError::new("internal", "target closed").to_browse("eval").tab_hung);
        // §9 maps only `internal` with those words; a page error merely mentioning "renderer" is not a hung tab.
        assert!(!ExtError::new("eval_error", "TypeError: renderer thing").to_browse("eval").tab_hung);
        let n = ExtError::not_connected("edge-dell");
        assert!(!n.sent && n.to_browse("eval").relay_down);
        let d = ExtError::disconnected("edge-dell");
        assert!(d.sent, "written then lost: outcome unknown");
        assert!(!d.to_browse("eval").relay_down && !d.to_browse("eval").tab_hung);
    }

    #[test]
    fn log_sanitize_bounds_and_flattens() {
        assert_eq!(sanitize_for_log("a\nb\r\nc\t", 32), "abc");
        assert_eq!(sanitize_for_log(&"x".repeat(100), 64).len(), 64);
    }
}

/// Mock extension: a tokio-tungstenite client that speaks docs/ext-protocol.md v1 against the real `/api/ext`
/// handler, the way `extension/test/mock-hub.mjs` plays the hub for the extension. This is the hub half of the
/// conformance suite: whatever the protocol says about the hub's side of a frame is asserted here.
#[cfg(test)]
mod ws_tests {
    use super::*;
    use base64::Engine;
    use http_body_util::BodyExt;
    use hyper::service::service_fn;
    use hyper_util::rt::TokioIo;
    use std::convert::Infallible;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::handshake::client::Response as WsResponse;

    fn registry(ping: Duration) -> (Arc<ExtRegistry>, tempdir::TempDirGuard) {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!("ab-ext-test-{}-{}", std::process::id(), SEQ.fetch_add(1, Ordering::SeqCst)));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("config.yaml");
        std::fs::write(&path, "tabs:\n  muse: muse\n").unwrap();
        let log: Arc<dyn Fn(String) + Send + Sync> = Arc::new(|_| {});
        let r = ExtRegistry::new(log, Some(Arc::new(Bus::default())));
        *r.ping_interval.lock() = ping;
        // One browser by default (`connected()` = every bound browser has a live connection); the close_tab
        // routing test adds a second one.
        r.test_setup(vec![
            SiteBinding { site: "muse".into(), family: "muse".into(), browser: "edge-x".into() },
            SiteBinding { site: "hark@edge".into(), family: "hark".into(), browser: "edge-x".into() },
        ], path.clone());
        (r, tempdir::TempDirGuard(dir))
    }
    mod tempdir {
        pub struct TempDirGuard(pub std::path::PathBuf);
        impl Drop for TempDirGuard { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
    }
    fn soon(ms: u64) -> Instant { Instant::now() + Duration::from_millis(ms) }

    /// A hyper server with only the /api/ext route, wired exactly like web.rs (same upgrade fn, same session).
    async fn spawn_hub(registry: Arc<ExtRegistry>) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else { break };
                let r = registry.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                        let r = r.clone();
                        async move {
                            if req.uri().path() != "/api/ext" { return Ok::<_, Infallible>(Response::builder().status(StatusCode::NOT_FOUND).body(http_body_util::Full::new(bytes::Bytes::new()).boxed()).unwrap()); }
                            Ok(match ws_upgrade_response(&mut req) {
                                Ok((resp, fut)) => { tokio::spawn(session(r, fut)); resp.map(|b| b.boxed()) }
                                Err((status, msg)) => Response::builder().status(status).header("content-type", "application/json").body(http_body_util::Full::new(bytes::Bytes::from(format!("{{\"error\":\"{msg}\"}}"))).boxed()).unwrap(),
                            })
                        }
                    });
                    let _ = hyper::server::conn::http1::Builder::new().serve_connection(TokioIo::new(stream), svc).with_upgrades().await;
                });
            }
        });
        addr
    }

    struct Ext { ws: tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>, browser: String }
    impl Ext {
        async fn connect(addr: std::net::SocketAddr, browser: &str, _token: &str, origin: Option<&str>) -> Result<(Self, WsResponse), tokio_tungstenite::tungstenite::Error> {
            // tungstenite 0.26 wants a complete handshake request from the caller.
            let key = base64::engine::general_purpose::STANDARD.encode(rand::random::<[u8; 16]>());
            let mut b = Request::builder().uri(format!("ws://{addr}/api/ext"))
                .header("host", addr.to_string()).header("connection", "Upgrade").header("upgrade", "websocket")
                .header("sec-websocket-version", "13").header("sec-websocket-key", key);
            if let Some(o) = origin { b = b.header("origin", o); }
            let (ws, resp) = tokio_tungstenite::connect_async(b.body(()).unwrap()).await?;
            Ok((Self { ws, browser: browser.to_string() }, resp))
        }
        async fn send(&mut self, v: Value) { self.ws.send(Message::text(v.to_string())).await.unwrap(); }
        async fn hello(&mut self, token: &str, proto: Value) {
            self.send(json!({ "id": "x-0", "method": "hello", "params": { "browserId": self.browser, "extVersion": "0.1.0-test", "protoVersion": proto, "token": token } })).await;
        }
        /// Next JSON frame (skips nothing: a Ping/Close surfaces as Err so a test notices it).
        async fn recv(&mut self) -> Value {
            match tokio::time::timeout(Duration::from_secs(5), self.ws.next()).await.expect("frame within 5 s").expect("stream open").expect("no ws error") {
                Message::Text(t) => serde_json::from_str(&t).expect("json frame"),
                m => panic!("unexpected frame {m:?}"),
            }
        }
        async fn recv_close(&mut self) -> u16 {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), self.ws.next()).await.expect("close within 5 s") {
                    Some(Ok(Message::Close(Some(f)))) => return u16::from(f.code),
                    Some(Ok(Message::Text(t))) if serde_json::from_str::<Value>(&t).is_ok_and(|f| f["event"] == "ping") => continue, // the hub keeps pinging until the liveness check fires
                    Some(Ok(Message::Text(t))) => panic!("expected close, got text {t}"),
                    Some(Err(e)) => panic!("expected close, got error {e}"),
                    _ => panic!("expected close frame"),
                }
            }
        }
        async fn expect_event(&mut self, event: &str) -> Value {
            loop { let f = self.recv().await; if f["event"] == event { return f["params"].clone(); } }
        }
        async fn expect_request(&mut self, method: &str) -> (String, Value) {
            loop { let f = self.recv().await; if f["method"] == method { return (f["id"].as_str().unwrap().to_string(), f["params"].clone()); } }
        }
        async fn answer(&mut self, id: &str, result: Value) { self.send(json!({ "id": id, "ok": true, "result": result })).await; }
        async fn tabs(&mut self, tabs: Value) { self.send(json!({ "event": "tabs", "params": { "tabs": tabs } })).await; }
    }

    /// The hub's call runs on its own task so the test can play the extension's side of the exchange.
    fn call(reg: &Arc<ExtRegistry>, method: &'static str, params: Value, ms: u64) -> tokio::task::JoinHandle<std::result::Result<Value, ExtError>> {
        let r = reg.clone();
        tokio::spawn(async move { r.call("edge-x", "muse", method, params, soon(ms)).await })
    }

    const ORIGIN: &str = concat!("chrome-extension://", "oioobjpeceegppmpkkbgbhipgfhcaiip");

    #[tokio::test]
    async fn handshake_tabs_claim_and_a_call_round_trip() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("vivaldi").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, resp) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SWITCHING_PROTOCOLS);
        assert!(resp.headers().get("sec-websocket-accept").is_some());
        ext.hello(&tok.key, json!(1)).await;
        let w = ext.recv().await;
        assert_eq!(w["id"], "x-0"); assert_eq!(w["ok"], true);
        assert_eq!(w["result"]["protoVersion"], 1); assert_eq!(w["result"]["sites"], json!(["muse", "hark"]));
        assert_eq!(w["result"]["claims"], json!([])); assert_eq!(w["result"]["pingIntervalMs"], 3_600_000);
        assert_eq!(reg.tokens()[0].browser.as_deref(), Some("edge-x"), "token bound to the first browser that used it");
        assert!(reg.connected());
        // First tabs event: a marked muse candidate and no hark page -> claim muse, open hark at its home.
        ext.tabs(json!([
            { "tabId": 7, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 5.5, "marked": true },
            { "tabId": 9, "url": "https://example.com/", "title": "x", "active": true, "lastAccessed": 9.75, "marked": false } ])).await;
        let (id, p) = ext.expect_request("claim").await;
        assert_eq!(p, json!({ "site": "muse", "tabId": 7 }));
        ext.answer(&id, json!({ "site": "muse", "tabId": 7 })).await;
        let (id, p) = ext.expect_request("open").await;
        assert_eq!(p["site"], "hark"); assert_eq!(p["url"], "https://hark.com/chat"); assert_eq!(p["active"], false);
        ext.answer(&id, json!({ "tabId": 11 })).await;
        // A repeated identical tabs event re-claims nothing (idempotent, no chatter).
        ext.tabs(json!([
            { "tabId": 7, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 5.5, "marked": true },
            { "tabId": 11, "url": "https://hark.com/chat", "title": "hark", "active": false, "lastAccessed": 6.0, "marked": true } ])).await;
        let h = call(&reg, "eval", json!({ "expression": "1+1" }), 5_000);
        let (id, p) = ext.expect_request("eval").await;
        assert_eq!(p, json!({ "site": "muse", "expression": "1+1" }));
        ext.answer(&id, json!({ "value": 2 })).await;
        assert_eq!(h.await.unwrap().unwrap(), json!({ "value": 2 }));
        // tab navigated -> page event on the site key + claim url moves; closed for another tab changes nothing;
        // closed for the claimed tab clears it.
        let mut rx = reg.bus.as_ref().unwrap().subscribe();
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 7, "change": "navigated", "url": "https://muse.ai/thread/def" } })).await;
        let (kind, ev) = rx.recv().await.unwrap();
        assert_eq!(kind, "page"); assert_eq!(ev["site"], "muse"); assert_eq!(ev["kind"], "navigated");
        assert_eq!(reg.status_json()["browsers"][0]["claims"]["muse"], "https://muse.ai/thread/def");
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 99, "change": "closed", "url": "https://muse.ai/thread/old" } })).await;
        assert_eq!(reg.status_json()["browsers"][0]["claims"]["muse"], "https://muse.ai/thread/def");
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 7, "change": "closed", "url": "https://muse.ai/thread/def" } })).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        *reg.status_cache.lock() = None; // the console polls every 2 s; events do not bust the cache
        assert!(reg.status_json()["browsers"][0]["claims"].get("muse").is_none());
        // Unknown family / kind never reach the registries or the bus; unknown event names are ignored.
        ext.send(json!({ "event": "tab", "params": { "site": "evil", "tabId": 1, "change": "navigated", "url": "https://muse.ai/" } })).await;
        ext.send(json!({ "event": "page", "params": { "site": "muse", "kind": "bogus" } })).await;
        ext.send(json!({ "event": "weird\nname", "params": {} })).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        *reg.status_cache.lock() = None;
        assert!(reg.status_json()["browsers"][0]["claims"].get("evil").is_none());
        while let Ok((_, ev)) = rx.try_recv() { assert_ne!(ev["kind"], "bogus"); }
        // Error frames map to ExtError codes; a late answer to a timed-out call is dropped, not a panic.
        let h = call(&reg, "navigate", json!({ "url": "https://muse.ai/thread/zzz" }), 5_000);
        let (id, _) = ext.expect_request("navigate").await;
        ext.send(json!({ "id": id, "ok": false, "error": { "code": "timeout", "message": "timed out after 30000 ms waiting for page" } })).await;
        let e = h.await.unwrap().unwrap_err();
        assert_eq!(e.code, "timeout"); assert!(e.to_browse("navigate").tab_hung);
        let h = call(&reg, "eval", json!({ "expression": "slow()" }), 150);
        let (id, _) = ext.expect_request("eval").await;
        assert_eq!(h.await.unwrap().unwrap_err().code, "timeout");
        ext.answer(&id, json!({ "value": "late" })).await;
        let h = call(&reg, "eval", json!({ "expression": "2+2" }), 5_000);
        let (id, _) = ext.expect_request("eval").await;
        ext.answer(&id, json!({ "value": 4 })).await;
        assert_eq!(h.await.unwrap().unwrap(), json!({ "value": 4 }));
        // A budget already spent before the write: nothing is sent (a non-idempotent method must not run
        // after the caller gave up), the answer is `timeout` with sent=false.
        let e = reg.call("edge-x", "muse", "click", json!({ "selector": "button" }), Instant::now() - Duration::from_millis(1)).await.err().unwrap();
        assert_eq!(e.code, "timeout"); assert!(!e.sent);
        let h = call(&reg, "open", json!({ "url": "https://muse.ai/" }), 0);
        assert_eq!(h.await.unwrap().unwrap_err().code, "timeout");
        assert!(tokio::time::timeout(Duration::from_millis(300), ext.ws.next()).await.is_err(), "no request reached the extension");
        // Over the 1 MiB hub -> extension cap: refused here, never queued, answered too_large at once.
        let e = reg.call("edge-x", "muse", "eval", json!({ "expression": "x".repeat(MAX_TO_EXT_BYTES) }), soon(5_000)).await.err().unwrap();
        assert_eq!(e.code, "too_large"); assert!(!e.sent);
        // A refused claim is rolled back so the next tabs event re-decides (no stuck "we hold the claim").
        ext.tabs(json!([{ "tabId": 7, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 1.0, "marked": true }])).await;
        let (id, _) = ext.expect_request("claim").await;
        ext.send(json!({ "id": id, "ok": false, "error": { "code": "tab_gone", "message": "gone" } })).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        *reg.status_cache.lock() = None;
        assert!(reg.status_json()["browsers"][0]["claims"].get("muse").is_none(), "claim refused -> bookkeeping rolled back");
    }

    #[tokio::test]
    async fn status_shapes_tokens_only_on_the_console_route() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("secret-label").unwrap();
        let status = reg.status_json().to_string();
        assert!(!status.contains(&tok.key) && !status.contains("tokens"), "/api/status shape never carries a token: {status}");
        let console = reg.console_json();
        assert!(console["tokens"][0].get("key").is_none(), "links carry the key, not a key field");
        assert!(console.to_string().contains(&tok.key), "console shape carries the pairing link");
        assert_eq!(console["driver"], "browse"); // test_setup leaves driver at its default; init() sets it
    }

    #[tokio::test]
    async fn close_tab_is_routed_by_tab_id_across_browsers() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let t1 = reg.create_token("edge").unwrap();
        let t2 = reg.create_token("vivaldi").unwrap();
        reg.sites.lock().push(SiteBinding { site: "muse@v".into(), family: "muse".into(), browser: "vivaldi-y".into() });
        let addr = spawn_hub(reg.clone()).await;
        let (mut a, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        a.hello(&t1.key, json!(1)).await; assert_eq!(a.recv().await["ok"], true);
        let (mut b, _) = Ext::connect(addr, "vivaldi-y", &t2.key, Some(ORIGIN)).await.unwrap();
        b.hello(&t2.key, json!(1)).await; assert_eq!(b.recv().await["ok"], true);
        b.tabs(json!([{ "tabId": 42, "url": "https://muse.ai/thread/x", "title": "m", "active": false, "lastAccessed": 1.0, "marked": false }])).await;
        let (id, _) = b.expect_request("claim").await; b.answer(&id, json!({ "site": "muse", "tabId": 42 })).await;
        // A close_tab for a tab only vivaldi lists goes to vivaldi even though the caller's site is muse/edge.
        let h = tokio::spawn({ let r = reg.clone(); async move { r.call_on_tab(42, "close_tab", json!({}), soon(5_000)).await } });
        let (id, p) = b.expect_request("close_tab").await;
        assert_eq!(p, json!({ "tabId": 42 }));
        b.answer(&id, json!({})).await;
        assert_eq!(h.await.unwrap().unwrap(), json!({}));
        let e = reg.call_on_tab(4242, "close_tab", json!({}), soon(5_000)).await.err().unwrap();
        assert_eq!(e.code, "tab_gone"); assert!(!e.sent);
    }

    #[tokio::test]
    async fn wrong_origin_is_403_and_bad_token_is_refused() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let err = Ext::connect(addr, "edge-x", &tok.key, Some("chrome-extension://someotherextensionid0000")).await.err().expect("403");
        assert!(err.to_string().contains("403"), "{err}");
        let (mut ext, _) = Ext::connect(addr, "edge-x", "deadbeef", Some(ORIGIN)).await.unwrap();
        ext.hello("deadbeef", json!(1)).await;
        let f = ext.recv().await;
        assert_eq!(f["ok"], false); assert_eq!(f["error"]["code"], "unauthorized");
        assert_eq!(ext.recv_close().await, CLOSE_UNAUTHORIZED);
        assert!(!reg.connected());
        // proto too new / not an integer / first frame not hello
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(PROTO_VERSION + 1)).await;
        assert_eq!(ext.recv().await["error"]["code"], "proto_mismatch");
        assert_eq!(ext.recv_close().await, CLOSE_PROTO_MISMATCH);
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!("1")).await;
        assert_eq!(ext.recv().await["error"]["code"], "invalid_params");
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.send(json!({ "event": "tabs", "params": { "tabs": [] } })).await;
        assert_eq!(ext.recv().await["error"]["code"], "invalid_params");
        assert_eq!(ext.recv_close().await, CLOSE_UNAUTHORIZED);
    }

    #[tokio::test]
    async fn same_token_reconnect_supersedes_other_token_is_duplicate_and_binding_holds() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let t1 = reg.create_token("first").unwrap();
        let t2 = reg.create_token("second").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut a, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        a.hello(&t1.key, json!(1)).await; assert_eq!(a.recv().await["ok"], true);
        // Another token, same browser label: refused, the first connection stays.
        let (mut b, _) = Ext::connect(addr, "edge-x", &t2.key, Some(ORIGIN)).await.unwrap();
        b.hello(&t2.key, json!(1)).await;
        assert_eq!(b.recv().await["error"]["code"], "duplicate_browser");
        assert_eq!(b.recv_close().await, CLOSE_DUPLICATE);
        assert!(reg.connected());
        // Same token, same browser: the old socket is closed with 4001, the new one owns the claims.
        let (mut c, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        c.hello(&t1.key, json!(1)).await; assert_eq!(c.recv().await["ok"], true);
        assert_eq!(a.recv_close().await, CLOSE_SUPERSEDED);
        assert_eq!(reg.conn("edge-x").unwrap().generation + 1, reg.generation.load(Ordering::SeqCst));
        // The token is now bound to edge-x: another browser label presenting it is refused.
        let (mut d, _) = Ext::connect(addr, "vivaldi-y", &t1.key, Some(ORIGIN)).await.unwrap();
        d.hello(&t1.key, json!(1)).await;
        assert_eq!(d.recv().await["error"]["code"], "unauthorized");
        // Revoking the token closes the live connection (4003) and persists the removal.
        assert!(reg.revoke_token(&t1.id).await.unwrap());
        assert_eq!(c.recv_close().await, CLOSE_UNAUTHORIZED);
        assert!(reg.tokens().iter().all(|t| t.id != t1.id));
        let yaml = std::fs::read_to_string(reg.cfg_path.lock().clone().unwrap()).unwrap();
        assert!(yaml.contains("second") && !yaml.contains("first"), "config.yaml keeps the other token only");
        // A hello presenting the revoked token after the fact is refused (registration lock re-checks).
        let (mut e, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        e.hello(&t1.key, json!(1)).await;
        assert_eq!(e.recv().await["error"]["code"], "unauthorized");
    }

    #[tokio::test]
    async fn concurrent_hellos_for_one_browser_register_exactly_one() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let t1 = reg.create_token("one").unwrap();
        let t2 = reg.create_token("two").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut a, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        let (mut b, _) = Ext::connect(addr, "edge-x", &t2.key, Some(ORIGIN)).await.unwrap();
        a.hello(&t1.key, json!(1)).await;
        b.hello(&t2.key, json!(1)).await;
        let (ra, rb) = tokio::join!(a.recv(), b.recv());
        let ok = |v: &Value| v["ok"].as_bool().unwrap_or(false);
        assert_eq!(ok(&ra) as u8 + ok(&rb) as u8, 1, "exactly one hello wins: {ra} / {rb}");
        let (winner, loser, loser_frame) = if ok(&ra) { (t1.id.clone(), &mut b, &rb) } else { (t2.id.clone(), &mut a, &ra) };
        assert_eq!(loser_frame["error"]["code"], "duplicate_browser");
        assert_eq!(loser.recv_close().await, CLOSE_DUPLICATE);
        assert_eq!(reg.conn("edge-x").unwrap().token_id.as_ref(), winner.as_str());
        assert_eq!(reg.conns.lock().len(), 1);
    }

    #[tokio::test]
    async fn ping_pong_keeps_the_socket_and_silence_closes_it() {
        let (reg, _g) = registry(Duration::from_millis(80));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(1)).await;
        assert_eq!(ext.recv().await["result"]["pingIntervalMs"], 80);
        // Keep answering pings for ~600 ms: the connection stays up.
        let t0 = Instant::now();
        while t0.elapsed() < Duration::from_millis(600) { ext.expect_event("ping").await; ext.send(json!({ "event": "pong", "params": {} })).await; }
        assert!(reg.conn("edge-x").is_some(), "pong answers keep the hub from timing the socket out");
        // Then go silent: 3 x interval without any frame -> the hub closes with 4000 and drops the browser.
        let silent = Instant::now();
        assert_eq!(ext.recv_close().await, CLOSE_PING_TIMEOUT);
        assert!(silent.elapsed() < Duration::from_millis(80 * 3 + 120), "closed at the 3x deadline, not a tick later");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(reg.conn("edge-x").is_none());
        assert!(!reg.connected());
        let e = reg.call("edge-x", "muse", "eval", json!({ "expression": "1" }), soon(1_000)).await.err().unwrap();
        assert_eq!(e.code, "not_connected"); assert!(!e.sent); assert!(e.to_browse("eval").relay_down);
    }

    #[tokio::test]
    async fn wait_connected_and_unbound_configs() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let e = reg.wait_connected(Duration::from_millis(300)).await.err().unwrap();
        assert!(e.to_string().contains("edge-x") && e.to_string().contains("配对链接"), "{e}");
        assert!(!reg.connected(), "a bound browser that is not connected is not 'connected'");
        // No binding at all: a config problem, said so, not "connected".
        let dir = std::env::temp_dir().join(format!("ab-ext-test-unbound-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let log: Arc<dyn Fn(String) + Send + Sync> = Arc::new(|_| {});
        let r = ExtRegistry::new(log, None);
        r.test_setup(vec![], dir.join("config.yaml"));
        let _g = tempdir::TempDirGuard(dir);
        assert!(!r.connected());
        let e = r.wait_connected(Duration::from_millis(100)).await.err().unwrap();
        assert!(e.to_string().contains("defaultBrowser"), "{e}");
    }

    #[tokio::test]
    async fn persist_never_clobbers_an_unparseable_config() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let path = reg.cfg_path.lock().clone().unwrap();
        std::fs::write(&path, "tabs: [unclosed\n  - {{{{").unwrap();
        let err = reg.create_token("x").err().expect("refuses to write over a broken config");
        assert!(err.to_string().contains("解析失败"), "{err}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "tabs: [unclosed\n  - {{{{");
        assert!(reg.tokens().is_empty(), "the in-memory token was rolled back");
    }

    #[tokio::test]
    async fn persist_read_failure_is_not_an_empty_config() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        // Point cfg_path at a directory: read_to_string fails with something other than NotFound.
        let dir = reg.cfg_path.lock().clone().unwrap().parent().unwrap().to_path_buf();
        *reg.cfg_path.lock() = Some(dir.clone());
        let err = reg.create_token("x").err().expect("refuses to treat a read failure as empty");
        assert!(err.to_string().contains("读取失败"), "{err}");
        assert!(reg.tokens().is_empty(), "the in-memory token was rolled back");
        assert!(dir.is_dir(), "nothing was written over the path");
    }

    #[tokio::test]
    async fn expired_deadline_never_writes_the_request() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(1)).await;
        assert_eq!(ext.recv().await["ok"], true);
        // Deadline already spent before the call starts: timeout, not sent, and nothing on the wire —
        // a queued non-idempotent click must not execute after the caller gave up.
        let past = Instant::now() - Duration::from_millis(1);
        let e = reg.call("edge-x", "muse", "click", json!({ "selector": "#send" }), past).await.err().unwrap();
        assert_eq!(e.code, "timeout"); assert!(!e.sent);
        assert!(tokio::time::timeout(Duration::from_millis(200), ext.ws.next()).await.is_err(), "no frame was written");
    }
}
