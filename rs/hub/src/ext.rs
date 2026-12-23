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
pub const MAX_TO_EXT_BYTES: usize = 1024 * 1024;
pub const MAX_FROM_EXT_BYTES: usize = 16 * 1024 * 1024;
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

fn home_of(family: &str) -> &'static str {
    match family { "hark" => "https://hark.com/chat", _ => "https://muse.ai/" }
}
fn host_of(family: &str) -> &'static str {
    match family { "hark" => "hark.com", _ => "muse.ai" }
}
fn host_in_url(url: &str, host: &str) -> bool {
    (url.starts_with("https://") || url.starts_with("http://")) && url.split('/').nth(2) == Some(host)
}
fn now_ms() -> i64 { chrono::Local::now().timestamp_millis() }

/// A failed extension method (protocol §9). `to_browse` carries the two flags the adapters act on.
#[derive(Clone, Debug)]
pub struct ExtError {
    pub code: String,
    pub message: String,
}
impl ExtError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), message: message.into().chars().take(500).collect() }
    }
    /// Hub-generated: no connection for that browser, or it dropped while the request was in flight.
    pub fn disconnected(browser: &str) -> Self {
        Self::new("not_connected", format!("专用扩展未连接（浏览器 {browser}）：请在浏览器里加载扩展并用控制台的配对链接配对"))
    }
    /// `timeout` and a dead renderer are tab_hung (the adapters reopen the page); a missing connection is
    /// relay_down (the adapters wait for the driver to come back).
    pub fn to_browse(&self, tool: &str) -> BrowseError {
        let m = self.message.to_ascii_lowercase();
        let tab_hung = self.code == "timeout" || m.contains("target closed") || m.contains("renderer") || m.contains("is busy");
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
    fn send_text(&self, text: &str) -> bool {
        if text.len() > MAX_TO_EXT_BYTES {
            tracing::debug!(target: "ext", "dropped oversized frame to extension ({} bytes)", text.len());
        }
        self.send_out(Out::Text(text.to_string()))
    }
    pub fn close(&self, code: u16, reason: &str) -> bool { self.send_out(Out::Close(code, reason.to_string())) }

    /// One request: allocate an `h-<n>` id, register the oneshot, send, await the hub-side deadline. A late
    /// answer (after the deadline) finds no pending entry and is dropped (protocol §4).
    pub async fn call(&self, method: &str, params: Value, timeout: Duration) -> std::result::Result<Value, ExtError> {
        let id = format!("h-{}", self.next_id.fetch_add(1, Ordering::SeqCst));
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id.clone(), tx);
        if !self.send_text(&json!({ "id": id, "method": method, "params": params }).to_string()) {
            self.pending.lock().remove(&id);
            return Err(ExtError::disconnected(&self.browser_id));
        }
        let deadline = timeout.min(Duration::from_millis(ext_cap_ms(method)));
        match tokio::time::timeout(deadline, rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ExtError::disconnected(&self.browser_id)),
            Err(_) => {
                self.pending.lock().remove(&id);
                Err(ExtError::new("timeout", format!("timed out after {} ms waiting for page", deadline.as_millis())))
            }
        }
    }
    /// Requests that depend on the candidate list wait for the first `tabs` event (protocol §2).
    pub async fn call_after_tabs(&self, method: &str, params: Value, timeout: Duration) -> std::result::Result<Value, ExtError> {
        if !*self.tabs_seen.lock() {
            let _ = tokio::time::timeout(HANDSHAKE_TIMEOUT, async { while !*self.tabs_seen.lock() { tokio::time::sleep(Duration::from_millis(50)).await; } }).await;
        }
        self.call(method, params, timeout).await
    }
    /// Fire-and-forget variant for claim allocation (the reader loop must not block on the extension).
    pub fn spawn_call(&self, method: &'static str, params: Value, log: Arc<dyn Fn(String) + Send + Sync>) {
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.call(method, params, Duration::from_millis(ext_cap_ms(method))).await {
                if e.code != "not_connected" { log(format!("ext: {method} on {}: {e}", this.browser_id)); }
            }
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
    conns: Mutex<HashMap<String, Arc<Conn>>>,
    sites: Mutex<Vec<SiteBinding>>,
    /// Last URL per (browser, family) remembered across connections — `welcome.claims` and the claim priority.
    last_urls: Mutex<HashMap<String, HashMap<String, String>>>,
    status_cache: Mutex<Option<(Instant, Value)>>,
    generation: AtomicU64,
    pub ping_interval: Mutex<Duration>,
}

impl ExtRegistry {
    pub fn new(log: Arc<dyn Fn(String) + Send + Sync>, bus: Option<Arc<Bus>>) -> Arc<Self> {
        Arc::new(Self {
            log, bus, on_call: None,
            tokens: Mutex::new(Vec::new()), cfg_path: Mutex::new(None), port: Mutex::new(3220),
            conns: Mutex::new(HashMap::new()), sites: Mutex::new(Vec::new()), last_urls: Mutex::new(HashMap::new()),
            status_cache: Mutex::new(None), generation: AtomicU64::new(1), ping_interval: Mutex::new(Duration::from_millis(PING_INTERVAL_MS)),
        })
    }

    /// Tokens + site bindings from config (startup, and after a console config save). A site whose browser
    /// cannot be resolved (`defaultBrowser` missing and no `@suffix`) is unbound and shows up nowhere here.
    pub fn init(&self, cfg: &Config, cfg_path: PathBuf) {
        *self.tokens.lock() = cfg.extension.as_ref().map(|e| e.tokens.clone()).unwrap_or_default().into_iter().filter(|t| !t.key.trim().is_empty()).collect();
        *self.cfg_path.lock() = Some(cfg_path);
        *self.port.lock() = cfg.web.as_ref().and_then(|w| w.port).unwrap_or(3220);
        let mut sites = Vec::new();
        for (site, _) in cfg.tabs.iter() {
            if let Some(b) = cfg.browser_id_for(site) { sites.push(SiteBinding { site: site.clone(), family: types::family_of(site).to_string(), browser: b }); }
        }
        sites.sort_by(|a, b| a.site.cmp(&b.site));
        *self.sites.lock() = sites;
    }

    // ---- tokens (the console-only API in web.rs wraps these) ----

    pub fn tokens(&self) -> Vec<ExtTokenCfg> { self.tokens.lock().clone() }
    pub fn create_token(&self, label: &str) -> Result<ExtTokenCfg> {
        let t = ExtTokenCfg { id: rand_hex(8), label: label.trim().to_string(), key: rand_hex(32), created_at: now_ms(), browser: None };
        self.tokens.lock().push(t.clone());
        if let Err(e) = self.persist() { self.tokens.lock().retain(|x| x.id != t.id); return Err(e); }
        Ok(t)
    }
    /// Revoke: links handed out stop working; a browser connected with this token is closed (4003).
    pub fn revoke_token(&self, id: &str) -> Result<bool> {
        let before = self.tokens.lock().clone();
        self.tokens.lock().retain(|x| x.id != id);
        if self.tokens.lock().len() == before.len() { return Ok(false); }
        if let Err(e) = self.persist() { *self.tokens.lock() = before; return Err(e); }
        for c in self.conns.lock().values() { if &*c.token_id == id { c.close(CLOSE_UNAUTHORIZED, "token revoked"); } }
        Ok(true)
    }
    pub fn pair_link(&self, key: &str) -> String { format!("http://127.0.0.1:{}/#pair={key}", *self.port.lock()) }
    fn find_token(&self, key: &str) -> Option<ExtTokenCfg> { self.tokens.lock().iter().find(|t| ct_eq(&t.key, key)).cloned() }
    /// Bind a token to the browser that first used it (protocol §2.5); later hellos with another browserId fail.
    fn bind_token(&self, id: &str, browser: &str) {
        let mut ts = self.tokens.lock();
        let Some(t) = ts.iter_mut().find(|t| t.id == id) else { return };
        if t.browser.as_deref() == Some(browser) { return; }
        t.browser = Some(browser.to_string());
        drop(ts);
        if let Err(e) = self.persist() { (self.log)(format!("ext: 令牌绑定保存失败：{e}")); }
    }
    /// Persist tokens into config.yaml's `extension:` section, preserving every other key (same approach as
    /// directed access; comments are lost, identical to a console save).
    fn persist(&self) -> Result<()> {
        let path = self.cfg_path.lock().clone().ok_or_else(|| anyhow!("config path unknown"))?;
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let mut root: serde_yaml::Value = serde_yaml::from_str(&text).unwrap_or(serde_yaml::Value::Mapping(Default::default()));
        if !matches!(root, serde_yaml::Value::Mapping(_)) { root = serde_yaml::Value::Mapping(Default::default()); }
        let map = root.as_mapping_mut().unwrap();
        let tokens = self.tokens.lock().clone();
        if tokens.is_empty() { map.remove("extension"); }
        else { map.insert("extension".into(), serde_yaml::to_value(crate::config::ExtensionCfg { tokens })?); }
        std::fs::write(&path, serde_yaml::to_string(&root)?)?;
        Ok(())
    }

    // ---- registry ----

    pub fn sites(&self) -> Vec<SiteBinding> { self.sites.lock().clone() }
    pub fn browsers(&self) -> Vec<String> {
        let mut v: Vec<String> = self.sites.lock().iter().map(|s| s.browser.clone()).collect();
        v.sort(); v.dedup(); v
    }
    pub fn conn(&self, browser: &str) -> Option<Arc<Conn>> { self.conns.lock().get(browser).cloned() }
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
    /// `ensure_relay`: adapters call it when a request found no connection.
    pub async fn wait_connected(&self, timeout: Duration) -> Result<()> {
        let t0 = Instant::now();
        loop {
            let missing: Vec<String> = self.browsers().into_iter().filter(|b| self.conn(b).is_none()).collect();
            if missing.is_empty() {
                let pending: Vec<Arc<Conn>> = self.conns.lock().values().cloned().collect();
                for c in pending {
                    let _ = tokio::time::timeout(timeout.saturating_sub(t0.elapsed()), async { while !*c.tabs_seen.lock() { tokio::time::sleep(Duration::from_millis(50)).await; } }).await;
                }
                return Ok(());
            }
            if t0.elapsed() >= timeout {
                return Err(anyhow!("专用扩展未连接（{}）：在浏览器里加载 extension/（load-unpacked），打开选项页粘贴控制台生成的配对链接，浏览器标签填 {}", missing.join(", "), self.browsers().join(" 或 ")));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    pub fn connected(&self) -> bool { self.browsers().iter().all(|b| self.conns.lock().contains_key(b)) }

    /// One method call on the browser that owns `family` (protocol §4): the extension only ever sees the
    /// family name; the hub resolves (browser, family) to its site key for events and logs.
    pub async fn call(&self, browser: &str, family: &str, method: &str, mut params: Value, timeout: Duration) -> std::result::Result<Value, ExtError> {
        let conn = self.conn(browser).ok_or_else(|| ExtError::disconnected(browser))?;
        if let Some(o) = params.as_object_mut() { o.insert("site".into(), Value::String(family.to_string())); }
        if matches!(method, "claim" | "open" | "prune" | "close" | "release") { conn.call_after_tabs(method, params, timeout).await }
        else { conn.call(method, params, timeout).await }
    }

    /// Claim allocation from a `tabs` event (protocol §3): for every site bound to this browser, pick the
    /// candidate by last URL -> marked -> most recently accessed and `claim` it (idempotent on the extension
    /// side; we skip when nothing changed), or `open` the site's home when there is no candidate.
    fn allocate_claims(&self, conn: &Conn) {
        let tabs = conn.tabs.lock().clone();
        let last = self.last_urls.lock().get(&*conn.browser_id).cloned().unwrap_or_default();
        for b in self.sites.lock().iter().filter(|s| s.browser == *conn.browser_id) {
            let host = host_of(&b.family);
            let cands: Vec<&Value> = tabs.iter().filter(|t| t.get("url").and_then(|u| u.as_str()).is_some_and(|u| host_in_url(u, host))).collect();
            let current = conn.claims.lock().get(&b.family).cloned();
            let pick = pick_claim(&cands, last.get(&b.family).or(current.as_ref()).map(String::as_str));
            match pick {
                Some(t) => {
                    let tab_id = t.get("tabId").and_then(|x| x.as_i64()).unwrap_or(0);
                    let url = t.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
                    let unchanged = conn.claim_tab.lock().get(&b.family) == Some(&tab_id) && current.as_deref() == Some(url.as_str());
                    if unchanged { continue; }
                    conn.claims.lock().insert(b.family.clone(), url.clone());
                    conn.claim_tab.lock().insert(b.family.clone(), tab_id);
                    self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(b.family.clone(), url);
                    conn.spawn_call("claim", json!({ "site": b.family, "tabId": tab_id }), self.log.clone());
                }
                None => {
                    let home = home_of(&b.family).to_string();
                    if current.as_deref() == Some(home.as_str()) { continue; }
                    conn.claims.lock().insert(b.family.clone(), home.clone());
                    conn.claim_tab.lock().remove(&b.family);
                    conn.spawn_call("open", json!({ "site": b.family, "url": home, "active": false }), self.log.clone());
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
        match event {
            "pong" => {}
            "tabs" => {
                *conn.tabs.lock() = params.get("tabs").and_then(|t| t.as_array()).cloned().unwrap_or_default();
                let live: Vec<i64> = conn.tabs.lock().iter().filter_map(|t| t.get("tabId").and_then(|x| x.as_i64())).collect();
                conn.claim_tab.lock().retain(|_, id| live.contains(id));
                self.allocate_claims(conn);
                *conn.tabs_seen.lock() = true;
            }
            "tab" => {
                let family = params.get("site").and_then(|s| s.as_str()).unwrap_or("").to_string();
                let change = params.get("change").and_then(|s| s.as_str()).unwrap_or("");
                let url = params.get("url").and_then(|s| s.as_str()).unwrap_or("").to_string();
                if change == "navigated" {
                    if host_in_url(&url, host_of(&family)) {
                        conn.claims.lock().insert(family.clone(), url.clone());
                        self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(family.clone(), url);
                    } else {
                        conn.claims.lock().remove(&family);
                        conn.claim_tab.lock().remove(&family);
                    }
                } else if change == "closed" {
                    // The extension also reports `closed` when a claim is switched to another tab: only drop our
                    // bookkeeping when the closed tab is the one we believe claimed (PR #5 dropClaim).
                    let tab_id = params.get("tabId").and_then(|x| x.as_i64());
                    if tab_id.is_none() || conn.claim_tab.lock().get(&family) == tab_id.as_ref() {
                        conn.claims.lock().remove(&family);
                        conn.claim_tab.lock().remove(&family);
                    }
                }
                if let Some(bus) = &self.bus {
                    if let Some(site) = self.site_key_for(&conn.browser_id, &family) { bus.page_event(&site, if change == "navigated" { "navigated" } else { "activity" }); }
                }
            }
            "page" => {
                let family = params.get("site").and_then(|s| s.as_str()).unwrap_or("");
                let kind = params.get("kind").and_then(|s| s.as_str()).unwrap_or("activity");
                if let Some(bus) = &self.bus {
                    if let Some(site) = self.site_key_for(&conn.browser_id, family) { bus.page_event(&site, kind); }
                }
            }
            "attach" => {
                let family = params.get("site").and_then(|s| s.as_str()).unwrap_or("").to_string();
                let on = params.get("attached").and_then(|b| b.as_bool()).unwrap_or(false);
                let mut a = conn.attached.lock();
                a.retain(|f| f != &family);
                if on { a.push(family); }
            }
            _ => (self.log)(format!("ext: 未知事件 {event} 来自 {}", conn.browser_id)),
        }
    }

    /// Console card: browsers, tokens (with pairing links), whether every configured browser is connected.
    pub fn status_json(&self) -> Value {
        if let Some((at, v)) = self.status_cache.lock().as_ref() { if at.elapsed() < Duration::from_secs(2) { return v.clone(); } }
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
        let tokens: Vec<Value> = self.tokens.lock().iter().map(|t| json!({ "id": t.id, "label": t.label, "createdAt": t.created_at, "browser": t.browser, "link": self.pair_link(&t.key) })).collect();
        // Shape the console's status card already reads (relay.connected / relay.extension.version / .browsers),
        // plus the pairing details for the settings page.
        let newest: Option<String> = self.conns.lock().values().map(|c| c.ext_version.to_string()).max();
        let v = json!({
            "driver": "extension", "expectedOrigin": format!("chrome-extension://{EXPECTED_EXT_ID}"),
            "connected": self.connected(), "relay": { "endpoint": "/api/ext", "connected": self.connected() },
            "extension": { "browserConnected": self.connected(), "version": newest.clone().unwrap_or_else(|| "无连接".into()),
                "browsers": browsers.iter().map(|b| json!({ "id": b["id"], "connected": b["connected"] })).collect::<Vec<_>>() },
            "browsers": browsers, "tokens": tokens,
        });
        *self.status_cache.lock() = Some((Instant::now(), v.clone()));
        v
    }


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
        if let Some(bus) = &self.bus { bus.log("info", format!("ext: 浏览器 {} 已连接（扩展 {}，站点 {}）", conn.browser_id, conn.ext_version, fams.join(","))); }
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

/// Claim priority (protocol §3): exact last URL, then a marked candidate, then the most recently accessed.
fn pick_claim<'a>(cands: &[&'a Value], last_url: Option<&str>) -> Option<&'a Value> {
    if cands.is_empty() { return None; }
    if let Some(l) = last_url { if let Some(t) = cands.iter().find(|t| t.get("url").and_then(|u| u.as_str()) == Some(l)) { return Some(t); } }
    if let Some(t) = cands.iter().find(|t| t.get("marked").and_then(|m| m.as_bool()).unwrap_or(false)) { return Some(t); }
    cands.iter().copied().max_by_key(|t| (t.get("lastAccessed").and_then(|x| x.as_i64()).unwrap_or(0), t.get("active").and_then(|a| a.as_bool()).unwrap_or(false)))
}

type Ws = hyper_tungstenite::HyperWebsocketStream;
/// What `hyper_tungstenite::upgrade` hands back: the stream once the 101 has been written.
pub type WsFuture = hyper_tungstenite::HyperWebsocket;

/// The hub side of the handshake, after the HTTP 101 (see [`ws_upgrade_response`]): the first frame must be the
/// `hello` (id `x-0`) with a valid token; a refused hello gets its error frame and a close. Then one loop:
/// responses to pending `h-` ids and events in, the hub's own `ping` every `ping_interval` with a 3x liveness
/// check out (protocol §7). The socket ends when the extension closes, the hub times it out, a same-token
/// reconnect supersedes it (4001) or its token is revoked (4003).
pub async fn session(registry: Arc<ExtRegistry>, ws_future: WsFuture) {
    let Ok(Ok(mut ws)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, ws_future).await else { return };
    // ---- hello ----
    let first = match tokio::time::timeout(HANDSHAKE_TIMEOUT, ws.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => t.to_string(),
        _ => { let _ = ws.close(None).await; return; }
    };
    let (Some(id), Some(p)) = parse_hello(&first) else {
        let _ = refuse(&mut ws, "invalid_params", "first frame must be the x-0 hello", CLOSE_UNAUTHORIZED).await;
        return;
    };
    let browser = p.get("browserId").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let ext_version = p.get("extVersion").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let proto = p.get("protoVersion").and_then(|x| x.as_u64()).unwrap_or(0);
    let token = p.get("token").and_then(|x| x.as_str()).unwrap_or("");
    if !valid_browser_id(&browser) {
        let _ = refuse(&mut ws, "invalid_params", "browserId: letters, digits, dot, underscore, dash only (<= 64)", CLOSE_UNAUTHORIZED).await;
        return;
    }
    if proto == 0 || proto > PROTO_VERSION {
        let _ = refuse(&mut ws, "proto_mismatch", if proto > PROTO_VERSION { "hub 太旧：请升级 hub（或换回旧版扩展）" } else { "扩展太旧：请更新 extension/ 文件夹" }, CLOSE_PROTO_MISMATCH).await;
        return;
    }
    let Some(tok) = registry.find_token(token) else {
        (registry.log)(format!("ext: 浏览器 {browser} 的令牌无效，拒绝"));
        let _ = refuse(&mut ws, "unauthorized", "令牌无效或已吊销：请在 hub 控制台重新生成配对链接", CLOSE_UNAUTHORIZED).await;
        return;
    };
    if let Some(b) = tok.browser.as_deref().filter(|b| *b != browser) {
        (registry.log)(format!("ext: 令牌已绑定浏览器 {b}，{browser} 被拒绝"));
        let _ = refuse(&mut ws, "unauthorized", "令牌已绑定另一个浏览器标签", CLOSE_UNAUTHORIZED).await;
        return;
    }
    if let Some(old) = registry.conn(&browser) {
        if &*old.token_id == tok.id {
            (registry.log)(format!("ext: 浏览器 {browser} 重新连接，取代旧连接"));
            registry.conns.lock().remove(&browser);
            old.fail_all(ExtError::disconnected(&browser));
            old.close(CLOSE_SUPERSEDED, "superseded");
        } else {
            (registry.log)(format!("ext: 浏览器 {browser} 已用另一把令牌连接，拒绝（duplicate_browser）"));
            let _ = refuse(&mut ws, "duplicate_browser", "同一浏览器标签已被另一把令牌占用：请改选项页的浏览器标签", CLOSE_DUPLICATE).await;
            return;
        }
    }
    registry.bind_token(&tok.id, &browser);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Out>();
    let conn = Arc::new(Conn {
        browser_id: browser.clone().into(), token_id: tok.id.clone().into(), generation: registry.generation.fetch_add(1, Ordering::SeqCst), ext_version: ext_version.clone().into(), proto_version: proto, connected_at: Instant::now(),
        tx, pending: Arc::default(), next_id: Arc::new(AtomicU64::new(1)),
        tabs: Arc::default(), claims: Arc::default(), claim_tab: Arc::default(), attached: Arc::default(), tabs_seen: Arc::default(), last_rx: Arc::new(Mutex::new(Instant::now())),
    });
    let my_sites: Vec<String> = registry.sites.lock().iter().filter(|s| s.browser == browser).map(|s| s.family.clone()).collect();
    let claims: Vec<Value> = registry.last_urls.lock().get(&browser).map(|m| m.iter().map(|(f, u)| json!({ "site": f, "url": u })).collect()).unwrap_or_default();
    let welcome = json!({ "id": id, "ok": true, "result": {
        "hubVersion": crate::update::CURRENT, "protoVersion": PROTO_VERSION, "pingIntervalMs": registry.ping_interval.lock().as_millis() as u64,
        "sites": my_sites, "claims": claims, "policy": { "debuggerIdleDetachMs": 8000, "heartbeatMs": 60000 } } });
    if ws.send(Message::text(welcome.to_string())).await.is_err() { return; }
    registry.register(&conn);
    (registry.log)(format!("ext: 浏览器 {browser} 已握手（扩展 {ext_version}，协议 {proto}）"));

    // ---- reader + pinger loop ----
    let ping_every = *registry.ping_interval.lock();
    let mut next_ping = tokio::time::Instant::now() + ping_every;
    loop {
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
            _ = tokio::time::sleep_until(next_ping) => {
                if conn.last_rx.lock().elapsed() > ping_every * 3 {
                    (registry.log)(format!("ext: 浏览器 {browser} 3×pingInterval 无帧，断开"));
                    let _ = ws.close(Some(CloseFrame { code: CLOSE_PING_TIMEOUT.into(), reason: "ping timeout".into() })).await;
                    break;
                }
                if ws.send(Message::text(json!({ "event": "ping", "params": {} }).to_string())).await.is_err() { break; }
                next_ping = tokio::time::Instant::now() + ping_every;
            }
        }
    }
    conn.fail_all(ExtError::disconnected(&browser));
    registry.unregister(&conn);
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
    ws.send(Message::text(frame.to_string())).await?;
    ws.close(Some(CloseFrame { code: close.into(), reason: code.to_string().into() })).await
}

fn on_frame(registry: &Arc<ExtRegistry>, conn: &Conn, text: &str) {
    if text.len() > MAX_FROM_EXT_BYTES { (registry.log)(format!("ext: 来自 {} 的帧超过 16 MiB，丢弃", conn.browser_id)); return; }
    let Ok(frame) = serde_json::from_str::<Value>(text) else { (registry.log)(format!("ext: 来自 {} 的非 JSON 帧已丢弃", conn.browser_id)); return; };
    if let Some(id) = frame.get("id").and_then(|x| x.as_str()) {
        if frame.get("ok").is_some() && id.starts_with("h-") {
            let r = if frame.get("ok").and_then(|o| o.as_bool()).unwrap_or(false) { Ok(frame.get("result").cloned().unwrap_or(Value::Object(Default::default()))) }
                else { Err(ExtError::new(frame.pointer("/error/code").and_then(|c| c.as_str()).unwrap_or("internal"), frame.pointer("/error/message").and_then(|m| m.as_str()).unwrap_or(""))) };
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
    cfg.max_message_size = Some(MAX_FROM_EXT_BYTES);
    cfg.max_frame_size = Some(MAX_FROM_EXT_BYTES);
    hyper_tungstenite::upgrade(req, Some(cfg)).map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "upgrade"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claim_priority_last_url_marked_then_recent() {
        let t = |id: i64, url: &str, marked: bool, last: i64| json!({ "tabId": id, "url": url, "marked": marked, "lastAccessed": last, "active": false });
        let a = t(1, "https://muse.ai/thread/a", false, 10);
        let b = t(2, "https://muse.ai/thread/b", true, 5);
        let c = t(3, "https://muse.ai/thread/c", false, 99);
        let all = vec![&a, &b, &c];
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/a")).unwrap()["tabId"], 1);
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/zzz")).unwrap()["tabId"], 2, "marked wins over recent when no URL match");
        assert_eq!(pick_claim(&[&a, &c], None).unwrap()["tabId"], 3, "most recent without marks");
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
        let d = ExtError::disconnected("edge-dell").to_browse("eval");
        assert!(d.relay_down && !d.tab_hung);
        assert!(!ExtError::new("eval_error", "TypeError: x").to_browse("eval").tab_hung);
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
        r.test_setup(vec![SiteBinding { site: "muse".into(), family: "muse".into(), browser: "edge-x".into() }, SiteBinding { site: "hark@edge".into(), family: "hark".into(), browser: "edge-x".into() }], path.clone());
        (r, tempdir::TempDirGuard(dir))
    }
    mod tempdir {
        pub struct TempDirGuard(pub std::path::PathBuf);
        impl Drop for TempDirGuard { fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); } }
    }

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
        async fn connect(addr: std::net::SocketAddr, browser: &str, token: &str, origin: Option<&str>) -> Result<(Self, WsResponse), tokio_tungstenite::tungstenite::Error> {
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
        async fn hello(&mut self, token: &str, proto: u64) {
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
    }

    /// The hub's call runs on its own task so the test can play the extension's side of the exchange.
    fn call(reg: &Arc<ExtRegistry>, method: &'static str, params: Value, timeout: Duration) -> tokio::task::JoinHandle<std::result::Result<Value, ExtError>> {
        let r = reg.clone();
        tokio::spawn(async move { r.call("edge-x", "muse", method, params, timeout).await })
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
        ext.hello(&tok.key, 1).await;
        let w = ext.recv().await;
        assert_eq!(w["id"], "x-0"); assert_eq!(w["ok"], true);
        assert_eq!(w["result"]["protoVersion"], 1); assert_eq!(w["result"]["sites"], json!(["muse", "hark"]));
        assert_eq!(w["result"]["claims"], json!([])); assert_eq!(w["result"]["pingIntervalMs"], 3_600_000);
        assert_eq!(reg.tokens()[0].browser.as_deref(), Some("edge-x"), "token bound to the first browser that used it");
        assert!(reg.connected());
        // First tabs event: a marked muse candidate and no hark page -> claim muse, open hark at its home.
        ext.send(json!({ "event": "tabs", "params": { "tabs": [
            { "tabId": 7, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 5, "marked": true },
            { "tabId": 9, "url": "https://example.com/", "title": "x", "active": true, "lastAccessed": 9, "marked": false } ] } })).await;
        let (id, p) = ext.expect_request("claim").await;
        assert_eq!(p, json!({ "site": "muse", "tabId": 7 }));
        ext.answer(&id, json!({ "site": "muse", "tabId": 7 })).await;
        let (id, p) = ext.expect_request("open").await;
        assert_eq!(p["site"], "hark"); assert_eq!(p["url"], "https://hark.com/chat"); assert_eq!(p["active"], false);
        ext.answer(&id, json!({ "tabId": 11 })).await;
        // A repeated identical tabs event re-claims nothing (idempotent, no chatter).
        ext.send(json!({ "event": "tabs", "params": { "tabs": [
            { "tabId": 7, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 5, "marked": true },
            { "tabId": 11, "url": "https://hark.com/chat", "title": "hark", "active": false, "lastAccessed": 6, "marked": true } ] } })).await;
        let h = call(&reg, "eval", json!({ "expression": "1+1" }), Duration::from_secs(5));
        let (id, p) = ext.expect_request("eval").await;
        assert_eq!(p, json!({ "site": "muse", "expression": "1+1" }));
        ext.answer(&id, json!({ "value": 2 })).await;
        assert_eq!(h.await.unwrap().unwrap(), json!({ "value": 2 }));
        // tab navigated -> page event on the site key + claim url moves
        let mut rx = reg.bus.as_ref().unwrap().subscribe();
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 7, "change": "navigated", "url": "https://muse.ai/thread/def" } })).await;
        let (kind, ev) = rx.recv().await.unwrap();
        assert_eq!(kind, "page"); assert_eq!(ev["site"], "muse"); assert_eq!(ev["kind"], "navigated");
        assert_eq!(reg.status_json()["browsers"][0]["claims"]["muse"], "https://muse.ai/thread/def");
        // A `closed` for some other tab (the previous page of a claim switch) leaves the current claim alone;
        // one for the claimed tab clears it.
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 99, "change": "closed", "url": "https://muse.ai/thread/old" } })).await;
        assert_eq!(reg.status_json()["browsers"][0]["claims"]["muse"], "https://muse.ai/thread/def");
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 7, "change": "closed", "url": "https://muse.ai/thread/def" } })).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        *reg.status_cache.lock() = None; // the console polls every 2 s; events do not bust the cache
        assert!(reg.status_json()["browsers"][0]["claims"].get("muse").is_none());
        // Error frames map to ExtError codes; a late answer to a timed-out call is dropped, not a panic.
        let h = call(&reg, "navigate", json!({ "url": "https://muse.ai/thread/zzz" }), Duration::from_secs(5));
        let (id, _) = ext.expect_request("navigate").await;
        ext.send(json!({ "id": id, "ok": false, "error": { "code": "timeout", "message": "timed out after 30000 ms waiting for page" } })).await;
        let e = h.await.unwrap().unwrap_err();
        assert_eq!(e.code, "timeout"); assert!(e.to_browse("navigate").tab_hung);
        let h = call(&reg, "eval", json!({ "expression": "slow()" }), Duration::from_millis(150));
        let (id, _) = ext.expect_request("eval").await;
        assert_eq!(h.await.unwrap().unwrap_err().code, "timeout");
        ext.answer(&id, json!({ "value": "late" })).await;
        // The late answer is dropped (no pending entry) and the connection keeps working.
        let h = call(&reg, "eval", json!({ "expression": "2+2" }), Duration::from_secs(5));
        let (id, _) = ext.expect_request("eval").await;
        assert!(id != "h-1" && id.starts_with("h-"));
        ext.answer(&id, json!({ "value": 4 })).await;
        assert_eq!(h.await.unwrap().unwrap(), json!({ "value": 4 }));
    }

    #[tokio::test]
    async fn wrong_origin_is_403_and_bad_token_is_refused() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let err = Ext::connect(addr, "edge-x", &tok.key, Some("chrome-extension://someotherextensionid0000")).await.err().expect("403");
        assert!(err.to_string().contains("403"), "{err}");
        let (mut ext, _) = Ext::connect(addr, "edge-x", "deadbeef", Some(ORIGIN)).await.unwrap();
        ext.hello("deadbeef", 1).await;
        let f = ext.recv().await;
        assert_eq!(f["ok"], false); assert_eq!(f["error"]["code"], "unauthorized");
        assert_eq!(ext.recv_close().await, CLOSE_UNAUTHORIZED);
        assert!(!reg.connected());
        // proto too new for this hub
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, PROTO_VERSION + 1).await;
        let f = ext.recv().await;
        assert_eq!(f["error"]["code"], "proto_mismatch");
        assert_eq!(ext.recv_close().await, CLOSE_PROTO_MISMATCH);
        // first frame not hello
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
        a.hello(&t1.key, 1).await; assert_eq!(a.recv().await["ok"], true);
        // Another token, same browser label: refused, the first connection stays.
        let (mut b, _) = Ext::connect(addr, "edge-x", &t2.key, Some(ORIGIN)).await.unwrap();
        b.hello(&t2.key, 1).await;
        assert_eq!(b.recv().await["error"]["code"], "duplicate_browser");
        assert_eq!(b.recv_close().await, CLOSE_DUPLICATE);
        assert!(reg.connected());
        // Same token, same browser: the old socket is closed with 4001, the new one owns the claims.
        let (mut c, _) = Ext::connect(addr, "edge-x", &t1.key, Some(ORIGIN)).await.unwrap();
        c.hello(&t1.key, 1).await; assert_eq!(c.recv().await["ok"], true);
        assert_eq!(a.recv_close().await, CLOSE_SUPERSEDED);
        assert_eq!(reg.conn("edge-x").unwrap().generation + 1, reg.generation.load(Ordering::SeqCst));
        // The token is now bound to edge-x: another browser label presenting it is refused.
        let (mut d, _) = Ext::connect(addr, "vivaldi-y", &t1.key, Some(ORIGIN)).await.unwrap();
        d.hello(&t1.key, 1).await;
        assert_eq!(d.recv().await["error"]["code"], "unauthorized");
        // Revoking the token closes the live connection (4003) and persists the removal.
        assert!(reg.revoke_token(&t1.id).unwrap());
        assert_eq!(c.recv_close().await, CLOSE_UNAUTHORIZED);
        assert!(reg.tokens().iter().all(|t| t.id != t1.id));
        let yaml = std::fs::read_to_string(reg.cfg_path.lock().clone().unwrap()).unwrap();
        assert!(yaml.contains("second") && !yaml.contains("first"), "config.yaml keeps the other token only");
    }

    #[tokio::test]
    async fn ping_pong_keeps_the_socket_and_silence_closes_it() {
        let (reg, _g) = registry(Duration::from_millis(80));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, 1).await;
        assert_eq!(ext.recv().await["result"]["pingIntervalMs"], 80);
        // Keep answering pings for ~600 ms: the connection stays up.
        let t0 = Instant::now();
        while t0.elapsed() < Duration::from_millis(600) { ext.expect_event("ping").await; ext.send(json!({ "event": "pong", "params": {} })).await; }
        assert!(reg.conn("edge-x").is_some(), "pong answers keep the hub from timing the socket out");
        // Then go silent: 3 x interval without any frame -> the hub closes with 4000 and drops the browser.
        assert_eq!(ext.recv_close().await, CLOSE_PING_TIMEOUT);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(reg.conn("edge-x").is_none());
        assert!(!reg.connected());
        let e = reg.call("edge-x", "muse", "eval", json!({ "expression": "1" }), Duration::from_secs(1)).await.err().unwrap();
        assert_eq!(e.code, "not_connected"); assert!(e.to_browse("eval").relay_down);
    }

    #[tokio::test]
    async fn wait_connected_times_out_with_a_hint() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let e = reg.wait_connected(Duration::from_millis(300)).await.err().unwrap();
        assert!(e.to_string().contains("edge-x") && e.to_string().contains("配对链接"), "{e}");
    }
}
