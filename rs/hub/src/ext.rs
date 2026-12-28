//! Dedicated-extension driver, hub side — `docs/ext-protocol.md` v3 (issue #4; v1/v2 extensions
//! still accepted, recover_runtime debugger sleep fallback is v3, §11).
//!
//! The MV3 extension in `extension/` opens one loopback WebSocket per browser to `/api/ext` (same port and
//! console as everything else; no new listener — the upgrade request is checked for the extension's Origin and
//! the first frame carries the extension token). From then on the hub sends requests (`h-<n>` ids) and the
//! extension answers plus sends events (`tabs`, `tab`, `page`, `attach`, `pong`).
//!
//! Pairing is automatic (protocol §2.1): an unpaired extension connects to the default/last hub address and
//! sends `pair_request` (browser kind, extension version, random request id, no token); the request waits as
//! a pending card in the console (source IP shown, rate-limited, expiring), and only a console confirmation
//! mints a token, delivered over that same connection. There is no pairing link to paste any more; tokens
//! issued by the old link flow keep working unchanged.
//!
//! This module owns the token store (config `extension.tokens`), the
//! connection registry (one per browserId; a same-token reconnect supersedes the old socket with close 4001,
//! a different token for the same browserId is refused as `duplicate_browser`), claim allocation per
//! (browser, site) from every `tabs` event, and request/response correlation with hub-side deadlines.
//! `browse::Browse` routes the adapters' relay-shaped calls here when `driver: extension`; the adapters
//! themselves do not change.
//!
//! Two shapes of status: [`ExtRegistry::console_json`] carries the token list and pending pair requests and
//! is served only on the console-token route `GET /api/ext`; [`ExtRegistry::status_json`] is what
//! `/api/status` exposes and therefore carries neither.
use crate::browse::BrowseError;
use crate::config::{expand_browser_id, machine_name, valid_browser_id, valid_family, Config, ExtensionCfg, ExtTokenCfg, BROWSER_PRODUCTS};
use crate::util::{ct_eq, rand_hex, tab_id_of, url_host, LogLimiter};
use crate::hub::Bus;
use crate::types;
use anyhow::{anyhow, Result};
use futures::{SinkExt, StreamExt};
use hyper::header::HeaderMap;
use hyper::{Request, Response, StatusCode};
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, Notify};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::Message;

pub const PROTO_VERSION: u64 = 3;
// Hub -> extension WS ping every 5 s; either side declares the
// connection dead after 3x with no frame (15 s). This only proves
// connection liveness, never muse runtime/page health.
pub const PING_INTERVAL_MS: u64 = 5_000;
/// One deadline for the whole handshake (upgrade + first frame), protocol §2.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
/// Close codes on top of the protocol's 4001 (superseded): 4003 token refused/revoked, 4004 proto_mismatch,
/// 4005 duplicate_browser, 4000 liveness timeout.
pub const CLOSE_SUPERSEDED: u16 = 4001;
pub const CLOSE_UNAUTHORIZED: u16 = 4003;
pub const CLOSE_PROTO_MISMATCH: u16 = 4004;
pub const CLOSE_DUPLICATE: u16 = 4005;
pub const CLOSE_PING_TIMEOUT: u16 = 4000;
/// Pairing outcomes (§2.1): token delivered, console rejected / request expired, rate-limited.
pub const CLOSE_PAIRED: u16 = 4006;
pub const CLOSE_PAIR_REJECTED: u16 = 4007;
pub const CLOSE_PAIR_RATE_LIMITED: u16 = 4008;
/// A pending pair request waits this long for the console to confirm, then expires (the extension
/// re-requests after a backoff, so the card comes back rather than the browser staying unpaired forever).
pub const PAIR_TTL: Duration = Duration::from_secs(600);
/// Pending-card flood guards: the Origin check stops web pages, but any local process can set that header,
/// so unauthenticated pair requests are capped in total and per minute per source IP. There is no
/// per-IP pending cap: behind a virtual NIC / NAT several hosts share one source IP, and capping by
/// IP would block legitimate browsers (identity is the persisted requestId, never the source IP).
pub const MAX_PENDING_PAIRS: usize = 8;
pub const MAX_PAIR_ATTEMPTS_PER_MIN: usize = 12;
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
        // Eval cap is only a ceiling: the caller's deadline (30 s for
        // read-mostly page JS, 120 s for download phases) governs, and is
        // sent to the extension as deadlineMs so its dispatch timer matches
        // instead of firing at a fixed 120 s long after the hub gave up.
        "eval" => 120_000,
        "upload" | "upload_commit" => 120_000,
        "upload_begin" | "upload_chunk" => 30_000,
        "snapshot" | "click" | "fill" => 60_000,
        "press" | "navigate" | "reload" => 30_000,
        "recover_runtime" => 45_000,
        "open" => 15_000,
        "prune" => 10_000,
        _ => 5_000,
    }
}
/// Remove auto-provisioned site keys from the config `tabs` map; a tab whose value the user changed
/// away from the family name is theirs now and stays. Returns whether anything was removed.
/// Extension-reported tab favicon, accepted only from the site's own
/// host (hark.com/favicon.ico is 401 unauthenticated, so the console
/// cannot fetch it directly; the logged-in tab's favIconUrl can).
fn valid_favicon(url: Option<&str>, family: Option<&str>) -> Value {
    let host = match family { Some("muse") => "muse.ai", Some("hark") => "hark.com", _ => return Value::Null };
    match url {
        Some(u) if u.len() <= 512 && url_host(u).as_deref() == Some(host) && u.starts_with("https://") => json!(u),
        _ => Value::Null,
    }
}

fn remove_auto_tabs(map: &mut serde_yaml::Mapping, keys: &[String]) -> bool {
    let Some(tabs) = map.get_mut("tabs").and_then(|t| t.as_mapping_mut()) else { return false };
    let mut removed = false;
    for key in keys {
        let family = types::family_of(key);
        if tabs.get(key.as_str()).and_then(|v| v.as_str()) == Some(family) {
            tabs.remove(key.as_str());
            removed = true;
        }
    }
    removed
}

fn family_host(family: &str) -> Option<&'static str> {
    match family { "muse" => Some("muse.ai"), "hark" => Some("hark.com"), _ => None }
}
fn family_home(family: &str) -> Option<&'static str> {
    match family { "muse" => Some("https://muse.ai/"), "hark" => Some("https://hark.com/chat"), _ => None }
}
fn host_in_url(url: &str, host: &str) -> bool {
    url_host(url).as_deref() == Some(host)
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
    /// Issued and then lost (deadline/disconnect after the write, or
    /// the extension's own dispatch timeout): a write behind this may
    /// still land, so its outcome is unknown (P0-5). Answered errors
    /// (the extension refused) and never-sent errors stay false.
    pub unknown_outcome: bool,
    /// Deadline expired BEFORE the request was written (tab-chain queueing):
    /// the page was never contacted, so this is not a hung tab and must not
    /// trigger reopen/recover paths.
    pub queued: bool,
}
impl ExtError {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self { code: code.to_string(), message: message.into().chars().take(500).collect(), sent: false, unknown_outcome: false, queued: false }
    }
    /// Hub-generated: no connection for that browser, the request was never written.
    pub fn not_connected(browser: &str) -> Self {
        Self::new("not_connected", format!("专用扩展未连接（浏览器 {browser}）：请在浏览器里加载扩展，并在 hub 控制台确认配对"))
    }
    /// Hub-generated: the socket went away after the request was written (supersede, revoke, liveness).
    pub fn disconnected(browser: &str) -> Self {
        let mut e = Self::new("disconnected", format!("专用扩展连接已断开（浏览器 {browser}），请求结果未知"));
        e.sent = true;
        e.unknown_outcome = true;
        e
    }
    /// `timeout` is tab_hung; so is `internal` whose message says the renderer or frame died (§9 mapping
    /// column). `not_connected` is relay_down (the adapters wait for the driver to come back).
    pub fn to_browse(&self, tool: &str) -> BrowseError {
        let m = self.message.to_ascii_lowercase();
        let tab_hung = (self.code == "timeout" && !self.queued)
            || (self.code == "internal" && (m.contains("target closed") || m.contains("renderer") || m.contains("is busy")));
        BrowseError { tool: tool.to_string(), message: format!("{}: {}", self.code, self.message), relay_down: self.code == "not_connected", tab_hung, unknown_outcome: self.unknown_outcome }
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

/// The console's decision on a pending pair request, delivered to the socket task holding that connection.
/// `ack` reports whether the extension confirmed with `pair_ack` after persisting the token (§2.1);
/// a token the extension never stored is rolled back rather than left bound to a name nobody can use.
enum PairDecision {
    Superseded,
    Approved { token: String, browser: String, ack: oneshot::Sender<bool> },
    Rejected { reason: &'static str },
}

/// One unauthenticated `pair_request` waiting for console confirmation (§2.1). Holds no token: the token is
/// minted only on approval. `suggested_name` is the console card's editable default (`edge-<machine>`).
struct PendingPair {
    id: String,
    request_id: String,
    browser_kind: String,
    ext_version: String,
    source_ip: IpAddr,
    suggested_name: String,
    created_at_ms: i64,
    expires_at: Instant,
    tx: tokio::sync::mpsc::UnboundedSender<PairDecision>,
}

enum Out {
    Text(String),
    Close(u16, String),
}

enum SendRefused {
    TooLarge,
    Closed,
}

// A confirmed tab switch on the same socket also invalidates pending recovery.
// A -> B -> A must not resurrect the first A's results. Never send the epoch to Chrome.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct ConfirmedClaim { tab_id: i64, epoch: u64 }
static NEXT_CLAIM_EPOCH: AtomicU64 = AtomicU64::new(1);
/// One live connection (= one browser). Every field is shared; clones are handles to the same socket.
#[derive(Clone)]
pub struct Conn {
    pub browser_id: Arc<str>,
    pub token_id: Arc<str>,
    pub generation: u64,
    pub ext_version: Arc<str>,
    pub proto_version: u64,
    pub connected_at: Instant,
    /// TCP peer of this connection: loopback = browser on the hub machine (upload paths are local);
    /// anything else is a LAN browser whose filesystem the hub's temp paths do not exist on (§4).
    pub peer_ip: IpAddr,
    tx: tokio::sync::mpsc::UnboundedSender<Out>,
    pending: Arc<Mutex<HashMap<String, oneshot::Sender<std::result::Result<Value, ExtError>>>>>,
    next_id: Arc<AtomicU64>,
    /// Last `tabs` payload (array), the family -> url claims this hub believes in, and the tab id claimed.
    pub tabs: Arc<Mutex<Vec<Value>>>,
    pub claims: Arc<Mutex<HashMap<String, String>>>,
    pub claim_tab: Arc<Mutex<HashMap<String, i64>>>,
    /// Extension-acknowledged claims (family -> tabId). claim_tab is
    /// optimistic allocation intent; page methods gate on THIS, so a
    /// register-time probe can never eval before the claim lands
    /// (April 2026-12-25 h-1 not_claimed).
    claim_confirmed: Arc<Mutex<HashMap<String, ConfirmedClaim>>>,
    /// In-flight claim allocation (family -> (tabId,url)): repeated
    /// tabs events / reallocate must not emit duplicate claim frames.
    claim_inflight: Arc<Mutex<HashMap<String, (i64, String)>>>,
    claim_notify: Arc<Notify>,
    pub attached: Arc<Mutex<Vec<String>>>,
    tabs_seen: Arc<Mutex<bool>>,
    last_rx: Arc<Mutex<Instant>>,
    /// Families with an `open` in flight (family -> started): a home claim
    /// with no claim_tab yet is "opening", not "needs reopening", until this
    /// goes stale.
    opening: Arc<Mutex<HashMap<String, Instant>>>,
}

// A caller can be dropped by a higher-level deadline or a superseding connection
// before Conn::call's own timeout runs. Never keep its sender until disconnect.
struct PendingCall<'a> { conn: &'a Conn, id: &'a str }
impl Drop for PendingCall<'_> {
    fn drop(&mut self) { self.conn.pending.lock().remove(self.id); }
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
            let mut e = ExtError::new("timeout", format!("queued: deadline expired before {method} was sent (tab busy/queueing); page not contacted"));
            e.queued = true;
            return Err(e);
        }
        let budget_ms = deadline.duration_since(Instant::now()).as_millis();
        let id = format!("h-{}", self.next_id.fetch_add(1, Ordering::SeqCst));
        let (tx, rx) = oneshot::channel();
        self.pending.lock().insert(id.clone(), tx);
        let _pending = PendingCall { conn: self, id: &id };
        match self.send_text(&json!({ "id": id, "method": method, "params": params, "deadlineMs": budget_ms }).to_string()) {
            Ok(()) => {}
            Err(SendRefused::TooLarge) => return Err(ExtError::new("too_large", format!("{method}: request frame exceeds the 1 MiB hub -> extension cap"))),
            Err(SendRefused::Closed) => return Err(ExtError::not_connected(&self.browser_id)),
        }
        match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => Err(ExtError::disconnected(&self.browser_id)),
            Err(_) => {
                // PendingCall (dropped on any exit from call) already removed the entry; a timeout after
                // dispatch means sent + outcome unknown (P0-5): never auto-repeated.
                let mut e = ExtError::new("timeout", format!("timed out after {budget_ms} ms waiting for page ({method})"));
                e.sent = true; // the request was dispatched; timeout does not imply that it did not run
                e.unknown_outcome = true;
                Err(e)
            }
        }
    }
    fn mark_claim_confirmed(&self, family: &str, tab_id: i64) {
        {
            let mut confirmed = self.claim_confirmed.lock();
            if confirmed.get(family).map(|c| c.tab_id) != Some(tab_id) {
                confirmed.insert(family.to_string(), ConfirmedClaim {
                    tab_id, epoch: NEXT_CLAIM_EPOCH.fetch_add(1, Ordering::Relaxed),
                });
            }
            self.claim_tab.lock().insert(family.to_string(), tab_id);
        }
        self.claim_inflight.lock().remove(family);
        self.claim_notify.notify_waiters();
    }
    fn recovery_claim(&self, family: &str) -> Option<ConfirmedClaim> {
        let c = self.claim_confirmed.lock().get(family).copied()?;
        (self.claim_tab.lock().get(family) == Some(&c.tab_id)).then_some(c)
    }
    pub fn recovery_epoch(&self, family: &str) -> Option<u64> {
        self.recovery_claim(family).map(|c| c.epoch)
    }
    fn clear_claim_state(&self, family: &str) {
        self.claim_confirmed.lock().remove(family);
        self.claim_inflight.lock().remove(family);
        self.claim_notify.notify_waiters();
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
    fn spawn_call(&self, method: &'static str, params: Value, on_done: impl FnOnce(std::result::Result<Value, ExtError>) + Send + 'static) {
        let this = self.clone();
        tokio::spawn(async move {
            let r = this.call(method, params, Instant::now() + Duration::from_millis(ext_cap_ms(method))).await;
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

/// What one config write changed beyond the token list: pair approval auto-provisions sites/driver
/// (unless an explicit non-extension `driver:` says otherwise), rollback/revoke undo exactly those
/// auto items. `changed` = config changed (sites hot-reload; kept for rollback bookkeeping).
#[derive(Clone, Default)]
struct Provision {
    changed: bool,
    added_tabs: Vec<String>,
    /// Bare template sites auto-removed as ghosts (see persist Paired).
    removed_tabs: Vec<String>,
    driver_added: bool,
    /// Explicit non-extension driver in config (`browse`, `cdp`, …): pairing provisioned nothing.
    explicit_driver: Option<String>,
}

enum PersistOp {
    /// Token list only (hello bind, test token).
    Plain,
    /// Pair approval for this node name: auto-provision unless explicit driver.
    Paired(String),
    /// Delivery failed after approval: undo that approval's auto tabs/driver.
    Rollback(Provision),
    /// Token revoked: drop that browser's auto tabs; the last browser also drops `driver: extension`.
    Revoke { browser: Option<String>, last: bool },
    /// Node renamed in console: rewrite tabs keys/autoTabs/localBrowsers/defaultBrowser.
    Rename { old: String, new: String },
}

pub struct ExtRegistry {
    pub log: Arc<dyn Fn(String) + Send + Sync>,
    pub bus: Option<Arc<Bus>>,
    pub on_call: Option<Arc<dyn Fn(&str, &str, u64, bool, Option<&str>) + Send + Sync>>,
    tokens: Mutex<Vec<ExtTokenCfg>>,
    /// Auto-provisioned site keys / driver flag (config `extension.autoTabs` / `autoDriver`): provenance
    /// so rollback and revoke remove only what pairing added, never hand-written config.
    auto_tabs: Mutex<Vec<String>>,
    auto_driver: Mutex<bool>,
    /// Raw `driver:` string in config.yaml as last read/written (None = unset or non-string); the
    /// console guide needs it to tell "explicit browse" from "restart pending". Console-only.
    config_driver: Mutex<Option<String>>,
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
    pending_pairs: Mutex<Vec<PendingPair>>,
    pair_attempts: Mutex<HashMap<IpAddr, VecDeque<Instant>>>,
    pub pair_ttl: Mutex<Duration>,
    /// `extension.localBrowsers`: explicit same-filesystem marking for the
    /// path upload fast path (never inferred from a loopback peer).
    local_browsers: Mutex<Vec<String>>,
    /// Claim/open failure backoff per (browser, family): (attempts, next try).
    claim_retry: Mutex<HashMap<String, (u32, Instant)>>,
    log_limiter: LogLimiter,
    /// Fired (browser) after a connection registers: deferred prune补跑.
    pub on_register: Mutex<Option<Arc<dyn Fn(String) + Send + Sync>>>,
    /// Fired (browser, family) after claim/open succeeds: hub must
    /// fresh-probe at once — register-time probes can race ahead of
    /// the claim, fail not_claimed, and back off for minutes while
    /// nobody re-probes (April 2026-12-25: ~8 min no muse eval).
    pub on_claim: Mutex<Option<Arc<dyn Fn(String, String) + Send + Sync>>>,
    /// Fired after pairing/revoke/rename changed the site set: the hub
    /// rebuilds adapters from config.yaml live (no restart).
    pub on_sites_changed: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    /// init() ran once: later inits (config PUT) must not overwrite live
    /// tokens/provenance with the file's possibly-stale copy.
    initialized: Mutex<bool>,
    self_weak: Mutex<Option<std::sync::Weak<Self>>>,
    /// The hub's bundled extension folder (<root>/extension): a connected extension older than its
    /// manifest is asked to reload itself (once per hub process per browser, see `maybe_auto_reload`).
    pub extension_dir: Mutex<Option<PathBuf>>,
    auto_reloaded: Mutex<std::collections::HashSet<String>>,
    /// How long pair_session waits for the extension's `pair_ack` after `pair_result` (§2.1). Tests shrink it.
    pub pair_ack_timeout: Mutex<Duration>,
}

impl ExtRegistry {
    pub fn new(log: Arc<dyn Fn(String) + Send + Sync>, bus: Option<Arc<Bus>>) -> Arc<Self> {
        Arc::new_cyclic(|weak| Self {
            log, bus, on_call: None,
            tokens: Mutex::new(Vec::new()), auto_tabs: Mutex::new(Vec::new()), auto_driver: Mutex::new(false),
            config_driver: Mutex::new(None), cfg_path: Mutex::new(None), port: Mutex::new(3220), driver: Mutex::new("browse".into()),
            register_lock: tokio::sync::Mutex::new(()), persist_lock: parking_lot::Mutex::new(()),
            conns: Mutex::new(HashMap::new()), sites: Mutex::new(Vec::new()), last_urls: Mutex::new(HashMap::new()),
            status_cache: Arc::default(), generation: AtomicU64::new(1), ping_interval: Mutex::new(Duration::from_millis(PING_INTERVAL_MS)),
            pending_pairs: Mutex::new(Vec::new()), pair_attempts: Mutex::new(HashMap::new()), pair_ttl: Mutex::new(PAIR_TTL), pair_ack_timeout: Mutex::new(Duration::from_secs(8)),
            local_browsers: Mutex::new(Vec::new()), claim_retry: Mutex::new(HashMap::new()), log_limiter: LogLimiter::default(),
            on_register: Mutex::new(None), on_claim: Mutex::new(None), on_sites_changed: Mutex::new(None), initialized: Mutex::new(false),
            self_weak: Mutex::new(Some(weak.clone())),
            extension_dir: Mutex::new(None), auto_reloaded: Mutex::new(std::collections::HashSet::new()),
        })
    }

    /// Hub self-update staged a newer `extension/` folder: ask the connected extension to reload itself
    /// from disk (its `reload_extension` method = the edge://extensions "Reload" button; the fixed manifest
    /// key keeps the id, the pairing token lives in chrome.storage). Once per hub process per browser, and
    /// only when the connected version is older than the bundled manifest — an extension loaded from some
    /// other folder stays old and the console banner stays. An extension without the method (pre-0.4.39)
    /// answers unknown_method: logged as "请在扩展页手动刷新".
    pub fn maybe_auto_reload(self: &Arc<Self>, conn: &Arc<Conn>) {
        let Some(dir) = self.extension_dir.lock().clone() else { return };
        let bundled = std::fs::read_to_string(dir.join("manifest.json")).ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .and_then(|m| m["version"].as_str().map(String::from));
        let Some(bundled) = bundled else { return };
        if crate::update::cmp_version(&conn.ext_version, &bundled) != std::cmp::Ordering::Less { return; }
        if !self.auto_reloaded.lock().insert(conn.browser_id.to_string()) { return; }
        let Some(weak) = self.self_weak.lock().clone() else { return };
        let browser = conn.browser_id.to_string();
        let from = conn.ext_version.to_string();
        tokio::spawn(async move {
            // Let hello/tabs/claim settle before the SW reloads and reconnects.
            tokio::time::sleep(Duration::from_secs(3)).await;
            let Some(reg) = weak.upgrade() else { return };
            let family = reg.sites.lock().iter().find(|s| s.browser == browser).map(|s| s.family.clone()).unwrap_or_else(|| "muse".into());
            let deadline = Instant::now() + Duration::from_secs(10);
            match reg.call(&browser, &family, "reload_extension", json!({}), deadline).await {
                Ok(_) => (reg.log)(format!("ext: 浏览器 {browser} 的扩展 {from} 旧于 hub 自带 {bundled}，已通知其重新加载（{dir}）", dir = dir.display())),
                Err(e) => (reg.log)(format!("ext: 浏览器 {browser} 的扩展 {from} 旧于 hub 自带 {bundled}，自动重新加载失败：{e}；请在扩展页手动刷新")),
            }
        });
    }

    /// Rate-limited log line (1/min per key) for extension-driven spam paths.
    fn log_limited(&self, key: &str, msg: String) {
        if self.log_limiter.allow(key, Duration::from_secs(60)) { (self.log)(msg); }
    }
    /// The config.yaml write lock, shared with the console's PUT /api/config:
    /// a config save and an ext persist must never interleave (the save would
    /// resurrect a revoked token or drop a just-minted one).
    pub fn config_lock(&self) -> parking_lot::MutexGuard<'_, ()> { self.persist_lock.lock() }

    /// Tokens + site bindings from config (startup, and after a console config save). A site whose browser
    /// cannot be resolved (`defaultBrowser` missing and no `@suffix`) is unbound and shows up nowhere here.
    /// `port` is the port actually listened on (env override included), reported so the console can show the
    /// address an unpaired extension should reach; `driver`
    /// is only reported. Two sites of one family in one browser (`muse` and `muse@x` on the same browser) are
    /// one claim: the first binding wins and the other gets a log line.
    pub fn init(&self, cfg: &Config, cfg_path: PathBuf, port: u16, driver: &str) {
        // Only the FIRST init seeds tokens/provenance from the file. A later
        // init (console config PUT) re-reads a file that may predate a mint /
        // revoke that happened while the save was in flight; overwriting the
        // live list would resurrect revoked tokens or drop live ones. The
        // registry owns this section (overlay_managed_sections in web.rs).
        let first = !std::mem::replace(&mut *self.initialized.lock(), true);
        if first {
            *self.tokens.lock() = cfg.extension.as_ref().map(|e| e.tokens.clone()).unwrap_or_default().into_iter().filter(|t| !t.key.trim().is_empty()).collect();
            *self.auto_tabs.lock() = cfg.extension.as_ref().map(|e| e.auto_tabs.clone()).unwrap_or_default();
            *self.auto_driver.lock() = cfg.extension.as_ref().is_some_and(|e| e.auto_driver);
        }
        *self.local_browsers.lock() = cfg.extension.as_ref().map(|e| e.local_browsers.iter().map(|b| expand_browser_id(b)).collect()).unwrap_or_default();
        *self.config_driver.lock() = cfg.driver.clone();
        *self.cfg_path.lock() = Some(cfg_path);
        *self.port.lock() = port;
        *self.driver.lock() = driver.to_string();
        let mut sites: Vec<SiteBinding> = Vec::new();
        for (site, _) in cfg.tabs.iter() {
            let family = types::family_of(site).to_string();
            if !valid_family(&family) {
                (self.log)(format!("ext: 站点 {} 的 family {family} 不是 muse/hark，已忽略（检查 config.yaml tabs 键）", sanitize_for_log(site, 64)));
                continue;
            }
            let Some(b) = cfg.browser_id_for(site) else {
                (self.log)(format!("ext: 站点 {site} 没有可解析的浏览器（无 @后缀 且 defaultBrowser 为空），不走扩展"));
                continue;
            };
            if !valid_browser_id(&b) {
                (self.log)(format!("ext: 站点 {site} 的浏览器名 {} 不合法（只能 [a-z0-9._-] 且 ≤64），已忽略", sanitize_for_log(&b, 64)));
                continue;
            }
            // Node model: in extension mode a site exists only for a node
            // that came in through extension-initiated pairing + hub
            // confirmation (a bound token). Config alone never creates a
            // node: bare template sites / defaultBrowser expansion to an
            // unpaired browser are ghosts and register nowhere.
            if cfg.driver_is_extension() && !self.tokens.lock().iter().any(|t| t.browser.as_deref() == Some(b.as_str())) {
                continue;
            }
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
    /// The whole managed `extension:` section (tokens + auto-provision provenance), for the console
    /// config overlay: a config save must not drop the markers or resurrect revoked tokens.
    pub fn extension_cfg(&self) -> ExtensionCfg {
        ExtensionCfg { tokens: self.tokens(), auto_tabs: self.auto_tabs.lock().clone(), auto_driver: *self.auto_driver.lock(), local_browsers: self.local_browsers.lock().clone() }
    }
    fn fire_sites_changed(&self) { if let Some(f) = self.on_sites_changed.lock().clone() { f(); } }
    /// Live pending pair requests (restart guard: restarting drops them; they re-request after).
    pub fn pending_count(&self) -> usize {
        let now = Instant::now();
        self.pending_pairs.lock().iter().filter(|p| p.expires_at > now).count()
    }
    /// Test-only since auto-pairing: production tokens are minted by `approve_pair` only.
    
#[cfg(test)]
    pub fn create_token(&self, label: &str) -> Result<ExtTokenCfg> {
        let t = ExtTokenCfg { id: rand_hex(8), label: label.trim().to_string(), key: rand_hex(32), created_at: now_ms(), browser: None, prev_browser: None };
        self.tokens.lock().push(t.clone());
        if let Err(e) = self.persist() { self.tokens.lock().retain(|x| x.id != t.id); return Err(e); }
        *self.status_cache.lock() = None;
        Ok(t)
    }
    /// Revoke: the browser connected with this token is closed (4003) and re-requests pairing. The
    /// browser's auto-provisioned tabs go with it (hand-written sites stay); revoking the LAST browser
    /// also removes `driver: extension` — back to Browse (driver unset, so a later pairing can
    /// auto-provision again) instead of an extension driver with nobody to drive. Under the
    /// registration lock so a hello that validated the token a moment ago cannot register after this.
    /// Returns `{ok, restartNeeded:false, lastBrowser, browser}` (hot reload); `ok:false` = no such token.
    pub async fn revoke_token(&self, id: &str) -> Result<Value> {
        let _g = self.register_lock.lock().await;
        let before = self.tokens.lock().clone();
        let Some(tok) = before.iter().find(|x| x.id == id).cloned() else { return Ok(json!({ "ok": false })) };
        let last = before.iter().filter(|x| x.id != id).count() == 0;
        self.tokens.lock().retain(|x| x.id != id);
        let out = match self.persist_op(PersistOp::Revoke { browser: tok.browser.clone(), last }) {
            Ok(p) => p,
            Err(e) => { *self.tokens.lock() = before; return Err(e); }
        };
        // Remove immediately, not just queue a close: a revoked browser must
        // stop receiving calls/events now, even if its socket never drains.
        let doomed: Vec<Arc<Conn>> = {
            let mut conns = self.conns.lock();
            let keys: Vec<String> = conns.iter().filter(|(_, c)| &*c.token_id == id).map(|(k, _)| k.clone()).collect();
            keys.iter().filter_map(|k| conns.remove(k)).collect()
        };
        for c in doomed { c.fail_all(ExtError::disconnected(&c.browser_id)); c.close(CLOSE_UNAUTHORIZED, "token revoked"); }
        *self.status_cache.lock() = None;
        self.fire_sites_changed();
        let _ = out;
        Ok(json!({ "ok": true, "restartNeeded": false, "lastBrowser": last, "browser": tok.browser }))
    }

    /// Rename a paired node (console 站点列表). Token, tabs keys, autoTabs,
    /// localBrowsers and defaultBrowser move together in one config write;
    /// the old name stays as `prevBrowser` so the extension (online or
    /// offline) syncs on its next hello via welcome.browserId. Sites
    /// hot-reload, so no restart is needed.
    pub async fn rename_node(&self, old: &str, new: &str) -> std::result::Result<Value, (StatusCode, String)> {
        let old = old.trim().to_ascii_lowercase();
        let new = new.trim().to_ascii_lowercase();
        if !valid_browser_id(&new) {
            return Err((StatusCode::BAD_REQUEST, "节点名只能含字母、数字、.、_、- 且不超过 64 字符".to_string()));
        }
        if BROWSER_PRODUCTS.contains(&new.as_str()) || new.ends_with("-this-computer") {
            return Err((StatusCode::BAD_REQUEST, format!("节点名 {new} 会被路由规则改写为本机浏览器名：请用完整节点名，如 {new}-<机器名>")));
        }
        if old == new { return Ok(json!({ "ok": true, "browser": new, "restartNeeded": false })); }
        let _g = self.register_lock.lock().await;
        let before = self.tokens.lock().clone();
        if before.iter().filter(|t| t.browser.as_deref() == Some(old.as_str())).count() > 1 {
            return Err((StatusCode::CONFLICT, format!("多个令牌绑定节点 {old}，先吊销多余令牌再改名")));
        }
        let Some(tok) = before.iter().find(|t| t.browser.as_deref() == Some(old.as_str())).cloned() else {
            return Err((StatusCode::NOT_FOUND, format!("节点 {old} 不存在（未配对）")));
        };
        if before.iter().any(|t| t.id != tok.id && (t.browser.as_deref() == Some(new.as_str()) || t.prev_browser.as_deref() == Some(new.as_str())))
            || self.conns.lock().get(&new).is_some_and(|c| &*c.token_id != tok.id)
            || self.pending_pairs.lock().iter().any(|p| p.suggested_name == new) {
            return Err((StatusCode::CONFLICT, format!("节点名 {new} 已被占用")));
        }
        {
            let mut ts = self.tokens.lock();
            let t = ts.iter_mut().find(|t| t.id == tok.id).unwrap();
            if t.label == old { t.label = new.clone(); } t.browser = Some(new.clone()); t.prev_browser = Some(old.clone());
        }
        if let Err(e) = self.persist_op(PersistOp::Rename { old: old.clone(), new: new.clone() }) {
            *self.tokens.lock() = before;
            return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }
        // Online browser: close normally (not 4001 superseded / 4003
        // unauthorized) so it reconnects at once, hellos with the old name,
        // and learns the new one from welcome.browserId.
        if let Some(c) = self.conns.lock().remove(&old) {
            c.fail_all(ExtError::disconnected(&old));
            c.close(1000, "node renamed");
        }
        // Claim/last-url bookkeeping follows the node.
        { let mut m=self.last_urls.lock(); if let Some(v)=m.remove(&old){ m.insert(new.clone(),v); } }
        for b in self.sites.lock().iter_mut() { if b.browser == old { b.browser = new.clone(); b.site = format!("{}@{}", b.family, new); } }
        *self.status_cache.lock() = None;
        (self.log)(format!("ext: 节点已改名 {old} -> {new}（站点列表已热更新）"));
        self.fire_sites_changed();
        Ok(json!({ "ok": true, "browser": new, "oldBrowser": old, "restartNeeded": false }))
    }

    /// Startup migration: template ghost sites (bare muse/hark + a
    /// defaultBrowser expanding to a never-paired browser) and the
    /// defaultBrowser key itself are removed when extension mode is in
    /// play. Bare sites whose browser IS paired convert to family@node.
    /// Returns true when config.yaml changed (caller reloads config).
    pub fn migrate_ghost_sites(&self, cfg: &Config, cfg_path: &std::path::Path) -> bool {
        let paired: std::collections::HashSet<String> = cfg.extension.as_ref().map(|e| e.tokens.iter().filter_map(|t| t.browser.clone()).collect()).unwrap_or_default();
        if !cfg.driver_is_extension() && paired.is_empty() { return false; }
        let Ok(text) = std::fs::read_to_string(cfg_path) else { return false };
        let Ok(mut root) = serde_yaml::from_str::<serde_yaml::Value>(&text) else { return false };
        let Some(map) = root.as_mapping_mut() else { return false };
        let default_browser = map.get("defaultBrowser").and_then(|d| d.as_str()).map(|d| expand_browser_id(d));
        let mut changed = false;
        if let Some(tabs) = map.get_mut("tabs").and_then(|t| t.as_mapping_mut()) {
            let keys: Vec<String> = tabs.keys().filter_map(|k| k.as_str().map(String::from)).collect();
            for k in keys {
                let fam = types::family_of(&k).to_string();
                if types::browser_of(&k).is_some() || !valid_family(&fam) { continue; }
                let is_template = tabs.get(k.as_str()).and_then(|v| v.as_str()) == Some(fam.as_str());
                if !is_template { continue; }
                match &default_browser {
                    Some(b) if paired.contains(b) => {
                        let nk = format!("{fam}@{b}");
                        if !tabs.contains_key(nk.as_str()) {
                            let v = tabs.remove(k.as_str()).unwrap();
                            tabs.insert(nk.into(), v); changed = true;
                        } else { tabs.remove(k.as_str()); changed = true; }
                    }
                    _ => { tabs.remove(k.as_str()); changed = true; }
                }
            }
        }
        if map.remove("defaultBrowser").is_some() { changed = true; }
        if !changed { return false; }
        let tmp = cfg_path.with_extension("yaml.tmp-ext");
        let ok = serde_yaml::to_string(&root).map(|y| std::fs::write(&tmp, y).and_then(|_| std::fs::rename(&tmp, cfg_path))).is_ok_and(|r| r.is_ok());
        if ok { (self.log)("ext: 已迁移清理默认/幽灵站点（节点只由扩展配对产生）".to_string()); }
        ok
    }

    // ---- auto-pairing (protocol §2.1): pending requests + console decision ----

    /// Default node name for the console card: `<kind>-<machine>` for a loopback browser (same machine as
    /// the hub, matching `browser_id_for`'s `<product>-<COMPUTERNAME>`). A remote browser's machine name
    /// is unknowable and its source IP is NOT an identity (virtual NIC / NAT: the address is a forwarding
    /// address, may change between reconnects, and may be shared by several hosts), so the suggestion is
    /// `<kind>-remote` — the user renames it on the card. Suffixed `-2`, `-3`… when already taken.
    fn suggested_pair_name(&self, kind: &str, ip: IpAddr, pending: &[PendingPair]) -> String {
        let base = if ip.is_loopback() {
            format!("{kind}-{}", machine_name())
        } else {
            format!("{kind}-remote")
        };
        let taken = |name: &str| {
            self.tokens.lock().iter().any(|t| t.browser.as_deref() == Some(name))
                || self.conns.lock().contains_key(name)
                || pending.iter().any(|p| p.suggested_name == name)
        };
        if !taken(&base) { return base; }
        (2..).map(|n| format!("{base}-{n}")).find(|n| !taken(n)).unwrap()
    }

    /// Register a `pair_request` as pending, or refuse it rate-limited. The confirmation gate is the
    /// security boundary; these caps only keep the console card list from being flooded.
    fn admit_pair(&self, request_id: &str, kind: &str, ext_version: &str, ip: IpAddr, tx: tokio::sync::mpsc::UnboundedSender<PairDecision>) -> std::result::Result<(String, String, Duration), (&'static str, String, u16)> {
        let now = Instant::now();
        // Rebind first, before any rate-limit accounting: a known requestId is
        // the same extension reconnecting (SW recycle / virtual-NIC path or
        // address change), not a new attempt. Identity is the persisted
        // requestId alone — the source IP is only the current TCP peer
        // (display + flood guard); behind a virtual NIC/NAT it may change
        // between reconnects or be shared by several hosts, so matching on
        // it minted a fresh card and stranded the console's card as stale.
        {
            let mut pending = self.pending_pairs.lock();
            pending.retain(|p| p.expires_at > now);
            if let Some(old) = pending.iter_mut().find(|p| p.request_id == request_id) {
                let ttl = *self.pair_ttl.lock();
                let old_tx = std::mem::replace(&mut old.tx, tx);
                old.browser_kind = kind.to_string();
                old.ext_version = ext_version.to_string();
                let ip_changed = old.source_ip != ip;
                old.source_ip = ip;
                old.expires_at = now + ttl;
                let out = (old.id.clone(), old.suggested_name.clone(), ttl);
                drop(pending);
                let _ = old_tx.send(PairDecision::Superseded);
                (self.log)(format!("ext: 配对请求重连（{kind}，连接来源 {ip}{}），沿用待确认卡片 {}", if ip_changed { "，来源地址已变" } else { "" }, out.1));
                return Ok(out);
            }
        }
        {
            let mut attempts = self.pair_attempts.lock();
            // Prune every IP, not just this one: the map must not grow without
            // bound over months of distinct source IPs. After this, it only
            // holds IPs that attempted within the last minute.
            attempts.retain(|_, q| {
                while q.front().is_some_and(|t| now.duration_since(*t) > Duration::from_secs(60)) { q.pop_front(); }
                !q.is_empty()
            });
            let q = attempts.entry(ip).or_default();
            if q.len() >= MAX_PAIR_ATTEMPTS_PER_MIN {
                return Err(("pair_rate_limited", "配对请求过于频繁，请稍后再试".to_string(), CLOSE_PAIR_RATE_LIMITED));
            }
            q.push_back(now);
        }
        let mut pending = self.pending_pairs.lock();
        pending.retain(|p| p.expires_at > now);
        if pending.len() >= MAX_PENDING_PAIRS {
            return Err(("pair_rate_limited", "待确认的配对请求过多，请先在 hub 控制台处理".to_string(), CLOSE_PAIR_RATE_LIMITED));
        }
        let suggested = self.suggested_pair_name(kind, ip, &pending);
        let ttl = *self.pair_ttl.lock();
        let id = rand_hex(8);
        pending.push(PendingPair {
            id: id.clone(), request_id: request_id.to_string(), browser_kind: kind.to_string(),
            ext_version: ext_version.to_string(), source_ip: ip, suggested_name: suggested.clone(),
            created_at_ms: now_ms(), expires_at: now + ttl, tx,
        });
        (self.log)(format!("ext: 收到配对请求（{kind} 扩展 {ext_version}，来源 {ip}，建议节点名 {suggested}），等待控制台确认"));
        if let Some(bus) = &self.bus { bus.log("info", format!("ext: {kind} 浏览器请求配对（来源 {ip}），在主界面顶部确认（或设置 → 专用扩展）")); }
        Ok((id, suggested, ttl))
    }

    fn remove_pending_pair(&self, id: &str) {
        self.pending_pairs.lock().retain(|p| p.id != id);
    }

    /// Socket dropped before a decision: keep the card for a grace window so
    /// the extension's reconnect (same requestId) rebinds it, and a console
    /// confirm in the gap waits for that rebind instead of 404ing. Only the
    /// socket currently bound to the card may grace it (a superseded socket
    /// exiting must not shorten the new socket's TTL).
    fn grace_pending_pair(&self, id: &str, tx: &tokio::sync::mpsc::UnboundedSender<PairDecision>) {
        let mut pairs = self.pending_pairs.lock();
        if let Some(p) = pairs.iter_mut().find(|p| p.id == id && p.tx.same_channel(tx)) {
            let grace = Instant::now() + Duration::from_secs(180);
            if p.expires_at > grace { p.expires_at = grace; }
        }
    }

    /// Console confirms: mint a token bound to the (possibly renamed) node name, persist it, then hand it
    /// to the waiting connection. Name conflicts keep the request pending so the user can rename and retry;
    /// a token that never reached the extension is rolled back.
    pub async fn approve_pair(&self, id: &str, name: &str) -> std::result::Result<Value, (StatusCode, String)> { self.approve_pair_from(id, name, None).await }

    pub async fn approve_pair_from(&self, id: &str, name: &str, request_id: Option<&str>) -> std::result::Result<Value, (StatusCode, String)> {
        // Node names are lowercase (suggested names and `browser_id_for` both
        // are): fold case here so `Edge-Dell` binds the name routing expects.
        let name = name.trim().to_ascii_lowercase();
        if !valid_browser_id(&name) {
            return Err((StatusCode::BAD_REQUEST, "节点名只能含字母、数字、.、_、- 且不超过 64 字符".to_string()));
        }
        // A bare product name or `x-this-computer` would be rewritten by
        // `browser_id_for` to `<product>-<hub machine>`, so a token bound to
        // the literal name could never be routed to. Refuse with the fix.
        if BROWSER_PRODUCTS.contains(&name.as_str()) || name.ends_with("-this-computer") {
            return Err((StatusCode::BAD_REQUEST, format!("节点名 {name} 会被路由规则改写为本机浏览器名，令牌将无法对上：请用完整节点名，如 {name}-<机器名> 或 edge-5")));
        }
        // Card clicked while its socket is in the disconnect grace: wait for
        // the extension to reconnect and rebind (alarms wake it within ~1min;
        // 25s covers the common backoff) rather than failing the confirm.
        for _ in 0..50 {
            let state = {
                let pairs = self.pending_pairs.lock();
                pairs.iter().find(|p| p.id == id).map(|p| p.tx.is_closed())
            };
            match state { Some(true) => tokio::time::sleep(Duration::from_millis(500)).await, _ => break }
        }
        let (pending, tok, provision) = {
            let _g = self.register_lock.lock().await;
            // Find + conflict-check + remove under one pending lock: a concurrent reject/expiry must not
            // shift the index and hand this token to a different waiting connection.
            let pending = {
                let mut pairs = self.pending_pairs.lock();
                // Stale card (console tab was backgrounded, request re-created):
                // fall back to the extension's persisted requestId — its actual
                // identity. Never fall back by source IP: behind a virtual
                // NIC/NAT several hosts share one source address (token could
                // land on the wrong browser) and one host's address can change.
                let pos = pairs.iter().position(|p| p.id == id).or_else(|| {
                    let rid = request_id?;
                    pairs.iter().position(|p| p.request_id == rid)
                }).ok_or((StatusCode::NOT_FOUND, "配对请求不存在或已过期：等扩展重新请求后刷新控制台再确认".to_string()))?;
                if self.tokens.lock().iter().any(|t| t.browser.as_deref() == Some(name.as_str())) || self.conns.lock().contains_key(&name) {
                    return Err((StatusCode::CONFLICT, format!("节点名 {name} 已被已配对的浏览器占用：在下方令牌列表吊销它，或换一个名字")));
                }
                pairs.remove(pos)
            };
            let tok = ExtTokenCfg { id: rand_hex(8), label: name.clone(), key: rand_hex(32), created_at: now_ms(), browser: Some(name.clone()), prev_browser: None };
            self.tokens.lock().push(tok.clone());
            let provision = match self.persist_op(PersistOp::Paired(name.clone())) { Ok(p) => p, Err(e) => {
                self.tokens.lock().retain(|x| x.id != tok.id);
                self.pending_pairs.lock().push(pending); // still confirmable once the config is fixed/writable
                return Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
            } };
            (pending, tok, provision)
        };
        // Deliver, retrying across a reconnect: cross-host, the extension SW
        // may be asleep / the socket half-open at confirm time, so the first
        // pair_result can vanish without pair_ack. Reinsert the card (same
        // requestId) and wait for the extension to rebind, then resend the
        // SAME token; only roll back if it never comes back.
        let mut pending = pending;
        let mut delivered = false;
        for attempt in 0..3 {
            let (ack_tx, ack_rx) = oneshot::channel();
            let sent = pending.tx.send(PairDecision::Approved { token: tok.key.clone(), browser: name.clone(), ack: ack_tx }).is_ok();
            let ack_budget = *self.pair_ack_timeout.lock() + Duration::from_secs(3);
            delivered = sent && matches!(tokio::time::timeout(ack_budget, ack_rx).await, Ok(Ok(true)));
            // Ack lost but the extension stored the token and already hello-ed:
            // that is delivery, on EVERY attempt including the last — rolling
            // back here would revoke a live browser's token under it.
            if !delivered && self.conn(&name).is_some_and(|c| &*c.token_id == tok.id) { delivered = true; }
            if delivered || attempt == 2 { break; }
            (self.log)(format!("ext: 配对令牌第 {} 次下发未确认（{}，来源 {}），等扩展重连重绑后重试", attempt + 1, name, pending.source_ip));
            let (dead_tx, dead_rx) = tokio::sync::mpsc::unbounded_channel::<PairDecision>();
            drop(dead_rx);
            pending.tx = dead_tx;
            pending.expires_at = Instant::now() + Duration::from_secs(180);
            self.pending_pairs.lock().push(PendingPair {
                id: pending.id.clone(), request_id: pending.request_id.clone(), browser_kind: pending.browser_kind.clone(),
                ext_version: pending.ext_version.clone(), source_ip: pending.source_ip,
                suggested_name: pending.suggested_name.clone(), created_at_ms: pending.created_at_ms,
                expires_at: pending.expires_at, tx: pending.tx.clone(),
            });
            let mut rebound = false;
            for _ in 0..40 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if self.conn(&name).is_some_and(|c| &*c.token_id == tok.id) { delivered = true; rebound = true; break; }
                let live = {
                    let mut pairs = self.pending_pairs.lock();
                    match pairs.iter().position(|x| x.id == pending.id && !x.tx.is_closed()) {
                        Some(pos) => Some(pairs.remove(pos)),
                        None => None,
                    }
                };
                if let Some(p2) = live { pending = p2; rebound = true; break; }
            }
            if delivered { break; }
            if !rebound {
                self.pending_pairs.lock().retain(|x| x.id != pending.id);
                break;
            }
        }
        // One last check under the registration lock before rollback: a hello
        // that raced the final ack wait is delivery, not failure.
        if !delivered {
            let _g = self.register_lock.lock().await;
            if self.conn(&name).is_some_and(|c| &*c.token_id == tok.id) {
                // Delivered via hello despite the lost ack: fall through.
            } else {
            // The extension never stored the token (socket died, or no pair_ack
            // after persisting): unbind the name again and undo the auto tabs/driver
            // this approval added, so a failed pairing leaves config as it was.
            self.tokens.lock().retain(|x| x.id != tok.id);
            // Close any half-registered connection using this token so it
            // cannot keep driving pages with a rolled-back credential.
            let doomed: Vec<Arc<Conn>> = {
                let mut conns = self.conns.lock();
                let keys: Vec<String> = conns.iter().filter(|(_, c)| &*c.token_id == tok.id).map(|(k, _)| k.clone()).collect();
                keys.iter().filter_map(|k| conns.remove(k)).collect()
            };
            for c in doomed { c.fail_all(ExtError::disconnected(&c.browser_id)); c.close(CLOSE_UNAUTHORIZED, "pairing rolled back"); }
            self.pending_pairs.lock().retain(|x| x.id != pending.id);
            if let Err(e) = self.persist_op(PersistOp::Rollback(provision.clone())) {
                // Memory rolled back but config.yaml still holds the token (and any
                // auto tabs/driver): it will resurrect on restart and keep the name
                // occupied. Say so loudly, with the token id, so it can be revoked by hand.
                let msg = format!("ext: 配对回滚保存失败（令牌 {} 节点 {name}）：重启后该令牌会从 config.yaml 回来并占着节点名，请到控制台令牌列表吊销它：{e}", tok.id);
                (self.log)(msg.clone());
                if let Some(bus) = &self.bus { bus.log("warn", msg); }
            }
            return Err((StatusCode::BAD_GATEWAY, "配对令牌未能送达扩展（连接已断开或未确认落盘），请等它重新请求".to_string()));
            }
        }
        // Delivered: no pending card may linger for this request.
        self.pending_pairs.lock().retain(|x| x.id != pending.id && x.request_id != pending.request_id);
        *self.status_cache.lock() = None;
        (self.log)(format!("ext: 配对确认，节点 {name}（来源 {}）", pending.source_ip));
        self.fire_sites_changed();
        Ok(json!({ "ok": true, "browser": name, "restartNeeded": false,
            "provisioned": provision.explicit_driver.is_none(), "explicitDriver": provision.explicit_driver,
            "addedTabs": provision.added_tabs, "removedTabs": provision.removed_tabs }))
    }

    /// Console rejects: the extension backs off long before re-requesting (§2.1), so this is not a ban —
    /// 重新配对 on its options page asks again at once.
    pub fn reject_pair(&self, id: &str) -> bool {
        let pending = {
            let mut pairs = self.pending_pairs.lock();
            let Some(pos) = pairs.iter().position(|p| p.id == id) else { return false };
            pairs.remove(pos)
        };
        let _ = pending.tx.send(PairDecision::Rejected { reason: "rejected" });
        (self.log)(format!("ext: 配对请求已拒绝（{}，来源 {}）", pending.browser_kind, pending.source_ip));
        true
    }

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
    fn persist(&self) -> Result<()> { self.persist_op(PersistOp::Plain).map(|_| ()) }

    /// One config write: the token list + auto-provision provenance, plus the op's tab/driver changes.
    /// On any error the in-memory provenance/driver state is restored, so memory never claims a config
    /// change the file does not have (callers restore the token list the same way).
    fn persist_op(&self, op: PersistOp) -> Result<Provision> {
        let _g = self.persist_lock.lock();
        let snap = (self.auto_tabs.lock().clone(), *self.auto_driver.lock(), self.config_driver.lock().clone(), self.local_browsers.lock().clone());
        match self.persist_op_inner(op) {
            Ok(p) => Ok(p),
            Err(e) => {
                *self.auto_tabs.lock() = snap.0;
                *self.auto_driver.lock() = snap.1;
                *self.config_driver.lock() = snap.2;
                *self.local_browsers.lock() = snap.3;
                Err(e)
            }
        }
    }

    fn persist_op_inner(&self, op: PersistOp) -> Result<Provision> {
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
        let mut out = Provision::default();
        // Raw driver as the file has it now; ops below may change it. A non-string driver is never
        // silently overwritten: pairing refuses (the user fixes the line), other ops leave it alone.
        let driver_val = map.get("driver").cloned();
        let mut final_driver: Option<String> = driver_val.as_ref().and_then(|v| v.as_str()).map(|x| x.to_string());
        match &op {
            PersistOp::Plain => {}
            PersistOp::Paired(paired) => {
                if let Some(v) = &driver_val {
                    if v.as_str().is_none() {
                        anyhow::bail!("config.yaml 的 driver 不是字符串，拒绝配对写入（不会静默覆盖）：改成 driver: extension / browse 或删掉该行后重试");
                    }
                }
                if let Some(t) = map.get("tabs") {
                    let Some(tabs) = t.as_mapping() else {
                        anyhow::bail!("config.yaml 的 tabs 不是映射，拒绝配对写入：修好 tabs 后重试");
                    };
                    if tabs.iter().any(|(k, v)| k.as_str().is_none() || v.as_str().is_none()) {
                        anyhow::bail!("config.yaml 的 tabs 键/值不是字符串，拒绝配对写入：修好 tabs 后重试");
                    }
                }
                if let Some(d) = map.get("defaultBrowser") {
                    if d.as_str().is_none() {
                        anyhow::bail!("config.yaml 的 defaultBrowser 不是字符串，拒绝配对写入：修好后重试");
                    }
                }
                let explicit = final_driver.as_deref().map(str::trim)
                    .filter(|d| !d.is_empty() && !d.eq_ignore_ascii_case("extension"))
                    .map(|d| d.to_string());
                if let Some(d) = explicit {
                    // Explicit browse (or an unknown driver, which behaves as browse): pairing still
                    // mints the token, but adds no tabs, sets no driver, needs no restart — and the
                    // result says so instead of promising sites that will never appear.
                    out.explicit_driver = Some(d);
                } else {
                    let default_browser = map.get("defaultBrowser").and_then(|v| v.as_str()).map(|x| x.to_string());
                    let tabs = map.entry("tabs".into()).or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
                    let tabs = tabs.as_mapping_mut().expect("tabs validated as a mapping above");
                    for family in ["muse", "hark"] {
                        // Covered = some site of this family already routes to this browser, with the
                        // same expansion routing uses: bare `muse` + `defaultBrowser: edge` covers
                        // `edge-<machine>`, as does `muse@edge` / `muse@edge-this-computer`.
                        let covered = tabs.keys().filter_map(|k| k.as_str()).any(|k| {
                            types::family_of(k) == family && match types::browser_of(k) {
                                Some(b) => expand_browser_id(b) == *paired,
                                None => default_browser.as_deref().is_some_and(|d| expand_browser_id(d) == *paired),
                            }
                        });
                        if !covered {
                            let key = format!("{family}@{paired}");
                            tabs.insert(key.clone().into(), family.into());
                            out.added_tabs.push(key.clone());
                            let mut auto = self.auto_tabs.lock();
                            if !auto.contains(&key) { auto.push(key); }
                        }
                    }
                    // Ghost default sites: the install template ships bare
                    // `muse`/`hark` + `defaultBrowser: <product>`, which expands
                    // to `<product>-<hub machine>` — a site the user never
                    // added. Once a real node is paired and covers the family
                    // via `@node`, a bare template site whose browser was
                    // never paired/connected is dead weight in the console:
                    // remove it. A bare site the user customized (value !=
                    // family) or whose browser IS paired stays.
                    {
                        let known: std::collections::HashSet<String> = self.tokens.lock().iter().filter_map(|t| t.browser.clone())
                            .chain(self.conns.lock().keys().cloned()).collect();
                        let ghosts: Vec<String> = tabs.iter().filter_map(|(k, v)| {
                            let (k, v) = (k.as_str()?, v.as_str()?);
                            let family = types::family_of(k);
                            if types::browser_of(k).is_some() || v != family || !valid_family(family) { return None; }
                            let bare_browser = default_browser.as_deref().filter(|d| !d.trim().is_empty()).map(expand_browser_id)?;
                            if known.contains(&bare_browser) { return None; }
                            let covered = tabs.keys().filter_map(|x| x.as_str()).any(|x| x != k && types::family_of(x) == family && types::browser_of(x).is_some());
                            covered.then(|| k.to_string())
                        }).collect();
                        for g in &ghosts { tabs.remove(g.as_str()); }
                        if !ghosts.is_empty() {
                            self.auto_tabs.lock().retain(|t| !ghosts.contains(t));
                            out.removed_tabs = ghosts;
                        }
                    }
                    if final_driver.as_deref().map(str::trim).is_none_or(|d| d.is_empty()) {
                        map.insert("driver".into(), "extension".into());
                        out.driver_added = true;
                        *self.auto_driver.lock() = true;
                        final_driver = Some("extension".into());
                    }
                    out.changed = !out.added_tabs.is_empty() || !out.removed_tabs.is_empty() || out.driver_added;
                }
            }
            PersistOp::Rollback(prov) => {
                out.changed = remove_auto_tabs(map, &prov.added_tabs);
                self.auto_tabs.lock().retain(|t| !prov.added_tabs.contains(t));
                if prov.driver_added {
                    if final_driver.as_deref().is_some_and(|d| d.trim().eq_ignore_ascii_case("extension")) {
                        map.remove("driver");
                        final_driver = None;
                        out.changed = true;
                    }
                    *self.auto_driver.lock() = false;
                }
            }
            PersistOp::Revoke { browser, last } => {
                let doomed: Vec<String> = self.auto_tabs.lock().iter()
                    .filter(|t| *last || browser.as_deref().is_some_and(|b| types::browser_of(t) == Some(b)))
                    .cloned().collect();
                out.changed = remove_auto_tabs(map, &doomed);
                self.auto_tabs.lock().retain(|t| !doomed.contains(t));
                if *last {
                    *self.auto_driver.lock() = false;
                    // Back to Browse: drop `driver: extension` (auto-set or hand-written — with no
                    // paired browser left it only strands the hub). Unset, not `browse`, so the next
                    // pairing auto-provisions again. An explicit browse/unknown driver stays.
                    if final_driver.as_deref().is_some_and(|d| d.trim().eq_ignore_ascii_case("extension")) {
                        map.remove("driver");
                        final_driver = None;
                        out.changed = true;
                    }
                }
            }
            PersistOp::Rename { old, new } => {
                let default_expanded = map.get("defaultBrowser").and_then(|d| d.as_str()).map(|d| expand_browser_id(d));
                if let Some(tabs) = map.get_mut("tabs").and_then(|t| t.as_mapping_mut()) {
                    let keys: Vec<String> = tabs.keys().filter_map(|k| k.as_str().map(String::from)).collect();
                    for k in keys {
                        let fam = types::family_of(&k).to_string();
                        let hit = match types::browser_of(&k) {
                            Some(b) => expand_browser_id(b) == *old,
                            None => default_expanded.as_deref() == Some(old.as_str()),
                        };
                        if hit {
                            let nk = format!("{fam}@{new}");
                            if nk != k {
                                if tabs.contains_key(nk.as_str()) { anyhow::bail!("站点 {nk} 已存在，改名会冲突"); }
                                let v = tabs.remove(k.as_str()).unwrap_or_else(|| fam.clone().into());
                                tabs.insert(nk.into(), v);
                                out.changed = true;
                            }
                        }
                    }
                }
                // defaultBrowser was a default-node mechanism; renaming its
                // target converts bare sites above, so the key goes away.
                if map.get("defaultBrowser").and_then(|d| d.as_str()).is_some_and(|d| expand_browser_id(d) == *old) {
                    map.remove("defaultBrowser"); out.changed = true;
                }
                for t in self.auto_tabs.lock().iter_mut() {
                    if types::browser_of(t).is_some_and(|b| expand_browser_id(b) == *old) {
                        *t = format!("{}@{}", types::family_of(t), new); out.changed = true;
                    }
                }
                for b in self.local_browsers.lock().iter_mut() {
                    if expand_browser_id(b) == *old { *b = new.clone(); out.changed = true; }
                }
            }
        }
        let tokens = self.tokens.lock().clone();
        let auto_tabs = self.auto_tabs.lock().clone();
        let auto_driver = *self.auto_driver.lock();
        let local_browsers = self.local_browsers.lock().clone();
        if tokens.is_empty() && auto_tabs.is_empty() && !auto_driver && local_browsers.is_empty() { map.remove("extension"); }
        else { map.insert("extension".into(), serde_yaml::to_value(ExtensionCfg { tokens, auto_tabs, auto_driver, local_browsers })?); }
        let tmp = path.with_extension("yaml.tmp-ext");
        std::fs::write(&tmp, serde_yaml::to_string(&root)?)?;
        std::fs::rename(&tmp, &path)?;
        *self.config_driver.lock() = final_driver;
        Ok(out)
    }

    // ---- registry ----

    pub fn sites(&self) -> Vec<SiteBinding> { self.sites.lock().clone() }
    pub fn browsers(&self) -> Vec<String> {
        let mut v: Vec<String> = self.sites.lock().iter().map(|s| s.browser.clone()).collect();
        v.sort(); v.dedup(); v
    }
    /// Nodes that exist: paired (bound token) or live-connected only.
    /// A browser named only by config tabs/defaultBrowser is not a node.
    pub fn paired_browsers(&self) -> Vec<String> {
        let mut v: Vec<String> = self.tokens.lock().iter().filter_map(|t| t.browser.clone()).collect();
        for b in self.conns.lock().keys() { if !v.contains(b) { v.push(b.clone()); } }
        v.sort(); v.dedup(); v
    }
    pub fn conn(&self, browser: &str) -> Option<Arc<Conn>> {
        if let Some(c) = self.conns.lock().get(browser) { return Some(c.clone()); }
        // Rename alias: pre-restart adapters still route by the old name.
        let new = self.tokens.lock().iter().find(|t| t.prev_browser.as_deref() == Some(browser)).and_then(|t| t.browser.clone())?;
        self.conns.lock().get(&new).cloned()
    }
    /// The browser whose connection lists or claims this tab id (for `close_tab`, which is addressed by tab).
    pub fn browser_for_tab(&self, tab_id: i64) -> Option<String> {
        // Tab ids are only unique within one browser: a claimed tab wins over a mere listing.
        let conns = self.conns.lock();
        let claimed = conns.iter().find(|(_, c)| c.claim_tab.lock().values().any(|t| *t == tab_id));
        let listed = conns.iter().find(|(_, c)| c.tabs.lock().iter().any(|t| tab_id_of(t.get("tabId")) == Some(tab_id)));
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
        // All bound browsers (startup/ensure_relay semantics).
        let browsers = self.browsers();
        if browsers.is_empty() {
            return Err(anyhow!("暂无已配对节点：在浏览器里加载 extension/，在扩展选项页填 hub 地址并手动点「配对/连接」，再在 hub 控制台确认（未配对扩展不会自动连接；节点只能由扩展发起、hub 确认产生）"));
        }
        let t0 = Instant::now();
        for b in &browsers {
            self.wait_connected_for(b, timeout.saturating_sub(t0.elapsed())).await?;
        }
        Ok(())
    }
    /// Wait for ONE target browser (a call for muse@a must not stall on an
    /// unrelated offline muse@b). Connected + first `tabs` event.
    pub async fn wait_connected_for(&self, browser: &str, timeout: Duration) -> Result<()> {
        let t0 = Instant::now();
        loop {
            if let Some(c) = self.conn(browser) {
                let _ = c.wait_tabs_seen(Instant::now() + timeout.saturating_sub(t0.elapsed())).await;
                return Ok(());
            }
            if t0.elapsed() >= timeout {
                return Err(anyhow!("专用扩展未连接（{browser}）：在浏览器里加载 extension/（load-unpacked），在扩展选项页填 hub 地址并手动点「配对/连接」，再在 hub 控制台主界面顶部确认（或「设置 → 专用扩展」），节点名填 {browser}"));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    pub fn browser_connected(&self, browser: &str) -> bool { self.conn(browser).is_some() }
    /// Seconds since this browser's connection (re)handshook — the adapters' reconnect grace window.
    pub fn browser_connected_secs_ago(&self, browser: &str) -> Option<u64> {
        self.conn(browser).map(|c| c.connected_at.elapsed().as_secs())
    }
    /// Tab id currently claimed for (browser, family), if any.
    pub fn claimed_tab(&self, browser: &str, family: &str) -> Option<i64> {
        self.conn(browser).and_then(|c| c.claim_tab.lock().get(family).copied())
    }
    /// True when at least one browser is bound and every bound browser has a live connection.
    pub fn connected(&self) -> bool {
        let b = self.paired_browsers();
        !b.is_empty() && b.iter().all(|x| self.conns.lock().contains_key(x))
    }

    /// One method call on the browser that owns `family` (§4): the extension only ever sees the family name;
    /// the hub resolves (browser, family) to its site key for events and logs. `deadline` is the caller's
    /// absolute budget; the claim-type methods wait for the first `tabs` inside it.
    pub async fn call(&self, browser: &str, family: &str, method: &str, mut params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        let conn = self.conn(browser).ok_or_else(|| ExtError::not_connected(browser))?;
        // recover_runtime arrived in proto v3 (§11): never send it to an
        // older extension and hope; say exactly what to upgrade.
        if method == "recover_runtime" && conn.proto_version < 3 {
            return Err(ExtError::new("unknown_method",
                format!("浏览器 {browser} 的扩展协议为 v{}，debugger 睡眠恢复需要 v3：请升级扩展（重新加载 extension/ 文件夹）", conn.proto_version)));
        }
        // Hark sleep recovery expanded recover_runtime in ext 0.4.37;
        // older extensions reject hark explicitly, so say upgrade
        // instead of sending a request they will refuse.
        if method == "recover_runtime" && family == "hark"
            && crate::update::cmp_version(&conn.ext_version, "0.4.37") == std::cmp::Ordering::Less {
            return Err(ExtError::new("unknown_method",
                format!("浏览器 {browser} 的扩展 {} 不支持 hark 睡眠恢复（需要 0.4.37+）：请升级扩展（重新加载 extension/ 文件夹）", conn.ext_version)));
        }
        if let Some(o) = params.as_object_mut() { o.insert("site".into(), Value::String(family.to_string())); }
        if matches!(method, "claim" | "open" | "prune" | "close" | "release") {
            let r = conn.call_after_tabs(method, params.clone(), deadline).await;
            if r.is_ok() {
                match method {
                    "claim" => if let Some(id) = tab_id_of(params.get("tabId")) { conn.mark_claim_confirmed(family, id); },
                    "open" => if let Some(id) = r.as_ref().ok().and_then(|v| tab_id_of(v.get("tabId"))) { conn.mark_claim_confirmed(family, id); },
                    "close" | "release" => conn.clear_claim_state(family),
                    _ => {}
                }
            }
            return r;
        }
        // Page methods gate on an extension-acknowledged claim.
        if matches!(method, "eval" | "navigate" | "reload" | "recover_runtime" | "snapshot"
            | "click" | "press" | "fill" | "upload" | "upload_begin" | "upload_chunk"
            | "upload_commit" | "upload_abort") {
            self.wait_claim(&conn, family, deadline).await?;
            if matches!(method, "reload" | "recover_runtime") {
                if self.paused_target(&conn, family) {
                    return Err(ExtError::new("debugger_paused", "用户已暂停调试附着，请在扩展选项页恢复"));
                }
                let changed = || ExtError::new("claim_changed", "恢复期间目标标签页已切换");
                let target = conn.recovery_claim(family).ok_or_else(changed)?;
                if let Some(o) = params.as_object_mut() {
                    if o.remove("_claimEpoch").is_some_and(|epoch| epoch.as_u64() != Some(target.epoch)) {
                        return Err(changed());
                    }
                    o.insert("expectedTabId".into(), json!(target.tab_id));
                }
                let reply = conn.call(method, params, deadline).await?;
                if self.conn(browser).and_then(|c| c.recovery_claim(family)) != Some(target) {
                    let mut e = changed();
                    e.sent = true;
                    return Err(e);
                }
                return Ok(reply);
            }
        }
        conn.call(method, params, deadline).await
    }
    /// `close_tab {tabId}` is addressed by tab, not by site: route to whichever browser lists it.
    pub async fn call_on_tab(&self, tab_id: i64, method: &str, params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        self.call_on_tab_in(None, tab_id, method, params, deadline).await
    }
    /// `close_tab` with the browser named by the caller: tab ids are only
    /// unique per browser, so an explicit browser wins over the listing
    /// search (which could pick another browser's same-id tab).
    pub async fn call_on_tab_in(&self, browser: Option<&str>, tab_id: i64, method: &str, params: Value, deadline: Instant) -> std::result::Result<Value, ExtError> {
        let browser = match browser.filter(|b| !b.is_empty()) {
            Some(b) => b.to_string(),
            None => self.browser_for_tab(tab_id).ok_or_else(|| ExtError::new("tab_gone", format!("no connected browser lists tab {tab_id}")))?,
        };
        let mut params = params;
        if let Some(o) = params.as_object_mut() { o.insert("tabId".into(), json!(tab_id)); }
        self.conn(&browser).ok_or_else(|| ExtError::not_connected(&browser))?.call(method, params, deadline).await
    }

    /// Upload files to a claimed page (§4). Only a browser explicitly marked
    /// `extension.localBrowsers` shares this machine's filesystem, so only it
    /// gets local paths straight to `DOM.setFileInputFiles` (fast path, no
    /// content over the wire). A loopback peer does NOT prove same machine
    /// (port forward / virtual NIC), so every other browser — loopback or
    /// LAN — gets content as base64 chunks:
    /// as base64 chunks — 384 KiB raw per frame, ~512 KiB encoded, under the 1 MiB hub -> extension
    /// cap — and the extension assembles File objects in the page. Any failure mid-sequence aborts
    /// the page-side assembly; the upload as a whole stays non-idempotent (§7).
    pub async fn upload(&self, browser: &str, family: &str, paths: &[String], selector: &str, deadline: Instant) -> std::result::Result<Value, ExtError> {
        use base64::Engine;
        let conn = self.conn(browser).ok_or_else(|| ExtError::not_connected(browser))?;
        if self.local_browsers.lock().iter().any(|b| b == browser) {
            return self.call(browser, family, "upload", json!({ "files": paths, "selector": selector }), deadline).await;
        }
        // Chunked upload methods arrived in proto v2 (§11): a v1 LAN extension
        // would only answer unknown_method. Say what to do instead.
        if conn.proto_version < 2 {
            return Err(ExtError::new("unknown_method",
                format!("浏览器 {browser} 的扩展协议为 v{}，分块上传需要 v2：请升级扩展（重新加载 extension/ 文件夹），或在本机浏览器时把 {browser} 加入 config 的 extension.localBrowsers 走路径直传", conn.proto_version)));
        }
        // Limits are judged from metadata before any content is read, and the
        // reads themselves are async: a 64 MiB upload must neither be loaded
        // just to be refused nor block the runtime while loading.
        let files = read_upload_files(paths).await?;
        let meta: Vec<Value> = files.iter().map(|(name, mime, b)| json!({ "name": name, "size": b.len(), "type": mime })).collect();
        let begun = self.call(browser, family, "upload_begin", json!({ "files": meta, "selector": selector }), deadline).await
            .map_err(|e| upload_unknown_method_hint(e, browser))?;
        let upload_id = begun.get("uploadId").and_then(|v| v.as_str()).unwrap_or_default().to_string();
        if upload_id.is_empty() { return Err(ExtError::new("internal", "upload_begin reply missing uploadId")); }
        let seq = async {
            for (i, (_, _, bytes)) in files.iter().enumerate() {
                for (j, chunk) in bytes.chunks(384 * 1024).enumerate() {
                    self.call(browser, family, "upload_chunk", json!({
                        "uploadId": upload_id, "fileIndex": i, "offset": j * 384 * 1024,
                        "data": base64::engine::general_purpose::STANDARD.encode(chunk),
                    }), deadline).await?;
                }
            }
            self.call(browser, family, "upload_commit", json!({ "uploadId": upload_id }), deadline).await
        }.await;
        if seq.is_err() {
            let _ = self.call(browser, family, "upload_abort", json!({ "uploadId": upload_id }),
                Instant::now() + Duration::from_secs(5)).await;
        }
        seq.map_err(|e| upload_unknown_method_hint(e, browser))
    }

    /// Claim allocation from a `tabs` event (§3): for every site bound to this browser, pick the candidate by
    /// last URL -> marked -> most recently accessed, `claim` it (idempotent on the extension side; we skip when
    /// nothing changed), or `open` the site's home when there is no candidate. Bookkeeping is optimistic and
    /// rolled back if the extension refuses, so the next `tabs` event re-decides.
    /// Claim allocation from a `tabs` event (§3): for every site bound to this browser, pick the candidate by
    /// last URL -> marked -> most recently accessed, `claim` it (idempotent on the extension side; we skip when
    /// nothing changed), or `open` the site's home when there is no candidate. Bookkeeping is optimistic and
    /// rolled back if the extension refuses; failures retry with backoff (1s..30s) instead of waiting for a
    /// tabs event that may never come, and the log line is rate-limited.
    /// Wait (within the caller's deadline) for the extension to
    /// acknowledge a claim for `family`, triggering allocation once
    /// tabs are known. On expiry the request is NOT sent: queued
    /// timeout, page not contacted — never a not_claimed eval.
    pub(crate) async fn wait_claim(&self, conn: &Arc<Conn>, family: &str, deadline: Instant)
        -> std::result::Result<(), ExtError> {
        loop {
            if conn.claim_confirmed.lock().contains_key(family) { return Ok(()); }
            if self.paused_target(conn, family) {
                return Err(ExtError::new("debugger_paused", "用户已暂停调试附着，请在扩展选项页恢复"));
            }
            // Trigger allocation ourselves when tabs are known but no
            // claim is in flight (register probe raced the tabs event,
            // or claim tab closed): waiting alone would burn the whole
            // deadline with nobody allocating.
            let needs_alloc = *conn.tabs_seen.lock()
                && !conn.claim_inflight.lock().contains_key(family);
            if needs_alloc {
                if let Some(reg) = self.self_weak.lock().clone().and_then(|w| w.upgrade()) {
                    reg.allocate_claims(conn);
                }
            }
            let remain = deadline.saturating_duration_since(Instant::now());
            if remain.is_zero() {
                let mut e = ExtError::new("timeout",
                    format!("queued: claim for {family} not confirmed before deadline; page not contacted"));
                e.queued = true;
                return Err(e);
            }
            let notified = conn.claim_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let _ = tokio::time::timeout(remain.min(Duration::from_millis(250)), notified).await;
        }
    }
    // The extension is authoritative. Its tab report also lets the Hub avoid
    // waiting a full claim deadline or sending periodic recovery to a paused tab.
    fn paused_target(&self, conn: &Conn, family: &str) -> bool {
        let Some(host) = family_host(family) else { return false };
        let confirmed = conn.claim_confirmed.lock().get(family).map(|c| c.tab_id);
        let last = self.last_urls.lock().get(&*conn.browser_id).and_then(|m| m.get(family)).cloned()
            .or_else(|| conn.claims.lock().get(family).cloned());
        let tabs = conn.tabs.lock();
        if !tabs.iter().any(|t| t["debuggerPaused"] == true) { return false; }
        let target = if let Some(id) = confirmed {
            tabs.iter().find(|t| tab_id_of(t.get("tabId")) == Some(id))
        } else {
            let cands: Vec<_> = tabs.iter().filter(|t| t["url"].as_str().is_some_and(|u| host_in_url(u, host))).collect();
            pick_claim(&cands, last.as_deref(), family)
        };
        target.is_some_and(|t| t["debuggerPaused"] == true)
    }

    fn allocate_claims(self: &Arc<Self>, conn: &Arc<Conn>) {
        // Only the extension driver allocates: with `driver: browse` a stray
        // paired extension connecting must not claim/open tabs behind the relay.
        if *self.driver.lock() != "extension" { return; }
        // A superseded/revoked connection's late tabs event allocates nothing.
        if self.conn(&conn.browser_id).is_none_or(|c| c.generation != conn.generation) { return; }
        let tabs = conn.tabs.lock().clone();
        let last = self.last_urls.lock().get(&*conn.browser_id).cloned().unwrap_or_default();
        let bindings: Vec<SiteBinding> = self.sites.lock().iter().filter(|s| s.browser == *conn.browser_id).cloned().collect();
        for b in bindings {
            let Some(host) = family_host(&b.family) else { continue };
            let retry_key = format!("{}:{}", conn.browser_id, b.family);
            if self.claim_retry.lock().get(&retry_key).is_some_and(|(_, next)| Instant::now() < *next) { continue; }
            let cands: Vec<&Value> = tabs.iter().filter(|t| t.get("url").and_then(|u| u.as_str()).is_some_and(|u| host_in_url(u, host))).collect();
            let current = conn.claims.lock().get(&b.family).cloned();
            match pick_claim(&cands, last.get(&b.family).or(current.as_ref()).map(String::as_str), &b.family) {
                Some(t) => {
                    if t["debuggerPaused"] == true { continue; } // no re-claim or replacement tab until explicit resume
                    let Some(tab_id) = tab_id_of(t.get("tabId")).filter(|id| *id > 0) else { continue };
                    let url = t.get("url").and_then(|x| x.as_str()).unwrap_or("").to_string();
                    let unchanged = conn.claim_confirmed.lock().get(&b.family).map(|c| c.tab_id) == Some(tab_id)
                        && current.as_deref() == Some(url.as_str());
                    if unchanged { continue; }
                    if conn.claim_inflight.lock().get(&b.family) == Some(&(tab_id, url.clone())) { continue; }
                    conn.claim_inflight.lock().insert(b.family.clone(), (tab_id, url.clone()));
                    conn.claims.lock().insert(b.family.clone(), url.clone());
                    conn.claim_tab.lock().insert(b.family.clone(), tab_id);
                    self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(b.family.clone(), url);
                    let (reg, c2, fam) = (self.clone(), conn.clone(), b.family.clone());
                    conn.spawn_call("claim", json!({ "site": b.family, "tabId": tab_id }), move |r| {
                        reg.claim_done(&c2, &fam, "claim", Some(tab_id), r);
                    });
                }
                None => {
                    let home = family_home(&b.family).unwrap_or("").to_string();
                    // Home claimed AND a live tab behind it: done. Home with no
                    // claim_tab (open answered without tabId, tab closed under
                    // us) must reopen — but not while an open is in flight.
                    let live_home_tab = conn.claim_tab.lock().get(&b.family).copied()
                        .is_some_and(|id| tabs.iter().any(|t| tab_id_of(t.get("tabId")) == Some(id)));
                    if current.as_deref() == Some(home.as_str()) && live_home_tab { continue; }
                    if conn.opening.lock().get(&b.family).is_some_and(|at| at.elapsed() < Duration::from_secs(15)) { continue; }
                    conn.claims.lock().insert(b.family.clone(), home.clone());
                    conn.claim_tab.lock().remove(&b.family);
                    conn.opening.lock().insert(b.family.clone(), Instant::now());
                    let (reg, c2, fam) = (self.clone(), conn.clone(), b.family.clone());
                    conn.spawn_call("open", json!({ "site": b.family, "url": home, "active": false }), move |r| {
                        c2.opening.lock().remove(&fam);
                        if let Ok(v) = &r {
                            // Only if this open is still the family's claim (a newer claim/open may have won).
                            let still_open = c2.claims.lock().get(&fam).is_some_and(|u| Some(u.as_str()) == family_home(&fam));
                            if !still_open || c2.claim_inflight.lock().contains_key(&fam) { return; }
                            if let Some(id) = tab_id_of(v.get("tabId")) { c2.claim_tab.lock().insert(fam.clone(), id); }
                        }
                        reg.claim_done(&c2, &fam, "open", None, r);
                    });
                }
            }
        }
    }
    /// Claim/open outcome: success clears the backoff; failure rolls the
    /// optimistic bookkeeping back and schedules a retry (the next tabs
    /// event may be minutes away, and a not_claimed call is waiting on us).
    fn claim_done(self: &Arc<Self>, conn: &Arc<Conn>, family: &str, method: &'static str, tab_id: Option<i64>, r: std::result::Result<Value, ExtError>) {
        // Allocation is asynchronous: an old success or failure must not
        // overwrite a newer target or remove its in-flight claim.
        if self.conn(&conn.browser_id).is_none_or(|live| live.generation != conn.generation) { return; }
        if let Some(id) = tab_id {
            if conn.claim_tab.lock().get(family) != Some(&id) { return; }
        }
        let key = format!("{}:{family}", conn.browser_id);
        match r {
            Ok(v) => {
                self.claim_retry.lock().remove(&key);
                if let Some(id) = tab_id.or_else(|| tab_id_of(v.get("tabId"))) {
                    conn.mark_claim_confirmed(family, id);
                } else {
                    conn.claim_inflight.lock().remove(family);
                    conn.claim_notify.notify_waiters();
                }
                if let Some(cb) = self.on_claim.lock().clone() {
                    cb(conn.browser_id.to_string(), family.to_string());
                }
            }
            Err(e) => {
                conn.claim_inflight.lock().remove(family);
                conn.claim_notify.notify_waiters();
                rollback_claim(conn, family, tab_id, &self.status_cache);
                if matches!(e.code.as_str(), "not_connected" | "debugger_paused") { return; }
                let attempts = {
                    let mut m = self.claim_retry.lock();
                    let entry = m.entry(key.clone()).or_insert((0, Instant::now()));
                    entry.0 += 1;
                    let backoff = Duration::from_secs((1u64 << entry.0.min(5)).min(30));
                    entry.1 = Instant::now() + backoff;
                    entry.0
                };
                self.log_limited(&format!("claim:{key}"), format!("ext: {method} on {} ({family}) failed (attempt {attempts}, backing off): {e}", conn.browser_id));
                let (reg, c2) = (self.clone(), conn.clone());
                let backoff = Duration::from_secs((1u64 << attempts.min(5)).min(30));
                tokio::spawn(async move {
                    tokio::time::sleep(backoff).await;
                    // Only retry on the same live connection generation.
                    if reg.conn(&c2.browser_id).is_some_and(|c| c.generation == c2.generation) {
                        reg.allocate_claims(&c2);
                    }
                });
            }
        }
    }
    /// Re-run allocation for a browser (after `not_claimed` / `tab_gone`).
    /// Waits for the first `tabs` payload first: allocating blind (no
    /// candidate list yet) would `open` duplicate home tabs.
    pub async fn reallocate(self: &Arc<Self>, browser: &str, deadline: Instant) {
        let Some(c) = self.conn(browser) else { return };
        if !c.wait_tabs_seen(deadline.min(Instant::now() + Duration::from_secs(2))).await { return; }
        // Force one re-claim per family without duplicating an
        // in-flight claim: confirmed is cleared (allocate re-issues),
        // claim_tab/inflight stay for dedupe.
        c.claim_confirmed.lock().clear();
        c.claim_notify.notify_waiters();
        // A manual reallocate overrides failure backoff for this browser.
        self.claim_retry.lock().retain(|k, _| !k.starts_with(&format!("{browser}:")));
        self.allocate_claims(&c);
    }

    // ---- events from the extension ----

    fn on_event(self: &Arc<Self>, conn: &Arc<Conn>, event: &str, params: Value) {
        // Events from a superseded/revoked generation are stale: they must not
        // rewrite the live connection's claims/tabs.
        if self.conn(&conn.browser_id).is_none_or(|c| c.generation != conn.generation) { return; }
        // Only known families/kinds reach the registries and the bus (§10); names are sanitized before logs.
        match event {
            "pong" => {}
            "tabs" => {
                *self.status_cache.lock() = None;
                *conn.tabs.lock() = params.get("tabs").and_then(|t| t.as_array()).cloned().unwrap_or_default();
                let live: Vec<i64> = conn.tabs.lock().iter().filter_map(|t| tab_id_of(t.get("tabId"))).collect();
                conn.claim_tab.lock().retain(|_, id| live.contains(id));
                conn.claim_confirmed.lock().retain(|_, c| live.contains(&c.tab_id));
                conn.claim_inflight.lock().retain(|_, (id, _)| live.contains(id));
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
                        self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(family.to_string(), url.clone());
                    } else {
                        conn.claims.lock().remove(family);
                        conn.claim_tab.lock().remove(family);
                        conn.clear_claim_state(family);
                    }
                } else if change == "activated" {
                    // User manually focused another tab of this site: take it
                    // over as the claim (one claim per site; manual focus wins
                    // over last-url/marked priority in allocate_claims).
                    let tab_id = tab_id_of(params.get("tabId")).filter(|id| *id > 0);
                    if let Some(tab_id) = tab_id {
                        if host_in_url(&url, family_host(family).unwrap_or(""))
                            && !conn.tabs.lock().iter().any(|t| tab_id_of(t.get("tabId")) == Some(tab_id) && t["debuggerPaused"] == true)
                            && conn.claim_confirmed.lock().get(family).map(|c| c.tab_id) != Some(tab_id)
                            && conn.claim_inflight.lock().get(family).map(|(id, _)| *id) != Some(tab_id) {
                            conn.claim_inflight.lock().insert(family.to_string(), (tab_id, url.clone()));
                            conn.claims.lock().insert(family.to_string(), url.clone());
                            conn.claim_tab.lock().insert(family.to_string(), tab_id);
                            self.last_urls.lock().entry(conn.browser_id.to_string()).or_default().insert(family.to_string(), url.clone());
                            let (reg, c2, fam) = (self.clone(), conn.clone(), family.to_string());
                            conn.spawn_call("claim", json!({ "site": family, "tabId": tab_id }), move |r| {
                                reg.claim_done(&c2, &fam, "claim", Some(tab_id), r);
                            });
                        }
                    }
                } else if change == "closed" {
                    // The extension also reports `closed` when a claim is switched to another tab: only drop our
                    // bookkeeping when the closed tab is the one we believe claimed (PR #5 dropClaim).
                    // Missing tabId says nothing about WHICH tab closed: it
                    // must not clear a claim that may still be live.
                    let tab_id = tab_id_of(params.get("tabId"));
                    if tab_id.is_some() && conn.claim_tab.lock().get(family) == tab_id.as_ref() {
                        conn.claims.lock().remove(family);
                        conn.claim_tab.lock().remove(family);
                        conn.clear_claim_state(family);
                    }
                } else {
                    return;
                }
                *self.status_cache.lock() = None;
                if let Some(bus) = &self.bus {
                    // Carry the tab URL on navigated/activated so the hub can
                    // cancel a pending hub navigation the user overrode
                    // manually (issue #13 item 3).
                    if let Some(site) = self.site_key_for(&conn.browser_id, family) {
                        let navigated = change == "navigated" || change == "activated";
                        bus.page_event(&site, if navigated { "navigated" } else { "activity" },
                            if navigated { Some(url.as_str()) } else { None });
                    }
                }
            }
            "page" => {
                let Some(family) = known_family(params.get("site").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                let Some(kind) = known_kind(params.get("kind").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                if let Some(bus) = &self.bus {
                    if let Some(site) = self.site_key_for(&conn.browser_id, family) { bus.page_event(&site, kind, None); }
                }
            }
            "attach" => {
                let Some(family) = known_family(params.get("site").and_then(|s| s.as_str()).unwrap_or("")) else { return };
                let on = params.get("attached").and_then(|b| b.as_bool()).unwrap_or(false);
                let mut a = conn.attached.lock();
                a.retain(|f| f != family);
                if on { a.push(family.to_string()); }
                drop(a);
                *self.status_cache.lock() = None; // attach state is in status: bust the 2 s cache
            }
            other => self.log_limited(&format!("unknown-event:{}", conn.browser_id), format!("ext: 未知事件 {} 来自 {}", sanitize_for_log(other, 32), conn.browser_id)),
        }
    }

    fn status_locked(&self, with_tokens: bool) -> Value {
        let sites = self.sites.lock().clone();
        // Only paired/live nodes exist. A browser named solely by config
        // (bare template site + defaultBrowser) must not appear here.
        let ids = self.paired_browsers();
        let browsers: Vec<Value> = ids.iter().map(|b| {
            let my_sites: Vec<String> = sites.iter().filter(|s| &s.browser == b).map(|s| s.site.clone()).collect();
            match self.conn(b) {
                Some(c) => json!({ "id": b, "connected": true, "extVersion": &*c.ext_version, "protoVersion": c.proto_version,
                    "sinceSec": c.connected_at.elapsed().as_secs(), "peer": c.peer_ip.to_string(), "sites": my_sites, "claims": c.claims.lock().clone(), "attached": c.attached.lock().clone(), "tabs": c.tabs.lock().len() }),
                None => json!({ "id": b, "connected": false, "sites": my_sites }),
            }
        }).collect();
        let newest: Option<String> = self.conns.lock().values().map(|c| c.ext_version.to_string()).max_by(|a, b| crate::update::cmp_version(a, b));
        // Diagnostics tab table: actual claimed/listed tabs per connected browser (was always empty).
        let tab_list: Vec<Value> = self.conns.lock().values().flat_map(|c| {
            let claims = c.claim_tab.lock().clone();
            c.tabs.lock().iter().map(|t| {
                let tid = tab_id_of(t.get("tabId"));
                let family = claims.iter().find(|(_, id)| tid == Some(**id)).map(|(f, _)| f.clone());
                json!({
                    "id": tid.map(Value::from).unwrap_or(Value::Null),
                    "url": t.get("url").cloned().unwrap_or(Value::Null),
                    "title": t.get("title").cloned().unwrap_or(Value::Null),
                    "browser": &*c.browser_id,
                    "group": family.clone().unwrap_or_default(),
                    "claimed": family.is_some(),
                    "family": family,
                    "site": family.as_deref().and_then(|f| self.site_key_for(&c.browser_id, f)),
                    "favIconUrl": valid_favicon(t.get("favIconUrl").and_then(|v| v.as_str()), family.as_deref()),
                })
            }).collect::<Vec<_>>()
        }).collect();
        let mut v = json!({
            "driver": *self.driver.lock(), "extensionDriver": *self.driver.lock() == "extension", "expectedOrigin": format!("chrome-extension://{EXPECTED_EXT_ID}"),
            "connected": self.connected(), "relay": { "endpoint": "/api/ext", "connected": self.connected() },
            "extension": { "browserConnected": self.connected(), "version": newest.clone().unwrap_or_else(|| "无连接".into()),
                "browsers": browsers.iter().map(|b| json!({ "id": b["id"], "connected": b["connected"] })).collect::<Vec<_>>() },
            "browsers": browsers,
            "tabList": tab_list,
        });
        if with_tokens {
            // No key material here any more: tokens are minted on pair approval and delivered over the
            // extension's own connection, never shown in the console.
            v["port"] = json!(*self.port.lock());
            v["configDriver"] = json!(self.config_driver.lock().clone());
            v["autoTabs"] = json!(self.auto_tabs.lock().clone());
            v["tokens"] = Value::Array(self.tokens.lock().iter().map(|t| json!({ "id": t.id, "label": t.label, "createdAt": t.created_at, "browser": t.browser })).collect());
            let now = Instant::now();
            v["pendingPairs"] = Value::Array(self.pending_pairs.lock().iter().filter(|p| p.expires_at > now).map(|p| json!({
                "id": p.id, "requestId": p.request_id, "browserKind": p.browser_kind, "extVersion": p.ext_version, "sourceIp": p.source_ip.to_string(),
                "suggestedName": p.suggested_name, "createdAt": p.created_at_ms, "live": !p.tx.is_closed(),
                "expiresInSec": p.expires_at.duration_since(now).as_secs() })).collect());
        }
        v
    }
    /// What `/api/status` exposes: browsers and connection state only (never tokens or pending pairs).
    pub fn status_json(&self) -> Value {
        if let Some((at, v)) = self.status_cache.lock().as_ref() { if at.elapsed() < Duration::from_secs(2) { return v.clone(); } }
        let v = self.status_locked(false);
        *self.status_cache.lock() = Some((Instant::now(), v.clone()));
        v
    }
    /// Console-only (`GET /api/ext`): the status plus the token list and pending pair requests.
    pub fn console_json(&self) -> Value { self.status_locked(true) }

    /// Tests: bind sites directly (no config file / host name involved) and point persist at a scratch file.
    #[cfg(test)]
    fn test_setup(&self, sites: Vec<SiteBinding>, cfg_path: PathBuf) {
        *self.driver.lock() = "extension".to_string();
        *self.initialized.lock() = true;
        *self.sites.lock() = sites;
        *self.cfg_path.lock() = Some(cfg_path);
    }

    // ---- connection lifecycle ----

    fn register(&self, conn: &Arc<Conn>) {
        self.conns.lock().insert(conn.browser_id.to_string(), conn.clone());
        // Self-heal missing sites (April 2026-12-25, dell.vivaldi): a node
        // paired while `driver:` was explicit (or before auto-provisioning,
        // or whose tabs keys were lost) connected with no sites and only a
        // warning. Backfill muse/hark now — persist Paired respects an
        // explicit non-extension driver (adds nothing, warning stays).
        {
            let browser = conn.browser_id.to_string();
            let bound = self.tokens.lock().iter().any(|t| t.browser.as_deref() == Some(browser.as_str()));
            let have: Vec<String> = self.sites.lock().iter().filter(|s| s.browser == browser).map(|s| s.family.clone()).collect();
            if bound && !(have.iter().any(|f| f == "muse") && have.iter().any(|f| f == "hark")) {
                match self.persist_op(PersistOp::Paired(browser.clone())) {
                    Ok(prov) if !prov.added_tabs.is_empty() => {
                        let mut sites = self.sites.lock();
                        for key in &prov.added_tabs {
                            let family = types::family_of(key).to_string();
                            if !sites.iter().any(|s| s.browser == browser && s.family == family) {
                                sites.push(SiteBinding { site: key.clone(), family, browser: browser.clone() });
                            }
                        }
                        sites.sort_by(|a, b| a.site.cmp(&b.site));
                        drop(sites);
                        (self.log)(format!("ext: 节点 {browser} 缺失站点已自动补建：{}", prov.added_tabs.join(", ")));
                        self.fire_sites_changed();
                    }
                    Ok(_) => {}
                    Err(e) => (self.log)(format!("ext: 节点 {browser} 站点补建失败：{e}")),
                }
            }
        }
        let fams: Vec<String> = self.sites.lock().iter().filter(|s| s.browser == *conn.browser_id).map(|s| s.family.clone()).collect();
        if let Some(bus) = &self.bus {
            if fams.is_empty() { bus.log("warn", format!("ext: 浏览器 {} 已连接但没有站点使用它（config.yaml 的 tabs 没有解析到这个标签）", conn.browser_id)); }
            else { bus.log("info", format!("ext: 浏览器 {} 已连接（扩展 {}，站点 {}）", conn.browser_id, conn.ext_version, fams.join(","))); }
            bus.op("ext_connect", &conn.browser_id, None, &format!("ext {} sites={}", conn.ext_version, fams.join(",")), 0, "connected", None);
        }
        *self.status_cache.lock() = None;
        if let Some(cb) = self.on_register.lock().clone() { cb(conn.browser_id.to_string()); }
    }
    fn unregister(&self, conn: &Conn) {
        let removed = {
            let mut c = self.conns.lock();
            if c.get(&*conn.browser_id).is_some_and(|x| x.generation == conn.generation) { c.remove(&*conn.browser_id); true } else { false }
        };
        // A superseded/revoked socket exiting late is not a disconnect of the
        // live browser: only log when this generation actually held the slot.
        if removed {
            if let Some(bus) = &self.bus { bus.log("info", format!("ext: 浏览器 {} 已断开", conn.browser_id));
                bus.op("ext_disconnect", &conn.browser_id, None, &format!("ext {}", conn.ext_version), 0, "disconnected", None); }
            *self.status_cache.lock() = None;
        }
    }
}

/// An `unknown_method` answer to an upload_* call means the LAN extension
/// predates chunked upload despite negotiating v2 (or raced an update):
/// surface the actionable fix, not the bare code.
fn upload_unknown_method_hint(e: ExtError, browser: &str) -> ExtError {
    if e.code == "unknown_method" {
        ExtError::new("unknown_method", format!("浏览器 {browser} 的扩展不支持跨机分块上传：请升级那台机器上的扩展（重新加载 extension/ 文件夹）"))
    } else { e }
}

/// Read LAN upload files under the §4 caps (1..=16 files, <=32 MiB each,
/// <=64 MiB total). Count and sizes are judged from `metadata` first — an
/// oversized set is refused without reading a byte — then contents load via
/// `tokio::fs` so the runtime is not blocked. The post-read length is
/// re-checked in case a file grew between metadata and read.
async fn read_upload_files(paths: &[String]) -> std::result::Result<Vec<(String, &'static str, Vec<u8>)>, ExtError> {
    if paths.is_empty() || paths.len() > 16 {
        return Err(ExtError::new("invalid_params", "upload needs 1..=16 files"));
    }
    let mut total = 0u64;
    for path in paths {
        let md = tokio::fs::metadata(path).await
            .map_err(|e| ExtError::new("invalid_params", format!("upload file unreadable: {path}: {e}")))?;
        if !md.is_file() {
            return Err(ExtError::new("invalid_params", format!("upload file unreadable: {path}: not a file")));
        }
        if md.len() > 32 * 1024 * 1024 {
            return Err(ExtError::new("too_large", format!("upload file exceeds 32 MiB: {path}")));
        }
        total += md.len();
        if total > 64 * 1024 * 1024 {
            return Err(ExtError::new("too_large", "upload total exceeds 64 MiB"));
        }
    }
    let mut files = Vec::with_capacity(paths.len());
    let mut read_total = 0usize;
    for path in paths {
        let bytes = tokio::fs::read(path).await
            .map_err(|e| ExtError::new("invalid_params", format!("upload file unreadable: {path}: {e}")))?;
        if bytes.len() > 32 * 1024 * 1024 {
            return Err(ExtError::new("too_large", format!("upload file exceeds 32 MiB: {path}")));
        }
        read_total += bytes.len();
        if read_total > 64 * 1024 * 1024 {
            return Err(ExtError::new("too_large", "upload total exceeds 64 MiB"));
        }
        let name = std::path::Path::new(path).file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "upload".into());
        let mime = mime_for_name(&name);
        files.push((name, mime, bytes));
    }
    Ok(files)
}

/// MIME type for the page-side `File` (§4), guessed from the extension. The
/// path fast path gets this from the browser; chunked upload must carry it
/// or sites that filter by `file.type` see an empty type. Unknown -> empty
/// (the extension then leaves `File.type` unset, as before).
fn mime_for_name(name: &str) -> &'static str {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    match ext.as_str() {
        "png" => "image/png", "jpg" | "jpeg" => "image/jpeg", "gif" => "image/gif",
        "webp" => "image/webp", "bmp" => "image/bmp", "svg" => "image/svg+xml",
        "txt" | "log" => "text/plain", "md" => "text/markdown", "csv" => "text/csv",
        "json" => "application/json", "pdf" => "application/pdf",
        "zip" => "application/zip", "gz" => "application/gzip",
        "mp3" => "audio/mpeg", "wav" => "audio/wav", "ogg" => "audio/ogg",
        "mp4" => "video/mp4", "webm" => "video/webm", "mov" => "video/quicktime",
        "doc" => "application/msword",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xls" => "application/vnd.ms-excel",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "ppt" => "application/vnd.ms-powerpoint",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        _ => "",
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
    conn.clear_claim_state(family);
    *cache.lock() = None;
}

/// Claim priority (§3): exact last URL, then a marked candidate, then the most recently accessed
/// (`lastAccessed` is a float in Chrome's API; `lastAccessed` ties break on the active tab).
fn pick_claim<'a>(cands: &[&'a Value], last_url: Option<&str>, family: &str) -> Option<&'a Value> {
    if cands.is_empty() { return None; }
    if let Some(l) = last_url { if let Some(t) = cands.iter().find(|t| t.get("url").and_then(|u| u.as_str()) == Some(l)) { return Some(t); } }
    // Marked counts only for THIS family: candidates are host-filtered, and
    // a `markedSite` naming the other family (newer extensions) must not
    // pull this family's claim onto that tab.
    if let Some(t) = cands.iter().find(|t| t.get("marked").and_then(|m| m.as_bool()).unwrap_or(false)
        && t.get("markedSite").and_then(|m| m.as_str()).is_none_or(|m| m == family)) { return Some(t); }
    let access = |t: &Value| t.get("lastAccessed").and_then(|x| x.as_f64()).unwrap_or(0.0);
    let active = |t: &Value| t.get("active").and_then(|x| x.as_bool()).unwrap_or(false);
    cands.iter().copied().max_by(|a, b| access(a).partial_cmp(&access(b)).unwrap_or(std::cmp::Ordering::Equal).then_with(|| active(a).cmp(&active(b))))
}

type Ws = hyper_tungstenite::HyperWebsocketStream;
/// What `hyper_tungstenite::upgrade` hands back: the stream once the 101 has been written.
pub type WsFuture = hyper_tungstenite::HyperWebsocket;

/// The hub side of the handshake, after the HTTP 101 (see [`ws_upgrade_response`]): the first frame is
/// either the `hello` (id `x-0`, paired extension presenting its token) or a `pair_request` (id `x-0`,
/// unpaired extension asking the console to confirm, §2.1); anything else is refused. `peer` is the TCP
/// source, shown on the pending-pair card and used by the pairing rate limits.
///
/// Hello: validation, token binding, the supersede/duplicate decision and registration happen under one
/// lock so two concurrent hellos cannot both register and a revoked token cannot slip in between. Then one
/// loop: responses to pending `h-` ids and events in, the hub's own `ping` every `ping_interval` with a 3x
/// liveness check out (§7). The socket ends when the extension closes, the hub times it out, a same-token
/// reconnect supersedes it (4001) or its token is revoked (4003 — the extension then re-pairs).
///
/// Pair request: acked as pending, then the socket is held (pinged, so the service worker stays awake)
/// until the console approves (token minted + `pair_result`, extension persists it and answers `pair_ack`,
/// then close 4006 and it reconnects with hello), rejects, or the request expires (both `pair_rejected`
/// + close 4007). The pending socket gets the same 3x-ping liveness check as a hello connection.
/// Bounded socket write: a peer that never drains must not pin the session
/// task (and its registry slot) forever on send/close.
async fn send_ws(ws: &mut Ws, text: String) -> bool {
    matches!(tokio::time::timeout(Duration::from_secs(5), ws.send(Message::text(text))).await, Ok(Ok(())))
}
async fn close_ws(ws: &mut Ws, code: u16, reason: &str) {
    let _ = tokio::time::timeout(Duration::from_secs(5),
        ws.close(Some(CloseFrame { code: code.into(), reason: reason.to_string().into() }))).await;
}

pub async fn session(registry: Arc<ExtRegistry>, ws_future: WsFuture, peer: SocketAddr) {
    let deadline = Instant::now() + HANDSHAKE_TIMEOUT;
    let Ok(Ok(mut ws)) = tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), ws_future).await else { return };
    // ---- first frame: hello (paired) or pair_request (unpaired, §2.1) ----
    let first = match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), ws.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => t.to_string(),
        _ => { close_ws(&mut ws, CLOSE_UNAUTHORIZED, "bad first frame").await; return; }
    };
    if first.len() > 64 * 1024 {
        let _ = refuse(&mut ws, "invalid_params", "first frame too large", CLOSE_UNAUTHORIZED).await;
        return;
    }
    let Some((id, method, p)) = parse_first_frame(&first) else {
        let _ = refuse(&mut ws, "invalid_params", "first frame must be the x-0 hello or pair_request", CLOSE_UNAUTHORIZED).await;
        return;
    };
    let ext_version = sanitize_for_log(p.get("extVersion").and_then(|x| x.as_str()).unwrap_or(""), 64);
    let proto = match p.get("protoVersion") { Some(Value::Number(n)) => n.as_u64().unwrap_or(0), _ => 0 };
    if proto == 0 {
        let _ = refuse(&mut ws, "invalid_params", "protoVersion must be a positive integer", CLOSE_PROTO_MISMATCH).await;
        return;
    }
    if proto > PROTO_VERSION {
        let _ = refuse(&mut ws, "proto_mismatch", "hub 太旧：请升级 hub（或换回旧版扩展）", CLOSE_PROTO_MISMATCH).await;
        return;
    }
    if method == "pair_request" {
        pair_session(&registry, &mut ws, &id, &p, &ext_version, peer).await;
        return;
    }
    let browser = p.get("browserId").and_then(|x| x.as_str()).unwrap_or("").to_string();
    let token = p.get("token").and_then(|x| x.as_str()).unwrap_or("");
    if !valid_browser_id(&browser) {
        let _ = refuse(&mut ws, "invalid_params", "browserId: letters, digits, dot, underscore, dash only (<= 64)", CLOSE_UNAUTHORIZED).await;
        return;
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Out>();
    // ---- validate + bind + supersede/duplicate + register, atomically ----
    // The lock guards bookkeeping only; the refusal write happens after it is released, so a hello whose
    // socket never drains cannot hold the lock against other registrations or a revoke.
    let verdict = admit_hello(&registry, &browser, token, &ext_version, proto, peer.ip(), tx).await;
    let (conn, newly_bound, persist_needed) = match verdict {
        Ok(v) => v,
        Err((code, message, close)) => {
            let _ = tokio::time::timeout(HANDSHAKE_TIMEOUT, refuse(&mut ws, code, &message, close)).await;
            return;
        }
    };
    let browser = conn.browser_id.to_string();
    let my_sites: Vec<String> = registry.sites.lock().iter().filter(|s| s.browser == browser).map(|s| s.family.clone()).collect();
    let claims: Vec<Value> = registry.last_urls.lock().get(&browser).map(|m| m.iter().map(|(f, u)| json!({ "site": f, "url": u })).collect()).unwrap_or_default();
    let welcome = json!({ "id": id, "ok": true, "result": {
        "hubVersion": crate::update::CURRENT, "protoVersion": proto.min(PROTO_VERSION), "pingIntervalMs": registry.ping_interval.lock().as_millis() as u64,
        "browserId": browser, "sites": my_sites, "claims": claims, "policy": { "debuggerIdleDetachMs": 8000, "heartbeatMs": 15000 } } });
    if !send_ws(&mut ws, welcome.to_string()).await {
        registry.unregister(&conn);
        if newly_bound { registry.unbind_token_in_memory(&conn.token_id); }
        return;
    }
    // §2.5: the binding is kept once the hello succeeded (welcome delivered), not before.
    if persist_needed { if let Err(e) = registry.persist() { (registry.log)(format!("ext: 令牌绑定保存失败：{e}")); } }
    (registry.log)(format!("ext: 浏览器 {browser} 已握手（扩展 {ext_version}，协议 {proto}）"));
    registry.maybe_auto_reload(&conn);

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
                        close_ws(&mut ws, code, &reason).await;
                        break;
                    }
                    Out::Text(text) => { if !send_ws(&mut ws, text).await { break; } }
                }
            }
            _ = tokio::time::sleep_until(next_ping.min(silent_deadline)) => {
                if Instant::now() >= *conn.last_rx.lock() + ping_every * 3 {
                    (registry.log)(format!("ext: 浏览器 {browser} 3×pingInterval 无帧，断开"));
                    close_ws(&mut ws, CLOSE_PING_TIMEOUT, "ping timeout").await;
                    break;
                }
                if tokio::time::Instant::now() >= next_ping {
                    if !send_ws(&mut ws, json!({ "event": "ping", "params": {} }).to_string()).await { break; }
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
async fn admit_hello(registry: &Arc<ExtRegistry>, browser: &str, token: &str, ext_version: &str, proto: u64, peer_ip: IpAddr, tx: tokio::sync::mpsc::UnboundedSender<Out>) -> std::result::Result<(Arc<Conn>, bool, bool), (&'static str, String, u16)> {
    let _g = registry.register_lock.lock().await;
    let tok = match registry.find_token(token) {
        Some(t) => t,
        None => {
            (registry.log)(format!("ext: 浏览器 {browser} 的令牌无效，拒绝"));
            return Err(("unauthorized", "令牌无效或已吊销：扩展将清除令牌并重新请求配对".to_string(), CLOSE_UNAUTHORIZED));
        }
    };
    // Rename alias: hello with prevBrowser registers under the new name;
    // welcome.browserId tells the extension to update its storage.
    let effective = tok.browser.clone().unwrap_or_else(|| browser.to_string());
    if effective != browser && tok.prev_browser.as_deref() != Some(browser) {
        (registry.log)(format!("ext: 令牌已绑定浏览器 {effective}，{browser} 被拒绝"));
        return Err(("unauthorized", "令牌已绑定另一个浏览器标签".to_string(), CLOSE_UNAUTHORIZED));
    }
    let hello_name = browser;
    let browser = effective.as_str();
    match registry.conn(browser) {
        Some(old) if &*old.token_id == tok.id => {
            (registry.log)(format!("ext: 浏览器 {browser} 重新连接，取代旧连接"));
            registry.conns.lock().remove(browser);
            old.fail_all(ExtError::disconnected(browser));
            old.close(CLOSE_SUPERSEDED, "superseded");
        }
        Some(_) => {
            (registry.log)(format!("ext: 浏览器 {browser} 已用另一把令牌连接，拒绝（duplicate_browser）"));
            return Err(("duplicate_browser", "同一节点名已被另一把令牌占用：请在控制台吊销旧令牌，或让这个浏览器重新配对取新名".to_string(), CLOSE_DUPLICATE));
        }
        None => {}
    }
    let newly_bound = registry.bind_token_in_memory(&tok.id, browser);
    // Clear the rename alias only when the extension hellos with the NEW
    // name (proof it stored it). An old-name hello keeps the alias, so a
    // failed storage write / old extension can retry instead of being
    // refused unauthorized and wiping its token.
    let mut persist_needed = newly_bound;
    if tok.prev_browser.is_some() && hello_name == browser {
        if let Some(t) = registry.tokens.lock().iter_mut().find(|t| t.id == tok.id) { t.prev_browser = None; }
        persist_needed = true;
    }
    let conn = Arc::new(Conn {
        browser_id: browser.to_string().into(), token_id: tok.id.clone().into(), generation: registry.generation.fetch_add(1, Ordering::SeqCst), ext_version: ext_version.to_string().into(), proto_version: proto, connected_at: Instant::now(), peer_ip,
        tx, pending: Arc::default(), next_id: Arc::new(AtomicU64::new(1)),
        tabs: Arc::default(), claims: Arc::default(), claim_tab: Arc::default(), claim_confirmed: Arc::default(), claim_inflight: Arc::default(), claim_notify: Arc::default(), attached: Arc::default(), tabs_seen: Arc::default(), last_rx: Arc::new(Mutex::new(Instant::now())), opening: Arc::default(),
    });
    registry.register(&conn);
    Ok((conn, newly_bound, persist_needed))
}

/// `(id, method, params)` of a well-formed first frame: the `hello` or `pair_request` request, id `x-0`.
fn parse_first_frame(text: &str) -> Option<(String, &'static str, Value)> {
    let frame = serde_json::from_str::<Value>(text).ok()?;
    if frame.get("id").and_then(|x| x.as_str()) != Some("x-0") { return None; }
    let method = match frame.get("method").and_then(|m| m.as_str()) {
        Some("hello") => "hello",
        Some("pair_request") => "pair_request",
        _ => return None,
    };
    Some(("x-0".to_string(), method, frame.get("params").cloned().unwrap_or(Value::Null)))
}

/// Hold an unpaired extension's connection while its pair request waits on the console (§2.1). The socket
/// is pinged at the normal interval so the MV3 service worker stays awake for the decision; any frame the
/// extension sends meanwhile (pong) is read and dropped. Every exit removes the pending card.
async fn pair_session(registry: &Arc<ExtRegistry>, ws: &mut Ws, id: &str, p: &Value, ext_version: &str, peer: SocketAddr) {
    let kind_raw = p.get("browserKind").and_then(|x| x.as_str()).unwrap_or("");
    let kind = match kind_raw { "edge" | "vivaldi" | "chrome" | "chromium" | "brave" | "opera" | "arc" | "helium" => kind_raw, _ => "unknown" };
    let request_id = p.get("requestId").and_then(|x| x.as_str()).unwrap_or("");
    if request_id.is_empty() || request_id.len() > 64 || !request_id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
        let _ = refuse(ws, "invalid_params", "pair_request: requestId must be 1-64 chars of [A-Za-z0-9-]", CLOSE_UNAUTHORIZED).await;
        return;
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<PairDecision>();
    let grace_tx = tx.clone();
    let (pair_id, suggested, ttl) = match registry.admit_pair(request_id, kind, ext_version, peer.ip(), tx) {
        Ok(v) => v,
        Err((code, message, close)) => {
            let _ = tokio::time::timeout(HANDSHAKE_TIMEOUT, refuse(ws, code, &message, close)).await;
            return;
        }
    };
    let ack = json!({ "id": id, "ok": true, "result": {
        "pending": true, "requestId": request_id, "suggestedName": suggested, "expiresInMs": ttl.as_millis() as u64 } });
    if !send_ws(ws, ack.to_string()).await {
        registry.remove_pending_pair(&pair_id);
        return;
    }
    let ping_every = *registry.ping_interval.lock();
    let expires = tokio::time::Instant::now() + ttl;
    let mut next_ping = tokio::time::Instant::now() + ping_every;
    // Liveness, same rule as the hello path (§7): a half-open peer that never
    // pongs must not hold one of the 8/4 pending slots for the whole TTL.
    let mut last_rx = Instant::now();
    loop {
        let silent_deadline = tokio::time::Instant::from_std(last_rx + ping_every * 3);
        tokio::select! {
            decision = rx.recv() => {
                match decision {
                    Some(PairDecision::Approved { token, browser, ack }) => {
                        let frame = json!({ "event": "pair_result", "params": { "requestId": request_id, "token": token, "browserId": browser } });
                        // Delivered means the extension persisted the token and
                        // said so with pair_ack (§2.1) — a bare socket write only
                        // proves kernel buffering. No ack within the budget
                        // (SW recycled, browser restarting, close first) rolls
                        // the token back in approve_pair; the extension, if it
                        // did store it, gets unauthorized on hello and re-pairs.
                        let mut delivered = false;
                        if send_ws(ws, frame.to_string()).await {
                            let ack_deadline = tokio::time::Instant::now() + *registry.pair_ack_timeout.lock();
                            loop {
                                match tokio::time::timeout_at(ack_deadline, ws.next()).await {
                                    Ok(Some(Ok(Message::Text(t)))) => {
                                        let is_ack = serde_json::from_str::<Value>(&t).is_ok_and(|f| {
                                            f["event"] == "pair_ack"
                                                && f.pointer("/params/requestId").and_then(|r| r.as_str()) == Some(request_id)
                                        });
                                        if is_ack { delivered = true; break; }
                                        // pong / anything else: keep waiting for the ack.
                                    }
                                    Ok(Some(Ok(Message::Ping(_)))) | Ok(Some(Ok(Message::Pong(_)))) => {}
                                    _ => break, // close, error, stream end, or ack timeout
                                }
                            }
                        }
                        let _ = ack.send(delivered);
                        close_ws(ws, CLOSE_PAIRED, "paired").await;
                    }
                    Some(PairDecision::Superseded) => {
                        close_ws(ws, CLOSE_SUPERSEDED, "pair superseded").await;
                    }
                    Some(PairDecision::Rejected { reason }) => {
                        let frame = json!({ "event": "pair_rejected", "params": { "requestId": request_id, "reason": reason } });
                        let _ = send_ws(ws, frame.to_string()).await;
                        close_ws(ws, CLOSE_PAIR_REJECTED, "pair rejected").await;
                    }
                    None => {}
                }
                break;
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    Some(Ok(_)) => last_rx = Instant::now(), // pong and anything else: no requests exist before pairing
                }
            }
            _ = tokio::time::sleep_until(next_ping.min(expires).min(silent_deadline)) => {
                if Instant::now() >= last_rx + ping_every * 3 {
                    registry.grace_pending_pair(&pair_id, &grace_tx);
                    (registry.log)(format!("ext: 配对挂起连接 3×pingInterval 无帧，断开（{kind}，来源 {}）", peer.ip()));
                    close_ws(ws, CLOSE_PING_TIMEOUT, "ping timeout").await;
                    break;
                }
                if tokio::time::Instant::now() >= expires {
                    registry.remove_pending_pair(&pair_id);
                    let frame = json!({ "event": "pair_rejected", "params": { "requestId": request_id, "reason": "timeout" } });
                    let _ = send_ws(ws, frame.to_string()).await;
                    close_ws(ws, CLOSE_PAIR_REJECTED, "pair request expired").await;
                    (registry.log)(format!("ext: 配对请求过期未确认（{kind}，来源 {}）", peer.ip()));
                    break;
                }
                if !send_ws(ws, json!({ "event": "ping", "params": {} }).to_string()).await { break; }
                next_ping = tokio::time::Instant::now() + ping_every;
            }
        }
    }
    registry.grace_pending_pair(&pair_id, &grace_tx);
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

fn on_frame(registry: &Arc<ExtRegistry>, conn: &Arc<Conn>, text: &str) {
    if text.len() > MAX_FROM_EXT_BYTES {
        // §1: drop the oversized frame with a log, keep the connection.
        registry.log_limited(&format!("oversized:{}", conn.browser_id), format!("ext: 来自 {} 的帧超过 16 MiB（{} 字节），丢弃", conn.browser_id, text.len()));
        return;
    }
    let Ok(frame) = serde_json::from_str::<Value>(text) else { registry.log_limited(&format!("non-json:{}", conn.browser_id), format!("ext: 来自 {} 的非 JSON 帧已丢弃", conn.browser_id)); return; };
    if let Some(id) = frame.get("id").and_then(|x| x.as_str()) {
        if frame.get("ok").is_some() && id.starts_with("h-") {
            let r = if frame.get("ok").and_then(|o| o.as_bool()).unwrap_or(false) { Ok(frame.get("result").cloned().unwrap_or(Value::Object(Default::default()))) }
                else {
                    let code = frame.pointer("/error/code").and_then(|c| c.as_str()).filter(|c| c.len() <= 48 && c.chars().next().is_some_and(|ch| ch.is_ascii_lowercase()) && c.chars().all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')).unwrap_or("internal");
                    let mut e = ExtError::new(code, frame.pointer("/error/message").and_then(|m| m.as_str()).unwrap_or(""));
                    e.sent = true;
                    // Extension dispatch timeout (P0-5): dispatched but
                    // unconfirmed — outcome unknown, do not resend.
                    e.unknown_outcome = frame.pointer("/error/outcome").and_then(|o| o.as_str()) == Some("unknown");
                    Err(e)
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
    registry.log_limited(&format!("unknown-frame:{}", conn.browser_id), format!("ext: 来自 {} 的无法识别的帧已忽略", conn.browser_id));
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
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/a"), "muse").unwrap()["tabId"], 1);
        assert_eq!(pick_claim(&all, Some("https://muse.ai/thread/zzz"), "muse").unwrap()["tabId"], 2, "marked wins over recent when no URL match");
        assert_eq!(pick_claim(&[&a, &c], None, "muse").unwrap()["tabId"], 3, "most recent (float lastAccessed, as Chrome sends it) without marks");
        assert!(pick_claim(&[], Some("x"), "muse").is_none());
        // A tab marked for the OTHER family does not win this family's claim.
        let other = json!({ "tabId": 8, "url": "https://muse.ai/thread/o", "marked": true, "markedSite": "hark", "lastAccessed": 1.0, "active": false });
        assert_eq!(pick_claim(&[&other, &c], None, "muse").unwrap()["tabId"], 3);
    }

    #[test]
    fn favicon_only_from_own_host() {
        // hark.com/favicon.ico 401s unauthenticated; the extension
        // reports the logged-in tab's favIconUrl instead, accepted
        // only from the site's own host.
        assert_eq!(valid_favicon(Some("https://hark.com/icon.png"), Some("hark")), json!("https://hark.com/icon.png"));
        assert_eq!(valid_favicon(Some("https://muse.ai/favicon.ico"), Some("muse")), json!("https://muse.ai/favicon.ico"));
        assert_eq!(valid_favicon(Some("https://evil.example/icon.png"), Some("hark")), Value::Null);
        assert_eq!(valid_favicon(Some("https://hark.com.evil.example/icon.png"), Some("hark")), Value::Null);
        assert_eq!(valid_favicon(Some("http://hark.com/icon.png"), Some("hark")), Value::Null);
        assert_eq!(valid_favicon(None, Some("hark")), Value::Null);
        assert_eq!(valid_favicon(Some("https://hark.com/icon.png"), None), Value::Null);
    }

    #[test]
    fn host_match_is_exact() {
        assert!(host_in_url("https://muse.ai/thread/x", "muse.ai"));
        assert!(host_in_url("https://muse.ai/", "muse.ai"));
        assert!(!host_in_url("https://evil.example/muse.ai/", "muse.ai"));
        assert!(!host_in_url("https://muse.ai.evil.example/", "muse.ai"));
        assert!(!host_in_url("https://muse.ai@evil.example/", "muse.ai"));
        assert!(host_in_url("https://user@MUSE.AI:443/x", "muse.ai"));
    }

    #[test]
    fn ext_error_flags() {
        assert!(ExtError::new("timeout", "timed out").to_browse("eval").tab_hung);
        assert!(ExtError::new("internal", "target closed").to_browse("eval").tab_hung);
        // §9 maps only `internal` with those words; a page error merely mentioning "renderer" is not a hung tab.
        assert!(!ExtError::new("eval_error", "TypeError: renderer thing").to_browse("eval").tab_hung);
        let n = ExtError::not_connected("edge-dell");
        assert!(!n.sent && n.to_browse("eval").relay_down);
        let mut q = ExtError::new("timeout", "queued: deadline expired before eval was sent");
        q.queued = true;
        assert!(!q.to_browse("eval").tab_hung, "queued timeout is not a hung tab");
        let d = ExtError::disconnected("edge-dell");
        assert!(d.sent, "written then lost: outcome unknown");
        assert!(d.unknown_outcome && d.to_browse("eval").unknown_outcome,
            "disconnected after write is outcome=unknown (P0-5)");
        assert!(!d.to_browse("eval").relay_down && !d.to_browse("eval").tab_hung);
        assert!(!n.unknown_outcome && !q.unknown_outcome,
            "never-sent errors are rejected, not unknown");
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
                let Ok((stream, peer)) = listener.accept().await else { break };
                let r = registry.clone();
                tokio::spawn(async move {
                    let svc = service_fn(move |mut req: Request<hyper::body::Incoming>| {
                        let r = r.clone();
                        async move {
                            if req.uri().path() != "/api/ext" { return Ok::<_, Infallible>(Response::builder().status(StatusCode::NOT_FOUND).body(http_body_util::Full::new(bytes::Bytes::new()).boxed()).unwrap()); }
                            Ok(match ws_upgrade_response(&mut req) {
                                Ok((resp, fut)) => { tokio::spawn(session(r, fut, peer)); resp.map(|b| b.boxed()) }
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
        async fn pair_request(&mut self, kind: &str, request_id: &str) {
            self.send(json!({ "id": "x-0", "method": "pair_request", "params": { "browserKind": kind, "extVersion": "0.2.0-test", "protoVersion": 2, "requestId": request_id } })).await;
        }
        async fn pair_ack(&mut self, request_id: &str) {
            self.send(json!({ "event": "pair_ack", "params": { "requestId": request_id } })).await;
        }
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

    /// Full pair flow: pair_request -> console approve under `name` -> pair_ack. Returns approve JSON.
    async fn pair_and_approve(reg: &Arc<ExtRegistry>, addr: std::net::SocketAddr, name: &str) -> Value {
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-helper").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"].as_array().unwrap().last().unwrap()["id"].as_str().unwrap().to_string();
        let approve = tokio::spawn({ let r = reg.clone(); let n = name.to_string(); async move { r.approve_pair(&id, &n).await } });
        assert_eq!(ext.recv().await["event"], "pair_result");
        ext.pair_ack("req-helper").await;
        let approved = approve.await.unwrap().unwrap();
        assert_eq!(ext.recv_close().await, CLOSE_PAIRED);
        approved
    }
    fn cfg_yaml(reg: &Arc<ExtRegistry>) -> String {
        std::fs::read_to_string(reg.cfg_path.lock().clone().unwrap()).unwrap()
    }
    fn write_cfg(reg: &Arc<ExtRegistry>, text: &str) {
        std::fs::write(reg.cfg_path.lock().clone().unwrap(), text).unwrap();
    }

    /// The hub's call runs on its own task so the test can play the extension's side of the exchange.
    fn call(reg: &Arc<ExtRegistry>, method: &'static str, params: Value, ms: u64) -> tokio::task::JoinHandle<std::result::Result<Value, ExtError>> {
        let r = reg.clone();
        tokio::spawn(async move { r.call("edge-x", "muse", method, params, soon(ms)).await })
    }

    const ORIGIN: &str = concat!("chrome-extension://", "oioobjpeceegppmpkkbgbhipgfhcaiip");

    // Fault injection on the real loopback transport. A frame observed by the fake
    // extension is the barrier: no sleeps to guess when a call has been sent.
    async fn fault_socket(reg: &Arc<ExtRegistry>, addr: std::net::SocketAddr, key: &str) -> (Ext, Arc<Conn>) {
        let (mut ext, _) = Ext::connect(addr, "edge-x", key, Some(ORIGIN)).await.unwrap();
        ext.hello(key, json!(3)).await;
        assert_eq!(ext.recv().await["ok"], true);
        let conn = reg.conn("edge-x").unwrap();
        (ext, conn)
    }

    #[tokio::test]
    async fn cancelled_call_drops_pending_and_late_reply_cannot_complete_next_call() {
        let (reg, _dir) = registry(Duration::from_secs(3600));
        let key = reg.create_token("test").unwrap().key;
        let (mut ext, conn) = fault_socket(&reg, spawn_hub(reg.clone()).await, &key).await;
        let first = call(&reg, "status", json!({}), 5_000);
        let (old, _) = ext.expect_request("status").await;
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(conn.pending.lock().is_empty(), "no response and no disconnect needed for cleanup");
        let next = call(&reg, "status", json!({}), 5_000);
        let (current, _) = ext.expect_request("status").await;
        assert_ne!(current, old);
        ext.answer(&old, json!({"seq": 1})).await;
        ext.answer(&current, json!({"seq": 2})).await;
        assert_eq!(next.await.unwrap().unwrap()["seq"], 2);
        assert!(conn.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn disconnect_after_dispatch_does_not_replay_into_replacement_socket() {
        let (reg, _dir) = registry(Duration::from_secs(3600));
        let key = reg.create_token("test").unwrap().key;
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, old) = fault_socket(&reg, addr, &key).await;
        let caller = old.clone();
        let sent = tokio::spawn(async move { caller.call("click", json!({"site":"muse"}), soon(5_000)).await });
        let (old_id, _) = ext.expect_request("click").await;
        let (mut replacement, new) = fault_socket(&reg, addr, &key).await;
        assert_eq!(ext.recv_close().await, CLOSE_SUPERSEDED);
        let err = sent.await.unwrap().unwrap_err();
        assert!(err.sent && !err.queued && err.code == "disconnected");
        assert!(old.pending.lock().is_empty());
        let current = call(&reg, "status", json!({}), 5_000);
        let frame = replacement.recv().await;
        assert_eq!(frame["method"], "status", "no replay before the next request");
        let id = frame["id"].as_str().unwrap();
        assert_eq!(id, old_id, "request ids restart per connection");
        old.resolve(&old_id, Ok(json!("stale")));
        replacement.answer(id, json!("fresh")).await;
        assert_eq!(current.await.unwrap().unwrap(), "fresh");
        assert!(new.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn same_socket_claim_switch_rejects_queued_reload_and_stale_recovery_reply() {
        let (reg, _dir) = registry(Duration::from_secs(3600));
        let key = reg.create_token("test").unwrap().key;
        let (mut ext, conn) = fault_socket(&reg, spawn_hub(reg.clone()).await, &key).await;
        conn.mark_claim_confirmed("muse", 7);
        let first = conn.recovery_epoch("muse").unwrap();
        conn.mark_claim_confirmed("muse", 7);
        assert_eq!(conn.recovery_epoch("muse"), Some(first));
        let op = call(&reg, "recover_runtime", json!({"_claimEpoch":first}), 5000);
        let (id, p) = ext.expect_request("recover_runtime").await;
        assert_eq!(p["expectedTabId"], 7);
        assert!(p.get("_claimEpoch").is_none());
        conn.mark_claim_confirmed("muse", 8);
        let second = conn.recovery_epoch("muse").unwrap();
        reg.claim_done(&conn, "muse", "claim", Some(7), Ok(json!({"tabId":7})));
        reg.claim_done(&conn, "muse", "claim", Some(7), Err(ExtError::new("tab_gone", "old tab")));
        assert_eq!(conn.recovery_epoch("muse"), Some(second));
        conn.mark_claim_confirmed("muse", 7);
        assert_ne!(conn.recovery_epoch("muse"), Some(first));
        ext.answer(&id, json!({"recovered":true})).await;
        let e = op.await.unwrap().unwrap_err();
        assert_eq!(e.code, "claim_changed");
        assert!(e.sent);
        let e = call(&reg, "reload", json!({"_claimEpoch":first}), 500).await.unwrap().unwrap_err();
        assert_eq!(e.code, "claim_changed");
        assert!(!e.sent);
    }
    #[tokio::test]
    async fn paused_tab_skips_reclaim_and_recovery_until_tab_report_resumes_it() {
        let (reg, _dir) = registry(Duration::from_secs(3600));
        let key = reg.create_token("test").unwrap().key;
        let (mut ext, conn) = fault_socket(&reg, spawn_hub(reg.clone()).await, &key).await;
        let mut page = json!({"tabId":7, "url":"https://muse.ai/", "marked":true, "debuggerPaused":true});
        let other = json!({"tabId":8, "url":"https://hark.com/chat", "marked":true});
        reg.on_event(&conn, "tabs", json!({"tabs":[page, other]}));
        let (id, p) = ext.expect_request("claim").await;
        assert_eq!(p["site"], "hark");
        ext.answer(&id, p).await;
        for method in ["recover_runtime", "reload"] {
            let e = reg.call("edge-x", "muse", method, json!({}), soon(500)).await.unwrap_err();
            assert_eq!(e.code, "debugger_paused");
            assert!(!e.sent);
        }
        page.as_object_mut().unwrap().remove("debuggerPaused");
        reg.on_event(&conn, "tabs", json!({"tabs":[page, other]}));
        let (id, p) = ext.expect_request("claim").await;
        assert_eq!(p["tabId"], 7);
        ext.answer(&id, p).await;
        let op = call(&reg, "reload", json!({}), 5_000);
        let (id, _) = ext.expect_request("reload").await;
        ext.answer(&id, json!({"ok":true})).await;
        assert_eq!(op.await.unwrap().unwrap()["ok"], true);
    }

    /// Hub self-update staged a newer extension: a connected extension older than the bundled manifest is
    /// asked (once per hub process per browser) to reload itself; a same-version one is left alone.
    #[tokio::test]
    async fn stale_connected_extension_is_asked_to_reload_once() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let dir = std::env::temp_dir().join(format!("ab-ext-test-autoreload-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("manifest.json"), r#"{"version":"9.9.9"}"#).unwrap();
        *reg.extension_dir.lock() = Some(dir.clone());
        let tok = reg.create_token("edge-auto").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _resp) = Ext::connect(addr, "edge-auto", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(3)).await; // extVersion 0.1.0-test < 9.9.9
        let w = ext.recv().await;
        assert_eq!(w["ok"], true, "welcome first");
        let (id, p) = ext.expect_request("reload_extension").await;
        assert_eq!(p["site"], "hark", "addressed to the browser's first family; the method ignores it");
        ext.answer(&id, json!({ "ok": true, "reloadInMs": 800 })).await;
        assert!(reg.auto_reloaded.lock().contains("edge-auto"), "recorded: once per hub process per browser");
        // The reloaded extension reconnects (same token supersedes) still older: asked no more.
        let (mut ext2, _r2) = Ext::connect(addr, "edge-auto", &tok.key, Some(ORIGIN)).await.unwrap();
        ext2.hello(&tok.key, json!(3)).await;
        let w2 = ext2.recv().await;
        assert_eq!(w2["ok"], true);
        match tokio::time::timeout(Duration::from_secs(5), ext2.ws.next()).await {
            Ok(_) => panic!("no second reload request for the same browser in this hub process"),
            Err(_) => {}
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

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
        assert_eq!(ev["url"], "https://muse.ai/thread/def", "tab navigated carries its url to the hub (manual-nav cancel)");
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
        // Claim tab closed above: the next page method must NOT eval
        // unclaimed (April h-1) — it triggers re-allocation, waits
        // for the claim ack, only then sends navigate.
        let h = call(&reg, "navigate", json!({ "url": "https://muse.ai/thread/zzz" }), 5_000);
        let (cid, cp) = ext.expect_request("claim").await;
        assert_eq!(cp, json!({ "site": "muse", "tabId": 7 }), "re-claim before navigate, no unclaimed eval");
        ext.answer(&cid, json!({ "site": "muse", "tabId": 7 })).await;
        let (id, _) = ext.expect_request("navigate").await;
        ext.send(json!({ "id": id, "ok": false, "error": { "code": "timeout", "message": "timed out after 30000 ms waiting for page" } })).await;
        let e = h.await.unwrap().unwrap_err();
        assert_eq!(e.code, "timeout"); assert!(e.to_browse("navigate").tab_hung);
        let h = call(&reg, "eval", json!({ "expression": "slow()" }), 150);
        let (id, _) = ext.expect_request("eval").await;
        let timeout = h.await.unwrap().unwrap_err();
        assert_eq!(timeout.code, "timeout");
        assert!(timeout.sent && !timeout.queued, "deadline expired after dispatch");
        assert!(!reg.conn("edge-x").unwrap().pending.lock().contains_key(&id), "timed-out request removed independently of other sites");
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
        ext.send(json!({ "event": "tab", "params": { "site": "muse", "tabId": 7, "change": "closed", "url": "https://muse.ai/thread/abc" } })).await;
        ext.tabs(json!([{ "tabId": 8, "url": "https://muse.ai/thread/abc", "title": "muse", "active": false, "lastAccessed": 1.0, "marked": true }])).await;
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
        assert!(!status.contains(&tok.key) && !status.contains("tokens") && !status.contains("pendingPairs"),
            "/api/status shape never carries tokens or pending pairs: {status}");
        let console = reg.console_json();
        assert!(console["tokens"][0].get("key").is_none() && console["tokens"][0].get("link").is_none(),
            "console lists tokens without key material (no pairing link any more)");
        assert!(!console.to_string().contains(&tok.key), "the key itself never reaches the console");
        assert_eq!(console["pendingPairs"], json!([]));
        assert_eq!(console["driver"], "extension"); // test_setup sets the extension driver
    }

    #[tokio::test]
    async fn auto_pair_approve_delivers_token_then_hello_works() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let addr = spawn_hub(reg.clone()).await;
        // Unpaired extension: pair_request, acked pending with a suggested name.
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-1").await;
        let ack = ext.recv().await;
        assert_eq!(ack["ok"], true); assert_eq!(ack["result"]["pending"], true);
        let suggested = ack["result"]["suggestedName"].as_str().unwrap().to_string();
        assert!(suggested.starts_with("edge-"), "default name is edge-<machine>: {suggested}");
        // The pending card is console-only and shows kind/version/source IP, no token.
        let console = reg.console_json();
        let pending = &console["pendingPairs"][0];
        assert_eq!(pending["browserKind"], "edge");
        assert_eq!(pending["extVersion"], "0.2.0-test");
        assert_eq!(pending["sourceIp"], "127.0.0.1");
        assert_eq!(pending["suggestedName"], suggested.as_str());
        assert!(!reg.status_json().to_string().contains("pendingPairs"));
        // Approve under a renamed node: token arrives over the same connection;
        // approve completes only after the extension pair_acks (persisted),
        // then close 4006.
        let id = pending["id"].as_str().unwrap().to_string();
        let approve = tokio::spawn({ let r = reg.clone(); async move { r.approve_pair(&id, "Edge-X").await } });
        let result = ext.recv().await;
        assert_eq!(result["event"], "pair_result");
        assert_eq!(result["params"]["requestId"], "req-1");
        assert_eq!(result["params"]["browserId"], "edge-x", "node name lowercased at approval");
        let token = result["params"]["token"].as_str().unwrap().to_string();
        assert_eq!(token.len(), 64);
        ext.pair_ack("req-1").await;
        let approved = approve.await.unwrap().unwrap();
        assert_eq!(approved["browser"], "edge-x");
        assert_eq!(approved["restartNeeded"], false, "auto-provisioned tabs hot-reload, no restart");
        let yaml = std::fs::read_to_string(reg.cfg_path.lock().clone().unwrap()).unwrap();
        assert!(yaml.contains("muse@edge-x") && yaml.contains("hark@edge-x") && yaml.contains("driver: extension"), "pairing auto-provisions sites + driver: {yaml}");
        assert!(yaml.contains("autoTabs") && yaml.contains("autoDriver: true"), "provenance recorded: {yaml}");
        assert_eq!(approved["provisioned"], true);
        assert_eq!(approved["addedTabs"], json!(["muse@edge-x", "hark@edge-x"]));
        assert_eq!(ext.recv_close().await, CLOSE_PAIRED);
        assert_eq!(reg.console_json()["pendingPairs"], json!([]), "card consumed by approval");
        assert_eq!(reg.tokens()[0].browser.as_deref(), Some("edge-x"), "token bound at mint time");
        // The extension reconnects with hello and is a normal paired browser.
        let (mut ext, _) = Ext::connect(addr, "edge-x", &token, Some(ORIGIN)).await.unwrap();
        ext.hello(&token, json!(1)).await;
        assert_eq!(ext.recv().await["ok"], true);
        assert!(reg.connected());
        // Revoke closes it (4003); the extension side then re-pairs (mock-hub covers that half).
        // Last browser: its auto tabs and the auto driver go too — back to Browse.
        let tok_id = reg.tokens()[0].id.clone();
        let revoked = reg.revoke_token(&tok_id).await.unwrap();
        assert_eq!(revoked["ok"], true);
        assert_eq!(revoked["lastBrowser"], true);
        assert_eq!(revoked["restartNeeded"], false);
        assert_eq!(ext.recv_close().await, CLOSE_UNAUTHORIZED);
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains("muse@edge-x") && !yaml.contains("driver:") && !yaml.contains("autoTabs"),
            "revoking the last browser undoes auto tabs + driver: {yaml}");
    }

    #[tokio::test]
    async fn auto_pair_reconnect_rebinds_same_card_and_stale_id_approves() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-rebind").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        drop(ext); // SW recycle / LAN drop before the console confirms
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(reg.console_json()["pendingPairs"].as_array().unwrap().len(), 1, "card survives disconnect grace");
        // Reconnect with the persisted requestId: same card id, approve via a
        // stale id + requestId still lands on this browser.
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-rebind").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        assert_eq!(reg.console_json()["pendingPairs"][0]["id"], id.as_str(), "same card rebound");
        let approve = tokio::spawn({ let r = reg.clone(); async move {
            r.approve_pair_from("stale-id", "edge-lan", Some("req-rebind")).await } });
        let result = ext.recv().await;
        assert_eq!(result["event"], "pair_result");
        ext.pair_ack("req-rebind").await;
        assert_eq!(approve.await.unwrap().unwrap()["browser"], "edge-lan");
    }

    #[tokio::test]
    async fn auto_pair_reject_expire_conflict_and_rate_limit() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let addr = spawn_hub(reg.clone()).await;
        // Reject: pair_rejected + close 4007, card gone, no token minted.
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("vivaldi", "req-r").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        assert!(reg.reject_pair(&id));
        let f = ext.recv().await;
        assert_eq!(f["event"], "pair_rejected"); assert_eq!(f["params"]["reason"], "rejected");
        assert_eq!(ext.recv_close().await, CLOSE_PAIR_REJECTED);
        assert!(reg.tokens().is_empty() && reg.console_json()["pendingPairs"] == json!([]));
        assert!(!reg.reject_pair(&id), "already decided");
        // Name conflict keeps the request pending for a rename; invalid name too.
        let bound = reg.create_token("old").unwrap();
        reg.bind_token_in_memory(&bound.id, "edge-taken");
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-c").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        let (status, msg) = reg.approve_pair(&id, "edge-taken").await.unwrap_err();
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(msg.contains("吊销"), "409 tells the user revoking frees the name: {msg}");
        let (status, _) = reg.approve_pair(&id, "bad name!").await.unwrap_err();
        assert_eq!(status, StatusCode::BAD_REQUEST);
        // Names routing would rewrite (bare product / -this-computer) are 400.
        for bad in ["edge", "helium", "x-this-computer"] {
            let (status, _) = reg.approve_pair(&id, bad).await.unwrap_err();
            assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} refused");
        }
        assert_eq!(reg.console_json()["pendingPairs"].as_array().unwrap().len(), 1, "still pending after refused approvals");
        let approve = tokio::spawn({ let r = reg.clone(); let id = id.clone(); async move { r.approve_pair(&id, "edge-free").await } });
        assert_eq!(ext.recv().await["params"]["browserId"], "edge-free");
        ext.pair_ack("req-c").await;
        approve.await.unwrap().unwrap();
        assert_eq!(ext.recv_close().await, CLOSE_PAIRED);
        // Expiry: short TTL -> pair_rejected(timeout), card removed.
        *reg.pair_ttl.lock() = Duration::from_millis(200);
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("chrome", "req-t").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let f = ext.recv().await;
        assert_eq!(f["event"], "pair_rejected"); assert_eq!(f["params"]["reason"], "timeout");
        assert_eq!(ext.recv_close().await, CLOSE_PAIR_REJECTED);
        assert_eq!(reg.console_json()["pendingPairs"], json!([]));
        // Rate limit: total pending cap refuses the next request outright
        // (no per-IP cap: virtual-NIC/NAT hosts share one source IP).
        *reg.pair_ttl.lock() = Duration::from_secs(600);
        let mut held = Vec::new();
        for i in 0..MAX_PENDING_PAIRS {
            let (mut e, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
            e.pair_request("edge", &format!("req-flood-{i}")).await;
            assert_eq!(e.recv().await["result"]["pending"], true);
            held.push(e);
        }
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-flood-over").await;
        let f = ext.recv().await;
        assert_eq!(f["ok"], false); assert_eq!(f["error"]["code"], "pair_rate_limited");
        assert_eq!(ext.recv_close().await, CLOSE_PAIR_RATE_LIMITED);
        // Suggested names do not collide across pending cards.
        let names: Vec<String> = reg.console_json()["pendingPairs"].as_array().unwrap()
            .iter().map(|p| p["suggestedName"].as_str().unwrap().to_string()).collect();
        let mut dedup = names.clone(); dedup.sort(); dedup.dedup();
        assert_eq!(names.len(), dedup.len(), "unique suggestions: {names:?}");
        drop(held);
    }

    #[tokio::test]
    async fn pair_without_ack_rolls_the_token_back() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        *reg.pair_ack_timeout.lock() = Duration::from_millis(200);
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-noack").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        let approve = tokio::spawn({ let r = reg.clone(); async move { r.approve_pair(&id, "edge-x").await } });
        // Token frame arrives but the extension never acks (SW recycled before
        // persisting): approve fails and no token/name is left behind.
        assert_eq!(ext.recv().await["event"], "pair_result");
        let (status, _) = approve.await.unwrap().unwrap_err();
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(reg.tokens().is_empty(), "unacked token rolled back, name free again");
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains("muse@edge-x") && !yaml.contains("driver:") && !yaml.contains("extension:"),
            "failed pairing leaves config as it was (auto tabs/driver undone): {yaml}");
        assert_eq!(ext.recv_close().await, CLOSE_PAIRED);
    }

    #[tokio::test]
    async fn pair_coverage_recognizes_expanded_bare_tabs() {
        // defaultBrowser: edge + bare tabs already route to edge-<machine>: no duplicate muse@ tabs.
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "defaultBrowser: edge\ntabs:\n  muse: muse\n  hark: hark\n");
        let addr = spawn_hub(reg.clone()).await;
        let name = format!("edge-{}", machine_name());
        let approved = pair_and_approve(&reg, addr, &name).await;
        assert_eq!(approved["addedTabs"], json!([]), "bare tabs + defaultBrowser expansion covers both families");
        assert_eq!(approved["restartNeeded"], false, "driver auto-set and hot-switched");
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains(&format!("muse@{name}")) && yaml.contains("driver: extension"), "{yaml}");
        // Suffix form muse@edge / hark@edge-this-computer expands the same way.
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "tabs:\n  muse@edge: muse\n  hark@edge-this-computer: hark\n  muse@vivaldi: muse\n");
        let addr = spawn_hub(reg.clone()).await;
        let approved = pair_and_approve(&reg, addr, &name).await;
        assert_eq!(approved["addedTabs"], json!([]), "bare/legacy suffixes expand to this machine");
    }

    #[tokio::test]
    async fn pair_explicit_browse_provisions_nothing() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "driver: browse\ntabs:\n  muse: muse\n");
        let addr = spawn_hub(reg.clone()).await;
        let approved = pair_and_approve(&reg, addr, "edge-x").await;
        assert_eq!(approved["provisioned"], false);
        assert_eq!(approved["explicitDriver"], "browse");
        assert_eq!(approved["restartNeeded"], false, "explicit browse: no tabs, no driver change, no restart");
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains("muse@edge-x") && yaml.contains("driver: browse"), "{yaml}");
        assert_eq!(reg.tokens().len(), 1, "token still minted");
        // Revoking it (last) must not touch the explicit browse driver.
        let tok_id = reg.tokens()[0].id.clone();
        let revoked = reg.revoke_token(&tok_id).await.unwrap();
        assert_eq!(revoked["restartNeeded"], false);
        assert!(cfg_yaml(&reg).contains("driver: browse"));
    }

    #[tokio::test]
    async fn pair_refuses_non_string_driver_and_bad_tabs() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "driver: 123\ntabs:\n  muse: muse\n");
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-bad").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        let (status, msg) = reg.approve_pair(&id, "edge-x").await.unwrap_err();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(msg.contains("不是字符串"), "{msg}");
        assert!(reg.tokens().is_empty(), "nothing minted over a malformed driver");
        assert_eq!(reg.console_json()["pendingPairs"].as_array().unwrap().len(), 1, "still confirmable after fixing config");
        assert!(cfg_yaml(&reg).contains("driver: 123"), "non-string driver never silently overwritten");
        drop(ext);
        // tabs that is not a mapping: same refusal, no partial write.
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "tabs: muse\n");
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "", "", Some(ORIGIN)).await.unwrap();
        ext.pair_request("edge", "req-bad2").await;
        assert_eq!(ext.recv().await["result"]["pending"], true);
        let id = reg.console_json()["pendingPairs"][0]["id"].as_str().unwrap().to_string();
        let (_, msg) = reg.approve_pair(&id, "edge-x").await.unwrap_err();
        assert!(msg.contains("tabs"), "{msg}");
        assert_eq!(cfg_yaml(&reg), "tabs: muse\n");
    }

    #[tokio::test]
    async fn revoke_and_rename_do_not_accumulate_auto_tabs() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let addr = spawn_hub(reg.clone()).await;
        pair_and_approve(&reg, addr, "edge-x").await;
        pair_and_approve(&reg, addr, "vivaldi-y").await;
        let yaml = cfg_yaml(&reg);
        assert!(yaml.contains("muse@edge-x") && yaml.contains("muse@vivaldi-y"), "{yaml}");
        // Revoke one of two: only its auto tabs go, driver stays extension.
        let tok_x = reg.tokens().iter().find(|t| t.browser.as_deref() == Some("edge-x")).unwrap().id.clone();
        let revoked = reg.revoke_token(&tok_x).await.unwrap();
        assert_eq!(revoked["lastBrowser"], false);
        assert_eq!(revoked["restartNeeded"], false);
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains("muse@edge-x") && yaml.contains("muse@vivaldi-y") && yaml.contains("driver: extension"), "{yaml}");
        // Rename re-pair after revoking the last: old name's tabs never pile up.
        let tok_y = reg.tokens()[0].id.clone();
        reg.revoke_token(&tok_y).await.unwrap();
        pair_and_approve(&reg, addr, "edge-renamed").await;
        let yaml = cfg_yaml(&reg);
        assert!(yaml.contains("muse@edge-renamed") && !yaml.contains("vivaldi-y") && !yaml.contains("edge-x"), "{yaml}");
    }

    #[tokio::test]
    async fn revoke_last_keeps_handwritten_tabs_but_returns_to_browse() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "driver: extension\ntabs:\n  muse@edge-x: muse\n  hark@edge-x: hark\n");
        let addr = spawn_hub(reg.clone()).await;
        let approved = pair_and_approve(&reg, addr, "edge-x").await;
        assert_eq!(approved["addedTabs"], json!([]));
        assert_eq!(approved["restartNeeded"], false, "already provisioned by hand: nothing to restart for");
        let tok_id = reg.tokens()[0].id.clone();
        let revoked = reg.revoke_token(&tok_id).await.unwrap();
        assert_eq!(revoked["restartNeeded"], false, "driver removal hot-switches");
        let yaml = cfg_yaml(&reg);
        assert!(yaml.contains("muse@edge-x") && yaml.contains("hark@edge-x"), "hand-written tabs stay: {yaml}");
        assert!(!yaml.contains("driver:"), "last browser gone: back to Browse (driver unset): {yaml}");
    }

    #[tokio::test]
    async fn upload_files_judged_by_metadata_before_reading() {
        let dir = std::env::temp_dir().join(format!("ab-upload-test-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let small = dir.join("a.txt");
        std::fs::write(&small, b"hello").unwrap();
        let files = read_upload_files(&[small.to_string_lossy().into_owned()]).await.unwrap();
        assert_eq!(files[0].0, "a.txt");
        assert_eq!(files[0].1, "text/plain", "MIME carried for the page File");
        assert_eq!(files[0].2, b"hello");
        // Count is judged before existence: 17 missing paths -> count error.
        let many: Vec<String> = (0..17).map(|i| dir.join(format!("missing-{i}")).to_string_lossy().into_owned()).collect();
        assert_eq!(read_upload_files(&many).await.unwrap_err().code, "invalid_params");
        assert!(read_upload_files(&many).await.unwrap_err().message.contains("1..=16"));
        // Oversized single file refused from metadata (sparse, never read).
        let big = dir.join("big.bin");
        let fh = std::fs::File::create(&big).unwrap();
        fh.set_len(33 * 1024 * 1024).unwrap();
        drop(fh);
        let e = read_upload_files(&[big.to_string_lossy().into_owned()]).await.unwrap_err();
        assert_eq!(e.code, "too_large");
        // Unknown extension -> empty MIME (File.type left unset extension-side).
        assert_eq!(mime_for_name("x.unknownext"), "");
        assert_eq!(mime_for_name("photo.JPG"), "image/jpeg");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn pair_rebind_survives_source_ip_change() {
        // Virtual NIC / NAT: the same extension reconnects from a different
        // source address. Identity is the persisted requestId, so the same
        // card is rebound (source updated for display), no second card, and
        // the suggested name carries no IP segment.
        let (reg, _g) = registry(Duration::from_secs(3600));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let (id1, name, _) = reg.admit_pair("req-vnic", "edge", "0.4.1", IpAddr::from([10, 8, 0, 2]), tx).unwrap();
        assert_eq!(name, "edge-remote");
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let (id2, _, _) = reg.admit_pair("req-vnic", "edge", "0.4.1", IpAddr::from([10, 9, 0, 7]), tx).unwrap();
        assert_eq!(id1, id2, "same card across source-IP change");
        let pending = reg.console_json()["pendingPairs"].as_array().unwrap().clone();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0]["sourceIp"], "10.9.0.7", "display shows the actual current peer");
        assert_eq!(pending[0]["requestId"], "req-vnic");
    }

    #[tokio::test]
    async fn pair_attempts_map_is_pruned() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        // Stale entries from many IPs must not accumulate forever.
        {
            let mut attempts = reg.pair_attempts.lock();
            for i in 0..50u8 {
                let mut q = VecDeque::new();
                q.push_back(Instant::now() - Duration::from_secs(3600));
                attempts.insert(IpAddr::from([10, 0, 0, i]), q);
            }
        }
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        reg.admit_pair("req-prune", "edge", "0.4.0", IpAddr::from([127, 0, 0, 1]), tx).unwrap();
        assert_eq!(reg.pair_attempts.lock().len(), 1, "only the fresh IP remains");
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
        assert_eq!(reg.revoke_token(&t1.id).await.unwrap()["ok"], true);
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
        assert_eq!(PING_INTERVAL_MS, 5_000, "WS ping 5s, 3x death = 15s");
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
        assert!(e.to_string().contains("edge-x") && e.to_string().contains("手动点「配对/连接」"), "{e}");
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
        assert!(e.to_string().contains("已配对节点"), "{e}");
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

    #[tokio::test]
    async fn hello_backfills_missing_sites_for_bound_node() {
        // dell.vivaldi (April 2026-12-25): paired while driver was
        // explicit / tabs lost -> connected with no sites + warning.
        // Register must backfill muse/hark and welcome must carry them.
        let (reg, _g) = registry(Duration::from_secs(3600));
        write_cfg(&reg, "driver: extension\n");
        let tok = reg.create_token("dell.vivaldi").unwrap();
        reg.tokens.lock().iter_mut().find(|t| t.id == tok.id).unwrap().browser = Some("dell.vivaldi".into());
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "dell.vivaldi", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(1)).await;
        let welcome = ext.recv().await;
        assert_eq!(welcome["ok"], true, "{welcome}");
        let sites = welcome["result"]["sites"].as_array().unwrap().clone();
        assert!(sites.iter().any(|s| s == "muse") && sites.iter().any(|s| s == "hark"), "welcome sites backfilled: {sites:?}");
        let yaml = cfg_yaml(&reg);
        assert!(yaml.contains("muse@dell.vivaldi") && yaml.contains("hark@dell.vivaldi"), "{yaml}");
    }

    #[tokio::test]
    async fn ghost_bare_sites_removed_on_pair() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        // Install-template shape: bare muse/hark + defaultBrowser vivaldi
        // expands to vivaldi-<hub machine>, never paired. Pairing edge-c
        // covers both families via @edge-c, so the ghosts go.
        write_cfg(&reg, "defaultBrowser: vivaldi\ntabs:\n  muse: muse\n  hark: hark\n");
        reg.tokens.lock().push(ExtTokenCfg { id: "t1".into(), label: "edge-c".into(), key: "k".repeat(64), created_at: 1, browser: Some("edge-c".into()), prev_browser: None });
        let prov = reg.persist_op(PersistOp::Paired("edge-c".into())).unwrap();
        assert_eq!(prov.removed_tabs, vec!["muse".to_string(), "hark".to_string()], "ghost bare sites removed");
        assert!(prov.added_tabs.contains(&"muse@edge-c".to_string()));
        let yaml = cfg_yaml(&reg);
        assert!(!yaml.contains("\n  muse: muse") && yaml.contains("muse@edge-c"), "{yaml}");
    }

    #[tokio::test]
    async fn init_after_startup_preserves_live_tokens() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        *reg.auto_tabs.lock() = vec!["muse@edge-x".to_string()];
        *reg.local_browsers.lock() = vec!["edge-x".to_string()];
        let tok = reg.create_token("edge-x").unwrap();
        // Config PUT re-init with a stale file (no extension section) must not
        // drop the live token.
        let cfg: Config = serde_yaml::from_str("tabs:\n  muse: muse\n").unwrap();
        let path = reg.cfg_path.lock().clone().unwrap();
        reg.init(&cfg, path, 3220, "extension");
        assert_eq!(reg.tokens().len(), 1);
        assert_eq!(reg.tokens()[0].id, tok.id);
    }

    #[tokio::test]
    async fn wait_connected_for_targets_one_browser() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        reg.sites.lock().push(SiteBinding { site: "muse@other-y".into(), family: "muse".into(), browser: "other-y".into() });
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(2)).await;
        assert_eq!(ext.recv().await["ok"], true);
        ext.tabs(json!([{ "tabId": 7.0, "url": "https://muse.ai/", "title": "m", "active": true, "lastAccessed": 1.0, "marked": true }])).await;
        // edge-x is up: targeted wait passes although other-y is offline.
        reg.wait_connected_for("edge-x", Duration::from_secs(2)).await.unwrap();
        assert!(reg.wait_connected(Duration::from_millis(300)).await.is_err(), "all-browsers wait still sees other-y");
        // tabList marks the claimed tab with site/family (float tabId accepted).
        tokio::time::sleep(Duration::from_millis(100)).await;
        let st = reg.status_json();
        let tab = &st["tabList"][0];
        assert_eq!(tab["id"], 7); assert_eq!(tab["claimed"], true);
        assert_eq!(tab["family"], "muse"); assert_eq!(tab["site"], "muse");
        assert_eq!(tab["browser"], "edge-x");
        // closed without tabId must not clear the claim; float id does.
        let conn = reg.conn("edge-x").unwrap();
        assert_eq!(conn.claim_tab.lock().get("muse"), Some(&7));
        reg.on_event(&conn, "tab", json!({ "site": "muse", "change": "closed" }));
        assert_eq!(conn.claim_tab.lock().get("muse"), Some(&7), "missing id clears nothing");
        reg.on_event(&conn, "tab", json!({ "site": "muse", "change": "closed", "tabId": 7.0 }));
        assert_eq!(conn.claim_tab.lock().get("muse"), None);
    }

    #[tokio::test]
    async fn upload_defaults_to_chunked_even_on_loopback() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let tok = reg.create_token("v").unwrap();
        let addr = spawn_hub(reg.clone()).await;
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(2)).await;
        assert_eq!(ext.recv().await["ok"], true);
        ext.tabs(json!([{ "tabId": 7, "url": "https://muse.ai/", "title": "m", "active": true, "lastAccessed": 1.0, "marked": true }])).await;
        let (id, _) = ext.expect_request("claim").await;
        ext.answer(&id, json!({ "tabId": 7 })).await;
        let file = std::env::temp_dir().join(format!("ab-up-test-{}.txt", std::process::id()));
        std::fs::write(&file, b"hello").unwrap();
        let path = file.to_string_lossy().into_owned();
        // Loopback peer, but no localBrowsers marking: chunked, not paths.
        let up = tokio::spawn({ let r = reg.clone(); let p = path.clone(); async move { r.upload("edge-x", "muse", &[p], "input[type=file]", soon(10_000)).await } });
        let (id, _) = ext.expect_request("upload_begin").await;
        ext.answer(&id, json!({ "uploadId": "u1" })).await;
        let (id, _) = ext.expect_request("upload_chunk").await;
        ext.answer(&id, json!({})).await;
        let (id, _) = ext.expect_request("upload_commit").await;
        ext.answer(&id, json!({ "ok": true })).await;
        up.await.unwrap().unwrap();
        // Explicitly marked local: path fast path.
        reg.local_browsers.lock().push("edge-x".to_string());
        let up = tokio::spawn({ let r = reg.clone(); async move { r.upload("edge-x", "muse", &[path], "input[type=file]", soon(10_000)).await } });
        let (id, params) = ext.expect_request("upload").await;
        assert!(params["files"].as_array().is_some_and(|f| f.len() == 1));
        ext.answer(&id, json!({ "ok": true })).await;
        up.await.unwrap().unwrap();
        let _ = std::fs::remove_file(&file);
    }

    #[tokio::test]
    async fn rename_node_syncs_config_and_old_name_hello_alias() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let path = reg.cfg_path.lock().clone().unwrap();
        std::fs::write(&path, "driver: extension\ndefaultBrowser: edge-x\ntabs:\n  muse@edge-x: muse\n  hark: hark\nextension:\n  autoTabs: [muse@edge-x]\n  localBrowsers: [edge-x]\n  tokens: []\n").unwrap();
        *reg.auto_tabs.lock() = vec!["muse@edge-x".to_string()];
        *reg.local_browsers.lock() = vec!["edge-x".to_string()];
        let tok = reg.create_token("edge-x").unwrap();
        reg.bind_token_in_memory(&tok.id, "edge-x");
        reg.persist().unwrap();
        // Pre-existing claim memory (issue #12 review): rename must
        // move it under the new node name without self-deadlocking.
        reg.last_urls.lock().insert("edge-x".into(), [
            ("muse".to_string(), "https://muse.ai/thread/aaa".to_string()),
            ("hark".to_string(), "https://hark.com/project/bbb".to_string()),
        ].into_iter().collect());
        let addr = spawn_hub(reg.clone()).await;
        let r = tokio::time::timeout(Duration::from_secs(2), reg.rename_node("edge-x", "node-b"))
            .await.expect("rename with non-empty last_urls must not deadlock").unwrap();
        assert!(reg.last_urls.lock().get("edge-x").is_none(), "old node claim memory moved");
        assert_eq!(reg.last_urls.lock()["node-b"]["muse"], "https://muse.ai/thread/aaa");
        assert_eq!(reg.last_urls.lock()["node-b"]["hark"], "https://hark.com/project/bbb");
        assert_eq!(r["browser"], "node-b"); assert_eq!(r["restartNeeded"], false);
        let yaml = std::fs::read_to_string(&path).unwrap();
        assert!(yaml.contains("muse@node-b") && yaml.contains("hark@node-b"), "{yaml}");
        assert!(!yaml.contains("defaultBrowser") && !yaml.contains("edge-x:"), "{yaml}");
        assert!(yaml.contains("prevBrowser: edge-x"), "{yaml}");
        assert_eq!(reg.rename_node("node-b", "vivaldi").await.unwrap_err().0, StatusCode::BAD_REQUEST);
        // Offline extension hellos with old name: registered as node-b, welcome carries new name.
        let (mut ext, _) = Ext::connect(addr, "edge-x", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(1)).await;
        let w = ext.recv().await;
        assert_eq!(w["ok"], true); assert_eq!(w["result"]["browserId"], "node-b");
        assert!(reg.conn("node-b").is_some());
        assert!(reg.tokens()[0].prev_browser.is_some(), "alias kept until new-name hello");
        // Next hello with new name clears the alias.
        drop(ext); tokio::time::sleep(Duration::from_millis(100)).await;
        let (mut ext, _) = Ext::connect(addr, "node-b", &tok.key, Some(ORIGIN)).await.unwrap();
        ext.hello(&tok.key, json!(1)).await; assert_eq!(ext.recv().await["ok"], true);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(reg.tokens()[0].prev_browser.is_none());
    }

    #[test]
    fn ghost_migration_and_empty_nodes_without_pairing() {
        let (reg, _g) = registry(Duration::from_secs(3600));
        let path = reg.cfg_path.lock().clone().unwrap();
        std::fs::write(&path, "driver: extension\ndefaultBrowser: vivaldi\ntabs:\n  muse: muse\n  hark: hark\n  muse@116.vivaldi: muse\nextension:\n  tokens:\n    - { id: t1, label: 116.vivaldi, key: k, createdAt: 1, browser: 116.vivaldi }\n").unwrap();
        let cfg = Config::load(&path).unwrap();
        assert!(reg.migrate_ghost_sites(&cfg, &path));
        let yaml = std::fs::read_to_string(&path).unwrap();
        assert!(!yaml.contains("defaultBrowser"), "{yaml}");
        assert!(!yaml.contains("  muse: muse"), "{yaml}");
        assert!(yaml.contains("muse@116.vivaldi"), "{yaml}");
        // No paired token + extension driver: no browsers in status.
        let (reg2, _g2) = registry(Duration::from_secs(3600));
        *reg2.driver.lock() = "extension".to_string();
        reg2.tokens.lock().clear();
        assert_eq!(reg2.console_json()["browsers"], json!([]));
        assert!(!reg2.connected());
    }
}

