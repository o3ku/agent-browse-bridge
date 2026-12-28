//! Browse relay client — mirrors src/browse.ts. One call at a time per tab (the relay refuses a second call on a
//! busy tab), busy-retry, stuck-tab recovery, `ensureTab`, and the typed helpers the adapters use.
use crate::types::SiteId;
use anyhow::{anyhow, Result};
use hyper::{Method, Request};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, Notify};

const BUSY_MS: u64 = 20_000;
const STUCK_MS: u64 = 90_000;

/// Write-operation outcome (P0-5). `Accepted` is a confirmed success
/// (the Ok path); a failure is either `Rejected` — provably not
/// applied (never sent, queued past deadline, explicit page/server
/// refusal), so the caller may retry — or `Unknown` — issued but
/// unconfirmed (timeout/disconnect after the write reached the
/// page/gateway/server), which must NEVER be auto-resent: check the
/// transcript first. Typed, so it survives anyhow instead of being
/// re-derived from message text at the API layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteOutcome { Accepted, Rejected, Unknown }
impl WriteOutcome {
    pub fn as_str(&self) -> &'static str {
        match self { WriteOutcome::Accepted => "accepted", WriteOutcome::Rejected => "rejected", WriteOutcome::Unknown => "unknown" }
    }
}

/// A failed write with its outcome. Display is the plain message, so
/// existing error text/logging is unchanged; `write_outcome()` /
/// `is_write_unknown()` recover the structure from an anyhow chain.
#[derive(Clone, Debug)]
pub struct WriteError {
    pub outcome: WriteOutcome,
    pub message: String,
}
impl WriteError {
    pub fn unknown(message: impl Into<String>) -> Self {
        WriteError { outcome: WriteOutcome::Unknown, message: message.into() }
    }
    pub fn rejected(message: impl Into<String>) -> Self {
        WriteError { outcome: WriteOutcome::Rejected, message: message.into() }
    }
}
impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{}", self.message) }
}
impl std::error::Error for WriteError {}

/// Outcome carried by an error chain, if any layer typed it.
pub fn write_outcome(e: &anyhow::Error) -> Option<WriteOutcome> {
    e.chain().find_map(|c| c.downcast_ref::<WriteError>().map(|w| w.outcome))
}
pub fn is_write_unknown(e: &anyhow::Error) -> bool {
    write_outcome(e) == Some(WriteOutcome::Unknown)
        || e.chain().any(|c| c.downcast_ref::<BrowseError>().is_some_and(|b| b.unknown_outcome))
}
/// Annotate a transport error from a write step (e.g. composer Enter):
/// unknown-outcome transport failures become typed WriteError::unknown,
/// answered refusals pass through as ordinary (rejected) errors.
pub fn classify_write_error(e: anyhow::Error, context: &str) -> anyhow::Error {
    if is_write_unknown(&e) {
        anyhow!(WriteError::unknown(format!("{context}: {e}")))
    } else { e }
}
/// Re-wrap `e` with a fuller message without losing an Unknown
/// outcome (the api_ms_lane recovery branches annotate the original
/// error; a plain bail! would strip the type P0-5 relies on).
pub fn preserve_write_outcome(e: &anyhow::Error, message: String) -> anyhow::Error {
    if is_write_unknown(e) { anyhow!(WriteError::unknown(message)) } else { anyhow!(message) }
}

#[derive(Clone, Debug)]
pub struct BrowseError {
    pub tool: String,
    pub message: String,
    pub relay_down: bool,
    pub tab_hung: bool,
    /// The request was issued and then lost (timeout/disconnect after
    /// reaching the extension/relay): if it carried a write, its
    /// outcome is unknown and it must not be repeated (P0-5).
    pub unknown_outcome: bool,
}

impl std::fmt::Display for BrowseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.tool, self.message)
    }
}
impl std::error::Error for BrowseError {}

impl BrowseError {
    pub(crate) fn msg(tool: &str, m: impl Into<String>) -> Self {
        BrowseError { tool: tool.into(), message: m.into(), relay_down: false, tab_hung: false, unknown_outcome: false }
    }
    pub(crate) fn classify(mut self) -> Self {
        let m = self.message.to_ascii_lowercase();
        self.relay_down = m.contains("connection refused") || m.contains("econnrefused") || m.contains("error sending request") || m.contains("dns error") || m.contains("connect error");
        self.tab_hung = !m.starts_with("queued:") && (m.contains("timed out") || m.contains("timeout") || m.contains("navigation") && m.contains("timeout") || m.contains("target closed") || m.contains("renderer") || m.contains("is busy"));
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct TabOpts {
    pub id: String,
    pub url: String,
    pub browser: Option<String>,
    pub keep_visible: bool,
    pub keep_open: bool,
    pub group: Option<String>,
}


/// Per-tab serial gate with two lanes (April 2026-12-25: muse list
/// burned its 15 s budget queued behind activity/probe polls on the
/// FIFO chain). High lane = user-facing api ops (list/history/send
/// via eval_timeout); low lane = polls/heartbeat. A high waiter jumps
/// queued low waiters; the holder is never preempted. Timeout errors
/// carry holder + waiter counts so a hang is diagnosable from the log.
#[derive(Default)]
struct GateState {
    holder: Option<(String, Instant)>,
    // FIFO tickets per lane: high jumps low, but order within a lane
    // is preserved (concurrent switches must stay last-wins ordered).
    high_queue: std::collections::VecDeque<u64>,
    low_queue: std::collections::VecDeque<u64>,
    next_ticket: u64,
}
#[derive(Default)]
struct TabGate { state: Mutex<GateState>, notify: Notify }
struct GateGuard(Arc<TabGate>);
impl Drop for GateGuard {
    fn drop(&mut self) {
        self.0.state.lock().holder = None;
        self.0.notify.notify_waiters();
    }
}
/// Cancellation-safe queue ticket (issue #13 P0): once enqueued, the
/// ticket must leave the queue on EVERY exit — granted, internal
/// deadline, outer timeout dropping the acquire future, or task
/// abort. Before this guard, an outer timeout (e.g. the 4 s activity
/// cap around a longer-budget high-lane eval) dropped the future
/// with its ticket still at the head: holder=none yet both lanes
/// blocked forever, since GateGuard::drop only clears the holder.
/// `armed` is cleared when the ticket is granted (popped) or already
/// removed by the internal-timeout path, so Drop never cleans twice;
/// a real removal wakes successors (the new head may now be eligible
/// while the holder is already gone).
struct WaitGuard { gate: Arc<TabGate>, high: bool, ticket: Option<u64> }
impl WaitGuard {
    /// Remove the ticket if still queued; returns whether it was.
    fn disarm_remove(&mut self) -> bool {
        let Some(t) = self.ticket.take() else { return false };
        let mut st = self.gate.state.lock();
        let q = if self.high { &mut st.high_queue } else { &mut st.low_queue };
        let before = q.len();
        q.retain(|x| *x != t);
        q.len() != before
    }
}
impl Drop for WaitGuard {
    fn drop(&mut self) {
        if self.disarm_remove() { self.gate.notify.notify_waiters(); }
    }
}
impl TabGate {
    async fn acquire(self: &Arc<Self>, name: &str, high: bool, deadline: Instant) -> std::result::Result<GateGuard, String> {
        let mut wait = WaitGuard { gate: self.clone(), high, ticket: None };
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut st = self.state.lock();
                let eligible = st.holder.is_none() && match wait.ticket {
                    None => st.high_queue.is_empty() && (high || st.low_queue.is_empty()),
                    Some(t) => if high { st.high_queue.front() == Some(&t) }
                               else { st.high_queue.is_empty() && st.low_queue.front() == Some(&t) },
                };
                if eligible {
                    if let Some(t) = wait.ticket.take() {
                        // Granted: pop our ticket and disarm the guard
                        // (ticket=None) so its Drop cannot remove a
                        // successor or wake spuriously.
                        let q = if high { &mut st.high_queue } else { &mut st.low_queue };
                        if q.front() == Some(&t) { q.pop_front(); }
                    }
                    st.holder = Some((name.to_string(), Instant::now()));
                    return Ok(GateGuard(self.clone()));
                }
                if wait.ticket.is_none() {
                    st.next_ticket += 1;
                    let t = st.next_ticket;
                    wait.ticket = Some(t);
                    if high { st.high_queue.push_back(t); } else { st.low_queue.push_back(t); }
                }
            }
            let remain = deadline.saturating_duration_since(Instant::now());
            if remain.is_zero() || tokio::time::timeout(remain, notified).await.is_err() {
                // Internal deadline: remove via the guard (disarms it),
                // then report post-removal waiter counts.
                let removed = wait.disarm_remove();
                let st = self.state.lock();
                let holder = st.holder.as_ref().map(|(n, t)| format!("{n} for {:.1}s", t.elapsed().as_secs_f64())).unwrap_or_else(|| "none".into());
                let diag = format!("queue: holder={holder} high_waiters={} low_waiters={}", st.high_queue.len(), st.low_queue.len());
                drop(st);
                if removed { self.notify.notify_waiters(); }
                return Err(diag);
            }
        }
    }
    #[cfg(test)]
    fn queue_lens(&self) -> (usize, usize, bool) {
        let st = self.state.lock();
        (st.high_queue.len(), st.low_queue.len(), st.holder.is_some())
    }
}

pub struct Browse {
    relay: String,
    token: String,
    cli: String,
    auto_start: bool,
    client: Client<HttpConnector, http_body_util::Full<bytes::Bytes>>,
    tab_chains: Arc<Mutex<HashMap<String, Arc<TabGate>>>>,
    tab_opts: Arc<Mutex<HashMap<String, TabOpts>>>,
    tab_browser: Arc<Mutex<HashMap<String, String>>>,
    /// tab slug -> site family (`muse`/`hark`). The slug of `muse@116.vivaldi` is
    /// `muse-116-vivaldi`: the family is NOT recoverable by splitting the slug,
    /// so it is recorded at registration / ensure_tab instead of derived.
    tab_family: Arc<Mutex<HashMap<String, String>>>,
    default_browser: Arc<Mutex<Option<String>>>,
    stuck_since: Arc<Mutex<HashMap<String, Instant>>>,
    /// Last real (non-heartbeat) relay call per tab; the page heartbeat skips tabs used recently.
    last_call: Arc<Mutex<HashMap<String, Instant>>>,
    /// Last SUCCESSFUL call per tab: a tab that answered seconds ago needs
    /// no wake ping / layout probe / ensure_tab round trip on switch.
    last_ok: Arc<Mutex<HashMap<String, Instant>>>,
    /// Relay status cache (5 s): the console polls /api/status every 2 s, relay state changes rarely.
    status_cache: Arc<Mutex<Option<(Instant, Value)>>>,
    starting: Arc<AsyncMutex<()>>,
    starting_at: Arc<Mutex<Option<Instant>>>,
    pub on_call: Option<Arc<dyn Fn(&str, &str, u64, bool, Option<&str>) + Send + Sync>>,
    pub on_relay_up: Option<Arc<dyn Fn() + Send + Sync>>,
    pub log: Arc<dyn Fn(String) + Send + Sync>,
    /// Dedicated-extension driver (issue #4): when set, every call is translated to the protocol's method on
    /// the (browser, family) owning the tab instead of going to the relay. main.rs sets it from `driver:`.
    pub ext: parking_lot::Mutex<Option<Arc<crate::ext::ExtRegistry>>>,
    /// Prunes deferred because the extension browser was not connected yet;
    ///补跑 on register (main wires ExtRegistry::on_register to this).
    deferred_prunes: Arc<Mutex<Vec<(String, Option<String>, String, String)>>>,
}

impl Browse {
    pub fn new(relay: String, token: String, cli: Option<String>, auto_start: bool, log: Arc<dyn Fn(String) + Send + Sync>) -> Self {
        Self::with_trace(relay, token, cli, auto_start, log, None)
    }

    /// `trace`: called after every relay call with (tool, ms, ok, error) — the console's 调用记录 pane.
    pub fn with_trace(relay: String, token: String, cli: Option<String>, auto_start: bool, log: Arc<dyn Fn(String) + Send + Sync>, trace: Option<Arc<dyn Fn(&str, &str, u64, bool, Option<&str>) + Send + Sync>>) -> Self {
        let cli = cli.or_else(|| {
            let local = dirs_home().join(".local").join("bin").join(if cfg!(windows) { "browse.exe" } else { "browse" });
            local.exists().then_some(local.to_string_lossy().into_owned()).or_else(|| std::env::var("BROWSE_CLI").ok()).or_else(|| Some("browse".into()))
        }).unwrap_or_else(|| "browse".into());
        Browse {
            relay,
            token,
            cli,
            auto_start,
            // 300 s idle pool (was 90 s): heartbeat/status traffic keeps the relay connection warm anyway, and a
            // longer pool avoids a fresh TCP handshake after a quiet stretch. Loopback only, no fd pressure.
            client: Client::builder(TokioExecutor::new()).pool_idle_timeout(Duration::from_secs(300)).build(HttpConnector::new()),
            tab_chains: Arc::default(),
            tab_opts: Arc::default(),
            tab_browser: Arc::default(),
            tab_family: Arc::default(),
            default_browser: Arc::default(),
            stuck_since: Arc::default(),
            last_call: Arc::default(),
            last_ok: Arc::default(),
            status_cache: Arc::default(),
            starting: Arc::default(),
            starting_at: Arc::default(),
            on_call: trace,
            on_relay_up: None,
            log,
            ext: parking_lot::Mutex::new(None),
            deferred_prunes: Arc::default(),
        }
    }

    fn chain(&self, tab: &str) -> Arc<TabGate> {
        self.tab_chains.lock().entry(tab.to_string()).or_insert_with(|| Arc::new(TabGate::default())).clone()
    }

    /// When the tab last had a real (non-heartbeat) relay call, if ever in this process.
    pub fn last_call(&self, tab: &str) -> Option<Instant> { self.last_call.lock().get(tab).copied() }

    /// Tab answered a call within `secs`: switch fast path may skip probes.
    pub fn recently_ok(&self, tab: &str, secs: u64) -> bool {
        self.last_ok.lock().get(tab).is_some_and(|t| t.elapsed() < Duration::from_secs(secs))
    }

    /// One call at a time per tab; retries "busy"; re-spawns the relay when it is down; recovers a stuck tab.
    pub async fn call(&self, name: &str, args: Value, timeout_ms: u64) -> Result<Value> {
        self.call_impl(name, args, timeout_ms, true, false).await
    }
    /// High-lane variant: user-facing ops jump queued polls.
    pub async fn call_prio(&self, name: &str, args: Value, timeout_ms: u64) -> Result<Value> {
        self.call_impl(name, args, timeout_ms, true, true).await
    }

    /// Heartbeat variant: same path, but does not count as tab activity for the skip check.
    pub async fn call_heartbeat(&self, name: &str, args: Value, timeout_ms: u64) -> Result<Value> {
        self.call_impl(name, args, timeout_ms, false, false).await
    }

    async fn call_impl(&self, name: &str, args: Value, timeout_ms: u64, touch: bool, high: bool) -> Result<Value> {
        let t0 = Instant::now();
        // `tabs new` addresses the tab by `id`, every other call by `tab`;
        // missing the `id` form sent family "" to the extension
        // (`unknown site: ` with an empty name).
        let tab = args.get("tab").and_then(|t| t.as_str())
            .or_else(|| args.get("id").and_then(|t| t.as_str()))
            .unwrap_or("").to_string();
        if let Some(ext) = self.ext() { return self.ext_call(&ext, name, args, timeout_ms, touch, high).await; }
        if touch && !tab.is_empty() { self.last_call.lock().insert(tab.clone(), Instant::now()); }
        // Scope every tab call to the browser that owns the tab id. Two browsers may use the same tab id
        // (`muse` in Edge, `muse-he` in Helium is the convention, but after a browser restart the relay resolves a bare
        // id to whichever browser claimed it first -> "relay error" on the other one). ensure_tab recorded the owner.
        let mut args = args;
        // (navigate is the exception: the relay takes `browser` only when navigate opens a tab, i.e. without `tab`.)
        if !tab.is_empty() && name != "navigate" && args.get("browser").is_none() {
            let known = self.tab_browser.lock().get(&tab).cloned();
            let b = match known { Some(b) => Some(b), None => self.default_browser_id().await };
            if let Some(b) = b { if let Some(o) = args.as_object_mut() { o.insert("browser".into(), Value::String(b)); } }
        }
        let chain = self.chain(&tab);
        // Queueing behind another call on this tab counts against the budget:
        // a poll must not hang unboundedly behind a 2-minute send eval.
        let _permit = match chain.acquire(name, high, t0 + Duration::from_millis(timeout_ms)).await {
            Ok(p) => p,
            Err(diag) => {
                let e = BrowseError::msg(name, format!("queued: deadline expired before {name} was sent ({diag}); page not contacted"));
                if let Some(f) = &self.on_call { f(name, &tab, t0.elapsed().as_millis() as u64, false, Some(&e.message)); }
                return Err(anyhow!(e));
            }
        };
        let r = self.call_retry(name, args.clone(), timeout_ms, t0, &tab).await;
        match r {
            Ok(v) => {
                if !tab.is_empty() {
                    self.stuck_since.lock().remove(&tab);
                    self.last_ok.lock().insert(tab.clone(), Instant::now());
                }
                if let Some(f) = &self.on_call {
                    f(name, &tab, t0.elapsed().as_millis() as u64, true, None);
                }
                Ok(v)
            }
            Err(e) => {
                let e = e.downcast::<BrowseError>().map(|b| b.classify()).unwrap_or_else(|_| BrowseError::msg(name, "relay error"));
                let mut err = e;
                // Never repeat a call whose outcome is unknown (P0-5),
                // even if it also looks like relay_down.
                if err.relay_down && !err.unknown_outcome && self.auto_start {
                    self.ensure_relay().await?;
                    match self.call_retry(name, args, timeout_ms, t0, &tab).await {
                        Ok(v) => {
                            if let Some(f) = &self.on_call {
                                f(name, &tab, t0.elapsed().as_millis() as u64, true, None);
                            }
                            return Ok(v);
                        }
                        Err(e2) => err = e2.downcast::<BrowseError>().map(|b| b.classify()).unwrap_or(BrowseError::msg(name, "relay error")),
                    }
                }
                if let Some(f) = &self.on_call {
                    f(name, &tab, t0.elapsed().as_millis() as u64, false, Some(&err.message));
                }
                Err(anyhow!(err))
            }
        }
    }

    async fn call_retry(&self, name: &str, args: Value, timeout_ms: u64, t0: Instant, tab: &str) -> Result<Value> {
        let mut attempt = 0u64;
        loop {
            match self.call_inner(name, &args, timeout_ms).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let msg = e.to_string();
                    let busy = msg.to_ascii_lowercase().contains("is busy: another call is running");
                    if !busy || t0.elapsed().as_millis() as u64 > BUSY_MS || attempt >= 25 {
                        if busy {
                            self.note_busy(tab).await;
                        }
                        return Err(e);
                    }
                    tokio::time::sleep(Duration::from_millis((200 + attempt * 150).min(1_000))).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn call_inner(&self, name: &str, args: &Value, timeout_ms: u64) -> Result<Value> {
        let url = format!("{}/tools/call", self.relay);
        let body = json!({ "name": name, "arguments": args });
        let req = Request::builder().method(Method::POST).uri(&url).header("authorization", format!("Bearer {}", self.token)).header("content-type", "application/json");
        let req = req.body(http_body_util::Full::new(bytes::Bytes::from(body.to_string()))).map_err(|e| anyhow!(BrowseError::msg(name, e.to_string())))?;
        let fut = async {
            let res = self.client.request(req).await.map_err(|e| anyhow!(BrowseError::msg(name, format!("error sending request: {e}"))))?;
            let (parts, body) = res.into_parts();
            let bytes = http_body_util::BodyExt::collect(body).await.map_err(|e| BrowseError::msg(name, e.to_string()))?.to_bytes();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let data: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let content_text = data.get("content").and_then(|c| c.get(0)).and_then(|c| c.get("text")).and_then(|t| t.as_str()).unwrap_or("").to_string();
            if parts.status.as_u16() >= 400 || data.get("error").is_some_and(|e| !e.is_null()) || data.get("isError").and_then(|b| b.as_bool()).unwrap_or(false) {
                let msg = match data.get("error") {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Object(o)) => o.get("message").and_then(|m| m.as_str()).unwrap_or(&content_text).to_string(),
                    _ if !content_text.is_empty() => content_text,
                    _ => format!("HTTP {}", parts.status.as_u16()),
                };
                return Err(anyhow!(BrowseError::msg(name, msg)));
            }
            if let Some(sc) = data.get("structuredContent") {
                if !sc.is_null() {
                    return Ok(sc.clone());
                }
            }
            Ok(serde_json::from_str(&content_text).unwrap_or(Value::String(content_text)))
        };
        match tokio::time::timeout(Duration::from_millis(timeout_ms), fut).await {
            Ok(r) => r,
            Err(_) => {
                // Issued to the relay and unconfirmed (P0-5): a write
                // behind this may still land — outcome unknown.
                let mut e = BrowseError::msg(name, format!("timed out after {timeout_ms} ms waiting for page"));
                e.unknown_outcome = true;
                Err(anyhow!(e))
            }
        }
    }

    /// A tab that keeps answering "busy" long after any of our calls could still be running holds a relay-side
    /// operation that never finished: close it (by numeric id) and reopen with its last options.
    async fn note_busy(&self, tab: &str) {
        let since = *self.stuck_since.lock().entry(tab.to_string()).or_insert_with(Instant::now);
        if since.elapsed().as_millis() < u128::from(STUCK_MS) {
            return;
        }
        (self.log)(format!("browse: 标签页 {tab} 已经 busy {}s，关闭后重开", since.elapsed().as_secs()));
        if let Ok(Value::Object(_)) = self.call_inner("status", &json!({}), 15_000).await {
            let list = self.call_inner("tabs", &json!({}), 15_000).await.unwrap_or(Value::Null);
            let hit = list.get("tabs").and_then(|t| t.as_array()).and_then(|a| a.iter().find(|t| t.get("id").and_then(|i| i.as_str()) == Some(tab)));
            let numeric = hit.and_then(|h| crate::util::tab_id_of(h.get("tab")));
            let Some(numeric) = numeric else {
                (self.log)(format!("browse: 标签页 {tab} 一直 busy，但它已经不存在了"));
                self.stuck_since.lock().remove(tab);
                return;
            };
            let browser = self.tab_browser.lock().get(tab).cloned();
            let _ = self.call_inner("tabs", &json!({"action":"close","tab":numeric,"browser":browser}), 15_000).await;
            let opts = self.tab_opts.lock().get(tab).cloned();
            if let Some(opts) = opts {
                let browser = self.tab_browser.lock().get(tab).cloned();
                let _ = self.call_inner("tabs", &json!({"action":"new","id":opts.id,"url":opts.url,"keepVisible":opts.keep_visible,"keepOpen":opts.keep_open,"group":opts.group,"browser":browser}), 60_000).await;
            }
            self.stuck_since.lock().remove(tab);
        }
    }

    /// Resolve once the relay answers; spawn it first if needed. Concurrent callers share one attempt.
    pub async fn ensure_relay(&self) -> Result<()> {
        if let Some(ext) = self.ext() { return ext.wait_connected(Duration::from_secs(30)).await; }
        if self.call_inner("status", &json!({}), 5_000).await.is_ok() {
            return Ok(());
        }
        let _g = self.starting.lock().await;
        let recent = self.starting_at.lock().map(|at| at.elapsed() < Duration::from_secs(10)).unwrap_or(false);
        if recent && self.call_inner("status", &json!({}), 5_000).await.is_ok() {
            return Ok(());
        }
        self.start_relay().await
    }

    /// ensure_relay for one tab's browser: other offline browsers don't stall it.
    pub async fn ensure_relay_for(&self, tab: &str) -> Result<()> {
        if let Some(ext) = self.ext() {
            let browser = self.tab_browser.lock().get(tab).cloned()
                .or_else(|| ext.browser_for(&self.family_for_tab(tab, &json!({}))));
            return match browser {
                Some(b) => ext.wait_connected_for(&b, Duration::from_secs(30)).await,
                None => ext.wait_connected(Duration::from_secs(30)).await,
            };
        }
        self.ensure_relay().await
    }
    /// Is this tab's browser connected (extension driver)? Relay driver: unknown = true.
    pub fn tab_browser_connected(&self, tab: &str) -> bool {
        let Some(ext) = self.ext() else { return true };
        let browser = self.tab_browser.lock().get(tab).cloned()
            .or_else(|| ext.browser_for(&self.family_for_tab(tab, &json!({}))));
        browser.is_some_and(|b| ext.browser_connected(&b))
    }

    /// Seconds since the browser owning this tab (re)connected to the hub; None without the extension driver.
    pub fn browser_connected_secs_ago(&self, tab: &str) -> Option<u64> {
        let ext = self.ext()?;
        let browser = self.tab_browser.lock().get(tab).cloned()
            .or_else(|| ext.browser_for(&self.family_for_tab(tab, &json!({}))))?;
        ext.browser_connected_secs_ago(&browser)
    }

    async fn start_relay(&self) -> Result<()> {
        (self.log)("Browse relay 不可达，正在启动 `browse serve` …".into());
        // Detached on Windows via `cmd /c start /b` so restarting the hub never takes the relay down with it.
        let mut cmd = if cfg!(windows) {
            let comspec = std::env::var("ComSpec").unwrap_or_else(|_| "cmd.exe".into());
            let mut c = tokio::process::Command::new(comspec);
            c.args(["/c", "start", "", "/b", &self.cli, "serve"]);
            c
        } else {
            let mut c = tokio::process::Command::new(&self.cli); c.args(["serve"]); c
        };
        cmd.stdin(std::process::Stdio::null()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
        #[cfg(windows)]
        cmd.creation_flags(0x0000_0008); // DETACHED_PROCESS
        let _ = cmd.spawn();
        *self.starting_at.lock() = Some(Instant::now());
        let t0 = Instant::now();
        while t0.elapsed() < Duration::from_secs(40) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if self.call_inner("status", &json!({}), 5_000).await.is_ok() {
                (self.log)(format!("Browse relay 已就绪（{}s）", t0.elapsed().as_secs()));
                if let Some(f) = &self.on_relay_up {
                    f();
                }
                return Ok(());
            }
        }
        Err(anyhow!("Browse relay 启动超时：请手动运行 `browse serve`"))
    }

    /// `tabs new` with the same id re-opens the tab if the user closed it; otherwise it is a no-op.
    /// Record which browser owns a tab id (from config, at startup, before the relay is even up).
    /// The relay's default browser id, looked up once (and again if it was not known yet, e.g. before the relay came up).
    async fn default_browser_id(&self) -> Option<String> {
        if let Some(d) = self.default_browser.lock().clone() { return Some(d); }
        // call_inner, not call(): status has no tab, and going through call() would recurse.
        let st = self.call_inner("status", &json!({}), 15_000).await.ok()?;
        let id = st.get("extension").and_then(|e| e.get("browsers")).and_then(|a| a.as_array()).and_then(|a| a.iter().find(|b| b.get("default").and_then(|d| d.as_bool()).unwrap_or(false))).and_then(|b| b.get("id")).and_then(|i| i.as_str()).map(String::from);
        if let Some(id) = &id { *self.default_browser.lock() = Some(id.clone()); }
        id
    }

    /// Current extension driver, if driver=extension (hot-switchable).
    pub fn ext(&self) -> Option<Arc<crate::ext::ExtRegistry>> { self.ext.lock().clone() }
    pub fn set_ext(&self, ext: Option<Arc<crate::ext::ExtRegistry>>) { *self.ext.lock() = ext; }
    pub fn register_browser(&self, tab: &str, browser: Option<String>) {
        if let Some(b) = browser {
            let mut m = self.tab_browser.lock();
            if let Some(old) = m.get(tab) {
                if *old != b { (self.log)(format!("browse: tab slug {tab} 已注册浏览器 {old}，又注册 {b}（slug 碰撞？）保留先注册的")); return; }
            }
            m.insert(tab.to_string(), b);
        }
    }

    /// Record which site family a tab slug belongs to (main.rs knows the site
    /// key; the slug alone does not — `muse@116.vivaldi` slugs to
    /// `muse-116-vivaldi`, and splitting that on `@`/`-`/`.` guesses wrong).
    pub fn register_family(&self, tab: &str, family: &str) {
        let mut m = self.tab_family.lock();
        if let Some(old) = m.get(tab) {
            if old != family { (self.log)(format!("browse: tab slug {tab} 已注册 family {old}，又注册 {family}（slug 碰撞？）保留先注册的")); return; }
        }
        m.insert(tab.to_string(), family.to_string());
    }

    /// Family for an extension call addressed by tab slug: the registered
    /// mapping first, then the call's own URL host (`tabs new` / navigate),
    /// then a bare `muse`/`hark` tab id. Never the slug itself — the
    /// extension only accepts the family name (`unknown site: muse-116-vivaldi`).
    fn family_for_tab(&self, tab: &str, args: &Value) -> String {
        if let Some(f) = self.tab_family.lock().get(tab) { return f.clone(); }
        let url = args.get("url").and_then(|u| u.as_str()).map(String::from)
            .or_else(|| self.tab_opts.lock().get(tab).map(|o| o.url.clone()))
            .unwrap_or_default();
        if let Some(f) = family_for_url(&url) { return f.to_string(); }
        let f = crate::types::family_of(tab);
        if f == "muse" || f == "hark" { f.to_string() } else { String::new() }
    }

    /// One tab per (browser, site). The relay keeps every tab the hub ever opened (a browser restart loses the
    /// ids, a config change renames them, a 0x0 reopen leaves the old one behind), so a browser accumulates
    /// `muse`, `muse-he` and `muse-helium-this-computer` for the same muse.ai. Close the ones this hub does not use:
    /// in our group, in the same browser, on a page of the same site (by host), with another id. The user's own
    /// tabs (no group, or lent) are never touched. Called once per site before its ensure_tab.
    pub async fn prune_duplicates(&self, keep_tab: &str, browser: Option<&str>, host: &str, group: &str) -> Result<usize> {
        if let Some(ext) = self.ext() {
            // Extension: `prune {site}` on the extension (it only ever closes pages it marked); before the browser
            // is connected there is nothing to prune and nobody to ask — the adapter's first ensure_ready prunes.
            let browser = browser.map(String::from).or_else(|| self.tab_browser.lock().get(keep_tab).cloned()).or_else(|| ext.browser_for(&self.family_for_tab(keep_tab, &json!({}))));
            let Some(browser) = browser.clone().filter(|b| ext.conn(b).is_some()) else {
                // Not connected yet: defer instead of silently never pruning.
                // ExtRegistry::on_register补跑 via run_deferred_prunes.
                let entry = (keep_tab.to_string(), browser, host.to_string(), group.to_string());
                let mut q = self.deferred_prunes.lock();
                if !q.contains(&entry) { q.push(entry); }
                return Ok(0);
            };
            let r = self.call("prune", json!({"tab": keep_tab, "browser": browser}), 15_000).await?;
            return Ok(r.get("closed").and_then(|c| c.as_u64()).unwrap_or(0) as usize);
        }
        let list = self.call_inner("tabs", &json!({"action":"list"}), 20_000).await?;
        let tabs = list.get("tabs").and_then(|t| t.as_array()).cloned().unwrap_or_default();
        let mut closed = 0usize;
        for t in tabs {
            let id = t.get("id").and_then(|x| x.as_str()).unwrap_or("");
            let same_browser = match browser { Some(b) => t.get("browser").and_then(|x| x.as_str()) == Some(b), None => true };
            let url = t.get("url").and_then(|x| x.as_str()).unwrap_or("");
            let same_host = crate::util::url_host(url).as_deref() == Some(host);
            let ours = t.get("group").and_then(|g| g.as_str()) == Some(group) && !t.get("lent").and_then(|l| l.as_bool()).unwrap_or(false);
            if ours && same_browser && same_host && id != keep_tab && !id.is_empty() {
                let num = crate::util::tab_id_of(t.get("tab")).unwrap_or(0);
                if num > 0 && self.call_inner("tabs", &json!({"action":"close","tab":num,"browser":browser}), 15_000).await.is_ok() { closed += 1; }
            }
        }
        Ok(closed)
    }

    ///补跑 prunes deferred while `browser` was offline (register callback).
    pub async fn run_deferred_prunes(&self, browser: &str) {
        let due: Vec<_> = {
            let mut q = self.deferred_prunes.lock();
            let (due, keep): (Vec<_>, Vec<_>) = q.drain(..).partition(|(_, b, _, _)| b.as_deref().is_none_or(|x| x == browser));
            *q = keep;
            due
        };
        for (tab, b, host, group) in due {
            match self.prune_duplicates(&tab, b.as_deref(), &host, &group).await {
                Ok(n) if n > 0 => (self.log)(format!("browse: 补跑 prune {tab}：closed {n} duplicate tab(s)")),
                Err(e) => (self.log)(format!("browse: 补跑 prune {tab}: {e}")),
                _ => {}
            }
        }
    }
    pub fn deferred_prune_count(&self) -> usize { self.deferred_prunes.lock().len() }

    pub async fn ensure_tab(&self, opts: TabOpts) -> Result<Value> {
        // Fast path: extension claim live and tab answered recently — the
        // open/claim round trip would only re-confirm what we just used.
        // A stale claim surfaces as not_claimed on the next call, which
        // reallocates and retries (ext_call).
        if let Some(ext) = self.ext() {
            if self.recently_ok(&opts.id, 30) {
                if let (Some(browser), Some(family)) = (&opts.browser, family_for_url(&opts.url)) {
                    if ext.claimed_tab(browser, family).is_some() {
                        self.tab_opts.lock().insert(opts.id.clone(), opts.clone());
                        self.tab_browser.lock().insert(opts.id.clone(), browser.clone());
                        self.tab_family.lock().insert(opts.id.clone(), family.to_string());
                        return Ok(json!({ "claimed": true, "fastPath": true }));
                    }
                }
            }
        }
        self.tab_opts.lock().insert(opts.id.clone(), opts.clone());
        if let Some(b) = &opts.browser {
            self.tab_browser.lock().insert(opts.id.clone(), b.clone());
        }
        if let Some(f) = family_for_url(&opts.url) {
            self.tab_family.lock().insert(opts.id.clone(), f.to_string());
        }
        self.call("tabs", json!({"action":"new","id":opts.id,"url":opts.url,"keepVisible":opts.keep_visible,"keepOpen":opts.keep_open,"group":opts.group,"browser":opts.browser}), 60_000).await
    }

    /// Close the tab (even if its page is hung) and open it fresh; the next ensure_ready() waits for the page.
    pub async fn reopen(&self, opts: TabOpts) -> Result<()> {
        // Extension: remember the claimed tab so we can verify the reopen
        // actually produced a FRESH tab, not the same hung one re-claimed.
        let ext_before = self.ext().as_ref().and_then(|ext| {
            let browser = opts.browser.clone().or_else(|| self.tab_browser.lock().get(&opts.id).cloned())?;
            let family = self.family_for_tab(&opts.id, &json!({}));
            ext.claimed_tab(&browser, &family).map(|id| (browser, family, id))
        });
        let _ = self.call("tabs", json!({"action":"close","tab":opts.id}), 15_000).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        self.ensure_tab(opts).await?;
        if let (Some(ext), Some((browser, family, old))) = (self.ext(), ext_before) {
            let mut fresh = false;
            for _ in 0..12 {
                match ext.claimed_tab(&browser, &family) {
                    Some(id) if id != old => { fresh = true; break; }
                    _ => tokio::time::sleep(Duration::from_millis(250)).await,
                }
            }
            if !fresh {
                (self.log)(format!("browse: reopen {} 后 claim 仍是旧 tab {old}（close 未生效？）", family));
                return Err(anyhow!("reopen did not produce a fresh tab for {family} in {browser} (still tab {old})"));
            }
        }
        Ok(())
    }

    pub async fn snapshot(&self, tab: &str) -> Result<String> {
        self.snapshot_budget(tab, 30_000).await
    }
    /// Snapshot with a caller budget: hot paths (panel outline during a
    /// switch) must not let one slow accessibility-tree read (observed
    /// 20-25 s on muse) stall the whole switch behind it.
    pub async fn snapshot_budget(&self, tab: &str, timeout_ms: u64) -> Result<String> {
        Ok(self.call("snapshot", json!({"tab":tab,"maxItems":200}), timeout_ms).await?.as_str().unwrap_or("").to_string())
    }

    pub async fn click(&self, tab: &str, target: &str) -> Result<Value> {
        let is_ref = target.chars().all(|c| c.is_ascii_alphanumeric()) && (target.starts_with('e') || target.starts_with('a') || target.starts_with('f'));
        let args = if is_ref { json!({"tab":tab,"ref":target}) } else { json!({"tab":tab,"selector":target}) };
        self.call("click", args, 60_000).await
    }

    pub async fn press(&self, tab: &str, target: &str, key: &str) -> Result<Value> {
        let is_ref = target.chars().all(|c| c.is_ascii_alphanumeric()) && (target.starts_with('e') || target.starts_with('a') || target.starts_with('f'));
        let args = if is_ref { json!({"tab":tab,"ref":target,"key":key}) } else { json!({"tab":tab,"selector":target,"key":key}) };
        self.call("press", args, 60_000).await
    }

    pub async fn upload(&self, tab: &str, files: Vec<String>) -> Result<Value> {
        self.call("upload", json!({"tab":tab,"files":files,"selector":"input[type=file]"}), 180_000).await
    }

    pub async fn fill_submit(&self, tab: &str, ref_: &str, value: &str, force: bool) -> Result<Value> {
        self.call("fill", json!({"tab":tab,"ref":ref_,"value":value,"submit":true,"force":force}), 120_000).await
    }

    /// fill_submit addressed by CSS selector instead of a snapshot ref: saves the full accessibility-tree
    /// snapshot (maxItems 200) that finding the composer ref used to cost on every send. Callers fall back to
    /// snapshot+ref when the relay rejects the selector form.
    pub async fn fill_submit_selector(&self, tab: &str, selector: &str, value: &str, force: bool) -> Result<Value> {
        self.call("fill", json!({"tab":tab,"selector":selector,"value":value,"submit":true,"force":force}), 120_000).await
    }

    /// Raw eval; returns the `value` when the relay wraps one. 30 s budget:
    /// activity/list/probe/transcript evals are page-local JS, and a 120 s
    /// budget let one hung page stall every poll behind it. Genuinely long
    /// evals (attachment download phases) use eval_long.
    pub async fn eval(&self, tab: &str, expression: &str) -> Result<Value> {
        self.eval_budget(tab, expression, 30_000).await
    }
    /// Small read-only evals on hot paths (url/probe/activity/list/current
    /// name): 8 s is generous for page-local JS, and a hung one must fail
    /// fast instead of occupying the per-tab chain (and the extension's
    /// per-site queue) for 30 s while a switch waits behind it.
    pub async fn eval_quick(&self, tab: &str, expression: &str) -> Result<Value> {
        self.eval_budget(tab, expression, 8_000).await
    }
    pub async fn eval_long(&self, tab: &str, expression: &str) -> Result<Value> {
        self.eval_budget(tab, expression, 120_000).await
    }
    /// Caller-chosen budget (muse borrowed-connection ops: one gateway
    /// round trip must fail segmented, well under the console's 25 s).
    pub async fn eval_timeout(&self, tab: &str, expression: &str, timeout_ms: u64) -> Result<Value> {
        // User-facing api ops (muse/hark list/history/send): high lane,
        // never queued behind activity/probe polls.
        let r = self.call_prio("eval", json!({"tab":tab,"expression":expression}), timeout_ms).await?;
        if let Some(o) = r.as_object() {
            if let Some(v) = o.get("value") { return Ok(v.clone()); }
        }
        Ok(r)
    }
    async fn eval_budget(&self, tab: &str, expression: &str, timeout_ms: u64) -> Result<Value> {
        let r = self.call("eval", json!({"tab":tab,"expression":expression}), timeout_ms).await?;
        if let Some(o) = r.as_object() {
            if let Some(v) = o.get("value") {
                return Ok(v.clone());
            }
        }
        Ok(r)
    }

    /// Low-lane heartbeat eval: never jumps queued user ops, and does
    /// not count as tab activity for the heartbeat skip check.
    pub async fn eval_heartbeat(&self, tab: &str, expression: &str, timeout_ms: u64) -> Result<Value> {
        let r = self.call_heartbeat("eval", json!({"tab":tab,"expression":expression}), timeout_ms).await?;
        if let Some(o) = r.as_object() {
            if let Some(v) = o.get("value") { return Ok(v.clone()); }
        }
        Ok(r)
    }

    /// Page heartbeat / wake probe: one read-only eval returning "<readyState>:<composer?>:<url>".
    /// No navigation, click or reload; pure local JS in the page, consumes no agent quota.
    /// Short timeout so a hung page fails fast. The URL lets the heartbeat spot a login page.
    pub async fn ping(&self, tab: &str) -> Result<Value> {
        self.call_heartbeat("eval", json!({"tab":tab,"expression":"document.readyState + ':' + (!!document.querySelector('[data-hatch-composer-root] textarea, [data-testid=\"chat-input\"], textarea, [contenteditable=\"true\"]')) + ':' + location.href"}), 8_000).await
    }

    pub async fn navigate(&self, tab: &str, url: &str) -> Result<Value> {
        let r = self.call("navigate", json!({"tab":tab,"url":url}), 60_000).await;
        // Char-truncate (byte slicing panicked on multibyte URLs) + hub log.
        let shown = crate::util::truncate_chars(url, 50);
        match &r { Ok(v) => (self.log)(format!("navigate -> {shown}: {v}")), Err(e) => (self.log)(format!("navigate -> {shown}: ERR {e}")) }
        r
    }

    /// Same-document navigation for muse (ext 0.4.41 `navigate{mode:"spa"}`): push the route + popstate so
    /// the router switches in place; the document and gateway runtime survive. The caller verifies the
    /// view switched and falls back to `navigate` (full) if it did not.
    pub async fn navigate_spa(&self, tab: &str, url: &str) -> Result<Value> {
        let r = self.call("navigate", json!({"tab":tab,"url":url,"mode":"spa"}), 60_000).await;
        let shown = crate::util::truncate_chars(url, 50);
        match &r { Ok(v) => (self.log)(format!("navigate(spa) -> {shown}: {v}")), Err(e) => (self.log)(format!("navigate(spa) -> {shown}: ERR {e}")) }
        r
    }

    pub async fn reload(&self, tab: &str) -> Result<Value> {
        self.call("navigate", json!({"tab":tab,"reload":true}), 60_000).await
    }

    /// Last-resort muse sleep recovery in the dedicated extension
    /// (protocol §4 recover_runtime). Relay/Browse has no equivalent:
    /// fail clearly instead of sending it a tool it does not know.
    pub async fn recover_runtime(&self, tab: &str, reason: &str, trigger_count: u64,
        probe_expression: &str, probe_after_reload_expression: &str, keep_attached_ms: u64, skip_if_active: bool) -> Result<Value> {
        if self.ext().is_none() {
            return Err(anyhow!(BrowseError::msg("recover_runtime",
                "unknown_method: debugger 睡眠恢复只在专用扩展驱动可用，请切换到 extension 驱动并升级扩展")));
        }
        self.call_prio("recover_runtime", json!({
            "tab": tab, "reason": reason, "triggerCount": trigger_count,
            "probeExpression": probe_expression,
            "probeAfterReloadExpression": probe_after_reload_expression,
            // ext 0.4.40: keep the recovered hidden tab attached (focus emulation on) for this window;
            // 0 = detach at once (old extensions ignore the field).
            "keepAttachedMs": keep_attached_ms,
            // ext 0.4.42: a tab the user is looking at is skipped (stage=tab_active) instead of getting the
            // automation banner; used by the proactive re-attach after a hub restart. Old extensions ignore it.
            "skipIfActive": skip_if_active,
        }), 40_000).await
    }

    /// Relay / extension / browsers state for the console's status card.
    pub async fn status(&self) -> Value {
        if let Some(ext) = self.ext() { return ext.status_json(); }
        if let Some((at, v)) = self.status_cache.lock().as_ref() {
            if at.elapsed() < Duration::from_secs(5) { return v.clone(); }
        }
        let v = self.call("status", json!({}), 15_000).await.unwrap_or(Value::Null);
        *self.status_cache.lock() = Some((Instant::now(), v.clone()));
        v
    }

    pub fn tabs_for_site(&self, site: &SiteId) -> Option<TabOpts> {
        self.tab_opts.lock().get(site).cloned()
    }

    /// Trace callback: (tool, tab slug, ms, ok, err). The tab lets the console attribute an eval to a
    /// site (2026-12-25: every trace line read `eval 3508 failed` with no way to tell hark from muse).
    fn trace(&self, name: &str, tab: &str, t0: Instant, ok: bool, err: Option<&str>) {
        if let Some(f) = &self.on_call { f(name, tab, t0.elapsed().as_millis() as u64, ok, err); }
    }

    /// Extension driver: the adapters keep speaking the relay's tool vocabulary; each call becomes the protocol's
    /// method on the (browser, family) that owns the tab (docs/ext-protocol.md §4). Same per-tab chain, same
    /// trace, same "driver down -> wait -> retry once" shape as the relay path; `not_claimed`/`tab_gone` on an
    /// idempotent method re-run the claim allocation once before giving up.
    async fn ext_call(&self, ext: &Arc<crate::ext::ExtRegistry>, name: &str, args: Value, timeout_ms: u64, touch: bool, high: bool) -> Result<Value> {
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_millis(timeout_ms);
        // `tabs new` addresses the tab by `id`, every other call by `tab`;
        // missing the `id` form sent family "" to the extension
        // (`unknown site: ` with an empty name).
        let tab = args.get("tab").and_then(|t| t.as_str())
            .or_else(|| args.get("id").and_then(|t| t.as_str()))
            .unwrap_or("").to_string();
        if touch && !tab.is_empty() { self.last_call.lock().insert(tab.clone(), Instant::now()); }
        let (method, mut params, mut idempotent) = match ext_request(name, &args) {
            Ok(Some(x)) => x,
            Ok(None) => return Ok(ext.status_json()),
            Err(e) => { self.trace(name, &tab, t0, false, Some(&e.message)); return Err(anyhow!(e)); }
        };
        // Protocol §7: an eval's idempotency is the call site's to declare. The hub's own heartbeat probe is the
        // read-only eval (touch = false); every other eval may carry side effects and is never repeated.
        if method == "eval" { idempotent = !touch; }
        let family = self.family_for_tab(&tab, &args);
        // `close_tab` is addressed by tab id (console "close leftover page"): no family routing, no waiting.
        // The caller may name the browser — tab ids repeat across browsers.
        let on_tab = (method == "close_tab").then(|| crate::util::tab_id_of(args.get("tab")).filter(|n| *n > 0)).flatten();
        let browser = args.get("browser").and_then(|b| b.as_str()).map(String::from)
            .or_else(|| if on_tab.is_some() { None } else { self.tab_browser.lock().get(&tab).cloned() })
            .or_else(|| if on_tab.is_some() { None } else { ext.browser_for(&family) })
            .unwrap_or_default();
        // Pin the target before queueing. Never retarget a pending reload or
        // recovery after a claim switch or a retry on a replacement socket.
        if matches!(method, "reload" | "recover_runtime") {
            let Some(epoch) = ext.conn(&browser).and_then(|c| c.recovery_epoch(&family)) else {
                return Err(anyhow!(BrowseError::msg(name, "claim_changed: 没有已确认的恢复目标")));
            };
            params["_claimEpoch"] = json!(epoch);
        }
        let chain = self.chain(&tab);
        // Queueing counts against the deadline (see relay path).
        let _permit = match chain.acquire(name, high, deadline).await {
            Ok(p) => p,
            Err(diag) => {
                let e = BrowseError::msg(name, format!("queued: deadline expired before {method} was sent ({diag}); page not contacted"));
                self.trace(name, &tab, t0, false, Some(&e.message));
                return Err(anyhow!(e));
            }
        };
        let r = ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await;
        let r = match r {
            // Never written (no connection for that browser): wait for THAT
            // browser within the SAME budget, once — not every bound browser.
            Err(e) if e.code == "not_connected" && !e.sent && on_tab.is_none() => {
                let _ = ext.wait_connected_for(&browser, deadline.saturating_duration_since(Instant::now()).min(Duration::from_secs(5))).await;
                if Instant::now() >= deadline { Err(e) } else { ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await }
            }
            // not_claimed/tab_gone means the extension refused BEFORE acting
            // on the page, so even non-idempotent methods (click/fill/upload)
            // are safe to retry once after reallocation.
            // not_claimed is refused before acting (safe for any method).
            // tab_gone can also surface after an eval ran (host-permission
            // classification when the tab navigated off-site), so a
            // non-idempotent eval is NOT repeated on tab_gone (P0-5).
            Err(e) if on_tab.is_none() && (e.code == "not_claimed"
                || (e.code == "tab_gone" && !(method == "eval" && !idempotent))) => {
                ext.reallocate(&browser, deadline).await;
                let nap = (deadline.saturating_duration_since(Instant::now())).min(Duration::from_millis(300));
                tokio::time::sleep(nap).await;
                if Instant::now() >= deadline { Err(e) } else { ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await }
            }
            // Written and then lost (supersede/revoke/liveness): the outcome is unknown — never repeated (§7).
            other => other,
        };
        match r {
            Ok(v) => {
                self.trace(name, &tab, t0, true, None);
                if !tab.is_empty() { self.stuck_since.lock().remove(&tab); self.last_ok.lock().insert(tab.clone(), Instant::now()); }
                // `Browse::snapshot()` reads the outline as a string; the protocol wraps it as {outline}.
                // A reply without one is a protocol violation, not an empty page: say so instead of
                // handing the adapters a silent empty outline to misread as "nothing on the page".
                if method == "snapshot" {
                    return match v.get("outline").filter(|o| o.is_string()) {
                        Some(o) => Ok(o.clone()),
                        None => { self.trace(name, &tab, t0, false, Some("snapshot reply missing outline")); Err(anyhow!("snapshot: extension reply missing outline")) }
                    };
                }
                Ok(v)
            }
            Err(e) => { let be = e.to_browse(name); self.trace(name, &tab, t0, false, Some(&be.message)); Err(anyhow!(be)) }
        }
    }
}

fn summarize_args(name: &str, args: &Value) -> String {
    let mut s = String::new();
    if let Some(o) = args.as_object() {
        for (k, v) in o {
            if k == "expression" || k == "value" {
                let t = v.as_str().unwrap_or("");
                s.push_str(&format!("{k}=<{} chars> ", t.chars().count()));
            } else {
                s.push_str(&format!("{k}={} ", v));
            }
        }
    }
    format!("{name} {s}")
}

fn dirs_home() -> std::path::PathBuf {
    std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")).map(std::path::PathBuf::from).unwrap_or_default()
}

/// One extension request from the driver: by tab id (`close_tab`) or by the (browser, family) owning the tab.
async fn ext_send(ext: &Arc<crate::ext::ExtRegistry>, on_tab: Option<i64>, browser: &str, family: &str, method: &'static str, params: &Value, deadline: Instant) -> std::result::Result<Value, crate::ext::ExtError> {
    // Upload is a sequence on a LAN browser (chunked content, §4) and one
    // path call on a loopback one; the registry decides by peer address.
    if method == "upload" && on_tab.is_none() {
        let files: Vec<String> = params.get("files").and_then(|f| f.as_array())
            .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
        let selector = params.get("selector").and_then(|x| x.as_str()).unwrap_or("input[type=file]");
        return ext.upload(browser, family, &files, selector, deadline).await;
    }
    match on_tab {
        Some(tab_id) => ext.call_on_tab_in((!browser.is_empty()).then_some(browser), tab_id, method, params.clone(), deadline).await,
        None => ext.call(browser, family, method, params.clone(), deadline).await,
    }
}

/// The relay addressed click/press/fill by `ref` or `selector`; the protocol wants them as explicit,
/// exclusive fields (§4). Anything that is not a ref-shaped string is a selector.
fn target_args(args: &Value) -> Value {
    // Browse::click/press/fill_submit* already chose the key by `is_ref`; pass that choice through.
    match (args.get("ref").and_then(|v| v.as_str()), args.get("selector").and_then(|v| v.as_str())) {
        (Some(r), _) => json!({ "ref": r }),
        (_, Some(sel)) => json!({ "selector": sel }),
        _ => json!({}),
    }
}

/// Site family for a page URL host, or None off-site.
pub(crate) fn family_for_url(url: &str) -> Option<&'static str> {
    match crate::util::url_host(url).as_deref() { Some("muse.ai") => Some("muse"), Some("hark.com") => Some("hark"), _ => None }
}

/// Error code prefix of a driver error (`not_connected: …`), when present.
pub fn error_code(e: &anyhow::Error) -> Option<String> {
    const CODES: &[&str] = &["not_connected", "not_claimed", "tab_gone", "timeout", "disconnected",
        "unauthorized", "duplicate_browser", "proto_mismatch", "unknown_method", "invalid_params",
        "too_large", "internal", "eval_error", "stale_ref", "debugger_busy", "debugger_paused", "tab_active", "claim_changed", "not_actionable"];
    let m = e.downcast_ref::<BrowseError>().map(|b| b.message.clone()).unwrap_or_else(|| e.to_string());
    // Message is `code: …`; a stringified BrowseError is `tool: code: …`.
    m.split(':').map(str::trim).find(|seg| CODES.contains(seg)).map(str::to_string)
}

/// Wake-probe verdict: reopen only when the TAB looks hung. A missing
/// connection / claim is a driver state, not a hung page — reopening then
/// just churns tabs and masks the real cause.
pub fn wake_probe_should_reopen(e: &anyhow::Error) -> bool {
    match error_code(e).as_deref() {
        Some("not_connected" | "not_claimed" | "unauthorized" | "duplicate_browser" | "proto_mismatch" | "tab_active" | "debugger_paused") => false,
        _ => tab_hung(e),
    }
}

/// Relay tool call -> protocol method (docs/ext-protocol.md §4). `Ok(None)` = answer from the hub's own
/// registry state (status / tabs list). The stage-3 primitives map 1:1; a pre-stage-3 extension
/// answers them with unknown_method, which the adapters surface as a clear driver error.
fn ext_request(name: &str, args: &Value) -> std::result::Result<Option<(&'static str, Value, bool)>, BrowseError> {
    let s = |k: &str| args.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
    Ok(Some(match name {
        "eval" => ("eval", json!({ "expression": s("expression") }), true),
        "navigate" if args.get("reload").and_then(|r| r.as_bool()).unwrap_or(false) => ("reload", json!({"skipIfActive":true}), true),
        "navigate" => ("navigate", json!({ "url": s("url"), "mode": args.get("mode").cloned().unwrap_or(json!("")) }), true),
        "recover_runtime" => ("recover_runtime", json!({
            "reason": s("reason"),
            "triggerCount": args.get("triggerCount").cloned().unwrap_or(json!(0)),
            "probeExpression": s("probeExpression"),
            "probeAfterReloadExpression": s("probeAfterReloadExpression"),
            "keepAttachedMs": args.get("keepAttachedMs").and_then(|v| v.as_u64()).unwrap_or(0),
            "skipIfActive": args.get("skipIfActive").and_then(|v| v.as_bool()).unwrap_or(false),
        }), false),
        "prune" => ("prune", json!({}), true),
        // Stage 3 (real input): explicit ref | selector, both trusted clicks (protocol §4).
        "snapshot" => ("snapshot", json!({ "maxItems": args.get("maxItems").cloned().unwrap_or(json!(200)), "within": args.get("within") }), true),
        "click" => ("click", target_args(args), false),
        "press" => ("press", { let mut p = target_args(args); p["key"] = json!(s("key")); p }, false),
        "fill" => ("fill", { let mut p = target_args(args); p["value"] = json!(s("value")); p["submit"] = json!(args.get("submit").and_then(|b| b.as_bool()).unwrap_or(false)); p["force"] = json!(args.get("force").and_then(|b| b.as_bool()).unwrap_or(false)); p }, false),
        "upload" => ("upload", json!({ "files": args.get("files").cloned().unwrap_or(json!([])), "selector": args.get("selector").cloned().unwrap_or(json!("input[type=file]")) }), false),
        "tabs" => match s("action").as_str() {
            "new" => ("open", json!({ "url": s("url"), "active": false }), true),
            "close" => match args.get("tab") {
                // Numeric (or integral-float) tab id -> close_tab, carrying the
                // browser when named; a slug string -> close the claimed tab;
                // anything else is a caller bug, said so instead of silently
                // closing the claimed tab.
                Some(t) if crate::util::tab_id_of(Some(t)).is_some_and(|n| n > 0) =>
                    ("close_tab", json!({ "tabId": crate::util::tab_id_of(Some(t)).unwrap(), "browser": args.get("browser").cloned().unwrap_or(Value::Null) }), true),
                Some(Value::String(id)) if !id.is_empty() => ("close", json!({}), true),
                Some(other) => return Err(BrowseError::msg("tabs", format!("invalid_params: close tab must be a positive numeric tab id or a tab slug, got {other}"))),
                None => ("close", json!({}), true),
            },
            _ => return Ok(None),
        },
        "status" => return Ok(None),
        other => return Err(BrowseError::msg(other, "unknown tool for the extension driver")),
    }))
}

#[cfg(test)]
mod ext_request_tests {
    use super::*;
    #[test]
    fn write_outcome_unknown_survives_wrapping_rejected_does_not() {
        let unknown = anyhow!(WriteError::unknown("send timed out"));
        assert!(is_write_unknown(&unknown));
        assert_eq!(write_outcome(&unknown), Some(WriteOutcome::Unknown));
        // Recovery-branch annotation keeps the type (P0-5).
        let wrapped = preserve_write_outcome(&unknown, "send timed out (page recovered)".into());
        assert!(is_write_unknown(&wrapped));
        assert!(wrapped.to_string().contains("page recovered"));
        let rejected = anyhow!(WriteError::rejected("unauthorized"));
        assert!(!is_write_unknown(&rejected));
        assert_eq!(write_outcome(&rejected), Some(WriteOutcome::Rejected));
        assert!(!is_write_unknown(&preserve_write_outcome(&rejected, "unauthorized (annotated)".into())));
        // Transport unknown-outcome flag counts even without WriteError.
        let mut be = BrowseError::msg("eval", "timeout: timed out");
        be.unknown_outcome = true;
        assert!(is_write_unknown(&anyhow!(be)));
        let classified = classify_write_error(anyhow!(BrowseError::msg("press", "not_actionable")), "enter");
        assert!(!is_write_unknown(&classified), "answered refusal stays rejected");
    }
    #[tokio::test]
    async fn tab_gate_high_lane_jumps_low_queue_and_diag_names_holder() {
        let gate = Arc::new(TabGate::default());
        let far = Instant::now() + Duration::from_secs(5);
        let holder = gate.acquire("eval", false, far).await.unwrap();
        // Low waiter queues first, high waiter second; on release the
        // high lane (list) must win over the queued poll.
        let g = gate.clone();
        let low = tokio::spawn(async move { g.acquire("eval", false, far).await.map(|_| "low") });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let g = gate.clone();
        let high = tokio::spawn(async move { g.acquire("eval", true, far).await.map(|_| "high") });
        tokio::time::sleep(Duration::from_millis(30)).await;
        // A short-deadline waiter times out with queue diagnostics.
        let diag = gate.acquire("eval", true, Instant::now() + Duration::from_millis(20)).await.err().unwrap();
        assert!(diag.contains("holder=eval") && diag.contains("high_waiters=1") && diag.contains("low_waiters=1"), "{diag}");
        drop(holder);
        assert_eq!(high.await.unwrap().unwrap(), "high", "list jumps queued poll");
        // high guard dropped at end of its task; low proceeds next.
        assert_eq!(low.await.unwrap().unwrap(), "low");
        assert_eq!(gate.queue_lens(), (0, 0, false), "queues drain to zero");
    }
    async fn wait_queue(gate: &Arc<TabGate>, high: usize, low: usize) {
        // Deterministic enqueue sync: poll queue state, never guess
        // with a fixed sleep that a loaded CI box can outrun.
        for _ in 0..2000 {
            let (h, l, _) = gate.queue_lens();
            if h == high && l == low { return; }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        panic!("queue never reached high={high} low={low}: {:?}", gate.queue_lens());
    }
    #[tokio::test]
    async fn tab_gate_outer_timeout_head_ticket_does_not_block_lanes() {
        // Issue #13 repro: holder + high waiter whose OUTER timeout
        // (40 ms) fires long before its internal deadline. The ticket
        // must be gone, and after the holder releases both lanes must
        // acquire without reconnect — previously holder=none with
        // high_waiters=1 blocked high AND low forever.
        let gate = Arc::new(TabGate::default());
        let far = Instant::now() + Duration::from_secs(5);
        let holder = gate.acquire("eval", false, far).await.unwrap();
        let g = gate.clone();
        let cancelled = tokio::time::timeout(Duration::from_millis(40),
            async move { g.acquire("status", true, far).await }).await;
        assert!(cancelled.is_err(), "outer timeout must fire");
        assert_eq!(gate.queue_lens(), (0, 0, true), "cancelled head ticket removed while holder still held");
        drop(holder);
        for high in [true, false] {
            let permit = tokio::time::timeout(Duration::from_millis(500),
                gate.acquire("eval", high, far)).await
                .expect("lane must not stay blocked after cancellation").unwrap();
            drop(permit);
        }
        assert_eq!(gate.queue_lens(), (0, 0, false));
    }
    #[tokio::test]
    async fn tab_gate_abort_head_and_non_head_tickets_are_removed() {
        // Abort of the high head: queued low successor proceeds once
        // the holder releases (removal wakes successors).
        let gate = Arc::new(TabGate::default());
        let far = Instant::now() + Duration::from_secs(5);
        let holder = gate.acquire("eval", false, far).await.unwrap();
        let g = gate.clone();
        let head = tokio::spawn(async move { g.acquire("status", true, far).await.map(|_| "head") });
        wait_queue(&gate, 1, 0).await;
        let g = gate.clone();
        let low = tokio::spawn(async move { g.acquire("eval", false, far).await.map(|_| "low") });
        wait_queue(&gate, 1, 1).await;
        head.abort();
        assert!(head.await.unwrap_err().is_cancelled());
        assert_eq!(gate.queue_lens(), (0, 1, true), "aborted head removed, successor stays queued");
        drop(holder);
        assert_eq!(tokio::time::timeout(Duration::from_millis(500), low).await
            .expect("low successor must wake").unwrap().unwrap(), "low");
        assert_eq!(gate.queue_lens(), (0, 0, false));

        // Abort of a NON-head ticket (both lanes): the head still
        // proceeds in order and nothing is left behind.
        let holder = gate.acquire("eval", false, far).await.unwrap();
        let g = gate.clone();
        let first = tokio::spawn(async move { g.acquire("eval", true, far).await.map(|_| "first") });
        wait_queue(&gate, 1, 0).await;
        let g = gate.clone();
        let second = tokio::spawn(async move { g.acquire("eval", true, far).await.map(|_| "second") });
        wait_queue(&gate, 2, 0).await;
        let g = gate.clone();
        let low1 = tokio::spawn(async move { g.acquire("eval", false, far).await.map(|_| "low1") });
        wait_queue(&gate, 2, 1).await;
        let g = gate.clone();
        let low2 = tokio::spawn(async move { g.acquire("eval", false, far).await.map(|_| "low2") });
        wait_queue(&gate, 2, 2).await;
        second.abort(); low2.abort();
        assert!(second.await.unwrap_err().is_cancelled());
        assert!(low2.await.unwrap_err().is_cancelled());
        assert_eq!(gate.queue_lens(), (1, 1, true), "non-head tickets removed, heads intact");
        drop(holder);
        assert_eq!(first.await.unwrap().unwrap(), "first");
        assert_eq!(low1.await.unwrap().unwrap(), "low1");
        assert_eq!(gate.queue_lens(), (0, 0, false));
    }
    #[tokio::test]
    async fn tab_gate_outer_timeout_low_head_and_internal_timeout_clean_up() {
        let gate = Arc::new(TabGate::default());
        let far = Instant::now() + Duration::from_secs(5);
        let holder = gate.acquire("eval", false, far).await.unwrap();
        // Low head dropped by an outer timeout; a low successor queued
        // behind it must still get the gate after release.
        let g = gate.clone();
        let low_head = tokio::spawn(async move {
            tokio::time::timeout(Duration::from_millis(40), g.acquire("poll", false, far)).await
        });
        wait_queue(&gate, 0, 1).await;
        let g = gate.clone();
        let low_next = tokio::spawn(async move { g.acquire("eval", false, far).await.map(|_| "next") });
        wait_queue(&gate, 0, 2).await;
        assert!(low_head.await.unwrap().is_err(), "outer timeout fired");
        assert_eq!(gate.queue_lens(), (0, 1, true), "only the cancelled low ticket is gone");
        // Internal (own-deadline) timeout in each lane: error diag,
        // ticket removed exactly once, queues back to the successor.
        let diag = gate.acquire("status", true, Instant::now() + Duration::from_millis(30)).await.err().unwrap();
        assert!(diag.contains("holder=eval") && diag.contains("high_waiters=0") && diag.contains("low_waiters=1"), "{diag}");
        let diag = gate.acquire("poll", false, Instant::now() + Duration::from_millis(30)).await.err().unwrap();
        assert!(diag.contains("high_waiters=0") && diag.contains("low_waiters=1"), "{diag}");
        assert_eq!(gate.queue_lens(), (0, 1, true));
        drop(holder);
        assert_eq!(tokio::time::timeout(Duration::from_millis(500), low_next).await
            .expect("successor completes after cancellations").unwrap().unwrap(), "next");
        assert_eq!(gate.queue_lens(), (0, 0, false), "queues drain to zero");
        // Granted path disarms the guard: a normal acquire/release
        // cycle leaves no ticket and the next waiter is unaffected.
        let p = gate.acquire("eval", true, far).await.unwrap();
        assert_eq!(gate.queue_lens(), (0, 0, true));
        drop(p);
        let p = tokio::time::timeout(Duration::from_millis(500), gate.acquire("eval", false, far)).await.unwrap().unwrap();
        drop(p);
        assert_eq!(gate.queue_lens(), (0, 0, false));
    }
    #[test]
    fn relay_vocabulary_maps_to_protocol_methods() {
        let (m, p, i) = ext_request("eval", &json!({"tab":"muse","expression":"1+1"})).unwrap().unwrap();
        assert_eq!((m, i), ("eval", true)); assert_eq!(p["expression"], "1+1");
        assert_eq!(ext_request("navigate", &json!({"tab":"muse","reload":true})).unwrap().unwrap().0, "reload");
        assert_eq!(ext_request("navigate", &json!({"tab":"muse","url":"https://muse.ai/x"})).unwrap().unwrap().1["url"], "https://muse.ai/x");
        let (m, p, _) = ext_request("tabs", &json!({"action":"new","id":"muse","url":"https://muse.ai/"})).unwrap().unwrap();
        assert_eq!((m, p["active"].clone()), ("open", json!(false)));
        assert_eq!(ext_request("tabs", &json!({"action":"close","tab":17})).unwrap().unwrap().0, "close_tab");
        assert_eq!(ext_request("tabs", &json!({"action":"close","tab":"muse"})).unwrap().unwrap().0, "close");
        assert!(ext_request("tabs", &json!({"action":"list"})).unwrap().is_none());
        assert!(ext_request("status", &json!({})).unwrap().is_none());
        let (m, p, idem) = ext_request("click", &json!({"tab":"muse","ref":"e1"})).unwrap().unwrap();
        assert_eq!((m, idem, p.clone()), ("click", false, json!({ "ref": "e1" })));
        let (m, p, _) = ext_request("click", &json!({"tab":"muse","selector":"[data-ab-new=\"1\"]"})).unwrap().unwrap();
        assert_eq!((m, p.clone()), ("click", json!({ "selector": "[data-ab-new=\"1\"]" })));
        let (_, p, _) = ext_request("press", &json!({"tab":"muse","selector":"body","key":"Escape"})).unwrap().unwrap();
        assert_eq!(p, json!({ "selector": "body", "key": "Escape" }));
        let (_, p, idem) = ext_request("fill", &json!({"tab":"muse","selector":"textarea","value":"hi","submit":true,"force":true})).unwrap().unwrap();
        assert_eq!((p, idem), (json!({ "selector": "textarea", "value": "hi", "submit": true, "force": true }), false));
        let (_, p, _) = ext_request("snapshot", &json!({"tab":"muse","maxItems":200})).unwrap().unwrap();
        assert_eq!(p, json!({ "maxItems": 200, "within": null }));
        let (_, p, _) = ext_request("upload", &json!({"tab":"muse","files":["C:/tmp/a.pdf"],"selector":"input[type=file]"})).unwrap().unwrap();
        assert_eq!(p, json!({ "files": ["C:/tmp/a.pdf"], "selector": "input[type=file]" }));
        let (m, p, idem) = ext_request("recover_runtime", &json!({"tab":"muse","reason":"eval_timeout_streak","triggerCount":3,"probeExpression":"p","probeAfterReloadExpression":"q"})).unwrap().unwrap();
        assert_eq!((m, idem), ("recover_runtime", false));
        assert_eq!(p, json!({"reason":"eval_timeout_streak","triggerCount":3,"probeExpression":"p","probeAfterReloadExpression":"q","keepAttachedMs":0,"skipIfActive":false}));
        let (_, p2, _) = ext_request("recover_runtime", &json!({"reason":"r","triggerCount":1,"probeExpression":"p","probeAfterReloadExpression":"q","keepAttachedMs":600000})).unwrap().unwrap();
        assert_eq!(p2["keepAttachedMs"], json!(600000), "keepAttachedMs reaches the extension (muse hidden-tab runtime)");
        let (_, p3, _) = ext_request("recover_runtime", &json!({"reason":"r","triggerCount":1,"probeExpression":"p","probeAfterReloadExpression":"q","skipIfActive":true})).unwrap().unwrap();
        assert_eq!(p3["skipIfActive"], json!(true), "skipIfActive reaches the extension (no banner on a tab the user is looking at)");
        assert!(ext_request("bogus", &json!({})).is_err());
        // Integral-float tab ids and an explicit browser ride close_tab; illegal types error.
        let (m, p, _) = ext_request("tabs", &json!({"action":"close","tab":42.0,"browser":"vivaldi-dell"})).unwrap().unwrap();
        assert_eq!((m, p), ("close_tab", json!({ "tabId": 42, "browser": "vivaldi-dell" })));
        for bad in [json!({"action":"close","tab":42.5}), json!({"action":"close","tab":0}), json!({"action":"close","tab":true}), json!({"action":"close","tab":""})] {
            assert!(ext_request("tabs", &bad).is_err(), "{bad}");
        }
        let nc = anyhow!("{}", BrowseError::msg("eval", "not_connected: x"));
        assert!(!wake_probe_should_reopen(&nc));
        let hung = anyhow!(BrowseError { tool: "eval".into(), message: "timeout: timed out".into(), relay_down: false, tab_hung: true, unknown_outcome: true });
        assert!(wake_probe_should_reopen(&hung));
        assert_eq!(error_code(&nc).as_deref(), Some("not_connected"));
    }
    #[test]
    fn dotted_node_tab_slug_resolves_to_family_not_slug() {
        // Regression: node `116.vivaldi` -> site `muse@116.vivaldi` -> tab
        // slug `muse-116-vivaldi`; family_of(slug) returned the whole slug
        // and the extension rejected every call `unknown site: muse-116-vivaldi`,
        // while `tabs new` (addressed by `id`, not `tab`) sent family "".
        let b = Browse::new("http://127.0.0.1:19988".into(), String::new(), None, false, Arc::new(|_| {}));
        b.register_family("muse-116-vivaldi", "muse");
        assert_eq!(b.family_for_tab("muse-116-vivaldi", &json!({})), "muse");
        // Unregistered: the ensure_tab URL still identifies the family.
        assert_eq!(b.family_for_tab("hark-116-vivaldi", &json!({"id":"hark-116-vivaldi","url":"https://hark.com/chat"})), "hark");
        assert_eq!(family_for_url("https://muse.ai/thread/x"), Some("muse"));
        assert_eq!(family_for_url("https://example.com/"), None);
        assert_eq!(family_for_url("https://muse.ai@evil.example/"), None);
        assert_eq!(family_for_url("https://user@MUSE.AI:443/x"), Some("muse"));
    }
}

pub fn tab_hung(e: &anyhow::Error) -> bool {
    e.downcast_ref::<BrowseError>().map(|b| b.tab_hung).unwrap_or(false)
}

/// A snapshot ref like e12 / a12 / f1a3.
pub fn is_ref(target: &str) -> bool {
    static RE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"^(e\d+|a\d+|f[0-9a-f]+)$").unwrap());
    RE.is_match(target)
}

/// First `- <role> "<name>" [ref=eN` line's ref for role/name (refOf in browse.ts).
pub fn ref_of(outline: &str, role: &str, name: &str) -> Option<String> {
    let pat = format!("- {role} \"{name}\"");
    for line in outline.lines() {
        let t = line.trim_start();
        if t.starts_with(&pat) || (name.is_empty() && t.starts_with(&format!("- {role} \""))) {
            if let Some(i) = t.find("[ref=") {
                let r = &t[i + 5..];
                if let Some(j) = r.find(|c: char| c == ']' || c == ' ') {
                    return Some(r[..j].to_string());
                }
            }
        }
    }
    None
}

/// refOf with a regex on the accessible name.
pub fn ref_of_re(outline: &str, role: &str, re: &regex::Regex) -> Option<String> {
    for line in outline.lines() {
        let t = line.trim_start();
        let pat = format!("- {role} \"");
        if let Some(rest) = t.strip_prefix(&pat) {
            if let Some(end) = rest.find('"') {
                if re.is_match(&rest[..end]) {
                    if let Some(i) = t.find("[ref=") {
                        let r = &t[i + 5..];
                        if let Some(j) = r.find(|c: char| c == ']' || c == ' ') {
                            return Some(r[..j].to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

pub fn describe_error(e: &anyhow::Error) -> String {
    e.to_string()
}

/// Wait for the page to show its composer. `probe_js` must return "<readyState>|<composer?>". Patient with a
/// navigation still in flight and with a busy relay. Returns false only when the page has been complete without a
/// composer for ~8 s, or after `timeout_ms`. 8 s of complete-without-composer is enough for a slow SPA mount
/// (the loading state resets the counter, so only a settled page counts); longer just delays the reload path.
pub async fn wait_composer(browse: &Browse, tab: &str, probe_js: &str, timeout_ms: u64) -> bool {
    let t0 = Instant::now();
    let mut complete_without: u64 = 0;
    while t0.elapsed().as_millis() < u128::from(timeout_ms) {
        let state = match browse.call("eval", serde_json::json!({"tab":tab,"expression":probe_js}), 8_000).await {
            Ok(v) => v.as_str().map(|s| s.to_string()).or_else(|| v.as_object().and_then(|o| o.get("value")).and_then(|x| x.as_str()).map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => "busy|".into(),
        };
        if state.ends_with("|true") {
            return true;
        }
        let loading = state == "busy|" || !state.starts_with("complete");
        if loading {
            complete_without = 0;
        } else {
            complete_without += 400;
        }
        if complete_without >= 8_000 {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    }
    false
}
