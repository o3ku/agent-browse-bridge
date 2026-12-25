//! Hub: per-site mutual exclusion + the inbound-message flow (src/hub.ts). One site = one browser tab: never let
//! two chats drive the same tab at once. Console reads must answer even when a send holds the tab: they fail with
//! the "正忙" error after `max_wait_ms` instead of queueing for minutes.
use crate::adapter::SiteAdapter;
use crate::types::{ApprovalRequest, SiteId, Task};
use anyhow::{anyhow, Result};
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;

/// Ring-buffered event bus (src/bus.ts): logs, traces, inbound, replies; the console's SSE replays the tail.
pub struct Bus {
    pub logs: Mutex<Vec<Value>>,
    pub traces: Mutex<Vec<Value>>,
    pub inbounds: Mutex<Vec<Value>>,
    pub replies: Mutex<Vec<Value>>,
    tx: tokio::sync::broadcast::Sender<(&'static str, Value)>,
}

impl Default for Bus {
    fn default() -> Self {
        let (tx, _) = tokio::sync::broadcast::channel(256);
        Self { logs: Mutex::new(Vec::new()), traces: Mutex::new(Vec::new()), inbounds: Mutex::new(Vec::new()), replies: Mutex::new(Vec::new()), tx }
    }
}

impl Bus {
    pub fn now() -> i64 { chrono::Local::now().timestamp_millis() }
    pub fn log(&self, level: &str, message: impl Into<String>) {
        let e = serde_json::json!({ "ts": Self::now(), "level": level, "message": redact_secrets(&message.into()) });
        self.push("log", e, &self.logs);
    }
    /// Structured operation log (April 2026-12-24: 出现问题后要有足够日志
    /// 分析). One line per key state change with op/site/id/name/ms/result
    /// so a bug report can be followed end to end; also a trace entry for
    /// the diagnostics drawer. Names/errors are truncated, secrets redacted
    /// by log()/trace(); message text is never logged here.
    pub fn op(&self, op: &str, site: &str, id: Option<&str>, name: &str, ms: u64, result: &str, err: Option<&str>) {
        let name: String = name.chars().take(60).collect();
        let level = if err.is_some() { "warn" } else { "info" };
        let mut msg = format!("op={op} site={site} id={} name=\"{name}\" ms={ms} result={result}", id.unwrap_or("-"));
        if let Some(e) = err { msg.push_str(&format!(" err=\"{}\"", e.chars().take(200).collect::<String>())); }
        self.log(level, msg);
        self.trace(serde_json::json!({ "ts": Self::now(), "tool": op, "site": site, "id": id, "name": name,
            "ms": ms, "ok": err.is_none(), "result": result, "error": err.map(|e| e.chars().take(200).collect::<String>()) }));
    }
    pub fn trace(&self, mut e: Value) {
        if let Some(err) = e.get_mut("error").and_then(|v| v.as_str().map(str::to_string)) { e["error"] = Value::String(redact_secrets(&err)); }
        self.push("trace", e, &self.traces);
    }
    pub fn inbound(&self, e: Value) { self.push("inbound", e, &self.inbounds); }
    pub fn reply(&self, e: Value) { self.push("reply", e, &self.replies); }
    /// Lightweight page-change signal from the page observer of the extension driver ({site, kind, url?});
    /// not buffered or replayed — a stale "something changed" is worthless, the console re-reads on receipt.
    /// `url` rides tab `navigated` events so Sessions can cancel a pending hub navigation the user
    /// manually overrode (issue #13 item 3); observer events carry none.
    pub fn page_event(&self, site: &str, kind: &str, url: Option<&str>) {
        let mut e = serde_json::json!({ "ts": Self::now(), "site": site, "kind": kind });
        if let Some(u) = url.filter(|u| !u.is_empty()) { e["url"] = serde_json::json!(u); }
        let _ = self.tx.send(("page", e));
    }
    fn push(&self, kind: &'static str, e: Value, buf: &Mutex<Vec<Value>>) {
        let mut b = buf.lock();
        b.push(e.clone());
        if b.len() > 500 { let drop = b.len() - 500; b.drain(0..drop); }
        let _ = self.tx.send((kind, e));
    }
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<(&'static str, Value)> { self.tx.subscribe() }
}

pub struct Hub {
    adapters: Mutex<HashMap<SiteId, Arc<dyn SiteAdapter>>>,
    locks: Mutex<HashMap<SiteId, Arc<AsyncMutex<()>>>>,
    pub approvals: Mutex<HashMap<String, Pending>>,
    /// Site -> page looks like a login page (heartbeat ping: no composer + login-ish URL). Console banner only;
    /// cleared by the next ping that sees a composer or a non-login URL.
    pub auth_required: Mutex<HashMap<SiteId, bool>>,
    /// Site -> epoch seconds of the last successful heartbeat ping (console status bar; absent = never pinged).
    pub last_ping: Mutex<HashMap<SiteId, i64>>,
    pub bus: Arc<Bus>,
    pub tracker: crate::types::TrackerOptions,
}

#[derive(Clone)]
pub struct Pending {
    pub site: SiteId,
    pub task: Task,
    pub approval: ApprovalRequest,
}

impl Hub {
    pub fn new(adapters: HashMap<SiteId, Arc<dyn SiteAdapter>>, tracker: crate::types::TrackerOptions, bus: Arc<Bus>) -> Arc<Self> {
        Arc::new(Hub { adapters: Mutex::new(adapters), locks: Mutex::new(HashMap::new()), approvals: Mutex::new(HashMap::new()), auth_required: Mutex::new(HashMap::new()), last_ping: Mutex::new(HashMap::new()), bus, tracker })
    }
    pub fn sites(&self) -> Vec<SiteId> { let mut v: Vec<_> = self.adapters.lock().keys().cloned().collect(); v.sort(); v }
    pub fn adapter(&self, site: &str) -> Result<Arc<dyn SiteAdapter>> {
        self.adapters.lock().get(site).cloned().ok_or_else(|| anyhow!("[{site}] unknown site"))
    }
    /// Hot-swap the site set (pairing/revoke/rename/config save): in-flight
    /// calls keep their Arc adapter; new calls see the new sites at once,
    /// no hub restart. Removed sites' locks/auth/ping state are dropped.
    pub fn replace_adapters(&self, mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>>) {
        // Issue #13 I: config save rebuilds every adapter, losing
        // bound-task/NavSync state (and orphaning pending syncs).
        // A site whose tab+browser identity is unchanged keeps its
        // existing adapter instance; only genuinely changed/new
        // sites take the fresh one.
        {
            let old = self.adapters.lock();
            for (site, fresh) in adapters.iter_mut() {
                if let Some(prev) = old.get(site) {
                    if prev.tab_id() == fresh.tab_id() && prev.browser_id() == fresh.browser_id() {
                        *fresh = prev.clone();
                    }
                }
            }
        }
        let keep: std::collections::HashSet<&String> = adapters.keys().collect();
        self.locks.lock().retain(|s, _| keep.contains(s));
        self.auth_required.lock().retain(|s, _| keep.contains(s));
        self.last_ping.lock().retain(|s, _| keep.contains(s));
        *self.adapters.lock() = adapters;
    }
    fn lock(&self, site: &str) -> Arc<AsyncMutex<()>> {
        self.locks.lock().entry(site.to_string()).or_insert_with(|| Arc::new(AsyncMutex::new(()))).clone()
    }

    /// Run `f` with the site's tab exclusively; `max_wait_ms` = fail instead of queueing behind a long send.
    pub async fn with_site<T, F, Fut>(&self, site: impl Into<String>, f: F, max_wait_ms: Option<u64>) -> Result<T>
    where
        F: FnOnce(Arc<dyn SiteAdapter>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let site = site.into();
        let lock = self.lock(&site);
        let a = self.adapter(&site)?;
        let permit = match max_wait_ms {
            None => Some(lock.lock().await),
            Some(ms) => match tokio::time::timeout(Duration::from_millis(ms), lock.lock()).await {
                Ok(p) => Some(p),
                Err(_) => return Err(anyhow!("{} 正忙：正在发送或等待回复（或页面卡住），先显示上次的任务列表", site)),
            },
        };
        let _p = permit;
        f(a).await
    }

    pub fn set_auth_required(&self, site: &str, required: bool) {
        let mut m = self.auth_required.lock();
        if required { m.insert(site.to_string(), true); } else { m.remove(site); }
    }
    pub fn auth_required(&self) -> HashMap<SiteId, bool> { self.auth_required.lock().clone() }

    pub fn note_ping(&self, site: &str) {
        self.last_ping.lock().insert(site.to_string(), chrono::Local::now().timestamp());
    }
    pub fn last_ping(&self) -> HashMap<SiteId, i64> { self.last_ping.lock().clone() }

    /// The question was answered elsewhere (the console clicked it): no chat owes a decision any more.
    pub fn resolve_approvals(&self, site: &str, task_name: &str, message_id: Option<&str>) {
        let mut a = self.approvals.lock();
        a.retain(|_, p| !(p.site == site && p.task.name == task_name && message_id.map(|m| p.approval.message_id == m).unwrap_or(true)));
    }
}

/// Keep Windows awake while an ask is in flight (a long reply must not be frozen by system sleep, which
/// would stall hub + relay + browser together). SetThreadExecutionState is per-thread and tokio futures
/// migrate between worker threads, so a dedicated thread owns the state: it asserts ES_SYSTEM_REQUIRED
/// while the guard count is non-zero and releases (ES_CONTINUOUS alone) when it drops back to zero.
/// Display sleep is not prevented. No-op off Windows.
pub struct WakeGuard;

static WAKE_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl WakeGuard {
    pub fn acquire(enabled: bool) -> Option<WakeGuard> {
        if !enabled { return None; }
        WAKE_COUNT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        #[cfg(windows)]
        {
            static SPAWNED: std::sync::Once = std::sync::Once::new();
            SPAWNED.call_once(|| {
                std::thread::spawn(|| {
                    #[link(name = "kernel32")]
                    extern "system" { fn SetThreadExecutionState(es_flags: u32) -> u32; }
                    const ES_CONTINUOUS: u32 = 0x8000_0000;
                    const ES_SYSTEM_REQUIRED: u32 = 0x0000_0001;
                    let mut asserted = false;
                    loop {
                        let want = WAKE_COUNT.load(std::sync::atomic::Ordering::SeqCst) > 0;
                        if want != asserted {
                            unsafe { SetThreadExecutionState(if want { ES_CONTINUOUS | ES_SYSTEM_REQUIRED } else { ES_CONTINUOUS }); }
                            asserted = want;
                        }
                        std::thread::sleep(Duration::from_secs(5));
                    }
                });
            });
        }
        Some(WakeGuard)
    }
}

impl Drop for WakeGuard {
    fn drop(&mut self) { WAKE_COUNT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst); }
}

/// Completion = THIS round's reply text (after the pre-send boundary,
/// see types::state_after) AND the page is not "generating" AND the
/// transcript length is unchanged for `quiet_polls` consecutive polls
/// (src/tracker.ts). Deterministic; no model involved. Until this
/// round's user message appears in history, nothing accumulates and
/// on_tick never fires: a busy->idle flap over a lagging old snapshot
/// or a timeout must not return (or be interrupted by) a previous
/// round's reply/card, however identical its text.
pub async fn wait_reply(
    adapter: Arc<dyn SiteAdapter>,
    user_text: &str,
    boundary: &crate::types::AskBoundary,
    sent_id: Option<&str>,
    opts: &crate::types::TrackerOptions,
    mut on_tick: impl FnMut(&crate::types::PageState) -> bool,
) -> Result<(String, bool, u64, bool)> {
    let t0 = std::time::Instant::now();
    let (mut quiet, mut last_len, mut last, mut saw_user) = (0u32, -1i64, String::new(), false);
    let mut was_busy = false; // generating observed AFTER our message landed: going quiet is a real completion signal
    let mut first = true; // send() already confirmed submission: the first poll comes right away
    while t0.elapsed().as_millis() < u128::from(opts.timeout_ms) {
        tokio::time::sleep(Duration::from_millis(if first { opts.poll_ms.min(300) } else { opts.poll_ms })).await;
        first = false;
        let s = match adapter.read_state(user_text, Some(boundary), sent_id).await { Ok(s) => s, Err(_) => continue };
        if !s.saw_user {
            // History has not caught up with the send yet. The old
            // snapshot's reply/card/busy state is not this round's.
            quiet = 0;
            continue;
        }
        saw_user = true;
        if !on_tick(&s) { return Ok((s.after_user.clone(), false, t0.elapsed().as_millis() as u64, true)); }
        if !s.after_user.is_empty() { last = s.after_user.clone(); }
        // Issue #13 item 4: only a FRESH history sample with a KNOWN
        // activity counts toward quiet/completion. A stale (cached /
        // 429) sample repeats identical bytes and an activity error
        // is not idle — either one "completing" the reply truncates
        // it. Stale samples above still updated the partial (`last`)
        // and may interrupt on a card; they update neither last_len
        // nor was_busy, so the first counted sample after them is
        // not spuriously "stable".
        if !s.fresh || !s.activity_known { continue; }
        let stable = s.len as i64 == last_len;
        last_len = s.len as i64;
        if s.busy { was_busy = true; }
        if !s.after_user.is_empty() && !s.busy && stable {
            // A page that was generating and then went idle is done — one quiet poll suffices. Without that signal
            // (instant reply) keep the conservative quiet_polls.
            let need = if was_busy { 1 } else { opts.quiet_polls };
            quiet += 1;
            if quiet >= need { return Ok((s.after_user.clone(), false, t0.elapsed().as_millis() as u64, false)); }
        } else {
            quiet = 0;
        }
    }
    // Timeout keeps only this round's partial; never saw our message
    // means no partial exists, whatever history showed.
    Ok((if saw_user { last } else { String::new() }, true, t0.elapsed().as_millis() as u64, false))
}

/// Diagnostics are screenshot-shared: never let a credential reach the log ring.
/// Redacts token=/#token=/Bearer values and long hex runs (pairing/console keys).
pub fn redact_secrets(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let lower = s.to_ascii_lowercase();
    let mut i = 0;
    while i < s.len() {
        let rest = &lower[i..];
        let marker = ["#token=", "token=", "bearer "].iter().find(|m| rest.starts_with(**m));
        if let Some(m) = marker {
            out.push_str(&s[i..i + m.len()]);
            out.push_str("***");
            i += m.len();
            while i < s.len() && !matches!(s.as_bytes()[i], b' ' | b'\t' | b'\n' | b'"' | b'\'' | b'&' | b'#') { i += 1; }
            continue;
        }
        // Long hex run (>=32) is key-shaped; short ids/hashes in logs stay readable.
        let hex = s[i..].chars().take_while(|c| c.is_ascii_hexdigit()).count();
        if hex >= 32 {
            out.push_str("***");
            i += hex;
            continue;
        }
        let ch = s[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

#[cfg(test)]
mod redact_tests {
    use super::redact_secrets;
    #[test]
    fn redacts_tokens() {
        assert_eq!(redact_secrets("http://x/#token=abc123&y=1"), "http://x/#token=***&y=1");
        assert_eq!(redact_secrets("Bearer abc.def rest"), "Bearer *** rest");
        assert_eq!(redact_secrets(&format!("key {}", "a".repeat(64))), "key ***");
        assert_eq!(redact_secrets("commit a0c009c ok"), "commit a0c009c ok");
    }
}
