//! Page self-heal shared by the muse/hark adapters (console test night of 2026-12-25).
//!
//! Two failure classes used to leave a site stuck until the user reloaded the tab by hand:
//!
//! 1. **Browser error page** — the claimed tab sits on `chrome-error://chromewebdata/` (site unreachable,
//!    DNS/proxy hiccup) and `chrome.scripting` answers `Frame with ID 0 is showing error page` within
//!    milliseconds. Nothing in the ladder matched that, so list/open/read failed instantly forever while
//!    the poll probes kept hammering the dead tab twice a second. Now: one conventional `reload` per
//!    ERROR_PAGE_RELOAD_EVERY, wait for the document, retry the op (it provably never reached the page's
//!    JS, so even writes are safe to retry), and a user-facing message that names the cause when the page
//!    still fails to load.
//! 2. **Eval-timeout streak** (frozen/throttled tab): the debugger ladder is the last resort, but a
//!    conventional `reload` (`chrome.tabs.reload`, a browser-level call that also works on a frozen page
//!    and needs no debugger) is tried first, and is the only step when the connected extension predates
//!    `recover_runtime` for that site (hark needs extension 0.4.37+).
//!
//! Rate limits are per adapter instance (one per site).
use crate::adapter::AdapterContext;
use anyhow::{anyhow, Result};
use parking_lot::Mutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// `chrome.scripting.executeScript` on a tab that shows the browser's own error page.
pub fn is_error_page(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    // Cloudflare's block/challenge page (2026-12-27 08:20: hark.com "Attention Required! | Cloudflare" after
    // the proxy exit changed; the page's own API fetch answered 403 with that HTML). A reload picks up a
    // new exit / a passed challenge; the same rate limit as chrome-error pages applies.
    m.contains("showing error page") || m.contains("chromewebdata") || m.contains("chrome-error://")
        || (m.contains("<html") && (m.contains("cloudflare") || m.contains("no-js ie6 oldie")))
        || m.contains("attention required! | cloudflare")
}

/// The extension does not know `recover_runtime` for this site (hark: 0.4.37+).
pub fn is_unknown_method(msg: &str) -> bool { msg.contains("unknown_method") }

pub const ERROR_PAGE_RELOAD_EVERY: Duration = Duration::from_secs(30);
pub const FREEZE_RELOAD_EVERY: Duration = Duration::from_secs(60);
/// muse: the gateway stayed down through a verified-failed debugger recovery and a sustained "error" state
/// (2026-12-28): one controlled document reload per window, however long the outage lasts — a network
/// outage must not turn into a reload every other minute.
pub const EXHAUSTED_RELOAD_EVERY: Duration = Duration::from_secs(600);

#[derive(Default)]
pub struct HealState {
    last_error_page_reload: Mutex<Option<Instant>>,
    error_page_busy: Arc<Mutex<bool>>,
    last_freeze_reload: Mutex<Option<Instant>>,
    last_exhausted_reload: Mutex<Option<Instant>>,
    exhausted_reload_busy: Arc<Mutex<bool>>,
}

impl HealState {
    pub fn new() -> Self { Self::default() }

    /// Claim the error-page reload: one at a time, one per window per site. None when another op is
    /// reloading right now (`error_page_busy` — wait with `wait_error_page_idle`) or a reload happened
    /// inside the window (`error_page_reload_recent`). The guard clears `busy` when dropped, so a caller
    /// cancelled mid-reload (the hub's 4 s activity cap drops poll futures) never leaves the site wedged
    /// (2026-12-26 06:00: muse sat on an error page for two hours because `busy` stayed set).
    pub fn begin_error_page_reload(self: &Arc<Self>) -> Option<ErrorPageGuard> {
        let mut busy = self.error_page_busy.lock();
        if *busy { return None; }
        if !claim(&self.last_error_page_reload, ERROR_PAGE_RELOAD_EVERY) { return None; }
        *busy = true;
        Some(ErrorPageGuard { busy: self.error_page_busy.clone() })
    }

    /// Background single-flight heal for poll/heartbeat callers: reload + document wait in a spawned task
    /// (never cancelled by a dropped poll future). Returns whether a reload was started.
    pub fn spawn_error_page_reload(self: &Arc<Self>, ctx: &AdapterContext, op: &str) -> bool {
        let Some(guard) = self.begin_error_page_reload() else { return false };
        let (ctx, op) = (ctx.clone(), op.to_string());
        let epoch = recovery_epoch(&ctx, crate::types::family_of(&ctx.site));
        tokio::spawn(async move {
            if epoch != recovery_epoch(&ctx, crate::types::family_of(&ctx.site)) { return; }
            let _ = PageReload::start(&ctx, &op, "error_page", " background=true").reload_and_wait(15_000).await;
            drop(guard);
        });
        true
    }

    /// True while an error-page reload is in flight.
    pub fn error_page_busy(&self) -> bool { *self.error_page_busy.lock() }

    /// Wait (bounded) for an in-flight error-page reload to finish; true when idle, false on timeout.
    pub async fn wait_error_page_idle(&self, timeout_ms: u64) -> bool {
        let t0 = Instant::now();
        while self.error_page_busy() {
            if t0.elapsed() >= Duration::from_millis(timeout_ms) { return false; }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        true
    }

    /// True when this caller may perform the freeze reload (one per window per site).
    pub fn claim_freeze_reload(&self) -> bool { claim(&self.last_freeze_reload, FREEZE_RELOAD_EVERY) }

    /// Claim the muse gateway-exhausted reload (one per EXHAUSTED_RELOAD_EVERY, one at a time; the guard
    /// clears `busy` on drop so a cancelled caller never wedges the site).
    pub fn begin_exhausted_reload(self: &Arc<Self>) -> Option<ErrorPageGuard> {
        let mut busy = self.exhausted_reload_busy.lock();
        if *busy { return None; }
        if !claim(&self.last_exhausted_reload, EXHAUSTED_RELOAD_EVERY) { return None; }
        *busy = true;
        Some(ErrorPageGuard { busy: self.exhausted_reload_busy.clone() })
    }

    /// A reload was attempted recently: the message says so instead of retrying.
    pub fn error_page_reload_recent(&self) -> bool {
        self.last_error_page_reload.lock().is_some_and(|t| t.elapsed() < ERROR_PAGE_RELOAD_EVERY)
    }
}
/// Clears `error_page_busy` when dropped (see `HealState::begin_error_page_reload`).
pub struct ErrorPageGuard { busy: Arc<Mutex<bool>> }

/// Socket replacement and same-socket claim changes both create a new epoch.
pub fn recovery_epoch(ctx: &AdapterContext, family: &str) -> Option<u64> {
    let ext = ctx.browse.ext()?;
    let browser = ctx.browser.clone().or_else(|| ext.browser_for(family))?;
    ext.conn(&browser)?.recovery_epoch(family)
}
/// One debugger recovery per adapter. Election is synchronous under the adapter's
/// health lock. No lock is held across an RPC. Each flight gets its own channel:
/// cancelling the owner wakes only its own waiters, never a later flight's.
#[derive(Default)]
pub struct RecoverySlot(Option<tokio::sync::watch::Receiver<bool>>);

pub struct RecoveryOwner(tokio::sync::watch::Sender<bool>);
pub struct RecoveryWaiter(tokio::sync::watch::Receiver<bool>);

impl RecoverySlot {
    pub fn running(&self) -> bool {
        self.0.as_ref().is_some_and(|rx| matches!(rx.has_changed(), Ok(false)))
    }

    pub fn waiter(&self) -> Option<RecoveryWaiter> {
        self.0.as_ref().filter(|_| self.running()).cloned().map(RecoveryWaiter)
    }

    pub fn begin(&mut self) -> Result<RecoveryOwner, RecoveryWaiter> {
        if let Some(waiter) = self.waiter() { return Err(waiter); }
        let (tx, rx) = tokio::sync::watch::channel(false);
        self.0 = Some(rx);
        Ok(RecoveryOwner(tx))
    }
}

impl RecoveryOwner {
    // Consume the only sender after publishing the leader's verified verdict.
    pub fn finish(self, recovered: bool) { let _ = self.0.send(recovered); }
}

impl RecoveryWaiter {
    pub async fn wait(mut self, limit: Duration) -> Option<bool> {
        tokio::time::timeout(limit, self.0.changed()).await.ok()?.ok()?;
        Some(*self.0.borrow())
    }

    pub async fn joined(self) -> serde_json::Value {
        let verdict = self.wait(Duration::from_secs(45)).await;
        let ok = verdict == Some(true);
        serde_json::json!({"recovered":ok, "stage":"joined", "reload":false, "skipped":!ok,
            "error": if ok { serde_json::Value::Null } else { serde_json::json!({
                "code":"recovery_running", "message":if verdict.is_some() { "shared recovery failed" } else { "no shared recovery verdict" }
            }) }})
    }
}

impl Drop for ErrorPageGuard {
    fn drop(&mut self) { *self.busy.lock() = false; }
}

fn claim(slot: &Mutex<Option<Instant>>, every: Duration) -> bool {
    let mut g = slot.lock();
    let now = Instant::now();
    if g.is_some_and(|t| now.duration_since(t) < every) { return false; }
    *g = Some(now);
    true
}

/// One Hub document reload, including its existing readiness/probe checks, not the caller's retry.
/// Drop pairs every start with exactly one terminal, even if the outer op cancels the future.
pub struct PageReload<'a> {
    ctx: &'a AdapterContext,
    fields: String,
    started: Instant,
    result: &'static str,
}

impl<'a> PageReload<'a> {
    /// Only adapter labels and local counters belong here: driver replies/errors can contain URLs or page data.
    pub fn start(ctx: &'a AdapterContext, op: &str, reason: &str, detail: &str) -> Self {
        let family = crate::types::family_of(&ctx.site);
        let fields = format!("op=page_reload site={} {family}_op={op} reason={reason}{detail}", ctx.site);
        (ctx.log)(format!("{fields} result=start"));
        Self { ctx, fields, started: Instant::now(), result: "cancelled" }
    }

    async fn request(&mut self, user_budget_ms: Option<u64>) -> Result<()> {
        let ctx = self.ctx;
        let request = match user_budget_ms {
            Some(ms) => ctx.browse.call_prio("navigate", serde_json::json!({"tab":ctx.tab_id, "reload":true}), ms).await,
            None => ctx.browse.reload(&ctx.tab_id).await,
        };
        if let Err(e) = request {
            let timeout = crate::browse::error_code(&e).as_deref() == Some("timeout")
                || e.downcast_ref::<crate::browse::BrowseError>().is_some_and(|b|
                    b.message.starts_with("timed out after ") || b.message.starts_with("queued: deadline expired"));
            self.result = match crate::browse::error_code(&e).as_deref() {
                Some("tab_active") => "tab_active",
                Some("debugger_paused") => "debugger_paused",
                Some("claim_changed") => "claim_changed",
                _ if timeout => "timeout",
                _ => "failed",
            };
            return Err(e);
        }
        Ok(())
    }

    /// The driver acknowledged the request; no document or gateway readiness was checked.
    pub async fn issue(mut self) -> Result<()> {
        self.request(None).await?;
        self.result = "issued";
        Ok(())
    }

    pub async fn issue_user(mut self, budget_ms: u64) -> Result<()> {
        self.request(Some(budget_ms)).await?;
        self.result = "issued";
        Ok(())
    }

    async fn wait_for_document(&mut self, timeout_ms: u64) -> Result<()> {
        self.request(None).await.map_err(|e| anyhow!("reload 失败：{e}"))?;
        let t0 = Instant::now();
        loop {
            if let Ok(v) = self.ctx.browse.ping(&self.ctx.tab_id).await {
                let s = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
                if s.starts_with("complete") || s.starts_with("interactive") { return Ok(()); }
            }
            if t0.elapsed() >= Duration::from_millis(timeout_ms) {
                self.result = "reload_wait_timeout";
                return Err(anyhow!("reload 后页面 {}s 内未就绪", timeout_ms / 1000));
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    pub async fn reload_and_wait(mut self, timeout_ms: u64) -> Result<()> {
        self.wait_for_document(timeout_ms).await?;
        self.result = "ready";
        Ok(())
    }

    pub async fn reload_and_probe(mut self, timeout_ms: u64, probe: impl std::future::Future<Output = bool>) -> Result<bool> {
        self.wait_for_document(timeout_ms).await?;
        let ok = probe.await;
        self.result = if ok { "probe_ok" } else { "probe_failed" };
        Ok(ok)
    }
}

impl Drop for PageReload<'_> {
    fn drop(&mut self) {
        (self.ctx.log)(format!("{} result={} ms={}", self.fields, self.result, self.started.elapsed().as_millis()));
    }
}

/// User-facing text for a tab still on the browser error page after the heal attempt.
pub fn error_page_message(site: &str, healed: bool) -> String {
    if healed {
        format!("{site} 页面停在浏览器错误页（站点打不开或网络问题），已自动重载一次仍未加载成功：请在浏览器里刷新该标签页，或检查网络后重试")
    } else {
        format!("{site} 页面停在浏览器错误页（站点打不开或网络问题），刚自动重载过仍未成功：请在浏览器里刷新该标签页，稍后再试")
    }
}

#[cfg(test)]
mod tests {
    use super::*;


    #[tokio::test]
    async fn recovery_slot_is_per_adapter_and_a_cancelled_flight_cannot_clear_its_successor() {
        let (mut a, mut b) = (RecoverySlot::default(), RecoverySlot::default());
        let first = a.begin().ok().unwrap();
        let old = a.begin().err().unwrap();
        let other = b.begin().ok().unwrap();
        drop(first);
        let next = a.begin().ok().unwrap();
        assert_eq!(old.wait(Duration::from_secs(1)).await, None);
        assert!(a.running() && b.running());
        let (one, two) = (a.begin().err().unwrap(), a.begin().err().unwrap());
        drop(a.begin().err().unwrap()); // losing a waiter never cancels the leader
        next.finish(true);
        assert!(!a.running() && b.running());
        assert_eq!(one.joined().await["recovered"], true);
        assert_eq!(two.joined().await["recovered"], true);
        let failed = b.begin().err().unwrap();
        other.finish(false);
        assert_eq!(failed.wait(Duration::from_secs(1)).await, Some(false));
        assert!(!b.running());
    }
    #[test]
    fn error_page_is_recognised_from_the_scripting_error() {
        assert!(is_error_page("eval: eval_error: Frame with ID 0 is showing error page"));
        assert!(is_error_page("Frame with ID 0 is Showing Error Page"));
        assert!(!is_error_page("eval: timeout: timed out after 3499 ms waiting for page (eval)"));
        assert!(!is_error_page("muse api list 失败（0.0s，预算 15s）：eval_error: gateway runtime not found"));
    }

    #[test]
    fn heal_claims_are_rate_limited_per_class() {
        let h = Arc::new(HealState::new());
        let g = h.begin_error_page_reload();
        assert!(g.is_some(), "first claim goes through");
        assert!(h.error_page_busy(), "in flight while the caller reloads");
        assert!(h.begin_error_page_reload().is_none(), "a concurrent op must not reload too");
        drop(g);
        assert!(!h.error_page_busy());
        assert!(h.begin_error_page_reload().is_none(), "second claim inside the window is refused");
        assert!(h.error_page_reload_recent());
        assert!(h.claim_freeze_reload(), "freeze reload has its own window");
        assert!(!h.claim_freeze_reload());
        assert!(h.error_page_reload_recent(), "error-page window is still open");
    }

    #[test]
    fn unknown_method_is_matched_case_insensitively() {
        assert!(is_unknown_method("unknown_method: 浏览器 edge-dell 的扩展 0.4.36 不支持 hark 睡眠恢复"));
        assert!(!is_unknown_method("not_claimed"));
    }

    #[test]
    fn messages_name_the_cause() {
        assert!(error_page_message("muse@edge-dell", true).contains("已自动重载一次"));
        assert!(error_page_message("muse@edge-dell", false).contains("刚自动重载过"));
    }
}
