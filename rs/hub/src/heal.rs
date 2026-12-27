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
use crate::browse::Browse;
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
    /// (never cancelled by a dropped poll future), one structured log line for the outcome. Returns
    /// whether a reload was started.
    pub fn spawn_error_page_reload(self: &Arc<Self>, browse: std::sync::Arc<Browse>, tab: &str, site: &str, log: std::sync::Arc<dyn Fn(String) + Send + Sync>) -> bool {
        let Some(guard) = self.begin_error_page_reload() else { return false };
        let tab = tab.to_string();
        let site = site.to_string();
        tokio::spawn(async move {
            log(format!("{site}: 页面停在浏览器错误页，后台 reload 自愈"));
            let r = reload_and_wait(&browse, &tab, 15_000).await;
            match &r {
                Ok(()) => log(format!("op=error_page_reload site={site} result=reloaded")),
                Err(e) => log(format!("op=error_page_reload site={site} result=failed err={e}")),
            }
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

/// Runs a cleanup closure when dropped (even on cancellation). Used for the adapters' `recovery_running`
/// flag: a recovery awaited inside a poll future that the hub drops at its 4 s cap must not leave the
/// breaker open forever (2026-12-26).
pub struct OnDrop(Option<Box<dyn FnOnce() + Send>>);

impl OnDrop {
    pub fn new(f: impl FnOnce() + Send + 'static) -> Self { Self(Some(Box::new(f))) }
}

impl Drop for OnDrop {
    fn drop(&mut self) { if let Some(f) = self.0.take() { f(); } }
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

/// Conventional reload: `chrome.tabs.reload` through the driver, then wait for the document to report
/// `complete` (low-lane heartbeat eval, no page script). Ok(()) when the reload was issued and the
/// document came back; Err when the reload itself failed or the document never became ready in time —
/// the caller retries the op either way and lets that result decide.
pub async fn reload_and_wait(browse: &Browse, tab: &str, timeout_ms: u64) -> Result<()> {
    browse.reload(tab).await.map_err(|e| anyhow!("reload 失败：{e}"))?;
    let t0 = Instant::now();
    loop {
        match browse.ping(tab).await {
            Ok(v) => {
                let s = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
                if s.starts_with("complete") || s.starts_with("interactive") { return Ok(()); }
            }
            Err(_) => {}
        }
        if t0.elapsed() >= Duration::from_millis(timeout_ms) {
            return Err(anyhow!("reload 后页面 {}s 内未就绪", timeout_ms / 1000));
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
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
