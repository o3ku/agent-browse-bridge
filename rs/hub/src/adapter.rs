//! SiteAdapter trait — mirrors src/adapters/types.ts SiteAdapter. muse and hark implement it; the page scripts
//! they send come from page/<family>/*.js (shared with the Node hub).
use crate::browse::Browse;
use crate::pages::Pages;
use crate::types::*;
use anyhow::{bail, Result};
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Clone)]
pub struct AdapterContext {
    /// Hub event bus: adapters publish state transitions the console
    /// and Sessions must react to at once (muse debugger recovery).
    pub bus: Option<Arc<crate::hub::Bus>>,
    pub browse: Arc<Browse>,
    pub pages: Arc<Pages>,
    pub group: String,
    pub browser: Option<String>,
    pub site: SiteId,
    pub tab_id: String,
    pub log: Arc<dyn Fn(String) + Send + Sync>,
}


/// Coalescing delay for a remote-sync navigation (issue #13 item 3):
/// a single click dispatches at once (the old fixed 600 ms made every
/// switch feel laggy); only a repeat switch inside ~700 ms of the
/// previous one waits ~600 ms so rapid A-B-C clicking navigates once,
/// to the final target (generation check drops the rest).
pub fn nav_delay_ms(since_last_ms: Option<u64>) -> u64 {
    match since_last_ms {
        Some(ms) if ms < 700 => 600,
        _ => 0,
    }
}

/// Does a manual (browser-side) navigation cancel the pending hub
/// navigation? Only when a hub target is pending AND the manual URL's
/// identity differs from it. The hub's own landing on its target
/// reports the same identity and must not cancel itself.
pub fn manual_cancels(pending_target: Option<&str>, manual_url: &str) -> bool {
    match pending_target {
        Some(target) => !remote_matches(manual_url, url_identity(target).as_deref()),
        None => false,
    }
}

/// Shared remote-sync state per adapter: generation (a newer open or
/// a manual navigation invalidates older queued syncs), last dispatch
/// instant (coalescing), and the pending target URL (manual-cancel
/// comparison).
#[derive(Default)]
pub struct NavSync {
    seq: std::sync::atomic::AtomicU64,
    last_spawn: parking_lot::Mutex<Option<std::time::Instant>>,
    /// (generation, target url): clearing is by generation, so a
    /// stale finish/manual-cancel can never wipe a newer target.
    pending: parking_lot::Mutex<Option<(u64, String)>>,
    /// When the last hub-issued navigation landed on its target (muse: a fresh page whose gateway
    /// runtime may need the debugger ladder rather than another reload).
    last_landed: parking_lot::Mutex<Option<std::time::Instant>>,
    /// Monotonic count of landings (hub-issued or manual): the muse landing boot is gated once per landing.
    landed_count: std::sync::atomic::AtomicU64,
}
impl NavSync {
    /// A hub navigation is registered and not yet finished/cancelled.
    pub fn pending(&self) -> bool { self.pending.lock().is_some() }
    /// A hub navigation just landed on its target.
    pub fn note_landed(&self) {
        *self.last_landed.lock() = Some(std::time::Instant::now());
        self.landed_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    /// How many landings happened so far (see `note_landed`).
    pub fn landed_count(&self) -> u64 { self.landed_count.load(std::sync::atomic::Ordering::SeqCst) }
    /// True when a hub navigation landed within `ms`.
    pub fn landed_within(&self, ms: u64) -> bool {
        self.last_landed.lock().is_some_and(|t| t.elapsed() < std::time::Duration::from_millis(ms))
    }
    /// Wait (bounded) until no hub navigation is pending; true when settled, false on timeout.
    pub async fn settle(&self, timeout_ms: u64) -> bool {
        let t0 = std::time::Instant::now();
        while self.pending() {
            if t0.elapsed() >= std::time::Duration::from_millis(timeout_ms) { return false; }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        true
    }
}

impl NavSync {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }
    /// Register a new hub navigation target; returns its generation
    /// and how long to wait before dispatching (coalescing).
    pub fn begin(&self, url: &str) -> (u64, u64) {
        let now = std::time::Instant::now();
        let delay = {
            let mut last = self.last_spawn.lock();
            let d = nav_delay_ms(last.map(|t| now.duration_since(t).as_millis() as u64));
            *last = Some(now);
            d
        };
        // Seq bump + pending set under the pending lock, atomic
        // w.r.t. note_manual's decide+bump+clear.
        let mut p = self.pending.lock();
        let seq = self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        *p = Some((seq, url.to_string()));
        (seq, delay)
    }
    pub fn is_current(&self, seq: u64) -> bool {
        self.seq.load(std::sync::atomic::Ordering::SeqCst) == seq
    }
    /// The sync for `seq` finished (landed/failed): clear the pending
    /// target only if it is still this generation's.
    pub fn finish(&self, seq: u64) {
        // Clear BY SEQ under the lock: checking is_current first and
        // clearing after raced a newer begin() and wiped its pending
        // target (manual-cancel then had nothing to compare against).
        let mut p = self.pending.lock();
        if p.as_ref().is_some_and(|(s, _)| *s == seq) { *p = None; }
    }
    /// Browser-side navigation observed: cancel a pending hub
    /// navigation to a DIFFERENT session (the user took the page
    /// elsewhere; dragging it back would hijack their focus).
    /// Returns true when a pending navigation was cancelled.
    pub fn note_manual(&self, manual_url: &str) -> bool {
        // Decide + bump + clear atomically w.r.t. begin()/finish():
        // a newer target registered in between must not be cleared
        // by a cancel decision made against the older one.
        let mut p = self.pending.lock();
        if manual_cancels(p.as_ref().map(|(_, u)| u.as_str()), manual_url) {
            self.seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            *p = None;
            true
        } else {
            false
        }
    }
}

/// Remote page sync with verification (April: hark remote page never
/// switched project despite the async navigate claim — failure was
/// only a soft log). Navigate, then poll the page URL until its
/// identity matches the target (conversation/thread id, or Main =
/// no id); log one structured op line either way so a non-switch is
/// visible in diagnostics, never silent. Skips navigation entirely
/// when the page already shows the target (a needless reload reboots
/// the app and breaks in-flight borrowed-connection calls).
/// Generation is re-checked after the coalescing wait AND after the
/// page_url read, immediately before navigate: a superseding switch
/// or a manual navigation in between must not be overwritten by
/// this queued sync (issue #13 item 3).
pub fn spawn_remote_sync(ctx: &AdapterContext, nav: Arc<NavSync>, url: String) {
    spawn_remote_sync_on_landed(ctx, nav, url, None)
}

/// `on_landed` runs once the remote page shows the target (muse: boot the gateway runtime, which a full
/// navigation leaves uncreated until the debugger ladder runs — 2026-12-26).
pub fn spawn_remote_sync_on_landed(ctx: &AdapterContext, nav: Arc<NavSync>, url: String, on_landed: Option<Box<dyn Fn() + Send + Sync>>) {
    let (seq, delay_ms) = nav.begin(&url);
    let browse = ctx.browse.clone();
    let tab = ctx.tab_id.clone();
    let log = ctx.log.clone();
    let site = ctx.site.clone();
    let pages = ctx.pages.clone();
    tokio::spawn(async move {
        if delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        }
        if !nav.is_current(seq) { return; }
        let t0 = std::time::Instant::now();
        let want = url_identity(&url);
        let page_url = |browse: Arc<Browse>, tab: String| async move {
            browse.eval_timeout(&tab, "location.href", 8_000).await
                .ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
        };
        let before = page_url(browse.clone(), tab.clone()).await;
        if !nav.is_current(seq) { return; }
        if remote_matches(&before, want.as_deref()) {
            log(format!("op=remote_sync site={site} id={} ms={} result=ok via=already", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
            nav.finish(seq);
            return;
        }
        // Issue #13 F: navigate can queue in the TabGate (60 s
        // budget); a manual navigation / newer switch during the
        // queue must cancel it BEFORE dispatch. Dropping the
        // future removes its gate ticket (WaitGuard); once actually
        // dispatched the page event re-checks below still apply.
        // muse: a same-origin switch goes through the page router (pushState + popstate, ext 0.4.41) —
        // no document reload, so the gateway runtime survives and no debugger boot is needed afterwards
        // (2026-12-26: a full load of a hidden muse tab costs 2–3 s + a recovery). The VIEW is verified
        // through the page store (activity.currentChatSessionId); a router that did not follow falls
        // back to the full navigation, the last-resort path with the reload cost.
        let spa_first = crate::browse::family_for_url(&url) == Some("muse") && crate::util::url_host(&before) == crate::util::url_host(&url);
        let mut nav_fut: std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value>> + Send>> = if spa_first {
            Box::pin(browse.navigate_spa(&tab, &url))
        } else {
            Box::pin(browse.navigate(&tab, &url))
        };
        let mut via = String::new();
        let mut landed = false;
        let mut last = String::new();
        for attempt in 0..2 {
            let nav_res = loop {
                match tokio::time::timeout(std::time::Duration::from_millis(50), nav_fut.as_mut()).await {
                    Ok(r) => break r,
                    Err(_) if !nav.is_current(seq) => {
                        log(format!("op=remote_sync site={site} id={} ms={} result=superseded via=queued-cancel", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
                        return;
                    }
                    Err(_) => continue,
                }
            };
            if let Err(e) = &nav_res {
                log(format!("op=remote_sync site={site} id={} ms={} result=error err=\"navigate {url} 失败: {e}\"", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
                nav.finish(seq);
                return;
            }
            via = nav_res.ok().and_then(|v| v["via"].as_str().map(String::from)).unwrap_or_default();
            let spa = via.starts_with("spa");
            // SPA route changes land within ~0.3 s; a full load needs its commit + a moment.
            let (rounds, step) = if spa { (8u32, 250u64) } else { (12u32, 500u64) };
            for _ in 0..rounds {
                if !nav.is_current(seq) { return; }
                last = page_url(browse.clone(), tab.clone()).await;
                let url_ok = remote_matches(&last, want.as_deref());
                // For a muse thread the URL only proves the route changed; the store proves the view did.
                let view_ok = if !spa || !url_ok || want.is_none() { url_ok } else { muse_view_is(&browse, &pages, &tab, want.as_deref().unwrap_or("")).await };
                if url_ok && view_ok { landed = true; break; }
                tokio::time::sleep(std::time::Duration::from_millis(step)).await;
            }
            if landed || !spa { break; }
            log(format!("op=remote_sync site={site} id={} ms={} result=spa_not_routed err=\"router did not follow the pushed route; full navigation\"", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
            nav_fut = Box::pin(browse.navigate(&tab, &url));
            let _ = attempt;
        }
        if landed {
            nav.note_landed();
            if let Some(f) = &on_landed { f(); }
            log(format!("op=remote_sync site={site} id={} ms={} result=ok via={via}", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
        } else {
            log(format!("op=remote_sync site={site} id={} ms={} result=error err=\"远端页面未切到 {url}，仍在 {last}（via={via}）\"", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
        }
        nav.finish(seq);
    });
}

/// muse: does the page store show the wanted thread? `activity.currentChatSessionId` is the chat the
/// view renders (page/muse/api.js `pageSessionId`); the URL alone can be a pushed-but-ignored route.
async fn muse_view_is(browse: &Arc<Browse>, pages: &Arc<crate::pages::Pages>, tab: &str, want: &str) -> bool {
    let js = match pages.render_with("muse/api", &[("req", json!({"op": "probe"}).to_string())]) { Ok(j) => j, Err(_) => return false };
    let Ok(v) = browse.eval_timeout(tab, &js, 5_000).await else { return false };
    let s = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
    let val: Value = serde_json::from_str(&s).unwrap_or(Value::Null);
    val["activity"]["currentSessionId"].as_str() == Some(want)
}

/// Page URL shows the wanted conversation: id equality, or Main
/// (want None) = a site page with no conversation id in the URL.
pub fn remote_matches(page_url: &str, want: Option<&str>) -> bool {
    if page_url.is_empty() { return false; }
    match want {
        Some(id) => url_identity(page_url).as_deref() == Some(id),
        None => url_identity(page_url).is_none()
            && (page_url.contains("hark.com") || page_url.contains("muse.ai")),
    }
}

#[cfg(test)]
mod remote_sync_tests {
    use super::{manual_cancels, nav_delay_ms, remote_matches, NavSync};
    #[tokio::test]
    async fn nav_sync_settle_waits_for_a_pending_navigation() {
        // 2026-12-25 night: hark open of Main chat probed while the remote sync's full navigation was
        // still in flight -> "eval interrupted by navigation". settle() is the bounded wait verify_page/read do first.
        let nav = NavSync::new();
        assert!(nav.settle(200).await, "nothing pending settles at once");
        let (seq, _) = nav.begin("https://hark.com/chat");
        assert!(nav.pending());
        assert!(!nav.settle(300).await, "a pending navigation holds settle until the bound");
        nav.finish(seq);
        assert!(!nav.pending());
        assert!(nav.settle(1_000).await);
    }
    #[test]
    fn remote_sync_verifies_current_id() {
        // April: hark remote never switched project; verification must
        // compare the remote current id, not trust navigate's return.
        let id = "51745c5b-dcee-4cd1-9818-40b746f65ed3";
        assert!(remote_matches(&format!("https://hark.com/project/{id}"), Some(id)));
        assert!(!remote_matches("https://hark.com/chat", Some(id)), "still on Main is not switched");
        assert!(!remote_matches("https://hark.com/project/21478e80-eed4-4434-9315-86f94d5f1746", Some(id)));
        assert!(remote_matches("https://hark.com/chat", None));
        assert!(!remote_matches(&format!("https://hark.com/project/{id}"), None));
        assert!(remote_matches(&format!("https://muse.ai/thread/{id}"), Some(id)));
        assert!(!remote_matches("", Some(id)));
        assert!(!remote_matches("https://example.com/chat", None));
    }

    #[test]
    fn single_click_dispatches_at_once_rapid_switches_coalesce() {
        // Issue #13 item 3: no fixed 600 ms on a lone switch.
        assert_eq!(nav_delay_ms(None), 0, "first click: immediate");
        assert_eq!(nav_delay_ms(Some(5_000)), 0, "click long after the last: immediate");
        assert_eq!(nav_delay_ms(Some(700)), 0);
        assert_eq!(nav_delay_ms(Some(699)), 600, "repeat inside ~700 ms coalesces");
        assert_eq!(nav_delay_ms(Some(50)), 600);
        // Through NavSync: first begin immediate, immediate re-begin waits.
        let nav = NavSync::new();
        let (seq1, d1) = nav.begin("https://muse.ai/thread/aaa");
        assert_eq!(d1, 0);
        let (seq2, d2) = nav.begin("https://muse.ai/thread/bbb");
        assert_eq!(d2, 600, "rapid second switch coalesces");
        assert!(!nav.is_current(seq1) && nav.is_current(seq2), "only the last generation dispatches");
    }

    #[test]
    fn manual_navigation_cancels_pending_hub_target_only() {
        let target = "https://muse.ai/thread/aaa";
        assert!(manual_cancels(Some(target), "https://muse.ai/thread/bbb"),
            "user moved the page elsewhere: pending hub nav must not drag it back");
        assert!(!manual_cancels(Some(target), "https://muse.ai/thread/aaa"),
            "hub's own landing on its target does not cancel itself");
        assert!(!manual_cancels(None, "https://muse.ai/thread/bbb"), "nothing pending");
        // Pending Main vs manual thread, and vice versa.
        assert!(manual_cancels(Some("https://muse.ai/"), "https://muse.ai/thread/bbb"));
        assert!(!manual_cancels(Some("https://muse.ai/"), "https://muse.ai/"));
        assert!(manual_cancels(Some(target), "https://muse.ai/"));
        // Through NavSync: cancel bumps the generation so the queued
        // sync re-checks and drops; landing on target keeps it.
        let nav = NavSync::new();
        let (seq, _) = nav.begin(target);
        assert!(!nav.note_manual("https://muse.ai/thread/aaa"), "own landing kept");
        assert!(nav.is_current(seq));
        assert!(nav.note_manual("https://muse.ai/thread/bbb"), "manual elsewhere cancels");
        assert!(!nav.is_current(seq), "queued sync generation invalidated");
        assert!(!nav.note_manual("https://muse.ai/thread/ccc"), "pending cleared after cancel");
        // finish() clears pending: a later manual nav cancels nothing.
        let (seq2, _) = nav.begin(target);
        nav.finish(seq2);
        assert!(!nav.note_manual("https://muse.ai/thread/bbb"));
        // Pending is cleared BY SEQ: a stale finish (older sync
        // landing after a newer begin) must not wipe the newer
        // pending target — manual-cancel still sees it.
        let (old, _) = nav.begin("https://muse.ai/thread/old");
        let (new, _) = nav.begin("https://muse.ai/thread/new");
        nav.finish(old);
        assert!(nav.is_current(new));
        assert!(nav.note_manual("https://muse.ai/thread/elsewhere"),
            "newer pending target survived the stale finish");
        // And a stale finish after a manual cancel clears nothing new.
        let (s3, _) = nav.begin("https://muse.ai/thread/third");
        nav.finish(new);
        assert!(nav.note_manual("https://muse.ai/thread/elsewhere"));
        assert!(!nav.is_current(s3));
    }
}

/// Which caller a page-api op rides for (muse/hark `api_ms_lane`). The poll circuit breaker and the
/// fast-fail backoff gate only `Poll`: a user-initiated open/read/send must still reach the page (with
/// its own budget) while polls answer stale, instead of the console refusing the click with
/// "probe stale (eval circuit breaker open)" for as long as the breaker stays open (2026-12-25 night).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane { User, Poll, Heartbeat }

/// One round trip of what the console polls (see SiteAdapter::probe).
#[derive(Debug, Clone, Default)]
pub struct Probe {
    pub task: Option<Task>,
    pub activity: Activity,
    pub signature: String,
}

#[async_trait::async_trait]
pub trait SiteAdapter: Send + Sync {
    fn site(&self) -> &SiteId;
    fn tab_id(&self) -> &str;
    fn browser_id(&self) -> Option<&str> { None }
    /// The browser tab navigated (tab `navigated` event, url carried
    /// through ext.rs -> Bus -> Sessions). Adapters with a pending
    /// hub-driven remote sync cancel it when the manual URL's
    /// identity differs from the pending target, so a queued hub
    /// navigation never drags the page away from where the user
    /// just put it. Default: nothing pending, nothing to cancel.
    fn note_manual_navigation(&self, _url: &str) {}
    /// Open the tab if the user closed it and wait until the page is usable.
    async fn ensure_ready(&self) -> Result<()>;
    /// What the page is doing right now (busy / awaiting / blocked).
    async fn activity(&self) -> Result<Activity>;
    /// Probe the page with a tiny eval; anything but a prompt answer reopens the tab.
    async fn recover(&self) -> Result<()>;
    /// The extension (re)registered for this site's browser: a new hub process or extension
    /// reload dropped every debugger attachment the old connection owned. Default: nothing.
    async fn on_ext_reconnect(&self) {}
    /// Low-priority page heartbeat (default every 15 s): muse checks
    /// gateway runtime snapshot health, hark a lightweight status
    /// call. Must not queue ahead of user ops. Returns the raw ping
    /// object ({ok, connected?, url?, hasComposer?}).
    async fn heartbeat(&self) -> Result<serde_json::Value> {
        anyhow::bail!("heartbeat not supported for {}", self.site())
    }
    /// Fail with a clear message when the tab is visible but has no layout. A tab opened while its window was
    /// minimized stays 0x0 even after the window is restored (Chromium never lays out a background tab it created
    /// iconic) — every real-input call then fails with the relay's misleading "X is on top of it", and a reload
    /// does not help; only closing the tab and letting ensure_tab open it again does. Call it right after
    /// ensure_tab, before the first composer wait.
    async fn require_layout(&self, ctx: &AdapterContext, opts: crate::browse::TabOpts) -> Result<()> {
        let tab = ctx.tab_id.clone();
        if viewport_width(ctx, &tab).await != "0" { return Ok(()); }
        // Close and open again: a tab created while the window was iconic never gets a layout, but one opened in a
        // restored window does. If the window is STILL minimized the fresh tab is 0x0 too and that is the user's
        // to fix — say so instead of letting every real-input call fail with the relay's "X is on top of it".
        (ctx.log)(format!("{}: tab {} has no layout (browser window minimized when it was opened); reopening", ctx.site, tab));
        ctx.browse.reopen(opts).await?;
        if viewport_width(ctx, &tab).await == "0" { bail!("{}: tab {} has no layout - the {} window is minimized; restore it and retry", ctx.site, tab, ctx.browser.as_deref().unwrap_or("browser")); }
        Ok(())
    }
    /// The task the tab currently shows.
    async fn current_task(&self) -> Result<Option<Task>>;
    async fn list_tasks(&self) -> Result<Vec<Task>>;
    /// Navigate the tab to the task (URL when known, else through the site's own navigation).
    /// This is the user selecting the session in the hub: always follows the page.
    async fn open_task(&self, task: &Task) -> Result<()>;
    /// Bind the addressed session with explicit page-follow semantics
    /// (PR #14 / issue #13 #7). `follow=true` also pushes the remote
    /// page to it; `follow=false` binds by id only and never moves
    /// the user's tab. Default: open regardless of `follow`.
    async fn open_task_following(&self, task: &Task, follow: bool) -> Result<()> {
        let _ = follow; self.open_task(task).await
    }
    /// Whether ask/send for a session the page is NOT showing can be
    /// tracked reliably without navigating (per-session busy /
    /// completion signals). Only such adapters skip navigation for
    /// background writes (follow = !tracks); the others keep
    /// following the page, as before. hark: true (status/history by
    /// conversation id). muse: false (non-current completion not yet
    /// verified on a real account, issue #13 #18).
    /// decide/older are characterised separately at their call
    /// sites: both are id-addressed and need no completion tracking,
    /// so they never follow on either site.
    fn tracks_non_current_sessions(&self) -> bool { false }
    /// Send as the user. Returns the sent message's id in history-id
    /// space when the site reports one (ask round delimitation);
    /// `None` when unreported — the pre-send boundary still applies.
    async fn send(&self, text: &str) -> Result<Option<String>>;
    /// This ask round's reply state (what the tracker reads): only
    /// messages after `boundary` (the pre-send history tail) count,
    /// and nothing counts until this round's user message — by
    /// `sent_id` when known, else first matching text after the
    /// boundary — has appeared. `boundary: None` reads the baseline.
    async fn read_state(&self, user_text: &str, boundary: Option<&AskBoundary>, sent_id: Option<&str>) -> Result<PageState>;
    async fn signature(&self) -> Result<String>;
    /// Wait for a hub-issued remote page sync (open's navigate) to commit before probing the page: a probe
    /// that races the full navigation dies with "eval interrupted by navigation" (2026-12-25 night, hark
    /// open of Main chat while the page was still on a project). Default: nothing to wait for.
    async fn settle_navigation(&self, _timeout_ms: u64) -> bool { true }

    /// Everything a poll of the showing task needs, in ONE page round trip: current URL/thread name, the activity
    /// chip, the transcript signature. Adapters with expensive round trips override this; the default composes
    /// the four calls (correct, just slower). Each relay eval costs ~60 ms regardless of what it does, so a warm
    /// read went from 5 evals to 1.
    async fn probe(&self) -> Result<Probe> {
        Ok(Probe { task: self.current_task().await?, activity: self.activity().await?, signature: self.signature().await? })
    }
    async fn read_transcript(&self) -> Result<Transcript>;
    /// Scroll the page's transcript to the top to trigger older-history loading, then wait for it.
    /// Resolves true when the row set actually changed (older rows arrived); false means the scroll
    /// loaded nothing — the head of history is already in the DOM.
    async fn load_older(&self) -> Result<bool>;
    async fn shows_task(&self, task: &Task) -> Result<bool>;
    /// `shows_task` when the current URL is already known (from `probe`): no extra page round trip.
    async fn shows_task_with(&self, _url: &str, task: &Task) -> Result<bool> { self.shows_task(task).await }
    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile>;
    /// Put local files into the composer; the next send("") submits them.
    async fn upload_files(&self, task: &Task, paths: &[String]) -> Result<()>;
    /// Answer the question on `message_id` by clicking its button labelled `option`.
    async fn decide(&self, task: &Task, message_id: &str, option: &str) -> Result<String>;
    async fn last_messages(&self, n: usize) -> Result<Vec<String>>;
    /// Stop the reply currently generating in the tab. Called WITHOUT the site lock (an ask/send holds it
    /// while waiting for that very reply), so implementations must be a bare page eval: no navigation, no
    /// ensure_ready, nothing that could queue behind or disturb the in-flight wait beyond ending it.
    async fn stop(&self) -> Result<()> {
        Err(anyhow::anyhow!("not supported"))
    }
    // Task management on the site itself; None = not supported.
    /// Create a new task on the site and leave the tab showing it. `first_text` is the console's `name`
    /// field: sites whose task only exists once a first message is sent (hark) send it (or a default
    /// greeting when empty); muse sends it only when non-empty and otherwise leaves an empty side chat.
    async fn create_task(&self, _first_text: &str) -> Result<Task> {
        Err(anyhow::anyhow!("not supported"))
    }
    async fn rename_task(&self, _task: &Task, _name: &str) -> Result<()> {
        Err(anyhow::anyhow!("not supported"))
    }
    async fn archive_task(&self, _task: &Task) -> Result<()> {
        Err(anyhow::anyhow!("not supported"))
    }
    async fn unarchive_task(&self, _task: &Task) -> Result<()> {
        Err(anyhow::anyhow!("not supported"))
    }
    async fn delete_task(&self, _task: &Task) -> Result<()> {
        Err(anyhow::anyhow!("not supported"))
    }
    fn caps(&self) -> Caps {
        Caps::default()
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct Caps {
    pub create: bool,
    pub stop: bool,
    pub rename: bool,
    pub archive: bool,
    pub unarchive: bool,
    pub del: bool,
    pub upload: bool,
    pub download: bool,
}

/// Shared helpers for adapters: eval -> typed JSON, sleep, wait_for (soft/timeout), url().
pub struct Base<'a> {
    pub ctx: &'a AdapterContext,
    pub family: &'a str,
}

impl<'a> Base<'a> {
    pub fn page(&self, id: &str, vars: &[(&str, String)]) -> Result<String> {
        Ok(self.ctx.pages.render_with(&format!("{}/{}", self.family, id), vars)?)
    }
    pub async fn eval_json<T: serde::de::DeserializeOwned>(&self, expression: &str) -> Result<T> {
        let v = self.ctx.browse.eval(&self.ctx.tab_id, expression).await?;
        Ok(serde_json::from_value(v)?)
    }
    pub async fn eval_string(&self, expression: &str) -> Result<String> {
        let v = self.ctx.browse.eval(&self.ctx.tab_id, expression).await?;
        Ok(match v {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
    }
    pub async fn url(&self) -> Result<String> {
        let v = self.ctx.browse.eval_quick(&self.ctx.tab_id, "location.href").await?;
        Ok(match v {
            serde_json::Value::String(s) => s,
            other => other.to_string(),
        })
    }
    /// Resolves true when pred() holds; on timeout throws, or resolves false when `soft`. 250 ms polls.
    pub async fn wait_for<F, Fut>(&self, mut pred: F, timeout_ms: u64, soft: bool) -> Result<bool>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<bool>>,
    {
        let t0 = std::time::Instant::now();
        while t0.elapsed().as_millis() < u128::from(timeout_ms) {
            if pred().await.unwrap_or(false) {
                return Ok(true);
            }
            tokio::time::sleep(std::time::Duration::from_millis(250)).await;   // was 1500 before the FIRST check too: a ready page still cost 1.5 s per wait
        }
        if soft {
            return Ok(false);
        }
        Err(anyhow::anyhow!("{}: timed out after {} ms waiting for page", self.family, timeout_ms))
    }
}

pub fn clean_text(s: &str) -> String {
    static DATE_GLUE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| {
        regex::Regex::new(r"(?<=[a-z,;:)])(?=(?:(?:Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day?\b|(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]* \d))").unwrap()
    });
    static CLOCK: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"(?i)\d{1,2}:\d{2}(:\d{2})?\s?(AM|PM)?").unwrap());
    static WEEKDAY_DATE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| {
        regex::Regex::new(r"(?i)\b(Mon|Tues|Wednes|Thurs|Fri|Satur|Sun)day?,?\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2}(st|nd|rd|th)?\b").unwrap()
    });
    static MONTH_DATE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| {
        regex::Regex::new(r"(?i)\b(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2}(st|nd|rd|th)?\b").unwrap()
    });
    let s = DATE_GLUE.replace_all(s, " ");
    let s = CLOCK.replace_all(&s, " ");
    let s = WEEKDAY_DATE.replace_all(&s, " ");
    let s = MONTH_DATE.replace_all(&s, " ");
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// "7:38 AM" today / "Dec 11, 9:32 PM" later -> (date, time, ts ms). Token-based like parseDisplayTime in
/// src/adapters/types.ts, so the two hubs agree on every message's date and id.
pub fn parse_display_time(text: &str) -> (String, String, Option<i64>) {
    parse_display_time_d(text, "")
}

pub fn parse_display_time_d(text: &str, date_text: &str) -> (String, String, Option<i64>) {
    use chrono::{Datelike, Local, TimeZone};
    static WEEKDAY: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"(?i)^(mon|tue|wed|thu|fri|sat|sun)").unwrap());
    static TIME: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"(?i)^(\d{1,2}):(\d{2})(?::\d{2})?([AP]M)?$").unwrap());
    static DAY: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"(?i)^(\d{1,2})(?:st|nd|rd|th)?$").unwrap());
    let now = Local::now();
    let (mut month, mut day, mut hour, mut minute, mut pm): (i32, i32, i32, u32, Option<bool>) = (-1, -1, -1, 0, None);
    for part in format!("{date_text} {text}").split(|c: char| c.is_whitespace() || c == ',') {
        if part.is_empty() { continue; }
        let head: String = part.chars().take(3).collect();
        let mi = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"].iter().position(|m| head.eq_ignore_ascii_case(m) && !WEEKDAY.is_match(part));
        if let Some(mi) = mi { month = mi as i32; continue; }
        if let Some(t) = TIME.captures(part) {
            hour = t[1].parse::<i32>().unwrap_or(0) % 12;
            minute = t[2].parse().unwrap_or(0);
            pm = Some(t.get(3).map(|x| x.as_str().eq_ignore_ascii_case("pm")).unwrap_or(false));
            continue;
        }
        if part.eq_ignore_ascii_case("am") || part.eq_ignore_ascii_case("pm") {
            if hour >= 0 { pm = Some(part.eq_ignore_ascii_case("pm")); }
            continue;
        }
        if let Some(d) = DAY.captures(part) {
            let n: i32 = d[1].parse().unwrap_or(0);
            if day < 0 && month >= 0 && (1..=31).contains(&n) { day = n; }
        }
    }
    if hour < 0 { return (date_text.to_string(), text.to_string(), None); }
    let mut h = hour;
    if pm == Some(true) { h += 12; }
    let y = now.year();
    let (mo, d) = if month >= 0 { (month as u32 + 1, if day >= 0 { day as u32 } else { now.day() }) } else { (now.month(), now.day()) };
    let now_ms = now.timestamp_millis();
    let dt = Local.with_ymd_and_hms(y, mo, d, h as u32, minute, 0).single().or_else(|| Local.with_ymd_and_hms(y, mo, d, 0, 0, 0).single()).unwrap_or(now);
    let mut dt = dt;
    if month >= 0 && dt.timestamp_millis() > now_ms + 86_400_000 { dt = dt.with_year(y - 1).unwrap_or(dt); }
    if month < 0 && dt.timestamp_millis() > now_ms + 3_600_000 { dt = dt - chrono::Duration::days(1); }
    (fmt_date(dt), fmt_clock(dt), Some(dt.timestamp_millis()))
}

/// `innerWidth` of the tab as a string ("" when the eval itself failed).
pub async fn viewport_width(ctx: &AdapterContext, tab: &str) -> String {
    ctx.browse.eval(tab, "String(innerWidth)").await.ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
}

/// A filename safe to land in a temp dir / hand to the console: basename only, no separators or controls,
/// and an extension from the mime type when the page gave none (an image alt of just "image").
pub fn safe_file_name(name: &str, mime: &str) -> String {
    let base = name.rsplit(['/', '\\']).next().unwrap_or(name);
    let mut out: String = base.chars().map(|c| if c.is_control() || matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|') { '_' } else { c }).collect();
    out = out.trim().trim_matches('.').trim().to_string();
    if out.is_empty() { out = "attachment".into(); }
    if !out.contains('.') {
        if let Some(ext) = ext_for_mime(mime) { out.push('.'); out.push_str(ext); }
    }
    out.chars().take(180).collect()
}

fn ext_for_mime(mime: &str) -> Option<&'static str> {
    Some(match mime.split(';').next().unwrap_or("").trim() {
        "image/png" => "png", "image/jpeg" => "jpg", "image/gif" => "gif", "image/webp" => "webp",
        "image/svg+xml" => "svg", "application/pdf" => "pdf", "text/plain" => "txt", "text/markdown" => "md",
        "text/csv" => "csv", "application/json" => "json", "application/zip" => "zip",
        _ => return None,
    })
}

fn mime_for_name(name: &str) -> Option<&'static str> {
    let ext = name.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    Some(match ext.as_str() {
        "png" => "image/png", "jpg" | "jpeg" => "image/jpeg", "gif" => "image/gif", "webp" => "image/webp",
        "svg" => "image/svg+xml", "pdf" => "application/pdf", "txt" => "text/plain", "md" => "text/markdown",
        "csv" => "text/csv", "json" => "application/json", "zip" => "application/zip",
        "mp3" => "audio/mpeg", "mp4" => "video/mp4", "wav" => "audio/wav",
        _ => return None,
    })
}
