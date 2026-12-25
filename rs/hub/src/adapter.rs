//! SiteAdapter trait — mirrors src/adapters/types.ts SiteAdapter. muse and hark implement it; the page scripts
//! they send come from page/<family>/*.js (shared with the Node hub).
use crate::browse::Browse;
use crate::pages::Pages;
use crate::types::*;
use anyhow::{bail, Result};
use serde::Serialize;
use std::sync::Arc;

#[derive(Clone)]
pub struct AdapterContext {
    pub browse: Arc<Browse>,
    pub pages: Arc<Pages>,
    pub group: String,
    pub browser: Option<String>,
    pub site: SiteId,
    pub tab_id: String,
    pub log: Arc<dyn Fn(String) + Send + Sync>,
}


/// Hub-driven remote page sync for one adapter (issue #13 #7, "Hub 主导的双向同步").
///
/// April: hark's remote page never switched project despite the async navigate claim — failure was
/// only a soft log — so the landing is verified by polling the page URL until its identity matches
/// the target (conversation/thread id, or Main = no id) and one structured op line is logged either
/// way, never silent. Navigation is skipped entirely when the page already shows the target (a
/// needless reload reboots the app and breaks in-flight borrowed-connection calls).
///
/// Timing: a single click is issued after a short delay, a burst keeps the long one. The open's own
/// history read is id-addressed and queues on the per-tab chain first; a navigation issued right away
/// would reboot the page under that read (muse: seconds, v0.3.109). Generation checks make a burst of
/// switches land only the final target.
///
/// Manual wins (双端验收): a navigation or tab focus that did not come from the hub (`note_navigated`,
/// fed by the extension's `tab` event) bumps the generation, so a hub navigation still pending for
/// this site never pulls the page back afterwards.
#[derive(Default)]
pub struct RemoteSync {
    seq: std::sync::atomic::AtomicU64,
    /// (generation, target url) of the sync still to be issued or in flight.
    pending: parking_lot::Mutex<Option<(u64, String)>>,
    last_spawn: parking_lot::Mutex<Option<std::time::Instant>>,
}

impl RemoteSync {
    pub fn new() -> Arc<Self> { Arc::new(Self::default()) }

    /// Current generation (tests): every spawn and every manual navigation bumps it.
    pub fn generation(&self) -> u64 { self.seq.load(std::sync::atomic::Ordering::SeqCst) }

    /// Push `url` to the site's tab in the background.
    pub fn spawn(self: &Arc<Self>, ctx: &AdapterContext, url: String) {
        use std::sync::atomic::Ordering::SeqCst;
        let seq = self.seq.fetch_add(1, SeqCst) + 1;
        let rapid = self.last_spawn.lock().map(|t| t.elapsed() < std::time::Duration::from_millis(1500)).unwrap_or(false);
        *self.last_spawn.lock() = Some(std::time::Instant::now());
        *self.pending.lock() = Some((seq, url.clone()));
        let browse = ctx.browse.clone();
        let tab = ctx.tab_id.clone();
        let log = ctx.log.clone();
        let site = ctx.site.clone();
        let this = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(if rapid { 600 } else { 250 })).await;
            if this.seq.load(SeqCst) != seq { return; }
            let t0 = std::time::Instant::now();
            let want = url_identity(&url);
            let page_url = |browse: Arc<Browse>, tab: String| async move {
                browse.eval_timeout(&tab, "location.href", 8_000).await
                    .ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
            };
            let before = page_url(browse.clone(), tab.clone()).await;
            if remote_matches(&before, want.as_deref()) {
                log(format!("op=remote_sync site={site} id={} ms={} result=ok via=already", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
                this.clear_pending(seq);
                return;
            }
            let nav = browse.navigate(&tab, &url).await;
            if let Err(e) = &nav {
                log(format!("op=remote_sync site={site} id={} ms={} result=error err=\"navigate {url} 失败: {e}\"", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
                this.clear_pending(seq);
                return;
            }
            let via = nav.ok().and_then(|v| v["via"].as_str().map(String::from)).unwrap_or_default();
            let mut last = String::new();
            for _ in 0..12 {
                if this.seq.load(SeqCst) != seq { return; } // superseded by a newer switch, or cancelled by a manual navigation
                last = page_url(browse.clone(), tab.clone()).await;
                if remote_matches(&last, want.as_deref()) {
                    log(format!("op=remote_sync site={site} id={} ms={} result=ok via={via}", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
                    this.clear_pending(seq);
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            log(format!("op=remote_sync site={site} id={} ms={} result=error err=\"远端页面未切到 {url}，仍在 {last}（via={via}）\"", want.as_deref().unwrap_or("main"), t0.elapsed().as_millis()));
            this.clear_pending(seq);
        });
    }

    fn clear_pending(&self, seq: u64) {
        let mut p = self.pending.lock();
        if p.as_ref().is_some_and(|(s, _)| *s == seq) { *p = None; }
    }

    /// The claim tab navigated, or the user focused another tab of the site. Our own navigation
    /// landing (identity equals the pending target) leaves the generation alone; anything else
    /// cancels a pending hub navigation. Returns whether one was cancelled.
    pub fn note_navigated(&self, url: &str) -> bool {
        use std::sync::atomic::Ordering::SeqCst;
        let pending = self.pending.lock().clone();
        let Some((_, target)) = pending else { return false };
        if remote_matches(url, url_identity(&target).as_deref()) { return false; }
        self.seq.fetch_add(1, SeqCst);
        *self.pending.lock() = None;
        true
    }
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
    use super::*;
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

    // ---- issue #13 #7: a manual navigation cancels a pending hub navigation (双端验收) ----
    fn sync_ctx() -> AdapterContext {
        AdapterContext {
            // Unreachable relay: a sync that is NOT cancelled fails fast and only logs.
            browse: Arc::new(crate::browse::Browse::new("http://127.0.0.1:1".into(), String::new(), None, false, Arc::new(|_| {}))),
            pages: crate::pages::Pages::load(&std::env::temp_dir()).unwrap(),
            group: "g".into(), browser: None, site: "muse".into(), tab_id: "muse".into(),
            log: Arc::new(|_| {}),
        }
    }
    #[tokio::test]
    async fn manual_navigation_cancels_pending_hub_navigation() {
        let sync = RemoteSync::new();
        assert!(!sync.note_navigated("https://muse.ai/thread/other"), "nothing pending: nothing to cancel");
        let g0 = sync.generation();
        sync.spawn(&sync_ctx(), "https://muse.ai/thread/bbb".into());
        assert_eq!(sync.generation(), g0 + 1, "spawn bumps the generation and records the target");
        // Our own landing (identity == pending target) is not a manual navigation.
        assert!(!sync.note_navigated("https://muse.ai/thread/bbb"), "own landing keeps the generation");
        assert_eq!(sync.generation(), g0 + 1);
        // 双端验收: the user switches to C while the hub request for B is still pending -> cancelled,
        // the pending navigation can never pull the page back to B.
        assert!(sync.note_navigated("https://muse.ai/thread/ccc"));
        assert_eq!(sync.generation(), g0 + 2);
        assert!(!sync.note_navigated("https://muse.ai/thread/ddd"), "pending cleared: a second manual switch has nothing to cancel");
        // Main as target: leaving it for a thread is a manual navigation too.
        sync.spawn(&sync_ctx(), "https://muse.ai/".into());
        assert!(sync.note_navigated("https://muse.ai/thread/x"), "leaving Main is a manual navigation");
        // Rapid re-spawn: the newer generation wins; the older task exits at its first check.
        let g1 = sync.generation();
        sync.spawn(&sync_ctx(), "https://muse.ai/thread/e1".into());
        sync.spawn(&sync_ctx(), "https://muse.ai/thread/e2".into());
        assert_eq!(sync.generation(), g1 + 2);
        assert!(sync.note_navigated("https://muse.ai/thread/other"), "latest pending target is cancelled");
    }
}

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
    /// Open the tab if the user closed it and wait until the page is usable.
    async fn ensure_ready(&self) -> Result<()>;
    /// What the page is doing right now (busy / awaiting / blocked).
    async fn activity(&self) -> Result<Activity>;
    /// Probe the page with a tiny eval; anything but a prompt answer reopens the tab.
    async fn recover(&self) -> Result<()>;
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
    async fn open_task(&self, task: &Task) -> Result<()>;
    /// Open with explicit page-follow semantics (issue #13 #7). `follow = true` — the user opened the
    /// session in the Hub — also pushes the remote page to it. `follow = false` — api/MCP ask, send,
    /// decide, attachment ops, which are id-addressed and need no page presence — never moves the
    /// user's tab (only for adapters with `tracks_non_current_sessions`, see there). Default: open
    /// regardless of `follow`.
    async fn open_task_following(&self, task: &Task, follow: bool) -> Result<()> { let _ = follow; self.open_task(task).await }
    /// Whether ask/send/decide for a session the page is NOT showing can be tracked reliably without
    /// navigating (per-session busy / completion signals, issue #13 #7/#8: "未实测确认非当前会话的
    /// 读取、事件和完成判定可靠前，不强行开放"). Only such adapters skip navigation for background
    /// writes; the others keep following the page, as before.
    fn tracks_non_current_sessions(&self) -> bool { false }
    /// The claim tab navigated, or the user focused another tab of this site (issue #13 #7): an
    /// adapter with a hub-driven navigation still pending cancels it. Returns whether one was cancelled.
    fn note_page_navigated(&self, _url: &str) -> bool { false }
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
