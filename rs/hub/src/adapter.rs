//! SiteAdapter trait — mirrors src/adapters/types.ts SiteAdapter. muse and hark implement it; the page scripts
//! they send come from page/<family>/*.js (shared with the Node hub).
use crate::browse::Browse;
use crate::pages::Pages;
use crate::types::*;
use anyhow::{bail, Result};
use serde_json::Value;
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
    async fn send(&self, text: &str) -> Result<()>;
    /// Counts and the text after `user_text` (what the tracker reads).
    async fn read_state(&self, user_text: &str) -> Result<PageState>;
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
    /// Raw fragment by full id (shared fragments live under `_shared/`, family scripts under `<family>/`).
    pub fn page_raw(&self, id: &str) -> Result<Arc<String>> {
        Ok(self.ctx.pages.raw(id)?)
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

/// Download one attachment through the page's own session (page/_shared/download.js): locate it in the DOM,
/// fetch its blob in-page (cookies/blob: URLs included), click through the site's preview when there is no
/// direct URL, then pull the bytes back in base64 chunks and land them in a temp file. Shared by both
/// adapters; the caller has already opened the task. First same-named attachment wins (name-only API).
/// Close a preview dialog the download click may have opened (hark file preview, muse file
/// preview). Left open, the modal makes the background inert/aria-hidden and the next send's
/// composer focus fails (review #3). Only acts when a dialog is actually present, so a direct-URL
/// download that never opened one is untouched. Best-effort: never fails the download.
async fn close_preview_dialog(ctx: &AdapterContext) {
    let probe = ctx.browse.eval(&ctx.tab_id, r#"(() => {
      const d = document.querySelector('[role="dialog"], [aria-modal="true"]');
      if (!d) return 'none';
      const btn = [...d.querySelectorAll('button')].find((b) => /^(close|关闭|dismiss)$/i.test((b.getAttribute('aria-label') || b.textContent || '').trim()));
      if (btn) { btn.click(); return 'closed'; }
      return 'dialog';
    })()"#).await;
    if let Ok(v) = probe {
        if v.as_str() == Some("dialog") {
            let _ = ctx.browse.press(&ctx.tab_id, "body", "Escape").await;
        }
    }
}

pub async fn download_via_page(ctx: &AdapterContext, attachment_name: &str) -> Result<DownloadedFile> {
    let r = download_via_page_inner(ctx, attachment_name).await;
    // Success or failure: never leave the preview modal up for the next operation.
    close_preview_dialog(ctx).await;
    r
}

async fn download_via_page_inner(ctx: &AdapterContext, attachment_name: &str) -> Result<DownloadedFile> {
    async fn phase(ctx: &AdapterContext, name: &str, phase: &str, offset: usize) -> Result<Value> {
        let js = ctx.pages.render_with("_shared/download", &[("phase", phase.to_string()), ("name", name.to_string()), ("offset", offset.to_string())])?;
        let raw = ctx.browse.eval_long(&ctx.tab_id, &js).await?;
        Ok(raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw))
    }
    let direct = phase(ctx, attachment_name, "direct", 0).await?;
    if direct["error"].as_str() == Some("not-found") {
        bail!("附件「{attachment_name}」不在当前页面上（可能还没加载到该消息，滚动到它附近后重试）");
    }
    if direct["ok"].as_bool() != Some(true) {
        // No direct URL (or its fetch failed): click the card/button and harvest the preview/download.
        let clicked = phase(ctx, attachment_name, "click", 0).await?;
        if clicked["error"].as_str() == Some("not-found") {
            bail!("附件「{attachment_name}」不在当前页面上（可能还没加载到该消息，滚动到它附近后重试）");
        }
        let mut harvested = false;
        for _ in 0..14 {
            tokio::time::sleep(std::time::Duration::from_millis(700)).await;
            let h = phase(ctx, attachment_name, "harvest", 0).await?;
            if h["ok"].as_bool() == Some(true) { harvested = true; break; }
        }
        if !harvested { bail!("点了附件「{attachment_name}」但页面没有给出可下载的内容（预览里没有下载入口）"); }
    }
    // Pull the blob back in 256 KiB slices; cap the total so a runaway page blob cannot fill the disk.
    use base64::Engine;
    const MAX: usize = 64 * 1024 * 1024;
    let mut bytes: Vec<u8> = Vec::new();
    let (mut file_name, mut mime) = (attachment_name.to_string(), String::new());
    loop {
        let c = phase(ctx, attachment_name, "chunk", bytes.len()).await?;
        if let Some(e) = c["error"].as_str() { bail!("附件下载中断（{e}），重试一次"); }
        if let Some(n) = c["name"].as_str() { if !n.is_empty() { file_name = n.to_string(); } }
        if let Some(m) = c["mime"].as_str() { if !m.is_empty() { mime = m.to_string(); } }
        let b64 = c["b64"].as_str().unwrap_or("");
        let part = base64::engine::general_purpose::STANDARD.decode(b64).map_err(|e| anyhow::anyhow!("附件分片解码失败: {e}"))?;
        if part.is_empty() && c["done"].as_bool() != Some(true) { bail!("附件下载中断（空分片），重试一次"); }
        bytes.extend_from_slice(&part);
        if bytes.len() > MAX { bail!("附件「{attachment_name}」超过 64 MiB，拒绝下载"); }
        if c["done"].as_bool() == Some(true) { break; }
    }
    if mime.is_empty() || mime == "application/octet-stream" {
        if let Some(g) = mime_for_name(&file_name) { mime = g.to_string(); }
    }
    if mime.is_empty() { mime = "application/octet-stream".into(); }
    let file_name = safe_file_name(&file_name, &mime);
    let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
    let path = std::env::temp_dir().join(format!("ab-dl-{}-{stamp}-{file_name}", std::process::id()));
    std::fs::write(&path, &bytes)?;
    Ok(DownloadedFile { path, file_name, mime })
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
