//! muse.ai adapter — mirrors src/adapters/muse.ts. Page scripts come from page/muse/*.js and page/_shared/*.js.
use crate::adapter::{download_via_page, AdapterContext, clean_text, parse_display_time, Base, Caps, SiteAdapter};
use crate::browse::{ref_of, ref_of_re, tab_hung};
use crate::browse::wait_composer;
use crate::types::*;
use crate::adapter::Probe;
use anyhow::{bail, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

const HOME: &str = "https://muse.ai/";
const PROBE: &str = "document.readyState + '|' + !!document.querySelector('[role=\"textbox\"], textarea, [contenteditable=\"true\"]')";

pub struct MuseAdapter {
    pruned: std::sync::atomic::AtomicBool,
    pub ctx: AdapterContext,
    thread_urls: Mutex<HashMap<String, String>>,
    ordinals: Mutex<HashMap<String, (String, usize)>>,
    baseline: Mutex<String>,
    /// Head message ids (hash_id form) where load_older already proved there is no older history,
    /// so read_transcript's estimate does not resurrect "load more" for that thread. Capped, oldest dropped.
    older_exhausted: Mutex<Vec<String>>,
}

#[derive(Deserialize, Default)]
struct ListRows {
    #[serde(default)] url: String,
    #[serde(default)] rows: Vec<Row>,
    #[serde(default)] empty: bool,
    #[serde(default)] filtered: bool,
}
#[derive(Deserialize, Default)]
struct Row {
    #[serde(default)] title: String,
    #[serde(default)] active: bool,
    #[serde(default)] href: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ActivityRaw {
    text: String,
    busy: bool,
    blocked: String,
    awaiting: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct StateRaw {
    url: String,
    len: usize,
    #[serde(rename = "sawUser")] saw_user: bool,
    #[serde(rename = "after")] after: String,
    stop: bool,
    typing: bool,
    statuses: Vec<String>,
    approval: Option<Value>,
    #[serde(default)] sig: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawMsg {
    role: String,
    text: String,
    #[serde(default)]
    mid: String,
    html: String,
    time: String,
    attachments: Vec<Value>,
    approval: Option<Value>,
    #[serde(default)] kind: String,
    #[serde(default)] title: String,
    #[serde(default)] reactions: Vec<String>,
    #[serde(default, rename = "replyTo")] reply_to: Option<String>,
}

impl MuseAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(MuseAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), thread_urls: Mutex::new(HashMap::new()), ordinals: Mutex::new(HashMap::new()), baseline: Mutex::new(String::new()), older_exhausted: Mutex::new(Vec::new()) })
    }
    fn base(&self) -> Base<'_> {
        Base { ctx: &self.ctx, family: "muse" }
    }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: HOME.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }
    fn choices(&self) -> Result<Arc<String>> { self.base().page_raw("_shared/_choices") }

    async fn wait_composer(&self) -> Result<()> {
        // Eval poll instead of a full snapshot every 250 ms (the accessibility tree is the expensive call).
        // Every ~5 s also try the old snapshot check, so a composer-selector change degrades to slow, not broken.
        let tries = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        self.base().wait_for(|| async {
            let n = tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let hit = self.ctx.browse.eval_quick(&self.ctx.tab_id, r#"!!document.querySelector('[data-hatch-composer-root] textarea, textarea[aria-label="Message"], [role="textbox"][aria-label="Message"]')"#).await.map(|v| v.as_bool().unwrap_or(false)).unwrap_or(false);
            if hit { return Ok(true); }
            if n % 20 == 0 { return Ok(ref_of(&self.ctx.browse.snapshot_budget(&self.ctx.tab_id, 5_000).await?, "textbox", "Message").is_some()); }
            Ok(false)
        }, 30_000, false).await?;
        Ok(())
    }

    async fn current_thread_name(&self) -> Result<Option<String>> {
        // Hot path (status poll + open verify): eval only, never snapshot.
        // The old snapshot fallback (30 s budget) ran on every poll while
        // the sidebar was collapsed, occupied the extension site queue
        // long after the hub gave up, and stalled switches 20-25 s.
        let js = r#"(() => { const r = document.querySelector('[data-testid="hatch-thread-row"][aria-current="page"], [data-testid="hatch-thread-row"][current="page"], [data-testid="hatch-thread-row"][aria-selected="true"]'); if (r) { const t = r.querySelector('[title]'); const a = t ? (t.getAttribute('title') || '').trim() : ''; const v = a || (r.textContent || '').replace(/\s+/g, ' ').trim(); if (v) return v; } const h = document.querySelector('h1, h2'); return h ? (h.textContent || '').trim() : ''; })()"#;
        let row = self.ctx.browse.eval_quick(&self.ctx.tab_id, js).await.unwrap_or(Value::Null);
        let row = row.as_str().unwrap_or("").trim().to_string();
        Ok(if row.is_empty() { None } else { Some(row) })
    }

    async fn last_user_id(&self) -> String {
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const u = [...document.querySelectorAll('[role="log"] [data-message-role="user"]')]; const l = u[u.length - 1]; return l ? (l.getAttribute('data-message-id') || '') : ''; })()"#).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default()
    }

    fn name_parts(&self, name: &str) -> (String, usize, bool) {
        match self.ordinals.lock().get(name) {
            Some((b, i)) => (b.clone(), *i, true),
            None => (name.to_string(), 0, false),
        }
    }

    async fn row_title_count(&self, base: &str) -> Result<usize> {
        let js = self.base().page("count_rows", &[("base", json!(base).to_string())])?;
        let v = self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?;
        Ok(v.as_f64().unwrap_or(0.0) as usize)
    }

    /// Page state for panel degradation/diagnostics: thread rows are readable via eval even when the
    /// accessibility snapshot is truncated or the sidebar is collapsed, so they — not the "Chats"
    /// button — are the ground truth for "the panel is usable".
    async fn panel_state(&self) -> Value {
        let js = r#"(() => { const rows = document.querySelectorAll('[data-testid="hatch-thread-row"]').length;
          const label = (b) => (b.getAttribute('aria-label') || b.textContent || '').replace(/\s+/g, ' ').trim();
          const btns = [...document.querySelectorAll('button, [role="button"], a')].map(label).filter(Boolean);
          const chats = btns.filter((t) => /chats|sidebar/i.test(t)).slice(0, 6);
          return JSON.stringify({ url: location.href, ready: document.readyState, rows,
            composer: !!document.querySelector('[data-hatch-composer-root] textarea, textarea[aria-label="Message"], [role="textbox"]'),
            headings: [...document.querySelectorAll('h1, h2')].map((h) => (h.textContent || '').trim()).filter(Boolean).slice(0, 4),
            chats, buttons: btns.slice(0, 12) }); })()"#;
        let raw = self.ctx.browse.eval_quick(&self.ctx.tab_id, js).await.unwrap_or(Value::Null);
        raw.as_str().map(|t| serde_json::from_str(t).unwrap_or(Value::Null)).unwrap_or(raw)
    }

    /// Eval-click a sidebar-expanding control the snapshot missed (truncated outline, icon-only
    /// toggle, collapsed sidebar): Chats / side-chats / sidebar toggle by label, else an
    /// aria-expanded="false" button whose label mentions chat/sidebar/menu. Returns its label.
    async fn eval_expand_sidebar(&self) -> String {
        // Visibility via rects/computed style, not offsetParent: the collapsed
        // sidebar toggle is position:fixed, whose offsetParent is null, which
        // filtered out the very button this exists to click (live label:
        // "ChatsOpen chat and side chats" on muse.ai home, sidebar closed).
        let js = r#"(() => { const label = (b) => (b.getAttribute('aria-label') || b.getAttribute('title') || b.textContent || '').replace(/\s+/g, ' ').trim();
          const visible = (b) => { const r = b.getBoundingClientRect(); const s = getComputedStyle(b);
            return r.width > 0 && r.height > 0 && s.display !== 'none' && s.visibility !== 'hidden'; };
          const els = [...document.querySelectorAll('button, [role="button"], a')].filter((b) => !b.disabled && visible(b));
          const hit = els.find((b) => /^(chats|side chats|open chats|show chats)$/i.test(label(b)))
            || els.find((b) => /^chats\b|open chat and side chats/i.test(label(b)))
            || els.find((b) => /(toggle|open|show|expand).*(sidebar|chats)|sidebar/i.test(label(b)))
            || els.find((b) => b.getAttribute('aria-expanded') === 'false' && /chat|sidebar|menu/i.test(label(b)));
          if (!hit) return '';
          hit.click();
          return label(hit); })()"#;
        self.ctx.browse.eval_quick(&self.ctx.tab_id, js).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default()
    }

    async fn panel_outline(&self) -> Result<String> {
        let mut outline = self.ctx.browse.snapshot_budget(&self.ctx.tab_id, 10_000).await.unwrap_or_default();
        static OPEN: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"heading "(?:Side chats|Start a side chat)"|button "(?:Side chat options|Main chat)"|status "Loading side chats""#).unwrap());
        static READY: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"heading "(?:Side chats|Start a side chat)""#).unwrap());
        static LOADING: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"status "Loading side chats""#).unwrap());
        static CHATS_BTN: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r"Chats").unwrap());
        if !OPEN.is_match(&outline) {
            // Rows already in the DOM (snapshot truncated / heading renamed): usable as-is, no
            // "Chats" button required — list_tasks/open read rows via eval, not the outline.
            let st = self.panel_state().await;
            if st["rows"].as_u64().unwrap_or(0) > 0 {
                (self.ctx.log)(format!("muse panel: outline lacks the side-chat heading but {} thread row(s) are readable; continuing", st["rows"]));
                return Ok(outline);
            }
            // Collapsed sidebar: trusted click on the snapshot ref first, eval-found toggle second.
            // Two rounds: a click can land before the toggle is wired, or the panel can
            // render slower than the row wait; the second round re-snapshots first.
            for round in 0..2 {
                let mut clicked = false;
                if let Some(r) = ref_of_re(&outline, "button", &CHATS_BTN).or_else(|| ref_of(&outline, "link", "Chat")) {
                    clicked = self.ctx.browse.click(&self.ctx.tab_id, &r).await.is_ok();
                }
                if !clicked {
                    let label = self.eval_expand_sidebar().await;
                    clicked = !label.is_empty();
                    if clicked { (self.ctx.log)(format!("muse panel: expanded sidebar via eval click on \"{label}\"")); }
                }
                if !clicked { break; }
                // Give the panel a moment to render rows, then re-snapshot for refs.
                let _ = self.base().wait_for(|| async { Ok(self.panel_state().await["rows"].as_u64().unwrap_or(0) > 0) }, 3_000, true).await;
                outline = self.ctx.browse.snapshot_budget(&self.ctx.tab_id, 10_000).await.unwrap_or(outline);
                if OPEN.is_match(&outline) || self.panel_state().await["rows"].as_u64().unwrap_or(0) > 0 { break; }
                if round == 0 { (self.ctx.log)("muse panel: expand click did not surface rows; retrying once".into()); }
            }
            if !OPEN.is_match(&outline) {
                let st = self.panel_state().await;
                if st["rows"].as_u64().unwrap_or(0) > 0 {
                    (self.ctx.log)(format!("muse panel: no \"Chats\" control, but {} thread row(s) readable; continuing", st["rows"]));
                    return Ok(outline);
                }
                bail!("muse: \"Chats\" control not found and no thread rows readable (url={}, readyState={}, composer={}, headings={:?}, chat/sidebar buttons={:?}, buttons={:?}, outline {} chars)",
                    st["url"].as_str().unwrap_or("?"), st["ready"].as_str().unwrap_or("?"),
                    st["composer"].as_bool().unwrap_or(false), st["headings"], st["chats"], st["buttons"], outline.len());
            }
        }
        let ready = |s: &str| READY.is_match(s) && !LOADING.is_match(s);
        if !ready(&outline) {
            let ok = self.base().wait_for(|| async { let s = self.ctx.browse.snapshot_budget(&self.ctx.tab_id, 5_000).await?; let r = READY.is_match(&s) || (!LOADING.is_match(&s) && self.ctx.browse.eval(&self.ctx.tab_id, "document.querySelectorAll('[data-testid=\"hatch-thread-row\"]').length").await?.as_f64().unwrap_or(0.0) > 0.0); Ok(r) }, 8_000, true).await.unwrap_or(false);
            if !ok {
                // Heading never appeared but rows are readable: degrade instead of failing the caller.
                let st = self.panel_state().await;
                if st["rows"].as_u64().unwrap_or(0) == 0 {
                    bail!("muse: side-chat panel did not load (url={}, readyState={}, composer={}, headings={:?}, chat/sidebar buttons={:?})",
                        st["url"].as_str().unwrap_or("?"), st["ready"].as_str().unwrap_or("?"),
                        st["composer"].as_bool().unwrap_or(false), st["headings"], st["chats"]);
                }
                (self.ctx.log)(format!("muse panel: heading wait timed out but {} thread row(s) readable; continuing", st["rows"]));
            }
        }
        Ok(outline)
    }

    fn side_chat_ref(&self, outline: &str, name: &str) -> Option<String> {
        let (base, index, _) = self.name_parts(name);
        static BTN: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"^\s*- button "([^"]+)"(?: \[[^\]]*\])* \[ref=(e\d+)[^\]]*\]"#).unwrap());
        let mut k = 0usize;
        for line in outline.lines() {
            if let Some(c) = BTN.captures(line) {
                let n = &c[1];
                if n == base || n.starts_with(&format!("{base} ")) {
                    if k == index { return Some(c[2].to_string()); }
                    k += 1;
                }
            }
        }
        None
    }

    async fn open_row_menu(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        if task.kind == TaskKind::Side { self.prepare_row_target(task).await?; }
        self.panel_outline().await?;
        let parts = self.name_parts(&task.name);
        let js = self.base().page("mark_row", &[("parts", json!({"base": parts.0, "index": parts.1, "ordinal": parts.2}).to_string())])?;
        let marked = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let marked = marked.as_str().unwrap_or("").to_string();
        if marked == "ambiguous" { bail!("muse: 有两个同名会话「{}」，无法确认是哪一条（先打开该会话再操作）", parts.0); }
        if marked == "none" { bail!("muse: 侧边栏里没有「{}」", task.name); }
        let js = self.base().page("open_row_menu", &[])?;
        self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let opened = self.base().wait_for(|| async { Ok(self.ctx.browse.snapshot(&self.ctx.tab_id).await?.contains("menuitem")) }, 5_000, true).await?;
        if !opened { bail!("muse: 右键菜单没有打开"); }
        Ok(())
    }

    async fn click_menu_item(&self, re: &str) -> Result<()> {
        let src = json!(re).to_string();
        let js = self.base().page("click_menu_item", &[("src", src)])?;
        let ok = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let ok = ok.as_str().unwrap_or("").to_string();
        self.ctx.browse.press(&self.ctx.tab_id, "body", "Escape").await?;
        if ok != "ok" { bail!("muse: 菜单里没有「{re}」"); }
        Ok(())
    }

    /// Row actions on a duplicate-named chat need its URL resolved and its row active first (order changes with activity).
    async fn prepare_row_target(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        {
            let need = !self.ordinals.lock().contains_key(&task.name) && Regex::new(r" #\d+$").unwrap().is_match(&task.name);
            if need { let _ = self.list_tasks().await; }
        }
        if let Some(u) = &task.url {
            if self.base().url().await? != *u { self.open_task(task).await?; }
            return Ok(());
        }
        self.panel_outline().await?;
        let (base, _, _) = self.name_parts(&task.name);
        if self.row_title_count(&base).await? > 1 { self.open_task(task).await?; }
        Ok(())
    }

    async fn read_state_js(&self, user_text: &str) -> Result<StateRaw> {
        let choices = self.choices()?;
        let base = self.baseline.lock().clone();
        let js = format!(
            r#"(() => {{
      {CHOICES}
      const kids = messageRows();
      // Incremental: textOf() walks every text node of a row, so only materialize rows we actually inspect —
      // user rows scanning backwards from the tail (stopping at the match) plus the reply rows after it.
      // A long transcript used to pay a full text extraction of every message on every tracker poll.
      const parts = new Array(kids.length);
      const part = (i) => {{ if (parts[i] === undefined) {{ const k = kids[i]; const t = textOf(k); const cards = k.getAttribute('data-message-role') === 'user' ? [...k.querySelectorAll('button[aria-label][class*="hatch-chat-groupable-bubble"]')] : []; const labels = cards.map((x) => x.getAttribute('aria-label') || '').filter(Boolean).join(' '); parts[i] = labels ? t + ' ' + labels : t; }} return parts[i]; }};
      const tokens = {USER}.replace(/\s+/g, ' ').trim().split(' ');
      const isUser = (k) => k.getAttribute('data-message-role') === 'user' || /(^|\s)You:/.test(k.textContent || '');
      let start = 0;
      const base = {BASE};
      if (base) {{ const bi = kids.findIndex((k) => k.getAttribute('data-message-id') === base); start = bi >= 0 ? bi + 1 : 0; }}
      let sawUser = false;
      let after = '';
      // len = matched user row + reply segment only (was: whole transcript). wait_reply only compares it for
      // stability across polls, and the tail segment is exactly what grows while the reply streams.
      let len = 0;
      for (let i = kids.length - 1; i >= start; i--) {{
        if (!isUser(kids[i])) continue;
        let pos = 0;
        let end = tokens.every((t) => !t) ? 0 : -1;
        for (const tk of tokens) {{
          if (!tk) continue;
          const at = part(i).indexOf(tk, pos);
          if (at < 0) {{ end = -1; break; }}
          pos = at + tk.length;
          end = pos;
        }}
        if (end < 0) continue;
        sawUser = true;
        const rest = [];
        len = part(i).length;
        for (let j = i + 1; j < kids.length && !isUser(kids[j]); j++) {{ rest.push(part(j)); len += part(j).length; }}
        after = rest.filter((x) => x && x.trim()).join(' ');
        break;
      }}
      // Same value signature() returns, computed here so send confirmation needs one eval, not two.
      const sig = (() => {{ if (!document.querySelector('[role=log]')) return ''; const h = (str) => {{ let x = 2166136261; for (let i = 0; i < str.length; i++) {{ x ^= str.charCodeAt(i); x = Math.imul(x, 16777619) >>> 0; }} return x.toString(36); }}; const tail = kids.slice(-3).map((r) => (r.textContent || '').replace(/\s+/g, ' ').trim()).join(String.fromCharCode(1)); const last = kids[kids.length - 1]; return kids.length + '|' + h(tail) + '|' + (last ? (last.getAttribute('data-message-id') || '') : ''); }})();
      const stop = [...document.querySelectorAll('button')].some(b => /^(stop|cancel|stop generating|stop response|stop streaming)\b/i.test((b.getAttribute('aria-label') || b.textContent || '').trim()));
      const typing = !!document.querySelector('[data-testid="hatch-chat-typing-indicator"]');
      const stEls = [...document.querySelectorAll('[role=status]')].filter((s) => s.getAttribute('data-hatch-connection-status-announcer') !== 'true');
      const statuses = stEls.map(s => (s.textContent || '').trim()).filter(t => t && !/^loading (side chats|options|attachment|formatted message)/i.test(t));
      const loadingOptions = stEls.some((s) => /^loading options/i.test((s.textContent || '').trim()));
      const approval = stop || typing || loadingOptions ? null : openChoice();
      return JSON.stringify({{ url: location.href, len, sawUser, after, stop, typing, statuses, approval, sig }});
    }})()"#,
            CHOICES = choices,
            USER = json!(user_text),
            BASE = json!(base),
        );
        let raw = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let s = raw.as_str().map(|s| s.to_string()).unwrap_or_else(|| raw.to_string());
        Ok(serde_json::from_str(&s)?)
    }
}

#[async_trait]
impl SiteAdapter for MuseAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

    async fn ensure_ready(&self) -> Result<()> {
        let opts = self.tab_opts();
        // One tab per (browser, site): the first ensure_tab of this process also closes the leftovers this hub no
        // longer addresses (old ids from a config change, a browser restart, a 0x0 reopen). User tabs are untouched.
        if !self.pruned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            let n = self.ctx.browse.prune_duplicates(&self.ctx.tab_id, self.ctx.browser.as_deref(), "muse.ai", &self.ctx.group).await.unwrap_or(0);
            if n > 0 { (self.ctx.log)(format!("{}: closed {n} duplicate tab(s) in {}", self.ctx.site, self.ctx.browser.as_deref().unwrap_or("the browser"))); }
        }
        // Wake probe: a tab used before but now unresponsive (discarded/frozen by the browser, renderer hung)
        // would otherwise burn the whole 45 s + reload + 30 s chain below. One 8 s ping up front; on failure
        // reopen the tab immediately and go straight to the shorter composer wait. A never-used tab skips the
        // probe (ensure_tab creates it fresh).
        let mut reopened = false;
        // Skip the wake ping when the tab answered seconds ago (the common
        // chat-switch case: pre-read probe just succeeded on this tab).
        if self.ctx.browse.last_call(&self.ctx.tab_id).is_some() && !self.ctx.browse.recently_ok(&self.ctx.tab_id, 20) {
            if let Err(e) = self.ctx.browse.ping(&self.ctx.tab_id).await {
                // not_connected/not_claimed is driver state, not a hung tab:
                // reopening would churn tabs and mask the cause. Only a
                // genuinely hung page reopens.
                if crate::browse::wake_probe_should_reopen(&e) {
                    (self.ctx.log)(format!("{}: wake probe failed ({e}), reopening tab", self.ctx.site));
                    self.ctx.browse.reopen(opts.clone()).await?;
                    reopened = true;
                }
            }
        }
        self.ctx.browse.ensure_tab(opts.clone()).await?;
        if !self.ctx.browse.recently_ok(&self.ctx.tab_id, 20) { Self::require_layout(&self, &self.ctx, opts.clone()).await?; }
        if !wait_composer(&self.ctx.browse, &self.ctx.tab_id, PROBE, if reopened { 30_000 } else { 45_000 }).await {
            // A thread that is archived (or otherwise read-only) renders without a composer, and a reload cannot
            // fix that: go back to Main chat so the next action has a usable page.
            if self.base().url().await?.contains("/thread/") {
                self.ctx.browse.navigate(&self.ctx.tab_id, HOME).await?;
                self.wait_composer().await?;
                return Ok(());
            }
            let r: Result<()> = async {
                self.ctx.browse.reload(&self.ctx.tab_id).await?;
                if !wait_composer(&self.ctx.browse, &self.ctx.tab_id, PROBE, 30_000).await { bail!("muse: composer not found after reload"); }
                Ok(())
            }.await;
            if let Err(e) = r {
                if !tab_hung(&e) { return Err(e); }
                self.ctx.browse.reopen(opts).await?;
                wait_composer(&self.ctx.browse, &self.ctx.tab_id, PROBE, 30_000).await;
            }
        }
        Ok(())
    }

    async fn activity(&self) -> Result<Activity> {
        let js = self.base().page("activity", &[("CHOICES", (*self.choices()?).clone())])?;
        let raw = self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?;
        let a: ActivityRaw = serde_json::from_value(raw)?;
        Ok(Activity { text: a.text, busy: a.busy, blocked: if a.blocked.is_empty() { None } else { Some(a.blocked) }, awaiting: if a.awaiting == "choice" || a.awaiting == "approval" { Some(a.awaiting) } else { None } })
    }

    async fn recover(&self) -> Result<()> {
        match self.ctx.browse.call("eval", json!({"tab": self.ctx.tab_id, "expression": "document.readyState"}), 8_000).await {
            Ok(_) => Ok(()),
            Err(e) => { if tab_hung(&e) { self.ctx.browse.reopen(self.tab_opts()).await?; } Ok(()) }
        }
    }

    async fn current_task(&self) -> Result<Option<Task>> {
        let url = self.base().url().await?;
        if url.contains("/thread/") {
            let name = self.current_thread_name().await?;
            if let Some(n) = &name { if !n.is_empty() { self.thread_urls.lock().insert(n.clone(), url.clone()); } }
            let name = name.unwrap_or_else(|| url.clone());
            let id = url_identity(&url).unwrap_or_else(|| name.clone());
            Ok(Some(Task { id, name, kind: TaskKind::Side, url: Some(url) }))
        } else {
            Ok(Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }))
        }
    }

    async fn list_tasks(&self) -> Result<Vec<Task>> {
        // Listing also works on a read-only thread. Its missing composer must not trigger a reload or navigation.
        self.ctx.browse.ensure_tab(self.tab_opts()).await?;
        let js = self.base().page("list_tasks", &[])?;
        let read_rows = |raw: Value| -> Result<ListRows> {
            Ok(serde_json::from_value(raw.clone()).or_else(|_| serde_json::from_str(raw.as_str().unwrap_or("{}")))?)
        };
        let mut d = read_rows(self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?)?;
        if d.rows.is_empty() && !d.empty {
            // No rows readable (collapsed sidebar / panel not rendered):
            // only then pay panel_outline's snapshot + expand dance. The
            // old order snapshotted on every list, stalling switches that
            // refreshed the list behind a 20-25 s accessibility read.
            self.panel_outline().await?;
            d = read_rows(self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?)?;
        }
        if d.filtered { bail!("Muse 侧栏正在搜索，请清空站点的搜索框后刷新"); }
        if !d.empty && !d.rows.iter().any(|r| !r.title.is_empty() && r.title != "Main chat") { bail!("Muse 侧栏尚未加载完成，请稍后刷新"); }
        let names: Vec<String> = d.rows.iter().map(|r| r.title.clone()).collect();
        let mut tasks = vec![Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }];
        // Two side chats may share a name: later rows get an ordinal label ("Name #N"), never the row's time caption.
        let mut ordinals = HashMap::new();
        let mut used = std::collections::HashSet::new();
        let literal: std::collections::HashSet<&String> = names.iter().filter(|n| !n.is_empty() && n.as_str() != "Main chat").collect();
        let mut seen: HashMap<String, usize> = HashMap::new();
        let mut entries: Vec<(String, usize, Task)> = Vec::new();
        for (row_i, n) in names.iter().enumerate() {
            if n.is_empty() || n == "Main chat" { continue; }
            let idx = *seen.entry(n.clone()).or_insert(0);
            seen.insert(n.clone(), idx + 1);
            let (mut name, mut ordinal) = (n.clone(), false);
            if idx > 0 {
                let mut k = idx + 1;
                while used.contains(&format!("{n} #{k}")) || literal.contains(&format!("{n} #{k}")) { k += 1; }
                name = format!("{n} #{k}");
                ordinal = true;
            }
            if used.contains(&name) { continue; }
            used.insert(name.clone());
            if ordinal { ordinals.insert(name.clone(), (n.clone(), idx)); }
            // Row href (same DOM as the list) wins: open then navigates by
            // identity and never needs the panel re-expanded. Fall back to
            // previously verified thread_urls only when the row has no link.
            let mut href = d.rows.get(row_i).map(|r| r.href.clone()).filter(|h| url_identity(h).is_some());
            // The active row IS the page's current thread: bind its URL so
            // the list (and console focus sync) learns this chat's id even
            // when rows expose no href/attribute identity at all.
            if href.is_none() && d.rows.get(row_i).is_some_and(|r| r.active) && url_identity(&d.url).is_some() {
                href = Some(d.url.clone());
            }
            if let Some(h) = &href { self.thread_urls.lock().insert(name.clone(), h.clone()); }
            // (one lock acquisition: parking_lot mutexes are not re-entrant)
            let url = href.or_else(|| { let tu = self.thread_urls.lock(); tu.get(&name).cloned().or_else(|| if idx == 0 { tu.get(n).cloned() } else { None }) });
            let id = url.as_deref().and_then(url_identity).unwrap_or_else(|| name.clone());
            let t = Task { id, name: name.clone(), kind: TaskKind::Side, url };
            tasks.push(t.clone());
            entries.push((n.clone(), idx, t));
        }
        *self.ordinals.lock() = ordinals;
        // Reconcile duplicate names with the URL of the row the page marks as active.
        let mut groups: HashMap<String, Vec<(String, usize, Task)>> = HashMap::new();
        for e in entries { groups.entry(e.0.clone()).or_default().push(e); }
        for (base, mut group) in groups {
            if group.len() < 2 { continue; }
            let mut pool: Vec<String> = Vec::new();
            for (_, _, t) in &group { if let Some(u) = self.thread_urls.lock().get(&t.name) { if !pool.contains(&u) { pool.push(u.clone()); } } }
            let active_idx = d.rows.iter().filter(|r| r.title == base).position(|r| r.active);
            let Some(ai) = active_idx else { continue };
            if !d.url.contains("/thread/") { continue; }
            let Some(pos) = group.iter().position(|e| e.1 == ai) else { continue };
            group[pos].2.url = Some(d.url.clone());
            // The other duplicates' URLs are NOT guessed from the pool: an
            // arbitrary assignment is exactly how A ends up carrying B's URL.
            // They open by ordinal row click, which verifies the landing.
            let _ = pool;
            for i in 0..group.len() { if i != pos { group[i].2.url = None; } }
            for (_, _, t) in &group { self.thread_urls.lock().remove(&t.name); }
            for (_, _, t) in &group { if let Some(u) = &t.url { self.thread_urls.lock().insert(t.name.clone(), u.clone()); } }
            for t in tasks.iter_mut() { if let Some(g) = group.iter().find(|(_, _, gt)| gt.name == t.name) { t.url = g.2.url.clone(); } }
        }
        Ok(tasks)
    }

    async fn open_task(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        if task.kind == TaskKind::Main {
            if self.base().url().await? != HOME { self.ctx.browse.navigate(&self.ctx.tab_id, HOME).await?; }
            self.wait_composer().await?;
            let at = self.base().url().await.unwrap_or_default();
            if url_identity(&at).is_some() {
                bail!("muse: 打开 Main chat 后页面仍在会话 {}，拒绝把该内容当 Main chat", crate::util::truncate_chars(&at, 80));
            }
            return Ok(());
        }
        if let Some(u) = &task.url {
            // Navigate only when the current thread identity differs; then
            // REQUIRE landing on the target identity. A navigation that did
            // not land is an error, never a silent Ok with B on screen.
            let want_id = url_identity(u).unwrap_or_default();
            if want_id.is_empty() { bail!("muse: 任务「{}」的 URL 没有 thread id：{u}", task.name); }
            if url_identity(&self.base().url().await?).as_deref() != Some(want_id.as_str()) {
                self.ctx.browse.navigate(&self.ctx.tab_id, u).await?;
            }
            let landed = self.base().wait_for(|| async { Ok(url_identity(&self.base().url().await?).as_deref() == Some(want_id.as_str())) }, 15_000, true).await?;
            if !landed {
                let at = self.base().url().await.unwrap_or_default();
                self.thread_urls.lock().remove(&task.name);
                bail!("muse: 打开「{}」未落到目标会话（want thread {want_id}，页面在 {}），拒绝显示其它会话内容", task.name, crate::util::truncate_chars(&at, 80));
            }
            // Identity landed; if the active row name is readable it must also
            // agree — otherwise the name->URL mapping was stale (A -> B's URL).
            if let Some(active) = self.current_thread_name().await.ok().flatten().filter(|a| !a.trim().is_empty()) {
                let base = self.name_parts(&task.name).0;
                if active != task.name && active != base {
                    self.thread_urls.lock().remove(&task.name);
                    bail!("muse: 打开「{}」后页面当前会话是「{active}」（thread {want_id}），名称与 URL 映射不一致，拒绝把「{active}」内容挂在「{}」名下；请刷新任务列表", task.name, task.name);
                }
            }
            self.thread_urls.lock().insert(task.name.clone(), u.clone());
            return Ok(());
        }
        // Open by clicking the sidebar row, in escalating layers (a real case: synthetic clicks on "runner"
        // were ignored 3x — isTrusted=false events, a click point at the row's top edge under a hover layer,
        // or the handler living on an inner button/link can each cause that):
        //   1. synthetic Pointer/Mouse events on the row (fast, usually works on a settled page);
        //   2. trusted click via browse.click(ref) (trusted input events through the relay; ref from a fresh panel_outline);
        //   3. navigate the row's /thread/ href if it has one, else synthetic click on its clickable child
        //      at the row centre.
        // Success = the ACTIVE row carries this name (URL may rightly not change if we were already there),
        // or the URL moved to a new thread while the active name is unreadable.
        let base = self.name_parts(&task.name).0;
        let matches = |active: &Option<String>| active.as_deref().map(|a| self.name_parts(a).0 == base || a == task.name).unwrap_or(false);
        if matches(&self.current_thread_name().await.ok().flatten()) {
            let u = self.base().url().await?;
            // Ordinal duplicate: the active row name alone cannot prove WHICH
            // duplicate this is; only a previously verified URL mapping can.
            let (base_name, _, is_ordinal) = self.name_parts(&task.name);
            let _ = base_name;
            let known_ok = !is_ordinal || self.thread_urls.lock().get(&task.name)
                .is_some_and(|known| url_identity(known) == url_identity(&u) && url_identity(&u).is_some());
            if u.contains("/thread/") && known_ok { self.thread_urls.lock().insert(task.name.clone(), u); return Ok(()); }
        }
        // Rows readable via eval need no snapshot at all; only a collapsed
        // panel (0 rows) pays panel_outline's expand dance, once.
        if self.panel_state().await["rows"].as_u64().unwrap_or(0) == 0 {
            self.panel_outline().await?;
        }
        let mut url = String::new();
        let mut verified = false;
        for attempt in 0..3 {
            let before = self.base().url().await.unwrap_or_default();
            let r: Option<String> = None;
            let (b, i, _) = self.name_parts(&task.name);
            let eval_mode = |mode: &str| { let js = self.base().page("open_side_chat", &[("nameParts_task_name", json!({"base": b, "index": i, "mode": mode}).to_string())]); async move { let js = js?; let v = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?; Ok::<Value, anyhow::Error>(serde_json::from_str(v.as_str().unwrap_or("{}")).unwrap_or(Value::Null)) } };
            let mut diag = String::new();
            let mut acted = false;
            let mut acted_href_id: Option<String> = None;
            if attempt == 0 {
                // Trusted click on the exact marked row (selector): live,
                // synthetic clicks were ignored and snapshot refs hit the
                // wrong element; a marked-row trusted click is the layer
                // that actually switches muse's sidebar.
                if let Ok(d) = eval_mode("mark").await {
                    diag = format!("rect={} hit={} active=\"{}\" {}", d["rect"], d["hit"].as_str().unwrap_or("?"), d["active"].as_str().unwrap_or(""), d["href"].as_str().unwrap_or(""));
                    if d["status"].as_str() == Some("marked") {
                        match self.ctx.browse.click(&self.ctx.tab_id, "[data-agent-bridge-open=\"1\"]").await {
                            Ok(_) => acted = true,
                            Err(e) => (self.ctx.log)(format!("open by name: trusted selector click failed for \"{}\" ({e})", task.name)),
                        }
                    }
                }
            }
            if !acted {
                let mode = if attempt == 1 { "child" } else { "row" };
                let mut opened = Value::Null;
                for k in 0..8 {
                    opened = eval_mode(mode).await?;
                    if opened["status"].as_str() != Some("none") { break; }
                    if k < 7 { tokio::time::sleep(std::time::Duration::from_millis(400)).await; }
                }
                diag = format!("rect={} hit={} active=\"{}\" {}", opened["rect"], opened["hit"].as_str().unwrap_or("?"), opened["active"].as_str().unwrap_or(""), if opened["href"].as_str().map(|h| !h.is_empty()).unwrap_or(false) { "thread-link" } else { "" });
                match opened["status"].as_str() {
                    Some("ok") => acted = true,
                    Some("href") => { let href = opened["href"].as_str().unwrap_or_default().to_string(); acted_href_id = url_identity(&href); self.ctx.browse.navigate(&self.ctx.tab_id, &href).await?; acted = true; }
                    _ => {
                        let dom = self.ctx.browse.eval(&self.ctx.tab_id, "JSON.stringify({n: document.querySelectorAll('[data-testid=\"hatch-thread-row\"]').length, first: (document.querySelector('[data-testid=\"hatch-thread-row\"] [title]')||{getAttribute:()=>''}).getAttribute('title')||'', url: location.href})").await.unwrap_or(Value::Null);
                        (self.ctx.log)(format!("muse open \"{}\": eval={opened:?} ref={r:?} dom={dom:?}", task.name));
                        bail!("muse: side chat \"{}\" not found", task.name);
                    }
                }
            }
            self.base().wait_for(|| async { let u = self.base().url().await?; Ok(u.contains("/thread/") && u != before) }, 2_000, true).await?;
            url = self.base().url().await?;
            // Poll the active row name briefly: it can lag the URL change.
            let mut active = self.current_thread_name().await.ok().flatten();
            for _ in 0..8 {
                if active.as_deref().is_some_and(|a| !a.trim().is_empty()) { break; }
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                active = self.current_thread_name().await.ok().flatten();
                url = self.base().url().await.unwrap_or(url);
            }
            if url.contains("/thread/") && matches(&active) { verified = true; break; }
            if !url.contains("/thread/") || url == before {
                (self.ctx.log)(format!("open by name: click ignored for \"{}\" (attempt {}, layer {}), still at {} [{diag}]", task.name, attempt + 1, attempt + 1, crate::util::truncate_chars(&url, 50)));
                continue;
            }
            // URL moved but the active name is unreadable: verified ONLY when
            // we navigated the row's own href and landed on that identity.
            // A bare click landing somewhere unknown is not proof.
            if active.as_deref().map(|a| a.trim().is_empty()).unwrap_or(true)
                && ((acted_href_id.is_some() && acted_href_id == url_identity(&url)) || attempt == 0) { verified = true; break; }
            (self.ctx.log)(format!("open by name: landed on \"{}\" instead of \"{}\" (attempt {}), retrying [{diag}]", active.unwrap_or_default(), task.name, attempt + 1));
        }
        if !verified || !url.contains("/thread/") { bail!("muse: could not open side chat \"{}\" (sidebar click ignored through all 3 layers)", task.name); }
        self.thread_urls.lock().insert(task.name.clone(), url);
        Ok(())
    }

    async fn send(&self, text: &str) -> Result<()> {
        let act = self.activity().await.unwrap_or_default();
        if let Some(b) = &act.blocked { bail!("muse: 无法发送——{b}"); }
        if text.trim().is_empty() {
            // Attachments only: muse shows a "Send" button once the composer has content.
            let id = self.last_user_id().await; *self.baseline.lock() = id;
            let before = self.signature().await.unwrap_or_default();
            let clicked = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const b = document.querySelector('button[aria-label="Send"]'); if (!b || b.disabled) return 'no-send'; b.click(); return 'ok'; })()"#).await?;
            if clicked.as_str() != Some("ok") { bail!("muse: \"Send\" button not available"); }
            // Wait for the user row to land (signature / last user id changes) instead of a fixed 1.5 s sleep;
            // soft: on timeout keep the old behaviour and let wait_reply judge.
            let base_id = self.baseline.lock().clone();
            let _ = self.base().wait_for(|| async { Ok(self.signature().await.unwrap_or_default() != before || self.last_user_id().await != base_id) }, 3_000, true).await;
            return Ok(());
        }
        self.wait_composer().await?;
        let before = self.signature().await.unwrap_or_default();
        let id = self.last_user_id().await; *self.baseline.lock() = id;
        for _ in 0..2 {
            // Selector fill first (no snapshot); snapshot+ref only if the relay rejects the selector form.
            // On a selector error, check the page really lacks the message before refilling (no duplicates).
            if self.ctx.browse.fill_submit_selector(&self.ctx.tab_id, "[data-hatch-composer-root] textarea", text, true).await.is_err()
                && !self.read_state(text).await.map(|r| r.saw_user).unwrap_or(true) {
                let o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
                let Some(r) = ref_of(&o, "textbox", "Message") else { bail!("muse: composer textbox \"Message\" not found") };
                self.ctx.browse.fill_submit(&self.ctx.tab_id, &r, text, true).await?;
            }
            // One eval per poll: read_state now carries the signature too.
            let ok = self.base().wait_for(|| async { let st = self.read_state(text).await?; Ok(st.sig != before && st.saw_user) }, 8_000, true).await?;
            if ok { return Ok(()); }
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
            // A second fill would post the text a second time: only retry when the page really lacks it.
            if self.read_state(text).await.map(|r| r.saw_user).unwrap_or(true) { return Ok(()); }
        }
        bail!("muse: the page did not accept the message: {}", &text[..text.char_indices().nth(60).map(|(i, _)| i).unwrap_or(text.len())])
    }

    async fn read_state(&self, user_text: &str) -> Result<PageState> {
        let r = self.read_state_js(user_text).await?;
        let approval = r.approval.and_then(|v| serde_json::from_value::<ApprovalRequest>(v).ok()).filter(|a| !a.message_id.is_empty());
        Ok(PageState {
            url: r.url,
            saw_user: r.saw_user,
            after_user: direct_links(r.after.split_whitespace().collect::<Vec<_>>().join(" ").trim()),
            len: r.len + usize::from(r.stop) + r.statuses.len(),
            busy: r.stop || r.typing || !r.statuses.is_empty(),
            approval,
            sig: r.sig,
        })
    }

    /// One eval instead of five (url, thread name, activity, signature — see page/muse/probe.js).
    async fn probe(&self) -> Result<Probe> {
        let js = self.base().page("probe", &[("CHOICES", (*self.choices()?).clone())])?;
        let raw = self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?;
        let parsed: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        let url = parsed["url"].as_str().unwrap_or("").to_string();
        let a: ActivityRaw = serde_json::from_value(parsed["activity"].clone())?;
        let task = if url.contains("/thread/") {
            let name = parsed["thread"].as_str().unwrap_or("").trim().to_string();
            // No reverse-map fallback: a stale thread_urls entry would label
            // B's page as A. Empty name = unknown; identity decides.
            if !name.is_empty() { self.thread_urls.lock().insert(name.clone(), url.clone()); }
            let name = if name.is_empty() { url.clone() } else { name };
            let id = url_identity(&url).unwrap_or_else(|| name.clone());
            Some(Task { id, name, kind: TaskKind::Side, url: Some(url) })
        } else if url == HOME { Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }) } else { None };
        Ok(Probe { task, activity: Activity { text: a.text, busy: a.busy, blocked: if a.blocked.is_empty() { None } else { Some(a.blocked) }, awaiting: if a.awaiting == "choice" || a.awaiting == "approval" { Some(a.awaiting) } else { None } }, signature: parsed["sig"].as_str().unwrap_or("").to_string() })
    }

    async fn signature(&self) -> Result<String> {
        Ok(self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const log = document.querySelector('[role=log]'); if (!log) return ''; const all = [...log.children]; const hasRoles = all.some((k) => k.getAttribute('data-message-role') === 'user' || k.getAttribute('data-message-role') === 'assistant'); const rows = all.filter((k) => { if (/text-center/.test(k.className || '')) return false; const tid = k.getAttribute('data-testid') || ''; if (tid === 'hatch-chat-typing-indicator' || tid === 'chat-pagination-spinner-slot') return false; const r = k.getAttribute('data-message-role'); return hasRoles ? (r === 'user' || r === 'assistant') : true; }); const h = (str) => { let x = 2166136261; for (let i = 0; i < str.length; i++) { x ^= str.charCodeAt(i); x = Math.imul(x, 16777619) >>> 0; } return x.toString(36); }; const tail = rows.slice(-3).map((r) => (r.textContent || '').replace(/\s+/g, ' ').trim()).join(String.fromCharCode(1)); const last = rows[rows.length - 1]; return rows.length + '|' + h(tail) + '|' + (last ? (last.getAttribute('data-message-id') || '') : ''); })()"#).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default())
    }

    async fn read_transcript(&self) -> Result<Transcript> {
        let js = self.base().page("read_transcript", &[("CHOICES", (*self.choices()?).clone()), ("RICH", (*self.base().page_raw("_shared/_rich")?).clone())])?;
        let raw = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let parsed: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        let msgs: Vec<RawMsg> = parsed.get("messages").cloned().map(|m| serde_json::from_value(m).unwrap_or_default()).unwrap_or_default();
        let messages = msgs.into_iter().map(|m| {
            let attachments = m.attachments.iter().map(|a| {
                let mut at: Attachment = serde_json::from_value(a.clone()).unwrap_or(Attachment { name: String::new(), kind: "file".into(), href: None, thumb: None });
                at.name = direct_links(&at.name);
                at.href = at.href.map(|h| direct_links(&h));
                at
            }).collect::<Vec<_>>();
            let text = direct_links(&m.text);
            let html = direct_links(&m.html);
            let (date, time, ts) = parse_display_time(&m.time);
            // muse's data-message-id when the page gave one (stable across re-reads, hubs and renderings); the
            // content hash only for layouts without it.
            let id = if m.mid.is_empty() { hash_id(&format!("{}|{}|{}|{}|{}", m.role, date, time, text, attachments.iter().map(|a| a.name.clone()).collect::<Vec<_>>().join(","))) } else { hash_id(&m.mid) };
            let approval = m.approval.and_then(|v| serde_json::from_value::<ApprovalRequest>(v).ok());
            let kind = clean_kind(&m.kind);
            let title = if kind.is_empty() { String::new() } else { direct_links(m.title.trim()) };
            TranscriptMessage { id, role: m.role, text, html, time, date, ts, attachments, approval, kind, title, reactions: clean_reactions(m.reactions), reply_to: clean_reply_to(m.reply_to) }
        }).collect::<Vec<_>>();
        // Estimate, not a constant: row count + scroller geometry from the page script, unless load_older
        // already proved this head row has nothing older behind it.
        let metric = |k: &str| parsed.get(k).and_then(|v| v.as_f64()).unwrap_or(0.0);
        let exhausted = messages.first().map(|m| self.older_exhausted.lock().contains(&m.id)).unwrap_or(false);
        let has_more_older = !exhausted && estimate_has_more_older(messages.len(), metric("scrollTop"), metric("scrollHeight"), metric("clientHeight"));
        Ok(Transcript { messages, has_more_older })
    }

    async fn load_older(&self) -> Result<bool> {
        let before = self.signature().await.unwrap_or_default();
        // Head row's native id, to remember exhaustion against (read_transcript compares hash_id of it).
        let head = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const log = document.querySelector('[role=log]'); if (!log) return ''; const r = [...log.children].find((k) => k.getAttribute('data-message-role') === 'user' || k.getAttribute('data-message-role') === 'assistant'); return r ? (r.getAttribute('data-message-id') || '') : ''; })()"#).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default();
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const log = document.querySelector('[role=log]'); if (!log) return 'none'; let s = log; while (s && s !== document.body) { const oy = getComputedStyle(s).overflowY; if ((oy === 'auto' || oy === 'scroll') && s.scrollHeight > s.clientHeight) break; s = s.parentElement; } s = s && s !== document.body ? s : log; s.scrollTop = 0; s.dispatchEvent(new Event('scroll', { bubbles: true })); return 'ok'; })()"#).await?;
        // Poll (250 ms, cap 2.5 s) for the row set to change instead of always sleeping the full 2.5 s;
        // no change by the cap = no older history (or it loads slower than the cap, same as before).
        let changed = self.base().wait_for(|| async { Ok(self.signature().await.unwrap_or_default() != before) }, 2_500, true).await.unwrap_or(false);
        if !changed && !head.is_empty() {
            let mut ex = self.older_exhausted.lock();
            let hid = hash_id(&head);
            if !ex.contains(&hid) { ex.push(hid); }
            while ex.len() > 32 { ex.remove(0); }
        }
        Ok(changed)
    }

    async fn shows_task(&self, task: &Task) -> Result<bool> {
        let url = self.base().url().await?;
        if self.shows_task_with(&url, task).await? { return Ok(true); }
        // No URL on the task: the active row name is the only proof, and an
        // ordinal duplicate cannot be proven by name (open_task verifies it).
        if task.kind != TaskKind::Main && task.url.is_none() && url.contains("/thread/") {
            let (base, _, is_ordinal) = self.name_parts(&task.name);
            if !is_ordinal {
                if let Some(active) = self.current_thread_name().await.ok().flatten() {
                    return Ok(active == task.name || active == base);
                }
            }
        }
        Ok(false)
    }
    /// No page round trip: the URL came from probe(). Strict identity only:
    /// a side task without a URL is never "showing" by URL alone (any thread
    /// would match — that put B's transcript under A's name).
    async fn shows_task_with(&self, url: &str, task: &Task) -> Result<bool> {
        Ok(match task.kind {
            TaskKind::Main => url_identity(url).is_none() && crate::util::url_host(url).as_deref() == Some("muse.ai"),
            _ => match (&task.url, url_identity(url)) {
                (Some(u), Some(page_id)) => url_identity(u).as_deref() == Some(page_id.as_str()),
                _ => false,
            },
        })
    }

    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        download_via_page(&self.ctx, attachment_name).await
    }

    async fn stop(&self) -> Result<()> {
        // Bare eval, no lock/navigation (see trait): click the same Stop/Cancel button activity() watches for.
        // Prefer an explicit stop-generating label over a generic Cancel (a dialog's Cancel is not a stop).
        let clicked = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const btns = [...document.querySelectorAll('button')].filter((b) => !b.disabled); const label = (b) => (b.getAttribute('aria-label') || b.textContent || '').trim(); const b = btns.find((x) => /^stop( generating| response| streaming)?\b/i.test(label(x))) || btns.find((x) => /^cancel\b/i.test(label(x)) && !x.closest('[role="dialog"], [aria-modal="true"]')); if (!b) return 'none'; b.click(); return 'ok'; })()"#).await?;
        if clicked.as_str() != Some("ok") { bail!("muse: 没有正在生成的回复可停止"); }
        Ok(())
    }

    async fn upload_files(&self, task: &Task, paths: &[String]) -> Result<()> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        let count = || async { self.ctx.browse.eval(&self.ctx.tab_id, r#"[...document.querySelectorAll('button[aria-label="Remove attachment"]')].length"#).await.map(|v| v.as_f64().unwrap_or(0.0) as usize).unwrap_or(0) };
        let before = count().await;
        self.ctx.browse.upload(&self.ctx.tab_id, paths.to_vec()).await?;
        let n = paths.len();
        self.base().wait_for(|| async { Ok(count().await >= before + n) }, 30_000, true).await?;
        Ok(())
    }

    async fn decide(&self, task: &Task, message_id: &str, option: &str) -> Result<String> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        let mid: String = message_id.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-').collect();
        let choices = self.choices()?;
        let in_group = |body: &str| format!(r#"(() => {{ {CH} const g = document.querySelector('[data-message-id="{mid}"]'); if (!g) return 'gone'; {body} }})()"#, CH = choices, mid = mid, body = body);
        let info: Value = self.ctx.browse.eval(&self.ctx.tab_id, &in_group("const i = choiceInfo(g); return JSON.stringify(i ? { options: i.options, selected: i.selected || '', pending: i.pending } : null);")).await?;
        let info: Option<Value> = info.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null));
        let Some(info) = info.filter(|v| !v.is_null()) else { bail!("muse: 这条消息里没有可选的选项") };
        let options: Vec<String> = info["options"].as_array().map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect()).unwrap_or_default();
        let selected = info["selected"].as_str().unwrap_or("").to_string();
        if !info["pending"].as_bool().unwrap_or(false) { bail!(if selected.is_empty() { "muse: 这些选项现在不能点".to_string() } else { format!("muse: 已经选过「{selected}」了") }) }
        let lower = option.trim().to_lowercase();
        let label = if lower == "approve" { options.first().cloned() } else if lower == "deny" { options.last().cloned() } else { options.iter().find(|o| o.to_lowercase() == lower).cloned() };
        let Some(label) = label else { bail!("muse: 没有「{option}」这个选项（可选：{}）", options.join(" / ")) };
        let id = self.last_user_id().await; *self.baseline.lock() = id;
        let state = Arc::new(|| async { self.ctx.browse.eval(&self.ctx.tab_id, &in_group(&format!("const i = choiceInfo(g); return i ? (i.selected || '') + '|' + i.pending : 'gone';"))).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default() });
        let took = |ms: u64| { let state = state.clone(); let label = label.clone(); async move { self.base().wait_for(move || { let state = state.clone(); let label = label.clone(); async move { Ok(state().await.starts_with(&format!("{label}|false"))) } }, ms, true).await } };
        let composer = || async { self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const tb = document.querySelector('[role="textbox"], textarea, [contenteditable="true"]'); return tb ? (tb.value ?? tb.innerText ?? '').replace(/\s+/g, ' ').trim() : ''; })()"#).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default() };
        // press() already accepts a selector target; snapshot+ref only as fallback.
        let submit = || async { if self.ctx.browse.press(&self.ctx.tab_id, "[data-hatch-composer-root] textarea", "Enter").await.is_ok() { return Ok(()); } let o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?; let Some(r) = ref_of(&o, "textbox", "Message") else { bail!("muse: composer textbox \"Message\" not found") }; self.ctx.browse.press(&self.ctx.tab_id, &r, "Enter").await?; Ok(()) };
        // Plain React buttons take a DOM click; a trusted click through a snapshot ref is the fallback.
        let clicked = self.ctx.browse.eval(&self.ctx.tab_id, &in_group(&format!("const b = [...g.querySelectorAll('button')].find((x) => isChoice(x) && (x.textContent || '').replace(/\\s+/g, ' ').trim() === {lbl}); if (!b) return 'no'; b.scrollIntoView({{ block: 'center' }}); b.click(); return 'ok';", lbl = json!(label)))).await?;
        if clicked.as_str() == Some("ok") {
            if took(4_000).await? { return Ok(label); }
            let filled = composer().await;
            if filled.eq_ignore_ascii_case(&label) { submit().await?; if took(9_000).await? { return Ok(label); } bail!("muse: 已回车提交「{label}」，但页面没有把它发出去"); }
        }
        let o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
        let mut r = None;
        for line in o.lines() {
            static B: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"^\s*- button "([^"]+)"(?: \[[^\]]*\])* \[ref=(e\d+)"#).unwrap());
            if let Some(c) = B.captures(line) { if c[1].trim() == label { r = Some(c[2].to_string()); break; } }
        }
        let Some(r) = r else { bail!("muse: 页面上找不到「{label}」按钮") };
        self.ctx.browse.click(&self.ctx.tab_id, &r).await?;
        if took(4_000).await? { return Ok(label); }
        let filled = composer().await;
        if filled.eq_ignore_ascii_case(&label) { submit().await?; if took(9_000).await? { return Ok(label); } }
        bail!("muse: 点了「{label}」但页面没有反应（输入框：{}）", if filled.is_empty() { "空".to_string() } else { format!("「{}」未发出", &filled[..filled.char_indices().nth(40).map(|(i, _)| i).unwrap_or(filled.len())]) })
    }

    async fn last_messages(&self, n: usize) -> Result<Vec<String>> {
        let tail = self.ctx.browse.eval(&self.ctx.tab_id, &format!(r#"(() => {{ const l = document.querySelector('[role=log]'); return (l ? l.textContent : '').replace(/\s+/g, ' ').slice(-{}); }})()"#, n * 400)).await?;
        Ok(vec![direct_links(&clean_text(tail.as_str().unwrap_or("")))])
    }

    fn caps(&self) -> Caps { Caps { create: true, stop: true, rename: true, archive: true, unarchive: true, del: true } }

    async fn create_task(&self, first_text: &str) -> Result<Task> {
        self.ensure_ready().await?;
        self.panel_outline().await?;
        let before_url = self.base().url().await.unwrap_or_default();
        let before_rows = self.ctx.browse.eval(&self.ctx.tab_id, "document.querySelectorAll('[data-testid=\"hatch-thread-row\"]').length").await.map(|v| v.as_f64().unwrap_or(0.0) as usize).unwrap_or(0);
        let before_name = self.current_thread_name().await.ok().flatten().unwrap_or_default();
        // Mark the button, then real-click it (same pattern as unarchive's Side chat options).
        let marked = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const b = [...document.querySelectorAll('button')].find((x) => /^New side chat$/i.test((x.getAttribute('aria-label') || x.textContent || '').trim())); if (!b) return 'no'; b.setAttribute('data-ab-new', '1'); return 'ok'; })()"#).await?;
        if marked.as_str() != Some("ok") { bail!("muse: 没有「New side chat」按钮（侧栏未展开或页面未渲染）"); }
        self.ctx.browse.click(&self.ctx.tab_id, "[data-ab-new=\"1\"]").await?;
        // A fresh side chat shows an empty composer; URL may stay on HOME until the first message,
        // so accept any of: URL changed, a new thread row appeared, or the current row changed.
        let ready = self.base().wait_for(|| async {
            let url = self.base().url().await.unwrap_or_default();
            let rows = self.ctx.browse.eval(&self.ctx.tab_id, "document.querySelectorAll('[data-testid=\"hatch-thread-row\"]').length").await.map(|v| v.as_f64().unwrap_or(0.0) as usize).unwrap_or(0);
            let name = self.current_thread_name().await.ok().flatten().unwrap_or_default();
            Ok(url != before_url || rows > before_rows || (!name.is_empty() && name != before_name))
        }, 10_000, true).await?;
        self.wait_composer().await?;
        if !ready { bail!("muse: 点了「New side chat」但页面没有变化（URL/会话行/当前会话均未变）"); }
        // Contract choice: a non-empty name is sent as the first message (which also gives the thread its
        // URL/title); empty keeps the old behaviour — an empty side chat the console then writes into.
        if !first_text.trim().is_empty() { self.send(first_text.trim()).await?; }
        self.current_task().await?.ok_or_else(|| anyhow::anyhow!("muse: 新建后读不到当前会话"))
    }

    async fn rename_task(&self, task: &Task, name: &str) -> Result<()> {
        let want = name.trim();
        if want.is_empty() { bail!("muse: 新名字不能为空"); }
        self.prepare_row_target(task).await?;
        self.open_row_menu(task).await?;
        self.click_menu_item("^Rename").await?;
        let ok = self.base().wait_for(|| async { Ok(self.ctx.browse.eval(&self.ctx.tab_id, "!!document.querySelector('[data-testid=\"hatch-thread-rename-input\"]')").await?.as_bool().unwrap_or(false)) }, 5_000, true).await?;
        if !ok { bail!("muse: 重命名输入框没有出现"); }
        let js = self.base().page("rename_fill", &[("want", json!(want).to_string())])?;
        self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const i = document.querySelector('[data-testid="hatch-thread-rename-input"]'); i.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true, cancelable: true })); return 'ok'; })()"#).await?;
        let renamed = self.base().wait_for(|| async {
            let raw = self.ctx.browse.eval(&self.ctx.tab_id, r#"JSON.stringify([...document.querySelectorAll('[data-testid="hatch-thread-row"] [title]')].map((t) => (t.getAttribute('title') || '').trim()))"#).await?;
            let s0 = raw.as_str().unwrap_or("");
            let inner: Option<String> = serde_json::from_str::<String>(&format!("\"{s0}\"")).ok();
            let names: Vec<String> = match inner { Some(s1) => serde_json::from_str(&s1).unwrap_or_default(), None => serde_json::from_str(s0).unwrap_or_default() };
            Ok(names.iter().any(|n| n == want))
        }, 8_000, true).await?;
        if !renamed { bail!("muse: 改名后列表里没有「{want}」"); }
        let url = self.base().url().await.unwrap_or_default();
        let mut tu = self.thread_urls.lock();
        tu.remove(&task.name);
        if !tu.contains_key(want) { tu.insert(want.to_string(), url); }
        Ok(())
    }

    async fn archive_task(&self, task: &Task) -> Result<()> {
        self.prepare_row_target(task).await?;
        self.open_row_menu(task).await?;
        self.click_menu_item("^Archive").await?;
        self.base().wait_for(|| async { Ok(self.ctx.browse.eval(&self.ctx.tab_id, "document.body.innerText").await?.as_str().unwrap_or("").contains("Successfully archived")) }, 6_000, true).await?;
        self.thread_urls.lock().remove(&task.name);
        // The archived thread stays open but loses its composer (read-only); leave the tab on a working page.
        if self.base().url().await?.contains("/thread/") { self.ctx.browse.navigate(&self.ctx.tab_id, HOME).await?; self.wait_composer().await?; }
        Ok(())
    }

    async fn unarchive_task(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        self.panel_outline().await?;
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const b = [...document.querySelectorAll('button')].find((x) => /^Side chat options$/i.test(x.getAttribute('aria-label') || '')); b.setAttribute('data-ab-opt', '1'); return 'ok'; })()"#).await?;
        self.ctx.browse.click(&self.ctx.tab_id, "[data-ab-opt=\"1\"]").await?;
        let on = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const it = [...document.querySelectorAll('[role="menuitem"], [role="menuitemcheckbox"], [role="menu"] button')].find((e) => /Show archived chats/i.test(e.textContent || '')); if (!it) return 'no'; const checked = it.getAttribute('aria-checked') === 'true' || it.getAttribute('data-state') === 'checked'; if (!checked) it.click(); return checked ? 'already' : 'toggled'; })()"#).await?;
        if on.as_str() == Some("no") { bail!("muse: 没有「Show archived chats」"); }
        self.ctx.browse.press(&self.ctx.tab_id, "body", "Escape").await?;
        let (base, index, _) = self.name_parts(&task.name);
        let js = self.base().page("mark_archived_row", &[("nameParts_task_name", json!({"base": base, "index": index}).to_string())])?;
        let marked = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        if marked.as_str() != Some("ok") { bail!("muse: 归档列表里没有「{}」", task.name); }
        self.click_menu_item("^Restore from archive").await?;
        self.base().wait_for(|| async { Ok(self.ctx.browse.eval(&self.ctx.tab_id, "document.body.innerText").await?.as_str().unwrap_or("").contains("Successfully restored")) }, 6_000, true).await?;
        self.ctx.browse.reload(&self.ctx.tab_id).await?;
        self.wait_composer().await?;
        Ok(())
    }

    async fn delete_task(&self, task: &Task) -> Result<()> {
        self.prepare_row_target(task).await?;
        let (base, _, _) = self.name_parts(&task.name);
        let before = self.row_title_count(&base).await?;
        self.open_row_menu(task).await?;
        self.click_menu_item("^Delete").await?;
        let asked = self.base().wait_for(|| async { Ok(self.ctx.browse.eval(&self.ctx.tab_id, r#"(document.querySelector('[role="dialog"], [role="alertdialog"]') || {}).textContent || ''"#).await?.as_str().unwrap_or("").contains("Delete side chat")) }, 5_000, true).await?;
        if !asked { bail!("muse: 删除确认框没有出现"); }
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const b = [...document.querySelectorAll('[role="dialog"] button, [role="alertdialog"] button')].find((x) => /^Delete$/i.test((x.textContent || '').trim())); if (!b) return 'no'; b.click(); return 'ok'; })()"#).await?;
        let gone = self.base().wait_for(|| async { Ok(self.row_title_count(&base).await? < before) }, 8_000, true).await?;
        if !gone { bail!("muse: 删除后列表里还有「{}」", task.name); }
        self.thread_urls.lock().remove(&task.name);
        Ok(())
    }
}
