//! muse.ai adapter. Read path (list/history/activity/probe/signature/
//! read_state) borrows the page's own gateway connection via
//! page/muse/api.js (sendRequest sessions.list/chat.history + store
//! activity + onEvent tap; 2026-12-25 probe phase 4). Write path
//! (send/create/rename/archive/delete/decide/stop/upload) stays DOM:
//! the send method was not observed in April's logs (chat.stream is
//! BotArk-documented, unmeasured here) and guessing params at a real
//! account is worse than the working composer path. Read failures
//! surface as errors — no DOM fallback for reads (April: one scheme
//! to the extreme). Remaining page/muse/*.js are write/menu scripts.
use crate::adapter::{download_via_page, AdapterContext, Base, Caps, SiteAdapter};
use crate::browse::{ref_of, ref_of_re, tab_hung};
use crate::types::*;
use crate::adapter::Probe;
use anyhow::{bail, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

const HOME: &str = "https://muse.ai/";

pub struct MuseAdapter {
    pruned: std::sync::atomic::AtomicBool,
    pub ctx: AdapterContext,
    thread_urls: Mutex<HashMap<String, String>>,
    ordinals: Mutex<HashMap<String, (String, usize)>>,
    baseline: Mutex<String>,
    /// chat.history limit; load_older raises it (no cursor observed yet).
    history_limit: Mutex<usize>,
    last_history_count: Mutex<usize>,
}

impl MuseAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(MuseAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), thread_urls: Mutex::new(HashMap::new()), ordinals: Mutex::new(HashMap::new()), baseline: Mutex::new(String::new()), history_limit: Mutex::new(200), last_history_count: Mutex::new(0) })
    }
    fn base(&self) -> Base<'_> {
        Base { ctx: &self.ctx, family: "muse" }
    }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: HOME.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }
    fn choices(&self) -> Result<Arc<String>> { self.base().page_raw("_shared/_choices") }

    /// One borrowed-connection op through page/muse/api.js.
    async fn api(&self, req: Value) -> Result<Value> {
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let raw = self.ctx.browse.eval_long(&self.ctx.tab_id, &js).await?;
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) { bail!("{e}"); }
        if v.is_null() { bail!("muse api: empty response"); }
        Ok(v)
    }
    async fn api_quick(&self, req: Value) -> Result<Value> {
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let raw = self.ctx.browse.eval_quick(&self.ctx.tab_id, &js).await?;
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) { bail!("{e}"); }
        if v.is_null() { bail!("muse api: empty response"); }
        Ok(v)
    }
    fn activity_from(v: &Value) -> Activity {
        Activity {
            text: v["text"].as_str().unwrap_or("").to_string(),
            busy: v["busy"].as_bool().unwrap_or(false),
            blocked: None,
            awaiting: match v["awaiting"].as_str() {
                Some(a @ ("choice" | "approval")) => Some(a.to_string()),
                _ => None,
            },
        }
    }
    /// Session id chat.history should address: thread id from the page
    /// URL, None for Main (the page's own main call omits session_id).
    async fn history_session_id(&self) -> Option<String> {
        url_identity(&self.base().url().await.unwrap_or_default())
    }
    async fn history_messages(&self) -> Result<(Vec<TranscriptMessage>, bool)> {
        let mut req = json!({"op": "history", "limit": *self.history_limit.lock()});
        if let Some(id) = self.history_session_id().await { req["sessionId"] = json!(id); }
        let v = self.api(req).await?;
        let msgs: Vec<TranscriptMessage> = v["messages"].as_array().cloned().unwrap_or_default().into_iter().map(|m| {
            let ts = m["ts"].as_i64().filter(|t| *t > 0);
            let (date, time) = match ts {
                Some(t) => {
                    let dt = chrono::TimeZone::timestamp_millis_opt(&chrono::Local, t).unwrap();
                    (fmt_date(dt), fmt_clock(dt))
                }
                None => (String::new(), String::new()),
            };
            let attachments = m["attachments"].as_array().cloned().unwrap_or_default().into_iter()
                .filter_map(|a| serde_json::from_value::<Attachment>(a).ok()).collect::<Vec<_>>();
            let text = direct_links(m["text"].as_str().unwrap_or(""));
            let mid = m["id"].as_str().unwrap_or("");
            let id = if mid.is_empty() {
                hash_id(&format!("{}|{}|{}", m["role"].as_str().unwrap_or(""), text, attachments.len()))
            } else { hash_id(mid) };
            TranscriptMessage {
                id,
                role: m["role"].as_str().unwrap_or("assistant").to_string(),
                text, html: String::new(), time, date, ts, attachments,
                approval: None,
                kind: clean_kind(m["kind"].as_str().unwrap_or("")),
                title: String::new(), reactions: Vec::new(), reply_to: None,
            }
        }).collect();
        *self.last_history_count.lock() = msgs.len();
        Ok((msgs, v["hasMore"].as_bool().unwrap_or(false)))
    }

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
        // Identity from URL, name from sessions.list (id -> title).
        let url = self.base().url().await.unwrap_or_default();
        let Some(id) = url_identity(&url) else { return Ok(None) };
        let v = self.api_quick(json!({"op": "probe"})).await?;
        let title = v["titles"][&id].as_str().unwrap_or("").trim().to_string();
        if !title.is_empty() { return Ok(Some(title)); }
        let tasks = self.list_tasks().await?;
        Ok(tasks.into_iter().find(|t| t.id == id).map(|t| t.name))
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

}

#[async_trait]
impl SiteAdapter for MuseAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

    async fn ensure_ready(&self) -> Result<()> {
        let opts = self.tab_opts();
        if !self.pruned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            let n = self.ctx.browse.prune_duplicates(&self.ctx.tab_id, self.ctx.browser.as_deref(), "muse.ai", &self.ctx.group).await.unwrap_or(0);
            if n > 0 { (self.ctx.log)(format!("{}: closed {n} duplicate tab(s) in {}", self.ctx.site, self.ctx.browser.as_deref().unwrap_or("the browser"))); }
        }
        if self.ctx.browse.last_call(&self.ctx.tab_id).is_some() && !self.ctx.browse.recently_ok(&self.ctx.tab_id, 20) {
            if let Err(e) = self.ctx.browse.ping(&self.ctx.tab_id).await {
                if crate::browse::wake_probe_should_reopen(&e) {
                    (self.ctx.log)(format!("{}: wake probe failed ({e}), reopening tab", self.ctx.site));
                    self.ctx.browse.reopen(opts.clone()).await?;
                }
            }
        }
        self.ctx.browse.ensure_tab(opts.clone()).await?;
        // Readiness = gateway snapshot reachable (borrowed connection),
        // not composer DOM. Composer waits live in the write paths.
        let ready = self.base().wait_for(|| async {
            Ok(self.api_quick(json!({"op": "ping"})).await.is_ok())
        }, 20_000, true).await?;
        if !ready {
            // One reload, then surface the ping error verbatim.
            self.ctx.browse.reload(&self.ctx.tab_id).await?;
            let ready = self.base().wait_for(|| async {
                Ok(self.api_quick(json!({"op": "ping"})).await.is_ok())
            }, 20_000, true).await?;
            if !ready {
                self.api(json!({"op": "ping"})).await?;
            }
        }
        Ok(())
    }

    async fn activity(&self) -> Result<Activity> {
        let v = self.api_quick(json!({"op": "activity"})).await?;
        Ok(Self::activity_from(&v))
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
        // Borrowed connection: sessions.list carries real ids, so the
        // sidebar-row scraping (collapsed panel, duplicate names,
        // ordinal labels) is gone. Main stays synthetic-first.
        self.ctx.browse.ensure_tab(self.tab_opts()).await?;
        let v = self.api(json!({"op": "list"})).await?;
        let mut tasks = vec![Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }];
        let mut seen = std::collections::HashSet::new();
        for sess in v["sessions"].as_array().cloned().unwrap_or_default() {
            let Some(id) = sess["id"].as_str().filter(|i| !i.is_empty()) else { continue };
            if sess["archived"].as_bool() == Some(true) { continue; }
            let title = sess["title"].as_str().unwrap_or("").trim().to_string();
            if title == "Main chat" { continue; }
            if !seen.insert(id.to_string()) { continue; }
            let url = format!("https://muse.ai/thread/{id}");
            let name = if title.is_empty() { id.to_string() } else { title };
            self.thread_urls.lock().insert(name.clone(), url.clone());
            tasks.push(Task { id: id.to_string(), name, kind: TaskKind::Side, url: Some(url) });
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
        let (msgs, _) = self.history_messages().await?;
        let needle = user_text.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut saw_user = false;
        let mut after = String::new();
        let mut len = 0usize;
        for (i, m) in msgs.iter().enumerate() {
            if m.role == "user" && !needle.is_empty()
                && m.text.split_whitespace().collect::<Vec<_>>().join(" ").contains(&needle) {
                saw_user = true;
                let rest: Vec<&str> = msgs[i + 1..].iter().take_while(|r| r.role != "user").map(|r| r.text.as_str()).collect();
                len = m.text.len() + rest.iter().map(|t| t.len()).sum::<usize>();
                after = rest.join(" ");
            }
        }
        let act = self.activity().await.unwrap_or_default();
        let sig = msgs.last().map(|m| format!("{}|{}|{}", msgs.len(), m.id, m.text.len())).unwrap_or_default();
        Ok(PageState {
            url: self.base().url().await.unwrap_or_default(),
            saw_user,
            after_user: direct_links(after.trim()),
            len,
            busy: act.busy,
            approval: None,
            sig,
        })
    }

    /// Borrowed-connection probe: URL identity + store activity + sig.
    async fn probe(&self) -> Result<Probe> {
        let v = self.api_quick(json!({"op": "probe"})).await?;
        let url = v["url"].as_str().unwrap_or("").to_string();
        let task = if let Some(id) = url_identity(&url) {
            let title = v["titles"][&id].as_str().unwrap_or("").trim().to_string();
            let name = if title.is_empty() { url.clone() } else { title };
            if name != url { self.thread_urls.lock().insert(name.clone(), url.clone()); }
            Some(Task { id, name, kind: TaskKind::Side, url: Some(url) })
        } else if crate::util::url_host(&url).as_deref() == Some("muse.ai") {
            Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) })
        } else { None };
        Ok(Probe {
            task,
            activity: Self::activity_from(&v["activity"]),
            signature: v["sig"].as_str().unwrap_or("").to_string(),
        })
    }

    async fn signature(&self) -> Result<String> {
        let v = self.api_quick(json!({"op": "probe"})).await?;
        Ok(v["sig"].as_str().unwrap_or("").to_string())
    }

    async fn read_transcript(&self) -> Result<Transcript> {
        let (messages, has_more) = self.history_messages().await?;
        // chat.history limit is the only paging knob observed so far;
        // a full page back means older may exist.
        let full = messages.len() >= *self.history_limit.lock();
        Ok(Transcript { messages, has_more_older: has_more || full })
    }

    async fn load_older(&self) -> Result<bool> {
        let before = *self.last_history_count.lock();
        *self.history_limit.lock() = (*self.history_limit.lock() * 2).min(2000);
        let (msgs, _) = self.history_messages().await?;
        Ok(msgs.len() > before)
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

    async fn last_messages(&self, _n: usize) -> Result<Vec<String>> {
        let tx = self.read_transcript().await?;
        Ok(vec![tx.messages.iter().rev().take(3).map(|m| m.text.clone()).collect::<Vec<_>>().join("\n")])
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
