//! hark.com adapter — mirrors src/adapters/hark.ts. Page scripts from page/hark/*.js and page/_shared/*.js.
use crate::adapter::{download_via_page, AdapterContext, clean_text, parse_display_time_d, Base, Caps, SiteAdapter};
use crate::browse::{ref_of, tab_hung};
use crate::browse::wait_composer;
use crate::types::*;
use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

const CHAT: &str = "https://hark.com/chat";
const PROBE: &str = "document.readyState + '|' + !!document.querySelector('[data-testid=\"chat-input\"]')";

pub struct HarkAdapter {
    pruned: std::sync::atomic::AtomicBool,
    pub ctx: AdapterContext,
    projects: Mutex<HashMap<String, String>>,
    baseline: Mutex<String>,
    /// Head message ids (hash_id form) where load_older already proved there is no older history,
    /// so read_transcript's estimate does not resurrect "load more" for that thread. Capped, oldest dropped.
    older_exhausted: Mutex<Vec<String>>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RawMsg {
    role: String,
    text: String,
    #[serde(default)] html: String,
    /// hark's data-bubble-id: the stable identity of this message (see muse's mid).
    #[serde(default)] mid: String,
    time: String,
    date: String,
    #[serde(default)] epoch: Option<f64>,
    attachments: Vec<Value>,
    approval: Option<Value>,
    #[serde(default)] kind: String,
    #[serde(default)] title: String,
    // hark's page script does not extract these yet; kept in sync with muse's RawMsg / TranscriptMessage
    // so the construction below is identical and a future page-side extraction needs no hub change.
    #[serde(default)] reactions: Vec<String>,
    #[serde(default, rename = "replyTo")] reply_to: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct StateRaw {
    url: String,
    len: usize,
    #[serde(rename = "sawUser")] saw_user: bool,
    #[serde(rename = "after")] after: String,
    stop: bool,
    approval: Option<Value>,
    #[serde(default)] sig: String,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct ActivityRaw {
    text: String,
    busy: bool,
    blocked: String,
    awaiting: String,
}

impl HarkAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(HarkAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), projects: Mutex::new(HashMap::new()), baseline: Mutex::new(String::new()), older_exhausted: Mutex::new(Vec::new()) })
    }
    fn base(&self) -> Base<'_> { Base { ctx: &self.ctx, family: "hark" } }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: CHAT.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }
    fn pick_scroller(&self) -> Result<Arc<String>> { self.base().page_raw("_shared/_pick_scroller") }

    async fn composer_ref(&self) -> Option<String> {
        ref_of(&self.ctx.browse.snapshot(&self.ctx.tab_id).await.ok()?, "textbox", "Message input")
    }
    async fn wait_composer(&self, what: &str) -> Result<()> {
        // Eval poll instead of a full snapshot every 250 ms; snapshot check every ~5 s as selector-drift insurance.
        let tries = std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0));
        self.base().wait_for(|| async {
            let n = tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let hit = self.ctx.browse.eval(&self.ctx.tab_id, r#"!!document.querySelector('[data-testid="chat-input"]')"#).await.map(|v| v.as_bool().unwrap_or(false)).unwrap_or(false);
            if hit { return Ok(true); }
            if n % 20 == 0 { return Ok(self.composer_ref().await.is_some()); }
            Ok(false)
        }, 30_000, false).await.map_err(|_| anyhow!("hark: timed out waiting for {what}"))?;
        Ok(())
    }
    async fn last_row_id(&self) -> String {
        let js = self.base().page("last_row_id", &[("PICK_SCROLLER", (*self.pick_scroller().unwrap_or_default()).clone())]).unwrap_or_default();
        self.ctx.browse.eval(&self.ctx.tab_id, &js).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default()
    }
    async fn current_project_name(&self) -> Result<Option<String>> {
        let js = self.base().page("project_name", &[])?;
        Ok(self.ctx.browse.eval(&self.ctx.tab_id, &js).await?.as_str().map(String::from))
    }
    async fn drawer_outline(&self) -> Result<String> {
        let js = self.base().page("drawer_outline", &[])?;
        let visible = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let mut o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
        if visible.as_bool() == Some(true) && o.contains("- button \"New project\"") { return Ok(o); }
        let Some(projects) = ref_of(&o, "button", "Projects") else { bail!("hark: \"Projects\" button not found") };
        self.ctx.browse.click(&self.ctx.tab_id, &projects).await?;
        // Poll for the drawer instead of a fixed 3 s sleep: it usually slides in within a few hundred ms.
        let opened = self.base().wait_for(|| async { Ok(self.ctx.browse.snapshot(&self.ctx.tab_id).await?.contains("- button \"New project\"")) }, 5_000, true).await?;
        o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
        if !opened || !o.contains("- button \"New project\"") { bail!("hark: projects drawer did not open"); }
        Ok(o)
    }
    async fn read_rows(&self) -> Result<Vec<(Option<String>, String)>> {
        let raw = self.ctx.browse.eval(&self.ctx.tab_id, "JSON.stringify([...document.querySelectorAll('[data-project-id]')].map((d) => ({ id: d.getAttribute('data-project-id'), name: (d.querySelector('button') ? d.querySelector('button').textContent : '').trim() })))").await?;
        let s = raw.as_str().map(|s| s.to_string()).unwrap_or_else(|| raw.to_string());
        let s = serde_json::from_str::<String>(&s).unwrap_or(s);
        let rows: Vec<Value> = serde_json::from_str(&s).unwrap_or_default();
        Ok(rows.iter().filter_map(|r| Some((r["id"].as_str().map(String::from), r["name"].as_str()?.trim().to_string()))).filter(|(_, n)| !n.is_empty()).collect())
    }
}

#[async_trait]
impl SiteAdapter for HarkAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

    async fn ensure_ready(&self) -> Result<()> {
        let opts = self.tab_opts();
        // One tab per (browser, site): the first ensure_tab of this process also closes the leftovers this hub no
        // longer addresses (old ids from a config change, a browser restart, a 0x0 reopen). User tabs are untouched.
        if !self.pruned.swap(true, std::sync::atomic::Ordering::Relaxed) {
            let n = self.ctx.browse.prune_duplicates(&self.ctx.tab_id, self.ctx.browser.as_deref(), "hark.com", &self.ctx.group).await.unwrap_or(0);
            if n > 0 { (self.ctx.log)(format!("{}: closed {n} duplicate tab(s) in {}", self.ctx.site, self.ctx.browser.as_deref().unwrap_or("the browser"))); }
        }
        // Wake probe (see muse ensure_ready): 8 s ping on a previously used tab; failure reopens immediately
        // instead of burning the 45 s + reload + 30 s chain.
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
        // The SPA occasionally lands in a half-rendered state (no composer): one reload fixes it. A page that is
        // still loading (a navigation we just started) is left alone.
        if !wait_composer(&self.ctx.browse, &self.ctx.tab_id, PROBE, if reopened { 30_000 } else { 45_000 }).await {
            let r: Result<()> = async {
                self.ctx.browse.reload(&self.ctx.tab_id).await?;
                if !wait_composer(&self.ctx.browse, &self.ctx.tab_id, PROBE, 30_000).await { bail!("hark: composer not found after reload"); }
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
        let js = self.base().page("activity", &[])?;
        let raw = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        // activity.js returns JSON.stringify(...): the relay hands that back as a string (unlike an object literal,
        // which comes back structured). read_transcript() always unparsed it; this one did not, so every caller that
        // propagates the error (read()'s probe()) failed with "invalid type: string ... expected struct ActivityRaw"
        // while the callers that unwrap_or_default() silently showed an idle page.
        let a: ActivityRaw = serde_json::from_value(parse_json(raw))?;
        Ok(Activity { text: a.text, busy: a.busy, blocked: if a.blocked.is_empty() { None } else { Some(a.blocked) }, awaiting: if a.awaiting == "approval" || a.awaiting == "choice" { Some(a.awaiting) } else { None } })
    }

    async fn recover(&self) -> Result<()> {
        match self.ctx.browse.call("eval", json!({"tab": self.ctx.tab_id, "expression": "document.readyState"}), 8_000).await {
            Ok(_) => Ok(()),
            Err(e) => { if tab_hung(&e) { self.ctx.browse.reopen(self.tab_opts()).await?; } Ok(()) }
        }
    }

    async fn current_task(&self) -> Result<Option<Task>> {
        let url = self.base().url().await?;
        if url.contains("/project/") {
            // Name from the last listing's id->name map first (the page
            // heuristic only recognizes repo-like names); heuristic second.
            let pid = url_identity(&url).unwrap_or_default();
            let mapped = self.projects.lock().get(&pid).cloned();
            let name = match mapped { Some(n) => Some(n), None => self.current_project_name().await? };
            let Some(name) = name.filter(|n| !n.is_empty()) else {
                let u = url.trim_start_matches("https://hark.com/project/").to_string();
                return Ok(Some(Task { id: u.clone(), name: u, kind: TaskKind::Project, url: Some(url) }));
            };
            return Ok(Some(Task { id: name.clone(), name, kind: TaskKind::Project, url: Some(url) }));
        }
        Ok(Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(CHAT.into()) }))
    }

    async fn list_tasks(&self) -> Result<Vec<Task>> {
        self.ensure_ready().await?;
        let before = self.base().url().await?;
        let mut rows = self.read_rows().await?;
        if rows.is_empty() {
            // Panel not rendered (older layout): open the drawer through "Projects", which also navigates to the
            // last project, then read and navigate back.
            let o = self.drawer_outline().await?;
            rows = self.read_rows().await?;
            static NEW: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"- button "New project""#).unwrap());
            static ITEM: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"^\s*- (button|link) "([^"]+)" \[ref=e\d+"#).unwrap());
            let lines: Vec<&str> = o.lines().collect();
            if let Some(start) = lines.iter().position(|l| NEW.is_match(l)) {
                for l in &lines[start + 1..] {
                    let Some(m) = ITEM.captures(l) else { continue };
                    if &m[2] == "Close" { break; }
                    let n = m[2].to_string();
                    if !rows.iter().any(|(_, rn)| *rn == n) { rows.push((None, n)); }
                }
            }
            if before != self.base().url().await? { self.ctx.browse.navigate(&self.ctx.tab_id, &before).await?; }
        }
        let mut tasks = vec![Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(CHAT.into()) }];
        for (id, name) in rows {
            let hit = match &id {
                Some(i) => { self.projects.lock().insert(i.clone(), name.clone()); Some(i.clone()) }
                None => self.projects.lock().iter().find(|(_, n)| **n == name).map(|(i, _)| i.clone()),
            };
            tasks.push(Task { id: hit.clone().unwrap_or_else(|| name.clone()), name, kind: TaskKind::Project, url: hit.map(|h| format!("https://hark.com/project/{h}")) });
        }
        Ok(tasks)
    }

    async fn open_task(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        if task.kind == TaskKind::Main || task.url.as_deref() == Some(CHAT) {
            if self.base().url().await? != CHAT { self.ctx.browse.navigate(&self.ctx.tab_id, CHAT).await?; }
            self.wait_composer("composer").await?;
            return Ok(());
        }
        if let Some(u) = &task.url {
            let want_id = url_identity(u);
            if want_id.is_none() || url_identity(&self.base().url().await?) != want_id {
                self.ctx.browse.navigate(&self.ctx.tab_id, u).await?;
            }
            self.wait_composer("composer").await?;
            let at = self.base().url().await.unwrap_or_default();
            if url_identity(&at) != want_id {
                bail!("hark: 打开「{}」未落到目标项目（页面在 {}），拒绝显示其它项目内容", task.name, crate::util::truncate_chars(&at, 80));
            }
            if let Some(active) = self.current_project_name().await.ok().flatten().filter(|a| !a.trim().is_empty()) {
                if active != task.name {
                    bail!("hark: 打开「{}」后页面当前项目是「{active}」，名称与 URL 映射不一致，拒绝把「{active}」内容挂在「{}」名下；请刷新任务列表", task.name, task.name);
                }
            }
            return Ok(());
        }
        let o = self.drawer_outline().await?;
        let mut r = ref_of(&o, "button", &task.name);
        let Some(first) = r.clone() else { bail!("hark: project \"{}\" not found in drawer", task.name) };
        if let Err(e) = self.ctx.browse.click(&self.ctx.tab_id, &first).await {
            if !e.to_string().to_lowercase().contains("hidden") { return Err(e); }
            // Drawer slid away between listing and clicking: reopen via "Projects" and retry once.
            let Some(projects) = ref_of(&o, "button", "Projects") else { return Err(e) };
            self.ctx.browse.click(&self.ctx.tab_id, &projects).await?;
            self.base().wait_for(|| async { Ok(self.ctx.browse.snapshot(&self.ctx.tab_id).await?.contains("- button \"New project\"")) }, 5_000, true).await?;
            let o2 = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
            r = ref_of(&o2, "button", &task.name);
            let Some(r2) = r else { bail!("hark: project \"{}\" not found after reopening drawer", task.name) };
            self.ctx.browse.click(&self.ctx.tab_id, &r2).await?;
        }
        // Landing on ANY project is not success: the current project name
        // must be the target's.
        let landed = self.base().wait_for(|| async {
            Ok(self.base().url().await?.contains("/project/")
                && self.current_project_name().await.ok().flatten().as_deref() == Some(task.name.as_str()))
        }, 15_000, true).await?;
        if !landed {
            let active = self.current_project_name().await.ok().flatten().unwrap_or_default();
            bail!("hark: 打开「{}」后页面当前项目是「{active}」，不一致，拒绝显示其它项目内容", task.name);
        }
        self.wait_composer("composer").await?;
        Ok(())
    }

    async fn send(&self, text: &str) -> Result<()> {
        let act = self.activity().await.unwrap_or_default();
        if let Some(b) = &act.blocked { bail!("hark: 无法发送——{b}"); }
        if text.trim().is_empty() {
            // Attachments only: the "Send message" button is enabled once a pending attachment exists.
            let before = self.signature().await.unwrap_or_default();
            let clicked = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const b = document.querySelector('button[aria-label="Send message"]'); if (!b || b.disabled) return 'no'; b.click(); return 'ok'; })()"#).await?;
            if clicked.as_str() != Some("ok") { bail!("hark: \"Send message\" button not available"); }
            // Wait for the user row to land (signature change) instead of a fixed 1.5 s sleep; soft on timeout.
            let _ = self.base().wait_for(|| async { Ok(self.signature().await.unwrap_or_default() != before) }, 3_000, true).await;
            return Ok(());
        }
        let before = self.signature().await?;
        let id = self.last_row_id().await; *self.baseline.lock() = id;
        for _ in 0..2 {
            // Selector fill first (no snapshot); snapshot+ref only if the relay rejects the selector form.
            // On a selector error, check the page really lacks the message before refilling (no duplicates).
            if self.ctx.browse.fill_submit_selector(&self.ctx.tab_id, "[data-testid=\"chat-input\"]", text, true).await.is_err()
                && !self.read_state(text).await.map(|r| r.saw_user).unwrap_or(true) {
                let Some(r) = self.composer_ref().await else { bail!("hark: composer \"Message input\" not found") };
                self.ctx.browse.fill_submit(&self.ctx.tab_id, &r, text, true).await?;
            }
            // Confirm the page took it: a new row carrying the text must appear (one eval per poll; the
            // signature rides along in read_state now).
            let ok = self.base().wait_for(|| async { let st = self.read_state(text).await?; Ok(st.sig != before && st.saw_user) }, 8_000, true).await?;
            if ok { return Ok(()); }
            tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
            if self.read_state(text).await.map(|r| r.saw_user).unwrap_or(true) { return Ok(()); }
        }
        bail!("hark: the page did not accept the message: {}", &text[..text.char_indices().nth(60).map(|(i, _)| i).unwrap_or(text.len())])
    }

    async fn read_state(&self, user_text: &str) -> Result<PageState> {
        // Structured rows instead of raw body text: raw text mixes in hover timestamps and duplicated bubbles.
        let pick = self.pick_scroller()?;
        let base = self.baseline.lock().clone();
        let js = format!(r#"(() => {{
      {PICK}
      const content = s && (s.querySelector('._1rkfhlb4') || s);
      // Incremental: collecting row elements is cheap, but extracting text (cloneNode for card rows) and
      // isUser (getComputedStyle + rects) per row is not. Materialize only rows actually inspected: user
      // rows scanning backwards from the tail until the match, plus the reply rows after it.
      const elems = [];
      const rowEls = [];
      const isUser = (bubble, el) => {{
        if (!el) return false;
        const al = (getComputedStyle(el).textAlign || '').toLowerCase();
        if (al === 'right' || al === 'end') return true;
        const rb = bubble.getBoundingClientRect(), re = el.getBoundingClientRect();
        return (rb.right - re.right) < 4 && (re.left - rb.left) > 4;
      }};
      if (content) {{
        for (const row of content.children) {{
          if (!row.classList.contains('_1rkfhlb6')) continue;
          const msgEl = row.querySelector('._1rkfhlbf');
          if (msgEl) {{ elems.push(msgEl); rowEls.push(row); }}
        }}
      }}
      const cache = new Array(elems.length);
      const rowOf = (i) => {{
        if (!cache[i]) {{
          const msgEl = elems[i];
          const entryKind = msgEl.getAttribute('data-entry-kind');
          const approvalRow = entryKind === 'ask' || entryKind === 'window';
          const textEl = msgEl.querySelector('[data-testid="message-text"]');
          let txt = '';
          if (textEl) txt = (textEl.textContent || '').replace(/\s+/g, ' ').trim();
          else {{
            const clone = msgEl.cloneNode(true);
            for (const x of clone.querySelectorAll('[data-testid="message-hover-timestamp"], button, svg, [aria-hidden="true"]')) x.remove();
            txt = (clone.textContent || '').replace(/\s+/g, ' ').trim();
          }}
          const bubble = msgEl.querySelector('[data-testid="message-bubble"]');
          const probe = textEl || msgEl.querySelector('button, a');
          const user = !approvalRow && isUser(bubble || msgEl, probe);
          cache[i] = {{ id: msgEl.getAttribute('data-message-id') || '', user, text: txt }};
        }}
        return cache[i];
      }};
      const needle = {NEEDLE};
      const tokens = needle.replace(/\s+/g, ' ').trim().split(' ').filter((t) => t);
      let start = 0;
      const base = {BASE};
      if (base) {{ const bi = elems.findIndex((el) => el.getAttribute('data-message-id') === base); start = bi >= 0 ? bi + 1 : 0; }}
      let sawUser = false;
      let after = '';
      // len = matched user row + reply segment only (was: whole transcript); wait_reply compares it for
      // stability across polls, and the tail segment is what grows while the reply streams.
      let len = 0;
      for (let i = elems.length - 1; i >= start; i--) {{
        const row = rowOf(i);
        if (!row.user || !tokens.length) continue;
        let pos = 0, end = -1;
        for (const tk of tokens) {{
          const at = row.text.indexOf(tk, pos);
          if (at < 0) {{ end = -1; break; }}
          pos = at + tk.length;
          end = pos;
        }}
        if (end < 0) continue;
        sawUser = true;
        const rest = [];
        len = row.text.length;
        for (let k = i + 1; k < elems.length; k++) {{ const r2 = rowOf(k); if (r2.user) break; len += r2.text.length; if (r2.text) rest.push(r2.text); }}
        after = rest.join(' ');
        break;
      }}
      // Same value signature() returns (page/hark/signature.js), computed here so send confirmation is one eval.
      const sig = (() => {{ if (!s) return ''; const h = (str) => {{ let x = 2166136261; for (let i = 0; i < str.length; i++) {{ x ^= str.charCodeAt(i); x = Math.imul(x, 16777619) >>> 0; }} return x.toString(36); }}; const tail = rowEls.slice(-3).map((r) => (r.textContent || '').replace(/\s+/g, ' ').trim()).join(String.fromCharCode(1)); const last = rowEls[rowEls.length - 1]; return rowEls.length + '|' + h(tail) + '|' + (last ? (last.getAttribute('data-message-id') || '') : ''); }})();
      const stop = [...document.querySelectorAll('button')].some(b => /^(stop|cancel|stop generating|stop response|stop streaming)\b/i.test((b.getAttribute('aria-label') || b.textContent || '').trim()));
      const __sc = content || s || document;
      const __askRow = (() => {{
        const askRows = [...__sc.querySelectorAll('[data-entry-kind="ask"], [data-entry-kind="window"]')];
        for (const row of askRows) {{
          const btns = [...row.querySelectorAll('button')].filter((b) => !b.disabled && (b.getAttribute('aria-label') || b.textContent || '').trim());
          if (!btns.length) continue;
          const holder = row.closest('[data-message-id]') || row.querySelector('[data-message-id]');
          const labels = btns.map((b) => (b.getAttribute('aria-label') || b.textContent || '').trim());
          const clone = row.cloneNode(true);
          for (const b of clone.querySelectorAll('button, svg')) b.remove();
          const summary = (clone.textContent || '').replace(/\s+/g, ' ').trim().slice(0, 300);
          return {{ messageId: holder ? holder.getAttribute('data-message-id') : '', summary, options: labels, kind: 'approval', yesOption: labels.find((l) => /allow|approve|accept|yes|同意|允许|批准/i.test(l)), noOption: labels.find((l) => /deny|decline|reject|\bno\b|拒绝|不同意/i.test(l)) }};
        }}
        return null;
      }})();
      return JSON.stringify({{ url: location.href, len, sawUser, after, stop, approval: __askRow, sig }});
    }})()"#, PICK = pick, NEEDLE = json!(user_text), BASE = json!(base));
        let raw = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        let s = raw.as_str().map(|s| s.to_string()).unwrap_or_else(|| raw.to_string());
        let r: StateRaw = serde_json::from_str(&s)?;
        let approval = r.approval.and_then(|v| serde_json::from_value::<ApprovalRequest>(v).ok()).filter(|a| !a.message_id.is_empty());
        Ok(PageState { url: r.url, saw_user: r.saw_user, after_user: direct_links(r.after.split_whitespace().collect::<Vec<_>>().join(" ").trim()), len: r.len + usize::from(r.stop), busy: r.stop, approval, sig: r.sig })
    }

    async fn signature(&self) -> Result<String> {
        let pick = self.pick_scroller()?;
        let js = self.base().page("signature", &[("PICK_SCROLLER", (*pick).clone())])?;
        Ok(self.ctx.browse.eval(&self.ctx.tab_id, &js).await?.as_str().unwrap_or("").to_string())
    }

    async fn read_transcript(&self) -> Result<Transcript> {
        let js = self.base().page("read_transcript", &[("RICH", (*self.base().page_raw("_shared/_rich")?).clone())])?;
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
            let (date, time, ts) = match m.epoch {
                Some(e) if e.is_finite() => { let dt = chrono::TimeZone::timestamp_millis_opt(&chrono::Local, e as i64).unwrap(); (fmt_date(dt), if m.time.is_empty() { fmt_clock(dt) } else { m.time.clone() }, Some(e as i64)) }
                _ => parse_display_time_d(&m.time, &m.date),
            };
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
        // Head bubble's native id, to remember exhaustion against (read_transcript compares hash_id of it).
        // Same active-pane pick as the scroll below: project pages keep several panes mounted.
        let head = self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const all = [...document.querySelectorAll('._1rkfhlb2')]; if (!all.length) return ''; let s = all[0]; if (all.length > 1) { const r = all[0].getBoundingClientRect(); const el = document.elementFromPoint(Math.min(innerWidth - 5, r.left + r.width / 2), Math.min(innerHeight - 5, r.top + r.height / 2)); s = (el && el.closest('._1rkfhlb2')) || all[all.length - 1]; } const b = s.querySelector('[data-testid="message-bubble"]'); return b ? (b.getAttribute('data-bubble-id') || '') : ''; })()"#).await.map(|v| v.as_str().unwrap_or("").to_string()).unwrap_or_default();
        self.ctx.browse.eval(&self.ctx.tab_id, r#"(() => { const all = [...document.querySelectorAll('._1rkfhlb2')]; if (!all.length) return 'none'; let s = all[0]; if (all.length > 1) { const r = all[0].getBoundingClientRect(); const el = document.elementFromPoint(Math.min(innerWidth - 5, r.left + r.width / 2), Math.min(innerHeight - 5, r.top + r.height / 2)); s = (el && el.closest('._1rkfhlb2')) || all[all.length - 1]; } s.scrollTop = 0; s.dispatchEvent(new Event('scroll', { bubbles: true })); return 'ok'; })()"#).await?;
        // Poll (250 ms, cap 2.5 s) for the row set to change instead of always sleeping the full 2.5 s.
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
        if let Some(u) = &task.url {
            return Ok(match (url_identity(u), url_identity(&url)) {
                (Some(a), Some(b)) => a == b,
                _ => url.trim_end_matches('/') == u.trim_end_matches('/'),
            });
        }
        if task.kind == TaskKind::Main { return Ok(url == CHAT); }
        if !url.contains("/project/") { return Ok(false); }
        Ok(self.current_project_name().await?.as_deref() == Some(task.name.as_str()))
    }

    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        download_via_page(&self.ctx, attachment_name).await
    }

    async fn upload_files(&self, task: &Task, paths: &[String]) -> Result<()> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        let count = || async { self.ctx.browse.eval(&self.ctx.tab_id, r#"[...document.querySelectorAll('button[aria-label^="Remove"]')].length"#).await.map(|v| v.as_f64().unwrap_or(0.0) as usize).unwrap_or(0) };
        let before = count().await;
        self.ctx.browse.upload(&self.ctx.tab_id, paths.to_vec()).await?;
        let n = paths.len();
        self.base().wait_for(|| async { Ok(count().await >= before + n) }, 30_000, true).await?;
        Ok(())
    }

    async fn decide(&self, task: &Task, message_id: &str, option: &str) -> Result<String> {
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        // "approve"/"deny" are generic: pick the row's button whose label reads that way; anything else is a label.
        let js = self.base().page("ask_labels", &[("messageId", json!(message_id).to_string())])?;
        let labels: Vec<String> = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?.as_str().map(|s| serde_json::from_str(s).unwrap_or_default()).unwrap_or_default();
        static YES: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r"(?i)allow|approve|accept|yes|同意|允许|批准").unwrap());
        static NO: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r"(?i)deny|decline|reject|\bno\b|拒绝|不同意").unwrap());
        let lower = option.trim().to_lowercase();
        let pick = if lower == "approve" { labels.iter().find(|l| YES.is_match(l)) } else if lower == "deny" { labels.iter().find(|l| NO.is_match(l)) } else { None };
        let want = pick.cloned().unwrap_or_else(|| option.trim().to_string()).to_lowercase();
        // After clicking, poll (250 ms, cap 1.5 s) for the clicked button to disable/disappear instead of a
        // fixed 1.5 s sleep; soft timeout keeps the old worst case when the row keeps enabled buttons.
        let settled = || async {
            let js = format!(r#"(() => {{ const row = document.querySelector('[data-message-id={mid}]'); if (!row) return true; const b = [...row.querySelectorAll('button')].find((x) => {{ const l = (x.getAttribute('aria-label') || x.textContent || '').trim().toLowerCase(); return l === {want} || l.startsWith({want}); }}); return !b || b.disabled; }})()"#, mid = json!(message_id), want = json!(want));
            Ok(self.ctx.browse.eval(&self.ctx.tab_id, &js).await.map(|v| v.as_bool().unwrap_or(false)).unwrap_or(false))
        };
        static BTN: once_cell::sync::Lazy<Regex> = once_cell::sync::Lazy::new(|| Regex::new(r#"^\s*- button "([^"]+)"(?: \[[^\]]*\])* \[ref=(e\d+)"#).unwrap());
        let find = |o: &str| -> Option<String> { o.lines().find_map(|l| BTN.captures(l).filter(|c| c[1].trim().to_lowercase().starts_with(&want)).map(|c| c[2].to_string())) };
        let o = self.ctx.browse.snapshot(&self.ctx.tab_id).await?;
        let mut r = find(&o);
        if r.is_none() {
            // Buttons of an ask row may not be in the default snapshot scope: look them up in the DOM.
            let js = self.base().page("ask_button", &[("messageId", json!(message_id).to_string()), ("want", json!(want).to_string())])?;
            let label = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
            let label = label.as_str().unwrap_or("").to_string();
            if label.is_empty() { bail!("hark: no button \"{option}\" on the request row"); }
            r = ref_of(&o, "button", &label);
            if r.is_none() {
                let o2 = self.ctx.browse.call("snapshot", json!({"tab": self.ctx.tab_id, "within": "body", "maxItems": 200}), 120_000).await?;
                r = ref_of(o2.as_str().unwrap_or(""), "button", &label);
            }
            if r.is_none() {
                // Fallback: DOM click (React handles synthetic clicks on plain buttons).
                let js = self.base().page("ask_click", &[("messageId", json!(message_id).to_string()), ("want", json!(want).to_string())])?;
                let clicked = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
                if clicked.as_str() != Some("ok") { bail!("hark: could not click \"{option}\""); }
                let _ = self.base().wait_for(&settled, 1_500, true).await;
                return Ok(option.to_string());
            }
        }
        let r = r.unwrap();
        self.ctx.browse.click(&self.ctx.tab_id, &r).await?;
        let _ = self.base().wait_for(&settled, 1_500, true).await;
        Ok(option.to_string())
    }

    async fn last_messages(&self, n: usize) -> Result<Vec<String>> {
        let pick = self.pick_scroller()?;
        let walk = self.base().page_raw("_shared/_text_walk")?;
        let js = self.base().page("last_messages", &[("PICK_SCROLLER", String::new()), ("TEXT_WALK", (*walk).clone()), ("n_400", (n * 400).to_string())])?;
        let _ = pick;
        let tail = self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
        Ok(vec![direct_links(&clean_text(tail.as_str().unwrap_or("")))])
    }

    fn caps(&self) -> Caps { Caps { create: true, ..Caps::default() } }

    async fn create_task(&self, first_text: &str) -> Result<Task> {
        // A hark project exists only once its first message is sent: /projects/new is the composer for it,
        // and sending navigates to /project/<id>. `name` is that first message; empty gets a greeting.
        self.ensure_ready().await?;
        self.ctx.browse.navigate(&self.ctx.tab_id, "https://hark.com/projects/new").await?;
        self.wait_composer("new-project composer").await?;
        let text = if first_text.trim().is_empty() { "你好" } else { first_text.trim() };
        // send()'s confirmation watches transcript rows, which the /projects/new -> /project/<id> navigation
        // can outrun: a send error after the URL already moved is still a created project.
        if let Err(e) = self.send(text).await {
            let u = self.base().url().await.unwrap_or_default();
            if !(u.contains("/project/") && !u.contains("/projects/")) { return Err(e); }
        }
        let landed = self.base().wait_for(|| async { let u = self.base().url().await?; Ok(u.contains("/project/") && !u.contains("/projects/")) }, 30_000, true).await?;
        let url = self.base().url().await?;
        if !landed { bail!("hark: 发出首条消息后没有跳转到新项目（仍在 {url}）"); }
        self.wait_composer("composer").await?;
        let id = url.trim_start_matches("https://hark.com/project/").split(['?', '#', '/']).next().unwrap_or("").to_string();
        // The project title is generated server-side and may lag the navigation; fall back to the first
        // message so the console has a usable name until its next task-list refresh.
        let name = self.current_project_name().await.ok().flatten().filter(|n| !n.is_empty() && *n != id)
            .unwrap_or_else(|| text.chars().take(40).collect());
        if !id.is_empty() { self.projects.lock().insert(id.clone(), name.clone()); }
        Ok(Task { id: name.clone(), name, kind: TaskKind::Project, url: Some(url) })
    }
}

/// Page scripts return `JSON.stringify(...)`: the relay hands that back as a string, an object literal comes back
/// structured. Accept both.
pub fn parse_json(raw: serde_json::Value) -> serde_json::Value {
    raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(serde_json::Value::Null)).unwrap_or(raw)
}
