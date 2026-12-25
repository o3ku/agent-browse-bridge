//! muse.ai adapter: borrowed page connection only (2026-12-25).
//! Read AND write go through page/muse/api.js -> the page's own gateway
//! snapshot sendRequest (sessions.list / chat.history / chat.stream /
//! session.delete, confirmed in April's probe logs) + store activity +
//! onEvent tap. No DOM scripts remain for muse and there is no DOM
//! fallback (April: one scheme to the extreme; failures error directly).
//! Methods not yet observed (rename/archive/unarchive/stop/upload/
//! attachment download/approval decide) error explicitly and their caps
//! are off, rather than guessing params at a real account.
use crate::adapter::{AdapterContext, Base, Caps, NavSync, SiteAdapter};
use crate::browse::tab_hung;
use crate::types::*;
use crate::adapter::Probe;
use anyhow::{bail, Result};
use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::sync::Arc;

const HOME: &str = "https://muse.ai/";

pub struct MuseAdapter {
    pruned: std::sync::atomic::AtomicBool,
    pub ctx: AdapterContext,
    /// Conversation the hub is currently addressing (open/send/read),
    /// hark-style: history/send address it by session_id through the
    /// borrowed connection, so open never navigates the page (v0.3.110:
    /// full-page navigation rebooted the app, the gateway runtime was
    /// missing when verify ran, and the retry burned the console's
    /// 25 s). The remote page is synced to it asynchronously instead.
    current: Mutex<Option<Task>>,
    /// Async page-sync state: generation (newer open / manual
    /// navigation cancels older), coalescing, pending target.
    nav: Arc<NavSync>,
    /// chat.history limit; load_older raises it (no cursor observed yet).
    history_limit: Mutex<usize>,
    last_history_count: Mutex<usize>,
    /// Sleep/runtime health: eval-timeout streak + poll circuit
    /// breaker + reload/debugger recovery cooldowns (April 2026-12-25:
    /// dozens of stacked muse eval timeouts on a frozen renderer).
    health: Arc<Mutex<MuseHealth>>,
}

#[derive(Default)]
struct MuseHealth {
    timeout_streak: u64,
    breaker_until: Option<std::time::Instant>,
    last_runtime_reload: Option<std::time::Instant>,
    last_debugger_recovery: Option<std::time::Instant>,
    recovery_running: bool,
    last_activity: Option<Value>,
    last_probe: Option<Value>,
}

const EVAL_TIMEOUT_RECOVERY_THRESHOLD: u64 = 3;
const RECOVERY_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);

impl MuseAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(MuseAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), current: Mutex::new(None), nav: NavSync::new(), history_limit: Mutex::new(200), last_history_count: Mutex::new(0), health: Arc::new(Mutex::new(MuseHealth::default())) })
    }
    fn base(&self) -> Base<'_> {
        Base { ctx: &self.ctx, family: "muse" }
    }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: HOME.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }

    /// One borrowed-connection op through page/muse/api.js, with a
    /// per-op budget well under the console's 25 s and segmented errors
    /// (which step, how long) instead of one opaque timeout.
    ///
    /// Sleep recovery ladder (April 2026-12-25):
    /// 1. normal eval (+ page keepalive retain/prepare),
    /// 2. never-created marker -> conventional reload once + retry,
    /// 3. only then, or after >=3 consecutive executeScript timeouts
    ///    (hung/frozen renderer, tab.discarded may never report),
    ///    debugger recover_runtime in the extension.
    /// Poll ops (activity/probe) open a circuit breaker on timeout and
    /// answer stale/unknown instead of stacking evals every ~2 s.
    /// A write is retried only when runtime-not-found proves it never
    /// reached the gateway; after an eval timeout its outcome is
    /// unknown and it is never resent.
    async fn api_ms(&self, req: Value, budget_ms: u64) -> Result<Value> { self.api_ms_lane(req, budget_ms, false).await }
    async fn api_ms_lane(&self, req: Value, budget_ms: u64, heartbeat: bool) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        if is_poll_op(&op) && self.breaker_open() {
            return Ok(self.stale_poll_value(&op));
        }
        let first = self.api_once_lane(req.clone(), budget_ms, heartbeat).await;
        let e = match first {
            Ok(v) => { self.note_success(&op, &v); return Ok(v); }
            Err(e) => e,
        };
        let msg = e.to_string();
        if eval_timeout_error(&msg) {
            let (streak, breaker_ms) = self.note_timeout();
            (self.ctx.log)(format!(
                "op=muse_eval_circuit site={} muse_op={} streak={} breaker_ms={} result=open",
                self.ctx.site, op, streak, breaker_ms));
            if streak >= EVAL_TIMEOUT_RECOVERY_THRESHOLD {
                if is_poll_op(&op) {
                    self.spawn_debugger_recovery("eval_timeout_streak", streak, &op);
                    return Ok(self.stale_poll_value(&op));
                }
                let recovery = run_debugger_recovery(
                    self.ctx.clone(), self.health.clone(),
                    "eval_timeout_streak", streak, &op).await;
                if recovery["recovered"].as_bool() == Some(true) && !is_write_op(&op) {
                    return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                }
                if recovery["recovered"].as_bool() == Some(true) {
                    bail!("{e}（debugger 已恢复页面，但写操作结果未知，未自动重发；先看转录确认）");
                }
                bail!("{e}（debugger 恢复未成功：{}）", recovery_error_text(&recovery));
            }
            if is_poll_op(&op) {
                return Ok(self.stale_poll_value(&op));
            }
            return Err(e);
        }
        if page_responded(&msg) {
            self.note_responded();
        }
        if runtime_never_created(&msg) && self.claim_runtime_reload() {
            // Page loaded long ago but gateway runtime never created
            // (INIT is a config object, activeRuntime undefined): wake
            // hooks are no-ops, only a reload reboots hydration. The op
            // never reached the gateway, so retrying even a write
            // cannot duplicate — unless the post-reload retry itself
            // times out, after which a write outcome is unknown.
            (self.ctx.log)(format!("{}: gateway runtime 未创建，reload 页面自愈后重试", self.ctx.site));
            if let Err(re) = self.ctx.browse.reload(&self.ctx.tab_id).await {
                let recovery = run_debugger_recovery(
                    self.ctx.clone(), self.health.clone(),
                    "runtime_never_created_after_reload", 1, &op).await;
                if recovery["recovered"].as_bool() == Some(true) {
                    return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                }
                bail!("{e}（reload 自愈失败：{re}；debugger 恢复未成功：{}）",
                    recovery_error_text(&recovery));
            }
            match self.api_once_lane(req.clone(), budget_ms.max(15_000), heartbeat).await {
                Ok(v) => { self.note_success(&op, &v); Ok(v) }
                Err(retry_e) => {
                    let retry_msg = retry_e.to_string();
                    if runtime_not_found(&retry_msg) {
                        // Still no runtime after conventional reload:
                        // last-resort debugger recovery. The write
                        // provably never reached the gateway.
                        let recovery = run_debugger_recovery(
                            self.ctx.clone(), self.health.clone(),
                            "runtime_never_created_after_reload", 1, &op).await;
                        if recovery["recovered"].as_bool() == Some(true) {
                            return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                        }
                        bail!("{retry_e}（debugger 恢复未成功：{}）",
                            recovery_error_text(&recovery));
                    }
                    if eval_timeout_error(&retry_msg) {
                        let (streak, breaker_ms) = self.note_timeout();
                        (self.ctx.log)(format!(
                            "op=muse_eval_circuit site={} muse_op={} streak={} breaker_ms={} result=open",
                            self.ctx.site, op, streak, breaker_ms));
                        let recovery = run_debugger_recovery(
                            self.ctx.clone(), self.health.clone(),
                            "runtime_never_created_after_reload", streak, &op).await;
                        if recovery["recovered"].as_bool() == Some(true) && !is_write_op(&op) {
                            return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                        }
                        if recovery["recovered"].as_bool() == Some(true) {
                            bail!("{retry_e}（debugger 已恢复页面，但写操作结果未知，未自动重发；先看转录确认）");
                        }
                        bail!("{retry_e}（debugger 恢复未成功：{}）",
                            recovery_error_text(&recovery));
                    }
                    if page_responded(&retry_msg) { self.note_responded(); }
                    Err(retry_e)
                }
            }
        } else {
            Err(e)
        }
    }

    async fn retry_after_recovery_lane(&self, req: Value, budget_ms: u64, op: &str, heartbeat: bool) -> Result<Value> {
        match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
            Ok(v) => { self.note_success(op, &v); Ok(v) }
            Err(e) => {
                if eval_timeout_error(&e.to_string()) { self.note_timeout(); }
                Err(e)
            }
        }
    }

    fn breaker_open(&self) -> bool {
        let h = self.health.lock();
        h.recovery_running
            || h.breaker_until.is_some_and(|t| std::time::Instant::now() < t)
    }

    fn stale_poll_value(&self, op: &str) -> Value {
        let h = self.health.lock();
        if op == "ping" {
            json!({"ok": false, "stale": true, "connected": false})
        } else if op == "activity" {
            let mut v = h.last_activity.clone()
                .unwrap_or_else(|| json!({"text": "", "busy": false, "awaiting": null}));
            v["known"] = json!(false);
            v["stale"] = json!(true);
            v
        } else {
            h.last_probe.clone().unwrap_or_else(|| json!({
                "url": self.bound().and_then(|t| t.url).unwrap_or_else(|| HOME.to_string()),
                "titles": {}, "sig": "",
                "activity": {"text": "", "busy": false, "known": false, "awaiting": null},
            }))
        }
    }

    fn note_success(&self, op: &str, v: &Value) {
        let mut h = self.health.lock();
        h.timeout_streak = 0;
        h.breaker_until = None;
        if op == "activity" { h.last_activity = Some(v.clone()); }
        if op == "probe" { h.last_probe = Some(v.clone()); }
    }

    fn note_responded(&self) {
        let mut h = self.health.lock();
        h.timeout_streak = 0;
        h.breaker_until = None;
    }

    fn note_timeout(&self) -> (u64, u64) {
        let mut h = self.health.lock();
        h.timeout_streak += 1;
        let breaker_ms = breaker_ms_for_streak(h.timeout_streak);
        h.breaker_until = Some(std::time::Instant::now()
            + std::time::Duration::from_millis(breaker_ms));
        (h.timeout_streak, breaker_ms)
    }

    fn spawn_debugger_recovery(&self, reason: &'static str, trigger_count: u64, op: &str) {
        let ctx = self.ctx.clone();
        let health = self.health.clone();
        let op = op.to_string();
        tokio::spawn(async move {
            run_debugger_recovery(ctx, health, reason, trigger_count, &op).await;
        });
    }

    fn claim_runtime_reload(&self) -> bool {
        let mut h = self.health.lock();
        let now = std::time::Instant::now();
        if h.last_runtime_reload
            .is_some_and(|t| now.duration_since(t) < RECOVERY_COOLDOWN) {
            return false;
        }
        h.last_runtime_reload = Some(now);
        true
    }
    async fn api_once_lane(&self, req: Value, budget_ms: u64, heartbeat: bool) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let t0 = std::time::Instant::now();
        // Heartbeat rides the low eval lane: user ops jump it, and it
        // does not count as tab activity for its own skip check.
        let raw = if heartbeat {
            self.ctx.browse.eval_heartbeat(&self.ctx.tab_id, &js, budget_ms).await
        } else {
            self.ctx.browse.eval_timeout(&self.ctx.tab_id, &js, budget_ms).await
        }
            .map_err(|e| anyhow::anyhow!("muse api {op} 失败（{:.1}s，预算 {}s）：{e}", t0.elapsed().as_secs_f64(), budget_ms / 1000))?;
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) {
            bail!("muse api {op} 失败（{:.1}s）：{e}", t0.elapsed().as_secs_f64());
        }
        if v.is_null() { bail!("muse api {op}: empty response"); }
        Ok(v)
    }
    async fn api(&self, req: Value) -> Result<Value> { self.api_ms(req, 15_000).await }
    /// chat.stream writes: longer budget (VM wake), still segmented.
    async fn api_write(&self, req: Value) -> Result<Value> { self.api_ms(req, 30_000).await }
    async fn api_quick(&self, req: Value) -> Result<Value> { self.api_ms(req, 8_000).await }
    /// Poll ops: budget under the session activity probe's 4 s outer
    /// cap, so a hung renderer is counted here (streak + breaker)
    /// instead of the outer future being dropped unseen.
    async fn api_poll(&self, req: Value) -> Result<Value> { self.api_ms(req, 3_500).await }
    fn bound(&self) -> Option<Task> { self.current.lock().clone() }
    /// Activity/probe request scoped to the BOUND session (PR #14 /
    /// issue #13 #7): side thread by sessionId, Main explicitly by
    /// `main:true` (its real session_id is page-side; without the
    /// marker api.js would report the page's side chat as Main's).
    /// Unbound: no marker, the page's own session.
    fn scoped_req(&self, op: &str) -> Value {
        let mut req = json!({ "op": op });
        match self.bound() {
            Some(t) if t.kind == TaskKind::Main => { req["main"] = json!(true); }
            Some(t) => if let Some(id) = task_identity(&t) { req["sessionId"] = json!(id); },
            None => {}
        }
        req
    }
    /// Session id history/send address: the bound task when open_task
    /// ran (Main -> None, api.js resolves the primary session), else
    /// whatever thread the page itself shows.
    async fn addressed_session_id(&self) -> Option<String> {
        match self.bound() {
            Some(t) => addressed_id(Some(&t), ""),
            None => addressed_id(None, &self.base().url().await.unwrap_or_default()),
        }
    }
    /// Sync the remote page to `url` in the background (April: hub
    /// switching drives the remote session). Delayed so the open's own
    /// history read queues on the per-tab chain first, and generation-
    /// checked so rapid switching only navigates to the final target.
    /// Failure only logs: addressing never depends on the page landing.
    fn sync_page_async(&self, url: String) {
        crate::adapter::spawn_remote_sync(&self.ctx, self.nav.clone(), url);
    }
    fn activity_from(v: &Value) -> Activity {
        Activity {
            text: v["text"].as_str().unwrap_or("").to_string(),
            busy: v["busy"].as_bool().unwrap_or(false),
            // api.js sets known=false when the bound session is not
            // the page's and no recent per-session delta proves
            // busy: unknown, not idle. Absent (older page script)
            // keeps the previous page-scoped meaning.
            known: v["known"].as_bool().unwrap_or(true),
            blocked: None,
            awaiting: match v["awaiting"].as_str() {
                Some(a @ ("choice" | "approval")) => Some(a.to_string()),
                _ => None,
            },
        }
    }
    async fn history_messages(&self) -> Result<(Vec<TranscriptMessage>, bool)> {
        let mut req = json!({"op": "history", "limit": *self.history_limit.lock()});
        if let Some(id) = self.addressed_session_id().await { req["sessionId"] = json!(id); }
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
                approval: serde_json::from_value::<ApprovalRequest>(m["approval"].clone()).ok(),
                kind: clean_kind(m["kind"].as_str().unwrap_or("")),
                title: String::new(), reactions: Vec::new(), reply_to: None,
            }
        }).collect();
        *self.last_history_count.lock() = msgs.len();
        Ok((msgs, v["hasMore"].as_bool().unwrap_or(false)))
    }
}

#[async_trait]
impl SiteAdapter for MuseAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

    fn note_manual_navigation(&self, url: &str) {
        if self.nav.note_manual(url) {
            (self.ctx.log)(format!("{}: 手动导航到 {url}，取消待执行的 hub 页面同步", self.ctx.site));
        }
    }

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
        // Readiness = gateway snapshot reachable (borrowed connection).
        // One bounded wait (api.js itself waits up to 6 s for the runtime
        // to appear after a page load); no reload-and-wait-again loop —
        // that stacked to 40 s+ and blew the console's 25 s (v0.3.110).
        let ready = self.base().wait_for(|| async {
            Ok(self.api_quick(json!({"op": "ping"})).await.is_ok())
        }, 10_000, true).await?;
        if !ready {
            self.api(json!({"op": "ping"})).await?;
        }
        Ok(())
    }

    async fn activity(&self) -> Result<Activity> {
        let v = self.api_poll(self.scoped_req("activity")).await?;
        // Circuit-breaker stale answer: surface as an error so the
        // session snapshot keeps its last good value + age and backs
        // off, instead of refreshing success_at with unknown data.
        if v["stale"].as_bool() == Some(true) {
            bail!("muse activity stale (eval circuit breaker open)");
        }
        Ok(Self::activity_from(&v))
    }

    async fn recover(&self) -> Result<()> {
        match self.ctx.browse.call("eval", json!({"tab": self.ctx.tab_id, "expression": "document.readyState"}), 8_000).await {
            Ok(_) => Ok(()),
            Err(e) => { if tab_hung(&e) { self.ctx.browse.reopen(self.tab_opts()).await?; } Ok(()) }
        }
    }

    /// Runtime health, not just page reachability: api.js ping waits
    /// briefly for the gateway snapshot (waking a released runtime),
    /// so runtime-not-found enters the reload/debugger ladder on the
    /// FIRST failed heartbeat. Poll-op circuit breaker applies: eval
    /// timeouts count toward the streak and spawn debugger recovery
    /// at 3 instead of stacking evals.
    async fn heartbeat(&self) -> Result<Value> {
        let v = self.api_ms_lane(json!({"op": "ping", "waitMs": 2_000}), 3_500, true).await?;
        if v["stale"].as_bool() == Some(true) {
            bail!("muse heartbeat stale (eval circuit breaker open)");
        }
        if v["connected"].as_bool() == Some(false) {
            bail!("muse gateway disconnected (connectionState={})",
                v["connectionState"].as_str().unwrap_or("?"));
        }
        Ok(v)
    }

    /// The session the remote page itself shows (sidebar ring), from
    /// the URL only — no sessions.list round trip; session.current()
    /// enriches the name from the cached listing by identity.
    async fn current_task(&self) -> Result<Option<Task>> {
        let url = self.base().url().await?;
        if let Some(id) = url_identity(&url) {
            Ok(Some(Task { id: id.clone(), name: url.clone(), kind: TaskKind::Side, url: Some(url) }))
        } else if crate::util::url_host(&url).as_deref() == Some("muse.ai") {
            Ok(Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }))
        } else {
            Ok(None)
        }
    }

    async fn list_tasks(&self) -> Result<Vec<Task>> {
        // sessions.list carries real ids + is_primary/is_thread; Main
        // stays synthetic-first (its real session_id is resolved inside
        // api.js for history/send).
        self.ctx.browse.ensure_tab(self.tab_opts()).await?;
        let v = self.api(json!({"op": "list"})).await?;
        let mut tasks = vec![Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }];
        let mut seen = std::collections::HashSet::new();
        for sess in v["sessions"].as_array().cloned().unwrap_or_default() {
            let Some(id) = sess["id"].as_str().filter(|i| !i.is_empty()) else { continue };
            if sess["archived"].as_bool() == Some(true) { continue; }
            if sess["isPrimary"].as_bool() == Some(true) { continue; }
            let title = sess["title"].as_str().unwrap_or("").trim().to_string();
            if title == "Main chat" { continue; }
            if !seen.insert(id.to_string()) { continue; }
            let url = format!("https://muse.ai/thread/{id}");
            let name = if title.is_empty() { id.to_string() } else { title };
            tasks.push(Task { id: id.to_string(), name, kind: TaskKind::Side, url: Some(url) });
        }
        Ok(tasks)
    }

    /// Bind the addressed session; do NOT navigate. History/send go
    /// by session_id through the borrowed connection, so opening is
    /// instant even while the page shows another chat (or is still
    /// rebooting after an earlier navigation — the v0.3.109 timeout:
    /// navigate -> runtime missing -> verify retry -> 25 s). The
    /// remote page is synced asynchronously for April's direct use.
    async fn open_task(&self, task: &Task) -> Result<()> { self.open_task_following(task, true).await }

    /// Bind the addressed session; push the remote page only when
    /// the USER opened it (`follow`) or a background write needs
    /// the page for completion tracking (ask/send pass
    /// follow = !tracks_non_current_sessions = true for muse, so
    /// they follow exactly as before; decide/older pass false).
    async fn open_task_following(&self, task: &Task, follow: bool) -> Result<()> {
        let bound = normalize_open(task)?;
        let url = bound.url.clone().unwrap_or_else(|| HOME.into());
        *self.current.lock() = Some(bound);
        if follow { self.sync_page_async(url); }
        Ok(())
    }

    /// Non-current completion (busy/idle for a thread the page is
    /// not showing) is not yet verified on a real account
    /// (issue #13 #18): muse ask/send keep following the page.
    fn tracks_non_current_sessions(&self) -> bool { false }

    async fn send(&self, text: &str) -> Result<Option<String>> {
        if text.trim().is_empty() {
            bail!("muse: 附件发送方法未确认，暂不支持只发附件（文本发送走 chat.stream）");
        }
        let act = self.activity().await.unwrap_or_default();
        if let Some(b) = &act.blocked { bail!("muse: 无法发送——{b}"); }
        // Address the bound session explicitly. Main: no sessionId,
        // api.js resolves the primary session.
        let mut req = json!({"op": "send", "text": text});
        if let Some(id) = self.addressed_session_id().await { req["sessionId"] = json!(id); }
        let v = self.api_write(req).await?;
        // chat.stream result is definitive (message_id); no composer
        // polling, and no retry that could double-send.
        let mid = v["messageId"].as_str().unwrap_or("");
        if mid.is_empty() {
            bail!("muse: chat.stream 未返回 message_id，发送结果未知（不要重发，先看转录确认）");
        }
        // History ids are hash_id(native id); report in that space.
        Ok(Some(hash_id(mid)))
    }

    async fn read_state(&self, user_text: &str, boundary: Option<&AskBoundary>, sent_id: Option<&str>) -> Result<PageState> {
        // history_messages is a fresh gateway fetch every call (no
        // cache): fresh=true. Activity error = unknown, not idle.
        let (msgs, _) = self.history_messages().await?;
        let (saw_user, after_user, len, approval) = state_after(&msgs, user_text, boundary, sent_id);
        // Unknown activity (bound session not on the page, no
        // recent delta) propagates as activity_known=false:
        // wait_reply must not count it as quiet/idle.
        let (busy, activity_known) = match self.activity().await {
            Ok(act) => (act.busy, act.known),
            Err(_) => (false, false),
        };
        let sig = msgs.last().map(|m| format!("{}|{}|{}", msgs.len(), m.id, m.text.len())).unwrap_or_default();
        Ok(PageState {
            url: self.base().url().await.unwrap_or_default(),
            saw_user,
            after_user,
            len,
            busy,
            approval,
            fresh: true,
            activity_known,
            sig,
            tail_id: msgs.last().map(|m| m.id.clone()),
            count: msgs.len(),
        })
    }

    /// Borrowed-connection probe. `task` is the ADDRESSED session
    /// (bound by open_task) when set — read/verify compare against it,
    /// and history reads that session regardless of what the page
    /// shows. The remote page's own session is current_task()'s job
    /// (sidebar ring), kept separate so neither hijacks the other.
    async fn probe(&self) -> Result<Probe> {
        let v = self.api_poll(self.scoped_req("probe")).await?;
        let task = match self.bound() {
            Some(t) => Some(t),
            None => {
                let url = v["url"].as_str().unwrap_or("").to_string();
                if let Some(id) = url_identity(&url) {
                    let title = v["titles"][&id].as_str().unwrap_or("").trim().to_string();
                    let name = if title.is_empty() { url.clone() } else { title };
                    Some(Task { id, name, kind: TaskKind::Side, url: Some(url) })
                } else if crate::util::url_host(&url).as_deref() == Some("muse.ai") {
                    Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) })
                } else { None }
            }
        };
        Ok(Probe {
            task,
            activity: Self::activity_from(&v["activity"]),
            signature: v["sig"].as_str().unwrap_or("").to_string(),
        })
    }

    async fn signature(&self) -> Result<String> {
        let v = self.api_poll(self.scoped_req("probe")).await?;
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
        { let mut l=self.history_limit.lock(); *l=(*l*2).min(2000); }
        let (msgs, _) = self.history_messages().await?;
        Ok(msgs.len() > before)
    }

    async fn shows_task(&self, task: &Task) -> Result<bool> {
        Ok(match self.bound() {
            Some(b) => bound_matches(&b, task),
            None => {
                let url = self.base().url().await.unwrap_or_default();
                self.shows_task_with(&url, task).await?
            }
        })
    }
    /// Strict identity only: side task matches by thread id (url or id),
    /// never by name alone.
    async fn shows_task_with(&self, url: &str, task: &Task) -> Result<bool> {
        if let Some(b) = self.bound() { return Ok(bound_matches(&b, task)); }
        Ok(match task.kind {
            TaskKind::Main => url_identity(url).is_none() && crate::util::url_host(url).as_deref() == Some("muse.ai"),
            _ => match (task_identity(task), url_identity(url)) {
                (Some(want), Some(page_id)) => want == page_id,
                _ => false,
            },
        })
    }

    async fn download_attachment(&self, _task: &Task, _attachment_name: &str) -> Result<DownloadedFile> {
        bail!("muse: 附件下载方法未确认（DOM 下载已删），暂不支持；可在 muse 页面里下载")
    }

    async fn stop(&self) -> Result<()> {
        bail!("muse: 停止生成的方法未确认（DOM 已删），暂不支持；可在 muse 页面里停止")
    }

    async fn upload_files(&self, _task: &Task, _paths: &[String]) -> Result<()> {
        bail!("muse: 附件上传方法未确认（DOM 已删），暂不支持；文本发送不受影响")
    }

    async fn decide(&self, task: &Task, _message_id: &str, option: &str) -> Result<String> {
        let label = option.trim().to_string();
        if label.is_empty() { bail!("muse: 选项不能为空"); }
        // approve/deny literals need the option list / approval decide
        // method, neither observed via the borrowed connection yet.
        if label.eq_ignore_ascii_case("approve") || label.eq_ignore_ascii_case("deny") {
            bail!("muse: 审批 decide 方法未确认，不能用 approve/deny；选择卡请传选项原文");
        }
        // Characterised: decide is id-addressed (history validation
        // + chat.stream to this session) and needs no completion
        // tracking, so it never drags the page — unlike ask/send.
        if !self.shows_task(task).await? { self.open_task_following(task, false).await?; }
        // Validate against the pending card in THIS session (same
        // last-card-unselected rule ask uses): stale/selected cards,
        // repeat picks and invalid options error instead of sending
        // stray text.
        let (msgs, _) = self.history_messages().await?;
        validate_decide(&msgs, _message_id, &label)?;
        // Observed widget-option flow sends the option text via
        // chat.stream; do exactly that, addressed to this session.
        let mut req = json!({"op": "decide", "text": label});
        if task.kind != TaskKind::Main {
            let id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id，无法 decide", task.name))?;
            req["sessionId"] = json!(id);
        }
        let v = self.api_write(req).await?;
        if v["messageId"].as_str().unwrap_or("").is_empty() {
            bail!("muse: decide 的 chat.stream 未返回 message_id，结果未知（不要重复点，先看转录确认）");
        }
        Ok(label)
    }

    async fn last_messages(&self, _n: usize) -> Result<Vec<String>> {
        let tx = self.read_transcript().await?;
        Ok(vec![tx.messages.iter().rev().take(3).map(|m| m.text.clone()).collect::<Vec<_>>().join("\n")])
    }

    fn caps(&self) -> Caps {
        // Only borrowed-connection-confirmed writes. rename/archive/
        // unarchive/stop methods are unobserved; caps off hides their
        // console entries instead of offering DOM-era buttons that fail.
        // create is OFF too (issue #12 review): chat.stream without a
        // session_id may land the first message on Main and cannot be
        // recalled; until the create semantics are confirmed on a real
        // account, no entry point may offer it.
        Caps { del: true, ..Caps::default() }
    }

    async fn create_task(&self, _first_text: &str) -> Result<Task> {
        bail!("muse: 新建会话已关闭（新建语义未确认，无 session_id 发送可能误发到 Main chat 且不可撤回）；请在 muse 页面新建")
    }

    async fn rename_task(&self, _task: &Task, _name: &str) -> Result<()> {
        bail!("muse: 重命名方法未确认（DOM 已删），暂不支持；可在 muse 页面里改名")
    }

    async fn archive_task(&self, _task: &Task) -> Result<()> {
        bail!("muse: 归档方法未确认（DOM 已删），暂不支持；可在 muse 页面里归档")
    }

    async fn unarchive_task(&self, _task: &Task) -> Result<()> {
        bail!("muse: 恢复归档方法未确认（DOM 已删），暂不支持；可在 muse 页面里恢复")
    }

    async fn delete_task(&self, task: &Task) -> Result<()> {
        if task.kind == TaskKind::Main { bail!("Main chat 不能删除"); }
        let id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id，无法删除", task.name))?;
        self.ensure_ready().await?;
        // session.delete result {deleted,root_agent_id,session_id} was
        // observed; params were not — session_id is the result's own key
        // name. Verify against sessions.list afterwards either way.
        let v = self.api(json!({"op": "delete", "sessionId": id})).await?;
        if v["deleted"].as_bool() != Some(true) {
            bail!("muse: session.delete 未确认删除「{}」", task.name);
        }
        let still = self.list_tasks().await.map(|tasks| tasks.iter().any(|t| t.id == id)).unwrap_or(false);
        if still { bail!("muse: 删除后列表里还有「{}」（session.delete 返回 deleted 但列表未消失）", task.name); }
        if self.bound().as_ref().and_then(task_identity).as_deref() == Some(id.as_str()) {
            *self.current.lock() = None;
        }
        if url_identity(&self.base().url().await.unwrap_or_default()).as_deref() == Some(id.as_str()) {
            self.sync_page_async(HOME.into());
        }
        Ok(())
    }
}

/// Decide validation against the session's pending card — the same
/// pending_card rule ask's read_state applies to this round, so a
/// card ask reports is exactly a card decide accepts (and a selected
/// history card is neither).
fn validate_decide(msgs: &[TranscriptMessage], message_id: &str, label: &str) -> Result<()> {
    match pending_card(msgs.iter()) {
        Some(c) if !message_id.is_empty() && c.message_id != message_id => {
            bail!("muse: 选择卡已过期（message_id 不匹配），刷新转录确认")
        }
        Some(c) if !c.options.iter().any(|o| o == label) => bail!("muse: 选项不在当前选择卡中：{label}"),
        None => bail!("muse: 当前会话没有待处理的选择卡"),
        _ => Ok(()),
    }
}

/// Normalize an open target into the bound task: Main binds synthetic,
/// a side chat must carry its thread id (identity, name display-only).
fn normalize_open(task: &Task) -> Result<Task> {
    if task.kind == TaskKind::Main {
        return Ok(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) });
    }
    let id = task_identity(task).ok_or_else(|| anyhow::anyhow!(
        "muse: 任务「{}」没有 thread id（id={} url={:?}），无法按 id 打开；请刷新任务列表", task.name, task.id, task.url))?;
    Ok(Task { id: id.clone(), name: task.name.clone(), kind: TaskKind::Side, url: Some(format!("https://muse.ai/thread/{id}")) })
}

/// Session id to address given the bound task (None bound = page URL).
/// Bound Main -> None (api.js resolves the primary session_id).
fn addressed_id(bound: Option<&Task>, page_url: &str) -> Option<String> {
    match bound {
        Some(t) if t.kind == TaskKind::Main => None,
        Some(t) => task_identity(t),
        None => url_identity(page_url),
    }
}

fn is_poll_op(op: &str) -> bool { matches!(op, "activity" | "probe" | "ping") }
fn is_write_op(op: &str) -> bool { matches!(op, "send" | "decide" | "delete" | "create") }

/// executeScript itself hung (frozen/sleeping renderer): the eval
/// never returned. A queued deadline expiry is NOT this — the page
/// was never contacted — and neither is a page-side gateway timeout
/// (api.js answered, so the renderer is alive).
fn eval_timeout_error(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    if m.contains("queued:") || m.contains("page not contacted") { return false; }
    m.contains("timeout: timed out")
        || m.contains("timed out after")
        || m.contains("eval abandoned by hub deadline")
}

/// The page answered (api.js error value): renderer is alive, so any
/// eval-timeout streak is over. Transport failures carry the budget
/// segment api_once adds around browse errors.
fn page_responded(msg: &str) -> bool {
    msg.starts_with("muse api ") && !msg.contains("预算")
}

fn runtime_not_found(msg: &str) -> bool {
    msg.contains("gateway runtime not found")
}

fn breaker_ms_for_streak(streak: u64) -> u64 {
    // Short first steps (April 2026-12-25: SW start -> debugger
    // attach took 3m07s; recovery itself 504 ms). Poll evals are
    // single-flight and breaker-gated, so 2 s/5 s cannot stack
    // evals, and streak 3 (recovery threshold) is reached in
    // ~15 s of hung polls instead of ~35 s. Threshold stays 3:
    // no earlier attach, no误 attach on a single slow eval.
    match streak {
        0 | 1 => 2_000,
        2 => 5_000,
        3 => 20_000,
        4 => 40_000,
        _ => 60_000,
    }
}

fn recovery_error_text(v: &Value) -> String {
    let code = v["error"]["code"].as_str().unwrap_or("unknown");
    let message = v["error"]["message"].as_str().unwrap_or("no detail");
    format!("{code}: {message}")
}

fn command_outcome(v: &Value, method: &str) -> &'static str {
    let cmds: Vec<&Value> = v["commands"].as_array()
        .map(|a| a.iter().filter(|c| c["method"].as_str() == Some(method)).collect())
        .unwrap_or_default();
    if cmds.is_empty() { return "not_attempted"; }
    if cmds.iter().any(|c| c["ok"].as_bool() == Some(true)) { return "ok"; }
    if cmds.iter().all(|c| c["unsupported"].as_bool() == Some(true)) { return "unsupported"; }
    "error"
}

/// One debugger recovery attempt, single-flight + 60 s cooldown per
/// adapter. Always returns a structured result (never Err) so callers
/// can fold it into the original error without losing it.
async fn run_debugger_recovery(ctx: AdapterContext, health: Arc<Mutex<MuseHealth>>,
    reason: &str, trigger_count: u64, op: &str) -> Value {
    {
        let mut h = health.lock();
        let now = std::time::Instant::now();
        if h.recovery_running {
            (ctx.log)(format!("op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result=skipped stage=already_running", ctx.site, op, reason, trigger_count));
            return json!({"recovered": false, "skipped": true, "stage": "already_running",
                "error": {"code": "recovery_running", "message": "debugger recovery already running"}});
        }
        if h.last_debugger_recovery
            .is_some_and(|t| now.duration_since(t) < RECOVERY_COOLDOWN) {
            (ctx.log)(format!("op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result=skipped stage=cooldown", ctx.site, op, reason, trigger_count));
            return json!({"recovered": false, "skipped": true, "stage": "cooldown",
                "error": {"code": "recovery_cooldown", "message": "debugger recovery cooldown"}});
        }
        h.recovery_running = true;
        h.last_debugger_recovery = Some(now);
        // Polls answer stale while recovery runs instead of stacking
        // evals behind the attach/reload.
        h.breaker_until = Some(now + std::time::Duration::from_secs(45));
    }
    let t0 = std::time::Instant::now();
    let probe = |wait_ms: u64| {
        ctx.pages.render_with("muse/api",
            &[("req", json!({"op": "ping", "waitMs": wait_ms}).to_string())])
            .unwrap_or_default()
    };
    let result = ctx.browse.recover_runtime(
        &ctx.tab_id, reason, trigger_count, &probe(4_000), &probe(8_000)).await;
    let v = match result {
        Ok(v) => v,
        Err(e) => json!({"recovered": false, "stage": "request",
            "attach": "failed", "commands": [], "probes": [], "reload": false,
            "detach": "not_needed",
            "error": {"code": crate::browse::error_code(&e).unwrap_or_else(|| "internal".into()),
                      "message": e.to_string()}}),
    };
    let recovered = v["recovered"].as_bool() == Some(true);
    {
        let mut h = health.lock();
        h.recovery_running = false;
        if recovered {
            h.timeout_streak = 0;
            h.breaker_until = None;
        } else if let Some(last) = h.last_debugger_recovery {
            // Stay in breaker until the cooldown ends: no eval storm
            // against a page recovery just failed to revive.
            h.breaker_until = Some(last + RECOVERY_COOLDOWN);
        }
    }
    // State propagation (April 2026-12-25 22:04): recovery cleared
    // this adapter's breaker, but Sessions still held snapshot
    // retry-throttle/backoff and the console still held the failed
    // task-list error, so hub kept showing muse unavailable while
    // the page had recovered. Publish the transition: Sessions
    // clears throttle + fresh-probes/list, console reloads tasks.
    // A failed recovery publishes too (status refresh only; no
    // throttle clearing, so availability is never faked).
    if let Some(bus) = &ctx.bus {
        bus.page_event(&ctx.site,
            if recovered { "recovered" } else { "recovery_failed" }, None);
    }
    let tab = &v["tab"];
    let field = |k: &str| match &tab[k] {
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        _ => "unknown".to_string(),
    };
    (ctx.log)(format!(
        "op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result={} stage={} attach={} lifecycle={} focus={} reload={} probe={} detach={} discarded={} frozen={} active={} lastAccessed={} ms={}{}",
        ctx.site, op, reason, trigger_count,
        if recovered { "recovered" } else if v["skipped"].as_bool() == Some(true) { "skipped" } else { "failed" },
        v["stage"].as_str().unwrap_or(""),
        v["attach"].as_str().unwrap_or(""),
        command_outcome(&v, "Page.setWebLifecycleState"),
        command_outcome(&v, "Emulation.setFocusEmulationEnabled"),
        v["reload"].as_bool().unwrap_or(false),
        if v["probes"].as_array().is_some_and(|a| a.iter().any(|p| p["ok"].as_bool() == Some(true))) { "ok" } else { "failed" },
        v["detach"].as_str().unwrap_or(""),
        field("discarded"), field("frozen"), field("active"), field("lastAccessed"),
        t0.elapsed().as_millis(),
        v["error"]["code"].as_str().map(|c| format!(" error_code={c}")).unwrap_or_default(),
    ));
    v
}

/// api.js marker for "runtime never created, reload required" —
/// distinct from idle-release (wakeable) and still-booting (poll).
fn runtime_never_created(err: &str) -> bool {
    err.contains("runtimeState=never-created")
}

fn bound_matches(bound: &Task, task: &Task) -> bool {
    if task.kind == TaskKind::Main { return bound.kind == TaskKind::Main; }
    bound.kind != TaskKind::Main
        && matches!((task_identity(bound), task_identity(task)), (Some(a), Some(b)) if a == b)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn side(id: &str, name: &str) -> Task {
        Task { id: id.into(), name: name.into(), kind: TaskKind::Side, url: Some(format!("https://muse.ai/thread/{id}")) }
    }
    #[test]
    fn open_binds_by_id_without_navigation() {
        // v0.3.109 regression: open navigated the page, the gateway
        // runtime was missing during verify, retry burned 25 s. Open
        // now only binds; history/send address the bound session_id
        // even while the page shows another chat.
        let deploy = side("d2d0f334-0000-4000-8000-000000000000", "Deploy updated Cloudflare worker");
        let bound = normalize_open(&deploy).unwrap();
        assert_eq!(addressed_id(Some(&bound), "https://muse.ai/").as_deref(), Some("d2d0f334-0000-4000-8000-000000000000"));
        assert!(bound_matches(&bound, &deploy));
        assert!(!bound_matches(&bound, &side("003819dd-0000-4000-8000-000000000000", "Fix Word")));
        // Renamed since listing: identity still matches.
        assert!(bound_matches(&bound, &side("d2d0f334-0000-4000-8000-000000000000", "Renamed")));
    }
    #[test]
    fn open_main_and_unbound_addressing() {
        let main = Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) };
        let bound = normalize_open(&main).unwrap();
        // Bound Main addresses primary even if the page shows a thread.
        assert_eq!(addressed_id(Some(&bound), "https://muse.ai/thread/abc"), None);
        assert!(bound_matches(&bound, &main));
        // Unbound falls back to the page's own thread.
        assert_eq!(addressed_id(None, "https://muse.ai/thread/abc").as_deref(), Some("abc"));
        assert_eq!(addressed_id(None, HOME), None);
    }
    #[test]
    fn never_created_marker_gates_reload_retry() {
        // April 2026-12-25 14:42: INIT config object, activeRuntime
        // undefined, wakeAttempts=27 — reload is the only self-heal.
        assert!(runtime_never_created("muse api list 失败：gateway runtime not found (runtimeState=never-created; activeRuntime=undefined)"));
        // April 2026-12-25 21:31: pageAge 7 h hidden, early-state
        // global cleared (earlyState=null), wakeAttempts=247 — api.js
        // now marks this shape too; hub reload+retry is the heal.
        assert!(runtime_never_created("muse api list 失败（6.2s）：gateway runtime not found (runtimeState=never-created; activeRuntime=undefined earlyState=null pageAgeMs=25408753 visibility=hidden wakeAttempts=247; hub reload required)"));
        assert!(!runtime_never_created("gateway runtime not found (activeRuntime=null)"));
        assert!(!runtime_never_created("chat.stream timed out"));
    }
    #[test]
    fn debugger_recovery_trigger_classification_and_write_safety() {
        // Hung renderer (April 2026-12-25 21:42 log): executeScript
        // itself timed out at cap, no runtime error ever returned.
        assert!(eval_timeout_error(
            "muse api activity 失败（3.5s，预算 3s）：eval: timeout: timed out after 3500 ms waiting for page (eval)"));
        assert!(eval_timeout_error("eval: timeout: eval abandoned by hub deadline"));
        // Queued deadline: page never contacted, not a hung renderer.
        assert!(!eval_timeout_error(
            "eval: queued: deadline expired before eval was sent (queue: holder=eval); page not contacted"));
        // Business/login/parameter errors never trigger attach.
        assert!(!eval_timeout_error("muse api send 失败（1.0s）：chat.stream failed: unauthorized"));
        assert!(!eval_timeout_error("muse api list 失败（0.5s）：invalid params"));
        assert!(page_responded("muse api send 失败（1.0s）：chat.stream failed"));
        assert!(!page_responded("muse api send 失败（30.0s，预算 30s）：eval: timeout: timed out"));
        // Runtime-not-found is the pre-gateway proof that makes a
        // write retry safe; a timeout is not.
        assert!(runtime_not_found("muse api send 失败：muse api: gateway runtime not found"));
        assert!(!runtime_not_found("muse api send 失败：chat.stream timed out"));
        assert!(is_write_op("send") && is_write_op("decide") && is_write_op("delete"));
        assert!(!is_write_op("list") && !is_write_op("history"));
        assert!(is_poll_op("activity") && is_poll_op("probe") && is_poll_op("ping") && !is_poll_op("list"));
        // Circuit breaker backoff: polls stop stacking, capped at 60 s.
        assert_eq!(breaker_ms_for_streak(1), 2_000);
        assert_eq!(breaker_ms_for_streak(2), 5_000);
        assert_eq!(breaker_ms_for_streak(3), 20_000);
        assert_eq!(breaker_ms_for_streak(99), 60_000);
        assert_eq!(EVAL_TIMEOUT_RECOVERY_THRESHOLD, 3);
    }
    #[test]
    fn open_side_without_id_errors() {
        let t = Task { id: "Deploy".into(), name: "Deploy".into(), kind: TaskKind::Side, url: None };
        assert!(normalize_open(&t).is_err());
    }

    fn card_msg(id: &str, selected: Option<&str>) -> TranscriptMessage {
        TranscriptMessage { id: id.into(), role: "assistant".into(), text: "选哪个？".into(),
            approval: Some(ApprovalRequest { kind: ApprovalKind::Choice, message_id: id.into(),
                summary: "选哪个？".into(), options: vec!["方案 A".into(), "方案 B".into()],
                selected: selected.map(String::from), yes_option: "方案 A".into(), no_option: "方案 B".into() }),
            ..Default::default() }
    }
    #[test]
    fn decide_uses_same_pending_card_rule_as_ask() {
        // Selected history card: not pending for decide either.
        let old = vec![card_msg("past", Some("方案 A"))];
        assert!(validate_decide(&old, "past", "方案 A").is_err());
        // New unselected card after the selected one: pending.
        let new = vec![card_msg("past", Some("方案 A")), card_msg("new", None)];
        assert!(validate_decide(&new, "new", "方案 B").is_ok());
        // Stale id / invalid option still rejected.
        assert!(validate_decide(&new, "past", "方案 B").is_err());
        assert!(validate_decide(&new, "new", "方案 C").is_err());
        // Earlier unselected behind a selected later card: not pending.
        let buried = vec![card_msg("early", None), card_msg("late", Some("方案 A"))];
        assert!(validate_decide(&buried, "early", "方案 A").is_err());
        // Cross-round (issue #12 item 6): old unselected card, then a
        // new user question + assistant answer — decide(old) rejects
        // even with the right option; a card in the current round ok.
        let user = |id: &str, text: &str| TranscriptMessage { id: id.into(), role: "user".into(), text: text.into(), ..Default::default() };
        let crossed = vec![user("u1", "q1"), card_msg("old", None), user("u2", "new question"),
            TranscriptMessage { id: "a2".into(), role: "assistant".into(), text: "answer".into(), ..Default::default() }];
        assert!(validate_decide(&crossed, "old", "方案 A").is_err(), "cross-round card expired");
        assert!(validate_decide(&crossed, "", "方案 A").is_err(), "omitted id finds no pending card either");
        let mut current = crossed.clone();
        current.push(card_msg("cur", None));
        assert!(validate_decide(&current, "cur", "方案 A").is_ok(), "current-round card decidable");
        assert!(validate_decide(&current, "old", "方案 A").is_err());
    }
    #[tokio::test]
    async fn muse_create_cap_off_and_create_task_errors() {
        let dir = std::env::temp_dir().join(format!("ab-muse-caps-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ctx = AdapterContext {
            bus: None,
            browse: Arc::new(crate::browse::Browse::new("http://127.0.0.1:1".into(), String::new(), None, false, Arc::new(|_| {}))),
            pages: crate::pages::Pages::load(&dir).unwrap(),
            group: "g".into(), browser: None, site: "muse".into(), tab_id: "muse".into(),
            log: Arc::new(|_| {}),
        };
        let a = MuseAdapter::new(ctx);
        let caps = a.caps();
        assert!(!caps.create && !caps.upload && !caps.download && caps.del, "{caps:?}");
        let err = a.create_task("new chat please").await.unwrap_err().to_string();
        assert!(err.contains("已关闭") && err.contains("Main"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
