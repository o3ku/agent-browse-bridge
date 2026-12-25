//! hark.com adapter — pure API version (2026-12-25, April: one scheme
//! executed to the extreme, no DOM fallback). All operations are
//! page-internal fetch REST calls (page/hark/api.js) using the signed-in
//! page's own session; the DOM adapter and page/hark/*.js scrapers are
//! deleted. API failures surface as errors, never silent degradation.
//! Endpoint shapes from the 2026-12-25 probe logs: conversations
//! list/create/rename/delete, messages/history, messages/send,
//! conversations/status, files presign -> S3 PUT -> finalize.
use crate::adapter::{safe_file_name, AdapterContext, Base, Caps, NavSync, Probe, SiteAdapter};
use crate::types::*;
use anyhow::{anyhow, bail, Result};
use async_trait::async_trait;
use base64::Engine;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::sync::Arc;

const CHAT: &str = "https://hark.com/chat";

pub struct HarkAdapter {
    pub ctx: AdapterContext,
    /// Conversation the hub is currently addressing (open_task/send/read).
    current: Mutex<Option<Task>>,
    /// Attachments uploaded via the API, consumed by the next send.
    pending: Mutex<Vec<Value>>,
    /// Older-history cursor from the last history page (load_older).
    older: Mutex<Option<(String, i64)>>,
    has_more: Mutex<bool>,
    /// Messages accumulated across load_older pages, oldest first.
    accumulated: Mutex<Vec<TranscriptMessage>>,
    /// Async page-sync state: generation (newer open / manual
    /// navigation cancels older), coalescing, pending target.
    nav: Arc<NavSync>,
    /// Last history page per conversation (throttle + 429 stale serve).
    hist_cache: Mutex<std::collections::HashMap<String, HistCache>>,
    /// After a 429, no history request until this instant.
    hist_backoff_until: Mutex<Option<std::time::Instant>>,
    /// Global history budget gate: single-flight across ALL callers
    /// (open pre-read + final read, console busy poll, wait_reply
    /// read_state at poll_ms, load_older) — concurrent callers merge
    /// onto one fetch and re-check the cache after acquiring.
    hist_gate: tokio::sync::Mutex<()>,
    /// Last actual history fetch (any conversation): global spacing.
    hist_last_fetch: Mutex<Option<std::time::Instant>>,
    /// Sleep health (April 2026-12-25 hark evals hung 4-17 s after a
    /// 9 ms false-healthy startup): timeout streak + poll circuit
    /// breaker + debugger recovery, mirroring muse.
    health: Arc<Mutex<HarkHealth>>,
}
#[derive(Default)]
struct HarkHealth {
    timeout_streak: u64,
    breaker_until: Option<std::time::Instant>,
    last_recovery: Option<std::time::Instant>,
    recovery_running: bool,
    last_status: Option<Value>,
}
const HARK_RECOVERY_THRESHOLD: u64 = 3;
const HARK_RECOVERY_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);
#[derive(Clone)]
struct HistCache {
    at: std::time::Instant,
    msgs: Vec<TranscriptMessage>,
    has_more: bool,
    cursor: Option<(String, i64)>,
}

impl HarkAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(HarkAdapter {
            ctx,
            current: Mutex::new(None),
            pending: Mutex::new(Vec::new()),
            older: Mutex::new(None),
            has_more: Mutex::new(false),
            accumulated: Mutex::new(Vec::new()),
            nav: NavSync::new(),
            hist_cache: Mutex::new(std::collections::HashMap::new()),
            hist_backoff_until: Mutex::new(None),
            hist_gate: tokio::sync::Mutex::new(()),
            hist_last_fetch: Mutex::new(None),
            health: Arc::new(Mutex::new(HarkHealth::default())),
        })
    }
    fn base(&self) -> Base<'_> { Base { ctx: &self.ctx, family: "hark" } }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: CHAT.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }

    /// One API op through page/hark/api.js, per-op budget + segmented
    /// errors (which step, how long) instead of a 120 s eval_long.
    async fn api_ms(&self, req: Value, budget_ms: u64) -> Result<Value> { self.api_ms_lane(req, budget_ms, false).await }
    async fn api_ms_lane(&self, req: Value, budget_ms: u64, heartbeat: bool) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        if is_hark_poll_op(&op) && self.breaker_open() {
            return Ok(self.stale_poll_value(&op));
        }
        match self.api_once_lane(req.clone(), budget_ms, heartbeat).await {
            Ok(v) => { self.note_success(&op, &v); Ok(v) }
            Err(e) => {
                let msg = e.to_string();
                if !eval_timeout_error(&msg) {
                    if page_responded(&msg) { self.note_responded(); }
                    return Err(e);
                }
                let (streak, breaker_ms) = self.note_timeout();
                (self.ctx.log)(format!(
                    "op=hark_eval_circuit site={} hark_op={} streak={} breaker_ms={} result=open",
                    self.ctx.site, op, streak, breaker_ms));
                if streak >= HARK_RECOVERY_THRESHOLD {
                    if is_hark_poll_op(&op) {
                        self.spawn_recovery(streak, &op);
                        return Ok(self.stale_poll_value(&op));
                    }
                    let recovery = run_hark_recovery(
                        self.ctx.clone(), self.health.clone(), streak, &op).await;
                    if recovery["recovered"].as_bool() == Some(true) && !is_hark_write_op(&op) {
                        return match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
                            Ok(v) => { self.note_success(&op, &v); Ok(v) }
                            Err(re) => Err(re),
                        };
                    }
                    if recovery["recovered"].as_bool() == Some(true) {
                        bail!("{e}（debugger 已恢复页面，但写操作结果未知，未自动重发；先看转录确认）");
                    }
                    bail!("{e}（debugger 恢复未成功：{}）", recovery_error_text(&recovery));
                }
                if is_hark_poll_op(&op) { return Ok(self.stale_poll_value(&op)); }
                Err(e)
            }
        }
    }
    fn breaker_open(&self) -> bool {
        let h = self.health.lock();
        h.recovery_running || h.breaker_until.is_some_and(|t| std::time::Instant::now() < t)
    }
    fn stale_poll_value(&self, op: &str) -> Value {
        let h = self.health.lock();
        if op == "ping" {
            json!({"ok": false, "stale": true})
        } else {
            let mut v = h.last_status.clone()
                .unwrap_or_else(|| json!({"statuses": {}, "unread": []}));
            v["stale"] = json!(true);
            v
        }
    }
    fn note_success(&self, op: &str, v: &Value) {
        let mut h = self.health.lock();
        h.timeout_streak = 0;
        h.breaker_until = None;
        if op == "status" || op == "ping" { h.last_status = Some(v.clone()); }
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
    fn spawn_recovery(&self, streak: u64, op: &str) {
        let ctx = self.ctx.clone();
        let health = self.health.clone();
        let op = op.to_string();
        tokio::spawn(async move { run_hark_recovery(ctx, health, streak, &op).await; });
    }
    async fn api_once_lane(&self, req: Value, budget_ms: u64, heartbeat: bool) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let t0 = std::time::Instant::now();
        let raw = if heartbeat {
            self.ctx.browse.eval_heartbeat(&self.ctx.tab_id, &js, budget_ms).await
        } else {
            self.ctx.browse.eval_timeout(&self.ctx.tab_id, &js, budget_ms).await
        }
            .map_err(|e| anyhow!("hark api {op} 失败（{:.1}s，预算 {}s）：{e}", t0.elapsed().as_secs_f64(), budget_ms / 1000))?;
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) {
            bail!("hark api {op} 失败（{:.1}s）：{e}", t0.elapsed().as_secs_f64());
        }
        if v.is_null() { bail!("hark api {op}: empty response"); }
        Ok(v)
    }
    async fn api(&self, req: Value) -> Result<Value> { self.api_ms(req, 15_000).await }
    /// Poll ops fail fast under the breaker instead of stacking
    /// 15 s evals behind a sleeping page (April h-7/h-15/h-22).
    async fn api_poll(&self, req: Value) -> Result<Value> { self.api_ms(req, 3_500).await }
    async fn api_long(&self, req: Value) -> Result<Value> { self.api_ms(req, 120_000).await }
    /// Sync the remote page to the bound conversation in the
    /// background (April: hub switching drives the remote session).
    /// Delayed so open's history read queues first; generation-checked
    /// so rapid switching only navigates to the final target. Failure
    /// only logs: addressing by conversation id never depends on it.
    fn sync_page_async(&self, url: String) {
        crate::adapter::spawn_remote_sync(&self.ctx, self.nav.clone(), url);
    }

    fn current_id(&self) -> Result<String> {
        self.current.lock().as_ref().map(|t| t.id.clone())
            .ok_or_else(|| anyhow!("hark: no conversation selected"))
    }

    /// Returns (messages, has_more, cursor, fresh): fresh=false when
    /// the page came from the per-conversation cache or a 429 stale
    /// serve — wait_reply must not count those samples as quiet
    /// (issue #13 item 4).
    async fn history_page(&self, id: &str, before: Option<&(String, i64)>) -> Result<(Vec<TranscriptMessage>, bool, Option<(String, i64)>, bool)> {
        // Global history budget (April v0.3.110: Main chat open still
        // 429). Audit of callers: open_once pre-read + final read,
        // console busy poll (was 3 s vs 3 s cache — borderline, nearly
        // every poll fetched), wait_reply read_state every poll_ms
        // (1.5 s), load_older bypassed the cache entirely, and no
        // single-flight so concurrent callers each fetched. Now: one
        // gate for every history fetch, per-conversation 5 s cache
        // reuse, 2 s global spacing between actual fetches, and 429
        // waits out a short backoff and retries ONCE (log line is the
        // waiting hint) instead of failing the open outright.
        let _gate = self.hist_gate.lock().await;
        let mut retried_429 = false;
        let v = loop {
            if before.is_none() {
                let cached = self.hist_cache.lock().get(id).cloned();
                let backoff_ms = self.hist_backoff_until.lock()
                    .map(|t| t.saturating_duration_since(std::time::Instant::now()).as_millis() as u64).unwrap_or(0);
                match history_decision(cached.as_ref().map(|c| c.at.elapsed().as_millis() as u64), backoff_ms) {
                    HistoryDecision::Cached => {
                        let c = cached.unwrap();
                        return Ok((c.msgs, c.has_more, c.cursor, false));
                    }
                    HistoryDecision::WaitBackoff(ms) => {
                        (self.ctx.log)(format!("{}: hark history 限流退避中，等待约 {}s 后自动重试一次…", self.ctx.site, ms.div_ceil(1000)));
                        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                        retried_429 = true;
                        continue;
                    }
                    HistoryDecision::Fetch => {}
                }
            } else {
                // load_older shares the budget: during backoff it waits
                // the same way instead of hammering past the gate.
                let backoff_ms = self.hist_backoff_until.lock()
                    .map(|t| t.saturating_duration_since(std::time::Instant::now()).as_millis() as u64).unwrap_or(0);
                if backoff_ms > 0 && !retried_429 {
                    (self.ctx.log)(format!("{}: hark history 限流退避中，等待约 {}s 后自动重试一次…", self.ctx.site, backoff_ms.div_ceil(1000)));
                    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                    retried_429 = true;
                }
            }
            // Global spacing between actual fetches (any conversation).
            let spacing = self.hist_last_fetch.lock()
                .map(|t| HIST_GLOBAL_SPACING_MS.saturating_sub(t.elapsed().as_millis() as u64)).unwrap_or(0);
            if spacing > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(spacing)).await;
            }
            let mut req = json!({"op": "history", "id": id});
            if let Some((bid, bts)) = before {
                req["before"] = json!(bid);
                req["beforeCreatedAt"] = json!(bts);
            }
            *self.hist_last_fetch.lock() = Some(std::time::Instant::now());
            match self.api(req).await {
                Ok(v) => break v,
                Err(e) if e.to_string().contains("429") => {
                    *self.hist_backoff_until.lock() = Some(std::time::Instant::now() + std::time::Duration::from_millis(HIST_BACKOFF_MS));
                    if before.is_none() {
                        if let Some(c) = self.hist_cache.lock().get(id).cloned() {
                            (self.ctx.log)(format!("{}: hark history 429，退避并显示缓存", self.ctx.site));
                            return Ok((c.msgs, c.has_more, c.cursor, false));
                        }
                    }
                    if !retried_429 {
                        // No cache (e.g. first Main chat open): wait out
                        // the backoff and retry once, don't fail open.
                        retried_429 = true;
                        (self.ctx.log)(format!("{}: hark history 429，等待约 {}s 后自动重试一次…", self.ctx.site, HIST_BACKOFF_MS.div_ceil(1000)));
                        tokio::time::sleep(std::time::Duration::from_millis(HIST_BACKOFF_MS)).await;
                        continue;
                    }
                    bail!("hark api history 限流（429 Too many chat history reloads），退避重试一次仍限流：{e}");
                }
                Err(e) => return Err(e),
            }
        };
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
                .filter_map(|a| serde_json::from_value::<Attachment>(a).ok()).collect();
            TranscriptMessage {
                id: hash_id(m["id"].as_str().unwrap_or("")),
                role: m["role"].as_str().unwrap_or("assistant").to_string(),
                text: direct_links(m["text"].as_str().unwrap_or("")),
                html: String::new(), time, date, ts, attachments,
                approval: None,
                kind: clean_kind(m["kind"].as_str().unwrap_or("")),
                title: String::new(), reactions: Vec::new(), reply_to: None,
            }
        }).collect();
        let cursor = v["cursor"].as_object().and_then(|c| {
            Some((c["id"].as_str()?.to_string(), c["createdAt"].as_i64().unwrap_or(0)))
        });
        let has_more = v["hasMore"].as_bool().unwrap_or(false);
        if before.is_none() {
            self.hist_cache.lock().insert(id.to_string(), HistCache {
                at: std::time::Instant::now(), msgs: msgs.clone(), has_more, cursor: cursor.clone(),
            });
        }
        Ok((msgs, has_more, cursor, true))
    }
}

#[async_trait]
impl SiteAdapter for HarkAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

    fn note_manual_navigation(&self, url: &str) {
        if self.nav.note_manual(url) {
            (self.ctx.log)(format!("{}: 手动导航到 {url}，取消待执行的 hub 页面同步", self.ctx.site));
        }
    }

    async fn ensure_ready(&self) -> Result<()> {
        self.ctx.browse.ensure_tab(self.tab_opts()).await?;
        let url = self.base().url().await.unwrap_or_default();
        if !url.starts_with("https://hark.com/") {
            self.ctx.browse.navigate(&self.ctx.tab_id, CHAT).await?;
        }
        // Login/API health is the readiness check now (no composer DOM).
        self.api(json!({"op": "ping"})).await?;
        Ok(())
    }

    async fn activity(&self) -> Result<Activity> {
        let v = self.api_poll(json!({"op": "status"})).await?;
        if v["stale"].as_bool() == Some(true) { bail!("hark activity stale (eval circuit breaker open)"); }
        let id = self.current.lock().as_ref().map(|t| t.id.clone());
        // Known only when the status map actually carries the bound
        // conversation: a missing entry is unknown, not idle (a
        // non-current ask must not complete on an absent status).
        let status = id.as_ref().and_then(|i| v["statuses"][i].as_str());
        let busy = status.is_some_and(|s| !s.is_empty() && s != "idle");
        Ok(Activity {
            text: if busy { status.unwrap_or("").to_string() } else { String::new() },
            busy, known: status.is_some() || (id.is_none() && v["statuses"].is_object()),
            blocked: None, awaiting: None,
        })
    }

    async fn recover(&self) -> Result<()> {
        match self.ctx.browse.call("eval", json!({"tab": self.ctx.tab_id, "expression": "document.readyState"}), 8_000).await {
            Ok(_) => Ok(()),
            Err(e) => { if crate::browse::tab_hung(&e) { self.ctx.browse.reopen(self.tab_opts()).await?; } Ok(()) }
        }
    }

    /// Lightweight: one status REST call in-page (also proves the
    /// hark session is still logged in), low eval lane.
    async fn heartbeat(&self) -> Result<Value> {
        match self.api_ms_lane(json!({"op": "ping"}), 3_500, true).await {
            Ok(v) if v["stale"].as_bool() == Some(true) =>
                bail!("hark heartbeat stale (eval circuit breaker open)"),
            other => other,
        }
    }

    /// The conversation the remote page itself shows (sidebar ring),
    /// from its URL — /project/<id> or /chat (Main). The hub-addressed
    /// conversation is probe()'s task; neither hijacks the other.
    async fn current_task(&self) -> Result<Option<Task>> {
        let url = self.base().url().await.unwrap_or_default();
        if crate::util::url_host(&url).as_deref() != Some("hark.com") {
            return Ok(self.current.lock().clone());
        }
        if let Some(id) = url_identity(&url) {
            let name = self.current.lock().as_ref().filter(|t| t.id == id).map(|t| t.name.clone()).unwrap_or_else(|| url.clone());
            Ok(Some(Task { id: id.clone(), name, kind: TaskKind::Project, url: Some(format!("https://hark.com/project/{id}")) }))
        } else {
            Ok(Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(CHAT.into()) }))
        }
    }

    /// One status call: bound task + activity + status-derived
    /// signature. The default probe (current+activity+signature)
    /// fetched full history for the signature on every poll, and
    /// open stacked four of those (~4 s, April's log).
    async fn probe(&self) -> Result<Probe> {
        let bound = self.current.lock().clone();
        let v = self.api_poll(json!({"op": "status"})).await?;
        if v["stale"].as_bool() == Some(true) { bail!("hark probe stale (eval circuit breaker open)"); }
        let id = bound.as_ref().map(|t| t.id.clone());
        let status = id.as_ref().and_then(|i| v["statuses"][i].as_str());
        let busy = status.is_some_and(|s| !s.is_empty() && s != "idle");
        Ok(Probe {
            task: bound,
            activity: Activity { text: if busy { status.unwrap_or("").to_string() } else { String::new() }, busy, known: status.is_some() || (id.is_none() && v["statuses"].is_object()), blocked: None, awaiting: None },
            signature: status_signature(id.as_deref(), status.unwrap_or(""), &v["unread"]),
        })
    }

    async fn list_tasks(&self) -> Result<Vec<Task>> {
        self.ensure_ready().await?;
        let v = self.api(json!({"op": "list"})).await?;
        let main_id = v["mainId"].as_str().map(String::from);
        let mut tasks: Vec<Task> = Vec::new();
        for c in v["conversations"].as_array().cloned().unwrap_or_default() {
            let Some(id) = c["id"].as_str() else { continue };
            if c["archivedAt"].is_string() { continue; }
            let is_main = main_id.as_deref() == Some(id);
            tasks.push(Task {
                id: id.to_string(),
                name: if is_main { "Main chat".into() } else { c["title"].as_str().unwrap_or(id).to_string() },
                kind: if is_main { TaskKind::Main } else { TaskKind::Project },
                url: Some(if is_main { CHAT.into() } else { format!("https://hark.com/project/{id}") }),
            });
        }
        // Main first, then most recently active (list order is the API's).
        tasks.sort_by_key(|t| if t.kind == TaskKind::Main { 0 } else { 1 });
        if tasks.is_empty() { bail!("hark api: conversation list is empty"); }
        Ok(tasks)
    }

    async fn open_task(&self, task: &Task) -> Result<()> { self.open_task_following(task, true).await }

    /// Bind by conversation id and read history by that id; the
    /// remote page is pushed to it only when the USER opened it
    /// (`follow`, PR #14 / issue #13 #7). Background ask/send/
    /// upload/download bind without moving the user's tab: hark
    /// status/history/send are per conversation id. No ensure_ready
    /// ping stack — a dead page surfaces as a segmented history error.
    async fn open_task_following(&self, task: &Task, follow: bool) -> Result<()> {
        // Resolve "main"/name-shaped ids from older hub state via the list.
        let resolved = if task.id.len() == 36 {
            task.clone()
        } else {
            let tasks = self.list_tasks().await?;
            tasks.into_iter().find(|t| t.id == task.id || t.name == task.name || (task.kind == TaskKind::Main && t.kind == TaskKind::Main))
                .ok_or_else(|| anyhow!("hark: conversation \"{}\" not found via API", task.name))?
        };
        let url = if resolved.kind == TaskKind::Main { CHAT.to_string() } else { format!("https://hark.com/project/{}", resolved.id) };
        *self.current.lock() = Some(resolved);
        *self.older.lock() = None;
        *self.has_more.lock() = false;
        self.accumulated.lock().clear();
        self.pending.lock().clear();
        if follow { self.sync_page_async(url); }
        Ok(())
    }

    /// conversations/status + messages/history are keyed by
    /// conversation id: a reply on a conversation the page is not
    /// showing is tracked from the API alone.
    fn tracks_non_current_sessions(&self) -> bool { true }

    async fn send(&self, text: &str) -> Result<Option<String>> {
        let id = self.current_id()?;
        let attachments = std::mem::take(&mut *self.pending.lock());
        if text.trim().is_empty() && attachments.is_empty() {
            bail!("hark: nothing to send");
        }
        let v = self.api(json!({"op": "send", "id": id.clone(), "message": text, "attachments": attachments})).await?;
        self.hist_cache.lock().remove(&id);
        // History ids are hash_id(native id); report in that space.
        Ok(v["messageId"].as_str().filter(|m| !m.is_empty()).map(hash_id))
    }

    async fn read_state(&self, user_text: &str, boundary: Option<&AskBoundary>, sent_id: Option<&str>) -> Result<PageState> {
        let id = self.current_id()?;
        // The pre-send baseline must be a FRESH tail: a cached snapshot
        // could predate an intervening same-text round, which would
        // then fall after the boundary and be mistaken for this one.
        if boundary.is_none() { self.hist_cache.lock().remove(&id); }
        let (msgs, _, _, fresh) = self.history_page(&id, None).await?;
        let (saw_user, after_user, len, approval) = state_after(&msgs, user_text, boundary, sent_id);
        // Activity error = unknown, not idle (issue #13 item 4).
        let (busy, activity_known) = match self.activity().await {
            Ok(act) => (act.busy, act.known),
            Err(_) => (false, false),
        };
        let sig = msgs.last().map(|m| format!("{}|{}", msgs.len(), m.id)).unwrap_or_default();
        Ok(PageState {
            url: format!("https://hark.com/project/{id}"),
            saw_user, after_user, len,
            busy, approval, fresh, activity_known, sig,
            tail_id: msgs.last().map(|m| m.id.clone()),
            count: msgs.len(),
        })
    }

    async fn signature(&self) -> Result<String> {
        Ok(self.probe().await?.signature)
    }

    async fn read_transcript(&self) -> Result<Transcript> {
        let id = self.current_id()?;
        let (msgs, has_more, cursor, _) = self.history_page(&id, None).await?;
        *self.older.lock() = cursor;
        *self.has_more.lock() = has_more;
        let mut all = self.accumulated.lock().clone();
        for m in msgs {
            if !all.iter().any(|x| x.id == m.id) { all.push(m); }
        }
        Ok(Transcript { messages: all, has_more_older: has_more })
    }

    async fn load_older(&self) -> Result<bool> {
        if !*self.has_more.lock() { return Ok(false); }
        let cursor = self.older.lock().clone();
        let Some(cursor) = cursor else { return Ok(false) };
        let id = self.current_id()?;
        let (msgs, has_more, next, _) = self.history_page(&id, Some(&cursor)).await?;
        *self.older.lock() = next;
        *self.has_more.lock() = has_more;
        if msgs.is_empty() { return Ok(false); }
        let mut acc = self.accumulated.lock();
        let mut older: Vec<TranscriptMessage> = msgs.into_iter().filter(|m| !acc.iter().any(|x| x.id == m.id)).collect();
        older.append(&mut acc);
        *acc = older;
        Ok(true)
    }

    async fn shows_task(&self, task: &Task) -> Result<bool> {
        // Strict conversation-id equality. Name matching was the
        // false-showing bug: open reported showing while neither hub
        // nor remote had actually switched (April's log).
        Ok(self.current.lock().as_ref().map(|t| bound_matches(t, task)).unwrap_or(false))
    }

    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile> {
        // Id-addressed history + href fetch: never drag the page.
        if !self.shows_task(task).await? { self.open_task_following(task, false).await?; }
        let tx = self.read_transcript().await?;
        let href = tx.messages.iter().flat_map(|m| m.attachments.iter())
            .find(|a| a.name == attachment_name)
            .and_then(|a| a.href.clone())
            .ok_or_else(|| anyhow!("hark api: attachment \"{attachment_name}\" has no download URL in history"))?;
        let v = self.api_long(json!({"op": "download", "href": href})).await?;
        let mime = v["mime"].as_str().unwrap_or("application/octet-stream").to_string();
        let mut bytes: Vec<u8> = Vec::new();
        loop {
            let c = self.api(json!({"op": "download_chunk", "offset": bytes.len()})).await?;
            let part = base64::engine::general_purpose::STANDARD.decode(c["b64"].as_str().unwrap_or(""))
                .map_err(|e| anyhow!("hark api download chunk decode: {e}"))?;
            bytes.extend_from_slice(&part);
            if c["done"].as_bool() == Some(true) { break; }
            if part.is_empty() { bail!("hark api download interrupted (empty chunk)"); }
        }
        let file_name = safe_file_name(attachment_name, &mime);
        let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let path = std::env::temp_dir().join(format!("ab-dl-{}-{stamp}-{file_name}", std::process::id()));
        std::fs::write(&path, &bytes)?;
        Ok(DownloadedFile { path, file_name, mime })
    }

    async fn upload_files(&self, task: &Task, paths: &[String]) -> Result<()> {
        // Upload is presign/finalize by conversation id: no page follow.
        if !self.shows_task(task).await? { self.open_task_following(task, false).await?; }
        let id = self.current_id()?;
        for path in paths {
            let bytes = std::fs::read(path).map_err(|e| anyhow!("hark upload: cannot read {path}: {e}"))?;
            if bytes.len() > 32 * 1024 * 1024 { bail!("hark upload: {path} over 32 MiB"); }
            let name = std::path::Path::new(path).file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".into());
            let content_type = mime_for(&name);
            // Stage base64 in 256 KiB chunks (eval payload limits), then
            // one api op does presign -> S3 PUT -> finalize in-page.
            let key = format!("up{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
            let b64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
            let init = format!("window.__abHarkUpload = window.__abHarkUpload || {{}}; window.__abHarkUpload[{}] = []; 'ok'", json!(key));
            self.ctx.browse.eval(&self.ctx.tab_id, &init).await?;
            for chunk in b64.as_bytes().chunks(256 * 1024) {
                let s = std::str::from_utf8(chunk).unwrap_or("");
                let js = format!("window.__abHarkUpload[{}].push({}); 'ok'", json!(key), json!(s));
                self.ctx.browse.eval(&self.ctx.tab_id, &js).await?;
            }
            let v = self.api_long(json!({"op": "upload", "id": id, "key": key, "name": name, "contentType": content_type})).await?;
            self.pending.lock().push(v["attachment"].clone());
        }
        Ok(())
    }

    async fn decide(&self, _task: &Task, _message_id: &str, _option: &str) -> Result<String> {
        // Characterised: unsupported, and errors before any bind or
        // navigation — decide never moves the hark page.
        bail!("hark api: approval decide has no observed REST endpoint yet (probe a real approval first)")
    }

    async fn last_messages(&self, _n: usize) -> Result<Vec<String>> {
        let tx = self.read_transcript().await?;
        Ok(vec![tx.messages.iter().rev().take(3).map(|m| m.text.clone()).collect::<Vec<_>>().join("\n")])
    }

    fn caps(&self) -> Caps { Caps { create: true, rename: true, archive: true, del: true, upload: true, download: true, ..Caps::default() } }

    async fn create_task(&self, first_text: &str) -> Result<Task> {
        self.ensure_ready().await?;
        let title: String = if first_text.trim().is_empty() { "New chat".into() } else { first_text.trim().chars().take(40).collect() };
        let v = self.api(json!({"op": "create", "title": title})).await?;
        let id = v["conversationId"].as_str().ok_or_else(|| anyhow!("hark api create: no conversationId"))?.to_string();
        let task = Task { id: id.clone(), name: title, kind: TaskKind::Project, url: Some(format!("https://hark.com/project/{id}")) };
        *self.current.lock() = Some(task.clone());
        if !first_text.trim().is_empty() {
            self.send(first_text.trim()).await?; // sent id unused: create returns the task
        }
        Ok(task)
    }

    async fn rename_task(&self, task: &Task, name: &str) -> Result<()> {
        self.api(json!({"op": "rename", "id": task.id, "title": name})).await?;
        if let Some(cur) = self.current.lock().as_mut() {
            if cur.id == task.id { cur.name = name.to_string(); }
        }
        Ok(())
    }

    async fn archive_task(&self, task: &Task) -> Result<()> {
        self.api(json!({"op": "archive", "id": task.id})).await?;
        Ok(())
    }

    async fn delete_task(&self, task: &Task) -> Result<()> {
        self.api(json!({"op": "delete", "id": task.id})).await?;
        if self.current.lock().as_ref().map(|t| t.id == task.id).unwrap_or(false) {
            *self.current.lock() = None;
        }
        Ok(())
    }
}

fn is_hark_poll_op(op: &str) -> bool { matches!(op, "status" | "ping") }
fn is_hark_write_op(op: &str) -> bool {
    matches!(op, "send" | "create" | "rename" | "archive" | "delete" | "upload")
}
fn eval_timeout_error(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    if m.contains("queued:") || m.contains("page not contacted") { return false; }
    m.contains("timeout: timed out") || m.contains("timed out after")
        || m.contains("eval abandoned by hub deadline")
}
fn page_responded(msg: &str) -> bool {
    msg.starts_with("hark api ") && !msg.contains("预算")
}
fn breaker_ms_for_streak(streak: u64) -> u64 {
    match streak { 0 | 1 => 2_000, 2 => 5_000, 3 => 20_000, 4 => 40_000, _ => 60_000 }
}
fn recovery_error_text(v: &Value) -> String {
    format!("{}: {}", v["error"]["code"].as_str().unwrap_or("unknown"),
        v["error"]["message"].as_str().unwrap_or("no detail"))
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
/// One hark debugger recovery attempt: single-flight + 60 s cooldown,
/// brief lifecycle/focus attach, status-ping probe, reload under
/// attach only if needed, detach. Publishes recovered/recovery_failed
/// so Sessions/console refresh availability (never faked).
async fn run_hark_recovery(ctx: AdapterContext, health: Arc<Mutex<HarkHealth>>,
    trigger_count: u64, op: &str) -> Value {
    {
        let mut h = health.lock();
        let now = std::time::Instant::now();
        if h.recovery_running {
            return json!({"recovered": false, "skipped": true, "stage": "already_running",
                "error": {"code": "recovery_running", "message": "debugger recovery already running"}});
        }
        if h.last_recovery.is_some_and(|t| now.duration_since(t) < HARK_RECOVERY_COOLDOWN) {
            return json!({"recovered": false, "skipped": true, "stage": "cooldown",
                "error": {"code": "recovery_cooldown", "message": "debugger recovery cooldown"}});
        }
        h.recovery_running = true;
        h.last_recovery = Some(now);
        h.breaker_until = Some(now + std::time::Duration::from_secs(45));
    }
    let t0 = std::time::Instant::now();
    let probe = ctx.pages.render_with("hark/api",
        &[("req", json!({"op": "ping"}).to_string())]).unwrap_or_default();
    let result = ctx.browse.recover_runtime(
        &ctx.tab_id, "eval_timeout_streak", trigger_count, &probe, &probe).await;
    let v = match result {
        Ok(v) => v,
        Err(e) => json!({"recovered": false, "stage": "request", "attach": "failed",
            "commands": [], "probes": [], "reload": false, "detach": "not_needed",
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
        } else if let Some(last) = h.last_recovery {
            h.breaker_until = Some(last + HARK_RECOVERY_COOLDOWN);
        }
    }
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
        "op=debugger_recovery site={} hark_op={} reason=eval_timeout_streak trigger_count={} result={} stage={} attach={} lifecycle={} focus={} reload={} probe={} detach={} discarded={} frozen={} active={} lastAccessed={} ms={}{}",
        ctx.site, op, trigger_count,
        if recovered { "recovered" } else if v["skipped"].as_bool() == Some(true) { "skipped" } else { "failed" },
        v["stage"].as_str().unwrap_or(""), v["attach"].as_str().unwrap_or(""),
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

fn mime_for(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "png" => "image/png", "jpg" | "jpeg" => "image/jpeg", "gif" => "image/gif",
        "webp" => "image/webp", "svg" => "image/svg+xml", "pdf" => "application/pdf",
        "txt" => "text/plain", "md" => "text/markdown", "csv" => "text/csv",
        "json" => "application/json", "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

/// Page scripts return `JSON.stringify(...)`; accept both shapes.
pub fn parse_json(raw: serde_json::Value) -> serde_json::Value {
    raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(serde_json::Value::Null)).unwrap_or(raw)
}

/// Strict bound-vs-target identity: conversation id equality only
/// (Main by kind, since its bound id is the real conversation id
/// while callers may still say "main"). Never name equality.
fn bound_matches(bound: &Task, task: &Task) -> bool {
    if task.kind == TaskKind::Main { return bound.kind == TaskKind::Main; }
    bound.kind != TaskKind::Main && bound.id == task.id && task.id.len() == 36
}

/// Probe signature from conversations/status only (no history fetch):
/// busy transitions and unread membership move it, which is what the
/// read-unchanged check needs between full history reads.
fn status_signature(id: Option<&str>, status: &str, unread: &Value) -> String {
    let unread_hit = id.is_some_and(|i| unread.as_array().is_some_and(|a| a.iter().any(|u| u.as_str() == Some(i)
        || u.get("conversationId").and_then(|c| c.as_str()) == Some(i)
        || u.get("id").and_then(|c| c.as_str()) == Some(i))));
    format!("{}|{}|{}", id.unwrap_or(""), status, unread_hit as u8)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn proj(id: &str, name: &str) -> Task {
        Task { id: id.into(), name: name.into(), kind: TaskKind::Project, url: Some(format!("https://hark.com/project/{id}")) }
    }
    #[test]
    fn showing_requires_conversation_id_equality() {
        // April: hark open reported showing twice (~4 s) while hub and
        // remote never switched — name matching must not prove showing.
        let a = proj("aaaaaaaa-0000-4000-8000-000000000000", "Same name");
        let b = proj("bbbbbbbb-0000-4000-8000-000000000000", "Same name");
        assert!(bound_matches(&a, &a));
        assert!(!bound_matches(&a, &b), "same name, different conversation is not showing");
        let main = Task { id: "cccccccc-0000-4000-8000-000000000000".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(CHAT.into()) };
        let main_ref = Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(CHAT.into()) };
        assert!(bound_matches(&main, &main_ref));
        assert!(!bound_matches(&a, &main_ref));
        assert!(!bound_matches(&main, &a));
    }
    #[test]
    fn history_throttle_cache_and_429_backoff() {
        // April: history 429 from busy polling + open retries; still
        // 429 on v0.3.110 Main chat open (no cache, hard failure).
        assert_eq!(history_decision(None, 0), HistoryDecision::Fetch);
        assert_eq!(history_decision(Some(500), 0), HistoryDecision::Cached, "short-term reuse");
        assert_eq!(history_decision(Some(4_999), 0), HistoryDecision::Cached, "per-conversation min interval 5 s");
        assert_eq!(history_decision(Some(5_000), 0), HistoryDecision::Fetch);
        assert_eq!(history_decision(Some(60_000), 8_000), HistoryDecision::Cached, "stale cache during backoff");
        assert_eq!(history_decision(None, 8_000), HistoryDecision::WaitBackoff(8_000), "no cache: wait + retry once, not fail");
    }
    #[test]
    fn history_429_simulated_open_waits_and_retries_once() {
        // Simulate the Main-chat-open sequence against the policy:
        // fetch -> 429 (backoff set, no cache) -> wait -> retry fetch
        // -> success caches -> immediate re-open/poll merges on cache.
        let mut backoff = 0u64;
        let mut cache_age: Option<u64> = None;
        let mut fetches = 0;
        // Attempt 1: fetch, server 429s.
        assert_eq!(history_decision(cache_age, backoff), HistoryDecision::Fetch);
        fetches += 1;
        backoff = HIST_BACKOFF_MS;
        // No cache: must wait the full backoff, not request, not fail.
        assert_eq!(history_decision(cache_age, backoff), HistoryDecision::WaitBackoff(HIST_BACKOFF_MS));
        // After waiting, backoff expires; retry fetch succeeds.
        backoff = 0;
        assert_eq!(history_decision(cache_age, backoff), HistoryDecision::Fetch);
        fetches += 1;
        cache_age = Some(0);
        // Open final read + busy poll + wait_reply inside 5 s: merged.
        for age in [100, 1_500, 3_000, 4_900] {
            assert_eq!(history_decision(Some(age), 0), HistoryDecision::Cached);
        }
        assert_eq!(fetches, 2, "one 429 + one retry, everything else cache");
        // Backoff + wait + retry fits the console 25 s open budget.
        assert!(HIST_BACKOFF_MS < 25_000);
    }
    #[test]
    fn sleep_timeout_classification_breaker_and_write_safety() {
        // April h-7/h-15/h-22: hung evals count; queued/page-not-
        // contacted and page-responded errors do not.
        assert!(eval_timeout_error("hark api list 失败（15.0s，预算 15s）：timeout: timed out after 15000 ms"));
        assert!(eval_timeout_error("eval abandoned by hub deadline"));
        assert!(!eval_timeout_error("queued: claim not confirmed; page not contacted"));
        assert!(!eval_timeout_error("hark api list 失败（0.4s）：HTTP 401"));
        assert!(page_responded("hark api list 失败（0.4s）：HTTP 401"));
        assert_eq!([1, 2, 3, 4, 9].map(breaker_ms_for_streak),
            [2_000, 5_000, 20_000, 40_000, 60_000]);
        assert!(is_hark_poll_op("ping") && is_hark_poll_op("status"));
        assert!(is_hark_write_op("send") && is_hark_write_op("delete"));
        assert!(!is_hark_write_op("history") && !is_hark_write_op("list"),
            "reads may retry after recovery; writes never auto-resend");
    }
    #[test]
    fn status_signature_moves_on_busy_and_unread() {
        let id = "aaaaaaaa-0000-4000-8000-000000000000";
        let idle = status_signature(Some(id), "idle", &json!([]));
        assert_ne!(idle, status_signature(Some(id), "running", &json!([])));
        assert_ne!(idle, status_signature(Some(id), "idle", &json!([id])));
        assert_eq!(idle, status_signature(Some(id), "idle", &json!(["other"])));
    }
}

/// Per-conversation minimum interval between history fetches.
const HIST_MIN_INTERVAL_MS: u64 = 5_000;
/// Global minimum spacing between actual history fetches (any
/// conversation): the 429 is account-level ("too many reloads").
const HIST_GLOBAL_SPACING_MS: u64 = 2_000;
/// 429 backoff: short enough that waiting it out + one retry fits
/// inside the console's 25 s open budget.
const HIST_BACKOFF_MS: u64 = 8_000;

#[derive(Debug, PartialEq, Eq)]
enum HistoryDecision { Fetch, Cached, WaitBackoff(u64) }

/// History budget policy: reuse a page younger than the per-
/// conversation minimum interval; during 429 backoff serve any
/// cache, else wait out the backoff and retry once (never fail an
/// open outright, never request inside the backoff window).
fn history_decision(cache_age_ms: Option<u64>, backoff_remaining_ms: u64) -> HistoryDecision {
    if backoff_remaining_ms > 0 {
        return if cache_age_ms.is_some() { HistoryDecision::Cached } else { HistoryDecision::WaitBackoff(backoff_remaining_ms) };
    }
    match cache_age_ms {
        Some(age) if age < HIST_MIN_INTERVAL_MS => HistoryDecision::Cached,
        _ => HistoryDecision::Fetch,
    }
}
