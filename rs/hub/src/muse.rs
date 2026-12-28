//! muse.ai adapter: borrowed page connection only (2026-12-25).
//! Read AND write go through page/muse/api.js -> the page's own gateway
//! snapshot sendRequest (sessions.list / chat.history / chat.stream /
//! session.delete, confirmed in April's probe logs) + store activity +
//! onEvent tap. No DOM scripts remain for muse and there is no DOM
//! fallback (April: one scheme to the extreme; failures error directly).
//! Methods not yet observed (rename/archive/unarchive/stop/upload/
//! attachment download/approval decide) error explicitly and their caps
//! are off, rather than guessing params at a real account.
use crate::adapter::{AdapterContext, Base, Caps, Lane, NavSync, SiteAdapter};
use crate::browse::{classify_write_error, is_write_unknown, preserve_write_outcome, tab_hung, WriteError};
use crate::heal::PageReload;
use crate::types::*;
use crate::adapter::Probe;
use anyhow::{anyhow, bail, Result};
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
    /// Error-page / freeze reload rate limits (crate::heal).
    heal: Arc<crate::heal::HealState>,
    /// Files landed in the composer through `upload_files` and not yet sent: the next send goes through the
    /// composer (real input, attachments included) instead of chat.stream, whose attachment params are
    /// unobserved. The batch is BOUND to the session it was uploaded for (Main by explicit marker) plus an
    /// operation id (P0-4): a send addressed anywhere else fails closed instead of carrying the files into
    /// the wrong thread, and only a confirmed send (or an entered-but-unknown one, see `send`) clears it.
    staged_files: Mutex<StagedSlot>,
    /// sessions.list `updated_at_ms` per session id (refreshed on every list): the cheap change stamp
    /// that lets `read_transcript` answer an idle thread from `tx_cache` instead of a full chat.history.
    session_stamps: Arc<Mutex<std::collections::HashMap<String, i64>>>,
    /// When sessions.list last refreshed the stamps; a cache hit older than 20 s triggers a background
    /// list refresh so a reply that started and ended between two activity polls shows within ~20 s.
    stamps_at: Arc<Mutex<Option<std::time::Instant>>>,
    stamps_refreshing: Arc<std::sync::atomic::AtomicBool>,
    /// Last transcript per (session id, history limit) with the stamp it was fetched under.
    tx_cache: Mutex<std::collections::HashMap<(String, usize), (Vec<TranscriptMessage>, bool, i64)>>,
}

/// Explicit write/staging target: a side thread by id, or Main by marker
/// (its real session_id is page-side only — the same distinction
/// `write_scope` makes for chat.stream, now shared by staged attachments).
#[derive(Clone, Debug, PartialEq, Eq)]
enum SessionTarget {
    Main,
    Session(String),
}
impl SessionTarget {
    fn describe(&self) -> String {
        match self {
            SessionTarget::Main => "Main chat".to_string(),
            SessionTarget::Session(id) => format!("会话 {id}"),
        }
    }
}

/// One batch of composer-staged files, bound to its upload target.
/// `op_id` identifies the batch so a send only ever clears the batch it
/// actually sent (never a newer one staged in the meantime).
#[derive(Clone, Debug)]
struct StagedFiles {
    target: SessionTarget,
    target_name: String,
    op_id: u64,
    files: Vec<String>,
}
#[derive(Default)]
struct StagedSlot {
    staged: Option<StagedFiles>,
    next_op: u64,
}

/// How a composer send ended, for staged-batch disposition:
/// - `Sent`: message confirmed in history — clear the batch.
/// - `NotEntered`: failed before Enter was pressed (page/target check,
///   fill, box verify) — nothing was submitted, keep the batch so the
///   same target can retry.
/// - `EnteredUnknown`: Enter was pressed (or its dispatch is itself
///   unconfirmed) but no message surfaced — the attachments may already
///   be sent, so the batch is cleared to stop a retry re-sending them;
///   the caller error says so explicitly and tells the user to check
///   the transcript and re-upload only if the message is absent. This
///   is the one failure that clears, and it is never silent.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum StagedOutcome {
    Sent,
    NotEntered,
    EnteredUnknown,
}

/// Apply `outcome` to the batch `op_id`; returns true when it was cleared.
/// A batch staged after the send started (different op_id) is untouched.
fn settle_staged(slot: &mut StagedSlot, op_id: u64, outcome: StagedOutcome) -> bool {
    if outcome == StagedOutcome::NotEntered {
        return false;
    }
    if slot.staged.as_ref().map(|s| s.op_id) == Some(op_id) {
        slot.staged = None;
        true
    } else {
        false
    }
}

/// Fail closed before touching the page when a batch for another target
/// is still staged: uploading now would mix two targets' files in one
/// composer. The staged batch is retained, never silently dropped.
fn check_stageable(slot: &StagedSlot, target: &SessionTarget) -> Result<()> {
    if let Some(s) = &slot.staged {
        if s.target != *target {
            bail!(
                "muse: 已有 {} 个附件暂存在「{}」（{}，op#{}）尚未发送，不能再往{}附加文件——请先切回「{}」把那条消息发出（附件随之清除），再重试本次上传；暂存附件未被丢弃",
                s.files.len(), s.target_name, s.target.describe(), s.op_id, target.describe(), s.target_name
            );
        }
    }
    Ok(())
}

/// Record files that just landed in the target's composer. Same-target
/// uploads extend the pending batch (one send carries them all, keeping
/// the original op_id); a different target is rejected by
/// `check_stageable` semantics even if it appeared mid-upload.
fn record_staged(slot: &mut StagedSlot, target: SessionTarget, target_name: String, files: Vec<String>) -> Result<u64> {
    check_stageable(slot, &target)?;
    if let Some(s) = &mut slot.staged {
        s.files.extend(files);
        return Ok(s.op_id);
    }
    slot.next_op += 1;
    let op_id = slot.next_op;
    slot.staged = Some(StagedFiles { target, target_name, op_id, files });
    Ok(op_id)
}

/// The batch a send to `current` may carry: none staged -> Ok(None)
/// (plain chat.stream send); staged for `current` -> the batch; staged
/// for anywhere else -> fail closed, batch retained. Sending the text
/// without the files, or the files to the wrong thread, are both worse
/// than refusing: the error names the staged target to switch back to.
fn staged_for_send(slot: &StagedSlot, current: &SessionTarget) -> Result<Option<StagedFiles>> {
    match &slot.staged {
        None => Ok(None),
        Some(s) if s.target == *current => Ok(Some(s.clone())),
        Some(s) => bail!(
            "muse: 有 {} 个附件暂存在「{}」（{}，op#{}），与本次发送目标{}不一致，已中止未发送（附件未丢弃、也没有发到错误会话）——请切回「{}」发送以带上附件，或先在「{}」把暂存消息发出后再发这里",
            s.files.len(), s.target_name, s.target.describe(), s.op_id, current.describe(), s.target_name, s.target_name
        ),
    }
}

/// composer_send failure, split by whether Enter may have been pressed:
/// `entered=false` is safe to retry with the staged batch intact;
/// `entered=true` is outcome-unknown and must never auto-retry.
struct ComposerFailure {
    entered: bool,
    error: anyhow::Error,
}
impl From<anyhow::Error> for ComposerFailure {
    fn from(error: anyhow::Error) -> Self {
        ComposerFailure { entered: false, error }
    }
}

#[derive(Default)]
struct MuseHealth {
    claim_epoch: u64,
    timeout_streak: u64,
    /// Consecutive fast (non-timeout) poll failures: a dead tab answered "error page" twice a second
    /// without ever tripping the timeout breaker (2026-12-25 night).
    fast_fail_streak: u64,
    /// Last successful page op: ends the reconnect grace (first success after the handshake).
    last_success: Option<std::time::Instant>,
    breaker_until: Option<std::time::Instant>,
    last_runtime_reload: Option<std::time::Instant>,
    last_debugger_recovery: Option<std::time::Instant>,
    last_debugger_recovery_failure: Option<std::time::Instant>,
    /// Last post-landing boot recovery (own short cooldown: every full navigation of muse needs it).
    last_landing_recovery: Option<std::time::Instant>,
    /// Landing count the last boot ran for: a new landing may boot again at once (2026-12-26 10:29: a
    /// second navigation 3 s after a boot sat in the hub's 15 s gate while the page was never-created).
    last_landing_seq: u64,
    recovery: crate::heal::RecoverySlot,
    /// Consecutive heartbeats that found the gateway disconnected (non-"connecting"): the page's client
    /// gives up after its own retries ("Automatic gateway reconnect attempts exhausted") and only a document
    /// reload brings it back; the debugger recovery cannot (2026-12-27 07:36: list failed instantly for good).
    disconnected_beats: u64,
    /// The sole watch receiver owns the flight; cancellation or unwind closes the sender.
    reconnect_in_flight: Option<tokio::sync::watch::Sender<u64>>,
    /// Confirmed claim epoch and completion time of the last verified proactive attach.
    last_reconnect_attach: Option<(u64, std::time::Instant)>,
    last_activity: Option<Value>,
    last_probe: Option<Value>,
    /// First disconnected heartbeat (any state) of the current outage; a healthy ping clears it. Sustained
    /// long enough with a verified-failed recovery, the gateway has given up: one controlled reload.
    unhealthy_since: Option<std::time::Instant>,
    /// tab.active as the last recovery saw it: a page the user is looking at is never reloaded in the background.
    last_tab_active: Option<bool>,
}

const EVAL_TIMEOUT_RECOVERY_THRESHOLD: u64 = 3;
const RECOVERY_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(60);
const RECOVERY_FAILURE_BACKOFF: std::time::Duration = std::time::Duration::from_secs(300);
/// A hub navigation just landed and the runtime never came up: the debugger boot may repeat this often.
const LANDING_RECOVERY_COOLDOWN: std::time::Duration = std::time::Duration::from_secs(15);
const RECONNECT_GRACE_SECS: u64 = 60;
/// After a debugger recovery on muse: keep the tab attached (focus emulation on) — permanently (2026-12-28,
/// user decision: the "controlled by automated test software" bar staying is preferred over the layout
/// jitter of an attach/detach cycle every window; a 10 min window produced a deterministic drop + re-attach
/// every ~12 min, 3/3 cycles on 2026-12-27 night). Extension 0.4.46 reads >= KEEP_PERMANENT_MS as "until the
/// claim ends / tab goes / user cancels or DevTools / hub gone 2 min"; an older extension caps it to its 30
/// min window. Only the claim ending, the tab going, the user canceling the bar or DevTools end it early.
pub const KEEP_PERMANENT_MS: u64 = 2_147_483_647;
const MUSE_KEEP_ATTACHED_MS: u64 = KEEP_PERMANENT_MS;
/// Poll ops that fail fast this many times in a row open the breaker (same backoff curve as timeouts).
const FAST_FAIL_BREAKER_STREAK: u64 = 3;
/// muse gateway disconnected this long (connecting or error) while a debugger recovery has already been
/// verified failed, in state "error" (not still "connecting"): the page's client has given up and the
/// debugger is attached anyway (permanent keep), so one controlled document reload is the only thing left.
/// 120 s keeps the 2026-12-27 21:33 episode (healthy again 60 s after the failed recovery) untouched.
const GATEWAY_EXHAUSTED_AFTER: std::time::Duration = std::time::Duration::from_secs(120);

impl MuseHealth {
    // A replacement tab must not inherit the old tab's verdict, breaker,
    // cooldown or cached polls. Keep the reconnect worker for its handoff.
    fn select_claim(&mut self, epoch: Option<u64>) -> bool {
        let Some(epoch) = epoch else { return self.claim_epoch == 0 };
        if epoch < self.claim_epoch { return false; }
        if epoch > self.claim_epoch {
            *self = Self { claim_epoch: epoch, reconnect_in_flight: self.reconnect_in_flight.take(), ..Default::default() };
        }
        true
    }
    // Called under the health lock, before spawning. Register + claim for the same connection
    // share the entire flight, even when settling takes longer than the post-success window.
    fn claim_reconnect_attach(&mut self, generation: u64, now: std::time::Instant) -> Option<tokio::sync::watch::Receiver<u64>> {
        if let Some(tx) = &self.reconnect_in_flight {
            let running = *tx.borrow();
            if generation > running { tx.send_replace(generation); }
            if !tx.is_closed() { return None; }
        }
        if self.last_reconnect_attach.is_some_and(|(last, at)| {
            generation < last || (generation == last && now.saturating_duration_since(at) < std::time::Duration::from_secs(3))
        }) { return None; }
        let (tx, rx) = tokio::sync::watch::channel(generation);
        self.reconnect_in_flight = Some(tx);
        self.last_reconnect_attach = None;
        Some(rx)
    }

    // A replacement can win the lock just as the old attempt finishes. Keep the worker for
    // that connection instead of publishing the stale verdict or losing the wake-up.
    fn finish_reconnect_attach(&mut self, generation: u64, recovered: bool, now: std::time::Instant) -> bool {
        if self.claim_epoch > generation && self.reconnect_in_flight.as_ref().is_some_and(|tx| *tx.borrow() == generation) {
            self.reconnect_in_flight = None;
            return true;
        }
        if self.reconnect_in_flight.as_ref().is_none_or(|tx| *tx.borrow() != generation) { return false; }
        self.reconnect_in_flight = None;
        if recovered {
            self.last_reconnect_attach = Some((generation, now));
            self.timeout_streak = 0;
            self.breaker_until = None;
            self.last_debugger_recovery_failure = None;
        }
        true
    }
}

impl MuseAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> { Arc::new(Self::concrete(ctx)) }
    // The concrete adapter: tests call inherent recovery helpers a trait object cannot see.
    fn concrete(ctx: AdapterContext) -> Self {
        MuseAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), current: Mutex::new(None), nav: NavSync::new(), history_limit: Mutex::new(60), last_history_count: Mutex::new(0), health: Arc::new(Mutex::new(MuseHealth::default())), heal: Arc::new(crate::heal::HealState::new()), staged_files: Mutex::new(StagedSlot::default()), session_stamps: Arc::new(Mutex::new(std::collections::HashMap::new())), stamps_at: Arc::new(Mutex::new(None)), stamps_refreshing: Arc::new(std::sync::atomic::AtomicBool::new(false)), tx_cache: Mutex::new(std::collections::HashMap::new()) }
    }
    fn base(&self) -> Base<'_> {
        Base { ctx: &self.ctx, family: "muse" }
    }
    /// After our own write the transcript changed before sessions.list has the new `updated_at_ms`:
    /// drop the cached transcript so the next read fetches (and re-caches under the new stamp).
    async fn invalidate_tx_cache(&self) {
        if let Some(id) = self.addressed_session_id().await {
            self.tx_cache.lock().retain(|(sid, _), _| *sid != id);
        }
    }
    /// Real-input send through the composer (attachments included). Typed without submitting, the box is
    /// verified, Enter is pressed on it; the sent message is then found in a fresh history by its text
    /// among user messages that were not there before. Returns the history-space id.
    ///
    /// The composer belongs to whatever thread the PAGE shows, not to the
    /// bound session (chat.stream is id-addressed; real input is not), so
    /// the page itself must provably show `target` before typing and again
    /// right before Enter — bound==staged alone cannot stop files landing
    /// in a thread the user manually switched to. Every failure before
    /// Enter is `entered=false` (retryable, staged batch retained); a
    /// press error or a post-Enter timeout is `entered=true` (unknown).
    async fn composer_send(&self, text: &str, target: &SessionTarget) -> std::result::Result<Option<String>, ComposerFailure> {
        let tab = self.ctx.tab_id.clone();
        let composer = "[data-hatch-composer-root] textarea, textarea[placeholder=\"Message\"]";
        // A hub page-sync to the target may still be landing; a manual
        // switch cancels it, so after settling the URL is the truth.
        self.nav.settle(12_000).await;
        self.require_page_target(target, "输入前").await?;
        let (before, _) = self.history_messages().await?;
        let before_ids: std::collections::HashSet<String> = before.iter().map(|m| m.id.clone()).collect();
        let fill = json!({ "tab": tab, "selector": composer, "value": text, "submit": false, "force": true });
        let value_expr = format!("(() => {{ const el = document.querySelector({}); return el ? String(el.value || '') : ''; }})()", serde_json::to_string(composer).unwrap_or_default());
        let mut in_box = String::new();
        self.ctx.browse.call("fill", fill.clone(), 120_000).await?;
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(700)).await;
                self.ctx.browse.call("fill", fill.clone(), 120_000).await?;
            }
            in_box = self.ctx.browse.eval_quick(&tab, &value_expr).await.ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default();
            if in_box.trim() == text.trim() { break; }
        }
        if in_box.trim() != text.trim() {
            return Err(anyhow::anyhow!("muse: 输入框内容与要发送的文本不一致（{} 字 vs {} 字），已中止未发送", in_box.chars().count(), text.chars().count()).into());
        }
        // Last check before Enter: the page may have been switched while
        // filling. Text may sit in the other thread's box, but nothing
        // was submitted anywhere.
        self.require_page_target(target, "发送前").await
            .map_err(|e| ComposerFailure { entered: false, error: anyhow::anyhow!("{}；已中止未按 Enter（文本可能留在当前页面会话的输入框里，请检查后切回目标会话重试）", e.error) })?;
        // A press error cannot prove the key was never dispatched, so it
        // counts as entered/unknown: no retry may re-send the attachments.
        self.ctx.browse.press(&tab, composer, "Enter").await
            .map_err(|e| ComposerFailure { entered: true, error: classify_write_error(e, "muse: 按 Enter 失败且无法确认按键是否已发出；不要重复发送，先刷新转录确认") })?;
        let wanted = text.trim().to_string();
        let t0 = std::time::Instant::now();
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(800)).await;
            let (msgs, _) = self.history_messages().await.unwrap_or((Vec::new(), false));
            // The page rewrites the user text with attachment markers ("[image:image/png workspace/…]\n…"),
            // so "contains" it is; a new user message that contains the typed text is the one just sent.
            if let Some(m) = msgs.iter().find(|m| m.role == "user" && !before_ids.contains(&m.id) && m.text.contains(&wanted)) {
                return Ok(Some(m.id.clone()));
            }
            if t0.elapsed() > std::time::Duration::from_secs(15) {
                return Err(ComposerFailure { entered: true, error: anyhow::anyhow!(WriteError::unknown("muse: 已按 Enter 但 15 s 内转录里没有出现这条用户消息（附件可能仍在上传）；不要重复发送，先刷新转录")) });
            }
        }
    }

    /// Fail closed unless the page URL provably is `target`'s thread
    /// (Main: muse.ai with no /thread/<id>, mirroring probe/write_scope).
    async fn require_page_target(&self, target: &SessionTarget, when: &str) -> std::result::Result<(), ComposerFailure> {
        let url = self.base().url().await
            .map_err(|e| ComposerFailure { entered: false, error: anyhow::anyhow!("muse: {when}无法确认页面当前会话（{e}），已中止未发送") })?;
        if page_shows_target(&url, target) {
            Ok(())
        } else {
            Err(ComposerFailure { entered: false, error: anyhow::anyhow!("muse: {when}页面当前会话与附件目标{}不一致（页面 {url}），已中止未发送", target.describe()) })
        }
    }

    async fn page_shows(&self, target: &SessionTarget) -> bool {
        self.base().url().await.map(|u| page_shows_target(&u, target)).unwrap_or(false)
    }

    /// Current write target (bound task, else the page's own session) —
    /// the same resolution `write_scope` applies to chat.stream sends.
    async fn current_write_target(&self, op: &str) -> Result<SessionTarget> {
        let bound = self.bound();
        let page_url = if bound.is_none() { self.base().url().await.unwrap_or_default() } else { String::new() };
        write_target(bound.as_ref(), &page_url, op)
    }

    async fn set_archived(&self, task: &Task, archive: bool) -> Result<()> {
        let id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id，无法{}", task.name, if archive { "归档" } else { "恢复" }))?;
        if task.kind == TaskKind::Main { bail!("Main chat 不能归档"); }
        self.ensure_ready().await?;
        let op = if archive { "archive" } else { "unarchive" };
        self.api_write(json!({ "op": op, "sessionId": id })).await?;
        // Archived threads leave sessions.list (and with it the console's list): drop the binding.
        if archive && self.bound().as_ref().and_then(task_identity).as_deref() == Some(id.as_str()) {
            *self.current.lock() = None;
        }
        Ok(())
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
    async fn api_ms(&self, req: Value, budget_ms: u64) -> Result<Value> { self.api_ms_lane(req, budget_ms, Lane::User).await }
    /// `lane` decides who is gated: Poll ops answer `stale_poll_value` while the breaker is open (timeout
    /// streak or fast-fail streak); User ops (open/read/send/verify) always reach the page with their own
    /// budget — a click must never be refused with "circuit breaker open" (2026-12-25 night).
    async fn api_ms_lane(&self, req: Value, budget_ms: u64, lane: Lane) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        let heartbeat = lane == Lane::Heartbeat;
        let poll = is_poll_op(&op) && lane == Lane::Poll;
        let epoch = reconnect_generation(&self.ctx);
        if epoch.is_some() { self.health.lock().select_claim(epoch); }
        if poll && self.breaker_open() {
            return Ok(self.stale_poll_value(&op));
        }
        let first = self.api_once_lane(req.clone(), budget_ms, heartbeat).await;
        let e = match first {
            Ok(v) => {
                if epoch.is_some() && epoch != reconnect_generation(&self.ctx) {
                    if is_write_op(&op) { return Ok(v); } // acknowledged write; never replay
                    bail!("claim_changed: 读取期间目标标签页已切换");
                }
                self.note_success(&op, &v);
                return Ok(v);
            }
            Err(e) => e,
        };
        if epoch.is_some() && epoch != reconnect_generation(&self.ctx) { return Err(e); }
        let msg = e.to_string();
        // Browser error page (site unreachable): the op never reached the page's JS, so a reload + retry
        // is safe for every op, writes included. Rate-limited to one reload per window per site.
        // A read that ran into a navigation (muse's own post-load redirect, or the hub's remote sync
        // committing late: "eval interrupted by navigation (target closed)", 2026-12-26 12:40): the page
        // is fine a moment later — settle and retry once. Writes are never repeated (§7).
        if msg.contains("interrupted by navigation") && !is_write_op(&op) && lane == Lane::User {
            self.nav.settle(12_000).await;
            return match self.api_once_lane(req.clone(), budget_ms.max(15_000), heartbeat).await {
                Ok(v) => { self.note_success(&op, &v); Ok(v) }
                Err(re) => Err(re),
            }
        } else
        if crate::heal::is_error_page(&msg) {
            // Only a user op waits for the reload inline; polls/heartbeats start the single-flight
            // background heal and answer now (2026-12-26: a 15 s reload inside the 4 s activity cap was
            // dropped mid-way and left the site wedged on its error page for two hours).
            if lane != Lane::User {
                self.heal.spawn_error_page_reload(&self.ctx, &op);
                if is_poll_op(&op) && lane == Lane::Poll { return Ok(self.stale_poll_value(&op)); }
                return Err(e);
            }
            return self.heal_error_page(req, budget_ms, &op, lane).await;
        }
        // Gateway realtime link down ("Too many requests queued before Noise connected"): nothing reaches the
        // gateway until the page reloads (2026-12-26). One reload per window, then a single retry for read
        // ops (a queued write may still drain later — never resend it).
        // A hub navigation in flight lands on the page anyway (and the landing boot revives the runtime):
        // a reload on top of it only collides (2026-12-26 08:31: reload + navigate raced, remote sync 21 s).
        let exhausted = msg.contains("reconnect attempts exhausted");
        if (msg.contains("before Noise connected") || msg.contains("connectionState=error") || msg.contains("gateway reconnecting") || exhausted) && !self.nav.pending() {
            if lane == Lane::User {
                // The user is waiting: act on the page's own gateway state now (2026-12-28) instead of a
                // debugger recovery that cannot help a given-up gateway under a permanent attachment.
                if let Some(r) = self.user_gateway_fast_path(&req, budget_ms, heartbeat, &msg).await { return r; }
            }
            if exhausted {
                if lane != Lane::User && self.claim_runtime_reload() {
                    let (ctx, reload_op) = (self.ctx.clone(), op.clone());
                    tokio::spawn(async move {
                        if epoch != reconnect_generation(&ctx) { return; }
                        let _ = PageReload::start(&ctx, &reload_op, "attempts_exhausted", " background=true").issue().await;
                    });
                    if poll { return Ok(self.stale_poll_value(&op)); }
                }
                return Err(e);
            }
            // The gateway dropped its realtime link (idle hidden tab, ~10 min cadence). The debugger
            // recovery revives it in ~1 s without a document reload (focus emulation; the 2026-12-26
            // 14:45 reload raced a running recovery, re-landed the page and cost the open its 22 s).
            // Order: join a recovery that is already running; else run one; reload only if that fails.
            let waiting = self.health.lock().recovery.waiter();
            if let Some(waiter) = waiting {
                (self.ctx.log)(format!("{}: muse gateway 未连接（Noise），等待进行中的恢复后重试 {}", self.ctx.site, op));
                if waiter.wait(std::time::Duration::from_secs(15)).await != Some(true)
                    || epoch != reconnect_generation(&self.ctx) {
                    return Err(e);
                }
                if !is_write_op(&op) {
                    return match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
                        Ok(v) => { self.note_success(&op, &v); Ok(v) }
                        Err(re) => Err(re),
                    };
                }
            } else if self.claim_runtime_reload() {
                (self.ctx.log)(format!("{}: muse gateway 未连接（Noise），debugger 恢复后重试 {}", self.ctx.site, op));
                let recovery = spawn_recovery(self.ctx.clone(), self.health.clone(), self.heal.clone(),
                    "runtime_never_created_after_reload", 1, &op, false, 0).await;
                if recovery["recovered"].as_bool() == Some(true) && !is_write_op(&op) {
                    return match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
                        Ok(v) => { self.note_success(&op, &v); Ok(v) }
                        Err(re) => {
                            let m = re.to_string();
                            if crate::heal::is_error_page(&m) { bail!("{}", crate::heal::error_page_message(&self.ctx.site, true)); }
                            if page_responded(&m) { self.note_responded(); }
                            Err(re)
                        }
                    };
                }
                if recovery_verdict_allows_reload(&recovery) {
                    // Debugger could not revive it: conventional reload, then retry reads once. A failed
                    // post-attach settle ping is left for the next explicit operation to reassess, and a
                    // recovery skipped on cooldown/failure backoff is no verdict at all: reloading on a skip
                    // would turn the 300 s failure backoff into a reload every 60 s (claim window).
                    if PageReload::start(&self.ctx, &op, "gateway_debugger_failed", "").issue().await.is_ok() {
                        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
                        if !is_write_op(&op) {
                            return match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
                                Ok(v) => { self.note_success(&op, &v); Ok(v) }
                                Err(re) => {
                                    let m = re.to_string();
                                    if crate::heal::is_error_page(&m) { bail!("{}", crate::heal::error_page_message(&self.ctx.site, true)); }
                                    if page_responded(&m) { self.note_responded(); }
                                    Err(re)
                                }
                            };
                        }
                    }
                }
            }
        }
        if eval_timeout_error(&msg) {
            if self.in_reconnect_grace() {
                // Right after the extension (re)connected, its own startup check re-injects observers and
                // probes the runtime (10+ s of evals on this page); a timeout here is that work, not a
                // frozen page — counting it would reload the page under the extension (2026-12-26 00:20).
                (self.ctx.log)(format!("op=reconnect_grace site={} muse_op={op} result=timeout_not_counted", self.ctx.site));
                if is_poll_op(&op) && lane == Lane::Poll { return Ok(self.stale_poll_value(&op)); }
                return Err(e);
            }
            let (streak, breaker_ms) = self.note_timeout();
            (self.ctx.log)(format!(
                "op=muse_eval_circuit site={} muse_op={} streak={} breaker_ms={} result=open",
                self.ctx.site, op, streak, breaker_ms));
            if streak >= EVAL_TIMEOUT_RECOVERY_THRESHOLD {
                if is_poll_op(&op) && lane == Lane::Poll {
                    self.spawn_debugger_recovery("eval_timeout_streak", streak, &op);
                    return Ok(self.stale_poll_value(&op));
                }
                let recovery = spawn_recovery(
                    self.ctx.clone(), self.health.clone(), self.heal.clone(),
                    "eval_timeout_streak", streak, &op, false, 0).await;
                if recovery["recovered"].as_bool() == Some(true) && !is_write_op(&op) {
                    return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                }
                if recovery["recovered"].as_bool() == Some(true) {
                    return Err(preserve_write_outcome(&e, format!("{e}（页面已恢复，但写操作结果未知，未自动重发；先看转录确认）")));
                }
                return Err(preserve_write_outcome(&e, format!("{e}（页面恢复未成功：{}）", recovery_error_text(&recovery))));
            }
            if is_poll_op(&op) && lane == Lane::Poll {
                return Ok(self.stale_poll_value(&op));
            }
            return Err(e);
        }
        if page_responded(&msg) {
            self.note_responded();
        }
        // Fast failure on a poll (page/api answered with an error at once): no hung renderer, but a
        // probe that fails twice a second is still a storm — count it and back off like the timeouts.
        if lane == Lane::Poll {
            let (streak, breaker_ms) = self.note_fast_fail();
            if streak >= FAST_FAIL_BREAKER_STREAK {
                (self.ctx.log)(format!(
                    "op=muse_fast_fail_circuit site={} muse_op={} streak={} breaker_ms={} result=open",
                    self.ctx.site, op, streak, breaker_ms));
                return Ok(self.stale_poll_value(&op));
            }
        }
        // The never-created marker needs page age > 8 s; a history call 3 s after landing answers the
        // generic "gateway runtime not found" instead (2026-12-26 10:58) — right after a landing both mean boot.
        if (runtime_never_created(&msg) || runtime_not_found(&msg)) && self.nav.landed_within(45_000) {
            // The page is already fresh (a hub navigation just landed): another reload changes nothing
            // about the early state, it only spends ~20 s and the reload window (2026-12-26: muse open →
            // never-created → reload → still never-created → debugger, 90 s with cooldowns). Straight to
            // the debugger ladder (it skips its own reload stage for this reason). A skipped attempt
            // (cooldown) falls through to the conventional reload below. Within the first 12 s the app may
            // still be creating its runtime: wait for it (≤8 s) instead of booting under it.
            let seq = self.nav.landed_count();
            let recovery = if self.nav.landed_within(12_000) {
                // Right after a landing the app may still be hydrating (≈1 s); then boot at once — the
                // recovery reloads under attach anyway, and a boot already running is joined, not raced.
                let (ctx, health, heal) = (self.ctx.clone(), self.health.clone(), self.heal.clone());
                match tokio::spawn(async move { landing_wait_and_boot(ctx, health, heal, std::time::Duration::from_millis(1_000), seq).await }).await {
                    Ok(v) => v,
                    Err(e) => json!({"recovered": false, "stage": "task", "error": {"code": "task_failed", "message": e.to_string()}}),
                }
            } else {
                spawn_recovery(self.ctx.clone(), self.health.clone(), self.heal.clone(),
                    "runtime_never_created_after_reload", 1, &op, true, seq).await
            };
            if recovery["recovered"].as_bool() == Some(true) {
                return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
            }
            if recovery["recovered"].as_bool() != Some(true) {
                // Skipped (a boot is already running or just ran): reloading a page that just landed
                // would only tear down that boot — say what is happening instead.
                let why = if recovery["skipped"].as_bool() == Some(true) { "页面刚切换，gateway 正在恢复，稍候重试".to_string() } else { recovery_error_text(&recovery) };
                return Err(preserve_write_outcome(&e, format!("{e}（{why}）")));
            }
        }
        if runtime_never_created(&msg) && self.claim_runtime_reload() {
            // Page loaded long ago but gateway runtime never created
            // (INIT is a config object, activeRuntime undefined): wake
            // hooks are no-ops, only a reload reboots hydration. The op
            // never reached the gateway, so retrying even a write
            // cannot duplicate — unless the post-reload retry itself
            // times out, after which a write outcome is unknown.
            if let Err(re) = PageReload::start(&self.ctx, &op, "runtime_never_created", "").issue().await {
                let recovery = spawn_recovery(
                    self.ctx.clone(), self.health.clone(), self.heal.clone(),
                    "runtime_never_created_after_reload", 1, &op, false, 0).await;
                if recovery["recovered"].as_bool() == Some(true) {
                    return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                }
                return Err(preserve_write_outcome(&e, format!("{e}（reload 自愈失败：{re}；debugger 恢复未成功：{}）", recovery_error_text(&recovery))));
            }
            match self.api_once_lane(req.clone(), budget_ms.max(15_000), heartbeat).await {
                Ok(v) => { self.note_success(&op, &v); Ok(v) }
                Err(retry_e) => {
                    let retry_msg = retry_e.to_string();
                    if crate::heal::is_error_page(&retry_msg) {
                        bail!("{}", crate::heal::error_page_message(&self.ctx.site, true));
                    }
                    if runtime_not_found(&retry_msg) {
                        // Still no runtime after conventional reload:
                        // last-resort debugger recovery. The write
                        // provably never reached the gateway.
                        let recovery = spawn_recovery(
                            self.ctx.clone(), self.health.clone(), self.heal.clone(),
                            "runtime_never_created_after_reload", 1, &op, false, 0).await;
                        if recovery["recovered"].as_bool() == Some(true) {
                            return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                        }
                        return Err(preserve_write_outcome(&retry_e, format!("{retry_e}（debugger 恢复未成功：{}）", recovery_error_text(&recovery))));
                    }
                    if eval_timeout_error(&retry_msg) {
                        let (streak, breaker_ms) = self.note_timeout();
                        (self.ctx.log)(format!(
                            "op=muse_eval_circuit site={} muse_op={} streak={} breaker_ms={} result=open",
                            self.ctx.site, op, streak, breaker_ms));
                        let recovery = spawn_recovery(
                            self.ctx.clone(), self.health.clone(), self.heal.clone(),
                            "runtime_never_created_after_reload", streak, &op, false, 0).await;
                        if recovery["recovered"].as_bool() == Some(true) && !is_write_op(&op) {
                            return self.retry_after_recovery_lane(req, budget_ms, &op, heartbeat).await;
                        }
                        if recovery["recovered"].as_bool() == Some(true) {
                            return Err(preserve_write_outcome(&retry_e, format!("{retry_e}（页面已恢复，但写操作结果未知，未自动重发；先看转录确认）")));
                        }
                        return Err(preserve_write_outcome(&retry_e, format!("{retry_e}（页面恢复未成功：{}）", recovery_error_text(&recovery))));
                    }
                    if page_responded(&retry_msg) { self.note_responded(); }
                    Err(retry_e)
                }
            }
        } else {
            Err(e)
        }
    }

    /// The claimed tab shows the browser's own error page: reload once per ERROR_PAGE_RELOAD_EVERY,
    /// wait for the document, retry the op once; a page that still fails to load gets a message that
    /// names the cause instead of the raw scripting error.
    async fn heal_error_page(&self, req: Value, budget_ms: u64, op: &str, lane: Lane) -> Result<Value> {
        let site = self.ctx.site.clone();
        if let Some(guard) = self.heal.begin_error_page_reload() {
            // The guard clears `busy` even if this future is dropped mid-reload.
            let _ = PageReload::start(&self.ctx, op, "error_page", " background=false").reload_and_wait(15_000).await;
            drop(guard);
        } else if self.heal.error_page_busy() {
            // Another op is reloading this page right now (2026-12-25 night: a second reload 36 s in
            // reset the first one's load): wait for it, then retry.
            let idle = self.heal.wait_error_page_idle(15_000).await;
            if !idle { bail!("{}", crate::heal::error_page_message(&site, true)); }
        } else {
            bail!("{}", crate::heal::error_page_message(&site, false));
        }
        match self.api_once_lane(req, budget_ms.max(15_000), lane == Lane::Heartbeat).await {
            Ok(v) => { self.note_success(op, &v); Ok(v) }
            Err(re) => {
                let m = re.to_string();
                if crate::heal::is_error_page(&m) { bail!("{}", crate::heal::error_page_message(&site, true)); }
                if page_responded(&m) { self.note_responded(); }
                Err(re)
            }
        }
    }

    async fn retry_after_recovery_lane(&self, req: Value, budget_ms: u64, op: &str, heartbeat: bool) -> Result<Value> {
        match self.api_once_lane(req, budget_ms.max(15_000), heartbeat).await {
            Ok(v) => { self.note_success(op, &v); Ok(v) }
            Err(e) => {
                let m = e.to_string();
                if crate::heal::is_error_page(&m) { bail!("{}", crate::heal::error_page_message(&self.ctx.site, true)); }
                if eval_timeout_error(&m) { self.note_timeout(); }
                Err(e)
            }
        }
    }

    /// Within RECONNECT_GRACE_SECS of the browser (re)handshaking: eval timeouts are the extension's
    /// startup check, not a frozen page (2026-12-26 00:20, hub restart → list timeouts → reload ladder
    /// tore down a page the extension was just bringing up).
    fn in_reconnect_grace(&self) -> bool {
        let Some(conn) = self.ctx.browse.browser_connected_secs_ago(&self.ctx.tab_id) else { return false };
        if conn >= RECONNECT_GRACE_SECS { return false; }
        // Ends with the first successful page op after the (re)connect: muse needs 30-40 s after a hub
        // restart (extension startup check + rehydration) before a timeout means anything (2026-12-26).
        !self.health.lock().last_success.is_some_and(|t| t.elapsed().as_secs() < conn)
    }

    fn breaker_open(&self) -> bool {
        let h = self.health.lock();
        h.recovery.running()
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
        h.fast_fail_streak = 0;
        update_disconnected_beats(op, v, &mut h.disconnected_beats);
        if op == "ping" && muse_ping_connected(v) { h.unhealthy_since = None; }
        h.last_success = Some(std::time::Instant::now());
        if ping_success_clears_breaker(op, v) { h.breaker_until = None; }
        if op == "activity" { h.last_activity = Some(v.clone()); }
        if op == "probe" { h.last_probe = Some(v.clone()); }
    }

    fn note_responded(&self) {
        let mut h = self.health.lock();
        h.timeout_streak = 0;
        h.fast_fail_streak = 0;
        h.last_success = Some(std::time::Instant::now());
        h.breaker_until = None;
    }

    /// A poll op failed fast (the page/api answered, or transport refused): count it and, from
    /// FAST_FAIL_BREAKER_STREAK on, open the breaker with the same curve as the timeout streak.
    fn note_fast_fail(&self) -> (u64, u64) {
        let mut h = self.health.lock();
        h.fast_fail_streak += 1;
        let breaker_ms = breaker_ms_for_streak(h.fast_fail_streak);
        if h.fast_fail_streak >= FAST_FAIL_BREAKER_STREAK {
            h.breaker_until = Some(std::time::Instant::now()
                + std::time::Duration::from_millis(breaker_ms));
        }
        (h.fast_fail_streak, breaker_ms)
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
        let heal = self.heal.clone();
        let op = op.to_string();
        tokio::spawn(async move {
            run_debugger_recovery(ctx, health, heal, reason, trigger_count, &op, false, 0).await;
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
    /// One retry of a user op after the gateway is back, with the same success bookkeeping as the ladder.
    async fn retry_user_op(&self, req: &Value, budget_ms: u64, heartbeat: bool, op: &str) -> Result<Value> {
        let v = self.api_once_lane(req.clone(), budget_ms.max(15_000), heartbeat).await?;
        self.note_success(op, &v);
        Ok(v)
    }

    /// The page's own gateway link right now: one ping (page script waits ≤800 ms for the snapshot, eval
    /// capped at 3 s), bypassing the site lock like the recovery probes do. None = the page did not answer
    /// a well-formed ping (dead, rebooting, runtime never created): the caller's ladder handles that.
    async fn gateway_state_now(&self, deadline: std::time::Instant) -> Option<(bool, String)> {
        let ms = deadline.saturating_duration_since(std::time::Instant::now()).as_millis().min(3_000) as u64;
        if ms == 0 { return None; }
        let probe = self.ctx.pages.render_with("muse/api",
            &[("req", json!({"op": "ping", "waitMs": 800}).to_string())]).unwrap_or_default();
        let v = self.ctx.browse.eval_timeout(&self.ctx.tab_id, &probe, ms).await.ok()?;
        let value = match v.as_str() {
            Some(s) => match serde_json::from_str::<Value>(s) { Ok(value) => value, Err(_) => return None },
            None => v,
        };
        let connected = value.get("connected").and_then(Value::as_bool)?;
        let state = value.get("connectionState").and_then(Value::as_str).unwrap_or("").to_string();
        Some((connected, state))
    }

    /// A user op found the gateway down (Noise / connectionState=error / reconnecting). Act on what the
    /// page's own client reports instead of waiting for a debugger recovery that cannot help (2026-12-28:
    /// the debugger is kept permanently attached, so every recovery was attach=reused, probe ok, settle
    /// failed, ~10 s, then the op failed anyway):
    /// - connected again (client came back): retry the op;
    /// - still connecting: give the client a short chance to finish its own retry;
    /// - given up or still down: share one recovery deadline across ping, reload and
    ///   gateway verification. Only retry a read after a positive connected ping.
    /// A write is never resent: the reload dropped whatever the page had queued, but the hub cannot prove
    /// it never drained — the user checks the thread and re-sends. None = nothing applied, the caller's
    /// ladder continues with the original error.
    async fn user_gateway_fast_path(&self, req: &Value, budget_ms: u64, heartbeat: bool, msg: &str) -> Option<Result<Value>> {
        // Right after a hub (re)start the reconnect recovery owns the site (its probes fill the tab's eval queue
        // and its verdict comes first); a hub-internal startup list refresh is Lane::User too and must not jump it
        // with a reload (2026-12-28 10:44: fast-path reload raced ext_reconnect during a network outage).
        if self.in_reconnect_grace() {
            (self.ctx.log)(format!("op=fast_path site={} muse_op={} result=skipped reason=reconnect_grace", self.ctx.site, req["op"].as_str().unwrap_or("")));
            return None;
        }
        let op = req["op"].as_str().unwrap_or("").to_string();
        let write = is_write_op(&op);
        let epoch = reconnect_generation(&self.ctx);
        let changed = || epoch != reconnect_generation(&self.ctx);
        let changed_error = || anyhow::anyhow!("claim_changed: 恢复期间目标标签页已切换{}",
            if write { "；写入结果未知，未自动重试。请先核对线程。" } else { "" });
        let exhausted = msg.contains("reconnect attempts exhausted");
        // The page's state as the ping sees it; a ping can be starved by a background recovery holding the tab's
        // eval queue (2026-12-28 10:07: 3 s timeout behind a settle), so the op's own error carries the state too.
        let from_msg = |m: &str| -> Option<(bool, String)> {
            if exhausted || m.contains("connectionState=error") { Some((false, "error".into())) }
            else if m.contains("connectionState=connecting") || m.contains("before Noise connected") { Some((false, "connecting".into())) }
            else { None }
        };
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let deadline = start + Duration::from_secs(9);
        let client_deadline = start + Duration::from_secs(2);
        let mut pinged = if exhausted { None } else { self.gateway_state_now(client_deadline).await };
        let mut state = pinged.clone().or_else(|| from_msg(msg));
        let mut action = fast_path_action(state.as_ref().map(|(c, s)| (*c, s.as_str())));
        (self.ctx.log)(format!("op=fast_path site={} muse_op={} ping={} state={} action={}", self.ctx.site, op,
            pinged.as_ref().map(|(c, s)| format!("{c}/{s}")).unwrap_or_else(|| "none".into()),
            state.as_ref().map(|(_, s)| s.as_str()).unwrap_or("?"),
            action.map(|a| format!("{a:?}")).unwrap_or_else(|| "ladder".into())));
        if action == Some(FastPath::WaitClient) {
            // The page's client is still retrying: do not reload under it, but the user is waiting.
            while Instant::now() + Duration::from_millis(500) < client_deadline {
                tokio::time::sleep(Duration::from_millis(500)).await;
                pinged = self.gateway_state_now(client_deadline).await;
                state = pinged.clone().or_else(|| from_msg(msg));
                action = fast_path_action(state.as_ref().map(|(c, s)| (*c, s.as_str())));
                if action != Some(FastPath::WaitClient) { break; }
            }
        }
        if changed() { return Some(Err(changed_error())); }
        match action {
            Some(FastPath::Retry) => {
                if write { return Some(Err(anyhow::anyhow!("muse 网关已恢复。写入结果未知，未自动重试。请先核对线程。"))); }
                (self.ctx.log)(format!("{}: muse gateway 已恢复，重试 {}", self.ctx.site, op));
                return Some(self.retry_user_op(req, budget_ms, heartbeat, &op).await);
            }
            Some(FastPath::Reload) => {}
            Some(FastPath::WaitClient) => {
                // Still connecting after the wait: the client's connecting phases ran 1-2 min today while a fresh
                // client boots in ~1.5-4 s after a reload. The user is waiting.
                (self.ctx.log)(format!("op=fast_path site={} muse_op={} note=still_connecting_after_wait reloading", self.ctx.site, op));
            }
            _ => return None,
        }
        if self.nav.pending() || !self.claim_runtime_reload() {
            (self.ctx.log)(format!("op=fast_path site={} muse_op={} result=reload_not_claimed nav_pending={}", self.ctx.site, op, self.nav.pending()));
            return None;
        }
        if self.health.lock().recovery.running() {
            // A background recovery is mid-flight; with the debugger attached it cannot help a given-up gateway, and
            // its probes on the reloading page just report failed (truthful). The user does not wait for it.
            (self.ctx.log)(format!("op=fast_path site={} muse_op={} note=recovery_in_flight_reloading_anyway", self.ctx.site, op));
        }
        // A low-priority readyState poll used to queue behind recovery for 10 s,
        // followed by a *second* 6 s wait. The structured gateway ping itself
        // proves the document is running. A timed-out dispatch may still land.
        let (reason, detail) = if exhausted { ("attempts_exhausted", " background=false") } else { ("user_gateway_down", "") };
        let reload = PageReload::start(&self.ctx, &op, reason, detail);
        let remaining = deadline.saturating_duration_since(Instant::now()).as_millis() as u64;
        if let Err(e) = reload.issue_user(remaining.min(5_500)).await {
            if !matches!(crate::browse::error_code(&e).as_deref(), Some("timeout" | "disconnected")) {
                return Some(Err(if write { anyhow::anyhow!("{e}；写入结果未知，未自动重试。请先核对线程。") } else { e }));
            }
        }
        let mut up = false;
        while Instant::now() + Duration::from_millis(500) < deadline {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if changed() { return Some(Err(changed_error())); }
            if matches!(self.gateway_state_now(deadline).await, Some((true, _))) { up = true; break; }
        }
        if changed() { return Some(Err(changed_error())); }
        (self.ctx.log)(format!("op=fast_path site={} muse_op={} result={} ms={}", self.ctx.site, op,
            if up { "connected" } else { "unavailable" }, start.elapsed().as_millis()));
        if !up {
            return Some(Err(if write {
                anyhow::anyhow!("muse 网关尚未恢复，写入结果未知，未自动重试。请先核对线程。")
            } else {
                anyhow::anyhow!("muse 网关尚未恢复，请稍后再试")
            }));
        }
        // A freshly booted page with a verified connected gateway: the outage is over.
        { let mut h = self.health.lock(); h.unhealthy_since = None; h.disconnected_beats = 0; h.breaker_until = None; h.last_debugger_recovery_failure = None; }
        if write {
            return Some(Err(anyhow::anyhow!("muse gateway 已恢复。写入结果未知，未自动重试。请先核对线程。")));
        }
        (self.ctx.log)(format!("{}: muse gateway 重连后重试 {}", self.ctx.site, op));
        Some(self.retry_user_op(req, budget_ms, heartbeat, &op).await)
    }

    async fn api_once_lane(&self, req: Value, budget_ms: u64, heartbeat: bool) -> Result<Value> {
        let op = req["op"].as_str().unwrap_or("?").to_string();
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let t0 = std::time::Instant::now();
        // Heartbeat rides the low eval lane: user ops jump it, and it
        // does not count as tab activity for its own skip check.
        let raw = match if heartbeat {
            self.ctx.browse.eval_heartbeat(&self.ctx.tab_id, &js, budget_ms).await
        } else {
            self.ctx.browse.eval_timeout(&self.ctx.tab_id, &js, budget_ms).await
        } {
            Ok(v) => v,
            Err(e) => {
                let msg = format!("muse api {op} 失败（{:.1}s，预算 {}s）：{e}", t0.elapsed().as_secs_f64(), budget_ms / 1000);
                if is_write_op(&op) && (is_write_unknown(&e) || msg.contains("interrupted by navigation")) {
                    return Err(anyhow!(WriteError::unknown(msg)));
                }
                bail!("{msg}");
            }
        };
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) {
            let msg = format!("muse api {op} 失败（{:.1}s）：{e}", t0.elapsed().as_secs_f64());
            if is_write_op(&op) && v.get("outcome").and_then(|o| o.as_str()) == Some("unknown") {
                return Err(anyhow!(WriteError::unknown(msg)));
            }
            bail!("{msg}");
        }
        if v.is_null() {
            if is_write_op(&op) {
                return Err(anyhow!(WriteError::unknown(format!("muse api {op}: empty response（写操作结果未知，不要重发）"))));
            }
            bail!("muse api {op}: empty response");
        }
        Ok(v)
    }
    async fn api(&self, req: Value) -> Result<Value> { self.api_ms(req, 15_000).await }
    /// chat.stream writes: longer budget (VM wake), still segmented.
    async fn api_write(&self, req: Value) -> Result<Value> { self.api_ms(req, 30_000).await }
    async fn api_quick(&self, req: Value) -> Result<Value> { self.api_ms(req, 8_000).await }
    /// Poll ops: budget under the session activity probe's 4 s outer
    /// cap, so a hung renderer is counted here (streak + breaker)
    /// instead of the outer future being dropped unseen.
    async fn api_poll(&self, req: Value) -> Result<Value> { self.api_ms_lane(req, 3_500, Lane::Poll).await }
    fn bound(&self) -> Option<Task> { self.current.lock().clone() }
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
    async fn write_scope(&self, op: &str) -> Result<Value> {
        let bound = self.bound();
        let page_url = if bound.is_none() { self.base().url().await.unwrap_or_default() } else { String::new() };
        write_scope(bound.as_ref(), &page_url, op)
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
        crate::adapter::spawn_remote_sync_on_landed(&self.ctx, self.nav.clone(), url, Some(Box::new({ let s = self.ctx.clone(); let h = self.health.clone(); let x = self.heal.clone(); let nav_count = self.nav.clone(); move || Self::landing_boot(s.clone(), h.clone(), x.clone(), nav_count.landed_count()) })));
    }

    /// After any full navigation of the muse page (hub-issued or the user's own click/reload), give the
    /// app ~1.5 s to create its gateway runtime; if it did not (the recurring never-created state of a
    /// background tab after a full load, 2026-12-26), run the debugger boot right away so the next user
    /// op does not have to fail first. Gated inside `run_debugger_recovery` (single-flight, 15 s).
    fn landing_boot(ctx: AdapterContext, health: Arc<Mutex<MuseHealth>>, heal: Arc<crate::heal::HealState>, landing_seq: u64) {
        tokio::spawn(async move { landing_wait_and_boot(ctx, health, heal, std::time::Duration::from_secs(3), landing_seq).await; });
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
            connection_state: v["connectionState"].as_str().filter(|s| !s.is_empty()).map(str::to_string),
            connected: v["connected"].as_bool(),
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

/// Background sessions.list that only refreshes the change stamps (the console's cached reads depend on
/// them; the task-list snapshot itself refreshes on its own, slower cadence). Single-flight via `guard`.
async fn refresh_stamps(ctx: AdapterContext, stamps: Arc<Mutex<std::collections::HashMap<String, i64>>>, at: Arc<Mutex<Option<std::time::Instant>>>, guard: Arc<std::sync::atomic::AtomicBool>) {
    let expr = ctx.pages.render_with("muse/api", &[("req", json!({"op": "list"}).to_string())]).unwrap_or_default();
    let v = ctx.browse.eval_timeout(&ctx.tab_id, &expr, 8_000).await.ok();
    let parsed = v.as_ref().and_then(|v| serde_json::from_str::<Value>(v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()).as_str()).ok());
    if let Some(val) = parsed {
        if val.get("error").is_none() {
            let mut m = std::collections::HashMap::new();
            for sess in val["sessions"].as_array().into_iter().flatten() {
                if let (Some(id), Some(st)) = (sess["id"].as_str(), sess["updatedAtMs"].as_i64().filter(|t| *t > 0)) { m.insert(id.to_string(), st); }
            }
            *stamps.lock() = m;
            *at.lock() = Some(std::time::Instant::now());
        }
    }
    guard.store(false, std::sync::atomic::Ordering::Relaxed);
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
        // Staged composer chips may not survive leaving the target thread
        // (persistence across switches is unobserved and cannot be probed
        // without guessing chip selectors): warn loudly, keep the record —
        // the send-time target/page checks still fail closed, and the user
        // can verify the chips are still in the box before sending.
        if let Some(s) = &self.staged_files.lock().staged {
            if !page_shows_target(url, &s.target) {
                (self.ctx.log)(format!("{}: 警告：页面已离开「{}」，{} 个暂存附件（op#{}）的输入框 chips 可能已丢失；切回后发送前请确认附件仍在输入框里，不在则重新上传", self.ctx.site, s.target_name, s.files.len(), s.op_id));
            }
        }
        // The user's own full navigation (click/reload in the browser) leaves the runtime uncreated just
        // like a hub-issued one (2026-12-26 09:0x: SongBird thread opened by hand -> every hub op
        // "never-created" until a reload ladder ran): boot it proactively too.
        if crate::util::url_host(url).as_deref() == Some("muse.ai") {
            // A landing like any other for the gate (manual clicks do not go through spawn_remote_sync).
            self.nav.note_landed();
            Self::landing_boot(self.ctx.clone(), self.health.clone(), self.heal.clone(), self.nav.landed_count());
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

    /// A hub restart (update, /api/restart) or extension reload hands the site a new connection whose
    /// debugger attachments are all gone; a hidden muse tab then loses its Noise link, and until now the
    /// first user op paid for it (2026-12-26: 1–2 min of "页面正在恢复" after every restart). Re-establish
    /// the kept attachment right away, in the background — but only while the tab is hidden (the extension
    /// checks tab.active: a visible tab keeps its runtime by itself and would only get the automation banner).
    async fn on_ext_reconnect(&self) {
        // Registration precedes the first claim. Wait for an actual target so
        // both callbacks elect against the same epoch, not just the same socket.
        let Some(ext) = self.ctx.browse.ext() else { return };
        let Some(browser) = self.ctx.browser.clone().or_else(|| ext.browser_for("muse")) else { return };
        let Some(conn) = ext.conn(&browser) else { return };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(40);
        if ext.wait_claim(&conn, "muse", deadline).await.is_err() { return; }
        let Some(generation) = conn.recovery_epoch("muse") else { return };
        if reconnect_generation(&self.ctx) != Some(generation) { return; }
        let flight = {
            let mut h = self.health.lock();
            if !h.select_claim(Some(generation)) { return; }
            h.claim_reconnect_attach(generation, std::time::Instant::now())
        };
        let Some(mut flight) = flight else { return };
        let ctx = self.ctx.clone();
        let health = self.health.clone();
        tokio::spawn(async move {
            loop {
                let generation = *flight.borrow_and_update();
                // A replaced socket can still be waiting for its first claim. Drop that attempt
                // (including any old settle) before starting on the latest live connection.
                let recovered = tokio::select! {
                    biased;
                    changed = flight.changed() => { if changed.is_err() { return; } continue; }
                    recovered = reconnect_or_join(&ctx, &health, generation) => recovered,
                };
                if health.lock().finish_reconnect_attach(generation, recovered, std::time::Instant::now()) { return; }
            }
        });
    }
    /// Runtime health, not just page reachability: api.js ping waits
    /// briefly for the gateway snapshot (waking a released runtime),
    /// so runtime-not-found enters the reload/debugger ladder on the
    /// FIRST failed heartbeat. Poll-op circuit breaker applies: eval
    /// timeouts count toward the streak and spawn debugger recovery
    /// at 3 instead of stacking evals.
    async fn heartbeat(&self) -> Result<Value> {
        let v = self.api_ms_lane(json!({"op": "ping", "waitMs": 2_000}), 3_500, Lane::Heartbeat).await?;
        if v["stale"].as_bool() == Some(true) {
            bail!("muse heartbeat stale (eval circuit breaker open)");
        }
        if v["connected"].as_bool() == Some(false) {
            let state = v["connectionState"].as_str().unwrap_or("?").to_string();
            // A gateway parked in error/disconnected (not the transient "connecting") never comes back by
            // itself: 2026-12-26 00:07, ten minutes after a page reload every op still answered "Too many
            // requests queued before Noise connected". One conventional reload per window, like
            // runtime-never-created; the next heartbeat re-checks.
            let now = std::time::Instant::now();
            let (beats, unhealthy_for, failure_verified, tab_active, busy) = {
                let mut h = self.health.lock();
                h.disconnected_beats = h.disconnected_beats.saturating_add(1);
                let since = *h.unhealthy_since.get_or_insert(now);
                (h.disconnected_beats, now.duration_since(since),
                    h.last_debugger_recovery_failure.is_some_and(|t| t >= since), h.last_tab_active, h.recovery.running())
            };
            // A single heartbeat must not start both the ladder and a reload.
            // Never use a failure from an earlier outage to justify this one.
            let reload = if !busy && !self.nav.pending()
                && exhaustion_reload_allowed(&state, unhealthy_for, failure_verified, tab_active) {
                self.heal.begin_exhausted_reload()
            } else { None };
            if let Some(guard) = reload {
                let ctx = self.ctx.clone();
                let epoch = reconnect_generation(&ctx);
                tokio::spawn(async move {
                    let _guard = guard;
                    if epoch != reconnect_generation(&ctx) { return; }
                    let detail = format!(" unhealthy_ms={}", unhealthy_for.as_millis());
                    let _ = PageReload::start(&ctx, "heartbeat", "gateway_exhausted", &detail).issue().await;
                });
                self.health.lock().unhealthy_since = None;
            } else if !busy && state != "connecting" {
                self.spawn_debugger_recovery("runtime_never_created_after_reload", beats, "heartbeat");
            }
            bail!("muse gateway disconnected (connectionState={state})");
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
        let mut stamps = std::collections::HashMap::new();
        for sess in v["sessions"].as_array().cloned().unwrap_or_default() {
            let Some(id) = sess["id"].as_str().filter(|i| !i.is_empty()) else { continue };
            if let Some(stamp) = sess["updatedAtMs"].as_i64().filter(|t| *t > 0) { stamps.insert(id.to_string(), stamp); }
            if sess["archived"].as_bool() == Some(true) { continue; }
            if sess["isPrimary"].as_bool() == Some(true) { continue; }
            let title = sess["title"].as_str().unwrap_or("").trim().to_string();
            if title == "Main chat" { continue; }
            if !seen.insert(id.to_string()) { continue; }
            let url = format!("https://muse.ai/thread/{id}");
            let name = if title.is_empty() { id.to_string() } else { title };
            tasks.push(Task { id: id.to_string(), name, kind: TaskKind::Side, url: Some(url) });
        }
        *self.session_stamps.lock() = stamps;
        *self.stamps_at.lock() = Some(std::time::Instant::now());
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
            bail!("muse: 请输入文字再发送（附件随文字一起发）");
        }
        // Files staged by upload_files go out through the composer (the page's own send carries them);
        // chat.stream's attachment params are unobserved, so it stays text-only. The staged batch is bound
        // to its upload target (P0-4): a send addressed elsewhere fails closed with the batch retained, and
        // the batch is cleared only on a confirmed send — or, explicitly, on an entered-but-unknown one so
        // a retry cannot duplicate the attachments (see StagedOutcome).
        let staged = if self.staged_files.lock().staged.is_none() {
            None
        } else {
            let current = self.current_write_target("send").await
                .map_err(|e| anyhow::anyhow!("muse: 有附件暂存但无法确定本次发送目标，已中止未发送（附件未丢弃）：{e}"))?;
            staged_for_send(&self.staged_files.lock(), &current)?
        };
        if let Some(batch) = staged {
            return match self.composer_send(text, &batch.target).await {
                Ok(id) => {
                    settle_staged(&mut self.staged_files.lock(), batch.op_id, StagedOutcome::Sent);
                    self.invalidate_tx_cache().await;
                    Ok(id)
                }
                Err(f) if !f.entered => {
                    settle_staged(&mut self.staged_files.lock(), batch.op_id, StagedOutcome::NotEntered);
                    Err(anyhow::anyhow!("{}（{} 个附件仍暂存在「{}」op#{}，切回该会话即可重试发送；不要在其他会话重复上传同一批文件）",
                        f.error, batch.files.len(), batch.target_name, batch.op_id))
                }
                Err(f) => {
                    settle_staged(&mut self.staged_files.lock(), batch.op_id, StagedOutcome::EnteredUnknown);
                    self.invalidate_tx_cache().await;
                    Err(anyhow::anyhow!("{}（附件暂存 op#{} 已清除以防重试重复带附件发送；先刷新「{}」转录确认这条消息是否已发出，未发出再重新上传）",
                        f.error, batch.op_id, batch.target_name))
                }
            };
        }
        let act = self.activity().await.unwrap_or_default();
        if let Some(b) = &act.blocked { bail!("muse: 无法发送——{b}"); }
        let mut req = self.write_scope("send").await?;
        req["text"] = json!(text);
        req["messageHintId"] = json!(crate::util::new_uuid());
        let v = self.api_write(req).await?;
        // chat.stream result is definitive (message_id); no composer
        // polling, and no retry that could double-send.
        let mid = v["messageId"].as_str().unwrap_or("");
        if mid.is_empty() {
            return Err(anyhow!(WriteError::unknown("muse: chat.stream 未返回 message_id，发送结果未知（不要重发，先看转录确认）")));
        }
        // History ids are hash_id(native id); report in that space.
        self.invalidate_tx_cache().await;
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
        // User lane (2026-12-25): open/read/verify must reach the page even while polls are breaker-gated.
        let v = self.api_ms_lane(self.scoped_req("probe"), 8_000, Lane::User).await?;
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

    async fn settle_navigation(&self, timeout_ms: u64) -> bool { self.nav.settle(timeout_ms).await }

    /// Console reads are polled every few seconds; each one was a full chat.history (0.5–1.4 s on long
    /// threads, and it held the eval lane). An idle thread whose sessions.list `updated_at_ms` has not moved
    /// since the last fetch answers from `tx_cache` (2026-12-27). While the thread is busy (a reply is
    /// streaming) every read is fresh, so the console still sees the text grow.
    async fn read_transcript(&self) -> Result<Transcript> {
        let limit = *self.history_limit.lock();
        let session = self.addressed_session_id().await.or_else(|| self.bound().as_ref().and_then(task_identity));
        let busy = self.health.lock().last_activity.as_ref().and_then(|a| a["busy"].as_bool()).unwrap_or(false);
        if let (Some(id), Some(stamp)) = (session.clone(), session.as_ref().and_then(|id| self.session_stamps.lock().get(id).copied())) {
            if !busy {
                if let Some((messages, has_more, cached_stamp)) = self.tx_cache.lock().get(&(id.clone(), limit)) {
                    if *cached_stamp == stamp {
                        // Stamps go stale between task-list refreshes (idle TTL ~30 s): refresh them in the
                        // background every 20 s while the console keeps polling, single-flight.
                        let aged = self.stamps_at.lock().map(|t| t.elapsed() > std::time::Duration::from_secs(20)).unwrap_or(true);
                        if aged && !self.stamps_refreshing.swap(true, std::sync::atomic::Ordering::Relaxed) {
                            tokio::spawn(refresh_stamps(self.ctx.clone(), self.session_stamps.clone(), self.stamps_at.clone(), self.stamps_refreshing.clone()));
                        }
                        return Ok(Transcript { messages: messages.clone(), has_more_older: *has_more });
                    }
                }
            }
        }
        let (messages, has_more) = self.history_messages().await?;
        // chat.history limit is the only paging knob observed so far;
        // a full page back means older may exist.
        let full = messages.len() >= limit;
        let has_more_older = has_more || full;
        if let Some(id) = session {
            let stamp = self.session_stamps.lock().get(&id).copied().unwrap_or(0);
            // Stamp 0 = unknown (list not fetched yet): cache under a key that never matches a real stamp
            // is pointless, so only cache when the stamp is known.
            if stamp > 0 { self.tx_cache.lock().insert((id, limit), (messages.clone(), has_more_older, stamp)); }
        }
        Ok(Transcript { messages, has_more_older })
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


    /// Stop the run on the bound thread: chat.cancel {session_id} (the page's own stop, observed in the
    /// 2026-12-26 bundle before every side-chat delete). sessions.stop() already made sure the page shows
    /// the thread; address the id explicitly anyway.
    async fn stop(&self) -> Result<()> {
        self.ensure_ready().await?;
        let req = self.write_scope("stop").await?;
        let v = self.api_write(req).await?;
        if v["cancelled"].as_bool() == Some(false) { return Err(anyhow!(WriteError::rejected("muse: chat.cancel 返回 cancelled=false（没有进行中的生成）"))); }
        Ok(())
    }

    /// Attach files the way a user does: the composer's own file input takes them (extension `upload` =
    /// DOM.setFileInputFiles on input[type=file]), the page runs its own upload RPC and shows the chips.
    /// The following send then goes through the composer (see `send`).
    async fn upload_files(&self, task: &Task, paths: &[String]) -> Result<()> {
        if paths.is_empty() { return Ok(()); }
        // Bind first, touch the page second (P0-4): a side target without
        // a thread id, or a still-staged batch for another target, fails
        // closed before any file reaches a composer.
        let target = target_of_task(task, "upload")?;
        check_stageable(&self.staged_files.lock(), &target)?;
        self.ensure_ready().await?;
        if !self.shows_task(task).await.unwrap_or(false) { self.open_task_following(task, true).await?; }
        // The files land in the PAGE's composer, so the page must provably
        // show the target — bound alone does not prove it (manual switch
        // cancels the async sync). One re-open + settle recovers a sync
        // that merely had not landed; still elsewhere = no upload at all.
        self.nav.settle(12_000).await;
        if !self.page_shows(&target).await {
            self.open_task_following(task, true).await?;
            self.nav.settle(12_000).await;
            if !self.page_shows(&target).await {
                let url = self.base().url().await.unwrap_or_default();
                bail!("muse: 页面当前会话与附件目标「{}」（{}）不一致（页面 {url}），已中止未附加任何文件", task.name, target.describe());
            }
        }
        // The composer must be on screen: wait for its textarea like create does.
        let q = "!!document.querySelector('[data-hatch-composer-root] textarea, textarea[placeholder=\"Message\"]')";
        let ready = self.base().wait_for(|| async { Ok(self.ctx.browse.eval_quick(&self.ctx.tab_id, q).await.map(|v| v == json!(true)).unwrap_or(false)) }, 10_000, true).await?;
        if !ready { bail!("muse: 页面上没有找到输入框（{}），无法附加文件", task.name); }
        let files: Vec<String> = paths.iter().map(|p| p.to_string()).collect();
        let n = files.len();
        self.ctx.browse.upload(&self.ctx.tab_id, files.clone()).await?;
        // Record only after the files landed; record_staged re-checks the
        // target so a batch staged mid-upload for elsewhere is never mixed.
        let (op_id, total) = {
            let mut slot = self.staged_files.lock();
            let op_id = record_staged(&mut slot, target, task.name.clone(), files)
                .map_err(|e| anyhow::anyhow!("{e}（本次 {n} 个文件已放进页面输入框但未记入暂存，请到页面检查输入框附件后手动处理）"))?;
            (op_id, slot.staged.as_ref().map(|s| s.files.len()).unwrap_or(0))
        };
        (self.ctx.log)(format!("{}: {} 个文件已放进「{}」输入框（composer，暂存 op#{} 共 {} 个），随该会话下一条消息发送", self.ctx.site, n, task.name, op_id, total));
        Ok(())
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
        let mut req = write_scope(Some(task), "", "decide")?;
        req["text"] = json!(label);
        req["messageHintId"] = json!(crate::util::new_uuid());
        let v = self.api_write(req).await?;
        if v["messageId"].as_str().unwrap_or("").is_empty() {
            return Err(anyhow!(WriteError::unknown("muse: decide 的 chat.stream 未返回 message_id，结果未知（不要重复点，先看转录确认）")));
        }
        self.invalidate_tx_cache().await;
        Ok(label)
    }

    async fn last_messages(&self, _n: usize) -> Result<Vec<String>> {
        let tx = self.read_transcript().await?;
        Ok(vec![tx.messages.iter().rev().take(3).map(|m| m.text.clone()).collect::<Vec<_>>().join("\n")])
    }

    fn caps(&self) -> Caps {
        // Only borrowed-connection-confirmed writes. stop and
        // unarchive are unobserved/unreachable; caps off hides their
        // console entries instead of offering DOM-era buttons that fail.
        // create goes through the page's own "New side chat" UI (observed
        // 2026-12-26: the button routes to /thread/new and the first composer
        // message there creates a thread), never through a session-less
        // chat.stream (issue #12 review: that may land on Main).
        // rename/archive confirmed from the page bundle and live (v0.3.161); unarchive stays off
        // because archived threads leave sessions.list, so the console has nothing to offer it on.
        Caps { create: true, del: true, download: true, rename: true, archive: true, stop: true, upload: true, ..Caps::default() }
    }

    /// New side chat through the page's own UI, with real input (protocol §4):
    /// "New side chat" (data-testid hatch-chat-compose) routes to /thread/new;
    /// the first composer message there creates the thread and the URL becomes
    /// /thread/<id>. No session-less chat.stream (could land on Main).
    ///
    /// Safety (2026-12-26: the first version typed into whatever thread the page was
    /// showing — SongBird received the message and was then renamed/archived/deleted as
    /// the "new" thread): (1) "New side chat" is clicked unless the page is ALREADY on
    /// /thread/new, and nothing is typed until the URL is /thread/new — re-checked right
    /// before the fill; (2) the id the page lands on must be absent from sessions.list
    /// as it was before the send, else the text went into an existing thread and the
    /// caller gets an error naming it, never that thread as a created task.
    async fn create_task(&self, first_text: &str) -> Result<Task> {
        let text = first_text.trim();
        if text.is_empty() {
            bail!("muse: 新建会话需要第一条消息（side chat 由第一条消息创建）");
        }
        self.ensure_ready().await?;
        let tab = self.ctx.tab_id.clone();
        let composer = "[data-hatch-composer-root] textarea, textarea[placeholder=\"Message\"]";
        let on_new = |u: &str| u.split(['?', '#']).next().unwrap_or("").trim_end_matches('/').ends_with("/thread/new");
        let new_id = |u: &str| crate::types::url_identity(u).filter(|id| *id != "new");
        // Every thread that exists before a single character is typed.
        let known: Vec<Task> = self.list_tasks().await?;
        let url = self.base().url().await?;
        if !on_new(&url) {
            self.ctx.browse.click(&tab, "[data-testid=\"hatch-chat-compose\"]").await?;
        }
        self.base().wait_for(|| async {
            Ok(self.base().url().await.map(|u| on_new(&u)).unwrap_or(false))
        }, 15_000, false).await?;
        let at_new = self.base().url().await?;
        if !on_new(&at_new) {
            bail!("muse: 点「New side chat」后页面没有进入 /thread/new（当前 {at_new}）——为避免发进现有线程已中止，没有输入任何内容");
        }
        let q = format!("!!document.querySelector({})", serde_json::to_string(composer).unwrap_or_default());
        self.base().wait_for(|| async {
            Ok(self.ctx.browse.eval_quick(&tab, &q).await.map(|v| v == json!(true)).unwrap_or(false))
        }, 10_000, false).await?;
        // Last check before typing: the page must still be on /thread/new.
        let before = self.base().url().await?;
        if !on_new(&before) {
            bail!("muse: 输入前页面已离开 /thread/new（当前 {before}）——已中止，没有输入任何内容");
        }
        // Type without submitting, verify the box holds exactly the text, THEN press Enter (2026-12-26
        // 22:57: the /thread/new composer is re-mounted right after the route lands, and text inserted
        // into the dying instance was lost — Enter went to an empty box and no thread was created).
        // force: a fresh composer is empty; a retry clears before typing, never prepends.
        let fill = json!({ "tab": tab, "selector": composer, "value": text, "submit": false, "force": true });
        let value_expr = format!("(() => {{ const el = document.querySelector({}); return el ? String(el.value || '') : ''; }})()", serde_json::to_string(composer).unwrap_or_default());
        let mut in_box = String::new();
        self.ctx.browse.call("fill", fill.clone(), 120_000).await?;
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(700)).await;
                self.ctx.browse.call("fill", fill.clone(), 120_000).await?;
            }
            in_box = self.ctx.browse.eval_quick(&tab, &value_expr).await.ok()
                .and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default();
            if in_box.trim() == text { break; }
        }
        if in_box.trim() != text {
            bail!("muse: 输入框内容与要发送的文本不一致（{} 字 vs {} 字），已中止未发送", in_box.chars().count(), text.chars().count());
        }
        if !on_new(&self.base().url().await?) {
            bail!("muse: 发送前页面已离开 /thread/new——已中止，未发送");
        }
        // Enter is the write: a transport timeout after it is issued
        // is outcome=unknown (the message may have sent), an answered
        // refusal is rejected (P0-5).
        self.ctx.browse.press(&tab, composer, "Enter").await
            .map_err(|e| classify_write_error(e, "muse: 新建会话 Enter 结果未知（不要重复新建，先刷新任务列表）"))?;
        self.base().wait_for(|| async {
            Ok(self.base().url().await.ok().and_then(|u| new_id(&u)).is_some())
        }, 20_000, true).await?;
        let after = self.base().url().await?;
        let Some(id) = new_id(&after) else {
            return Err(anyhow!(WriteError::unknown(format!("muse: 发出第一条消息后页面没有跳到 /thread/<id>（当前 {after}；从 {url} 进入）；会话可能已创建，请刷新任务列表，不要重复新建"))));
        };
        if let Some(existing) = known.iter().find(|t| task_identity(t).as_deref() == Some(id.as_str())) {
            *self.current.lock() = None;
            return Err(anyhow!(WriteError::unknown(format!("muse: 第一条消息发进了已有线程「{}」（{id}）而不是新线程——页面在输入前后离开了 /thread/new；请到该线程检查并手动处理，不要重复新建", existing.name))));
        }
        let name: String = text.chars().take(40).collect();
        let task = Task { id: id.clone(), name, kind: TaskKind::Side, url: Some(format!("https://muse.ai/thread/{id}")) };
        *self.current.lock() = Some(task.clone());
        self.nav.note_landed();
        Ok(task)
    }

    /// Attachment bytes come over the page's gateway (fs.raw / fs.thumbnail → Blob; observed 2026-12-26:
    /// `fs.raw {path:"workspace/…"}` → Blob 67 B text/markdown). The history's `variants.original` https
    /// URL is only reachable through the page's own egress, so the console gets the relayed bytes.
    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile> {
        // Bind the TARGET task first (A12): read_transcript reads the bound
        // session, so downloading A's attachment while bound to B searched
        // B's transcript and could return B's same-named file. Id-addressed
        // like decide/older — bind without dragging the page. The request
        // carries the explicit scope too (Main by marker); page api.js
        // download currently ignores it and reads fs.raw by path, whose
        // session scoping is unobserved — the path at least now provably
        // comes from the target task's own history.
        if !self.shows_task(task).await? { self.open_task_following(task, false).await?; }
        let tx = self.read_transcript().await?;
        let att = tx.messages.iter().flat_map(|m| m.attachments.iter())
            .find(|a| a.name == attachment_name)
            .ok_or_else(|| anyhow::anyhow!("muse api: attachment \"{attachment_name}\" is not in the transcript of {}", task.name))?;
        let path = att.path.clone()
            .ok_or_else(|| anyhow::anyhow!("muse api: attachment \"{attachment_name}\" has no sandbox path in history"))?;
        let mut req = write_scope(Some(task), "", "download")?;
        req["path"] = json!(path);
        req["name"] = json!(attachment_name);
        let v = self.api_ms(req, 60_000).await?;
        let b64 = v["b64"].as_str().ok_or_else(|| anyhow::anyhow!("muse api: download returned no b64 (keys: {})", v.as_object().map(|o| o.keys().cloned().collect::<Vec<_>>().join(",")).unwrap_or_default()))?;
        let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b64.trim())
            .map_err(|e| anyhow::anyhow!("muse api: download b64 decode: {e}"))?;
        let mime = v["mime"].as_str().unwrap_or(att.mime.as_deref().unwrap_or("application/octet-stream")).to_string();
        let file_name = crate::adapter::safe_file_name(attachment_name, &mime);
        let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let out = std::env::temp_dir().join(format!("ab-dl-{}-{stamp}-{file_name}", std::process::id()));
        std::fs::write(&out, &bytes)?;
        Ok(DownloadedFile { path: out, file_name, mime })
    }

    /// Page-confirmed shapes (2026-12-26 bundle): session.rename {session_id, title} → {ok, error}
    /// ("not available on this VM" is ok:false); session.archive/unarchive carry the `method` echo
    /// {method:"/api/session/archive"|"…/unarchive", session_id}. Verified live on a throwaway thread.
    async fn rename_task(&self, task: &Task, name: &str) -> Result<()> {
        let title = name.trim();
        if title.is_empty() { bail!("muse: 新名字不能为空"); }
        let id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id，无法改名", task.name))?;
        self.ensure_ready().await?;
        self.api_write(json!({ "op": "rename", "sessionId": id, "title": title })).await?;
        if let Some(cur) = self.current.lock().as_mut() {
            if task_identity(cur).as_deref() == Some(id.as_str()) { cur.name = title.to_string(); }
        }
        Ok(())
    }

    async fn archive_task(&self, task: &Task) -> Result<()> { self.set_archived(task, true).await }

    async fn unarchive_task(&self, task: &Task) -> Result<()> { self.set_archived(task, false).await }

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

/// Explicit target of a task: Main by marker, a side thread by id.
/// A side task without a thread id has no provable target — fail closed
/// instead of letting it resolve to whatever the page shows.
fn target_of_task(task: &Task, op: &str) -> Result<SessionTarget> {
    if task.kind == TaskKind::Main {
        return Ok(SessionTarget::Main);
    }
    task_identity(task).map(SessionTarget::Session).ok_or_else(|| anyhow::anyhow!(
        "muse: 任务「{}」没有 thread id，无法{}", task.name, op))
}

/// Write target for the bound task, else the page's own session (the
/// unbound fallback `write_scope` has always applied to sends).
fn write_target(bound: Option<&Task>, page_url: &str, op: &str) -> Result<SessionTarget> {
    match bound {
        Some(task) => target_of_task(task, op),
        None => match url_identity(page_url) {
            Some(id) => Ok(SessionTarget::Session(id)),
            None if crate::util::url_host(page_url).as_deref() == Some("muse.ai") => Ok(SessionTarget::Main),
            None => bail!("muse: 无法确定写入目标（{}），已中止", op),
        },
    }
}

/// Build an explicit write scope. Main is a marker (the page resolves its
/// real session id); side targets must have a concrete id.
fn write_scope(bound: Option<&Task>, page_url: &str, op: &str) -> Result<Value> {
    Ok(match write_target(bound, page_url, op)? {
        SessionTarget::Main => json!({ "op": op, "main": true }),
        SessionTarget::Session(id) => json!({ "op": op, "sessionId": id }),
    })
}

/// Does the page URL provably show `target`? Side: /thread/<id> equal.
/// Main: muse.ai with no thread id (probe/write_scope convention — a
/// /thread/new or another thread is not Main). Anything else: no.
fn page_shows_target(url: &str, target: &SessionTarget) -> bool {
    match target {
        SessionTarget::Session(id) => url_identity(url).as_deref() == Some(id.as_str()),
        SessionTarget::Main => url_identity(url).is_none()
            && crate::util::url_host(url).as_deref() == Some("muse.ai"),
    }
}

/// Session id to address for reads (Bound Main -> None, resolved page-side).
fn addressed_id(bound: Option<&Task>, page_url: &str) -> Option<String> {
    match bound {
        Some(t) if t.kind == TaskKind::Main => None,
        Some(t) => task_identity(t),
        None => url_identity(page_url),
    }
}

fn is_poll_op(op: &str) -> bool { matches!(op, "activity" | "probe" | "ping") }
fn is_write_op(op: &str) -> bool { matches!(op, "send" | "decide" | "delete" | "create" | "stop" | "rename" | "archive" | "unarchive") }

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

/// Parse the page script's ping payload and accept only an explicit connected=true.
fn muse_ping_connected(raw: &Value) -> bool {
    let value = match raw.as_str() {
        Some(text) => match serde_json::from_str::<Value>(text) { Ok(value) => value, Err(_) => return false },
        None => raw.clone(),
    };
    value.get("connected").and_then(Value::as_bool) == Some(true)
}

fn recovery_settled(recovered: bool, settle: Option<usize>) -> bool {
    recovered && settle.is_some()
}

fn reconnect_generation(ctx: &AdapterContext) -> Option<u64> {
    crate::heal::recovery_epoch(ctx, "muse")
}

// Join the heartbeat / post-navigation ladder instead of attaching and settling
// in parallel. A previous socket's cancellation is not a verdict for this one.
async fn reconnect_or_join(ctx: &AdapterContext, health: &Mutex<MuseHealth>, generation: u64) -> bool {
    loop {
        if reconnect_generation(ctx) != Some(generation) { return false; }
        let election = {
            let mut h = health.lock();
            if !h.select_claim(Some(generation)) { return false; }
            h.recovery.begin()
        };
        match election {
            Ok(owner) => {
                let ok = attach_after_reconnect(ctx, generation).await;
                owner.finish(ok);
                return ok;
            }
            Err(waiter) => {
                let verdict = waiter.wait(std::time::Duration::from_secs(45)).await;
                if let Some(ok) = verdict { return ok && reconnect_generation(ctx) == Some(generation); }
                if health.lock().recovery.running() { return false; }
            }
        }
    }
}

async fn attach_after_reconnect(ctx: &AdapterContext, generation: u64) -> bool {
    if reconnect_generation(ctx) != Some(generation) { return false; }
    let probe = |wait_ms: u64| ctx.pages.render_with("muse/api", &[("req", json!({"op": "ping", "waitMs": wait_ms}).to_string())]).unwrap_or_default();
    let t0 = std::time::Instant::now();
    // skipIfActive checks tab.active in the extension; a kept attachment emulates "visible".
    let result = ctx.browse.recover_runtime(&ctx.tab_id, "ext_reconnect", 1, &probe(4_000), &probe(8_000), MUSE_KEEP_ATTACHED_MS, true).await;
    let v = match result {
        Ok(v) => v,
        Err(e) => {
            (ctx.log)(format!("op=debugger_recovery site={} muse_op=ext_reconnect reason=ext_reconnect trigger_count=1 result=failed stage=request ms={} error_code={}",
                ctx.site, t0.elapsed().as_millis(), crate::browse::error_code(&e).as_deref().unwrap_or("internal")));
            return false;
        }
    };
    // Only a structured connected=true ping verifies the candidate; a failure here does not arm backoff.
    let candidate = v["recovered"].as_bool() == Some(true);
    let settled = if candidate { settle_after_attach(ctx).await } else { None };
    let pings = settled.map_or(if candidate { SETTLE_PING_GAPS_MS.len() } else { 0 }, |i| i + 1);
    if reconnect_generation(ctx) != Some(generation) { return false; }
    let recovered = recovery_settled(candidate, settled);
    if candidate && !recovered {
        (ctx.log)(format!("op=debugger_recovery site={} muse_op=ext_reconnect stage=settle result=runtime_gone_again pings={pings}", ctx.site));
    }
    let stage = if recovered { "probe" } else if candidate { "settle" } else { v["stage"].as_str().unwrap_or("") };
    let attach = match v["attach"].as_str().unwrap_or("") {
        "attached" => "created", "reused" => "reused", other => other,
    };
    (ctx.log)(format!("op=debugger_recovery site={} muse_op=ext_reconnect reason=ext_reconnect trigger_count=1 result={} stage={} attach={} detach={} keep={} settle={} ms={}",
        ctx.site, if recovered { "recovered" } else if v["skipped"].as_bool() == Some(true) { "skipped" } else { "failed" },
        stage, attach, v["detach"].as_str().unwrap_or(""), keep_label(&v),
        settled.map(|i| (i + 1).to_string()).unwrap_or_else(|| "-".into()), t0.elapsed().as_millis()));
    recovered
}

/// Sleep before each settle ping after a successful debugger probe (ms). Pings start at ~1.5 s and the last
/// one is done by ~11 s, inside the 15 s join window: with the tab kept attached, muse's gateway took longer
/// than a single 1.5 s ping to reconnect in every cycle observed on 2026-12-27 night.
const SETTLE_PING_GAPS_MS: [u64; 3] = [1_500, 2_000, 3_000];
/// Each settle ping's own wait for the gateway snapshot (page script `waitMs`).
const SETTLE_PING_WAIT_MS: u64 = 1_500;

/// Index of the first settle ping that reported connected=true; none did -> None.
fn settle_verdict(pings: &[bool]) -> Option<usize> {
    pings.iter().position(|&ok| ok)
}

/// Patient settle after the debugger attached: one structured ping per SETTLE_PING_GAPS_MS, stopping at the
/// first connected=true. Returns the settling ping's index, or None when the gateway never came back — a real
/// failure, unlike a single early ping that only caught the gateway still connecting.
async fn settle_after_attach(ctx: &AdapterContext) -> Option<usize> {
    let probe = ctx.pages.render_with("muse/api",
        &[("req", json!({"op": "ping", "waitMs": SETTLE_PING_WAIT_MS}).to_string())]).unwrap_or_default();
    let mut pings = Vec::with_capacity(SETTLE_PING_GAPS_MS.len());
    for gap in SETTLE_PING_GAPS_MS {
        tokio::time::sleep(std::time::Duration::from_millis(gap)).await;
        let ok = ctx.browse.eval_timeout(&ctx.tab_id, &probe, 6_000).await.ok().as_ref().is_some_and(muse_ping_connected);
        pings.push(ok);
        if ok { break; }
    }
    settle_verdict(&pings)
}

fn update_disconnected_beats(op: &str, ping: &Value, beats: &mut u64) {
    if op == "ping" && muse_ping_connected(ping) { *beats = 0; }
}

fn ping_success_clears_breaker(op: &str, ping: &Value) -> bool {
    op != "ping" || muse_ping_connected(ping)
}

/// The Noise-fallback reload runs only on a real "could not revive" verdict: a recovery that was
/// skipped on cooldown/failure backoff, or whose post-attach settle ping failed, must not reload the
/// page (a skip is no verdict; a settle failure is reassessed by the next explicit operation).
/// What a user op does on finding the gateway down (user_gateway_fast_path): the page's own client state
/// decides, not a debugger recovery — with the debugger kept permanently attached that cannot revive a
/// gateway that has given up, and the user is waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FastPath { Retry, WaitClient, Reload }

fn fast_path_action(state: Option<(bool, &str)>) -> Option<FastPath> {
    match state {
        Some((true, _)) => Some(FastPath::Retry),
        Some((false, "connecting")) => Some(FastPath::WaitClient),
        Some((false, _)) => Some(FastPath::Reload),
        None => None,
    }
}

fn recovery_verdict_allows_reload(recovery: &Value) -> bool {
    recovery["recovered"].as_bool() != Some(true) && recovery["skipped"].as_bool() != Some(true)
        && !matches!(recovery["stage"].as_str(), Some("settle" | "cooldown"))
        && !matches!(recovery["error"]["code"].as_str(), Some("debugger_paused" | "tab_active" | "claim_changed"))
}

/// Controlled reload after a gateway outage: the page's client reports "error" (has given up, not still
/// retrying), the outage has lasted GATEWAY_EXHAUSTED_AFTER, a debugger recovery already failed its
/// verified settle, and the user is not looking at the tab (None = unknown -> no reload).
fn exhaustion_reload_allowed(state: &str, unhealthy_for: std::time::Duration, failure_verified: bool, tab_active: Option<bool>) -> bool {
    state == "error" && unhealthy_for >= GATEWAY_EXHAUSTED_AFTER && failure_verified && tab_active == Some(false)
}

fn recovery_failure_backoff_active(last_failure: Option<std::time::Instant>, now: std::time::Instant) -> bool {
    last_failure.is_some_and(|t| now.duration_since(t) < RECOVERY_FAILURE_BACKOFF)
}

/// keep= field of the recovery log: permanent (0.4.46 sentinel), window (bounded keepAttachedMs) or none.
fn keep_label(v: &Value) -> &'static str {
    if v["keepPermanent"].as_bool() == Some(true) { "permanent" }
    else if v["keepAttachedMs"].as_u64().is_some_and(|ms| ms > 0) { "window" }
    else { "-" }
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
async fn run_debugger_recovery(ctx: AdapterContext, health: Arc<Mutex<MuseHealth>>, heal: Arc<crate::heal::HealState>,
    reason: &str, trigger_count: u64, op: &str, landing: bool, landing_seq: u64) -> Value {
    let generation = reconnect_generation(&ctx);
    if generation.is_none() && ctx.browse.ext().is_some() {
        return json!({"recovered":false, "skipped":true, "stage":"unclaimed", "reload":false});
    }
    let election = {
        let mut h = health.lock();
        if !h.select_claim(generation) {
            return json!({"recovered":false, "skipped":true, "stage":"superseded", "reload":false});
        }
        h.recovery.begin()
    };
    let owner = match election {
        Ok(owner) => owner,
        Err(waiter) => {
            (ctx.log)(format!("op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result=waiting stage=already_running", ctx.site, op, reason, trigger_count));
            return waiter.joined().await;
        }
    };
    {
        let mut h = health.lock();
        if h.claim_epoch != generation.unwrap_or_default() {
            return json!({"recovered":false, "skipped":true, "stage":"superseded", "reload":false});
        }
        let now = std::time::Instant::now();
        // Post-landing boots have their own short gate: every full navigation of muse leaves the runtime
        // uncreated until the debugger ladder runs (2026-12-26), so the 60 s general cooldown must not
        // strand the user after a switch.
        let failed_recently = !landing && recovery_failure_backoff_active(h.last_debugger_recovery_failure, now);
        let on_cooldown = failed_recently || if landing {
            // Once per landing: a newer document (counter moved) may boot immediately.
            h.last_landing_recovery.is_some_and(|t| now.duration_since(t) < LANDING_RECOVERY_COOLDOWN) && h.last_landing_seq == landing_seq
        } else {
            h.last_debugger_recovery.is_some_and(|t| now.duration_since(t) < RECOVERY_COOLDOWN)
        };
        if on_cooldown {
            (ctx.log)(format!("op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result=skipped stage=cooldown", ctx.site, op, reason, trigger_count));
            return json!({"recovered": false, "skipped": true, "stage": "cooldown",
                "error": {"code": "recovery_cooldown", "message": "debugger recovery cooldown"}});
        }
        if landing { h.last_landing_recovery = Some(now); h.last_landing_seq = landing_seq; } else { h.last_debugger_recovery = Some(now); }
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
    // Stage 1 (2026-12-25 night): a conventional reload — chrome.tabs.reload needs no debugger and
    // revives a frozen/throttled tab — before the attach ladder. Skipped when the caller just reloaded
    // (runtime_never_created_after_reload) or when another freeze reload ran within the window.
    let mut v: Value;
    if reason != "runtime_never_created_after_reload" && heal.claim_freeze_reload() {
        let reloaded = PageReload::start(&ctx, op, reason, &format!(" trigger_count={trigger_count}"))
            .reload_and_probe(15_000, async {
                ctx.browse.eval_timeout(&ctx.tab_id, &probe(8_000), 12_000).await.ok()
                    .as_ref().is_some_and(muse_ping_connected)
            }).await;
        let ok = matches!(reloaded, Ok(true));
        v = json!({"recovered": ok, "stage": "reload", "attach": "not_needed", "commands": [], "probes": [{"ok": ok}],
            "reload": true, "detach": "not_needed", "tab": {},
            "error": if ok { Value::Null } else { json!({"code": "reload_not_enough", "message": format!("reload 后探针仍失败：{}", reloaded.err().map(|e| e.to_string()).unwrap_or_else(|| "ping 未返回".into()))}) }});
    } else {
        v = Value::Null;
    }
    if generation != reconnect_generation(&ctx) {
        return json!({"recovered":false, "skipped":true, "stage":"superseded", "reload":false});
    }
    if v["recovered"].as_bool() != Some(true) {
        // A hidden Muse tab can immediately lose its runtime again when detached.
        // Keep the attachment until the claim ends or the user cancels it.
        let result = ctx.browse.recover_runtime(
            &ctx.tab_id, reason, trigger_count, &probe(4_000), &probe(8_000), MUSE_KEEP_ATTACHED_MS,
            matches!(op, "heartbeat" | "ping" | "activity" | "probe")).await;
        v = match result {
            Ok(v) => v,
            Err(e) => {
                let msg = e.to_string();
                let message = if crate::heal::is_unknown_method(&msg) {
                    // Older extension: say what to do, and that the conventional reload was already tried.
                    format!("{msg}；本次已先尝试常规 reload（{}）", if v.is_null() { "窗口内已做过，未重复" } else { "未恢复" })
                } else { msg.clone() };
                json!({"recovered": false, "stage": "request",
                    "attach": "failed", "commands": [], "probes": [], "reload": !v.is_null(),
                    "detach": "not_needed",
                    "error": {"code": crate::browse::error_code(&e).unwrap_or_else(|| "internal".into()), "message": message}})
            }
        };
    }
    let mut recovered = v["recovered"].as_bool() == Some(true);
    if recovered {
        // Settle before anyone touches the page: right after the debugger attaches, muse's app re-evaluates
        // its hidden state and rebuilds the runtime object (2026-12-26 12:10: the next probe 4 s later saw
        // "runtime not found"), and with the tab kept attached its gateway can still be "connecting" at 1.5 s
        // (2026-12-27 night: 3/3 cycles failed a single 1.5 s settle yet were connected by the next heartbeat).
        // A successful debugger probe is therefore only a candidate: patient structured pings decide.
        // Waiters share the verified verdict, never the preliminary attach result.
        let settled = settle_after_attach(&ctx).await;
        recovered = recovery_settled(recovered, settled);
        match settled {
            Some(i) => (ctx.log)(format!("op=debugger_recovery site={} muse_op={} stage=settle result=connected ping={}", ctx.site, op, i + 1)),
            None => {
                v["recovered"] = json!(false);
                v["stage"] = json!("settle");
                v["error"] = json!({"code": "runtime_gone_again", "message": format!("{} settle pings, none reported connected=true", SETTLE_PING_GAPS_MS.len())});
                (ctx.log)(format!("op=debugger_recovery site={} muse_op={} stage=settle result=runtime_gone_again pings={}", ctx.site, op, SETTLE_PING_GAPS_MS.len()));
            }
        }
    }
    // A replaced connection cannot publish into the successor's health state.
    if generation != reconnect_generation(&ctx) {
        return json!({"recovered":false, "skipped":true, "stage":"superseded", "reload":false});
    }
    {
        let mut h = health.lock();
        if h.claim_epoch != generation.unwrap_or_default() {
            return json!({"recovered":false, "skipped":true, "stage":"superseded", "reload":false});
        }
        h.last_tab_active = v["tab"]["active"].as_bool();
        if recovered {
            h.timeout_streak = 0;
            h.last_debugger_recovery_failure = None;
            h.breaker_until = None;
        } else {
            if !landing && v["skipped"] != true
                && !matches!(v["error"]["code"].as_str(), Some("debugger_paused" | "tab_active" | "claim_changed")) {
                h.last_debugger_recovery_failure = Some(std::time::Instant::now());
            }
            if let Some(last) = if landing { h.last_landing_recovery } else { h.last_debugger_recovery } {
                // Stay in breaker until the cooldown ends: no eval storm
                // against a page recovery just failed to revive.
                h.breaker_until = Some(last + if landing { LANDING_RECOVERY_COOLDOWN } else { RECOVERY_COOLDOWN });
            }
        }
    }
    owner.finish(recovered);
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
        "op=debugger_recovery site={} muse_op={} reason={} trigger_count={} result={} stage={} attach={} lifecycle={} focus={} reload={} probe={} detach={} keep={} discarded={} frozen={} active={} lastAccessed={} ms={}{}",
        ctx.site, op, reason, trigger_count,
        if recovered { "recovered" } else if v["skipped"].as_bool() == Some(true) { "skipped" } else { "failed" },
        v["stage"].as_str().unwrap_or(""),
        v["attach"].as_str().unwrap_or(""),
        command_outcome(&v, "Page.setWebLifecycleState"),
        command_outcome(&v, "Emulation.setFocusEmulationEnabled"),
        v["reload"].as_bool().unwrap_or(false),
        if v["probes"].as_array().is_some_and(|a| a.iter().any(|p| p["ok"].as_bool() == Some(true))) { "ok" } else { "failed" },
        v["detach"].as_str().unwrap_or(""), keep_label(&v),
        field("discarded"), field("frozen"), field("active"), field("lastAccessed"),
        t0.elapsed().as_millis(),
        v["error"]["code"].as_str().map(|c| format!(" error_code={c}")).unwrap_or_default(),
    ));
    v
}

/// After a full navigation give the app time to create its runtime (poll the api ping), then run the
/// debugger boot only if it is still never-created. A probe at 1.5 s caught the app mid-boot
/// (2026-12-26 09:35): the ladder reloaded the fresh page, left it never-created again and the 15 s
/// landing gate turned every op into "恢复中". Returns the recovery result, or `recovered: true` when the
/// runtime came up by itself.
async fn landing_wait_and_boot(ctx: AdapterContext, health: Arc<Mutex<MuseHealth>>, heal: Arc<crate::heal::HealState>, wait: std::time::Duration, landing_seq: u64) -> Value {
    let t0 = std::time::Instant::now();
    loop {
        // waitMs 500: only the runtime state matters here (never-created is explicit); a 2 s wait per poll made the
        // "3 s" boot wait take 7 s (2026-12-26 10:51 trace).
        let probe = ctx.pages.render_with("muse/api", &[("req", json!({"op": "ping", "waitMs": 500}).to_string())]).unwrap_or_default();
        match ctx.browse.eval_timeout(&ctx.tab_id, &probe, 4_000).await {
            Ok(v) => {
                if muse_ping_connected(&v) { return json!({"recovered": true, "stage": "app-booted"}); }
            }
            Err(_) => {}
        }
        if t0.elapsed() >= wait { break; }
        tokio::time::sleep(std::time::Duration::from_millis(1_000)).await;
    }
    run_debugger_recovery(ctx, health, heal, "runtime_never_created_after_reload", 1, "landing", true, landing_seq).await
}

/// Run one recovery in its own task and await it: a caller that is cancelled (the console's 22 s open/read
/// cap, the hub's 4 s activity cap) must not abort the attach/probe/detach sequence halfway — the task
/// finishes, logs and clears its own flags (2026-12-26 08:26: cancelled attempts kept the landing slot on
/// cooldown and nothing ever recovered the page).
async fn spawn_recovery(ctx: AdapterContext, health: Arc<Mutex<MuseHealth>>, heal: Arc<crate::heal::HealState>,
    reason: &'static str, trigger_count: u64, op: &str, landing: bool, landing_seq: u64) -> Value {
    let op = op.to_string();
    match tokio::spawn(async move { run_debugger_recovery(ctx, health, heal, reason, trigger_count, &op, landing, landing_seq).await }).await {
        Ok(v) => v,
        Err(e) => json!({"recovered": false, "stage": "task", "error": {"code": "task_failed", "message": e.to_string()}}),
    }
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
mod page_reload_tests;

#[cfg(test)]
mod tests {
    use super::*;
    fn side(id: &str, name: &str) -> Task {
        Task { id: id.into(), name: name.into(), kind: TaskKind::Side, url: Some(format!("https://muse.ai/thread/{id}")) }
    }
    #[test]
    fn ping_health_requires_structured_connected_true() {
        assert!(muse_ping_connected(&json!({"connected": true})));
        assert!(muse_ping_connected(&json!(r#"{"connected":true,"ok":true}"#)));
        assert!(!muse_ping_connected(&json!({"connected": false})));
        assert!(!muse_ping_connected(&json!({"message": "connected true"})));
        assert!(!muse_ping_connected(&json!(r#"prefix {"connected":true}"#)));
        assert!(!muse_ping_connected(&Value::Null));

        let mut beats = 3;
        update_disconnected_beats("ping", &json!({"connected": false}), &mut beats);
        assert_eq!(beats, 3, "disconnected ping must preserve consecutive count");
        update_disconnected_beats("ping", &json!(r#"{"connected":true}"#), &mut beats);
        assert_eq!(beats, 0, "healthy ping clears consecutive count");
        beats = 2;
        update_disconnected_beats("activity", &json!({"connected": true}), &mut beats);
        assert_eq!(beats, 2, "only a healthy ping resets the ping count");
        assert!(!ping_success_clears_breaker("ping", &json!({"connected": false})));
        assert!(ping_success_clears_breaker("ping", &json!({"connected": true})));
        assert!(ping_success_clears_breaker("activity", &json!({})));
    }

    #[test]
    fn successor_claim_isolated_from_old_flight_and_backoff() {
        let mut h = MuseHealth::default();
        assert!(h.select_claim(Some(7)));
        let old = h.recovery.begin().ok().unwrap();
        let now = std::time::Instant::now();
        h.last_debugger_recovery_failure = Some(now);
        h.last_runtime_reload = Some(now);
        h.breaker_until = Some(now);
        assert!(h.select_claim(Some(7)) && h.recovery.running());
        assert!(h.select_claim(Some(8)));
        let next = h.recovery.begin().ok().unwrap();
        assert!(!h.select_claim(Some(7)));
        old.finish(true);
        assert!(h.recovery.running());
        assert_eq!((h.last_debugger_recovery_failure, h.last_runtime_reload, h.breaker_until), (None, None, None));
        next.finish(true);
    }
    #[test]
    fn ext_reconnect_deduplicates_through_settle_then_from_success() {
        use std::time::{Duration, Instant};
        let start = Instant::now();
        let end = start + Duration::from_secs(11);
        let mut h = MuseHealth::default();
        let flight = h.claim_reconnect_attach(7, start).unwrap();
        assert!(h.claim_reconnect_attach(7, start + Duration::from_secs(1)).is_none());
        assert!(h.claim_reconnect_attach(7, end).is_none());
        assert!(!flight.has_changed().unwrap(), "duplicate must not restart settle");
        assert!(h.finish_reconnect_attach(7, true, end));
        assert!(h.claim_reconnect_attach(7, end + Duration::from_millis(2_999)).is_none());
        assert!(h.claim_reconnect_attach(7, end + Duration::from_secs(3)).is_some());
    }

    #[test]
    fn ext_reconnect_failure_and_dropped_worker_leave_no_cooldown() {
        let now = std::time::Instant::now();
        let mut h = MuseHealth { timeout_streak: 3, breaker_until: Some(now), last_debugger_recovery_failure: Some(now), ..Default::default() };
        let _flight = h.claim_reconnect_attach(7, now).unwrap();
        assert!(h.finish_reconnect_attach(7, recovery_settled(true, None), now));
        let cancelled = h.claim_reconnect_attach(7, now).unwrap();
        drop(cancelled); // same receiver drop on abort or unwind, even before first poll
        let _retry = h.claim_reconnect_attach(7, now).unwrap();
        assert!(h.finish_reconnect_attach(7, false, now)); // request failure or skip (including tab_active)
        assert_eq!((h.timeout_streak, h.breaker_until, h.last_debugger_recovery_failure), (3, Some(now), Some(now)));
        assert!(h.claim_reconnect_attach(7, now).is_some());
    }

    #[test]
    fn ext_reconnect_hands_off_to_latest_connection_without_publishing_stale_success() {
        let now = std::time::Instant::now();
        let mut h = MuseHealth { timeout_streak: 3, breaker_until: Some(now), last_debugger_recovery_failure: Some(now), ..Default::default() };
        let mut flight = h.claim_reconnect_attach(7, now).unwrap();
        for generation in [8, 9, 8] { assert!(h.claim_reconnect_attach(generation, now).is_none()); }
        assert!(flight.has_changed().unwrap());
        assert!(!h.finish_reconnect_attach(7, true, now), "old result raced the handoff");
        assert_eq!((h.timeout_streak, h.breaker_until, h.last_debugger_recovery_failure), (3, Some(now), Some(now)));
        assert_eq!(*flight.borrow_and_update(), 9);
        assert!(h.claim_reconnect_attach(9, now).is_none());
        assert!(!flight.has_changed().unwrap());
        assert!(h.finish_reconnect_attach(9, true, now));
        assert_eq!((h.timeout_streak, h.breaker_until, h.last_debugger_recovery_failure), (0, None, None));
        assert!(h.claim_reconnect_attach(10, now).is_some(), "new socket owns no attachments");
    }

    #[test]
    fn debugger_recovery_requires_a_connected_settle_ping() {
        // The settle verdict is fed by muse_ping_connected (structured connected=true only) ...
        assert!(muse_ping_connected(&json!(r#"{"connected":true,"ok":true}"#)));
        assert!(!muse_ping_connected(&json!({"connected": false, "connectionState": "error"})));
        assert!(!muse_ping_connected(&json!({"error": "runtime gone"})));
        assert!(!muse_ping_connected(&Value::Null));
        // ... and settles on the FIRST connected ping, whichever it is (patient settle, 2026-12-27 night:
        // a single 1.5 s ping failed 3/3 cycles that the next heartbeat found healthy).
        assert_eq!(settle_verdict(&[true]), Some(0));
        assert_eq!(settle_verdict(&[false, true]), Some(1));
        assert_eq!(settle_verdict(&[false, false, true]), Some(2));
        assert_eq!(settle_verdict(&[false, false, false]), None, "no connected ping within the window is a real failure");
        assert_eq!(settle_verdict(&[]), None);
        assert!(recovery_settled(true, Some(0)));
        assert!(recovery_settled(true, Some(2)));
        assert!(!recovery_settled(true, None));
        assert!(!recovery_settled(false, Some(0)), "a connected ping without a successful probe is no recovery");
        // Schedule stays inside the 15 s join window even with every ping waiting its full waitMs.
        let worst: u64 = SETTLE_PING_GAPS_MS.iter().sum::<u64>() + SETTLE_PING_WAIT_MS * SETTLE_PING_GAPS_MS.len() as u64;
        assert!(SETTLE_PING_GAPS_MS.first().copied() == Some(1_500) && worst <= 12_000, "worst-case settle {worst} ms");
    }

    #[test]
    fn failed_recovery_backoff_is_distinct_and_bounded() {
        let now = std::time::Instant::now();
        assert!(!recovery_failure_backoff_active(None, now));
        assert!(recovery_failure_backoff_active(Some(now - std::time::Duration::from_secs(299)), now));
        assert!(!recovery_failure_backoff_active(Some(now - std::time::Duration::from_secs(300)), now));

    }

    #[test]
    fn exhausted_gateway_reload_is_gated() {
        let s = |secs: u64| std::time::Duration::from_secs(secs);
        // Needs: error (not connecting), sustained >= 120 s, a verified-failed recovery, tab not active.
        assert!(exhaustion_reload_allowed("error", s(120), true, Some(false)));
        assert!(exhaustion_reload_allowed("error", s(600), true, Some(false)));
        assert!(!exhaustion_reload_allowed("connecting", s(600), true, Some(false)), "still retrying: never reload under the client");
        assert!(!exhaustion_reload_allowed("error", s(119), true, Some(false)), "21:33-style episode healthy at 60 s stays untouched");
        assert!(!exhaustion_reload_allowed("error", s(600), false, Some(false)), "no verified failure yet: the recovery ladder goes first");
        assert!(!exhaustion_reload_allowed("error", s(600), true, Some(true)), "the user is looking at the page");
        assert!(!exhaustion_reload_allowed("error", s(600), true, None), "unknown tab state: fail closed");
        // Independent rate limit: one per EXHAUSTED_RELOAD_EVERY, guard clears busy on drop.
        let heal = std::sync::Arc::new(crate::heal::HealState::new());
        let g = heal.begin_exhausted_reload().expect("first claim");
        assert!(heal.begin_exhausted_reload().is_none(), "busy while the first reload runs");
        drop(g);
        assert!(heal.begin_exhausted_reload().is_none(), "inside the window after the first");
    }

    #[test]
    fn user_fast_path_follows_the_pages_own_gateway_state() {
        use FastPath::*;
        assert_eq!(fast_path_action(Some((true, "connected"))), Some(Retry));
        assert_eq!(fast_path_action(Some((true, "error"))), Some(Retry), "connected wins over a stale state label");
        assert_eq!(fast_path_action(Some((false, "connecting"))), Some(WaitClient), "the client is retrying: never reload under it");
        assert_eq!(fast_path_action(Some((false, "error"))), Some(Reload), "given up");
        assert_eq!(fast_path_action(Some((false, ""))), Some(Reload), "down with an unknown label is still down");
        assert_eq!(fast_path_action(None), None, "no well-formed ping: the ladder's job, not a blind reload");
    }

    #[test]
    fn noise_fallback_reload_needs_a_real_failure_verdict() {
        // A recovery skipped on cooldown/failure backoff is no verdict: reloading on it would turn the
        // 300 s failure backoff into a document reload every 60 s claim window.
        assert!(!recovery_verdict_allows_reload(&json!({"recovered": true, "stage": "probe"})));
        assert!(!recovery_verdict_allows_reload(&json!({"recovered": false, "skipped": true, "stage": "cooldown"})));
        assert!(!recovery_verdict_allows_reload(&json!({"recovered": false, "stage": "settle", "error": {"code": "runtime_gone_again"}})));
        for code in ["debugger_paused", "tab_active", "claim_changed"] {
            assert!(!recovery_verdict_allows_reload(&json!({"recovered":false,"stage":"request","error":{"code":code}})));
        }
        // Real failures still take the explicit conventional-reload ladder.
        assert!(recovery_verdict_allows_reload(&json!({"recovered": false, "stage": "request", "attach": "failed"})));
        assert!(recovery_verdict_allows_reload(&json!({"recovered": false, "stage": "task"})));
        assert!(recovery_verdict_allows_reload(&json!({"recovered": false})));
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
        let main = Task {
            id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()),
        };
        let bound = normalize_open(&main).unwrap();
        // Bound Main addresses primary even if the page shows a thread.
        assert_eq!(addressed_id(Some(&bound), "https://muse.ai/thread/abc"), None);
        assert!(bound_matches(&bound, &main));
        // Unbound falls back to the page's own thread.
        assert_eq!(addressed_id(None, "https://muse.ai/thread/abc").as_deref(), Some("abc"));
        assert_eq!(addressed_id(None, HOME), None);
    }
    #[test]
    fn write_scope_requires_an_explicit_target_and_preserves_main() {
        let side_task = side("thread-1", "Thread");
        assert_eq!(
            write_scope(Some(&side_task), "", "send").unwrap(),
            json!({"op":"send","sessionId":"thread-1"})
        );
        let missing_side = Task {
            id: "Thread".into(), name: "Thread".into(), kind: TaskKind::Side, url: None,
        };
        assert!(write_scope(Some(&missing_side), "", "send").is_err());
        let main = Task {
            id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()),
        };
        assert_eq!(
            write_scope(Some(&main), "https://muse.ai/thread/other", "stop").unwrap(),
            json!({"op":"stop","main":true})
        );
        assert_eq!(
            write_scope(None, "https://muse.ai/thread/page-id", "decide").unwrap(),
            json!({"op":"decide","sessionId":"page-id"})
        );
        assert_eq!(write_scope(None, HOME, "send").unwrap(), json!({"op":"send","main":true}));
        assert!(write_scope(None, "https://example.com/", "send").is_err());
    }

    #[test]
    fn staged_files_bind_to_target_and_fail_closed_elsewhere() {
        // P0-4: files staged for A must never ride a send to B (or Main),
        // and refusing must retain them, not drop them.
        let a = SessionTarget::Session("thread-a".into());
        let b = SessionTarget::Session("thread-b".into());
        let mut slot = StagedSlot::default();
        assert!(staged_for_send(&slot, &b).unwrap().is_none(), "nothing staged: plain send");
        let op = record_staged(&mut slot, a.clone(), "A".into(), vec!["/tmp/x.png".into()]).unwrap();
        // Same-target upload extends the same batch/op.
        let op2 = record_staged(&mut slot, a.clone(), "A".into(), vec!["/tmp/y.png".into()]).unwrap();
        assert_eq!(op, op2);
        assert_eq!(slot.staged.as_ref().unwrap().files.len(), 2);
        // Send to B / Main: refused, batch retained.
        assert!(staged_for_send(&slot, &b).is_err());
        assert!(staged_for_send(&slot, &SessionTarget::Main).is_err());
        assert!(slot.staged.is_some(), "mismatch retains the batch");
        // Upload for B while A is staged: refused before mixing composers.
        assert!(check_stageable(&slot, &b).is_err());
        assert!(record_staged(&mut slot, b.clone(), "B".into(), vec!["/tmp/z.png".into()]).is_err());
        assert_eq!(slot.staged.as_ref().unwrap().files.len(), 2, "refused upload adds nothing");
        // Send to A carries exactly this batch.
        let batch = staged_for_send(&slot, &a).unwrap().unwrap();
        assert_eq!(batch.op_id, op);
        // Pre-Enter failure retains for retry; confirmed send clears.
        assert!(!settle_staged(&mut slot, op, StagedOutcome::NotEntered));
        assert!(slot.staged.is_some());
        assert!(settle_staged(&mut slot, op, StagedOutcome::Sent));
        assert!(slot.staged.is_none());
        // Main is its own explicit target, distinct from any side thread.
        let op_main = record_staged(&mut slot, SessionTarget::Main, "Main chat".into(), vec!["/tmp/m.png".into()]).unwrap();
        assert!(op_main > op, "op ids are monotonic per batch");
        assert!(staged_for_send(&slot, &a).is_err());
        assert!(staged_for_send(&slot, &SessionTarget::Main).unwrap().is_some());
        // Entered-but-unknown clears (no duplicate-attachment retry), but
        // only the batch that was sent — a newer op is untouched.
        assert!(!settle_staged(&mut slot, op, StagedOutcome::EnteredUnknown));
        assert!(slot.staged.is_some(), "stale op id clears nothing");
        assert!(settle_staged(&mut slot, op_main, StagedOutcome::EnteredUnknown));
        assert!(slot.staged.is_none());
    }
    #[test]
    fn staged_target_resolution_and_page_proof() {
        let main = Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) };
        assert_eq!(target_of_task(&main, "upload").unwrap(), SessionTarget::Main);
        assert_eq!(target_of_task(&side("thread-1", "T"), "upload").unwrap(), SessionTarget::Session("thread-1".into()));
        let no_id = Task { id: "T".into(), name: "T".into(), kind: TaskKind::Side, url: None };
        assert!(target_of_task(&no_id, "upload").is_err(), "side target without id fails closed");
        // Bound wins over the page; unbound falls back to the page session.
        assert_eq!(write_target(Some(&main), "https://muse.ai/thread/other", "send").unwrap(), SessionTarget::Main);
        assert_eq!(write_target(None, "https://muse.ai/thread/page-id", "send").unwrap(), SessionTarget::Session("page-id".into()));
        assert_eq!(write_target(None, HOME, "send").unwrap(), SessionTarget::Main);
        assert!(write_target(None, "https://example.com/", "send").is_err());
        // Page proof for the composer: exact thread, Main only off-thread.
        let a = SessionTarget::Session("thread-a".into());
        assert!(page_shows_target("https://muse.ai/thread/thread-a", &a));
        assert!(!page_shows_target("https://muse.ai/thread/thread-b", &a));
        assert!(!page_shows_target(HOME, &a));
        assert!(page_shows_target(HOME, &SessionTarget::Main));
        assert!(!page_shows_target("https://muse.ai/thread/thread-a", &SessionTarget::Main));
        assert!(!page_shows_target("https://muse.ai/thread/new", &SessionTarget::Main));
        assert!(!page_shows_target("https://example.com/", &SessionTarget::Main));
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
    async fn muse_create_aborts_before_ui_when_task_list_fails() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let eval_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server_eval_count = eval_count.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else { break };
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                let body_start;
                loop {
                    let Ok(n) = stream.read(&mut buf).await else { return };
                    if n == 0 { return; }
                    request.extend_from_slice(&buf[..n]);
                    if let Some(pos) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                        body_start = pos + 4;
                        break;
                    }
                }
                let headers = String::from_utf8_lossy(&request[..body_start]);
                let content_len = headers.lines().find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length").then(|| value.trim().parse::<usize>().ok()).flatten()
                }).unwrap_or(0);
                while request.len() < body_start + content_len {
                    let Ok(n) = stream.read(&mut buf).await else { return };
                    if n == 0 { return; }
                    request.extend_from_slice(&buf[..n]);
                }
                let body: Value = serde_json::from_slice(&request[body_start..body_start + content_len]).unwrap();
                let name = body["name"].as_str().unwrap_or("");
                let value = match name {
                    "tabs" if body["arguments"]["action"] == "list" => json!({"tabs": []}),
                    "tabs" => json!({"ok": true}),
                    "eval" => {
                        if server_eval_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0 {
                            json!({"connected": true})
                        } else {
                            json!({"error": "sessions.list unavailable"})
                        }
                    }
                    _ => json!({"ok": true}),
                };
                let response = json!({"structuredContent": value}).to_string();
                let wire = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}", response.len(), response);
                let _ = stream.write_all(wire.as_bytes()).await;
            }
        });
        let calls = Arc::new(Mutex::new(Vec::<String>::new()));
        let traced = calls.clone();
        let browse = crate::browse::Browse::with_trace(
            format!("http://{addr}"), String::new(), None, false, Arc::new(|_| {}),
            Some(Arc::new(move |name, _, _, _, _| traced.lock().push(name.to_string()))),
        );
        let dir = std::env::temp_dir().join(format!("ab-muse-create-fail-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ctx = AdapterContext {
            bus: None, browse: Arc::new(browse), pages: crate::pages::Pages::load(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../page")).unwrap(),
            group: "g".into(), browser: None, site: "muse".into(), tab_id: "muse".into(),
            log: Arc::new(|_| {}),
        };
        let a = MuseAdapter::new(ctx);
        let err = a.create_task("must not send").await.unwrap_err().to_string();
        assert!(err.contains("sessions.list unavailable"), "{err}");
        let calls = calls.lock();
        assert!(!calls.iter().any(|n| n == "click" || n == "fill" || n == "press"), "unexpected page UI action: {calls:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn muse_create_goes_through_the_page_ui() {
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
        assert!(caps.create && caps.download && caps.rename && caps.archive && caps.stop && caps.upload && !caps.unarchive && caps.del, "{caps:?}");
        // No first message, no side chat: the page creates the thread from the first composer message.
        let err = a.create_task("   ").await.unwrap_err().to_string();
        assert!(err.contains("第一条消息"), "{err}");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
