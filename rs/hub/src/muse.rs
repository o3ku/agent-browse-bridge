//! muse.ai adapter: borrowed page connection only (2026-12-25).
//! Read AND write go through page/muse/api.js -> the page's own gateway
//! snapshot sendRequest (sessions.list / chat.history / chat.stream /
//! session.delete, confirmed in April's probe logs) + store activity +
//! onEvent tap. No DOM scripts remain for muse and there is no DOM
//! fallback (April: one scheme to the extreme; failures error directly).
//! Methods not yet observed (rename/archive/unarchive/stop/upload/
//! attachment download/approval decide) error explicitly and their caps
//! are off, rather than guessing params at a real account.
use crate::adapter::{AdapterContext, Base, Caps, SiteAdapter};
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
    /// chat.history limit; load_older raises it (no cursor observed yet).
    history_limit: Mutex<usize>,
    last_history_count: Mutex<usize>,
}

impl MuseAdapter {
    pub fn new(ctx: AdapterContext) -> Arc<dyn SiteAdapter> {
        Arc::new(MuseAdapter { ctx, pruned: std::sync::atomic::AtomicBool::new(false), history_limit: Mutex::new(200), last_history_count: Mutex::new(0) })
    }
    fn base(&self) -> Base<'_> {
        Base { ctx: &self.ctx, family: "muse" }
    }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: HOME.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }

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
    /// Session id chat.history / chat.stream should address: thread id
    /// from the page URL, None for Main (api.js resolves the primary
    /// session_id from sessions.list, as the page itself always passes one).
    async fn current_session_id(&self) -> Option<String> {
        url_identity(&self.base().url().await.unwrap_or_default())
    }
    async fn history_messages(&self) -> Result<(Vec<TranscriptMessage>, bool)> {
        let mut req = json!({"op": "history", "limit": *self.history_limit.lock()});
        if let Some(id) = self.current_session_id().await { req["sessionId"] = json!(id); }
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
    async fn current_thread_name(&self) -> Result<Option<String>> {
        let url = self.base().url().await.unwrap_or_default();
        let Some(id) = url_identity(&url) else { return Ok(None) };
        let tasks = self.list_tasks().await?;
        Ok(tasks.into_iter().find(|t| t.id == id).map(|t| t.name))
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
        // Readiness = gateway snapshot reachable (borrowed connection).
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
        if let Some(id) = url_identity(&url) {
            let name = self.current_thread_name().await?.unwrap_or_else(|| url.clone());
            Ok(Some(Task { id, name, kind: TaskKind::Side, url: Some(url) }))
        } else {
            Ok(Some(Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: Some(HOME.into()) }))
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

    async fn open_task(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        if task.kind == TaskKind::Main {
            if self.base().url().await? != HOME { self.ctx.browse.navigate(&self.ctx.tab_id, HOME).await?; }
            let landed = self.base().wait_for(|| async {
                let at = self.base().url().await.unwrap_or_default();
                Ok(url_identity(&at).is_none() && crate::util::url_host(&at).as_deref() == Some("muse.ai"))
            }, 15_000, true).await?;
            if !landed {
                let at = self.base().url().await.unwrap_or_default();
                bail!("muse: 打开 Main chat 后页面仍在 {}，拒绝把该内容当 Main chat", crate::util::truncate_chars(&at, 80));
            }
            return Ok(());
        }
        // Identity is the thread id (task.url, else task.id); navigate by
        // canonical URL and REQUIRE landing on that identity. No sidebar
        // row clicking remains.
        let want_id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id（id={} url={:?}），无法按 id 打开；请刷新任务列表", task.name, task.id, task.url))?;
        let url = format!("https://muse.ai/thread/{want_id}");
        if url_identity(&self.base().url().await?).as_deref() != Some(want_id.as_str()) {
            self.ctx.browse.navigate(&self.ctx.tab_id, &url).await?;
        }
        let landed = self.base().wait_for(|| async { Ok(url_identity(&self.base().url().await?).as_deref() == Some(want_id.as_str())) }, 15_000, true).await?;
        if !landed {
            let at = self.base().url().await.unwrap_or_default();
            bail!("muse: 打开「{}」未落到目标会话（want thread {want_id}，页面在 {}），拒绝显示其它会话内容", task.name, crate::util::truncate_chars(&at, 80));
        }
        Ok(())
    }

    async fn send(&self, text: &str) -> Result<()> {
        if text.trim().is_empty() {
            bail!("muse: 附件发送方法未确认，暂不支持只发附件（文本发送走 chat.stream）");
        }
        let act = self.activity().await.unwrap_or_default();
        if let Some(b) = &act.blocked { bail!("muse: 无法发送——{b}"); }
        // open_task already navigated; address that session explicitly.
        // Main: no sessionId, api.js resolves the primary session.
        let mut req = json!({"op": "send", "text": text});
        if let Some(id) = self.current_session_id().await { req["sessionId"] = json!(id); }
        let v = self.api(req).await?;
        // chat.stream result is definitive (message_id); no composer
        // polling, and no retry that could double-send.
        if v["messageId"].as_str().unwrap_or("").is_empty() {
            bail!("muse: chat.stream 未返回 message_id，发送结果未知（不要重发，先看转录确认）");
        }
        Ok(())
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
        self.shows_task_with(&url, task).await
    }
    /// Strict identity only: side task matches by thread id (url or id),
    /// never by name alone.
    async fn shows_task_with(&self, url: &str, task: &Task) -> Result<bool> {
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
        self.ensure_ready().await?;
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        // Observed widget-option flow sends the option text via
        // chat.stream; do exactly that, addressed to this session.
        let mut req = json!({"op": "decide", "text": label});
        if task.kind != TaskKind::Main {
            let id = task_identity(task).ok_or_else(|| anyhow::anyhow!("muse: 任务「{}」没有 thread id，无法 decide", task.name))?;
            req["sessionId"] = json!(id);
        }
        let v = self.api(req).await?;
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
        Caps { create: true, stop: false, rename: false, archive: false, unarchive: false, del: true }
    }

    async fn create_task(&self, first_text: &str) -> Result<Task> {
        if first_text.trim().is_empty() {
            bail!("muse: 新建会话需要首条消息（空 side chat 的创建方法未确认，不猜）");
        }
        self.ensure_ready().await?;
        let v = self.api(json!({"op": "create", "text": first_text.trim()})).await?;
        let id = v["sessionId"].as_str().unwrap_or("").to_string();
        if id.is_empty() { bail!("muse: 新建未返回 session_id，结果未知（先刷新列表确认，不要重发）"); }
        let url = format!("https://muse.ai/thread/{id}");
        // Leave the tab showing the new session; name from sessions.list
        // once it appears (title may lag the first message).
        let task = Task { id: id.clone(), name: id.clone(), kind: TaskKind::Side, url: Some(url) };
        self.open_task(&task).await?;
        let named = self.list_tasks().await.ok()
            .and_then(|tasks| tasks.into_iter().find(|t| t.id == id));
        Ok(named.unwrap_or(task))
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
        if url_identity(&self.base().url().await.unwrap_or_default()).as_deref() == Some(id.as_str()) {
            self.ctx.browse.navigate(&self.ctx.tab_id, HOME).await?;
        }
        Ok(())
    }
}
