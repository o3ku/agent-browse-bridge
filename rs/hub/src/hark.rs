//! hark.com adapter — pure API version (2026-12-25, April: one scheme
//! executed to the extreme, no DOM fallback). All operations are
//! page-internal fetch REST calls (page/hark/api.js) using the signed-in
//! page's own session; the DOM adapter and page/hark/*.js scrapers are
//! deleted. API failures surface as errors, never silent degradation.
//! Endpoint shapes from the 2026-12-25 probe logs: conversations
//! list/create/rename/delete, messages/history, messages/send,
//! conversations/status, files presign -> S3 PUT -> finalize.
use crate::adapter::{safe_file_name, AdapterContext, Base, Caps, SiteAdapter};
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
        })
    }
    fn base(&self) -> Base<'_> { Base { ctx: &self.ctx, family: "hark" } }
    fn tab_opts(&self) -> crate::browse::TabOpts {
        crate::browse::TabOpts { id: self.ctx.tab_id.clone(), url: CHAT.into(), browser: self.ctx.browser.clone(), keep_visible: true, keep_open: true, group: Some(self.ctx.group.clone()) }
    }

    /// One API op through page/hark/api.js. Errors are the API's own.
    async fn api(&self, req: Value) -> Result<Value> {
        let js = self.base().page("api", &[("req", req.to_string())])?;
        let raw = self.ctx.browse.eval_long(&self.ctx.tab_id, &js).await?;
        let v: Value = raw.as_str().map(|s| serde_json::from_str(s).unwrap_or(Value::Null)).unwrap_or(raw);
        if let Some(e) = v.get("error").and_then(|e| e.as_str()) {
            bail!("{e}");
        }
        if v.is_null() { bail!("hark api: empty response"); }
        Ok(v)
    }

    fn current_id(&self) -> Result<String> {
        self.current.lock().as_ref().map(|t| t.id.clone())
            .ok_or_else(|| anyhow!("hark: no conversation selected"))
    }

    async fn history_page(&self, id: &str, before: Option<&(String, i64)>) -> Result<(Vec<TranscriptMessage>, bool, Option<(String, i64)>)> {
        let mut req = json!({"op": "history", "id": id});
        if let Some((bid, bts)) = before {
            req["before"] = json!(bid);
            req["beforeCreatedAt"] = json!(bts);
        }
        let v = self.api(req).await?;
        let msgs = v["messages"].as_array().cloned().unwrap_or_default().into_iter().map(|m| {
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
        Ok((msgs, v["hasMore"].as_bool().unwrap_or(false), cursor))
    }
}

#[async_trait]
impl SiteAdapter for HarkAdapter {
    fn site(&self) -> &SiteId { &self.ctx.site }
    fn tab_id(&self) -> &str { &self.ctx.tab_id }
    fn browser_id(&self) -> Option<&str> { self.ctx.browser.as_deref() }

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
        let v = self.api(json!({"op": "status"})).await?;
        let id = self.current.lock().as_ref().map(|t| t.id.clone());
        let status = id.as_ref().and_then(|i| v["statuses"][i].as_str()).unwrap_or("");
        let busy = !status.is_empty() && status != "idle";
        Ok(Activity {
            text: if busy { status.to_string() } else { String::new() },
            busy, blocked: None, awaiting: None,
        })
    }

    async fn recover(&self) -> Result<()> {
        match self.ctx.browse.call("eval", json!({"tab": self.ctx.tab_id, "expression": "document.readyState"}), 8_000).await {
            Ok(_) => Ok(()),
            Err(e) => { if crate::browse::tab_hung(&e) { self.ctx.browse.reopen(self.tab_opts()).await?; } Ok(()) }
        }
    }

    async fn current_task(&self) -> Result<Option<Task>> {
        if let Some(t) = self.current.lock().clone() { return Ok(Some(t)); }
        let tasks = self.list_tasks().await?;
        Ok(tasks.into_iter().next())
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

    async fn open_task(&self, task: &Task) -> Result<()> {
        self.ensure_ready().await?;
        // Resolve "main"/name-shaped ids from older hub state via the list.
        let resolved = if task.id.len() == 36 {
            task.clone()
        } else {
            let tasks = self.list_tasks().await?;
            tasks.into_iter().find(|t| t.id == task.id || t.name == task.name || (task.kind == TaskKind::Main && t.kind == TaskKind::Main))
                .ok_or_else(|| anyhow!("hark: conversation \"{}\" not found via API", task.name))?
        };
        *self.current.lock() = Some(resolved);
        *self.older.lock() = None;
        *self.has_more.lock() = false;
        self.accumulated.lock().clear();
        self.pending.lock().clear();
        Ok(())
    }

    async fn send(&self, text: &str) -> Result<()> {
        let id = self.current_id()?;
        let attachments = std::mem::take(&mut *self.pending.lock());
        if text.trim().is_empty() && attachments.is_empty() {
            bail!("hark: nothing to send");
        }
        self.api(json!({"op": "send", "id": id, "message": text, "attachments": attachments})).await?;
        Ok(())
    }

    async fn read_state(&self, user_text: &str) -> Result<PageState> {
        let id = self.current_id()?;
        let (msgs, _, _) = self.history_page(&id, None).await?;
        let needle = user_text.split_whitespace().collect::<Vec<_>>().join(" ");
        let mut saw_user = false;
        let mut after = String::new();
        let mut len = 0usize;
        for (i, m) in msgs.iter().enumerate() {
            if m.role == "user" && !needle.is_empty() && m.text.split_whitespace().collect::<Vec<_>>().join(" ").contains(&needle) {
                saw_user = true;
                let rest: Vec<&str> = msgs[i + 1..].iter().take_while(|r| r.role != "user").map(|r| r.text.as_str()).collect();
                len = m.text.len() + rest.iter().map(|t| t.len()).sum::<usize>();
                after = rest.join(" ");
            }
        }
        let act = self.activity().await.unwrap_or_default();
        let sig = msgs.last().map(|m| format!("{}|{}", msgs.len(), m.id)).unwrap_or_default();
        Ok(PageState {
            url: format!("https://hark.com/project/{id}"),
            saw_user, after_user: direct_links(after.trim()), len,
            busy: act.busy, approval: None, sig,
        })
    }

    async fn signature(&self) -> Result<String> {
        let id = self.current_id()?;
        let (msgs, _, _) = self.history_page(&id, None).await?;
        Ok(msgs.last().map(|m| format!("{}|{}|{}", msgs.len(), m.id, m.text.len())).unwrap_or_default())
    }

    async fn read_transcript(&self) -> Result<Transcript> {
        let id = self.current_id()?;
        let (msgs, has_more, cursor) = self.history_page(&id, None).await?;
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
        let (msgs, has_more, next) = self.history_page(&id, Some(&cursor)).await?;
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
        Ok(self.current.lock().as_ref().map(|t| t.id == task.id || t.name == task.name).unwrap_or(false))
    }

    async fn download_attachment(&self, task: &Task, attachment_name: &str) -> Result<DownloadedFile> {
        if !self.shows_task(task).await? { self.open_task(task).await?; }
        let tx = self.read_transcript().await?;
        let href = tx.messages.iter().flat_map(|m| m.attachments.iter())
            .find(|a| a.name == attachment_name)
            .and_then(|a| a.href.clone())
            .ok_or_else(|| anyhow!("hark api: attachment \"{attachment_name}\" has no download URL in history"))?;
        let v = self.api(json!({"op": "download", "href": href})).await?;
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
        if !self.shows_task(task).await? { self.open_task(task).await?; }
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
            let v = self.api(json!({"op": "upload", "id": id, "key": key, "name": name, "contentType": content_type})).await?;
            self.pending.lock().push(v["attachment"].clone());
        }
        Ok(())
    }

    async fn decide(&self, _task: &Task, _message_id: &str, _option: &str) -> Result<String> {
        bail!("hark api: approval decide has no observed REST endpoint yet (probe a real approval first)")
    }

    async fn last_messages(&self, _n: usize) -> Result<Vec<String>> {
        let tx = self.read_transcript().await?;
        Ok(vec![tx.messages.iter().rev().take(3).map(|m| m.text.clone()).collect::<Vec<_>>().join("\n")])
    }

    fn caps(&self) -> Caps { Caps { create: true, rename: true, archive: true, del: true, ..Caps::default() } }

    async fn create_task(&self, first_text: &str) -> Result<Task> {
        self.ensure_ready().await?;
        let title: String = if first_text.trim().is_empty() { "New chat".into() } else { first_text.trim().chars().take(40).collect() };
        let v = self.api(json!({"op": "create", "title": title})).await?;
        let id = v["conversationId"].as_str().ok_or_else(|| anyhow!("hark api create: no conversationId"))?.to_string();
        let task = Task { id: id.clone(), name: title, kind: TaskKind::Project, url: Some(format!("https://hark.com/project/{id}")) };
        *self.current.lock() = Some(task.clone());
        if !first_text.trim().is_empty() {
            self.send(first_text.trim()).await?;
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
