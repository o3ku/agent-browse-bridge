//! Browse relay client — mirrors src/browse.ts. One call at a time per tab (the relay refuses a second call on a
//! busy tab), busy-retry, stuck-tab recovery, `ensureTab`, and the typed helpers the adapters use.
use crate::types::SiteId;
use anyhow::{anyhow, Result};
use hyper::{Method, Request};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use parking_lot::Mutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;

const BUSY_MS: u64 = 20_000;
const STUCK_MS: u64 = 90_000;

#[derive(Clone, Debug)]
pub struct BrowseError {
    pub tool: String,
    pub message: String,
    pub relay_down: bool,
    pub tab_hung: bool,
}

impl std::fmt::Display for BrowseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.tool, self.message)
    }
}
impl std::error::Error for BrowseError {}

impl BrowseError {
    pub(crate) fn msg(tool: &str, m: impl Into<String>) -> Self {
        BrowseError { tool: tool.into(), message: m.into(), relay_down: false, tab_hung: false }
    }
    pub(crate) fn classify(mut self) -> Self {
        let m = self.message.to_ascii_lowercase();
        self.relay_down = m.contains("connection refused") || m.contains("econnrefused") || m.contains("error sending request") || m.contains("dns error") || m.contains("connect error");
        self.tab_hung = m.contains("timed out") || m.contains("timeout") || m.contains("navigation") && m.contains("timeout") || m.contains("target closed") || m.contains("renderer") || m.contains("is busy");
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct TabOpts {
    pub id: String,
    pub url: String,
    pub browser: Option<String>,
    pub keep_visible: bool,
    pub keep_open: bool,
    pub group: Option<String>,
}

pub struct Browse {
    relay: String,
    token: String,
    cli: String,
    auto_start: bool,
    client: Client<HttpConnector, http_body_util::Full<bytes::Bytes>>,
    tab_chains: Arc<Mutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
    tab_opts: Arc<Mutex<HashMap<String, TabOpts>>>,
    tab_browser: Arc<Mutex<HashMap<String, String>>>,
    /// tab slug -> site family (`muse`/`hark`). The slug of `muse@116.vivaldi` is
    /// `muse-116-vivaldi`: the family is NOT recoverable by splitting the slug,
    /// so it is recorded at registration / ensure_tab instead of derived.
    tab_family: Arc<Mutex<HashMap<String, String>>>,
    default_browser: Arc<Mutex<Option<String>>>,
    stuck_since: Arc<Mutex<HashMap<String, Instant>>>,
    /// Last real (non-heartbeat) relay call per tab; the page heartbeat skips tabs used recently.
    last_call: Arc<Mutex<HashMap<String, Instant>>>,
    /// Relay status cache (5 s): the console polls /api/status every 2 s, relay state changes rarely.
    status_cache: Arc<Mutex<Option<(Instant, Value)>>>,
    starting: Arc<AsyncMutex<()>>,
    starting_at: Arc<Mutex<Option<Instant>>>,
    pub on_call: Option<Arc<dyn Fn(&str, u64, bool, Option<&str>) + Send + Sync>>,
    pub on_relay_up: Option<Arc<dyn Fn() + Send + Sync>>,
    pub log: Arc<dyn Fn(String) + Send + Sync>,
    /// Dedicated-extension driver (issue #4): when set, every call is translated to the protocol's method on
    /// the (browser, family) owning the tab instead of going to the relay. main.rs sets it from `driver:`.
    pub ext: Option<Arc<crate::ext::ExtRegistry>>
}

impl Browse {
    pub fn new(relay: String, token: String, cli: Option<String>, auto_start: bool, log: Arc<dyn Fn(String) + Send + Sync>) -> Self {
        Self::with_trace(relay, token, cli, auto_start, log, None)
    }

    /// `trace`: called after every relay call with (tool, ms, ok, error) — the console's 调用记录 pane.
    pub fn with_trace(relay: String, token: String, cli: Option<String>, auto_start: bool, log: Arc<dyn Fn(String) + Send + Sync>, trace: Option<Arc<dyn Fn(&str, u64, bool, Option<&str>) + Send + Sync>>) -> Self {
        let cli = cli.or_else(|| {
            let local = dirs_home().join(".local").join("bin").join(if cfg!(windows) { "browse.exe" } else { "browse" });
            local.exists().then_some(local.to_string_lossy().into_owned()).or_else(|| std::env::var("BROWSE_CLI").ok()).or_else(|| Some("browse".into()))
        }).unwrap_or_else(|| "browse".into());
        Browse {
            relay,
            token,
            cli,
            auto_start,
            // 300 s idle pool (was 90 s): heartbeat/status traffic keeps the relay connection warm anyway, and a
            // longer pool avoids a fresh TCP handshake after a quiet stretch. Loopback only, no fd pressure.
            client: Client::builder(TokioExecutor::new()).pool_idle_timeout(Duration::from_secs(300)).build(HttpConnector::new()),
            tab_chains: Arc::default(),
            tab_opts: Arc::default(),
            tab_browser: Arc::default(),
            tab_family: Arc::default(),
            default_browser: Arc::default(),
            stuck_since: Arc::default(),
            last_call: Arc::default(),
            status_cache: Arc::default(),
            starting: Arc::default(),
            starting_at: Arc::default(),
            on_call: trace,
            on_relay_up: None,
            log,
            ext: None,
        }
    }

    fn chain(&self, tab: &str) -> Arc<AsyncMutex<()>> {
        self.tab_chains.lock().entry(tab.to_string()).or_insert_with(|| Arc::new(AsyncMutex::new(()))).clone()
    }

    /// When the tab last had a real (non-heartbeat) relay call, if ever in this process.
    pub fn last_call(&self, tab: &str) -> Option<Instant> { self.last_call.lock().get(tab).copied() }

    /// One call at a time per tab; retries "busy"; re-spawns the relay when it is down; recovers a stuck tab.
    pub async fn call(&self, name: &str, args: Value, timeout_ms: u64) -> Result<Value> {
        self.call_impl(name, args, timeout_ms, true).await
    }

    /// Heartbeat variant: same path, but does not count as tab activity for the skip check.
    pub async fn call_heartbeat(&self, name: &str, args: Value, timeout_ms: u64) -> Result<Value> {
        self.call_impl(name, args, timeout_ms, false).await
    }

    async fn call_impl(&self, name: &str, args: Value, timeout_ms: u64, touch: bool) -> Result<Value> {
        let t0 = Instant::now();
        // `tabs new` addresses the tab by `id`, every other call by `tab`;
        // missing the `id` form sent family "" to the extension
        // (`unknown site: ` with an empty name).
        let tab = args.get("tab").and_then(|t| t.as_str())
            .or_else(|| args.get("id").and_then(|t| t.as_str()))
            .unwrap_or("").to_string();
        if let Some(ext) = &self.ext { return self.ext_call(ext, name, args, timeout_ms, touch).await; }
        if touch && !tab.is_empty() { self.last_call.lock().insert(tab.clone(), Instant::now()); }
        // Scope every tab call to the browser that owns the tab id. Two browsers may use the same tab id
        // (`muse` in Edge, `muse-he` in Helium is the convention, but after a browser restart the relay resolves a bare
        // id to whichever browser claimed it first -> "relay error" on the other one). ensure_tab recorded the owner.
        let mut args = args;
        // (navigate is the exception: the relay takes `browser` only when navigate opens a tab, i.e. without `tab`.)
        if !tab.is_empty() && name != "navigate" && args.get("browser").is_none() {
            let known = self.tab_browser.lock().get(&tab).cloned();
            let b = match known { Some(b) => Some(b), None => self.default_browser_id().await };
            if let Some(b) = b { if let Some(o) = args.as_object_mut() { o.insert("browser".into(), Value::String(b)); } }
        }
        let chain = self.chain(&tab);
        let _permit = chain.lock().await;
        let r = self.call_retry(name, args.clone(), timeout_ms, t0, &tab).await;
        match r {
            Ok(v) => {
                if !tab.is_empty() {
                    self.stuck_since.lock().remove(&tab);
                }
                if let Some(f) = &self.on_call {
                    f(name, t0.elapsed().as_millis() as u64, true, None);
                }
                Ok(v)
            }
            Err(e) => {
                let e = e.downcast::<BrowseError>().map(|b| b.classify()).unwrap_or_else(|_| BrowseError::msg(name, "relay error"));
                let mut err = e;
                if err.relay_down && self.auto_start {
                    self.ensure_relay().await?;
                    match self.call_retry(name, args, timeout_ms, t0, &tab).await {
                        Ok(v) => {
                            if let Some(f) = &self.on_call {
                                f(name, t0.elapsed().as_millis() as u64, true, None);
                            }
                            return Ok(v);
                        }
                        Err(e2) => err = e2.downcast::<BrowseError>().map(|b| b.classify()).unwrap_or(BrowseError::msg(name, "relay error")),
                    }
                }
                if let Some(f) = &self.on_call {
                    f(name, t0.elapsed().as_millis() as u64, false, Some(&err.message));
                }
                Err(anyhow!("{}", err))
            }
        }
    }

    async fn call_retry(&self, name: &str, args: Value, timeout_ms: u64, t0: Instant, tab: &str) -> Result<Value> {
        let mut attempt = 0u64;
        loop {
            match self.call_inner(name, &args, timeout_ms).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    let msg = e.to_string();
                    let busy = msg.to_ascii_lowercase().contains("is busy: another call is running");
                    if !busy || t0.elapsed().as_millis() as u64 > BUSY_MS || attempt >= 25 {
                        if busy {
                            self.note_busy(tab).await;
                        }
                        return Err(e);
                    }
                    tokio::time::sleep(Duration::from_millis((200 + attempt * 150).min(1_000))).await;
                    attempt += 1;
                }
            }
        }
    }

    async fn call_inner(&self, name: &str, args: &Value, timeout_ms: u64) -> Result<Value> {
        let url = format!("{}/tools/call", self.relay);
        let body = json!({ "name": name, "arguments": args });
        let req = Request::builder().method(Method::POST).uri(&url).header("authorization", format!("Bearer {}", self.token)).header("content-type", "application/json");
        let req = req.body(http_body_util::Full::new(bytes::Bytes::from(body.to_string()))).map_err(|e| anyhow!("{}", BrowseError::msg(name, e.to_string())))?;
        let fut = async {
            let res = self.client.request(req).await.map_err(|e| anyhow!("{}", BrowseError::msg(name, format!("error sending request: {e}"))))?;
            let (parts, body) = res.into_parts();
            let bytes = http_body_util::BodyExt::collect(body).await.map_err(|e| BrowseError::msg(name, e.to_string()))?.to_bytes();
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let data: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
            let content_text = data.get("content").and_then(|c| c.get(0)).and_then(|c| c.get("text")).and_then(|t| t.as_str()).unwrap_or("").to_string();
            if parts.status.as_u16() >= 400 || data.get("error").is_some_and(|e| !e.is_null()) || data.get("isError").and_then(|b| b.as_bool()).unwrap_or(false) {
                let msg = match data.get("error") {
                    Some(Value::String(s)) => s.clone(),
                    Some(Value::Object(o)) => o.get("message").and_then(|m| m.as_str()).unwrap_or(&content_text).to_string(),
                    _ if !content_text.is_empty() => content_text,
                    _ => format!("HTTP {}", parts.status.as_u16()),
                };
                return Err(anyhow!("{}", BrowseError::msg(name, msg)));
            }
            if let Some(sc) = data.get("structuredContent") {
                if !sc.is_null() {
                    return Ok(sc.clone());
                }
            }
            Ok(serde_json::from_str(&content_text).unwrap_or(Value::String(content_text)))
        };
        match tokio::time::timeout(Duration::from_millis(timeout_ms), fut).await {
            Ok(r) => r,
            Err(_) => Err(anyhow!("{}", BrowseError::msg(name, format!("timed out after {timeout_ms} ms waiting for page")))),
        }
    }

    /// A tab that keeps answering "busy" long after any of our calls could still be running holds a relay-side
    /// operation that never finished: close it (by numeric id) and reopen with its last options.
    async fn note_busy(&self, tab: &str) {
        let since = *self.stuck_since.lock().entry(tab.to_string()).or_insert_with(Instant::now);
        if since.elapsed().as_millis() < u128::from(STUCK_MS) {
            return;
        }
        (self.log)(format!("browse: 标签页 {tab} 已经 busy {}s，关闭后重开", since.elapsed().as_secs()));
        if let Ok(Value::Object(_)) = self.call_inner("status", &json!({}), 15_000).await {
            let list = self.call_inner("tabs", &json!({}), 15_000).await.unwrap_or(Value::Null);
            let hit = list.get("tabs").and_then(|t| t.as_array()).and_then(|a| a.iter().find(|t| t.get("id").and_then(|i| i.as_str()) == Some(tab)));
            let numeric = hit.and_then(|h| h.get("tab")).and_then(|t| t.as_i64());
            let Some(numeric) = numeric else {
                (self.log)(format!("browse: 标签页 {tab} 一直 busy，但它已经不存在了"));
                self.stuck_since.lock().remove(tab);
                return;
            };
            let _ = self.call_inner("tabs", &json!({"action":"close","tab":numeric}), 15_000).await;
            let opts = self.tab_opts.lock().get(tab).cloned();
            if let Some(opts) = opts {
                let browser = self.tab_browser.lock().get(tab).cloned();
                let _ = self.call_inner("tabs", &json!({"action":"new","id":opts.id,"url":opts.url,"keepVisible":opts.keep_visible,"keepOpen":opts.keep_open,"group":opts.group,"browser":browser}), 60_000).await;
            }
            self.stuck_since.lock().remove(tab);
        }
    }

    /// Resolve once the relay answers; spawn it first if needed. Concurrent callers share one attempt.
    pub async fn ensure_relay(&self) -> Result<()> {
        if let Some(ext) = &self.ext { return ext.wait_connected(Duration::from_secs(30)).await; }
        if self.call_inner("status", &json!({}), 5_000).await.is_ok() {
            return Ok(());
        }
        let _g = self.starting.lock().await;
        let recent = self.starting_at.lock().map(|at| at.elapsed() < Duration::from_secs(10)).unwrap_or(false);
        if recent && self.call_inner("status", &json!({}), 5_000).await.is_ok() {
            return Ok(());
        }
        self.start_relay().await
    }

    async fn start_relay(&self) -> Result<()> {
        (self.log)("Browse relay 不可达，正在启动 `browse serve` …".into());
        // Detached on Windows via `cmd /c start /b` so restarting the hub never takes the relay down with it.
        let mut cmd = if cfg!(windows) {
            let comspec = std::env::var("ComSpec").unwrap_or_else(|_| "cmd.exe".into());
            let mut c = tokio::process::Command::new(comspec);
            c.args(["/c", "start", "", "/b", &self.cli, "serve"]);
            c
        } else {
            let mut c = tokio::process::Command::new(&self.cli); c.args(["serve"]); c
        };
        cmd.stdin(std::process::Stdio::null()).stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null());
        #[cfg(windows)]
        cmd.creation_flags(0x0000_0008); // DETACHED_PROCESS
        let _ = cmd.spawn();
        *self.starting_at.lock() = Some(Instant::now());
        let t0 = Instant::now();
        while t0.elapsed() < Duration::from_secs(40) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if self.call_inner("status", &json!({}), 5_000).await.is_ok() {
                (self.log)(format!("Browse relay 已就绪（{}s）", t0.elapsed().as_secs()));
                if let Some(f) = &self.on_relay_up {
                    f();
                }
                return Ok(());
            }
        }
        Err(anyhow!("Browse relay 启动超时：请手动运行 `browse serve`"))
    }

    /// `tabs new` with the same id re-opens the tab if the user closed it; otherwise it is a no-op.
    /// Record which browser owns a tab id (from config, at startup, before the relay is even up).
    /// The relay's default browser id, looked up once (and again if it was not known yet, e.g. before the relay came up).
    async fn default_browser_id(&self) -> Option<String> {
        if let Some(d) = self.default_browser.lock().clone() { return Some(d); }
        // call_inner, not call(): status has no tab, and going through call() would recurse.
        let st = self.call_inner("status", &json!({}), 15_000).await.ok()?;
        let id = st.get("extension").and_then(|e| e.get("browsers")).and_then(|a| a.as_array()).and_then(|a| a.iter().find(|b| b.get("default").and_then(|d| d.as_bool()).unwrap_or(false))).and_then(|b| b.get("id")).and_then(|i| i.as_str()).map(String::from);
        if let Some(id) = &id { *self.default_browser.lock() = Some(id.clone()); }
        id
    }

    pub fn register_browser(&self, tab: &str, browser: Option<String>) {
        if let Some(b) = browser { self.tab_browser.lock().insert(tab.to_string(), b); }
    }

    /// Record which site family a tab slug belongs to (main.rs knows the site
    /// key; the slug alone does not — `muse@116.vivaldi` slugs to
    /// `muse-116-vivaldi`, and splitting that on `@`/`-`/`.` guesses wrong).
    pub fn register_family(&self, tab: &str, family: &str) {
        self.tab_family.lock().insert(tab.to_string(), family.to_string());
    }

    /// Family for an extension call addressed by tab slug: the registered
    /// mapping first, then the call's own URL host (`tabs new` / navigate),
    /// then a bare `muse`/`hark` tab id. Never the slug itself — the
    /// extension only accepts the family name (`unknown site: muse-116-vivaldi`).
    fn family_for_tab(&self, tab: &str, args: &Value) -> String {
        if let Some(f) = self.tab_family.lock().get(tab) { return f.clone(); }
        let url = args.get("url").and_then(|u| u.as_str()).map(String::from)
            .or_else(|| self.tab_opts.lock().get(tab).map(|o| o.url.clone()))
            .unwrap_or_default();
        if let Some(f) = family_for_url(&url) { return f.to_string(); }
        let f = crate::types::family_of(tab);
        if f == "muse" || f == "hark" { f.to_string() } else { String::new() }
    }

    /// One tab per (browser, site). The relay keeps every tab the hub ever opened (a browser restart loses the
    /// ids, a config change renames them, a 0x0 reopen leaves the old one behind), so a browser accumulates
    /// `muse`, `muse-he` and `muse-helium-this-computer` for the same muse.ai. Close the ones this hub does not use:
    /// in our group, in the same browser, on a page of the same site (by host), with another id. The user's own
    /// tabs (no group, or lent) are never touched. Called once per site before its ensure_tab.
    pub async fn prune_duplicates(&self, keep_tab: &str, browser: Option<&str>, host: &str, group: &str) -> Result<usize> {
        if let Some(ext) = &self.ext {
            // Extension: `prune {site}` on the extension (it only ever closes pages it marked); before the browser
            // is connected there is nothing to prune and nobody to ask — the adapter's first ensure_ready prunes.
            let browser = browser.map(String::from).or_else(|| self.tab_browser.lock().get(keep_tab).cloned()).or_else(|| ext.browser_for(&self.family_for_tab(keep_tab, &json!({}))));
            let Some(browser) = browser.filter(|b| ext.conn(b).is_some()) else { return Ok(0) };
            let r = self.call("prune", json!({"tab": keep_tab, "browser": browser}), 15_000).await?;
            return Ok(r.get("closed").and_then(|c| c.as_u64()).unwrap_or(0) as usize);
        }
        let list = self.call_inner("tabs", &json!({"action":"list"}), 20_000).await?;
        let tabs = list.get("tabs").and_then(|t| t.as_array()).cloned().unwrap_or_default();
        let mut closed = 0usize;
        for t in tabs {
            let id = t.get("id").and_then(|x| x.as_str()).unwrap_or("");
            let same_browser = match browser { Some(b) => t.get("browser").and_then(|x| x.as_str()) == Some(b), None => true };
            let url = t.get("url").and_then(|x| x.as_str()).unwrap_or("");
            let same_host = url.starts_with(&format!("https://{host}/")) || url.starts_with(&format!("http://{host}/")) || url == format!("https://{host}");
            let ours = t.get("group").and_then(|g| g.as_str()) == Some(group) && !t.get("lent").and_then(|l| l.as_bool()).unwrap_or(false);
            if ours && same_browser && same_host && id != keep_tab && !id.is_empty() {
                let num = t.get("tab").and_then(|x| x.as_i64()).unwrap_or(0);
                if num > 0 && self.call_inner("tabs", &json!({"action":"close","tab":num}), 15_000).await.is_ok() { closed += 1; }
            }
        }
        Ok(closed)
    }

    pub async fn ensure_tab(&self, opts: TabOpts) -> Result<Value> {
        self.tab_opts.lock().insert(opts.id.clone(), opts.clone());
        if let Some(b) = &opts.browser {
            self.tab_browser.lock().insert(opts.id.clone(), b.clone());
        }
        if let Some(f) = family_for_url(&opts.url) {
            self.tab_family.lock().insert(opts.id.clone(), f.to_string());
        }
        self.call("tabs", json!({"action":"new","id":opts.id,"url":opts.url,"keepVisible":opts.keep_visible,"keepOpen":opts.keep_open,"group":opts.group,"browser":opts.browser}), 60_000).await
    }

    /// Close the tab (even if its page is hung) and open it fresh; the next ensure_ready() waits for the page.
    pub async fn reopen(&self, opts: TabOpts) -> Result<()> {
        let _ = self.call("tabs", json!({"action":"close","tab":opts.id}), 15_000).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        self.ensure_tab(opts).await?;
        Ok(())
    }

    pub async fn snapshot(&self, tab: &str) -> Result<String> {
        Ok(self.call("snapshot", json!({"tab":tab,"maxItems":200}), 120_000).await?.as_str().unwrap_or("").to_string())
    }

    pub async fn click(&self, tab: &str, target: &str) -> Result<Value> {
        let is_ref = target.chars().all(|c| c.is_ascii_alphanumeric()) && (target.starts_with('e') || target.starts_with('a') || target.starts_with('f'));
        let args = if is_ref { json!({"tab":tab,"ref":target}) } else { json!({"tab":tab,"selector":target}) };
        self.call("click", args, 120_000).await
    }

    pub async fn press(&self, tab: &str, target: &str, key: &str) -> Result<Value> {
        let is_ref = target.chars().all(|c| c.is_ascii_alphanumeric()) && (target.starts_with('e') || target.starts_with('a') || target.starts_with('f'));
        let args = if is_ref { json!({"tab":tab,"ref":target,"key":key}) } else { json!({"tab":tab,"selector":target,"key":key}) };
        self.call("press", args, 120_000).await
    }

    pub async fn upload(&self, tab: &str, files: Vec<String>) -> Result<Value> {
        self.call("upload", json!({"tab":tab,"files":files,"selector":"input[type=file]"}), 180_000).await
    }

    pub async fn fill_submit(&self, tab: &str, ref_: &str, value: &str, force: bool) -> Result<Value> {
        self.call("fill", json!({"tab":tab,"ref":ref_,"value":value,"submit":true,"force":force}), 120_000).await
    }

    /// fill_submit addressed by CSS selector instead of a snapshot ref: saves the full accessibility-tree
    /// snapshot (maxItems 200) that finding the composer ref used to cost on every send. Callers fall back to
    /// snapshot+ref when the relay rejects the selector form.
    pub async fn fill_submit_selector(&self, tab: &str, selector: &str, value: &str, force: bool) -> Result<Value> {
        self.call("fill", json!({"tab":tab,"selector":selector,"value":value,"submit":true,"force":force}), 120_000).await
    }

    /// Raw eval; returns the `value` when the relay wraps one.
    pub async fn eval(&self, tab: &str, expression: &str) -> Result<Value> {
        let r = self.call("eval", json!({"tab":tab,"expression":expression}), 120_000).await?;
        if let Some(o) = r.as_object() {
            if let Some(v) = o.get("value") {
                return Ok(v.clone());
            }
        }
        Ok(r)
    }

    /// Page heartbeat / wake probe: one read-only eval returning "<readyState>:<composer?>:<url>".
    /// No navigation, click or reload; pure local JS in the page, consumes no agent quota.
    /// Short timeout so a hung page fails fast. The URL lets the heartbeat spot a login page.
    pub async fn ping(&self, tab: &str) -> Result<Value> {
        self.call_heartbeat("eval", json!({"tab":tab,"expression":"document.readyState + ':' + (!!document.querySelector('[data-hatch-composer-root] textarea, [data-testid=\"chat-input\"], textarea, [contenteditable=\"true\"]')) + ':' + location.href"}), 8_000).await
    }

    pub async fn navigate(&self, tab: &str, url: &str) -> Result<Value> {
        let r = self.call("navigate", json!({"tab":tab,"url":url}), 120_000).await;
        match &r { Ok(v) => eprintln!("navigate -> {}: {}", &url[..url.len().min(50)], v), Err(e) => eprintln!("navigate -> {}: ERR {e}", &url[..url.len().min(50)]) }
        r
    }

    pub async fn reload(&self, tab: &str) -> Result<Value> {
        self.call("navigate", json!({"tab":tab,"reload":true}), 120_000).await
    }

    /// Relay / extension / browsers state for the console's status card.
    pub async fn status(&self) -> Value {
        if let Some(ext) = &self.ext { return ext.status_json(); }
        if let Some((at, v)) = self.status_cache.lock().as_ref() {
            if at.elapsed() < Duration::from_secs(5) { return v.clone(); }
        }
        let v = self.call("status", json!({}), 15_000).await.unwrap_or(Value::Null);
        *self.status_cache.lock() = Some((Instant::now(), v.clone()));
        v
    }

    pub fn tabs_for_site(&self, site: &SiteId) -> Option<TabOpts> {
        self.tab_opts.lock().get(site).cloned()
    }

    fn trace(&self, name: &str, t0: Instant, ok: bool, err: Option<&str>) {
        if let Some(f) = &self.on_call { f(name, t0.elapsed().as_millis() as u64, ok, err); }
    }

    /// Extension driver: the adapters keep speaking the relay's tool vocabulary; each call becomes the protocol's
    /// method on the (browser, family) that owns the tab (docs/ext-protocol.md §4). Same per-tab chain, same
    /// trace, same "driver down -> wait -> retry once" shape as the relay path; `not_claimed`/`tab_gone` on an
    /// idempotent method re-run the claim allocation once before giving up.
    async fn ext_call(&self, ext: &Arc<crate::ext::ExtRegistry>, name: &str, args: Value, timeout_ms: u64, touch: bool) -> Result<Value> {
        let t0 = Instant::now();
        let deadline = t0 + Duration::from_millis(timeout_ms);
        // `tabs new` addresses the tab by `id`, every other call by `tab`;
        // missing the `id` form sent family "" to the extension
        // (`unknown site: ` with an empty name).
        let tab = args.get("tab").and_then(|t| t.as_str())
            .or_else(|| args.get("id").and_then(|t| t.as_str()))
            .unwrap_or("").to_string();
        if touch && !tab.is_empty() { self.last_call.lock().insert(tab.clone(), Instant::now()); }
        let (method, params, mut idempotent) = match ext_request(name, &args) {
            Ok(Some(x)) => x,
            Ok(None) => return Ok(ext.status_json()),
            Err(e) => { self.trace(name, t0, false, Some(&e.message)); return Err(anyhow!("{}", e)); }
        };
        // Protocol §7: an eval's idempotency is the call site's to declare. The hub's own heartbeat probe is the
        // read-only eval (touch = false); every other eval may carry side effects and is never repeated.
        if method == "eval" { idempotent = !touch; }
        let family = self.family_for_tab(&tab, &args);
        // `close_tab` is addressed by tab id (console "close leftover page"): no family routing, no waiting.
        let on_tab = (method == "close_tab").then(|| args.get("tab").and_then(|t| t.as_i64()).filter(|n| *n > 0)).flatten();
        let browser = match on_tab {
            Some(_) => String::new(),
            None => args.get("browser").and_then(|b| b.as_str()).map(String::from)
                .or_else(|| self.tab_browser.lock().get(&tab).cloned())
                .or_else(|| ext.browser_for(&family))
                .unwrap_or_default(),
        };
        let chain = self.chain(&tab);
        let _permit = chain.lock().await;
        let r = ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await;
        let r = match r {
            // Never written (no connection for that browser): wait for the driver within the SAME budget, once.
            Err(e) if e.code == "not_connected" && !e.sent && on_tab.is_none() => {
                let _ = ext.wait_connected(deadline.saturating_duration_since(Instant::now()).min(Duration::from_secs(5))).await;
                if Instant::now() >= deadline { Err(e) } else { ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await }
            }
            Err(e) if idempotent && matches!(e.code.as_str(), "not_claimed" | "tab_gone") && on_tab.is_none() => {
                ext.reallocate(&browser);
                let nap = (deadline.saturating_duration_since(Instant::now())).min(Duration::from_millis(300));
                tokio::time::sleep(nap).await;
                if Instant::now() >= deadline { Err(e) } else { ext_send(ext, on_tab, &browser, &family, method, &params, deadline).await }
            }
            // Written and then lost (supersede/revoke/liveness): the outcome is unknown — never repeated (§7).
            other => other,
        };
        match r {
            Ok(v) => {
                self.trace(name, t0, true, None);
                if !tab.is_empty() { self.stuck_since.lock().remove(&tab); }
                // `Browse::snapshot()` reads the outline as a string; the protocol wraps it as {outline}.
                // A reply without one is a protocol violation, not an empty page: say so instead of
                // handing the adapters a silent empty outline to misread as "nothing on the page".
                if method == "snapshot" {
                    return match v.get("outline").filter(|o| o.is_string()) {
                        Some(o) => Ok(o.clone()),
                        None => { self.trace(name, t0, false, Some("snapshot reply missing outline")); Err(anyhow!("snapshot: extension reply missing outline")) }
                    };
                }
                Ok(v)
            }
            Err(e) => { let be = e.to_browse(name); self.trace(name, t0, false, Some(&be.message)); Err(anyhow!("{}", be)) }
        }
    }
}

fn summarize_args(name: &str, args: &Value) -> String {
    let mut s = String::new();
    if let Some(o) = args.as_object() {
        for (k, v) in o {
            if k == "expression" || k == "value" {
                let t = v.as_str().unwrap_or("");
                s.push_str(&format!("{k}=<{} chars> ", t.chars().count()));
            } else {
                s.push_str(&format!("{k}={} ", v));
            }
        }
    }
    format!("{name} {s}")
}

fn dirs_home() -> std::path::PathBuf {
    std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")).map(std::path::PathBuf::from).unwrap_or_default()
}

/// One extension request from the driver: by tab id (`close_tab`) or by the (browser, family) owning the tab.
async fn ext_send(ext: &Arc<crate::ext::ExtRegistry>, on_tab: Option<i64>, browser: &str, family: &str, method: &'static str, params: &Value, deadline: Instant) -> std::result::Result<Value, crate::ext::ExtError> {
    // Upload is a sequence on a LAN browser (chunked content, §4) and one
    // path call on a loopback one; the registry decides by peer address.
    if method == "upload" && on_tab.is_none() {
        let files: Vec<String> = params.get("files").and_then(|f| f.as_array())
            .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect()).unwrap_or_default();
        let selector = params.get("selector").and_then(|x| x.as_str()).unwrap_or("input[type=file]");
        return ext.upload(browser, family, &files, selector, deadline).await;
    }
    match on_tab {
        Some(tab_id) => ext.call_on_tab(tab_id, method, params.clone(), deadline).await,
        None => ext.call(browser, family, method, params.clone(), deadline).await,
    }
}

/// The relay addressed click/press/fill by `ref` or `selector`; the protocol wants them as explicit,
/// exclusive fields (§4). Anything that is not a ref-shaped string is a selector.
fn target_args(args: &Value) -> Value {
    // Browse::click/press/fill_submit* already chose the key by `is_ref`; pass that choice through.
    match (args.get("ref").and_then(|v| v.as_str()), args.get("selector").and_then(|v| v.as_str())) {
        (Some(r), _) => json!({ "ref": r }),
        (_, Some(sel)) => json!({ "selector": sel }),
        _ => json!({}),
    }
}

/// Site family for a page URL host, or None off-site.
fn family_for_url(url: &str) -> Option<&'static str> {
    let host = url.split("://").nth(1).unwrap_or(url).split(['/', ':', '?', '#']).next().unwrap_or("");
    match host { "muse.ai" => Some("muse"), "hark.com" => Some("hark"), _ => None }
}

/// Relay tool call -> protocol method (docs/ext-protocol.md §4). `Ok(None)` = answer from the hub's own
/// registry state (status / tabs list). The stage-3 primitives map 1:1; a pre-stage-3 extension
/// answers them with unknown_method, which the adapters surface as a clear driver error.
fn ext_request(name: &str, args: &Value) -> std::result::Result<Option<(&'static str, Value, bool)>, BrowseError> {
    let s = |k: &str| args.get(k).and_then(|v| v.as_str()).unwrap_or("").to_string();
    Ok(Some(match name {
        "eval" => ("eval", json!({ "expression": s("expression") }), true),
        "navigate" if args.get("reload").and_then(|r| r.as_bool()).unwrap_or(false) => ("reload", json!({}), true),
        "navigate" => ("navigate", json!({ "url": s("url") }), true),
        "prune" => ("prune", json!({}), true),
        // Stage 3 (real input): explicit ref | selector, both trusted clicks (protocol §4).
        "snapshot" => ("snapshot", json!({ "maxItems": args.get("maxItems").cloned().unwrap_or(json!(200)), "within": args.get("within") }), true),
        "click" => ("click", target_args(args), false),
        "press" => ("press", { let mut p = target_args(args); p["key"] = json!(s("key")); p }, false),
        "fill" => ("fill", { let mut p = target_args(args); p["value"] = json!(s("value")); p["submit"] = json!(args.get("submit").and_then(|b| b.as_bool()).unwrap_or(false)); p["force"] = json!(args.get("force").and_then(|b| b.as_bool()).unwrap_or(false)); p }, false),
        "upload" => ("upload", json!({ "files": args.get("files").cloned().unwrap_or(json!([])), "selector": args.get("selector").cloned().unwrap_or(json!("input[type=file]")) }), false),
        "tabs" => match s("action").as_str() {
            "new" => ("open", json!({ "url": s("url"), "active": false }), true),
            "close" => match args.get("tab").and_then(|t| t.as_i64()) {
                Some(n) => ("close_tab", json!({ "tabId": n }), true),
                None => ("close", json!({}), true),
            },
            _ => return Ok(None),
        },
        "status" => return Ok(None),
        other => return Err(BrowseError::msg(other, "unknown tool for the extension driver")),
    }))
}

#[cfg(test)]
mod ext_request_tests {
    use super::*;
    #[test]
    fn relay_vocabulary_maps_to_protocol_methods() {
        let (m, p, i) = ext_request("eval", &json!({"tab":"muse","expression":"1+1"})).unwrap().unwrap();
        assert_eq!((m, i), ("eval", true)); assert_eq!(p["expression"], "1+1");
        assert_eq!(ext_request("navigate", &json!({"tab":"muse","reload":true})).unwrap().unwrap().0, "reload");
        assert_eq!(ext_request("navigate", &json!({"tab":"muse","url":"https://muse.ai/x"})).unwrap().unwrap().1["url"], "https://muse.ai/x");
        let (m, p, _) = ext_request("tabs", &json!({"action":"new","id":"muse","url":"https://muse.ai/"})).unwrap().unwrap();
        assert_eq!((m, p["active"].clone()), ("open", json!(false)));
        assert_eq!(ext_request("tabs", &json!({"action":"close","tab":17})).unwrap().unwrap().0, "close_tab");
        assert_eq!(ext_request("tabs", &json!({"action":"close","tab":"muse"})).unwrap().unwrap().0, "close");
        assert!(ext_request("tabs", &json!({"action":"list"})).unwrap().is_none());
        assert!(ext_request("status", &json!({})).unwrap().is_none());
        let (m, p, idem) = ext_request("click", &json!({"tab":"muse","ref":"e1"})).unwrap().unwrap();
        assert_eq!((m, idem, p.clone()), ("click", false, json!({ "ref": "e1" })));
        let (m, p, _) = ext_request("click", &json!({"tab":"muse","selector":"[data-ab-new=\"1\"]"})).unwrap().unwrap();
        assert_eq!((m, p.clone()), ("click", json!({ "selector": "[data-ab-new=\"1\"]" })));
        let (_, p, _) = ext_request("press", &json!({"tab":"muse","selector":"body","key":"Escape"})).unwrap().unwrap();
        assert_eq!(p, json!({ "selector": "body", "key": "Escape" }));
        let (_, p, idem) = ext_request("fill", &json!({"tab":"muse","selector":"textarea","value":"hi","submit":true,"force":true})).unwrap().unwrap();
        assert_eq!((p, idem), (json!({ "selector": "textarea", "value": "hi", "submit": true, "force": true }), false));
        let (_, p, _) = ext_request("snapshot", &json!({"tab":"muse","maxItems":200})).unwrap().unwrap();
        assert_eq!(p, json!({ "maxItems": 200, "within": null }));
        let (_, p, _) = ext_request("upload", &json!({"tab":"muse","files":["C:/tmp/a.pdf"],"selector":"input[type=file]"})).unwrap().unwrap();
        assert_eq!(p, json!({ "files": ["C:/tmp/a.pdf"], "selector": "input[type=file]" }));
        assert!(ext_request("bogus", &json!({})).is_err());
    }
    #[test]
    fn dotted_node_tab_slug_resolves_to_family_not_slug() {
        // Regression: node `116.vivaldi` -> site `muse@116.vivaldi` -> tab
        // slug `muse-116-vivaldi`; family_of(slug) returned the whole slug
        // and the extension rejected every call `unknown site: muse-116-vivaldi`,
        // while `tabs new` (addressed by `id`, not `tab`) sent family "".
        let b = Browse::new("http://127.0.0.1:19988".into(), String::new(), None, false, Arc::new(|_| {}));
        b.register_family("muse-116-vivaldi", "muse");
        assert_eq!(b.family_for_tab("muse-116-vivaldi", &json!({})), "muse");
        // Unregistered: the ensure_tab URL still identifies the family.
        assert_eq!(b.family_for_tab("hark-116-vivaldi", &json!({"id":"hark-116-vivaldi","url":"https://hark.com/chat"})), "hark");
        assert_eq!(family_for_url("https://muse.ai/thread/x"), Some("muse"));
        assert_eq!(family_for_url("https://example.com/"), None);
    }
}

pub fn tab_hung(e: &anyhow::Error) -> bool {
    e.downcast_ref::<BrowseError>().map(|b| b.tab_hung).unwrap_or(false)
}

/// A snapshot ref like e12 / a12 / f1a3.
pub fn is_ref(target: &str) -> bool {
    static RE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"^(e\d+|a\d+|f[0-9a-f]+)$").unwrap());
    RE.is_match(target)
}

/// First `- <role> "<name>" [ref=eN` line's ref for role/name (refOf in browse.ts).
pub fn ref_of(outline: &str, role: &str, name: &str) -> Option<String> {
    let pat = format!("- {role} \"{name}\"");
    for line in outline.lines() {
        let t = line.trim_start();
        if t.starts_with(&pat) || (name.is_empty() && t.starts_with(&format!("- {role} \""))) {
            if let Some(i) = t.find("[ref=") {
                let r = &t[i + 5..];
                if let Some(j) = r.find(|c: char| c == ']' || c == ' ') {
                    return Some(r[..j].to_string());
                }
            }
        }
    }
    None
}

/// refOf with a regex on the accessible name.
pub fn ref_of_re(outline: &str, role: &str, re: &regex::Regex) -> Option<String> {
    for line in outline.lines() {
        let t = line.trim_start();
        let pat = format!("- {role} \"");
        if let Some(rest) = t.strip_prefix(&pat) {
            if let Some(end) = rest.find('"') {
                if re.is_match(&rest[..end]) {
                    if let Some(i) = t.find("[ref=") {
                        let r = &t[i + 5..];
                        if let Some(j) = r.find(|c: char| c == ']' || c == ' ') {
                            return Some(r[..j].to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

pub fn describe_error(e: &anyhow::Error) -> String {
    e.to_string()
}

/// Wait for the page to show its composer. `probe_js` must return "<readyState>|<composer?>". Patient with a
/// navigation still in flight and with a busy relay. Returns false only when the page has been complete without a
/// composer for ~8 s, or after `timeout_ms`. 8 s of complete-without-composer is enough for a slow SPA mount
/// (the loading state resets the counter, so only a settled page counts); longer just delays the reload path.
pub async fn wait_composer(browse: &Browse, tab: &str, probe_js: &str, timeout_ms: u64) -> bool {
    let t0 = Instant::now();
    let mut complete_without: u64 = 0;
    while t0.elapsed().as_millis() < u128::from(timeout_ms) {
        let state = match browse.call("eval", serde_json::json!({"tab":tab,"expression":probe_js}), 8_000).await {
            Ok(v) => v.as_str().map(|s| s.to_string()).or_else(|| v.as_object().and_then(|o| o.get("value")).and_then(|x| x.as_str()).map(|s| s.to_string())).unwrap_or_default(),
            Err(_) => "busy|".into(),
        };
        if state.ends_with("|true") {
            return true;
        }
        let loading = state == "busy|" || !state.starts_with("complete");
        if loading {
            complete_without = 0;
        } else {
            complete_without += 400;
        }
        if complete_without >= 8_000 {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    }
    false
}
