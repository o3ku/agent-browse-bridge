//! Task-centric sessions for the web console (src/session.ts). The unit of work is a site task (hark project /
//! muse thread), not an IM chat. Reads answer even while a send holds the site lock (a send may hold it for minutes).
use crate::adapter::SiteAdapter;
use crate::hub::{wait_reply, Hub};
use crate::types::*;
use anyhow::{anyhow, bail, Result};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Default, serde::Deserialize)]
pub struct TaskRef {
    pub site: SiteId,
    pub name: String,
    /// Thread/project id — the primary key; name is display only.
    #[serde(default)] pub id: Option<String>,
    #[serde(default)] pub url: Option<String>,
    /// Read the transcript even when the page signature is unchanged.
    #[serde(default)] pub full: Option<bool>,
}

#[derive(Serialize, Clone)]
pub struct ReadOut {
    pub messages: Vec<TranscriptMessage>,
    /// Wire name is camelCase: the console reads `r.hasMoreOlder` (as session::older already emitted);
    /// without the rename this serialised as `has_more_older` and the console never saw the value.
    #[serde(rename = "hasMoreOlder")]
    pub has_more_older: bool,
    pub task: Task,
    pub url: String,
    pub showing: bool,
    #[serde(skip_serializing_if = "Option::is_none")] pub activity: Option<Activity>,
    #[serde(skip_serializing_if = "Option::is_none")] pub unchanged: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")] pub superseded: Option<bool>,
}

/// A caller-supplied URL is only usable as task identity when it actually
/// identifies that task. Console tabs persist `url: ''` for tasks whose URL
/// was never learned, and a stale tab can carry the site home URL: treating
/// either as identity resolved a side chat as kind=Main, so open "succeeded"
/// on the Main chat page and its transcript rendered under the side chat's
/// name without ever driving the remote page. Such refs must resolve by name.
fn usable_task_url(site: &str, name: &str, url: Option<&str>) -> Option<String> {
    let url = url.map(str::trim).filter(|u| !u.is_empty())?;
    if name != "Main chat" && url_identity(url).is_none() { return None; }
    let _ = site;
    Some(url.to_string())
}

pub struct Sessions {
    hub: Arc<Hub>,
    task_cache: Mutex<HashMap<SiteId, (Instant, Vec<Task>)>>,
    listing: Mutex<HashMap<SiteId, Arc<tokio::sync::Mutex<()>>>>,
    sig: Mutex<HashMap<String, String>>,
    open_seq: Mutex<HashMap<SiteId, u64>>,
    /// Opens currently executing per site. The already-showing fast
    /// path must not bypass the site lock while another switch is in
    /// flight: re-selecting A while an older B switch holds the lock
    /// would return showing=A, then B lands last (issue #12 review).
    open_inflight: Mutex<HashMap<SiteId, usize>>,
    /// Per-site activity snapshot: (fetched_at, value). Issue #13 #3: a page event marks ONE site's
    /// entry stale (served at once, re-probed in the background), never the whole map — one node
    /// changing must not make every other node re-probe (measured 508 ms with one slow node before).
    activity_cache: Mutex<HashMap<SiteId, (Instant, Activity)>>,
    /// Sites whose browser is offline: skip activity/current probes until this instant (60 s), instead
    /// of a wait_connected burn per status poll. Cleared the moment the node re-registers.
    offline_until: Mutex<HashMap<SiteId, Instant>>,
    /// Per-site page-current snapshot (fetched_at, value); same discipline as activity_cache.
    current_cache: Mutex<HashMap<SiteId, (Instant, Option<Task>)>>,
    /// Single-flight guards for the COLD probe path (a site with no value yet is probed on the caller's
    /// path, bounded): polls every 2 s must not pile page evals onto the per-tab chain while one probe
    /// is still running (that queue is what a chat switch waits behind).
    current_busy: Arc<tokio::sync::Mutex<()>>,
    activities_busy: Arc<tokio::sync::Mutex<()>>,
    /// Background refreshes in flight (stale-while-revalidate), one per site and kind at most.
    current_refreshing: Mutex<std::collections::HashSet<SiteId>>,
    activities_refreshing: Mutex<std::collections::HashSet<SiteId>>,
    prevent_sleep: bool,
}

impl Sessions {
    pub fn new(hub: Arc<Hub>) -> Arc<Self> { Self::with_prevent_sleep(hub, true) }

    pub fn with_prevent_sleep(hub: Arc<Hub>, prevent_sleep: bool) -> Arc<Self> {
        Arc::new(Sessions { hub, task_cache: Mutex::new(HashMap::new()), listing: Mutex::new(HashMap::new()), sig: Mutex::new(HashMap::new()), open_seq: Mutex::new(HashMap::new()), open_inflight: Mutex::new(HashMap::new()), activity_cache: Mutex::new(HashMap::new()), offline_until: Mutex::new(HashMap::new()), current_cache: Mutex::new(HashMap::new()), current_busy: Arc::new(tokio::sync::Mutex::new(())), activities_busy: Arc::new(tokio::sync::Mutex::new(())), current_refreshing: Mutex::new(std::collections::HashSet::new()), activities_refreshing: Mutex::new(std::collections::HashSet::new()), prevent_sleep })
    }

    /// Tasks of one site; served from cache for 60 s unless `refresh`. Concurrent refreshes share one page read.
    pub async fn tasks(&self, site: &str, refresh: bool) -> Result<Vec<Task>> {
        if !refresh { if let Some((at, t)) = self.task_cache.lock().get(site) { if at.elapsed() < Duration::from_secs(60) { return Ok(t.clone()); } } }
        let key = self.listing.lock().entry(site.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone();
        let _g = key.lock().await;
        if !refresh { if let Some((at, t)) = self.task_cache.lock().get(site) { if at.elapsed() < Duration::from_secs(60) { return Ok(t.clone()); } } }
        let tasks = self.hub.with_site(site.to_string(), |a| async move { a.list_tasks().await }, Some(15_000)).await?;
        self.task_cache.lock().insert(site.to_string(), (Instant::now(), tasks.clone()));
        Ok(tasks)
    }

    /// The console paints cached groups immediately, then fetches only stale or explicitly refreshed sites.
    pub fn cached_lists(&self) -> TaskList {
        let mut out = TaskList::new();
        for site in self.hub.sites() {
            let c = self.task_cache.lock().get(&site).map(|(at, t)| (at.elapsed() >= Duration::from_secs(60), t.clone()));
            out.insert(site, TaskListEntry { tasks: c.as_ref().map(|(_, t)| t.clone()).unwrap_or_default(), error: None, stale: Some(c.as_ref().map(|(st, _)| *st).unwrap_or(true)) });
        }
        out
    }

    pub async fn task_list(&self, site: &str, refresh: bool) -> TaskListEntry {
        match tokio::time::timeout(Duration::from_secs(45), self.tasks(site, refresh)).await {
            Ok(Ok(t)) => TaskListEntry { tasks: t, error: None, stale: Some(false) },
            Ok(Err(e)) => TaskListEntry { tasks: self.task_cache.lock().get(site).map(|(_, t)| t.clone()).unwrap_or_default(), error: Some(e.to_string()), stale: None },
            Err(_) => TaskListEntry { tasks: self.task_cache.lock().get(site).map(|(_, t)| t.clone()).unwrap_or_default(), error: Some(format!("{site} 任务列表读取超时（45s），站点可能卡住；稍后重试或重启浏览器")), stale: None },
        }
    }

    pub async fn task_lists(&self, refresh: bool) -> TaskList {
        // Sites are independent tabs: list them concurrently instead of serially (a slow site used to delay
        // every site after it; per-tab relay calls still serialize inside browse).
        let pairs: Vec<(SiteId, TaskListEntry)> = futures::future::join_all(self.hub.sites().into_iter().map(|site| async move {
            let e = self.task_list(&site, refresh).await;
            (site, e)
        })).await;
        pairs.into_iter().collect()
    }

    /// Fresh window for status snapshots (the console polls status every 2 s).
    const SNAPSHOT_FRESH: Duration = Duration::from_millis(1500);

    /// What each site instance is doing right now (issue #13 #3, per-site snapshot): fresh entries are
    /// returned as is; a stale entry is returned at once and re-probed in the background; only a site
    /// with no value yet is probed on the caller's path (bounded 4 s). A slow node therefore never
    /// delays the answer for the others once it has answered once.
    pub async fn activities(self: &Arc<Self>) -> HashMap<SiteId, Activity> {
        let (mut out, cold, stale) = self.activity_snapshot();
        if !stale.is_empty() { self.refresh_activities(stale); }
        if cold.is_empty() { return out; }
        let Ok(_probe_guard) = self.activities_busy.clone().try_lock_owned() else { return out; };
        let probed = self.probe_activities(&cold).await;
        let now = Instant::now();
        for (site, act) in probed { self.activity_cache.lock().insert(site.clone(), (now, act.clone())); out.insert(site, act); }
        out
    }

    /// (served values, sites with no value yet, sites whose value is stale)
    fn activity_snapshot(&self) -> (HashMap<SiteId, Activity>, Vec<SiteId>, Vec<SiteId>) {
        let now = Instant::now();
        let cache = self.activity_cache.lock();
        let offline = self.offline_until.lock();
        let mut out = HashMap::new();
        let mut cold = Vec::new();
        let mut stale = Vec::new();
        for site in self.hub.sites() {
            let is_offline = offline.get(&site).is_some_and(|t| now < *t);
            match cache.get(&site) {
                Some((at, act)) => { out.insert(site.clone(), act.clone()); if !is_offline && now.duration_since(*at) >= Self::SNAPSHOT_FRESH { stale.push(site); } }
                None if is_offline => { out.insert(site.clone(), Activity::default()); }
                None => cold.push(site),
            }
        }
        (out, cold, stale)
    }

    /// Probe `sites` concurrently (independent tabs). A failure keeps the last good value, or the
    /// default when there is none; `not_connected` backs the site off for 60 s.
    async fn probe_activities(self: &Arc<Self>, sites: &[SiteId]) -> Vec<(SiteId, Activity)> {
        futures::future::join_all(sites.iter().cloned().map(|site| async move {
            let a = self.hub.adapter(&site).ok();
            let cached = || self.activity_cache.lock().get(&site).map(|(_, x)| x.clone()).unwrap_or_default();
            let act = match a {
                Some(a) => match tokio::time::timeout(Duration::from_secs(4), a.activity()).await {
                    Ok(Ok(mut v)) => { if let Some(b) = &v.blocked { v.blocked = Some(dedupe_blocked(b)); } v }
                    Ok(Err(e)) => {
                        if crate::browse::error_code(&e).as_deref() == Some("not_connected") {
                            self.offline_until.lock().insert(site.clone(), Instant::now() + Duration::from_secs(60));
                        }
                        cached()
                    }
                    Err(_) => cached(),
                },
                None => Activity::default(),
            };
            (site, act)
        })).await
    }

    /// Stale-while-revalidate: at most one background refresh per site; the caller already got the
    /// last good value, so a slow probe lands on the next poll instead of on this response.
    fn refresh_activities(self: &Arc<Self>, due: Vec<SiteId>) {
        let due: Vec<SiteId> = { let mut r = self.activities_refreshing.lock(); due.into_iter().filter(|s| r.insert(s.clone())).collect() };
        if due.is_empty() { return; }
        let me = self.clone();
        tokio::spawn(async move {
            let probed = me.probe_activities(&due).await;
            let now = Instant::now();
            for (site, act) in probed { me.activity_cache.lock().insert(site, (now, act)); }
            me.activities_refreshing.lock().retain(|s| !due.contains(s));
        });
    }

    /// A page-change event arrived for this site (issue #13 #3/#4): mark THIS site's activity and
    /// page-current snapshots stale — served at once, re-probed in the background — instead of
    /// dropping the whole map and re-probing every node.
    pub fn invalidate_activity(&self, site: &str) {
        let old = Instant::now() - Duration::from_secs(3600);
        if let Some((at, _)) = self.activity_cache.lock().get_mut(site) { *at = old; }
        if let Some((at, _)) = self.current_cache.lock().get_mut(site) { *at = old; }
    }

    /// The node behind `sites` re-registered (issue #13 #3): lift its offline back-off at once and
    /// ask for a fresh snapshot (the stale value is served until the background probe lands).
    pub fn node_back_online(&self, sites: impl IntoIterator<Item = SiteId>) {
        let mut off = self.offline_until.lock();
        let sites: Vec<SiteId> = sites.into_iter().collect();
        for s in &sites { off.remove(s); }
        drop(off);
        for s in sites { self.invalidate_activity(&s); }
    }

    /// When each snapshot was last fetched (epoch ms): the console's "last valid update" column.
    pub fn snapshot_times(&self) -> (HashMap<SiteId, i64>, HashMap<SiteId, i64>) {
        let act = self.activity_cache.lock().iter().map(|(k, (at, _))| (k.clone(), epoch_ms(*at))).collect();
        let cur = self.current_cache.lock().iter().map(|(k, (at, _))| (k.clone(), epoch_ms(*at))).collect();
        (act, cur)
    }

    pub async fn blocked(self: &Arc<Self>) -> HashMap<SiteId, String> {
        self.activities().await.into_iter().map(|(k, v)| (k, v.blocked.unwrap_or_default())).collect()
    }

    /// The task each site's page currently shows (issue #13 #3, per-site snapshot, same discipline as
    /// activities()): cold sites are probed here (bounded 6 s, single-flight); stale ones are served
    /// from the last good value and refreshed in the background.
    pub async fn current(self: &Arc<Self>) -> HashMap<SiteId, Option<Task>> {
        let (mut out, cold, stale) = self.current_snapshot();
        if !stale.is_empty() { self.refresh_current(stale); }
        if cold.is_empty() { return out; }
        let Ok(_probe_guard) = self.current_busy.clone().try_lock_owned() else { return out; };
        let mut probed = self.probe_current(&cold).await;
        self.enrich_current(&mut probed);
        let now = Instant::now();
        for (site, t) in probed { self.current_cache.lock().insert(site.clone(), (now, t.clone())); out.insert(site, t); }
        out
    }

    fn current_snapshot(&self) -> (HashMap<SiteId, Option<Task>>, Vec<SiteId>, Vec<SiteId>) {
        let now = Instant::now();
        let cache = self.current_cache.lock();
        let offline = self.offline_until.lock();
        let mut out = HashMap::new();
        let mut cold = Vec::new();
        let mut stale = Vec::new();
        for site in self.hub.sites() {
            let is_offline = offline.get(&site).is_some_and(|t| now < *t);
            match cache.get(&site) {
                Some((at, t)) => { out.insert(site.clone(), t.clone()); if !is_offline && now.duration_since(*at) >= Self::SNAPSHOT_FRESH { stale.push(site); } }
                None if is_offline => { out.insert(site.clone(), None); }
                None => cold.push(site),
            }
        }
        (out, cold, stale)
    }

    /// Probe `sites` concurrently: each leg is a page eval on its own tab.
    async fn probe_current(self: &Arc<Self>, sites: &[SiteId]) -> HashMap<SiteId, Option<Task>> {
        let pairs: Vec<(SiteId, Option<Task>)> = futures::future::join_all(sites.iter().cloned().map(|site| async move {
            // hark maps a project uuid to its name only after a listing (a cheap API read, no navigation).
            if family_of(&site) == "hark" { let _ = tokio::time::timeout(Duration::from_secs(3), self.tasks(&site, false)).await; }
            let a = self.hub.adapter(&site).ok();
            let t = match a { Some(a) => tokio::time::timeout(Duration::from_secs(6), a.current_task()).await.ok().and_then(|r| r.ok()).flatten(), None => None };
            (site, t)
        })).await;
        pairs.into_iter().collect()
    }

    fn refresh_current(self: &Arc<Self>, due: Vec<SiteId>) {
        let due: Vec<SiteId> = { let mut r = self.current_refreshing.lock(); due.into_iter().filter(|s| r.insert(s.clone())).collect() };
        if due.is_empty() { return; }
        let me = self.clone();
        tokio::spawn(async move {
            let mut probed = me.probe_current(&due).await;
            me.enrich_current(&mut probed);
            let now = Instant::now();
            for (site, t) in probed { me.current_cache.lock().insert(site, (now, t)); }
            me.current_refreshing.lock().retain(|s| !due.contains(s));
        });
    }

    /// Enrich the page-current task from the last listing by identity:
    /// with the sidebar collapsed (or an older extension) the page name
    /// is unreadable and arrives as the raw URL, which matched nothing
    /// in the sidebar even though the id was the listed chat's.
    fn enrich_current(&self, out: &mut HashMap<SiteId, Option<Task>>) {
        let cache = self.task_cache.lock();
        for (site, cur) in out.iter_mut() {
            let Some(cur) = cur else { continue };
            let Some(cid) = task_identity(cur) else { continue };
            if let Some((_, tasks)) = cache.get(site) {
                if let Some(known) = tasks.iter().find(|t| task_identity(t).as_deref() == Some(cid.as_str())) {
                    cur.id = cid;
                    if name_is_unknown(&cur.name) && !name_is_unknown(&known.name) { cur.name = known.name.clone(); }
                    if cur.url.is_none() { cur.url = known.url.clone(); }
                }
            }
        }
    }

    /// The page moved (open/create): every page-current entry goes stale, i.e. is re-probed in the
    /// background while the last value keeps being served.
    fn drop_current_cache(&self) {
        let old = Instant::now() - Duration::from_secs(3600);
        for (_, (at, _)) in self.current_cache.lock().iter_mut() { *at = old; }
    }
    async fn resolve(&self, r: &TaskRef) -> Result<(Task, Arc<dyn SiteAdapter>)> {
        let adapter = self.hub.adapter(&r.site)?;
        // Id is the primary key: construct the canonical URL and navigate
        // the remote tab in place; name only labels it (renames sync via list).
        if let Some(id) = r.id.as_deref().map(str::trim).filter(|i| !i.is_empty() && *i != r.name && *i != "main") {
            let url = usable_task_url(&r.site, &r.name, r.url.as_deref())
                .filter(|u| url_identity(u).as_deref() == Some(id))
                .unwrap_or_else(|| if family_of(&r.site) == "hark" { format!("https://hark.com/project/{id}") } else { format!("https://muse.ai/thread/{id}") });
            let cached = self.task_cache.lock().get(&r.site)
                .and_then(|(_, t)| t.iter().find(|t| task_identity(t).as_deref() == Some(id)).cloned());
            let task = match cached {
                // A cached row without its href must not send open down the
                // sidebar-click path: identity is known, use canonical URL.
                Some(mut c) => { c.id = id.to_string(); c.url = Some(url); c }
                None => Task { id: id.to_string(), name: r.name.clone(), kind: if family_of(&r.site) == "hark" { TaskKind::Project } else { TaskKind::Side }, url: Some(url) },
            };
            return Ok((task, adapter));
        }
        // A ref that carries its URL needs no task listing (listing opens the site's drawer / side panel).
        // Empty/home URLs are not identity (see usable_task_url): fall through to name resolution.
        if let Some(url) = &usable_task_url(&r.site, &r.name, r.url.as_deref()) {
            let cached = self.task_cache.lock().get(&r.site).and_then(|(_, t)| t.iter().find(|t| t.url.as_deref() == Some(url.as_str())).cloned());
            // A cached task for this URL under a DIFFERENT name means the
            // caller's name->URL mapping is stale; keep the caller's name so
            // the page-identity check can catch it instead of relabeling.
            let task = match cached {
                Some(c) if c.name == r.name => c,
                _ => Task { id: url.clone(), name: r.name.clone(), kind: if family_of(&r.site) == "muse" { if url.contains("/thread/") { TaskKind::Side } else { TaskKind::Main } } else { TaskKind::Project }, url: Some(url.clone()) },
            };
            return Ok((task, adapter));
        }
        let tasks = self.tasks(&r.site, false).await?;
        let mut task = tasks.iter().find(|t| t.name == r.name).cloned().or_else(|| tasks.iter().find(|t| t.name.eq_ignore_ascii_case(&r.name)).cloned());
        if task.is_none() {
            let want = r.name.trim().to_lowercase();
            let strip = |x: &str| strip_status_suffix(x).to_lowercase();
            // Exact (status-stripped) match only: prefix matching resolved
            // "Fix Word" to "Fix Word doc v2" — a different task.
            task = tasks.iter().find(|t| strip(&t.name) == want).cloned();
        }
        if task.is_none() { if let Some(url) = usable_task_url(&r.site, &r.name, r.url.as_deref()) { task = Some(Task { id: url.clone(), name: r.name.clone(), kind: if family_of(&r.site) == "muse" { TaskKind::Side } else { TaskKind::Project }, url: Some(url) }); } }
        let mut task = task.ok_or_else(|| anyhow!("[{}] 没有任务 \"{}\"", r.site, r.name))?;
        // List and open must be same-source: a cached list entry without a
        // URL would force open to re-find the row in a panel that may have
        // collapsed since. Refresh the list once (same tab, same rows) to
        // pick up the row href; failure keeps the cached task.
        if task.url.is_none() && task.kind != TaskKind::Main {
            if let Ok(fresh) = self.tasks(&r.site, true).await {
                if let Some(t) = fresh.iter().find(|t| t.name == task.name && t.url.is_some()) { task = t.clone(); }
            }
        }
        Ok((task, adapter))
    }

    /// Prove the page currently shows `task` (probe identity + name). On
    /// success returns the page task (its URL binds ordinal duplicates).
    async fn verify_page(&self, adapter: &Arc<dyn SiteAdapter>, task: &Task) -> Result<Task> {
        let p = adapter.probe().await?;
        let Some(page) = p.task else {
            bail!("[{}] 页面当前不在任何会话上，无法确认「{}」", adapter.site(), task.name);
        };
        // Ordinal/no-URL target: page name base must match; the landed URL
        // then becomes the binding (open_task verified the row click).
        let ordinal_bind = task.url.is_none() && task.kind != TaskKind::Main
            && page.url.as_deref().and_then(url_identity).is_some()
            && (page.name == task.name || page.name == task.name.rsplit_once(" #").map(|(b, _)| b).unwrap_or(&task.name));
        if page_task_matches(task, &page) || ordinal_bind {
            return Ok(page);
        }
        // Page name unreadable via probe (sidebar closed): the adapter's own
        // shows_task (heading fallback) may still prove it.
        let name_unknown = page.url.as_deref() == Some(page.name.as_str());
        if name_unknown && adapter.shows_task(task).await.unwrap_or(false) {
            return Ok(page);
        }
        bail!("[{}] 页面当前会话是「{}」（{}），与目标「{}」不一致，拒绝把其它会话内容挂在「{}」名下",
            adapter.site(), page.name, page.url.clone().unwrap_or_default(), task.name, task.name)
    }

    /// Open the task in its site tab (switch page if needed) and return what `read` would. Two quick selections of
    /// the same site: the older one is dropped before it drives the tab, so the page loads once, not twice.
    /// Open with one self-heal retry: a stale name/URL mapping (task renamed
    /// or deleted on the site) refreshes the task list once and rebinds by
    /// URL identity or name instead of surfacing a bare mismatch error.
    pub async fn open(&self, r: &TaskRef) -> Result<ReadOut> {
        let t0 = Instant::now();
        let out = self.open_inner(r).await;
        let ms = t0.elapsed().as_millis() as u64;
        match &out {
            Ok(o) => self.hub.bus.op("open", &r.site, r.id.as_deref(), &r.name, ms,
                if o.superseded == Some(true) { "superseded" } else if o.showing { "showing" } else { "not_showing" }, None),
            Err(e) => self.hub.bus.op("open", &r.site, r.id.as_deref(), &r.name, ms, "error", Some(&e.to_string())),
        }
        out
    }

    async fn open_inner(&self, r: &TaskRef) -> Result<ReadOut> {
        match self.open_once(r).await {
            Ok(out) => Ok(out),
            Err(e) => {
                let msg = e.to_string();
                if !(msg.contains("不一致") || msg.contains("没有任务") || msg.contains("not found") || msg.contains("未落到")) {
                    return Err(e);
                }
                let Ok(tasks) = self.tasks(&r.site, true).await else { return Err(e) };
                let rid = r.id.as_deref().map(str::trim).filter(|i| !i.is_empty() && *i != r.name).map(str::to_string)
                    .or_else(|| r.url.as_deref().and_then(url_identity));
                let by_url = rid.as_ref().and_then(|id| tasks.iter().find(|t| task_identity(t).as_ref() == Some(id)));
                let by_name = tasks.iter().find(|t| t.name == r.name);
                let healed = match (by_url, by_name) {
                    (Some(t), _) if t.name != r.name && !name_is_unknown(&t.name) => Some(TaskRef { site: r.site.clone(), name: t.name.clone(), id: task_identity(t), url: t.url.clone(), full: r.full }),
                    (_, Some(t)) if t.url.is_some() && t.url != r.url => Some(TaskRef { site: r.site.clone(), name: r.name.clone(), id: task_identity(t), url: t.url.clone(), full: r.full }),
                    _ => None,
                };
                match healed {
                    Some(r2) => {
                        self.hub.bus.log("info", format!("open {}:{} 映射已刷新为 {}:{}", r.site, r.name, r2.site, r2.name));
                        self.open_once(&r2).await
                    }
                    None if by_url.is_none() && by_name.is_none() => {
                        Err(anyhow!("[{}] 会话「{}」已不存在（可能已被删除或改名），请刷新列表", r.site, r.name))
                    }
                    None => Err(e),
                }
            }
        }
    }

    async fn open_once(&self, r: &TaskRef) -> Result<ReadOut> {
        { let mut m = self.open_inflight.lock(); *m.entry(r.site.clone()).or_insert(0) += 1; }
        // Drop guard: a panic/error path must not leak the count and
        // disable the fast path for this site forever.
        struct InflightGuard<'a> { sessions: &'a Sessions, site: SiteId }
        impl Drop for InflightGuard<'_> {
            fn drop(&mut self) {
                let mut m = self.sessions.open_inflight.lock();
                if let Some(n) = m.get_mut(&self.site) { *n = n.saturating_sub(1); }
            }
        }
        let _guard = InflightGuard { sessions: self, site: r.site.clone() };
        self.open_once_inner(r).await
    }

    async fn open_once_inner(&self, r: &TaskRef) -> Result<ReadOut> {
        let my = { let mut s = self.open_seq.lock(); let e = s.entry(r.site.clone()).or_insert(0); *e += 1; *e };
        // Fast path: the tab already shows this task (re-selecting it, or switching back to the site's current
        // chat) — one probe read answers, skipping ensure_ready + navigation + the site lock entirely. When it
        // is not showing, that probe is the only extra cost (~one eval) before the normal open below.
        // NEVER while another switch for this site is in flight: that
        // switch holds (or is about to take) the site lock and will
        // move the page after this read answers, so a fast-path
        // showing=true here would be the final state losing to the
        // older request. Queue on the lock instead; the older switch
        // finishes (superseded), then this one re-opens its target.
        let alone = self.open_inflight.lock().get(&r.site).copied().unwrap_or(0) <= 1;
        if alone {
            if let Ok(pre) = self.read(r).await {
                if pre.showing && *self.open_seq.lock().get(&r.site).unwrap_or(&0) == my { return Ok(pre); }
            }
        }
        let (task, _) = self.resolve(r).await?;
        // Open + verify under the site lock, one retry: the page must provably
        // show the target before any transcript is read under its name.
        let mut bound_url: Option<String> = None;
        for attempt in 0..2 {
            let t2 = task.clone();
            let page = self.hub.with_site(&r.site, |a| async move {
                let cur = *self.open_seq.lock().get(&r.site).unwrap_or(&0);
                if cur != my { return Ok(None); }
                a.open_task(&t2).await?;
                self.verify_page(&a, &t2).await.map(Some)
            }, None).await;
            match page {
                Ok(Some(page)) => { bound_url = page.url.clone(); break; }
                Ok(None) => break, // superseded below
                Err(e) if attempt == 0 => {
                    // Click-ignored / panel failures will not heal by
                    // repeating the same layers (live: two rounds = 42s
                    // stuck on 正在切换）. Fail fast; UI restores previous.
                    let msg = format!("{e}");
                    if msg.contains("click ignored") || msg.contains("could not open") || msg.contains("Chats") {
                        return Err(e);
                    }
                    self.hub.bus.log("warn", format!("open {}:{} 一致性校验失败，重试一次：{e}", r.site, task.name));
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        let cur = *self.open_seq.lock().get(&r.site).unwrap_or(&0);
        if cur != my { let url = task.url.clone().unwrap_or_default(); return Ok(ReadOut { messages: vec![], has_more_older: true, task, url, showing: false, activity: None, unchanged: None, superseded: Some(true) }); }
        self.sig.lock().remove(&sig_key(&r.site, &task));
        // Read with the verified landed URL bound, so identity checks in
        // read() compare thread ids, not just names.
        let r2 = TaskRef { site: r.site.clone(), name: r.name.clone(), id: r.id.clone(), url: bound_url.clone().or_else(|| r.url.clone()), full: r.full };
        let out = self.read(&r2).await?;
        if *self.open_seq.lock().get(&r.site).unwrap_or(&0) != my {
            // Superseded while reading: report superseded, not a
            // showing error for a switch the user already replaced.
            let url = task.url.clone().unwrap_or_default();
            return Ok(ReadOut { messages: vec![], has_more_older: true, task, url, showing: false, activity: None, unchanged: None, superseded: Some(true) });
        }
        if !out.showing {
            bail!("[{}] 打开「{}」后页面仍未显示该会话（页面在 {}），拒绝显示其它会话内容", r.site, task.name, out.url);
        }
        self.drop_current_cache();
        if out.showing && !out.url.is_empty() {
            let mut c = self.task_cache.lock();
            if let Some((_, tasks)) = c.get_mut(&r.site) { if let Some(x) = tasks.iter_mut().find(|t| t.name == task.name) { x.url = Some(out.url.clone()); } }
        }
        Ok(out)
    }

    /// Read the transcript the tab currently shows. `showing=false` means the tab is on another task right now.
    /// Deliberately not under the site lock.
    pub async fn read(&self, r: &TaskRef) -> Result<ReadOut> {
        let (task, adapter) = self.resolve(r).await?;
        // One page round trip for url/activity/signature (was 4-5).
        let p = adapter.probe().await?;
        // The page's own URL only — falling back to the target URL made
        // shows_task trivially true on whatever page was actually up.
        let url = p.task.as_ref().and_then(|t| t.url.clone()).unwrap_or_default();
        let showing = p.task.as_ref().is_some_and(|page| page_task_matches(&task, page));
        if !showing { return Ok(ReadOut { messages: vec![], has_more_older: true, task, url, showing: false, activity: None, unchanged: None, superseded: None }); }
        let activity = p.activity;
        let key = sig_key(&r.site, &task);
        let sig = p.signature;
        let cached_sig = self.sig.lock().get(&key).cloned();
        if !r.full.unwrap_or(false) && !sig.is_empty() && cached_sig.as_deref() == Some(sig.as_str()) && !activity.busy {
            return Ok(ReadOut { messages: vec![], has_more_older: true, task, url, showing: true, activity: Some(activity), unchanged: Some(true), superseded: None });
        }
        let t = adapter.read_transcript().await?;
        // Re-verify after the read: the page may have switched mid-read
        // (user click in the browser, a superseding open). Discard rather
        // than hand back another task's transcript under this name.
        let p2 = adapter.probe().await?;
        if !p2.task.as_ref().is_some_and(|page| page_task_matches(&task, page)) {
            let at = p2.task.as_ref().and_then(|x| x.url.clone()).unwrap_or_default();
            return Ok(ReadOut { messages: vec![], has_more_older: true, task, url: at, showing: false, activity: None, unchanged: None, superseded: None });
        }
        if !sig.is_empty() { self.sig.lock().insert(key, sig); }
        Ok(ReadOut { messages: t.messages, has_more_older: t.has_more_older, task, url, showing: true, activity: Some(activity), unchanged: None, superseded: None })
    }

    /// Ask the page to load older history, then re-read.
    pub async fn older(&self, r: &TaskRef) -> Result<Value> {
        let (task, _) = self.resolve(r).await?;
        self.hub.with_site(&r.site, |a| async move {
            a.ensure_ready().await?;
            if !a.shows_task(&task).await? { a.open_task(&task).await?; }
            self.verify_page(&a, &task).await?;
            let before = a.read_transcript().await?;
            let before_len = before.messages.len();
            let before_first = before.messages.first().map(|m| m.id.clone());
            // changed = the page row set moved during the scroll wait; the re-read below is the authority
            // (a slow load can land after load_older's poll cap but before this read), so it does not gate.
            let _changed = a.load_older().await?;
            let t = a.read_transcript().await?;
            self.sig.lock().remove(&sig_key(&r.site, &task));
            // No growth in row count and the same head message: the scroll loaded nothing, there is no
            // older history — answer false exactly, whatever the read estimate says. Growth plus the
            // adapter's estimate (which also knows an exhausted head) decides the rest.
            let grew = t.messages.len() > before_len || t.messages.first().map(|m| &m.id) != before_first.as_ref();
            Ok(json!({ "messages": t.messages, "hasMoreOlder": grew && t.has_more_older, "task": task, "showing": true }))
        }, None).await
    }

    /// Send a message as the user and wait for the reply (what `/api/ask` and IM chats use).
    pub async fn ask(&self, r: &TaskRef, text: &str, files: Vec<String>, timeout_ms: Option<u64>) -> Result<Value> {
        let (task, _) = self.resolve(r).await?;
        let chat_key = format!("web:{}:{}", r.site, task.name);
        self.hub.bus.log("info", format!("web/{chat_key} -> {}:{}: {}", r.site, task.name, text.chars().take(80).collect::<String>()));
        let task_name = task.name.clone();
        let t0 = Instant::now();
        let hub = self.hub.clone();
        let tracker = self.hub.tracker.clone();
        let text2 = text.to_string();
        let files2 = files.clone();
        let chat_key2 = chat_key.clone();
        // Hold the machine awake for the whole send+wait (released on drop, including error paths).
        let _wake = crate::hub::WakeGuard::acquire(self.prevent_sleep);
        // A choice/approval interrupts the wait (on_tick returns false): remember it so the caller gets
        // {outcome:"awaiting", awaiting, options, text:<partial>} instead of a fake empty "done".
        let awaiting: Arc<Mutex<Option<ApprovalRequest>>> = Arc::new(Mutex::new(None));
        let awaiting2 = awaiting.clone();
        let (reply, timed_out) = self.hub.with_site(&r.site, |a| async move {
            a.ensure_ready().await?;
            // Issue #13 #7: a background ask never moves the user's page unless the adapter needs the
            // page present to track this session (muse, until non-current tracking is verified).
            a.open_task_following(&task, !a.tracks_non_current_sessions()).await?;
            self.verify_page(&a, &task).await?;
            if !files2.is_empty() { a.upload_files(&task, &files2).await?; }
            // Boundary first, send second: without the pre-send history
            // tail this round cannot be told apart from a previous
            // same-text round, so a baseline failure sends NOTHING
            // (retryable) instead of risking a stale-reply answer.
            let boundary = a.read_state(&text2, None, None).await
                .map(|s| s.boundary())
                .map_err(|e| anyhow!("发送前基线读取失败，未发送（可重试）：{e}"))?;
            let sent_id = a.send(&text2).await?;
            let (text_out, timed_out, _ms, _interrupted) = wait_reply(a.clone(), &text2, &boundary, sent_id.as_deref(), &tracker, |s| {
                if let Some(ap) = &s.approval {
                    hub.approvals.lock().insert(chat_key2.clone(), crate::hub::Pending { site: r.site.clone(), task: task.clone(), approval: ap.clone() });
                    *awaiting2.lock() = Some(ap.clone());
                    return false;
                }
                true
            }).await?;
            Ok((text_out, timed_out))
        }, None).await?;
        let label = if reply.is_empty() { 0 } else { reply.chars().count() };
        let secs = t0.elapsed().as_secs();
        let pending = awaiting.lock().take();
        if timed_out { self.hub.bus.log("error", format!("{chat_key} timed out in {secs}s · {label} chars")); }
        else if pending.is_some() { self.hub.bus.log("info", format!("{chat_key} awaiting decision in {secs}s · {label} chars")); }
        else { self.hub.bus.log("info", format!("{chat_key} done in {secs}s · {label} chars")); }
        let text_out = reply;
        let _ = timeout_ms;
        if let Some(ap) = pending {
            let kind = match ap.kind { ApprovalKind::Choice => "choice", ApprovalKind::Approval => "approval" };
            self.hub.bus.reply(json!({ "ts": crate::hub::Bus::now(), "channel": "web", "chatKey": chat_key, "text": text_out, "timedOut": false, "outcome": "awaiting", "awaiting": kind, "options": ap.options, "messageId": ap.message_id, "site": r.site, "task": task_name }));
            return Ok(json!({ "outcome": "awaiting", "awaiting": kind, "options": ap.options, "text": text_out, "messageId": ap.message_id, "summary": ap.summary, "timedOut": false, "elapsedMs": t0.elapsed().as_millis() as u64 }));
        }
        self.hub.bus.reply(json!({ "ts": crate::hub::Bus::now(), "channel": "web", "chatKey": chat_key, "text": text_out, "timedOut": timed_out, "site": r.site, "task": task_name }));
        Ok(json!({ "outcome": if timed_out { "timeout" } else { "done" }, "text": text_out, "timedOut": timed_out, "elapsedMs": t0.elapsed().as_millis() as u64 }))
    }

    /// Send only (fire and forget for the console, which polls the transcript itself).
    pub async fn send(&self, r: &TaskRef, text: &str, files: Vec<String>) -> Result<()> {
        let t0 = Instant::now();
        let nfiles = files.len();
        let out = async {
            let (task, _) = self.resolve(r).await?;
            self.hub.with_site(&r.site, |a| async move {
                a.ensure_ready().await?;
                a.open_task_following(&task, !a.tracks_non_current_sessions()).await?;
                self.verify_page(&a, &task).await?;
                if !files.is_empty() { a.upload_files(&task, &files).await?; }
                a.send(text).await.map(|_| ())
            }, None).await
        }.await;
        let ms = t0.elapsed().as_millis() as u64;
        match &out {
            Ok(()) => self.hub.bus.op("send", &r.site, r.id.as_deref(), &r.name, ms, &format!("sent files={nfiles}"), None),
            Err(e) => self.hub.bus.op("send", &r.site, r.id.as_deref(), &r.name, ms, "error", Some(&e.to_string())),
        }
        out
    }

    /// Answer a pending authorization shown in the task's transcript (console buttons).
    pub async fn decide(&self, r: &TaskRef, message_id: &str, option: &str) -> Result<()> {
        let (task, _) = self.resolve(r).await?;
        let chat_key = format!("web:{}:{}", r.site, task.name);
        let hub = self.hub.clone();
        let site = r.site.clone();
        let name = task.name.clone();
        let picked = self.hub.with_site(&r.site, move |a| async move { a.decide(&task, message_id, option).await }, None).await;
        match picked {
            Ok(_) => { hub.resolve_approvals(&site, &name, Some(message_id)); Ok(()) }
            Err(e) => { hub.approvals.lock().remove(&chat_key); Err(e) }
        }
    }

    /// Stop the reply generating in this task. Deliberately NOT under the site lock: an ask/send holds it
    /// while waiting for that reply, so queueing here would stop nothing until the reply finished anyway.
    /// The adapter's stop() is a bare eval; the showing check keeps it from stopping another chat's reply.
    pub async fn stop(&self, r: &TaskRef) -> Result<()> {
        let (task, a) = self.resolve(r).await?;
        if !a.caps().stop { bail!("[{}] 不支持停止生成", r.site); }
        if !a.shows_task(&task).await.unwrap_or(false) { bail!("[{}] 标签页当前不在「{}」，没有可停止的生成", r.site, task.name); }
        a.stop().await
    }

    pub async fn download(&self, r: &TaskRef, file: &str) -> Result<DownloadedFile> {
        let (task, _) = self.resolve(r).await?;
        let file = file.to_string();
        self.hub.with_site(&r.site, |a| async move { a.download_attachment(&task, &file).await }, None).await
    }

    /// Rename / archive / delete a thread on the site itself (no hub copy); the task cache for that site is dropped.
    /// Create a new task on the site; the tab is left showing it. Returns the created task.
    pub async fn create(&self, site: &str, first_text: &str) -> Result<Task> {
        let a = self.hub.adapter(site)?;
        if !a.caps().create {
            if family_of(site) == "muse" {
                bail!("[{site}] muse 新建会话已关闭（新建语义未确认，无 session_id 发送可能误发到 Main chat 且不可撤回）；请在 muse 页面新建");
            }
            bail!("[{site}] 不支持新建会话");
        }
        let first_text = first_text.to_string();
        let t0 = Instant::now();
        let task = match self.hub.with_site(site, |a| async move { a.create_task(&first_text).await }, None).await {
            Ok(t) => { self.hub.bus.op("create", site, task_identity(&t).as_deref(), &t.name, t0.elapsed().as_millis() as u64, "created", None); t }
            Err(e) => { self.hub.bus.op("create", site, None, "", t0.elapsed().as_millis() as u64, "error", Some(&e.to_string())); return Err(e); }
        };
        self.task_cache.lock().remove(site);
        self.drop_current_cache();
        Ok(task)
    }
    pub async fn rename(&self, r: &TaskRef, name: &str) -> Result<()> {
        let (task, a) = self.resolve(r).await?;
        if !a.caps().rename { bail!("[{}] 不支持重命名", r.site); }
        if task.kind == TaskKind::Main { bail!("Main chat 不能重命名"); }
        let t0 = Instant::now();
        if let Err(e) = self.hub.with_site(&r.site, |a| async move { a.rename_task(&task, name).await }, None).await { self.hub.bus.op("rename", &r.site, r.id.as_deref(), &r.name, t0.elapsed().as_millis() as u64, "error", Some(&e.to_string())); return Err(e); }
        self.hub.bus.op("rename", &r.site, r.id.as_deref(), name, t0.elapsed().as_millis() as u64, "renamed", None);
        self.task_cache.lock().remove(&r.site);
        Ok(())
    }
    pub async fn archive(&self, r: &TaskRef) -> Result<()> {
        let (task, a) = self.resolve(r).await?;
        if !a.caps().archive { bail!("[{}] 不支持归档", r.site); }
        if task.kind == TaskKind::Main { bail!("Main chat 不能归档"); }
        let t0 = Instant::now();
        if let Err(e) = self.hub.with_site(&r.site, |a| async move { a.archive_task(&task).await }, None).await { self.hub.bus.op("archive", &r.site, r.id.as_deref(), &r.name, t0.elapsed().as_millis() as u64, "error", Some(&e.to_string())); return Err(e); }
        self.hub.bus.op("archive", &r.site, r.id.as_deref(), &r.name, t0.elapsed().as_millis() as u64, "archived", None);
        self.task_cache.lock().remove(&r.site);
        Ok(())
    }
    pub async fn unarchive(&self, r: &TaskRef) -> Result<()> {
        let a = self.hub.adapter(&r.site)?;
        if !a.caps().unarchive { bail!("[{}] 不支持恢复归档", r.site); }
        // An archived chat is not in the normal task list, so resolve would fail: address it by name/URL directly.
        let task = match self.resolve(r).await { Ok((t, _)) => t, Err(_) => Task { id: r.url.clone().unwrap_or_else(|| r.name.clone()), name: r.name.clone(), kind: TaskKind::Side, url: r.url.clone() } };
        self.hub.with_site(&r.site, |a| async move { a.unarchive_task(&task).await }, None).await?;
        self.task_cache.lock().remove(&r.site);
        Ok(())
    }
    pub async fn remove(&self, r: &TaskRef) -> Result<()> {
        let (task, a) = self.resolve(r).await?;
        if !a.caps().del { bail!("[{}] 不支持删除", r.site); }
        if task.kind == TaskKind::Main { bail!("Main chat 不能删除"); }
        let t0 = Instant::now();
        if let Err(e) = self.hub.with_site(&r.site, |a| async move { a.delete_task(&task).await }, None).await { self.hub.bus.op("remove", &r.site, r.id.as_deref(), &r.name, t0.elapsed().as_millis() as u64, "error", Some(&e.to_string())); return Err(e); }
        self.hub.bus.op("remove", &r.site, r.id.as_deref(), &r.name, t0.elapsed().as_millis() as u64, "removed", None);
        self.task_cache.lock().remove(&r.site);
        Ok(())
    }
}


/// Signature cache key: site + thread/project identity + name. Name alone
/// let B's signature answer "unchanged" for A after a cross-task read.
/// Instant -> epoch ms against a process-wide anchor (snapshot age columns in /api/status).
fn epoch_ms(at: Instant) -> i64 {
    static ANCHOR: once_cell::sync::Lazy<(Instant, std::time::SystemTime)> = once_cell::sync::Lazy::new(|| (Instant::now(), std::time::SystemTime::now()));
    let (base, wall) = *ANCHOR;
    let wall_ms = wall.duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as i64).unwrap_or(0);
    if at <= base { wall_ms - base.duration_since(at).as_millis() as i64 } else { wall_ms + at.duration_since(base).as_millis() as i64 }
}

/// Signature cache key: site + thread/project identity + name. Name alone
/// let B's signature answer "unchanged" for A after a cross-task read.
fn sig_key(site: &str, task: &Task) -> String {
    let id = task.url.as_deref().and_then(url_identity).unwrap_or_default();
    format!("{site}|{id}|{}", task.name)
}

/// hark shows a project name with a trailing status ("o3ku/RdpBox 15m", "Unread updates"); strip it for matching.
pub fn strip_status_suffix(name: &str) -> String {
    static RE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| regex::Regex::new(r"\s+(\d+[smhd]|Unread updates?|Updated?|New)$").unwrap());
    RE.replace(name, "").trim_end().to_string()
}

#[cfg(test)]
mod usable_url_tests {
    use super::usable_task_url;
    #[test]
    fn empty_or_home_url_is_not_side_chat_identity() {
        // Regression: console tab with persisted url:'' resolved as Main and
        // never drove the remote page off Main chat.
        assert_eq!(usable_task_url("muse@116.vivaldi", "Deploy updated Cloudflare worker", Some("")), None);
        assert_eq!(usable_task_url("muse@116.vivaldi", "Deploy updated Cloudflare worker", Some("https://muse.ai/")), None);
        assert_eq!(usable_task_url("muse", "Main chat", Some("https://muse.ai/")).as_deref(), Some("https://muse.ai/"));
        assert_eq!(
            usable_task_url("muse", "Deploy updated Cloudflare worker", Some("https://muse.ai/thread/abc")).as_deref(),
            Some("https://muse.ai/thread/abc")
        );
    }
}

/// Complex-scenario regressions (April 2026-12-24): frequent/concurrent
/// switching, send-during-switch, disconnect/reconnect mid-switch,
/// rename/delete then switch, old-extension refs (id only, no URL),
/// home/collapsed-sidebar page state (name unreadable). A fake adapter
/// stands in for the page; assertions are on identity: content must
/// never land under another chat's name, and the last switch wins.
#[cfg(test)]
mod stress_tests {
    use super::*;
    use crate::adapter::{Caps, Probe};
    use crate::hub::Bus;
    use std::collections::VecDeque;
    use tokio::sync::Notify;

    #[derive(Default)]
    struct FakeState {
        tasks: Vec<Task>,
        current: Option<Task>,
        sent: Vec<(String, String)>, // (task id, text)
        offline: bool,
        name_unknown: bool, // sidebar collapsed / home: probe name = URL
        open_delay_ms: u64,
        opens: usize,
        opened_urls: Vec<Option<String>>,
        // ask scripting: history snapshots consumed one per read_state
        // (first = pre-send baseline; the last one then repeats).
        history: Vec<TranscriptMessage>,
        snapshots: VecDeque<(Vec<TranscriptMessage>, bool)>,
        busy: bool,
        baseline_error: bool,
        sent_id: Option<String>,
        caps_override: Option<Caps>,
        // open gate: opening gate_task signals gate_entered and waits
        // for gate_release (deterministic concurrent-switch sync).
        gate_task: Option<String>,
        gate_entered: Arc<Notify>,
        gate_release: Arc<Notify>,
        // load_older scripting
        transcript: Vec<TranscriptMessage>,
        transcript_has_more: bool,
        older_msgs: Vec<TranscriptMessage>,
        older_has_more: bool,
        load_older_calls: usize,
        // status-probe scripting (issue #13 #3/#17): per-site probe latency and counters
        current_delay_ms: u64,
        current_calls: usize,
        activity_calls: usize,
    }
    struct Fake {
        site: SiteId,
        st: Mutex<FakeState>,
    }
    fn task(id: &str, name: &str) -> Task {
        Task { id: id.into(), name: name.into(), kind: TaskKind::Side,
               url: Some(format!("https://muse.ai/thread/{id}")) }
    }
    fn make() -> (Arc<Sessions>, Arc<Fake>, Arc<Bus>) { make_tracker(TrackerOptions::default()) }
    fn make_tracker(tracker: TrackerOptions) -> (Arc<Sessions>, Arc<Fake>, Arc<Bus>) {
        let fake = Arc::new(Fake { site: "muse@node".into(), st: Mutex::new(FakeState {
            tasks: vec![task("aaa", "Alpha"), task("bbb", "Beta"), task("ccc", "Gamma")],
            current: Some(task("aaa", "Alpha")), ..Default::default() }) });
        let bus = Arc::new(Bus::default());
        let mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>> = HashMap::new();
        adapters.insert("muse@node".into(), fake.clone() as Arc<dyn SiteAdapter>);
        let hub = Hub::new(adapters, tracker, bus.clone());
        (Sessions::with_prevent_sleep(hub, false), fake, bus)
    }
    fn ask_make(timeout_ms: u64) -> (Arc<Sessions>, Arc<Fake>, Arc<Bus>) {
        make_tracker(TrackerOptions { poll_ms: 10, quiet_polls: 2, timeout_ms })
    }
    fn msg(id: &str, role: &str, text: &str) -> TranscriptMessage {
        TranscriptMessage { id: id.into(), role: role.into(), text: text.into(), ..Default::default() }
    }
    fn card(id: &str, selected: Option<&str>) -> TranscriptMessage {
        TranscriptMessage { id: id.into(), role: "assistant".into(), text: "选哪个？".into(),
            approval: Some(ApprovalRequest { kind: ApprovalKind::Choice, message_id: id.into(),
                summary: "选哪个？".into(), options: vec!["方案 A".into(), "方案 B".into()],
                selected: selected.map(String::from), yes_option: "方案 A".into(), no_option: "方案 B".into() }),
            ..Default::default() }
    }
    fn script(fake: &Fake, snaps: Vec<(Vec<TranscriptMessage>, bool)>) {
        fake.st.lock().snapshots = snaps.into_iter().collect();
    }
    fn r(id: &str, name: &str) -> TaskRef {
        TaskRef { site: "muse@node".into(), name: name.into(), id: Some(id.into()), url: None, full: Some(true) }
    }
    #[async_trait::async_trait]
    impl SiteAdapter for Fake {
        fn site(&self) -> &SiteId { &self.site }
        fn tab_id(&self) -> &str { "fake" }
        async fn ensure_ready(&self) -> Result<()> {
            if self.st.lock().offline { bail!("not_connected: extension offline"); } Ok(())
        }
        async fn activity(&self) -> Result<Activity> {
            let (offline, delay) = { let mut st = self.st.lock(); st.activity_calls += 1; (st.offline, st.current_delay_ms) };
            if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
            if offline { bail!("not_connected: extension offline"); }
            Ok(Activity::default())
        }
        async fn recover(&self) -> Result<()> { Ok(()) }
        async fn current_task(&self) -> Result<Option<Task>> {
            let delay = { let mut st = self.st.lock(); st.current_calls += 1; st.current_delay_ms };
            if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
            let st = self.st.lock();
            if st.offline { bail!("not_connected: extension offline"); }
            Ok(st.current.clone().map(|mut t| {
                if st.name_unknown { t.name = t.url.clone().unwrap_or_default(); } t
            }))
        }
        async fn list_tasks(&self) -> Result<Vec<Task>> {
            let st = self.st.lock();
            if st.offline { bail!("not_connected: extension offline"); }
            Ok(st.tasks.clone())
        }
        async fn open_task(&self, t: &Task) -> Result<()> {
            let (delay, gate) = { let mut st = self.st.lock();
                if st.offline { bail!("not_connected: extension offline"); }
                st.opens += 1; st.opened_urls.push(t.url.clone());
                let gate = if st.gate_task.as_deref() == task_identity(t).as_deref() {
                    st.gate_task = None; // gate once: the retry/re-open passes
                    Some((st.gate_entered.clone(), st.gate_release.clone()))
                } else { None };
                (st.open_delay_ms, gate) };
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
            let mut st = self.st.lock();
            // Page lands on the task as the site knows it now (renamed
            // name wins); a deleted task lands nowhere identifiable.
            match st.tasks.iter().find(|x| task_identity(x) == task_identity(t)).cloned() {
                Some(known) => { st.current = Some(known); Ok(()) }
                None => { st.current = None; bail!("task not found on page"); }
            }
        }
        async fn send(&self, text: &str) -> Result<Option<String>> {
            let mut st = self.st.lock();
            let cur = st.current.clone().ok_or_else(|| anyhow!("no current task"))?;
            st.sent.push((task_identity(&cur).unwrap_or_default(), text.to_string()));
            Ok(st.sent_id.clone())
        }
        async fn read_state(&self, u: &str, boundary: Option<&AskBoundary>, sent_id: Option<&str>) -> Result<PageState> {
            let mut st = self.st.lock();
            if st.baseline_error && boundary.is_none() { bail!("history unavailable"); }
            if let Some((hist, busy)) = st.snapshots.pop_front() { st.history = hist; st.busy = busy; }
            let (saw_user, after_user, len, approval) = state_after(&st.history, u, boundary, sent_id);
            Ok(PageState { url: String::new(), saw_user, after_user, len, busy: st.busy, approval,
                           sig: String::new(), tail_id: st.history.last().map(|m| m.id.clone()),
                           count: st.history.len() })
        }
        async fn signature(&self) -> Result<String> {
            let st = self.st.lock();
            Ok(format!("{}:{}", st.current.as_ref().map(|t| t.id.clone()).unwrap_or_default(), st.sent.len()))
        }
        async fn probe(&self) -> Result<Probe> {
            Ok(Probe { task: self.current_task().await?, activity: Activity::default(),
                       signature: self.signature().await? })
        }
        async fn read_transcript(&self) -> Result<Transcript> {
            let st = self.st.lock();
            if !st.transcript.is_empty() {
                return Ok(Transcript { messages: st.transcript.clone(), has_more_older: st.transcript_has_more });
            }
            let cur = st.current.clone().ok_or_else(|| anyhow!("no current task"))?;
            let msg: TranscriptMessage = serde_json::from_value(json!({
                "id": "m1", "role": "assistant", "text": format!("content of {}", cur.id) })).unwrap();
            Ok(Transcript { messages: vec![msg], has_more_older: false })
        }
        async fn load_older(&self) -> Result<bool> {
            let mut st = self.st.lock();
            st.load_older_calls += 1;
            if st.older_msgs.is_empty() { return Ok(false); }
            let older = std::mem::take(&mut st.older_msgs);
            let mut all: Vec<TranscriptMessage> = older.into_iter()
                .filter(|m| !st.transcript.iter().any(|x| x.id == m.id)).collect();
            all.append(&mut st.transcript);
            st.transcript = all;
            st.transcript_has_more = st.older_has_more;
            Ok(true)
        }
        async fn shows_task(&self, t: &Task) -> Result<bool> {
            Ok(self.current_task().await?.is_some_and(|c| page_task_matches(t, &c)))
        }
        async fn download_attachment(&self, _t: &Task, _n: &str) -> Result<DownloadedFile> { bail!("n/a") }
        async fn upload_files(&self, _t: &Task, _p: &[String]) -> Result<()> { Ok(()) }
        async fn decide(&self, _t: &Task, _m: &str, _o: &str) -> Result<String> { bail!("n/a") }
        async fn last_messages(&self, _n: usize) -> Result<Vec<String>> { Ok(vec![]) }
        async fn rename_task(&self, t: &Task, name: &str) -> Result<()> {
            let mut st = self.st.lock();
            for x in st.tasks.iter_mut() { if task_identity(x) == task_identity(t) { x.name = name.into(); } }
            if let Some(c) = st.current.as_mut() { if task_identity(c) == task_identity(t) { c.name = name.into(); } }
            Ok(())
        }
        async fn delete_task(&self, t: &Task) -> Result<()> {
            let mut st = self.st.lock();
            st.tasks.retain(|x| task_identity(x) != task_identity(t));
            Ok(())
        }
        fn caps(&self) -> Caps {
            self.st.lock().caps_override.unwrap_or(Caps { create: true, stop: true, rename: true, archive: true, unarchive: true, del: true, upload: true, download: true })
        }
    }

    #[tokio::test]
    async fn frequent_switching_never_crosses_content() {
        let (s, _f, bus) = make();
        let chats = [("aaa", "Alpha"), ("bbb", "Beta"), ("ccc", "Gamma")];
        for i in 0..60 {
            let (id, name) = chats[i % 3];
            let out = s.open(&r(id, name)).await.unwrap();
            assert!(out.showing, "switch {i} to {name} must show");
            assert_eq!(out.messages[0].text, format!("content of {id}"), "switch {i} crossed content");
        }
        // Structured op log: every switch left an identifiable line.
        let logs = bus.logs.lock();
        let opens: Vec<_> = logs.iter().filter(|l| l["message"].as_str().unwrap_or("").starts_with("op=open ")).collect();
        assert_eq!(opens.len(), 60);
        assert!(opens.iter().all(|l| l["message"].as_str().unwrap().contains("result=showing")));
    }

    #[tokio::test]
    async fn concurrent_switches_last_wins_no_cross() {
        // Issue #12 review race, synchronized on the gate (no fixed
        // sleep): initial A -> old request enters B's open_task ->
        // new request re-selects A. The fast path must not answer
        // showing=A while B is in flight, or B lands last.
        let (s, fake, _bus) = make();
        let (entered, release) = { let mut st = fake.st.lock();
            st.gate_task = Some("bbb".into());
            (st.gate_entered.clone(), st.gate_release.clone()) };
        let s_old = s.clone();
        let old = tokio::spawn(async move { s_old.open(&r("bbb", "Beta")).await });
        entered.notified().await; // old request is inside open_task(B), holding the site lock
        let s_new = s.clone();
        let mut new = tokio::spawn(async move { s_new.open(&r("aaa", "Alpha")).await });
        // The re-select must queue behind the in-flight switch, not
        // fast-path return. (Bounded wait only to observe blocking.)
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut new).await.is_err(),
            "re-selecting A during B's switch must not return before B lands");
        release.notify_one();
        let old_out = old.await.unwrap().unwrap();
        assert_eq!(old_out.superseded, Some(true), "older switch reports superseded");
        let new_out = new.await.unwrap().unwrap();
        assert!(new_out.showing && new_out.messages[0].text == "content of aaa");
        assert_eq!(fake.st.lock().current.as_ref().unwrap().id, "aaa",
            "final page state is the last switch (A), not the older B");
    }

    #[tokio::test]
    async fn send_during_switch_lands_on_locked_target() {
        let (s, fake, _bus) = make();
        let (entered, release) = { let mut st = fake.st.lock();
            st.gate_task = Some("ccc".into());
            (st.gate_entered.clone(), st.gate_release.clone()) };
        let s2 = s.clone();
        let switching = tokio::spawn(async move { s2.open(&r("ccc", "Gamma")).await });
        entered.notified().await; // Gamma switch holds the site lock
        let s3 = s.clone();
        let sending = tokio::spawn(async move { s3.send(&r("bbb", "Beta"), "hello beta", vec![]).await });
        release.notify_one();
        let _ = switching.await.unwrap();
        sending.await.unwrap().unwrap();
        assert_eq!(fake.st.lock().sent, vec![("bbb".to_string(), "hello beta".to_string())]);
    }

    #[tokio::test]
    async fn disconnect_mid_switch_errors_then_recovers() {
        let (s, fake, bus) = make();
        fake.st.lock().offline = true;
        let err = match s.open(&r("bbb", "Beta")).await { Ok(_) => panic!("offline open must fail"), Err(e) => e.to_string() };
        assert!(err.contains("not_connected") || err.contains("没有任务") || err.contains("Beta"), "{err}");
        fake.st.lock().offline = false; // reconnect
        let out = s.open(&r("bbb", "Beta")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of bbb");
        let logs = bus.logs.lock();
        assert!(logs.iter().any(|l| { let m = l["message"].as_str().unwrap_or("");
            m.starts_with("op=open ") && m.contains("result=error") }), "error switch must be logged");
    }

    #[tokio::test]
    async fn rename_then_switch_by_id_and_delete_then_switch() {
        let (s, _f, _bus) = make();
        s.open(&r("bbb", "Beta")).await.unwrap();
        s.rename(&r("bbb", "Beta"), "Beta renamed").await.unwrap();
        // Stale name + id (old tab / old extension ref): id wins.
        let out = s.open(&r("bbb", "Beta")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of bbb");
        s.remove(&r("ccc", "Gamma")).await.unwrap();
        let err = match s.open(&r("ccc", "Gamma")).await { Ok(_) => panic!("deleted open must fail"), Err(e) => e.to_string() };
        assert!(err.contains("不存在") || err.contains("not found"), "{err}");
        // Other chats unaffected after the delete.
        let out = s.open(&r("aaa", "Alpha")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of aaa");
    }

    #[tokio::test]
    async fn cached_task_without_url_opens_by_canonical_url() {
        let (s, fake, _bus) = make();
        // List row captured without its href (collapsed panel): id known,
        // url missing. Open must navigate by canonical URL, not fall back
        // to the sidebar-click path that stalls on panel snapshots.
        let mut cached = task("bbb", "Beta");
        cached.url = None;
        s.task_cache.lock().insert("muse@node".into(), (Instant::now(), vec![cached]));
        let out = s.open(&r("bbb", "Beta")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of bbb");
        assert_eq!(fake.st.lock().opened_urls,
            vec![Some("https://muse.ai/thread/bbb".to_string())]);
    }

    #[tokio::test]
    async fn collapsed_sidebar_and_id_only_ref_still_switch() {
        let (s, fake, _bus) = make();
        fake.st.lock().name_unknown = true; // home / sidebar collapsed
        fake.st.lock().current = None;      // page on muse.ai home
        // Old extension: id only, no URL, stale display name.
        let out = s.open(&r("ccc", "Gamma (old name)")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of ccc");
        let out = s.open(&r("aaa", "Alpha")).await.unwrap();
        assert!(out.showing && out.messages[0].text == "content of aaa");
    }

    // ---- issue #12 review: ask round delimitation by message id ----

    #[tokio::test]
    async fn ask_same_text_old_reply_never_returned() {
        // History already holds the same question + reply X. After the
        // send, history lags on that old snapshot while busy flaps to
        // idle (and, second run, stays idle): neither may answer X.
        for busy_flap in [true, false] {
            let (s, fake, _bus) = ask_make(160);
            let old = vec![msg("u1", "user", "same question"), msg("a1", "assistant", "X")];
            script(&fake, vec![(old.clone(), false), (old.clone(), busy_flap), (old.clone(), false), (old, false)]);
            let out = s.ask(&r("aaa", "Alpha"), "same question", vec![], None).await.unwrap();
            assert_eq!(out["outcome"], "timeout", "busy_flap={busy_flap}: {out}");
            assert_eq!(out["text"], "", "old reply X must not be returned: {out}");
            assert_eq!(fake.st.lock().sent.len(), 1, "message was sent exactly once");
        }
    }

    #[tokio::test]
    async fn ask_history_lag_then_same_text_reply_done() {
        // Same question, same reply text X as the previous round, but
        // this round's messages (u2/a2) appear after a lag: done, X.
        let (s, fake, _bus) = ask_make(2_000);
        let old = vec![msg("u1", "user", "same question"), msg("a1", "assistant", "X")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "same question"));
        new.push(msg("a2", "assistant", "X"));
        script(&fake, vec![
            (old.clone(), false), // baseline
            (old.clone(), true),  // lag: busy over old snapshot
            (old, false),         // lag: idle over old snapshot
            (new.clone(), true),  // this round landed, generating
            (new.clone(), false), // idle, stable
            (new, false),
        ]);
        let out = s.ask(&r("aaa", "Alpha"), "same question", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "done", "{out}");
        assert_eq!(out["text"], "X");
    }

    #[tokio::test]
    async fn ask_baseline_failure_sends_nothing() {
        let (s, fake, _bus) = ask_make(2_000);
        fake.st.lock().baseline_error = true;
        let err = s.ask(&r("aaa", "Alpha"), "hello", vec![], None).await.unwrap_err().to_string();
        assert!(err.contains("基线") && err.contains("未发送"), "{err}");
        assert!(fake.st.lock().sent.is_empty(), "baseline failure must not send");
    }

    #[tokio::test]
    async fn ask_old_selected_card_does_not_interrupt() {
        // A selected history card + lagging history: no awaiting, and
        // the timeout partial is empty (not the card/old text).
        let (s, fake, _bus) = ask_make(160);
        let old = vec![msg("u1", "user", "q"), card("past", Some("方案 A"))];
        script(&fake, vec![(old.clone(), false), (old.clone(), true), (old.clone(), false), (old, false)]);
        let out = s.ask(&r("aaa", "Alpha"), "q", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "timeout", "{out}");
        assert_eq!(out["text"], "", "{out}");
        assert!(out.get("messageId").is_none(), "{out}");
    }

    #[tokio::test]
    async fn ask_new_unselected_card_awaits() {
        let (s, fake, _bus) = ask_make(2_000);
        let old = vec![msg("u1", "user", "q"), card("past", Some("方案 A"))];
        let mut new = old.clone();
        new.push(msg("u2", "user", "q"));
        new.push(card("new-card", None));
        script(&fake, vec![(old, false), (new.clone(), true), (new, false)]);
        let out = s.ask(&r("aaa", "Alpha"), "q", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "awaiting", "{out}");
        assert_eq!(out["messageId"], "new-card", "{out}");
        assert_eq!(out["options"], json!(["方案 A", "方案 B"]));
    }

    #[tokio::test]
    async fn ask_sent_id_delimits_rewritten_text() {
        // The page rewrote our message text; the sent message id
        // still identifies this round after the boundary.
        let (s, fake, _bus) = ask_make(2_000);
        fake.st.lock().sent_id = Some("u2".into());
        let old = vec![msg("u1", "user", "hello"), msg("a1", "assistant", "X")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "completely rewritten"));
        new.push(msg("a2", "assistant", "Y"));
        script(&fake, vec![(old, false), (new.clone(), true), (new.clone(), false), (new, false)]);
        let out = s.ask(&r("aaa", "Alpha"), "hello", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "done", "{out}");
        assert_eq!(out["text"], "Y");
    }

    #[tokio::test]
    async fn ask_timeout_keeps_only_this_round_partial() {
        let (s, fake, _bus) = ask_make(160);
        let old = vec![msg("u1", "user", "q"), msg("a1", "assistant", "OLD")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "q"));
        new.push(msg("a2", "assistant", "PARTIAL"));
        script(&fake, vec![(old, false), (new.clone(), true), (new, true)]);
        let out = s.ask(&r("aaa", "Alpha"), "q", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "timeout", "{out}");
        assert_eq!(out["text"], "PARTIAL", "{out}");
    }

    #[tokio::test]
    async fn load_older_grows_then_exhausts() {
        let (s, fake, _bus) = make();
        { let mut st = fake.st.lock();
          st.transcript = vec![msg("m2", "user", "two"), msg("m3", "assistant", "three")];
          st.transcript_has_more = true;
          st.older_msgs = vec![msg("m1", "user", "one")];
          st.older_has_more = false; }
        let out = tokio::time::timeout(Duration::from_secs(2), s.older(&r("aaa", "Alpha")))
            .await.expect("older must not deadlock").unwrap();
        let ids: Vec<&str> = out["messages"].as_array().unwrap().iter()
            .map(|m| m["id"].as_str().unwrap()).collect();
        assert_eq!(ids, ["m1", "m2", "m3"]);
        assert_eq!(out["hasMoreOlder"], false);
        // Second page request: nothing older arrives, still exact false.
        let out = tokio::time::timeout(Duration::from_secs(2), s.older(&r("aaa", "Alpha")))
            .await.expect("older must not deadlock").unwrap();
        assert_eq!(out["messages"].as_array().unwrap().len(), 3);
        assert_eq!(out["hasMoreOlder"], false);
        assert_eq!(fake.st.lock().load_older_calls, 2);
    }

    #[tokio::test]
    async fn load_older_no_growth_reports_no_more() {
        // Adapter estimate says maybe-more, but the scroll loaded
        // nothing: hasMoreOlder is exactly false.
        let (s, fake, _bus) = make();
        { let mut st = fake.st.lock();
          st.transcript = vec![msg("m2", "user", "two")];
          st.transcript_has_more = true; }
        let out = tokio::time::timeout(Duration::from_secs(2), s.older(&r("aaa", "Alpha")))
            .await.expect("older must not deadlock").unwrap();
        assert_eq!(out["hasMoreOlder"], false);
        assert_eq!(out["messages"].as_array().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn muse_create_disabled_errors_without_sending() {
        let (s, fake, _bus) = make();
        fake.st.lock().caps_override = Some(Caps { del: true, ..Caps::default() });
        let err = s.create("muse@node", "new chat please").await.unwrap_err().to_string();
        assert!(err.contains("已关闭") && err.contains("Main"), "{err}");
        assert!(fake.st.lock().sent.is_empty());
    }

    // ---- issue #13 #3/#17: per-site status snapshots; one node's change re-probes only that node ----
    // The issue's isolated measurement on v0.3.126: `current()` over 10 nodes took 508 ms whenever a
    // 500 ms node was among them, and ONE normal node's page event re-probed ALL nodes (the whole
    // cache was dropped). Now: per-site entries, stale-while-revalidate, background refresh.
    fn make_nodes(n: usize, slow: Option<usize>) -> (Arc<Sessions>, Vec<Arc<Fake>>) {
        let bus = Arc::new(Bus::default());
        let mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>> = HashMap::new();
        let mut fakes = Vec::new();
        for i in 0..n {
            let site = format!("muse@node{i}");
            let fake = Arc::new(Fake { site: site.clone(), st: Mutex::new(FakeState {
                tasks: vec![task(&format!("id{i}"), &format!("Chat {i}"))],
                current: Some(task(&format!("id{i}"), &format!("Chat {i}"))),
                current_delay_ms: if Some(i) == slow { 500 } else { 20 },
                ..Default::default() }) });
            adapters.insert(site, fake.clone() as Arc<dyn SiteAdapter>);
            fakes.push(fake);
        }
        let hub = Hub::new(adapters, TrackerOptions::default(), bus);
        (Sessions::with_prevent_sleep(hub, false), fakes)
    }
    fn calls(fakes: &[Arc<Fake>], f: fn(&FakeState) -> usize) -> Vec<usize> {
        fakes.iter().map(|fk| f(&fk.st.lock())).collect()
    }

    #[tokio::test]
    async fn status_one_node_change_reprobes_only_that_node() {
        for n in [1usize, 5, 10] {
            let (s, fakes) = make_nodes(n, None);
            let cur = s.current().await;
            assert_eq!(cur.len(), n);
            assert_eq!(calls(&fakes, |st| st.current_calls), vec![1; n], "cold read probes every node once (n={n})");
            let act = s.activities().await;
            assert_eq!(act.len(), n);
            assert_eq!(calls(&fakes, |st| st.activity_calls), vec![1; n], "cold activity (n={n})");
            // Warm: served from the per-site snapshots, no probe at all.
            let _ = s.current().await;
            let _ = s.activities().await;
            assert_eq!(calls(&fakes, |st| st.current_calls), vec![1; n], "warm read probes nothing (n={n})");
            assert_eq!(calls(&fakes, |st| st.activity_calls), vec![1; n]);
            // One node's page event: that node's LAST value is served at once, only that node is
            // re-probed, in the background (单节点变化引起无关站点额外探测 = 0).
            s.invalidate_activity("muse@node0");
            let t0 = Instant::now();
            let cur = s.current().await;
            assert!(t0.elapsed() < Duration::from_millis(100), "stale value served without waiting (n={n})");
            assert_eq!(cur["muse@node0"].as_ref().unwrap().name, "Chat 0", "last good value served (n={n})");
            let _ = s.activities().await;
            tokio::time::sleep(Duration::from_millis(150)).await; // background probes (20 ms) land
            let mut expected = vec![1; n];
            expected[0] = 2;
            assert_eq!(calls(&fakes, |st| st.current_calls), expected, "only node0 re-probed (n={n})");
            assert_eq!(calls(&fakes, |st| st.activity_calls), expected, "only node0 re-probed for activity (n={n})");
        }
    }

    #[tokio::test]
    async fn status_slow_node_does_not_delay_other_nodes_once_warm() {
        let (s, fakes) = make_nodes(10, Some(9));
        // Cold: the slow node's first answer is awaited (bounded), as before.
        let t0 = Instant::now();
        let cur = s.current().await;
        assert_eq!(cur.len(), 10);
        assert!(t0.elapsed() >= Duration::from_millis(500), "cold read waited for the slow node");
        // Warm-stale (slow node's page event, or its 1.5 s window expiring): answered from the last
        // good value at once; the slow probe lands in the background for the next poll.
        s.invalidate_activity("muse@node9");
        let t0 = Instant::now();
        let cur = s.current().await;
        assert_eq!(cur["muse@node9"].as_ref().unwrap().name, "Chat 9");
        assert!(t0.elapsed() < Duration::from_millis(150), "warm read must not wait for the 500 ms node: {:?}", t0.elapsed());
        // A second reader while the slow refresh is in flight is served at once as well (no stacked probe).
        let t0 = Instant::now();
        let _ = s.current().await;
        assert!(t0.elapsed() < Duration::from_millis(150));
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(fakes[9].st.lock().current_calls, 2, "exactly one background refresh for the slow node");
        assert_eq!(calls(&fakes, |st| st.current_calls)[0], 1, "normal nodes untouched");
        // Snapshot times are exposed for the console's "last valid update" column.
        let (activity_at, current_at) = s.snapshot_times();
        assert_eq!(current_at.len(), 10);
        assert!(activity_at.is_empty(), "activities never probed on this instance");
    }

    #[tokio::test]
    async fn node_back_online_lifts_offline_backoff_and_resumes_probing() {
        let (s, fakes) = make_nodes(3, None);
        fakes[2].st.lock().offline = true;
        let act = s.activities().await;
        assert_eq!(act.len(), 3);
        assert_eq!(fakes[2].st.lock().activity_calls, 1, "offline node probed once, then backed off");
        let _ = s.activities().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fakes[2].st.lock().activity_calls, 1, "back-off: no re-probe within 60 s");
        // The node re-registers: back-off lifted at once, the next read probes it again.
        fakes[2].st.lock().offline = false;
        s.node_back_online(["muse@node2".to_string()]);
        let _ = s.activities().await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(fakes[2].st.lock().activity_calls, 2, "re-registered node is probed again");
    }
}
