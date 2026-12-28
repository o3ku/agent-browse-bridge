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

/// Snapshot freshness window for current/activity (the console
/// polls status every 2 s).
const SNAPSHOT_TTL: Duration = Duration::from_millis(1500);
/// After a failed background refresh, wait before the next probe of
/// that site/kind (retry throttle, issue #13 items 1/2): status polls
/// keep answering the last good value meanwhile. The wait doubles per
/// consecutive failure (2 s -> 60 s cap): a fixed 2 s throttle stacked
/// evals against a frozen muse renderer for minutes (April
/// 2026-12-25), and the flapping availability flickered the sidebar.
fn snapshot_retry_throttle(consecutive_failures: u64) -> Duration {
    let secs = match consecutive_failures {
        0 | 1 => 2,
        2 => 5,
        3 => 10,
        4 => 20,
        5 => 40,
        _ => 60,
    };
    Duration::from_secs(secs)
}

/// One site's last SUCCESSFUL probe value (stale-while-revalidate,
/// issue #13 items 1/2). `success_at` only ever moves on a
/// successful probe; invalidation/expiry/failure flip `stale` and
/// keep the value, so a slow or failing node never blocks or
/// blanks the status read — it answers the old value, marked stale,
/// while one background refresh per site runs.
struct Snapshot<T> {
    value: T,
    success_at: Instant,
    stale: bool,
    /// Consecutive idle samples (hark only): an idle, API-backed site is re-polled less and less often.
    idle_streak: u32,
}
impl<T> Snapshot<T> {
    /// 1.5 s while anything happens; an idle hark site settles at 30 s (2026-12-26: ~27 status calls/min
    /// with the console open, and hark's edge started answering 403 to the proxy exit IP). Page events and
    /// user ops reset the streak, so nothing is noticed late: events still invalidate immediately.
    fn ttl(&self) -> Duration {
        match self.idle_streak { 0..=2 => SNAPSHOT_TTL, 3..=5 => Duration::from_secs(4), 6..=9 => Duration::from_secs(10), _ => Duration::from_secs(30) }
    }
    fn fresh(&self) -> bool { !self.stale && self.success_at.elapsed() < self.ttl() }
}

pub struct Sessions {
    hub: Arc<Hub>,
    task_cache: Mutex<HashMap<SiteId, (Instant, Vec<Task>)>>,
    listing: Mutex<HashMap<SiteId, Arc<tokio::sync::Mutex<()>>>>,
    sig: Mutex<HashMap<String, (String, Instant)>>,
    open_seq: Mutex<HashMap<SiteId, u64>>,
    /// Opens currently executing per site. The already-showing fast
    /// path must not bypass the site lock while another switch is in
    /// flight: re-selecting A while an older B switch holds the lock
    /// would return showing=A, then B lands last (issue #12 review).
    open_inflight: Mutex<HashMap<SiteId, usize>>,
    activity_cache: Mutex<HashMap<SiteId, Snapshot<Activity>>>,
    /// Sites whose browser is offline: skip activity/current probes until
    /// this instant (60 s), instead of a wait_connected burn per status poll.
    /// A page event (browser back) or a successful probe ends the backoff.
    offline_until: Mutex<HashMap<SiteId, Instant>>,
    /// Per-site current-task snapshot (issue #13 item 3 + SWR items
    /// 1/2): each site carries its own last-good value/timestamp, so
    /// one site's page event or slow probe never delays another's.
    current_cache: Mutex<HashMap<SiteId, Snapshot<Option<Task>>>>,
    /// Per-site snapshot generation, bumped on invalidate: a probe
    /// that started before a page event must not resurrect its
    /// pre-event value as a fresh snapshot after the event landed.
    snapshot_gen: Mutex<HashMap<SiteId, u64>>,
    /// Per-site single-flight guards for current/activity probes:
    /// at most one background refresh per site+kind in flight;
    /// concurrent polls answer from the snapshot instead of piling
    /// page evals onto the per-tab chain.
    current_busy: Mutex<HashMap<SiteId, Arc<tokio::sync::Mutex<()>>>>,
    activity_busy: Mutex<HashMap<SiteId, Arc<tokio::sync::Mutex<()>>>>,
    /// "kind:site" -> earliest next probe after a failure.
    retry_after: Mutex<HashMap<String, Instant>>,
    /// "kind:site" -> consecutive probe failures (backoff exponent).
    probe_failures: Mutex<HashMap<String, u64>>,
    claimed_probe_at: Mutex<HashMap<String, Instant>>,
    /// Weak self for background refresh tasks (spawned from &self
    /// reads); set once in with_prevent_sleep.
    self_weak: Mutex<Option<std::sync::Weak<Sessions>>>,
    prevent_sleep: bool,
}

impl Sessions {
    pub fn new(hub: Arc<Hub>) -> Arc<Self> { Self::with_prevent_sleep(hub, true) }

    pub fn with_prevent_sleep(hub: Arc<Hub>, prevent_sleep: bool) -> Arc<Self> {
        let sessions = Arc::new(Sessions { hub, task_cache: Mutex::new(HashMap::new()), listing: Mutex::new(HashMap::new()), sig: Mutex::new(HashMap::new()), open_seq: Mutex::new(HashMap::new()), open_inflight: Mutex::new(HashMap::new()), activity_cache: Mutex::new(HashMap::new()), offline_until: Mutex::new(HashMap::new()), current_cache: Mutex::new(HashMap::new()), snapshot_gen: Mutex::new(HashMap::new()), current_busy: Mutex::new(HashMap::new()), activity_busy: Mutex::new(HashMap::new()), retry_after: Mutex::new(HashMap::new()), probe_failures: Mutex::new(HashMap::new()), claimed_probe_at: Mutex::new(HashMap::new()), self_weak: Mutex::new(None), prevent_sleep });
        *sessions.self_weak.lock() = Some(Arc::downgrade(&sessions));
        // Issue #13 item 4: the HUB consumes page events once, here,
        // instead of every SSE client invalidating caches as a side
        // effect of forwarding. With no console connected, MCP/status
        // readers still see fresh state; with five consoles, the
        // invalidation still happens exactly once. Weak ref: the
        // consumer exits when Sessions is dropped.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let weak = Arc::downgrade(&sessions);
            let mut sub = sessions.hub.bus.subscribe();
            handle.spawn(async move {
                loop {
                    match sub.recv().await {
                        Ok((kind, e)) => {
                            let Some(s) = weak.upgrade() else { break };
                            if kind == "page" {
                                if let Some(site) = e.get("site").and_then(|x| x.as_str()) {
                                    // Debugger recovery (April 2026-12-25
                                    // 22:04): page recovered but hub kept
                                    // showing muse unavailable — snapshot
                                    // throttle/backoff and the failed task
                                    // list outlived the adapter breaker.
                                    // Clear + fresh-probe/list at once.
                                    // recovery_failed clears nothing.
                                    if e.get("kind").and_then(|x| x.as_str()) == Some("recovered") {
                                        s.site_recovered(site);
                                    } else if e.get("kind").and_then(|x| x.as_str()) == Some("reconnected") {
                                        // node_back_online already cleared +
                                        // fresh-probed; this event is for the
                                        // console (reload task list now).
                                    } else if e.get("kind").and_then(|x| x.as_str()) == Some("recovery_failed")
                                        || e.get("kind").and_then(|x| x.as_str()) == Some("heartbeat_failed") {
                                        // First heartbeat failure already
                                        // marks snapshots stale (status
                                        // propagation now, not after 3
                                        // failures); throttle/backoff stay.
                                        s.note_recovery_failed(site);
                                    } else {
                                        s.invalidate_activity(site);
                                        if e.get("kind").and_then(|x| x.as_str()) == Some("transcript") {
                                            // A transcript event must force a real
                                            // history read, never an unchanged answer.
                                            s.sig.lock().retain(|k, _| !k.starts_with(&format!("{site}|")));
                                        }
                                    }
                                    // Tab navigated with its URL: a manual
                                    // move cancels a pending hub page sync
                                    // to a different session (issue #13
                                    // item 3); the hub's own landing on
                                    // its target does not.
                                    if e.get("kind").and_then(|x| x.as_str()) == Some("navigated") {
                                        if let Some(url) = e.get("url").and_then(|x| x.as_str()).filter(|u| !u.is_empty()) {
                                            if let Ok(a) = s.hub.adapter(site) { a.note_manual_navigation(url); }
                                        }
                                    }
                                }
                            }
                        }
                        // Lagged: some events were dropped; the 1.5 s
                        // snapshot TTL bounds staleness, keep listening.
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            if weak.upgrade().is_none() { break; }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            });
        }
        sessions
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
        // The console gives up after 25 s; answering within 22 s with a reason beats a silent 45 s (2026-12-26).
        match tokio::time::timeout(Duration::from_secs(22), self.tasks(site, refresh)).await {
            Ok(Ok(t)) => TaskListEntry { tasks: t, error: None, stale: Some(false) },
            Ok(Err(e)) => TaskListEntry { tasks: self.task_cache.lock().get(site).map(|(_, t)| t.clone()).unwrap_or_default(), error: Some(e.to_string()), stale: None },
            Err(_) => TaskListEntry { tasks: self.task_cache.lock().get(site).map(|(_, t)| t.clone()).unwrap_or_default(), error: Some(format!("{site} 任务列表 22 s 内未读到（页面正在切换/恢复，或网络慢）；稍后重试，连续失败再重启浏览器")), stale: None },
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

    // ---- stale-while-revalidate snapshots (issue #13 items 1/2) ----
    //
    // current()/activities() per site: a fresh snapshot answers from
    // memory; a stale/expired one answers its last good value
    // IMMEDIATELY and spawns one background refresh (single-flight
    // per site+kind, failure-throttled, offline-backoff aware) — a
    // slow node never delays the read. Only a cold site (no snapshot
    // at all) probes synchronously. A failed probe keeps the old
    // value and its success timestamp, marked stale.

    fn gen_of(&self, site: &str) -> u64 {
        self.snapshot_gen.lock().get(site).copied().unwrap_or(0)
    }
    fn retry_key(kind: &str, site: &str) -> String { format!("{kind}:{site}") }
    fn throttled(&self, kind: &str, site: &str) -> bool {
        self.retry_after.lock().get(&Self::retry_key(kind, site))
            .is_some_and(|t| Instant::now() < *t)
    }
    fn offline(&self, site: &str) -> bool {
        self.offline_until.lock().get(site).is_some_and(|t| Instant::now() < *t)
    }
    fn probe_key(&self, kind: &str, site: &str) -> Arc<tokio::sync::Mutex<()>> {
        let map = if kind == "current" { &self.current_busy } else { &self.activity_busy };
        map.lock().entry(site.to_string()).or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))).clone()
    }
    fn snapshot_stale(&self, kind: &str, site: &str) -> bool {
        if kind == "current" {
            self.current_cache.lock().get(site).is_some_and(|s| !s.fresh())
        } else {
            self.activity_cache.lock().get(site).is_some_and(|s| !s.fresh())
        }
    }

    /// Spawn the single background refresh for one site+kind, unless
    /// one is already in flight, the retry throttle is running, or
    /// the site is in offline backoff.
    fn spawn_refresh(&self, kind: &'static str, site: &str) {
        if self.offline(site) || self.throttled(kind, site) { return; }
        let key = self.probe_key(kind, site);
        let Ok(guard) = key.try_lock_owned() else { return };
        let Some(me) = self.self_weak.lock().as_ref().and_then(|w| w.upgrade()) else { return };
        let site = site.to_string();
        tokio::spawn(async move { me.refresh(kind, &site, guard).await; });
    }

    async fn refresh(&self, kind: &'static str, site: &str, guard: tokio::sync::OwnedMutexGuard<()>) {
        let gen = self.gen_of(site);
        if kind == "current" { self.probe_current(site, gen).await; }
        else { self.probe_activity(site, gen).await; }
        drop(guard);
        // A page event landed mid-probe: its result was discarded as
        // pre-event and the snapshot is still stale — refresh again
        // for the new generation (throttle/offline still apply).
        if self.gen_of(site) != gen && self.snapshot_stale(kind, site) {
            // Coalesce an event storm (#13 H): wait out a burst
            // before re-probing instead of back-to-back probes
            // whose results keep being superseded.
            tokio::time::sleep(Duration::from_millis(300)).await;
            if self.snapshot_stale(kind, site) { self.spawn_refresh(kind, site); }
        }
    }

    /// Record a probe failure: keep the last good value + success
    /// time, mark stale, throttle the next attempt; not_connected
    /// also starts the 60 s offline backoff.
    fn note_probe_failure(&self, kind: &str, site: &str, err: Option<&anyhow::Error>, gen: u64) {
        // Issue #13 D: a probe that started before a page event
        // must not re-arm offline backoff / retry throttle after
        // the event cleared them — its failure is pre-event news.
        if self.gen_of(site) != gen {
            if kind == "current" {
                if let Some(s) = self.current_cache.lock().get_mut(site) { s.stale = true; }
            } else if let Some(s) = self.activity_cache.lock().get_mut(site) { s.stale = true; }
            return;
        }
        if kind == "current" {
            if let Some(s) = self.current_cache.lock().get_mut(site) { s.stale = true; }
        } else if let Some(s) = self.activity_cache.lock().get_mut(site) { s.stale = true; }
        let failures = {
            let mut f = self.probe_failures.lock();
            let n = f.entry(Self::retry_key(kind, site)).or_insert(0);
            *n += 1;
            *n
        };
        self.retry_after.lock().insert(Self::retry_key(kind, site),
            Instant::now() + snapshot_retry_throttle(failures));
        if err.is_some_and(|e| crate::browse::error_code(e).as_deref() == Some("not_connected")) {
            self.offline_until.lock().insert(site.to_string(), Instant::now() + Duration::from_secs(60));
        }
    }

    /// Enrich the page-current task from the last listing by identity:
    /// with the sidebar collapsed (or an older extension) the page name
    /// is unreadable and arrives as the raw URL, which matched nothing
    /// in the sidebar even though the id was the listed chat's.
    fn enrich_current(&self, site: &str, cur: &mut Option<Task>) {
        let Some(task) = cur else { return };
        let Some(cid) = task_identity(task) else { return };
        if let Some((_, tasks)) = self.task_cache.lock().get(site) {
            if let Some(known) = tasks.iter().find(|t| task_identity(t).as_deref() == Some(cid.as_str())) {
                task.id = cid;
                if name_is_unknown(&task.name) && !name_is_unknown(&known.name) { task.name = known.name.clone(); }
                if task.url.is_none() { task.url = known.url.clone(); }
            }
        }
    }

    /// One current-task probe. Success stores the snapshot (unless a
    /// page event superseded this generation mid-probe) and returns
    /// the value; failure keeps/returns the last good value.
    async fn probe_current(&self, site: &str, gen: u64) -> Option<Task> {
        let cached = self.current_cache.lock().get(site).map(|s| s.value.clone());
        if self.offline(site) { return cached.flatten(); }
        // hark maps a project uuid to its name only after a listing (a cheap DOM read, no navigation).
        if family_of(site) == "hark" { let _ = tokio::time::timeout(Duration::from_secs(3), self.tasks(site, false)).await; }
        let result = match self.hub.adapter(site) {
            Ok(a) => match tokio::time::timeout(Duration::from_secs(6), a.current_task()).await {
                Ok(r) => r,
                Err(_) => Err(anyhow!("current probe timeout")),
            },
            Err(e) => Err(e),
        };
        match result {
            Ok(mut v) => {
                self.enrich_current(site, &mut v);
                // Gen mismatch (event mid-probe, #13 H): keep the
                // probed value marked stale instead of discarding
                // it — under an event storm every result was thrown
                // away and the snapshot never advanced.
                let current_gen = self.gen_of(site) == gen;
                self.current_cache.lock().insert(site.to_string(),
                    Snapshot { value: v.clone(), success_at: Instant::now(), idle_streak: 0, stale: !current_gen });
                if current_gen {
                    self.retry_after.lock().remove(&Self::retry_key("current", site));
                    self.probe_failures.lock().remove(&Self::retry_key("current", site));
                    self.offline_until.lock().remove(site);
                }
                v
            }
            Err(e) => {
                self.note_probe_failure("current", site, Some(&e), gen);
                cached.flatten()
            }
        }
    }

    /// One activity probe; same contract as probe_current.
    async fn probe_activity(&self, site: &str, gen: u64) -> Activity {
        let cached = self.activity_cache.lock().get(site).map(|s| s.value.clone());
        if self.offline(site) { return cached.unwrap_or_default(); }
        let result = match self.hub.adapter(site) {
            Ok(a) => match tokio::time::timeout(Duration::from_secs(4), a.activity()).await {
                Ok(r) => r,
                Err(_) => Err(anyhow!("activity probe timeout")),
            },
            Err(e) => Err(e),
        };
        match result {
            Ok(mut act) => {
                if let Some(b) = &act.blocked { act.blocked = Some(dedupe_blocked(b)); }
                let current_gen = self.gen_of(site) == gen;
                let idle = !act.busy && act.awaiting.as_deref().is_none_or(str::is_empty) && act.blocked.as_deref().is_none_or(str::is_empty);
                let api_backed = site.split('@').next() == Some("hark");
                let streak = if api_backed && idle { self.activity_cache.lock().get(site).map(|s| s.idle_streak).unwrap_or(0).saturating_add(1) } else { 0 };
                self.activity_cache.lock().insert(site.to_string(),
                    Snapshot { value: act.clone(), success_at: Instant::now(), idle_streak: streak, stale: !current_gen });
                if current_gen {
                    self.retry_after.lock().remove(&Self::retry_key("activity", site));
                    self.probe_failures.lock().remove(&Self::retry_key("activity", site));
                    self.offline_until.lock().remove(site);
                }
                act
            }
            Err(e) => {
                // Circuit-breaker stale answer: the adapter breaker
                // IS the backoff. Arming snapshot throttle on top
                // double-waited and pushed streak-3 recovery out by
                // tens of seconds (April 2026-12-25 3m07s to attach).
                // Mark stale only; next status poll re-probes and
                // the first poll after breaker expiry evals for real.
                if e.to_string().contains("eval circuit breaker") {
                    if let Some(snap) = self.activity_cache.lock().get_mut(site) { snap.stale = true; }
                } else {
                    self.note_probe_failure("activity", site, Some(&e), gen);
                }
                cached.unwrap_or_default()
            }
        }
    }

    /// What each site instance is doing right now. SWR per site (see
    /// above): stale sites answer their last activity at once and
    /// refresh in the background; only cold sites probe inline.
    pub async fn activities(&self) -> HashMap<SiteId, Activity> {
        self.activities_with_meta().await.0
    }

    /// Activities + per-site (stale, age_ms) read under ONE cache
    /// lock (issue #13 E): value and meta can never disagree
    /// because a background refresh landed between the two reads.
    pub async fn activities_with_meta(&self)
        -> (HashMap<SiteId, Activity>, HashMap<SiteId, (bool, Option<u64>)>) {
        let sites = self.hub.sites();
        let mut refresh: Vec<SiteId> = Vec::new();
        {
            let mut cache = self.activity_cache.lock();
            cache.retain(|site, _| sites.contains(site));
            for site in &sites {
                match cache.get(site) {
                    Some(snap) if snap.fresh() => {}
                    _ => refresh.push(site.clone()),
                }
            }
        }
        for site in &refresh { self.spawn_refresh("activity", site); }
        // Cold sites (#13 C): brief grace for a fast first probe,
        // never block the status read on a slow node — it answers
        // default+stale and the background probe fills the cache.
        self.wait_cold("activity", &refresh).await;
        let cache = self.activity_cache.lock();
        let out = sites.iter().map(|site| (site.clone(),
            cache.get(site).map(|s| s.value.clone()).unwrap_or_default())).collect();
        let meta = sites.iter().map(|site| (site.clone(), match cache.get(site) {
            Some(s) => (!s.fresh(), Some(s.success_at.elapsed().as_millis() as u64)),
            None => (true, None),
        })).collect();
        (out, meta)
    }

    /// Wait briefly (<=100 ms) for cold sites' first probe to land;
    /// slow cold sites keep probing in the background.
    async fn wait_cold(&self, kind: &'static str, sites: &[SiteId]) {
        let cold: Vec<&SiteId> = sites.iter().filter(|site| {
            if kind == "current" { !self.current_cache.lock().contains_key(*site) }
            else { !self.activity_cache.lock().contains_key(*site) }
        }).collect();
        if cold.is_empty() { return; }
        let deadline = Instant::now() + Duration::from_millis(100);
        while Instant::now() < deadline {
            let pending = cold.iter().any(|site| {
                if kind == "current" { !self.current_cache.lock().contains_key(*site) }
                else { !self.activity_cache.lock().contains_key(*site) }
            });
            if !pending { return; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// A page-change event arrived for this site: mark ONLY this
    /// site's snapshots stale (values kept, SWR) so the next status
    /// read answers at once and refreshes that site in the
    /// background — other sites keep fresh snapshots and are not
    /// re-probed (issue #13 item 3). A page event also proves the
    /// browser is back, so its offline backoff and retry throttle
    /// end immediately and the site recalibrates.
    pub fn invalidate_activity(&self, site: &str) {
        if let Some(s) = self.activity_cache.lock().get_mut(site) { s.stale = true; s.idle_streak = 0; }
        if let Some(s) = self.current_cache.lock().get_mut(site) { s.stale = true; s.idle_streak = 0; }
        *self.snapshot_gen.lock().entry(site.to_string()).or_insert(0) += 1;
        self.offline_until.lock().remove(site);
        let mut retry = self.retry_after.lock();
        retry.remove(&Self::retry_key("current", site));
        retry.remove(&Self::retry_key("activity", site));
        drop(retry);
        let mut failures = self.probe_failures.lock();
        failures.remove(&Self::retry_key("current", site));
        failures.remove(&Self::retry_key("activity", site));
    }

    /// A browser node re-registered (ext on_register): lift its
    /// sites' 60 s offline backoff + retry throttle at once and
    /// mark snapshots stale, instead of waiting out the backoff
    /// after the node is provably back (PR #14 / issue #13 #3).
    /// Same clearing a page event does, per site of that browser.
    pub fn node_back_online(&self, sites: impl IntoIterator<Item = SiteId>) {
        for site in sites {
            // Fresh-probe/list NOW, not at the next status/task
            // timer: extension (re)connect + claim must not sit
            // behind old snapshot/task backoff (April 2026-12-25:
            // SW start -> first muse eval ~2.5 min -> attach 3m07s).
            self.invalidate_activity(&site);
            self.fresh_probe_and_list(&site);
            self.hub.bus.page_event(&site, "reconnected", None);
            // The new connection owns no debugger attachments: muse re-establishes its kept one now (hidden
            // tab) instead of after the first failed op. No site lock: the adapter only spawns a task, and a
            // user op already holding the lock (an 8 s probe timeout right after the restart) must not drop it.
            if let Ok(a) = self.hub.adapter(site.as_str()) { tokio::spawn(async move { a.on_ext_reconnect().await; }); }
        }
    }

    /// Claim/open just succeeded for this site: fresh-probe/list
    /// NOW (register-time probes may have raced the claim and
    /// backed off). 30 s gate: claim re-issue/tab switches must not
    /// turn into a probe storm.
    pub fn site_claimed(&self, site: &str) {
        {
            let mut at = self.claimed_probe_at.lock();
            if at.get(site).is_some_and(|t| t.elapsed() < Duration::from_secs(30)) { return; }
            at.insert(site.to_string(), Instant::now());
        }
        self.node_back_online([site.to_string()]);
    }

    fn fresh_probe_and_list(&self, site: &str) {
        self.spawn_refresh("activity", site);
        self.spawn_refresh("current", site);
        if let Some(me) = self.self_weak.lock().as_ref().and_then(|w| w.upgrade()) {
            let site = site.to_string();
            tokio::spawn(async move {
                // refresh=false: a just-retried list that already
                // populated a fresh cache is not re-read; an absent/
                // expired cache (the failed-list case) fetches now.
                let _ = me.tasks(&site, false).await;
            });
        }
    }

    /// Debugger recovery succeeded for this site: the adapter breaker
    /// is already clear; now clear snapshot throttle/backoff and
    /// fresh-probe activity/current + task list immediately, instead
    /// of waiting out backoff / the console's 60 s task timer with
    /// muse still shown unavailable (April 2026-12-25 22:04).
    /// Availability still comes only from those fresh reads: if hub
    /// eval/list still fails, snapshots stay stale and the task
    /// entry keeps its error — recovery alone never fakes available.
    pub fn site_recovered(&self, site: &str) {
        self.invalidate_activity(site);
        self.fresh_probe_and_list(site);
    }

    /// Debugger recovery failed: snapshots are stale, but throttle/
    /// backoff stay — no eval storm, no faked availability.
    pub fn note_recovery_failed(&self, site: &str) {
        if let Some(s) = self.activity_cache.lock().get_mut(site) { s.stale = true; }
        if let Some(s) = self.current_cache.lock().get_mut(site) { s.stale = true; }
    }

    pub async fn blocked(&self) -> HashMap<SiteId, String> {
        self.activities().await.into_iter().map(|(k, v)| (k, v.blocked.unwrap_or_default())).collect()
    }

    /// The task each site's page currently shows. SWR per site (see
    /// above): an expired/invalidated snapshot answers immediately
    /// (never waits for a slow node) and refreshes in the
    /// background; only a cold site probes inline.
    pub async fn current(&self) -> HashMap<SiteId, Option<Task>> {
        self.current_with_meta().await.0
    }

    /// Current tasks + per-site (stale, age_ms) under one lock (#13 E).
    pub async fn current_with_meta(&self)
        -> (HashMap<SiteId, Option<Task>>, HashMap<SiteId, (bool, Option<u64>)>) {
        let sites = self.hub.sites();
        let mut refresh: Vec<SiteId> = Vec::new();
        {
            let mut cache = self.current_cache.lock();
            cache.retain(|site, _| sites.contains(site));
            for site in &sites {
                match cache.get(site) {
                    Some(snap) if snap.fresh() => {}
                    _ => refresh.push(site.clone()),
                }
            }
        }
        for site in &refresh { self.spawn_refresh("current", site); }
        self.wait_cold("current", &refresh).await;
        let (mut out, meta) = {
            let cache = self.current_cache.lock();
            let out: HashMap<SiteId, Option<Task>> = sites.iter().map(|site| (site.clone(),
                cache.get(site).and_then(|s| s.value.clone()))).collect();
            let meta = sites.iter().map(|site| (site.clone(), match cache.get(site) {
                Some(s) => (!s.fresh(), Some(s.success_at.elapsed().as_millis() as u64)),
                None => (true, None),
            })).collect();
            (out, meta)
        };
        for (site, cur) in out.iter_mut() { self.enrich_current(site, cur); }
        (out, meta)
    }

    /// Per-site snapshot staleness for /api/status: (stale, age_ms
    /// since the last SUCCESSFUL probe; None age = never probed).
    /// Returns (current, activity) maps.
    pub fn snapshot_meta(&self) -> (HashMap<SiteId, (bool, Option<u64>)>, HashMap<SiteId, (bool, Option<u64>)>) {
        let sites = self.hub.sites();
        let current = sites.iter().map(|site| {
            let meta = match self.current_cache.lock().get(site) {
                Some(s) => (!s.fresh(), Some(s.success_at.elapsed().as_millis() as u64)),
                None => (true, None),
            };
            (site.clone(), meta)
        }).collect();
        let activity = sites.iter().map(|site| {
            let meta = match self.activity_cache.lock().get(site) {
                Some(s) => (!s.fresh(), Some(s.success_at.elapsed().as_millis() as u64)),
                None => (true, None),
            };
            (site.clone(), meta)
        }).collect();
        (current, activity)
    }

    /// The hub just drove this site to a (possibly) new task: mark
    /// its current snapshot stale (value kept) so the next status
    /// read refreshes it in the background instead of trusting the
    /// pre-open page-current mark.
    fn invalidate_current(&self, site: &str) {
        if let Some(s) = self.current_cache.lock().get_mut(site) { s.stale = true; s.idle_streak = 0; }
        if let Some(s) = self.activity_cache.lock().get_mut(site) { s.idle_streak = 0; }
        *self.snapshot_gen.lock().entry(site.to_string()).or_insert(0) += 1;
        self.retry_after.lock().remove(&Self::retry_key("current", site));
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
        // open_task may have just dispatched a remote sync (full navigation on hark): probing before it
        // commits dies with "eval interrupted by navigation" (2026-12-25 night). Bounded wait.
        adapter.settle_navigation(12_000).await;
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
        let (first, first_seq) = self.open_once_seq(r, None).await;
        match first {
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
                        // Issue #12 B: heal retry carries the ORIGINAL
                        // seq — allocating a new one made the stale
                        // request "latest" again and revived a switch
                        // the user had already superseded.
                        if *self.open_seq.lock().get(&r.site).unwrap_or(&0) != first_seq {
                            return Ok(ReadOut { messages: vec![], has_more_older: true,
                                task: Task { id: r.id.clone().unwrap_or_default(), name: r.name.clone(), kind: TaskKind::Side, url: r.url.clone() },
                                url: r.url.clone().unwrap_or_default(), showing: false,
                                activity: None, unchanged: None, superseded: Some(true) });
                        }
                        self.hub.bus.log("info", format!("open {}:{} 映射已刷新为 {}:{}", r.site, r.name, r2.site, r2.name));
                        self.open_once_seq(&r2, Some(first_seq)).await.0
                    }
                    None if by_url.is_none() && by_name.is_none() => {
                        Err(anyhow!("[{}] 会话「{}」已不存在（可能已被删除或改名），请刷新列表", r.site, r.name))
                    }
                    None => Err(e),
                }
            }
        }
    }

    async fn open_once_seq(&self, r: &TaskRef, reuse_seq: Option<u64>) -> (Result<ReadOut>, u64) {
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
        self.open_once_inner(r, reuse_seq).await
    }

    async fn open_once_inner(&self, r: &TaskRef, reuse_seq: Option<u64>) -> (Result<ReadOut>, u64) {
        let my = match reuse_seq {
            Some(seq) => seq,
            None => { let mut s = self.open_seq.lock(); let e = s.entry(r.site.clone()).or_insert(0); *e += 1; *e }
        };
        (self.open_once_body(r, my).await, my)
    }

    async fn open_once_body(&self, r: &TaskRef, my: u64) -> Result<ReadOut> {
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
        self.invalidate_current(&r.site);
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
        adapter.settle_navigation(12_000).await;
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
        // Unknown activity cannot prove "unchanged + idle": re-read.
        // The unchanged shortcut also expires (10 s): if chat.history
        // once returned a stale page while the store signature had
        // already moved to the reply, an unexpiring cached signature
        // answered "unchanged" forever and the reply never surfaced
        // (April 2026-12-25). Recalibration is one history read.
        let sig_fresh = cached_sig.as_ref().is_some_and(|(c, at)| c == &sig && at.elapsed() < Duration::from_secs(10));
        if !r.full.unwrap_or(false) && !sig.is_empty() && sig_fresh && !activity.busy && activity.known {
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
        if !sig.is_empty() { self.sig.lock().insert(key, (sig, Instant::now())); }
        Ok(ReadOut { messages: t.messages, has_more_older: t.has_more_older, task, url, showing: true, activity: Some(activity), unchanged: None, superseded: None })
    }

    /// Ask the page to load older history, then re-read.
    pub async fn older(&self, r: &TaskRef) -> Result<Value> {
        let (task, _) = self.resolve(r).await?;
        self.hub.with_site(&r.site, |a| async move {
            a.ensure_ready().await?;
            // Characterised: older-history is id-addressed on both
            // sites (hark cursor/history, muse chat.history limit)
            // and needs no completion tracking, so it never drags
            // the page — even for muse, whose ask/send do follow.
            if !a.shows_task(&task).await? { a.open_task_following(&task, false).await?; }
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
        // Issue #13 B: caller timeoutMs overrides the tracker
        // default for this ask (was silently ignored).
        let mut tracker = self.hub.tracker.clone();
        if let Some(ms) = timeout_ms.filter(|ms| *ms > 0) { tracker.timeout_ms = ms; }
        let text2 = text.to_string();
        let files2 = files.clone();
        let chat_key2 = chat_key.clone();
        // Hold the machine awake for the whole send+wait (released on drop, including error paths).
        let _wake = crate::hub::WakeGuard::acquire(self.prevent_sleep);
        // A choice/approval interrupts the wait (on_tick returns false): remember it so the caller gets
        // {outcome:"awaiting", awaiting, options, text:<partial>} instead of a fake empty "done".
        let awaiting: Arc<Mutex<Option<ApprovalRequest>>> = Arc::new(Mutex::new(None));
        let awaiting2 = awaiting.clone();
        let (reply, timed_out, unknown_send) = self.hub.with_site(&r.site, |a| async move {
            a.ensure_ready().await?;
            // Page follow (PR #14): hark tracks a non-current
            // conversation by id, so ask does not steal the page;
            // muse completion off-page is unverified, so it follows.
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
            // Write outcome (P0-5): an unknown send (issued but
            // unconfirmed) is NOT an ordinary failure and must not be
            // resent — surface it as outcome="unknown" below. A
            // rejected send (provably not applied) stays an error.
            let sent_id = match a.send(&text2).await {
                Ok(id) => id,
                Err(e) if crate::browse::is_write_unknown(&e) => {
                    return Ok((String::new(), false, Some(e.to_string())));
                }
                Err(e) => return Err(e),
            };
            let (text_out, timed_out, _ms, _interrupted) = wait_reply(a.clone(), &text2, &boundary, sent_id.as_deref(), &tracker, |s| {
                if let Some(ap) = &s.approval {
                    hub.approvals.lock().insert(chat_key2.clone(), crate::hub::Pending { site: r.site.clone(), task: task.clone(), approval: ap.clone() });
                    *awaiting2.lock() = Some(ap.clone());
                    return false;
                }
                true
            }).await?;
            Ok((text_out, timed_out, None))
        }, None).await?;
        if let Some(err) = unknown_send {
            self.hub.bus.log("error", format!("{chat_key} send outcome unknown (do not resend): {err}"));
            self.hub.bus.reply(json!({ "ts": crate::hub::Bus::now(), "channel": "web", "chatKey": chat_key, "text": "", "timedOut": false, "outcome": "unknown", "error": err, "site": r.site, "task": task_name }));
            return Ok(json!({ "outcome": "unknown", "text": "", "error": err, "doNotResend": true, "timedOut": false, "elapsedMs": t0.elapsed().as_millis() as u64 }));
        }
        let label = if reply.is_empty() { 0 } else { reply.chars().count() };
        let secs = t0.elapsed().as_secs();
        let pending = awaiting.lock().take();
        if timed_out { self.hub.bus.log("error", format!("{chat_key} timed out in {secs}s · {label} chars")); }
        else if pending.is_some() { self.hub.bus.log("info", format!("{chat_key} awaiting decision in {secs}s · {label} chars")); }
        else { self.hub.bus.log("info", format!("{chat_key} done in {secs}s · {label} chars")); }
        let text_out = reply;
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
                // Same follow rule as ask (hark no-steal, muse follows).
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
        self.invalidate_current(site);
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
    use super::{snapshot_retry_throttle, usable_task_url};
    use std::time::Duration;
    #[test]
    fn snapshot_probe_backoff_doubles_to_cap() {
        // Frozen-renderer stacking guard: 2 s fixed throttle piled
        // evals every status poll; failures now back off to 60 s
        // while the stale snapshot keeps answering.
        assert_eq!(snapshot_retry_throttle(1), Duration::from_secs(2));
        assert_eq!(snapshot_retry_throttle(2), Duration::from_secs(5));
        assert_eq!(snapshot_retry_throttle(3), Duration::from_secs(10));
        assert_eq!(snapshot_retry_throttle(4), Duration::from_secs(20));
        assert_eq!(snapshot_retry_throttle(5), Duration::from_secs(40));
        assert_eq!(snapshot_retry_throttle(6), Duration::from_secs(60));
        assert_eq!(snapshot_retry_throttle(99), Duration::from_secs(60));
    }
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
        eval_down: bool, // hub eval/list still failing (not not_connected)
        activity_error: Option<String>,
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
        // current-probe scripting (issue #13 items 3/4): count probes
        // and optionally make this site the slow unrelated node.
        current_calls: usize,
        current_delay_ms: u64,
        // activity scripting (SWR tests)
        activity_calls: usize,
        activity_delay_ms: u64,
        activity_text: String,
        // read_state sample flags (fresh, activity_known) consumed
        // one per read; the last one repeats. Empty = (true, true).
        sample_flags: VecDeque<(bool, bool)>,
        cur_flags: Option<(bool, bool)>,
        manual_navs: Vec<String>,
        // page-follow scripting (PR #14): bound (hub-addressed) vs
        // current (page-showing) split, like the real adapters.
        bound: Option<Task>,
        tracks_non_current: bool,
        follow_log: Vec<bool>,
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
    fn make_two_sites() -> (Arc<Sessions>, Arc<Fake>, Arc<Fake>, Arc<Bus>) {
        let mk = |site: &str| Arc::new(Fake { site: site.into(), st: Mutex::new(FakeState {
            tasks: vec![task("aaa", "Alpha"), task("bbb", "Beta"), task("ccc", "Gamma")],
            current: Some(task("aaa", "Alpha")), ..Default::default() }) });
        let fast = mk("muse@fast");
        let slow = mk("muse@slow");
        slow.st.lock().current_delay_ms = 300;
        let bus = Arc::new(Bus::default());
        let mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>> = HashMap::new();
        adapters.insert("muse@fast".into(), fast.clone() as Arc<dyn SiteAdapter>);
        adapters.insert("muse@slow".into(), slow.clone() as Arc<dyn SiteAdapter>);
        let hub = Hub::new(adapters, TrackerOptions::default(), bus.clone());
        (Sessions::with_prevent_sleep(hub, false), fast, slow, bus)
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
        fn note_manual_navigation(&self, url: &str) {
            self.st.lock().manual_navs.push(url.to_string());
        }
        async fn activity(&self) -> Result<Activity> {
            let (delay, act) = { let mut st = self.st.lock();
                st.activity_calls += 1;
                if let Some(e) = &st.activity_error { bail!("{e}"); }
                if st.eval_down { bail!("eval: timeout: timed out after 3500 ms waiting for page (eval)"); }
                if st.offline { bail!("not_connected: extension offline"); }
                (st.activity_delay_ms, Activity { connection_state: None, connected: None, text: st.activity_text.clone(),
                    busy: !st.activity_text.is_empty(), known: true, ..Default::default() }) };
            if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
            Ok(act)
        }
        async fn recover(&self) -> Result<()> { Ok(()) }
        async fn current_task(&self) -> Result<Option<Task>> {
            let (delay, out) = { let mut st = self.st.lock();
                st.current_calls += 1;
                if st.eval_down { bail!("eval: timeout: timed out after 3500 ms waiting for page (eval)"); }
                if st.offline { bail!("not_connected: extension offline"); }
                let out = st.current.clone().map(|mut t| {
                    if st.name_unknown { t.name = t.url.clone().unwrap_or_default(); } t
                });
                (st.current_delay_ms, out) };
            if delay > 0 { tokio::time::sleep(Duration::from_millis(delay)).await; }
            Ok(out)
        }
        async fn list_tasks(&self) -> Result<Vec<Task>> {
            let st = self.st.lock();
            if st.eval_down { bail!("muse api list 失败：eval: timeout: timed out after 15000 ms waiting for page (eval)"); }
            if st.offline { bail!("not_connected: extension offline"); }
            Ok(st.tasks.clone())
        }
        async fn open_task(&self, t: &Task) -> Result<()> { self.open_task_following(t, true).await }
        fn tracks_non_current_sessions(&self) -> bool { self.st.lock().tracks_non_current }
        async fn open_task_following(&self, t: &Task, follow: bool) -> Result<()> {
            self.st.lock().follow_log.push(follow);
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
                Some(known) => {
                    st.bound = Some(known.clone());
                    if follow { st.current = Some(known); }
                    Ok(())
                }
                None => { if follow { st.current = None; } bail!("task not found on page"); }
            }
        }
        async fn send(&self, text: &str) -> Result<Option<String>> {
            let mut st = self.st.lock();
            let cur = st.bound.clone().or_else(|| st.current.clone()).ok_or_else(|| anyhow!("no current task"))?;
            st.sent.push((task_identity(&cur).unwrap_or_default(), text.to_string()));
            Ok(st.sent_id.clone())
        }
        async fn read_state(&self, u: &str, boundary: Option<&AskBoundary>, sent_id: Option<&str>) -> Result<PageState> {
            let mut st = self.st.lock();
            if st.baseline_error && boundary.is_none() { bail!("history unavailable"); }
            if let Some((hist, busy)) = st.snapshots.pop_front() { st.history = hist; st.busy = busy; }
            if let Some(flags) = st.sample_flags.pop_front() { st.cur_flags = Some(flags); }
            let (fresh, activity_known) = st.cur_flags.unwrap_or((true, true));
            let (saw_user, after_user, len, approval) = state_after(&st.history, u, boundary, sent_id);
            Ok(PageState { url: String::new(), saw_user, after_user, len, busy: st.busy, approval,
                           fresh, activity_known,
                           sig: String::new(), tail_id: st.history.last().map(|m| m.id.clone()),
                           count: st.history.len() })
        }
        async fn signature(&self) -> Result<String> {
            let st = self.st.lock();
            let addressed = st.bound.as_ref().or(st.current.as_ref());
            Ok(format!("{}:{}", addressed.map(|t| t.id.clone()).unwrap_or_default(), st.sent.len()))
        }
        async fn probe(&self) -> Result<Probe> {
            // Real adapters: probe.task is the BOUND task.
            let bound = self.st.lock().bound.clone();
            Ok(Probe { task: match bound { Some(b) => Some(b), None => self.current_task().await? },
                       activity: Activity { known: true, ..Default::default() },
                       signature: self.signature().await? })
        }
        async fn read_transcript(&self) -> Result<Transcript> {
            let st = self.st.lock();
            if !st.transcript.is_empty() {
                return Ok(Transcript { messages: st.transcript.clone(), has_more_older: st.transcript_has_more });
            }
            let cur = st.bound.clone().or_else(|| st.current.clone()).ok_or_else(|| anyhow!("no current task"))?;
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
            // Real adapters: bound identity, not page position.
            let bound = self.st.lock().bound.clone();
            match bound {
                Some(b) => Ok(page_task_matches(t, &b)),
                None => Ok(self.current_task().await?.is_some_and(|c| page_task_matches(t, &c))),
            }
        }
        async fn download_attachment(&self, _t: &Task, _n: &str) -> Result<DownloadedFile> { bail!("n/a") }
        async fn upload_files(&self, _t: &Task, _p: &[String]) -> Result<()> { Ok(()) }
        async fn decide(&self, _t: &Task, _m: &str, _o: &str) -> Result<String> { bail!("n/a") }
        async fn last_messages(&self, _n: usize) -> Result<Vec<String>> { Ok(vec![]) }
        async fn rename_task(&self, t: &Task, name: &str) -> Result<()> {
            let mut st = self.st.lock();
            for x in st.tasks.iter_mut() { if task_identity(x) == task_identity(t) { x.name = name.into(); } }
            if let Some(c) = st.current.as_mut() { if task_identity(c) == task_identity(t) { c.name = name.into(); } }
            if let Some(c) = st.bound.as_mut() { if task_identity(c) == task_identity(t) { c.name = name.into(); } }
            Ok(())
        }
        async fn delete_task(&self, t: &Task) -> Result<()> {
            let mut st = self.st.lock();
            st.tasks.retain(|x| task_identity(x) != task_identity(t));
            if st.bound.as_ref().is_some_and(|b| task_identity(b) == task_identity(t)) { st.bound = None; }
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
    async fn concurrent_a_b_c_a_final_binding_is_a() {
        // Issue #13 item 2, explicit A->B->C->A: B is in flight
        // (gated inside open_task), C queues, then A queues last.
        // Neither the in-flight B nor the queued C may land last;
        // the final page binding must be A, with B and C reported
        // superseded — not merely ignored after landing.
        let (s, fake, _bus) = make();
        let (entered, release) = { let mut st = fake.st.lock();
            st.gate_task = Some("bbb".into());
            (st.gate_entered.clone(), st.gate_release.clone()) };
        let s1 = s.clone();
        let b = tokio::spawn(async move { s1.open(&r("bbb", "Beta")).await });
        entered.notified().await; // B holds the site lock inside open_task
        let wait_seq = |s: &Arc<Sessions>, want: u64| {
            let s = s.clone();
            async move {
                for _ in 0..2000 {
                    if s.open_seq.lock().get("muse@node").copied().unwrap_or(0) >= want { return; }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                panic!("open_seq never reached {want}");
            }
        };
        let s2 = s.clone();
        let c = tokio::spawn(async move { s2.open(&r("ccc", "Gamma")).await });
        wait_seq(&s, 2).await; // C registered before A: order is B, C, A
        let s3 = s.clone();
        let a = tokio::spawn(async move { s3.open(&r("aaa", "Alpha")).await });
        wait_seq(&s, 3).await;
        release.notify_one();
        assert_eq!(b.await.unwrap().unwrap().superseded, Some(true), "in-flight B superseded");
        assert_eq!(c.await.unwrap().unwrap().superseded, Some(true), "queued C superseded, never lands");
        let a_out = a.await.unwrap().unwrap();
        assert!(a_out.showing && a_out.messages[0].text == "content of aaa", "final A shows its own content");
        assert_eq!(fake.st.lock().current.as_ref().unwrap().id, "aaa",
            "A->B->C->A final binding is A");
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
    async fn per_site_current_snapshot_and_hub_event_consumption() {
        // Issue #13 items 3+4: one site changing must not re-probe
        // (or wait for) an unrelated slow site, and the hub itself
        // consumes the page event — no SSE client is involved here.
        let (s, fast, slow, bus) = make_two_sites();
        // Cold slow site answers within the grace window, fills in background (#13 C).
        let t0 = Instant::now();
        let cur = s.current().await;
        assert!(t0.elapsed() < Duration::from_millis(250), "cold slow site must not block: {:?}", t0.elapsed());
        let mut cur = cur;
        for _ in 0..200 { if cur["muse@slow"].is_some() { break; }
            tokio::time::sleep(Duration::from_millis(5)).await; cur = s.current().await; }
        assert_eq!(cur["muse@fast"].as_ref().unwrap().id, "aaa");
        assert_eq!(cur["muse@slow"].as_ref().unwrap().id, "aaa");
        assert_eq!((fast.st.lock().current_calls, slow.st.lock().current_calls), (1, 1));
        // Both pages move; only fast is invalidated. SWR: the read
        // answers fast's last good value (aaa) immediately, refreshes
        // it in the background, and never waits for / re-probes slow.
        fast.st.lock().current = Some(task("bbb", "Beta"));
        slow.st.lock().current = Some(task("ccc", "Gamma"));
        s.invalidate_activity("muse@fast");
        let t0 = Instant::now();
        let cur = s.current().await;
        assert!(t0.elapsed() < Duration::from_millis(250),
            "unrelated slow node must not delay the read: {:?}", t0.elapsed());
        assert_eq!(cur["muse@fast"].as_ref().unwrap().id, "aaa",
            "invalidated site answers last good value immediately (SWR)");
        assert_eq!(cur["muse@slow"].as_ref().unwrap().id, "aaa", "other site keeps its snapshot");
        let mut seen = String::new();
        for _ in 0..200 {
            seen = s.current().await["muse@fast"].as_ref().map(|t| t.id.clone()).unwrap_or_default();
            if seen == "bbb" { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(seen, "bbb", "background refresh updated the invalidated site");
        assert_eq!((fast.st.lock().current_calls, slow.st.lock().current_calls), (2, 1),
            "only the changed site was re-probed");
        // Hub-side event consumption: a page event alone (no console,
        // no explicit invalidate call) refreshes that site's snapshot.
        fast.st.lock().current = Some(task("ccc", "Gamma"));
        bus.page_event("muse@fast", "navigated", Some("https://muse.ai/thread/ccc"));
        let mut seen = String::new();
        for _ in 0..200 {
            seen = s.current().await["muse@fast"].as_ref().map(|t| t.id.clone()).unwrap_or_default();
            if seen == "ccc" { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(seen, "ccc", "page event consumed by hub without any SSE client");
        assert_eq!(slow.st.lock().current_calls, 1, "slow site still never re-probed");
        // The navigated url reached the adapter (manual-nav cancel path).
        assert!(fast.st.lock().manual_navs.iter().any(|u| u == "https://muse.ai/thread/ccc"),
            "tab navigated url consumed by Sessions -> adapter");
        // Duplicate concurrent reads merge: many simultaneous polls
        // after invalidation share one background probe of the site.
        s.invalidate_activity("muse@fast");
        let before = fast.st.lock().current_calls;
        let polls: Vec<_> = (0..8).map(|_| { let s = s.clone(); tokio::spawn(async move { s.current().await }) }).collect();
        for p in polls { p.await.unwrap(); }
        for _ in 0..200 {
            if fast.st.lock().current_calls > before { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let probes = fast.st.lock().current_calls - before;
        assert!(probes <= 2, "concurrent polls must share the in-flight probe, got {probes} probes");
    }

    #[tokio::test]
    async fn swr_expired_current_answers_without_waiting_for_slow_site() {
        // Issue #13 items 1/2: both snapshots naturally expired, one
        // site slow (300 ms probe). current() must answer the last
        // good values at once (<150 ms), then background refreshes
        // update both.
        let (s, fast, slow, _bus) = make_two_sites();
        let mut cur = s.current().await; // cold: slow fills in background
        for _ in 0..200 { if cur["muse@slow"].is_some() { break; }
            tokio::time::sleep(Duration::from_millis(5)).await; cur = s.current().await; }
        assert_eq!(cur["muse@slow"].as_ref().unwrap().id, "aaa");
        fast.st.lock().current = Some(task("bbb", "Beta"));
        slow.st.lock().current = Some(task("ccc", "Gamma"));
        for site in ["muse@fast", "muse@slow"] {
            let mut cache = s.current_cache.lock();
            let snap = cache.get_mut(site).unwrap();
            snap.success_at -= Duration::from_secs(2); // natural expiry
            snap.stale = false;
        }
        let t0 = Instant::now();
        let cur = s.current().await;
        assert!(t0.elapsed() < Duration::from_millis(150),
            "expired read must not wait for the slow site: {:?}", t0.elapsed());
        assert_eq!(cur["muse@fast"].as_ref().unwrap().id, "aaa", "last good value answered");
        assert_eq!(cur["muse@slow"].as_ref().unwrap().id, "aaa", "slow site's last good value answered");
        let (meta, _) = s.snapshot_meta();
        assert!(meta["muse@slow"].0 && meta["muse@slow"].1.unwrap() >= 2000,
            "status meta marks slow snapshot stale with its age: {:?}", meta["muse@slow"]);
        let mut done = false;
        for _ in 0..300 {
            let cur = s.current().await;
            if cur["muse@fast"].as_ref().unwrap().id == "bbb"
                && cur["muse@slow"].as_ref().unwrap().id == "ccc" { done = true; break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(done, "background refreshes updated both sites");
        let (meta, _) = s.snapshot_meta();
        assert!(!meta["muse@fast"].0 && !meta["muse@slow"].0, "fresh after refresh");
    }

    #[tokio::test]
    async fn swr_failed_refresh_keeps_last_good_value_and_success_time() {
        // Success A -> page-event invalidate -> probe fails: still A,
        // stale, success time unchanged, retries throttled. Same for
        // natural expiry.
        let (s, fake, _bus) = make();
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa");
        let success0 = s.current_cache.lock()["muse@node"].success_at;
        fake.st.lock().offline = true;
        s.invalidate_activity("muse@node");
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa",
            "invalidated read answers last good value");
        for _ in 0..200 {
            if fake.st.lock().current_calls >= 2 { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa",
            "failed refresh keeps A");
        {
            let cache = s.current_cache.lock();
            assert_eq!(cache["muse@node"].success_at, success0,
                "failure must not move the success timestamp");
            assert!(cache["muse@node"].stale, "marked stale");
        }
        let calls = fake.st.lock().current_calls;
        for _ in 0..5 { s.current().await; }
        assert_eq!(fake.st.lock().current_calls, calls,
            "retry throttle/offline backoff: polls do not re-probe");
        // Natural expiry failure: same contract.
        s.offline_until.lock().remove("muse@node");
        s.retry_after.lock().clear();
        let backdated = {
            let mut cache = s.current_cache.lock();
            let snap = cache.get_mut("muse@node").unwrap();
            snap.success_at -= Duration::from_secs(2);
            snap.stale = false;
            snap.success_at
        };
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa");
        for _ in 0..200 {
            if fake.st.lock().current_calls > calls { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa",
            "natural-expiry failure keeps A");
        let cache = s.current_cache.lock();
        assert_eq!(cache["muse@node"].success_at, backdated,
            "natural-expiry failure keeps success time");
        assert!(cache["muse@node"].stale);
    }

    #[tokio::test]
    async fn swr_activities_expired_slow_site_and_failure() {
        let (s, fast, slow, _bus) = make_two_sites();
        fast.st.lock().activity_text = "fast-1".into();
        { let mut st = slow.st.lock(); st.activity_text = "slow-1".into(); st.activity_delay_ms = 300; }
        let mut acts = s.activities().await; // cold: slow fills in background
        for _ in 0..200 { if acts["muse@slow"].text == "slow-1" { break; }
            tokio::time::sleep(Duration::from_millis(5)).await; acts = s.activities().await; }
        assert_eq!(acts["muse@slow"].text, "slow-1");
        fast.st.lock().activity_text = "fast-2".into();
        slow.st.lock().activity_text = "slow-2".into();
        for site in ["muse@fast", "muse@slow"] {
            let mut cache = s.activity_cache.lock();
            let snap = cache.get_mut(site).unwrap();
            snap.success_at -= Duration::from_secs(2);
            snap.stale = false;
        }
        let t0 = Instant::now();
        let acts = s.activities().await;
        assert!(t0.elapsed() < Duration::from_millis(150),
            "expired activities must not wait for the slow site: {:?}", t0.elapsed());
        assert_eq!(acts["muse@slow"].text, "slow-1", "last good activity answered");
        let mut done = false;
        for _ in 0..300 {
            let acts = s.activities().await;
            if acts["muse@fast"].text == "fast-2" && acts["muse@slow"].text == "slow-2" { done = true; break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(done, "background activity refreshes updated both sites");
        // Failure keeps last good + success time.
        let success0 = s.activity_cache.lock()["muse@fast"].success_at;
        let calls0 = fast.st.lock().activity_calls;
        fast.st.lock().offline = true;
        s.invalidate_activity("muse@fast");
        assert_eq!(s.activities().await["muse@fast"].text, "fast-2");
        for _ in 0..200 {
            if fast.st.lock().activity_calls > calls0 { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(s.activities().await["muse@fast"].text, "fast-2", "failed refresh keeps activity");
        {
            let cache = s.activity_cache.lock();
            assert_eq!(cache["muse@fast"].success_at, success0);
            assert!(cache["muse@fast"].stale);
        }
        let (_, meta) = s.snapshot_meta();
        assert!(meta["muse@fast"].0, "activity meta stale for /api/status");
    }

    #[tokio::test]
    async fn ask_stale_or_unknown_activity_samples_never_complete() {
        // Issue #13 item 4: repeated stale (cached) samples and
        // activity-unknown samples update the partial but never
        // count as quiet; fresh+idle completes normally.
        for (label, flags) in [("stale", (false, true)), ("activity-unknown", (true, false))] {
            let (s, fake, _bus) = ask_make(400);
            let old = vec![msg("u1", "user", "q"), msg("a1", "assistant", "OLD")];
            let mut new = old.clone();
            new.push(msg("u2", "user", "q"));
            new.push(msg("a2", "assistant", "PARTIAL"));
            script(&fake, vec![(old, false), (new, false)]);
            fake.st.lock().sample_flags = vec![(true, true), flags].into_iter().collect();
            let out = s.ask(&r("aaa", "Alpha"), "q", vec![], None).await.unwrap();
            assert_eq!(out["outcome"], "timeout", "{label} samples must not complete: {out}");
            assert_eq!(out["text"], "PARTIAL", "{label} samples still update the partial: {out}");
        }
        // Fresh + known idle: normal completion.
        let (s, fake, _bus) = ask_make(2_000);
        let old = vec![msg("u1", "user", "q"), msg("a1", "assistant", "OLD")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "q"));
        new.push(msg("a2", "assistant", "DONE"));
        script(&fake, vec![(old, false), (new.clone(), true), (new.clone(), false), (new, false)]);
        let out = s.ask(&r("aaa", "Alpha"), "q", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "done", "{out}");
        assert_eq!(out["text"], "DONE");
    }

    #[tokio::test]
    async fn muse_create_disabled_errors_without_sending() {
        let (s, fake, _bus) = make();
        fake.st.lock().caps_override = Some(Caps { del: true, ..Caps::default() });
        let err = s.create("muse@node", "new chat please").await.unwrap_err().to_string();
        assert!(err.contains("已关闭") && err.contains("Main"), "{err}");
        assert!(fake.st.lock().sent.is_empty());
    }
    #[tokio::test]
    async fn ask_caller_timeout_ms_is_honored() {
        // #13 B: tracker default is long; caller 200 ms must win.
        let (s, fake, _bus) = ask_make(60_000);
        let old = vec![msg("u1", "user", "q"), msg("a1", "assistant", "OLD")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "q"));
        script(&fake, vec![(old, false), (new, true)]);
        let t0 = Instant::now();
        let out = s.ask(&r("aaa", "Alpha"), "q", vec![], Some(200)).await.unwrap();
        assert_eq!(out["outcome"], "timeout", "{out}");
        assert!(t0.elapsed() < Duration::from_secs(2), "caller timeout ignored: {:?}", t0.elapsed());
    }

    #[tokio::test]
    async fn pre_event_probe_failure_does_not_rearm_offline_backoff() {
        // #13 D: page event clears backoff; a probe that started
        // before the event then fails not_connected — backoff and
        // retry throttle must stay cleared.
        let (s, _fake, _bus) = make();
        s.current().await;
        let gen_before = s.gen_of("muse@node");
        s.offline_until.lock().insert("muse@node".into(), Instant::now() + Duration::from_secs(60));
        s.invalidate_activity("muse@node"); // event: clears backoff/throttle, bumps gen
        assert!(!s.offline("muse@node"));
        let err = anyhow!("not_connected: extension offline");
        s.note_probe_failure("current", "muse@node", Some(&err), gen_before);
        assert!(!s.offline("muse@node"), "pre-event failure re-armed offline backoff");
        assert!(!s.throttled("current", "muse@node"), "pre-event failure re-armed retry throttle");
        // A current-generation failure still arms both.
        s.note_probe_failure("current", "muse@node", Some(&err), s.gen_of("muse@node"));
        assert!(s.offline("muse@node") && s.throttled("current", "muse@node"));
    }

    #[tokio::test]
    async fn event_storm_probe_results_still_advance_snapshot() {
        // #13 H: events every 50 ms, probe 300 ms — snapshot value
        // must advance (stored stale) instead of every result being
        // discarded, and probes must not run back-to-back unbounded.
        let (s, fake, _bus) = make();
        s.current().await;
        fake.st.lock().current = Some(task("bbb", "Beta"));
        fake.st.lock().current_delay_ms = 300;
        let calls0 = fake.st.lock().current_calls;
        s.invalidate_activity("muse@node");
        let s2 = s.clone();
        let storm = tokio::spawn(async move {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                s2.invalidate_activity("muse@node");
            }
        });
        let mut seen = String::new();
        for _ in 0..300 {
            seen = s.current().await["muse@node"].as_ref().map(|t| t.id.clone()).unwrap_or_default();
            if seen == "bbb" { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        storm.await.unwrap();
        assert_eq!(seen, "bbb", "snapshot never advanced under event storm");
        let probes = fake.st.lock().current_calls - calls0;
        assert!(probes <= 6, "event storm caused {probes} probes");
    }

    #[tokio::test]
    async fn ask_send_follow_rule_and_older_never_drags_page() {
        // PR #14: tracks_non_current (hark) ask binds by id and does
        // NOT move the page; muse-like (tracks=false) send follows;
        // older never follows on either.
        let (s, fake, _bus) = ask_make(2_000);
        fake.st.lock().tracks_non_current = true;
        let old = vec![msg("u1", "user", "q"), msg("a1", "assistant", "OLD")];
        let mut new = old.clone();
        new.push(msg("u2", "user", "q"));
        new.push(msg("a2", "assistant", "DONE"));
        script(&fake, vec![(old, false), (new.clone(), true), (new.clone(), false), (new, false)]);
        let out = s.ask(&r("bbb", "Beta"), "q", vec![], None).await.unwrap();
        assert_eq!(out["outcome"], "done", "{out}");
        {
            let st = fake.st.lock();
            assert_eq!(st.follow_log, vec![false], "hark ask must not follow");
            assert_eq!(st.current.as_ref().unwrap().id, "aaa", "page stayed on Alpha");
            assert_eq!(st.bound.as_ref().unwrap().id, "bbb");
            assert_eq!(st.sent, vec![("bbb".to_string(), "q".to_string())]);
        }
        // Muse-like: send follows the page.
        fake.st.lock().tracks_non_current = false;
        fake.st.lock().follow_log.clear();
        s.send(&r("ccc", "Gamma"), "hi gamma", vec![]).await.unwrap();
        {
            let st = fake.st.lock();
            assert_eq!(st.follow_log, vec![true], "muse send follows");
            assert_eq!(st.current.as_ref().unwrap().id, "ccc", "page moved to Gamma");
        }
        // Older: id-addressed, never follows even muse-like.
        fake.st.lock().follow_log.clear();
        { let mut st = fake.st.lock();
          st.transcript = vec![msg("m2", "user", "two")];
          st.transcript_has_more = true;
          st.older_msgs = vec![msg("m1", "user", "one")];
          st.older_has_more = false; }
        let out = s.older(&r("aaa", "Alpha")).await.unwrap();
        assert_eq!(out["messages"].as_array().unwrap().len(), 2);
        let st = fake.st.lock();
        assert_eq!(st.follow_log, vec![false], "older must not follow");
        assert_eq!(st.current.as_ref().unwrap().id, "ccc", "page stayed on Gamma");
        assert_eq!(st.bound.as_ref().unwrap().id, "aaa");
    }

    fn make_n_sites(n: usize, slow_idx: Option<usize>, slow_ms: u64)
        -> (Arc<Sessions>, Vec<Arc<Fake>>) {
        let mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>> = HashMap::new();
        let mut fakes = Vec::new();
        for i in 0..n {
            let site = format!("muse@n{i}");
            let fake = Arc::new(Fake { site: site.clone(), st: Mutex::new(FakeState {
                tasks: vec![task("aaa", "Alpha"), task("bbb", "Beta")],
                current: Some(task("aaa", "Alpha")),
                activity_text: format!("act-{i}"),
                current_delay_ms: if slow_idx == Some(i) { slow_ms } else { 0 },
                activity_delay_ms: if slow_idx == Some(i) { slow_ms } else { 0 },
                ..Default::default() }) });
            adapters.insert(site, fake.clone() as Arc<dyn SiteAdapter>);
            fakes.push(fake);
        }
        let hub = Hub::new(adapters, TrackerOptions::default(), Arc::new(Bus::default()));
        (Sessions::with_prevent_sleep(hub, false), fakes)
    }
    fn probe_counts(fakes: &[Arc<Fake>]) -> Vec<(usize, usize)> {
        fakes.iter().map(|f| { let st = f.st.lock(); (st.current_calls, st.activity_calls) }).collect()
    }

    #[tokio::test]
    async fn snapshot_scale_1_5_10_nodes_warm_reads_and_single_invalidate() {
        // PR #14 snapshot scale: at 1/5/10 nodes a warm status read
        // probes NOTHING, and invalidating one site re-probes only
        // that site (zero extra probes elsewhere).
        for n in [1usize, 5, 10] {
            let (s, fakes) = make_n_sites(n, None, 0);
            // Cold fill (background for any slow-ish first probe).
            for _ in 0..200 {
                let cur = s.current().await;
                let acts = s.activities().await;
                if cur.values().all(|v| v.is_some()) && acts.values().all(|a| !a.text.is_empty()) { break; }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let warm = probe_counts(&fakes);
            let t0 = Instant::now();
            let cur = s.current().await;
            let acts = s.activities().await;
            assert!(t0.elapsed() < Duration::from_millis(150), "n={n} warm read slow: {:?}", t0.elapsed());
            assert_eq!(cur.len(), n); assert_eq!(acts.len(), n);
            assert_eq!(probe_counts(&fakes), warm, "n={n} warm read must probe nothing");
            // Invalidate site 0 only: exactly it re-probes (current).
            fakes[0].st.lock().current = Some(task("bbb", "Beta"));
            s.invalidate_activity("muse@n0");
            let mut seen = String::new();
            for _ in 0..200 {
                seen = s.current().await["muse@n0"].as_ref().map(|t| t.id.clone()).unwrap_or_default();
                if seen == "bbb" { break; }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(seen, "bbb", "n={n} invalidated site refreshed");
            let after = probe_counts(&fakes);
            for i in 1..n {
                assert_eq!(after[i].0, warm[i].0, "n={n} unrelated site {i} re-probed");
            }
            assert!(after[0].0 > warm[0].0, "n={n} invalidated site was re-probed");
        }
    }

    #[tokio::test]
    async fn snapshot_scale_10_nodes_one_slow_expired_read_not_blocked() {
        // 10 nodes, one 500 ms probe: expired snapshots answer the
        // last good values at once (<150 ms), background refresh
        // then updates every site exactly through its own probe.
        let (s, fakes) = make_n_sites(10, Some(9), 500);
        for _ in 0..400 {
            let cur = s.current().await;
            if cur.values().all(|v| v.is_some()) { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(s.current().await.values().all(|v| v.is_some()), "cold fill completed");
        for f in &fakes { f.st.lock().current = Some(task("bbb", "Beta")); }
        for i in 0..10 {
            let site = format!("muse@n{i}");
            let mut cache = s.current_cache.lock();
            let snap = cache.get_mut(&site).unwrap();
            snap.success_at -= Duration::from_secs(2);
            snap.stale = false;
        }
        let before = probe_counts(&fakes);
        let t0 = Instant::now();
        let cur = s.current().await;
        assert!(t0.elapsed() < Duration::from_millis(150),
            "expired 10-node read waited on the slow node: {:?}", t0.elapsed());
        assert!(cur.values().all(|v| v.as_ref().is_some_and(|t| t.id == "aaa")),
            "last good values answered for every node");
        let mut done = false;
        for _ in 0..400 {
            if s.current().await.values().all(|v| v.as_ref().is_some_and(|t| t.id == "bbb")) { done = true; break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(done, "background refresh updated all 10 nodes");
        let after = probe_counts(&fakes);
        for i in 0..10 {
            assert_eq!(after[i].0, before[i].0 + 1,
                "node {i}: exactly one background refresh probe");
        }
    }

    #[tokio::test]
    async fn node_back_online_lifts_offline_backoff_and_resumes_probing() {
        // PR #14: re-register clears the 60 s offline backoff +
        // retry throttle for that browser's sites immediately.
        let (s, fake, _bus) = make();
        assert_eq!(s.current().await["muse@node"].as_ref().unwrap().id, "aaa");
        fake.st.lock().offline = true;
        s.invalidate_activity("muse@node");
        s.current().await; // triggers the background probe that fails
        for _ in 0..200 {
            if fake.st.lock().current_calls >= 2 { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(s.offline("muse@node"), "offline backoff armed");
        let calls = fake.st.lock().current_calls;
        s.current().await;
        assert_eq!(fake.st.lock().current_calls, calls, "backoff suppresses probes");
        // Node reconnects: backoff lifts, probing resumes at once.
        fake.st.lock().offline = false;
        fake.st.lock().current = Some(task("bbb", "Beta"));
        s.node_back_online(["muse@node".to_string()]);
        assert!(!s.offline("muse@node"), "backoff lifted on re-register");
        assert!(!s.throttled("current", "muse@node") && !s.throttled("activity", "muse@node"));
        let mut seen = String::new();
        for _ in 0..200 {
            seen = s.current().await["muse@node"].as_ref().map(|t| t.id.clone()).unwrap_or_default();
            if seen == "bbb" { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(seen, "bbb", "probing resumed without waiting out backoff");
    }

    #[tokio::test]
    async fn debugger_recovery_propagates_to_snapshot_and_task_list() {
        // April 2026-12-25 22:04, v0.3.136: debugger_recovery
        // recovered (lifecycle/focus/probe ok, 504 ms) and the page's
        // own sessions.list worked, but hub still showed no available
        // muse node — snapshot throttle/backoff + failed task list
        // outlived the adapter breaker. Recovery must clear throttle
        // and fresh-probe/list at once; still-failing hub eval must
        // not fake availability.
        let (s, fake, bus) = make();
        fake.st.lock().eval_down = true;
        // Eval timeouts: activity probe fails (throttle armed),
        // task list errors (console unavailable tier).
        let _ = s.activities().await;
        for _ in 0..200 {
            if s.throttled("activity", "muse@node") { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(s.throttled("activity", "muse@node"), "probe failure throttled");
        let entry = s.task_list("muse@node", true).await;
        assert!(entry.error.is_some(), "failed list carries error: {:?}", entry.error);
        // Page recovers; hub eval/list work again.
        fake.st.lock().eval_down = false;
        fake.st.lock().activity_text = "working".into();
        bus.page_event("muse@node", "recovered", None);
        // Fresh activity snapshot + task cache without waiting out
        // throttle/backoff or any manual refresh.
        let mut fresh = false;
        for _ in 0..400 {
            let (acts, meta) = s.activities_with_meta().await;
            let cached = s.cached_lists();
            if acts["muse@node"].known && acts["muse@node"].busy
                && !meta["muse@node"].0
                && cached["muse@node"].error.is_none()
                && cached["muse@node"].stale == Some(false)
                && cached["muse@node"].tasks.len() == 3 {
                fresh = true; break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(fresh, "recovery propagated to fresh snapshot + task list");
        assert!(!s.throttled("activity", "muse@node"));

        // Recovery reported but hub eval/list STILL failing: no fake
        // availability — task entry keeps its error, activity stays
        // stale/unknown after the fresh probe fails again.
        let (s2, fake2, bus2) = make();
        fake2.st.lock().eval_down = true;
        bus2.page_event("muse@node", "recovered", None);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let entry2 = s2.task_list("muse@node", true).await;
        assert!(entry2.error.is_some(), "still-failing list keeps error");
        let (_acts2, meta2) = s2.activities_with_meta().await;
        assert!(meta2["muse@node"].0, "activity snapshot stays stale when probe still fails");
        assert!(s2.cached_lists()["muse@node"].tasks.is_empty(),
            "no tasks faked from a failed list");
    }

    #[tokio::test]
    async fn reconnect_fresh_probes_immediately_and_breaker_stale_adds_no_throttle() {
        // April 2026-12-25: SW start 14:00:19 -> debugger attach
        // 14:03:27 (3m07s; recovery itself 504 ms). Delay was hub
        // not probing muse promptly + snapshot/breaker double
        // backoff between the 3 timeouts. Reconnect must fresh-
        // probe/list without waiting for a status/task timer, and a
        // circuit-breaker stale answer must not arm snapshot
        // throttle on top of the breaker.
        let (s, fake, _bus) = make();
        s.node_back_online(["muse@node".to_string()]);
        let mut probed = false;
        for _ in 0..200 {
            let st = fake.st.lock();
            if st.activity_calls >= 1 && st.current_calls >= 1
                && s.cached_lists()["muse@node"].tasks.len() == 3 {
                probed = true; break;
            }
            drop(st);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(probed, "reconnect fresh-probed activity/current/list with no poll");
        // Breaker stale: no snapshot throttle armed.
        fake.st.lock().activity_error =
            Some("muse activity stale (eval circuit breaker open)".into());
        s.invalidate_activity("muse@node");
        let _ = s.activities().await;
        for _ in 0..200 {
            if fake.st.lock().activity_calls >= 2 { break; }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!s.throttled("activity", "muse@node"),
            "breaker stale must not double-backoff behind snapshot throttle");
    }

    #[tokio::test]
    async fn hot_reload_keeps_adapter_instance_for_unchanged_site() {
        // #13 I: config save rebuilds adapters; unchanged site
        // (same tab/browser) must keep its instance so bound task
        // and pending NavSync survive.
        let (s, fake, _bus) = make();
        let before = s.hub.adapter("muse@node").unwrap();
        let fresh = Arc::new(Fake { site: "muse@node".into(), st: Mutex::new(FakeState::default()) });
        let mut adapters: HashMap<SiteId, Arc<dyn SiteAdapter>> = HashMap::new();
        adapters.insert("muse@node".into(), fresh as Arc<dyn SiteAdapter>);
        s.hub.replace_adapters(adapters);
        let after = s.hub.adapter("muse@node").unwrap();
        assert!(Arc::ptr_eq(&before, &after), "unchanged site lost its adapter instance");
        assert!(Arc::ptr_eq(&(fake.clone() as Arc<dyn SiteAdapter>), &after));
    }
}
