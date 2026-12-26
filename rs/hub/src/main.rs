//! agent-bridge (Rust). One executable, two roles:
//!   agent-bridge.exe           supervisor: keeps the hub alive from logon (single instance on 127.0.0.1:3221)
//!   agent-bridge.exe --hub     the hub: same config.yaml, page/ scripts and web console as the Node hub
//! The supervisor spawns `--hub` as a child (or AGENT_BRIDGE_HUB_CMD for a foreign hub) and watches /api/health.
#![windows_subsystem = "windows"]
mod adapter;
mod browse;
mod config;
mod ext;
mod hark;
mod heal;
mod hub;
mod mcp;
mod muse;
mod pages;
mod session;
mod supervisor;
mod tray;
mod types;
mod update;
mod util;
mod web;

use adapter::{AdapterContext, SiteAdapter};
use anyhow::Result;
use parking_lot::Mutex;
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

fn main() -> Result<()> {
    // Role by argument: `--hub` is the hub (also what the supervisor spawns); anything else is the supervisor.
    // The update helper: runs from <exe>.new.exe (the file that is NOT being moved), waits for the supervisor
    // <pid> to exit, swaps the binaries, syncs assets, starts the new supervisor. See supervisor::apply_update_helper.
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Some(i) = args.iter().position(|a| a == "--apply-update") {
        let pid = args.get(i + 1).and_then(|p| p.parse::<u32>().ok()).unwrap_or(0);
        supervisor::apply_update_helper(pid);
        return Ok(());
    }
    // One instance per machine. The supervisor holds 127.0.0.1:3221; a hub started by hand while a supervisor
    // runs would fight it for :3220, so refuse unless the supervisor spawned us (AGENT_BRIDGE_SUPERVISED).
    if std::env::args().skip(1).any(|a| a == "--hub") && std::env::var_os("AGENT_BRIDGE_SUPERVISED").is_none() {
        if std::net::TcpStream::connect_timeout(&"127.0.0.1:3221".parse().unwrap(), std::time::Duration::from_millis(300)).is_ok() {
            eprintln!("agent-bridge is already running (supervisor on :3221); this hub was not started by it — exiting.\n  Use the tray icon, or stop the running instance first.");
            std::process::exit(2);
        }
    }
    if std::env::args().skip(1).any(|a| a == "--hub") {
        let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
        return rt.block_on(async { run().await });
    }
    supervisor::run_supervisor();
    Ok(())
}

fn log_fn() -> Arc<dyn Fn(String) + Send + Sync> {
    let lock: Arc<Mutex<()>> = Arc::default();
    Arc::new(move |m: String| {
        let _g = lock.lock();
        eprintln!("{} {}", chrono::Local::now().format("%H:%M:%S"), m);
    })
}

/// Build one adapter per config `tabs` entry. Called at startup and again
/// on every site-set change (pairing/revoke/rename/config save) so sites
/// hot-reload without a hub restart.
fn build_adapters(cfg: &config::Config, browse: &Arc<browse::Browse>, pages: &Arc<pages::Pages>, log: &Arc<dyn Fn(String) + Send + Sync>, bus: &Arc<hub::Bus>) -> (HashMap<String, Arc<dyn SiteAdapter>>, Vec<(String, String, Option<String>)>) {
let mut adapters: HashMap<String, Arc<dyn SiteAdapter>> = HashMap::new();
let mut sites_out = Vec::new();
// The relay keys its tab registry by tab id ALONE and only accepts slug ids: `tabs new {id: muse, browser:
// edge-dell}` returns whatever tab owns `muse` in ANY browser (existed: true) and never creates one in Edge.
// That is how the Edge sites ended up "relay error": an unscoped ensure_tab had created `muse` in Helium (the
// relay's default browser) and Edge could never claim the id. Relay ids are therefore the slug of the site key
// (unique by construction) and every call carries the browser from config (`defaultBrowser` / site suffix).
let tab_ids = config::unique_site_slugs(cfg.tabs.keys().map(String::as_str));
let paired_nodes: std::collections::HashSet<String> = cfg.extension.as_ref().map(|e| e.tokens.iter().filter_map(|t| t.browser.clone()).collect()).unwrap_or_default();
for (site, tab) in tab_ids {
    // Extension mode: sites exist only for paired nodes (extension
    // initiated + hub confirmed). Config-only browsers are not nodes.
    if cfg.driver_is_extension() {
        match cfg.browser_id_for(&site) {
            Some(b) if paired_nodes.contains(&b) => {}
            _ => continue,
        }
    }
    let family = types::family_of(&site);
    if !config::valid_family(family) {
        (log)(format!("site {site}: family {family} 不是 muse/hark，已跳过（检查 config.yaml tabs 键）"));
        continue;
    }
    if let Some(b) = cfg.browser_id_for(&site) {
        if !config::valid_browser_id(&b) {
            (log)(format!("site {site}: 浏览器名 {b} 不合法（只能 [a-z0-9._-] 且 ≤64），已跳过"));
            continue;
        }
    }
    // Browser id for the relay: a config suffix `helium-this-computer` means "browser helium on this machine";
    // the relay names browsers `<name>-<COMPUTERNAME lowercase>` (helium-dell). Sites without a suffix use the
    // relay's default browser EXPLICITLY (resolved on first call), so that every tab call is scoped.
    let browser = cfg.browser_id_for(&site);
    browse.register_browser(&tab, browser.clone());
    browse.register_family(&tab, family);
    let ctx = AdapterContext { bus: Some(bus.clone()), browse: browse.clone(), pages: pages.clone(), group: cfg.group().to_string(), browser: browser.clone(), site: site.clone(), tab_id: tab.clone(), log: log.clone() };
    let a: Arc<dyn SiteAdapter> = match family { "hark" => hark::HarkAdapter::new(ctx), _ => muse::MuseAdapter::new(ctx) };
    adapters.insert(site.clone(), a);
    (log)(format!("site {site}: tab {tab}{}", browser.as_ref().map(|b| format!(" in browser {b}")).unwrap_or_default()));
    sites_out.push((site.clone(), tab.clone(), browser));
}
    (adapters, sites_out)
}

async fn run() -> Result<()> {
    let root = std::env::var("AGENT_BRIDGE_ROOT").map(PathBuf::from).unwrap_or_else(|_| find_root());
    let cfg_path = root.join("config.yaml");
    let mut cfg = config::Config::load(&cfg_path)?;
    let log = log_fn();
    let started_at = std::time::Instant::now();

    // Pages: in-page scripts from <root>/page (shared with the Node hub), reloaded when a file changes.
    let pages = pages::Pages::load(root.join("page"))?;
    pages.watch({ let l = log.clone(); move |m| l(m) });

    // Relay client.
    let relay = cfg.relay.clone().unwrap_or_else(|| "http://127.0.0.1:19988".into());
    let token = cfg.relay_token.clone().or_else(|| std::fs::read_to_string(dirs_home().join(".local").join("share").join("browse").join("relay-token")).ok().map(|s| s.trim().to_string())).unwrap_or_default();
    // Event bus first: the relay client reports every call to it (the console's 调用记录 pane).
    let bus = Arc::new(hub::Bus::default());
    let bus_t = bus.clone();
    // (tool, tab slug, ms, ok, err): the tab slug names the site an eval ran on (hark-edge-dell, ...).
    let trace: Arc<dyn Fn(&str, &str, u64, bool, Option<&str>) + Send + Sync> = Arc::new(move |tool: &str, tab: &str, ms: u64, ok: bool, err: Option<&str>| {
        let mut e = serde_json::json!({ "ts": hub::Bus::now(), "tool": tool, "ms": ms, "ok": ok, "error": err });
        if !tab.is_empty() { e["tab"] = Value::String(tab.to_string()); }
        bus_t.trace(e);
    });
    // Page driver: Browse relay + extension in the daily browser. The CDP driver (hub speaking CDP to a
    // dedicated Edge profile over --remote-debugging-port) was removed in v0.3.65: an unauthenticated
    // loopback control port on a profile that Windows' Microsoft account signs into automatically did not
    // meet the bar. A dedicated extension speaking WebSocket to the hub is the planned replacement.
    let browse = browse::Browse::with_trace(relay, token, cfg.browse_cli.clone(), true, log.clone(), Some(trace));
    // Dedicated-extension driver (issue #4): tokens + connection registry live for the whole process (the
    // console manages tokens, /api/ext registers browsers); with `driver: extension` every page call is routed
    // there instead of the relay, and the adapters do not change.
    let ext = ext::ExtRegistry::new(log.clone(), Some(bus.clone()));
    *ext.extension_dir.lock() = Some(root.join("extension")); // auto-reload a stale connected extension after a hub self-update
    // Pairing links must carry the port actually listened on (AGENT_BRIDGE_PORT overrides config).
    let listen_port = std::env::var("AGENT_BRIDGE_PORT").ok().and_then(|p| p.parse().ok()).or_else(|| cfg.web.as_ref().and_then(|w| w.port)).unwrap_or(3220);
    let listen_port = Arc::new(parking_lot::Mutex::new(listen_port));
    // Node model migration: no default/ghost nodes (see ext::migrate_ghost_sites).
    if ext.migrate_ghost_sites(&cfg, &cfg_path) {
        if let Ok(reloaded) = config::Config::load(&cfg_path) { cfg = reloaded; }
    }
    ext.init(&cfg, cfg_path.clone(), *listen_port.lock(), if cfg.driver_is_extension() { "extension" } else { "browse" });
    if cfg.driver_is_extension() {
        browse.set_ext(Some(ext.clone()));
        (log)(format!("driver: extension（/api/ext，期望 Origin chrome-extension://{}）", ext::EXPECTED_EXT_ID));
    }
    let browse = Arc::new(browse);
    {
        // Prunes deferred while a browser was offline补跑 when it registers.
        let b = browse.clone();
        *ext.on_register.lock() = Some(Arc::new(move |browser: String| {
            let b = b.clone();
            tokio::spawn(async move { b.run_deferred_prunes(&browser).await; });
        }));
    }

    // Adapters: one per `tabs` entry in config.yaml (hark, muse, site@browser …).
    // Adapter diagnostics go to the hub log AND the console's log pane (they used to be file-only, which made a
    // failure on a peer machine impossible to read from here).
    let bus_for_log = bus.clone();
    let log = { let base = log_fn(); Arc::new(move |m: String| { base(m.clone()); bus_for_log.log("debug", m); }) as Arc<dyn Fn(String) + Send + Sync> };
    // Dead config sections (channels/notify/browsers/defaultTask/web.enabled) parse but do nothing; say so
    // once at startup instead of letting an old config.yaml look configured. See config::dead_key_warnings.
    for w in &cfg.dead_config_warnings { log(w.clone()); }
    let (adapters, sites_out) = build_adapters(&cfg, &browse, &pages, &log, &bus);
    let tracker = { let t = cfg.tracker(); types::TrackerOptions { poll_ms: t.poll_ms, quiet_polls: t.quiet_polls, timeout_ms: t.timeout_ms } };
    let hub = hub::Hub::new(adapters, tracker, bus.clone());
    // Hot site reload: pairing/revoke/rename/config-save rebuild adapters
    // from config.yaml and swap them in; driver switches browse<->extension
    // live too. No hub restart for site add/remove.
    let sites_shared: Arc<Mutex<Vec<(String, String, Option<String>)>>> = Arc::new(Mutex::new(sites_out.clone()));
    let reload_sites: Arc<dyn Fn() + Send + Sync> = {
        let (hub, browse, pages, log, cfg_path, ext, sites_shared, bus) = (hub.clone(), browse.clone(), pages.clone(), log.clone(), cfg_path.clone(), ext.clone(), sites_shared.clone(), bus.clone());
        Arc::new(move || {
            let Ok(cfg) = config::Config::load(&cfg_path) else { log("site reload: config.yaml 读取失败，保留旧站点".into()); return };
            browse.set_ext(if cfg.driver_is_extension() { Some(ext.clone()) } else { None });
            let (adapters, sites_out) = build_adapters(&cfg, &browse, &pages, &log, &bus);
            let names: Vec<String> = { let mut v: Vec<_> = adapters.keys().cloned().collect(); v.sort(); v };
            hub.replace_adapters(adapters);
            *sites_shared.lock() = sites_out;
            log(format!("sites hot-reloaded: {}", if names.is_empty() { "(none)".into() } else { names.join(", ") }));
        })
    };
    *ext.on_sites_changed.lock() = Some(reload_sites.clone());
    // One tab per (browser, site) from the start: close the leftovers of earlier runs (old ids after a config
    // change, a browser restart, a 0x0 reopen) before the first request. The adapters' own prune (first
    // ensure_ready) stays as the per-site fallback.
    {
        let keep: Vec<(String, Option<String>, &str)> = sites_out.iter().map(|(s, t, b)| (t.clone(), b.clone(), if types::family_of(s) == "hark" { "hark.com" } else { "muse.ai" })).collect();
        let (b, g, l) = (browse.clone(), cfg.group().to_string(), log.clone());
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            for (tab, browser, host) in keep { match b.prune_duplicates(&tab, browser.as_deref(), host, &g).await { Ok(n) if n > 0 => l(format!("closed {n} duplicate tab(s) for {tab} in {}", browser.as_deref().unwrap_or("the browser"))), Err(e) => l(format!("prune {tab}: {e}")), _ => {} } }
        });
    }
    let updater = update::Updater::new();
    if updater.token.lock().is_empty() { if let Some(t) = cfg.web.as_ref().and_then(|w| w.release_token.as_ref()) { *updater.token.lock() = t.clone(); } }
    (log)(format!("agent-bridge {} (latest release: github.com/{}/releases)", update::CURRENT, update::REPO));
    {
        // Check for a newer release at startup (after 30 s, so the console is up first) and every 6 h.
        let u = updater.clone();
        let l = log.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            loop {
                match u.check().await {
                    Ok(Some((tag, _))) if update::newer(&tag, update::CURRENT) => l(format!("update available: {tag} (running {})", update::CURRENT)),
                    Ok(_) => {}
                    Err(e) => l(format!("update check failed: {e}")),
                }
                tokio::time::sleep(std::time::Duration::from_secs(6 * 3600)).await;
            }
        });
    }
    let sessions = session::Sessions::with_prevent_sleep(hub.clone(), cfg.prevent_sleep.unwrap_or(true));
    {
        // Re-register (PR #14): deferred prunes补跑 AND the node's
        // sites leave offline backoff at once — a reconnected node
        // must not sit out the 60 s probe backoff. Replaces the
        // prune-only hook set before `sessions` existed.
        let (b, s, e) = (browse.clone(), sessions.clone(), ext.clone());
        *ext.on_register.lock() = Some(Arc::new(move |browser: String| {
            let b = b.clone();
            let browser2 = browser.clone();
            tokio::spawn(async move { b.run_deferred_prunes(&browser2).await; });
            let sites = e.sites().into_iter().filter(|sb| sb.browser == browser).map(|sb| sb.site);
            s.node_back_online(sites);
        }));
        let (s, e) = (sessions.clone(), ext.clone());
        *ext.on_claim.lock() = Some(Arc::new(move |browser: String, family: String| {
            for sb in e.sites().into_iter()
                .filter(|sb| sb.browser == browser && sb.site.starts_with(&format!("{family}@"))) {
                s.site_claimed(&sb.site);
            }
        }));
    }
    // Page heartbeat: every heartbeatSeconds (default 15, 0 = off) a
    // LOW-priority health eval per managed tab: muse checks the
    // gateway runtime snapshot (not just readyState/composer/url),
    // hark one lightweight status call. Skipped after a recent real
    // call or while the site lock is busy (busy = awake). First
    // failure immediately marks snapshots stale via heartbeat_failed
    // and runtime-not-found enters the reload/debugger ladder inside
    // the muse adapter at once; retry backs off 5 s -> interval, and
    // the third consecutive failure escalates to recover(). Sites run
    // concurrently (one hung node must not delay other nodes'
    // heartbeats); per-site in-flight guard prevents stacking.
    {
        let seconds = cfg.heartbeat_seconds();
        if seconds > 0 {
            let hub = hub.clone(); let browse = browse.clone(); let log = log.clone();
            tokio::spawn(async move {
                use std::collections::HashSet;
                use std::time::{Duration, Instant};
                // site -> (consecutive failures, next due)
                let state: Arc<Mutex<HashMap<String, (u32, Instant)>>> = Arc::default();
                let inflight: Arc<Mutex<HashSet<String>>> = Arc::default();
                loop {
                    tokio::time::sleep(Duration::from_secs(seconds.min(5).max(1))).await;
                    for site in hub.sites() {
                        let now = Instant::now();
                        {
                            let st = state.lock();
                            if let Some((_, due)) = st.get(&site) { if now < *due { continue; } }
                        }
                        if !inflight.lock().insert(site.clone()) { continue; }
                        let (hub, browse, log) = (hub.clone(), browse.clone(), log.clone());
                        let (state, inflight) = (state.clone(), inflight.clone());
                        tokio::spawn(async move {
                            let _guard = scopeguard_remove(inflight.clone(), site.clone());
                            let now = Instant::now();
                            let fails = state.lock().get(&site).map(|(f, _)| *f).unwrap_or(0);
                            let Ok(adapter) = hub.adapter(&site) else { return };
                            let tab = adapter.tab_id().to_string();
                            // Offline extension browser: don't burn a wait
                            // every cycle — recheck in 60 s.
                            if !browse.tab_browser_connected(&tab) {
                                state.lock().insert(site, (0, now + Duration::from_secs(60)));
                                return;
                            }
                            // Recently used for real work: page is awake.
                            if let Some(last) = browse.last_call(&tab) {
                                if last.elapsed() < Duration::from_secs(seconds) {
                                    state.lock().insert(site, (0, last + Duration::from_secs(seconds)));
                                    return;
                                }
                            }
                            // max_wait 1 ms: never queue behind a send; a
                            // busy site is awake by definition.
                            let pinged = hub.with_site(&site, |a| async move { a.heartbeat().await }, Some(1)).await;
                            match pinged {
                                Ok(v) => {
                                    let url = v["url"].as_str().unwrap_or("").to_ascii_lowercase();
                                    let composer = v["hasComposer"].as_bool().unwrap_or(true);
                                    let loginish = ["login", "signin", "sign-in", "oauth", "/auth", "accounts."].iter().any(|k| url.contains(k));
                                    hub.set_auth_required(&site, !composer && loginish);
                                    hub.note_ping(&site);
                                    state.lock().insert(site, (0, now + Duration::from_secs(seconds)));
                                }
                                Err(e) if e.to_string().contains("正忙") => {
                                    state.lock().insert(site, (fails, now + Duration::from_secs(seconds)));
                                }
                                Err(e) => {
                                    let fails = fails + 1;
                                    let msg = e.to_string();
                                    if ["401", "403", "login", "unauthorized"].iter().any(|k| msg.to_ascii_lowercase().contains(k)) {
                                        hub.set_auth_required(&site, true);
                                    }
                                    log(format!("op=heartbeat site={site} result=failed fails={fails} err=\"{}\"",
                                        msg.chars().take(200).collect::<String>()));
                                    // Status propagation on FIRST failure:
                                    // snapshots go stale now; console
                                    // re-reads status via SSE.
                                    hub.bus.page_event(&site, "heartbeat_failed", None);
                                    if fails >= 3 {
                                        log(format!("op=heartbeat site={site} result=recover fails={fails}"));
                                        let _ = hub.with_site(&site, |a| async move { a.recover().await }, Some(1_000)).await;
                                        state.lock().insert(site, (0, now + Duration::from_secs(seconds)));
                                    } else {
                                        // Confirm quickly (5 s), then the
                                        // normal interval: bounded backoff,
                                        // never 3x60 s of silence.
                                        let backoff = if fails == 1 { seconds.min(5) } else { seconds };
                                        state.lock().insert(site, (fails, now + Duration::from_secs(backoff.max(1))));
                                    }
                                }
                            }
                        });
                    }
                }
            });
        } else {
            // heartbeatMinutes recover: LAST-RESORT only, when the page
            // heartbeat is disabled. With the 15 s heartbeat on it is
            // duplicate disturbance (extra recover evals/reopens), so
            // it does not run. Relay keepalive is covered by the page
            // heartbeat's own relay calls.
            let hub = hub.clone(); let minutes = cfg.heartbeat_minutes.unwrap_or(10).max(1);
            let browse_hb = browse.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(minutes * 60)).await;
                    for site in hub.sites() {
                        if let Ok(a) = hub.adapter(&site) {
                            if !browse_hb.tab_browser_connected(a.tab_id()) { continue; }
                        }
                        let _ = hub.with_site(&site, |a| async move { a.recover().await }, None).await;
                    }
                }
            });
        }
    }

    let web = cfg.web.clone().unwrap_or_default();
    let host = web.host.clone().unwrap_or_else(|| "127.0.0.1".into());
    let port = std::env::var("AGENT_BRIDGE_PORT").ok().and_then(|p| p.parse().ok()).or(web.port).unwrap_or(3220);
    let web_token = web.token.clone().or_else(|| std::env::var("AGENT_BRIDGE_WEB_TOKEN").ok()).unwrap_or_else(|| format!("tk-{}", rand_suffix()));
    let deps = Arc::new(web::WebDeps { cfg: cfg.clone(), cfg_path: cfg_path.clone(), token: web_token.clone(), hub: hub.clone(), sessions: sessions.clone(), browse: browse.clone(), started_at, public_dir: root.join("public"), sites: sites_shared.clone(), reload_sites: reload_sites.clone(), updater: updater.clone(), ext: ext.clone(), port: listen_port.clone() });
    let addr: std::net::SocketAddr = format!("{host}:{port}").parse()?;
    (log)(format!("config: {}", cfg_path.display()));
    (log)(format!("web console: http://127.0.0.1:{port}/ (token 不入日志，从托盘复制 URL)"));
    web::serve(deps, addr, log.clone()).await
}

/// Where config.yaml / page / public live: the nearest ancestor of the executable (then of the cwd) that has a
/// config.yaml, else <root>/rs/hub/target/release/x.exe -> <root>, else cwd. Works from a Release zip (exe next to
/// config.yaml), from a cargo build, and from CI.
fn find_root() -> PathBuf {
    let has_cfg = |d: &std::path::Path| d.join("config.yaml").is_file();
    if let Ok(exe) = std::env::current_exe() {
        let mut p: &std::path::Path = &exe;
        while let Some(parent) = p.parent() {
            if has_cfg(parent) { return parent.to_path_buf(); }
            p = parent;
        }
        // A cargo build layout: <root>/rs/hub/target/release/x.exe -> <root>, but only when that root has a config
        // (otherwise the cwd search below wins, which is what a smoke run from another folder needs).
        let mut p: &std::path::Path = &exe;
        for _ in 0..6 {
            if let Some(parent) = p.parent() {
                if parent.file_name().and_then(|n| n.to_str()) == Some("hub") {
                    if let Some(root) = parent.parent() { if has_cfg(root) { return root.to_path_buf(); } }
                }
                p = parent;
            }
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        let mut p: &std::path::Path = &cwd;
        while let Some(parent) = p.parent() {
            if has_cfg(parent) { return parent.to_path_buf(); }
            p = parent;
        }
        return cwd;
    }
    PathBuf::from(".")
}

fn dirs_home() -> PathBuf { std::env::var("USERPROFILE").or_else(|_| std::env::var("HOME")).map(PathBuf::from).unwrap_or_default() }
fn rand_suffix() -> String { use std::time::{SystemTime, UNIX_EPOCH}; SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().subsec_nanos().to_string() }

#[allow(dead_code)]
fn _unused(_: Value) {}

/// Remove `site` from the heartbeat in-flight set on drop (every
/// early return path in the per-site heartbeat task).
fn scopeguard_remove(set: Arc<Mutex<std::collections::HashSet<String>>>, site: String) -> impl Drop {
    struct Guard(Arc<Mutex<std::collections::HashSet<String>>>, String);
    impl Drop for Guard {
        fn drop(&mut self) { self.0.lock().remove(&self.1); }
    }
    Guard(set, site)
}
