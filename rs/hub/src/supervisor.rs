//! Supervisor role of the agent-bridge binary: keeps the hub alive from logon. Started hidden by the Startup
//! shortcut (AgentBridge.vbs) with no arguments; the same executable with `--hub` is the hub itself.
//!   agent-bridge.exe              supervisor (single instance on 127.0.0.1:3221)
//!   agent-bridge.exe --hub        the hub (spawned by the supervisor; also runnable by hand)
//! - runs the hub as a child (this exe with --hub, or AGENT_BRIDGE_HUB_CMD for a foreign hub such as the Node one),
//!   stdout/stderr appended to logs/hub-YYYY-MM-DD.log
//! - restarts the hub the moment it exits (child-exit is polled in 100 ms slices, not on the health
//!   tick): an intentional restart (POST /api/restart, exit code 75; tray/hung kills) relaunches
//!   immediately, a crash backs off exponentially (1 s doubling to 60 s) while crashes stay rapid
//! - kills and restarts a hub that fails GET /api/health three times in a row (checked every 30 s), also one it did
//!   not start itself (a hub that was already running when the supervisor came up)
//! - Ctrl+C / close takes the hub down with it
//! Same contract as the Node supervisor it replaces.
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use crate::update;
use std::{env, thread};

// 10 s (was 30 s): a hung hub is detected and restarted up to 20 s sooner; the check is one loopback GET.
const HEALTH_MS: u64 = 10_000;
/// Exit code the hub uses for an intentional restart (POST /api/restart): the supervisor
/// relaunches immediately, with no crash backoff. (EX_TEMPFAIL, borrowed from sysexits.)
pub const RESTART_EXIT_CODE: i32 = 75;

/// Crash restart delay: `rapid` = consecutive exits after <60 s of runtime (0 = the hub ran
/// a while before dying). 1 s doubling to a 60 s cap, so a crash loop cannot spin but a
/// one-off crash is back in about a second.
fn crash_delay_ms(rapid: u32) -> u64 {
    if rapid == 0 { 1_000 } else { (1_000u64 << rapid.min(6)).min(60_000) }
}
const FAILS_BEFORE_KILL: u32 = 3;
const LOCK_PORT: u16 = 3221;

static STOPPING: AtomicBool = AtomicBool::new(false);

/// What the tray shows. Written by the supervisor on every health tick, read by the tray thread.
pub struct TrayState {
    pub version: &'static str,
    pub console_url: parking_lot::Mutex<String>,
    pub hub_up: std::sync::atomic::AtomicBool,
    pub hub_uptime: std::sync::atomic::AtomicU64,
    pub relay_up: std::sync::atomic::AtomicBool,
    pub restart: std::sync::atomic::AtomicBool, // the tray's "restart hub": the supervisor's loop acts on it
}
#[derive(Clone, Copy)]
pub struct TraySnapshot { pub version: &'static str, pub hub_up: bool, pub hub_uptime: u64, pub relay_up: bool }
impl TrayState {
    pub fn snapshot(&self) -> TraySnapshot {
        use std::sync::atomic::Ordering::SeqCst;
        TraySnapshot { version: self.version, hub_up: self.hub_up.load(SeqCst), hub_uptime: self.hub_uptime.load(SeqCst), relay_up: self.relay_up.load(SeqCst) }
    }
    pub fn console_url(&self) -> String { self.console_url.lock().clone() }
}
pub static TRAY: TrayState = TrayState {
    version: crate::update::CURRENT,
    console_url: parking_lot::Mutex::new(String::new()),
    hub_up: std::sync::atomic::AtomicBool::new(false),
    hub_uptime: std::sync::atomic::AtomicU64::new(0),
    relay_up: std::sync::atomic::AtomicBool::new(false),
    restart: std::sync::atomic::AtomicBool::new(false),
};

/// Ctrl+C, the tray's "quit", and shutdown all go through here.
pub fn request_stop() { STOPPING.store(true, Ordering::SeqCst); }
pub fn is_stopping() -> bool { STOPPING.load(Ordering::SeqCst) }

/// Tray-thread diagnostics go to supervisor.log (the tray thread has no stderr worth speaking of).
pub fn tray_log(msg: &str) {
    use std::io::Write;
    if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(default_root().join("logs").join("supervisor.log")) {
        let _ = writeln!(f, "{} tray: {msg}", iso_now());
    }
}

/// The console token the way the hub derives it: config.yaml web.token > env AGENT_BRIDGE_WEB_TOKEN > (hub generates one).
fn console_token(root: &Path) -> String {
    if let Ok(t) = env::var("AGENT_BRIDGE_WEB_TOKEN") { if !t.trim().is_empty() { return t; } }
    if let Ok(cfg) = std::fs::read_to_string(root.join("config.yaml")) {
        let mut in_web = false;
        for line in cfg.lines() {
            let l = line.trim();
            if l.starts_with('#') || l.is_empty() { continue; }
            if !line.starts_with(' ') && !line.starts_with('\t') { in_web = l.starts_with("web:"); continue; }
            if in_web { if let Some(v) = l.strip_prefix("token:") { let v = v.trim().trim_matches('"').trim_matches('\''); if !v.is_empty() { return v.to_string(); } } }
        }
    }
    String::new()
}

pub fn human_secs(s: u64) -> String { if s < 60 { format!("{s}s") } else if s < 3600 { format!("{}m", s / 60) } else { format!("{}h {}m", s / 3600, (s % 3600) / 60) } }
/// Set after a successful update: this supervisor's own code is the OLD build (it never restarts itself), so it
/// must hand over to the new exe — spawn it, release the lock, exit without touching the running hub.
static REEXEC: AtomicBool = AtomicBool::new(false);

pub fn run_supervisor() {
    let foreground = env::args().any(|a| a == "--foreground");
    let root = env::var("AGENT_BRIDGE_ROOT").map(PathBuf::from).unwrap_or_else(|_| default_root());
    let port: u16 = env::var("AGENT_BRIDGE_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(3220);
    let logs = root.join("logs");
    let _ = std::fs::create_dir_all(&logs);
    let sup = Supervisor { root, logs, port, foreground };

    // Single instance: bind the lock port before anything else. Kept open for the process lifetime, never accepted.
    let listener = match TcpListener::bind(("127.0.0.1", LOCK_PORT)) {
        Ok(l) => l,
        Err(_) => {
            eprintln!("another supervisor is already running");
            return;
        }
    };
    // The acceptor thread holds a second Arc; it stops on REEXEC so the socket really closes when we drop ours.
    let listener = std::sync::Arc::new(listener);
    let l2 = listener.clone();
    thread::spawn(move || {
        while !REEXEC.load(Ordering::SeqCst) {
            if let Ok(c) = l2.accept() { drop(c); }
        }
    });

    // Tray icon (Windows): status tooltip + open console / restart hub / quit.
    { let url = format!("http://127.0.0.1:{port}/#token={}", console_token(&sup.root)); *TRAY.console_url.lock() = url; }
    crate::tray::spawn();
    install_console_handler();
    sup.run();
    if REEXEC.load(Ordering::SeqCst) {
        // The update helper (running from .new.exe) is waiting for this pid to go away; release the lock and exit.
        // It renames the files, syncs the assets and starts the new supervisor itself.
        drop(listener);
        return;
    }
}

struct Supervisor {
    root: PathBuf,
    logs: PathBuf,
    port: u16,
    foreground: bool,
}

impl Supervisor {
    fn log(&self, msg: &str) {
        let line = format!("{} {}", iso_now(), msg);
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(self.logs.join("supervisor.log")) {
            let _ = writeln!(f, "{line}");
        }
        if self.foreground {
            println!("{line}");
        }
    }

    fn run(&self) {
        let mut child: Option<Child> = None;
        let mut started_at = Instant::now();
        let mut crashes: u32 = 0;
        let mut failures: u32 = 0;
        // The next child exit is one we asked for (tray restart / hung kill): relaunch at once.
        let mut intentional = false;

        // The Browse relay is not ours and nobody else starts it: without it the hub is up but every page call fails
        // ("relay error" in the console's trace pane). Bring it up if :19988 is not listening, now and on every health
        // tick. browse.exe: from hub-cmd.txt's neighbour helium-exe.txt / the installer's note, else %USERPROFILE%\.local\bin.
        ensure_relay(&self.root);
        // A leftover from a previous update (the old binary could not be deleted while this process ran from it).
        if let Some(exe) = env::current_exe().ok() { let _ = std::fs::remove_file(exe.with_extension("old.exe")); }
        self.start(&mut child, &mut started_at);
        loop {
            // A pending update (the hub dropped <exe>.update): swap the new binary in and restart the hub with it.
            // On Windows a running exe cannot be overwritten, but it CAN be renamed: the old file moves aside, the new
            // one takes its name, the hub restarts from the new file. The supervisor itself keeps running from the
            // renamed file until the next logon.
            if let Some(exe) = env::current_exe().ok() {
                if update::pending_marker(&exe).is_some() {
                    // The swap is done by a helper that runs from <exe>.new.exe — NOT this process: this exe is the one
                    // being moved aside, and whatever holds it (an orphaned --hub from an old installer run, a scanner)
                    // denies the rename with os error 5. The helper waits for us to exit, retries the renames, syncs
                    // the assets, then starts the new supervisor. We just stop the hub and leave.
                    if let Some(c) = child.as_mut() { if !has_exited(c) { kill_tree(c.id()); } }
                    let _ = child.as_mut().map(|c| c.wait());
                    child = None;
                    let new = exe.with_extension("new.exe");
                    let mut helper = Command::new(&new);
                    helper.arg("--apply-update").arg(std::process::id().to_string())
                        .current_dir(&self.root)
                        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
                    #[cfg(windows)] { use std::os::windows::process::CommandExt; helper.creation_flags(0x0800_0000); }
                    match helper.spawn() {
                        Ok(h) => { self.log(&format!("update: helper pid {} applies it; supervisor exiting", h.id())); REEXEC.store(true, Ordering::SeqCst); break; }
                        Err(e) => {
                            self.log(&format!("update failed: cannot start helper: {e}"));
                            let _ = std::fs::write(exe.with_extension("update-result"), format!("error cannot start update helper: {e}\n"));
                            let _ = std::fs::remove_file(exe.with_extension("update"));
                        }
                    }
                    thread::sleep(Duration::from_millis(500));
                    self.start(&mut child, &mut started_at);
                    continue;
                }
            }
            if STOPPING.load(Ordering::SeqCst) {
                self.log("supervisor stopping");
                if let Some(c) = child.as_mut() {
                    if !has_exited(c) {
                        self.log(&format!("killing pid {}", c.id()));
                        kill_tree(c.id());
                    }
                }
                return;
            }
            ensure_relay(&self.root);
            // Tray: hub up? uptime, relay up? then refresh the tooltip.
            {
                use std::sync::atomic::Ordering::SeqCst;
                let up = healthy(self.port);
                TRAY.hub_up.store(up, SeqCst);
                if up { TRAY.hub_uptime.store(started_at.elapsed().as_secs(), SeqCst); }
                TRAY.relay_up.store(TcpStream::connect_timeout(&"127.0.0.1:19988".parse().unwrap(), Duration::from_millis(200)).is_ok(), SeqCst);
                crate::tray::refresh();
            }
            // Wait out the health interval in 100 ms slices, breaking the moment something
            // needs the loop: the child exited (restart now, not at the next tick), a stop
            // was requested, the tray asked for a restart, or an update landed.
            let mut exited: Option<std::process::ExitStatus> = None;
            let wait_until = Instant::now() + Duration::from_millis(HEALTH_MS);
            while Instant::now() < wait_until {
                if STOPPING.load(Ordering::SeqCst) { break; }
                if TRAY.restart.swap(false, Ordering::SeqCst) {
                    if let Some(c) = child.as_mut() {
                        if !has_exited(c) { self.log("tray: restart hub"); intentional = true; kill_tree(c.id()); }
                    }
                }
                if let Some(c) = child.as_mut() {
                    if let Ok(Some(status)) = c.try_wait() { exited = Some(status); break; }
                }
                if let Some(exe) = env::current_exe().ok() {
                    if update::pending_marker(&exe).is_some() { break; } // the loop top applies it
                }
                thread::sleep(Duration::from_millis(100));
            }
            if STOPPING.load(Ordering::SeqCst) {
                continue;
            }
            if let Some(status) = exited {
                let secs = started_at.elapsed().as_secs();
                let code = status.code().unwrap_or(-1);
                self.log(&format!("hub exit code={code} after {secs}s"));
                child = None;
                failures = 0;
                if intentional || code == RESTART_EXIT_CODE {
                    // Asked-for restart: back up immediately, no backoff, crash streak cleared.
                    intentional = false;
                    crashes = 0;
                    self.log("hub restart requested; relaunching now");
                    self.start(&mut child, &mut started_at);
                    continue;
                }
                // Crash: back off while crashes stay rapid (<60 s of runtime each).
                crashes = if secs < 60 { crashes + 1 } else { 0 };
                let delay = crash_delay_ms(crashes);
                self.log(&format!("hub crashed; restart in {}ms (rapid streak {crashes})", delay));
                if !self.sleep_unless_stopping(delay) {
                    continue;
                }
                self.start(&mut child, &mut started_at);
                continue;
            }
            if let Some(exe) = env::current_exe().ok() {
                if update::pending_marker(&exe).is_some() { continue; } // the loop top applies it
            }

            if healthy(self.port) {
                failures = 0;
                continue;
            }
            if child.is_none() && failures == 0 && started_at.elapsed() < Duration::from_secs(10) {
                continue; // still booting
            }
            failures += 1;
            self.log(&format!("health check failed ({failures}/{FAILS_BEFORE_KILL})"));
            if failures < FAILS_BEFORE_KILL {
                continue;
            }
            failures = 0;
            let alive = match child.as_mut() {
                Some(c) => !has_exited(c),
                None => false,
            };
            if alive {
                if let Some(c) = child.as_ref() {
                    self.log(&format!("hub is hung: killing it (pid {})", c.id()));
                    intentional = true;
                    kill_tree(c.id());
                }
                continue; // the exit branch restarts it immediately
            }
            // A hub this supervisor did not start: kill whatever holds the port, then start ours.
            for pid in pids_on_port(self.port) {
                self.log(&format!("killing pid {pid}"));
                kill_tree(pid);
            }
            self.start(&mut child, &mut started_at);
        }
    }

    /// Sleep `ms` in slices; returns false when a stop was requested meanwhile.
    fn sleep_unless_stopping(&self, ms: u64) -> bool {
        let until = Instant::now() + Duration::from_millis(ms);
        while Instant::now() < until {
            if STOPPING.load(Ordering::SeqCst) {
                return false;
            }
            thread::sleep(Duration::from_millis(100));
        }
        true
    }

    /// GET /api/health on our port answers ok.
    fn hub_healthy(&self) -> bool {
        healthy(self.port)
    }
    fn start(&self, child: &mut Option<Child>, started_at: &mut Instant) {
        // A hub that already answers on the port (left running by a supervisor that handed over, or started by hand)
        // is adopted, not duplicated: spawning another would just crash on the bind and count as "crashes".
        if self.hub_healthy() {
            self.log(&format!("adopted a running hub on port {}", self.port));
            *child = None;
            return;
        }
        let log = self.hub_log();
        let what = hub_command().map(|c| format!("hub ({c})")).unwrap_or_else(|| "hub (--hub)".into());
        self.log(&format!("started {what} -> logs/{}", format!("hub-{}.log", date_today())));
        let hub_cmd = hub_command();
        let c = match hub_cmd {
            Some(cmd) => {
                // A foreign hub, e.g. `"C:\Program Files\nodejs\node.exe" --import tsx src/index.ts`:
                // whitespace-split, with double-quoted groups kept together.
                let parts = split_cmd(&cmd);
                let mut it = parts.into_iter();
                let mut c = Command::new(it.next().unwrap_or_else(|| "node".into()));
                c.args(it);
                c
            }
            _ => {
                // Ourselves, in hub mode. Absolute path so it works from any cwd.
                let exe = env::current_exe().unwrap_or_else(|_| PathBuf::from("agent-bridge.exe"));
                let mut c = Command::new(exe);
                c.arg("--hub");
                c
            }
        };
        let mut c = c;
        c.current_dir(&self.root)
            .env("AGENT_BRIDGE_SUPERVISED", "1")
            .env("AGENT_BRIDGE_ROOT", &self.root)
            .env("AGENT_BRIDGE_PORT", env::var("AGENT_BRIDGE_PORT").unwrap_or_else(|_| "3220".into()))
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone().expect("clone stdout")))
            .stderr(Stdio::from(log));
        let c = c.spawn();
        match c {
            Ok(c) => {
                self.log(&format!("hub pid {}", c.id()));
                *child = Some(c);
            }
            Err(e) => {
                self.log(&format!("spawn error: {e}"));
                *child = None;
            }
        }
        *started_at = Instant::now();
    }

    fn hub_log(&self) -> File {
        OpenOptions::new().create(true).append(true).open(self.logs.join(format!("hub-{}.log", date_today()))).expect("open hub log")
    }
}

/// Start `browse serve` when nothing listens on 127.0.0.1:19988 (the relay the hub drives the browser through).
/// Hidden window, detached; a relay that is already up is left alone.
fn ensure_relay(root: &Path) {
    if TcpStream::connect_timeout(&"127.0.0.1:19988".parse().unwrap(), Duration::from_millis(300)).is_ok() { return; }
    let exe = find_browse_exe(root);
    let Some(exe) = exe else { eprintln!("{} relay not running and browse.exe not found (set browseCli in config.yaml)", iso_now()); return; };
    let mut cmd = Command::new(&exe);
    cmd.arg("serve").stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    #[cfg(windows)] { use std::os::windows::process::CommandExt; cmd.creation_flags(0x0800_0000); }
    match cmd.spawn() { Ok(c) => eprintln!("{} relay was down: started browse serve (pid {})", iso_now(), c.id()), Err(e) => eprintln!("{} relay was down: cannot start browse serve: {e}", iso_now()) }
}

/// config.yaml browseCli > <root>/browse.exe > %USERPROFILE%\.local\bin\browse.exe > PATH.
fn find_browse_exe(root: &Path) -> Option<PathBuf> {
    if let Ok(cfg) = std::fs::read_to_string(root.join("config.yaml")) {
        for line in cfg.lines() { let l = line.trim(); if let Some(v) = l.strip_prefix("browseCli:") { let v = v.trim().trim_matches('"').trim_matches('\''); if !v.is_empty() { return Some(PathBuf::from(v)); } } }
    }
    let local = root.join("browse.exe"); if local.is_file() { return Some(local); }
    if let Some(h) = env::var_os("USERPROFILE").or_else(|| env::var_os("HOME")) { let p = PathBuf::from(h).join(".local").join("bin").join(if cfg!(windows) { "browse.exe" } else { "browse" }); if p.is_file() { return Some(p); } }
    None
}

/// GET /api/health over a raw TCP connection with a hard 5 s cap (a hub that accepts but never answers must not stall us).
fn healthy(port: u16) -> bool {
    let (tx, rx) = std::sync::mpsc::channel::<bool>();
    thread::spawn(move || {
        let ok = (|| {
            let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
            s.set_read_timeout(Some(Duration::from_secs(4))).ok()?;
            s.write_all(format!("GET /api/health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n").as_bytes()).ok()?;
            let mut buf = [0u8; 32];
            let n = s.read(&mut buf).ok()?;
            Some(n >= 12 && buf.starts_with(b"HTTP/1.1 200"))
        })()
        .unwrap_or(false);
        let _ = tx.send(ok);
    });
    matches!(rx.recv_timeout(Duration::from_secs(5)), Ok(true))
}

/// Which hub to guard: AGENT_BRIDGE_HUB_CMD, else the first line of `hub-cmd.txt` next to this executable (what
/// the Startup install writes during the transition to the Rust hub); empty = ourselves with --hub.
fn hub_command() -> Option<String> {
    if let Ok(c) = env::var("AGENT_BRIDGE_HUB_CMD") {
        if !c.trim().is_empty() { return Some(c); }
    }
    let exe = env::current_exe().ok()?;
    let f = exe.parent()?.join("hub-cmd.txt");
    let text = std::fs::read_to_string(f).ok()?;
    let line = text.lines().next().unwrap_or("").trim().to_string();
    if line.is_empty() { None } else { Some(line) }
}

/// Whitespace-split a command line, honouring double-quoted groups ("C:\Program Files\x.exe" is one token).
fn split_cmd(cmd: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    for ch in cmd.chars() {
        match ch {
            '"' => in_quote = !in_quote,
            c if c.is_whitespace() && !in_quote => { if !cur.is_empty() { out.push(std::mem::take(&mut cur)); } }
            c => cur.push(c),
        }
    }
    if !cur.is_empty() { out.push(cur); }
    out
}

/// Runs from <exe>.new.exe after the supervisor spawned it and exited. Waits for supervisor `pid` to go away,
/// moves <exe> aside and .new.exe into place (retrying: an orphaned --hub or a scanner may hold the file for a moment),
/// syncs the staged assets, writes <exe>.update-result, starts the new supervisor.
pub fn apply_update_helper(pid: u32) {
    let log = |m: &str| eprintln!("{} update-helper: {m}", iso_now());
    let Some(new) = env::current_exe().ok() else { return };
    // We run from <exe>.new.exe: strip the ".new" to get the target path (with_extension would keep it).
    let exe = { let f = new.file_name().and_then(|n| n.to_str()).unwrap_or(""); let stem = f.strip_suffix(".new.exe").unwrap_or(f).to_string(); new.with_file_name(format!("{stem}.exe")) };
    let marker = exe.with_extension("update");
    let result = exe.with_extension("update-result");
    let version = std::fs::read_to_string(&marker).unwrap_or_default().trim().to_string();
    let root = default_root();
    // 1. wait for the supervisor (and any hub it owned) to exit
    for _ in 0..80 { if !process_alive(pid) { break; } thread::sleep(Duration::from_millis(250)); }
    thread::sleep(Duration::from_millis(300));
    // 2. the swap, with retries: os error 5 means something still holds the file
    let old = exe.with_extension("old.exe");
    let mut last = String::new();
    let mut done = false;
    for attempt in 0..40 {
        let _ = std::fs::remove_file(&old);
        match std::fs::rename(&exe, &old) {
            Ok(()) => match std::fs::rename(&new, &exe) {
                Ok(()) => { done = true; break; }
                Err(e) => { let _ = std::fs::rename(&old, &exe); last = format!("move new in: {e}"); }
            },
            Err(e) => { last = format!("move old aside: {e}"); if attempt % 8 == 7 { log(&format!("still blocked: {last}; retrying")); } }
        }
        thread::sleep(Duration::from_millis(250));
    }
    if !done {
        let _ = std::fs::write(&result, format!("error {last}\n"));
        let _ = std::fs::remove_file(&marker);
        log(&format!("gave up: {last}"));
    } else {
        let _ = std::fs::remove_file(&old); let _ = std::fs::remove_file(&marker);
        // Report what was synced in the result line so a peer's state can be read from here (status.version.applyError).
        let assets = exe.with_extension("assets");
        let staged = if assets.is_dir() { std::fs::read_dir(&assets).map(|d| d.flatten().count()).unwrap_or(0) } else { usize::MAX };
        let sync = sync_assets(&exe);
        let sync_s = match &sync { Ok(()) => "ok".to_string(), Err(e) => format!("ERR {e}") };
        if let Err(e) = sync { let _ = std::fs::write(exe.with_extension("assets-error"), format!("{e}\n")); }
        let _ = std::fs::write(&result, format!("ok {version} | assets staged={} sync={sync_s} root={}\n", if staged == usize::MAX { "none".into() } else { staged.to_string() }, root.display()));
        log(&format!("updated to {version}"));
    }
    // 3. start the supervisor from the NEW exe (it adopts a running hub or starts one)
    let mut cmd = Command::new(&exe);
    cmd.current_dir(&root).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null());
    #[cfg(windows)] { use std::os::windows::process::CommandExt; cmd.creation_flags(0x0800_0000); }
    if let Err(e) = cmd.spawn() { log(&format!("cannot start supervisor: {e}")); }
}

fn process_alive(pid: u32) -> bool {
    #[cfg(windows)]
    unsafe {
        use std::ffi::c_void;
        // OpenProcess / GetExitCodeProcess from kernel32 directly (no extra crate). PROCESS_QUERY_LIMITED_INFORMATION.
        #[link(name = "kernel32")]
        extern "system" { fn OpenProcess(access: u32, inherit: i32, pid: u32) -> *mut c_void; fn CloseHandle(h: *mut c_void) -> i32; fn GetExitCodeProcess(h: *mut c_void, code: *mut u32) -> i32; }
        let h = OpenProcess(0x1000, 0, pid);
        if h.is_null() { return false; }
        let mut code: u32 = 0;
        let ok = GetExitCodeProcess(h, &mut code);
        CloseHandle(h);
        ok != 0 && code == 259 // STILL_ACTIVE
    }
    #[cfg(not(windows))]
    { let _ = pid; true }
}

fn sync_assets(exe: &Path) -> std::result::Result<(), String> {
    let dir = exe.with_extension("assets");
    if !dir.is_dir() { return Ok(()); }
    let mut root = exe.parent().map(|p| p.to_path_buf()).unwrap_or_default();
    let mut p: &Path = exe;
    while let Some(parent) = p.parent() {
        if parent.join("config.yaml").is_file() { root = parent.to_path_buf(); break; }
        p = parent;
    }
    fn walk(dir: &Path, base: &Path, dst: &Path) -> std::result::Result<(), String> {
        for e in std::fs::read_dir(dir).map_err(|e| e.to_string())?.flatten() {
            let from = e.path(); let to = dst.join(from.strip_prefix(base).unwrap_or(&from));
            if from.is_dir() { std::fs::create_dir_all(&to).map_err(|e| e.to_string())?; walk(&from, base, dst)?; }
            else { if let Some(par) = to.parent() { std::fs::create_dir_all(par).map_err(|e| e.to_string())?; } std::fs::copy(&from, &to).map_err(|e| format!("{}: {e}", to.display()))?; }
        }
        Ok(())
    }
    walk(&dir, &dir, &root)?;
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}

fn has_exited(c: &mut Child) -> bool {
    matches!(c.try_wait(), Ok(Some(_)))
}

/// <root>/target/release/x.exe, <root>/target/debug/x.exe, <root>/bin/x.exe or <root>/scripts/x.exe -> <root>; else the exe's folder.
fn default_root() -> PathBuf {
    let exe = env::current_exe().unwrap_or_else(|_| PathBuf::from("."));
    let mut p: &Path = &exe;
    for _ in 0..4 {
        if let Some(parent) = p.parent() {
            if matches!(parent.file_name().and_then(|n| n.to_str()), Some("release" | "debug" | "bin" | "scripts")) {
                if let Some(root) = parent.parent() {
                    return root.to_path_buf();
                }
            }
            p = parent;
        }
    }
    exe.parent().map(|p| p.to_path_buf()).unwrap_or_else(|| PathBuf::from("."))
}

/// PIDs listening on the hub port (netstat; Windows prints them in the last column).
fn pids_on_port(port: u16) -> Vec<u32> {
    let Ok(out) = Command::new("netstat").args(["-ano", "-p", "TCP"]).output() else { return vec![] };
    let text = String::from_utf8_lossy(&out.stdout);
    let suffix = format!(":{port}");
    let mut pids = Vec::new();
    for line in text.lines() {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() >= 5 && cols[0].eq_ignore_ascii_case("TCP") && cols[3].eq_ignore_ascii_case("LISTENING") {
            // local address is host:port; match the port exactly (not ":3220" vs ":32201")
            let local = cols[1].rsplit(':').next().unwrap_or("");
            if local == &suffix[1..] {
                if let Ok(pid) = cols[4].parse::<u32>() {
                    if pid != 0 && !pids.contains(&pid) {
                        pids.push(pid);
                    }
                }
            }
        }
    }
    pids
}

fn kill_tree(pid: u32) {
    let _ = Command::new("taskkill").args(["/f", "/t", "/pid", &pid.to_string()]).stdout(Stdio::null()).stderr(Stdio::null()).status();
}

/// Ctrl+C / Ctrl+Break / console close / logoff -> request a clean stop (hub goes down with us).
fn install_console_handler() {
    extern "system" {
        fn SetConsoleCtrlHandler(handler: Option<unsafe extern "system" fn(u32) -> i32>, add: i32) -> i32;
    }
    unsafe extern "system" fn on_ctrl(_code: u32) -> i32 {
        STOPPING.store(true, Ordering::SeqCst);
        1
    }
    unsafe {
        SetConsoleCtrlHandler(Some(on_ctrl), 1);
    }
}

fn iso_now() -> String {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let (y, m, dd) = civil_from_days((d.as_secs() / 86_400) as i64);
    let rem = d.as_secs() % 86_400;
    format!("{y:04}-{m:02}-{dd:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, (rem % 3600) / 60, rem % 60, d.subsec_millis())
}

/// Local calendar date for the log file name. Was the UTC day (`as_secs() / 86_400`), so a hub started
/// at 00:05 local kept writing yesterday's file (2026-12-26, issue #18).
fn date_today() -> String {
    chrono::Local::now().format("%Y-%m-%d").to_string()
}

/// Howard Hinnant's civil_from_days: days since 1970-01-01 -> (year, month, day).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}


#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crash_backoff_doubles_to_a_minute() {
        assert_eq!(crash_delay_ms(0), 1_000); // ran a while, then died: back in ~1 s
        assert_eq!(crash_delay_ms(1), 2_000);
        assert_eq!(crash_delay_ms(2), 4_000);
        assert_eq!(crash_delay_ms(5), 32_000);
        assert_eq!(crash_delay_ms(6), 60_000);
        assert_eq!(crash_delay_ms(20), 60_000); // capped, no overflow
    }
}
