//! Version + update check (hub side). The hub tells the console its version and whether a newer GitHub Release
//! exists; the console can then ask for an update. Installing one is the supervisor's job (it owns the executable
//! and the hub's lifecycle): the hub downloads `agent-bridge-<ver>-windows-x86_64.zip`, extracts the exe to
//! `<exe>.new` next to itself and drops `<exe>.update` — the supervisor sees the marker, swaps the files and
//! restarts the hub (the hub is its child, so the restart is ~1 s).
use anyhow::{anyhow, bail, Context, Result};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

pub const CURRENT: &str = env!("CARGO_PKG_VERSION");
pub const REPO: &str = "o3ku/agent-browse-bridge";

/// `owner/repo` only — no URL, path traversal or extra segments. The repo string is interpolated
/// into api.github.com URLs and decides whose exe self-update installs, so anything else is
/// rejected at config save and again here before use (review, security).
pub fn valid_release_repo(s: &str) -> bool {
    let Some((owner, repo)) = s.split_once('/') else { return false };
    let seg = |x: &str| !x.is_empty() && x != "." && x != ".."
        && x.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    !repo.contains('/') && seg(owner) && seg(repo)
}
const ASSET: &str = "windows-x86_64.zip";

#[derive(Clone, Debug, Default)]
pub struct UpdateState {
    pub checking: bool,
    pub latest: Option<String>,
    pub error: Option<String>,
    pub checked_at: Option<i64>,
    /// Set while a download is in flight / waiting for the supervisor to apply it.
    pub installing: Option<String>,
}

pub struct Updater {
    pub state: parking_lot::Mutex<UpdateState>,
    pub exe: PathBuf,
    /// GitHub token for a PRIVATE repo (releases/API answer 404 anonymously). Empty = public repo.
    pub token: parking_lot::Mutex<String>,
    /// owner/repo whose GitHub Releases feed the update check. Default upstream; a fork build sets
    /// web.releaseRepo (or AGENT_BRIDGE_RELEASE_REPO) so its installs update from the fork.
    pub repo: parking_lot::Mutex<String>,
}

impl Updater {
    /// The supervisor's verdict on the last install, from <exe>.update-result ("error <why>" is what we surface).
    fn apply_error(&self) -> Option<String> {
        let t = std::fs::read_to_string(self.exe.with_extension("update-result")).ok()?;
        let t = t.trim();
        // The whole verdict (version, assets staged/synced, root) is useful when a peer's page did not update.
        if let Some(e) = t.strip_prefix("error ") { Some(format!("supervisor could not apply the update: {e}")) } else { Some(t.to_string()) }
    }
    pub fn new() -> Arc<Self> {
        let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("agent-bridge.exe"));
        Arc::new(Updater { state: parking_lot::Mutex::new(UpdateState::default()), exe, token: parking_lot::Mutex::new(std::env::var("AGENT_BRIDGE_RELEASE_TOKEN").unwrap_or_default()),
            repo: parking_lot::Mutex::new(std::env::var("AGENT_BRIDGE_RELEASE_REPO").ok()
                .filter(|r| valid_release_repo(r.trim())).map(|r| r.trim().to_string())
                .unwrap_or_else(|| REPO.to_string())) })
    }

    pub fn snapshot(&self) -> Value {
        let s = self.state.lock();
        let newer = s.latest.as_ref().is_some_and(|l| newer(l, CURRENT));
        json!({
            "current": CURRENT,
            "latest": s.latest,
            "newer": newer,
            "checking": s.checking,
            "error": s.error.clone().or_else(|| self.apply_error().filter(|t| t.starts_with("supervisor could not"))),
            // What the supervisor did with the last install (a failed swap is otherwise invisible from here).
            "applied": self.apply_error(),
            "checkedAt": s.checked_at,
            "installing": s.installing,
            "repo": format!("https://github.com/{}", self.repo.lock()),
            "releases": format!("https://github.com/{}/releases", self.repo.lock()),
        })
    }

    /// GitHub Releases: latest tag + the windows asset's browser_download_url. Public API, no token; 15 s cap.
    pub async fn check(&self) -> Result<Option<(String, String)>> {
        {
            let mut s = self.state.lock();
            if s.checking { return Ok(None); }
            s.checking = true;
            s.error = None;
        }
        let r = self.check_inner().await;
        let mut s = self.state.lock();
        s.checking = false;
        s.checked_at = Some(chrono::Local::now().timestamp_millis());
        match &r {
            Ok(Some((tag, url))) => { s.latest = Some(tag.clone()); s.error = None; }
            Ok(None) => {}
            Err(e) => s.error = Some(if self.token.lock().is_empty() && e.to_string().contains("404") { "github: 404 (private repo? set web.releaseToken)".into() } else { e.to_string() }),
        }
        r
    }

    async fn check_inner(&self) -> Result<Option<(String, String)>> {
        if !valid_release_repo(&self.repo.lock()) {
            bail!("web.releaseRepo {:?} is not owner/repo; refusing to check for updates", self.repo.lock().clone());
        }
        let client = reqwest_shim()?;
        let token = self.token.lock().clone();
        let resp = get_authed(&client, &format!("https://api.github.com/repos/{}/releases/latest", self.repo.lock()), &token, None).send().await.map_err(|e| anyhow!("github: {e}"))?;
        if !resp.status().is_success() { bail!("github: HTTP {}", resp.status()); }
        let v: Value = resp.json().await.map_err(|e| anyhow!("github: {e}"))?;
        let tag = v["tag_name"].as_str().unwrap_or("").trim_start_matches('v').to_string();
        let asset = v["assets"].as_array().and_then(|a| a.iter().find(|x| x["name"].as_str().is_some_and(|n| n.ends_with(ASSET))));
        // api url (needs the token, works on private repos) > browser_download_url (public only: it 404s on private
        // regardless of headers). Downloaded with Accept: application/octet-stream, which makes the api url serve bytes.
        let url = asset.and_then(|x| x["url"].as_str()).or_else(|| asset.and_then(|x| x["browser_download_url"].as_str())).unwrap_or("").to_string();
        if tag.is_empty() || url.is_empty() { bail!("github: release has no {ASSET} asset"); }
        Ok(Some((tag, url)))
    }

    /// Download the latest release asset, extract the exe to `<exe>.new`, drop the marker. The supervisor applies it.
    pub async fn install(&self) -> Result<String> {
        let url = {
            let s = self.state.lock();
            if let Some(p) = &s.installing { bail!("update already in progress ({p})"); }
            match &s.latest {
                Some(l) if newer(l, CURRENT) => l.clone(),
                _ => bail!("no newer release"),
            }
        };
        // Re-resolve the asset url (the stored state only keeps the tag).
        let (tag, url) = self.check().await?.ok_or_else(|| anyhow!("could not resolve release asset"))?;
        {
            let mut s = self.state.lock();
            s.installing = Some(format!("downloading {tag}"));
        }
        let r = self.install_inner(&tag, &url).await;
        match &r {
            Ok(_) => { self.state.lock().installing = Some(format!("restarting into {tag}")); }
            Err(e) => { let mut s = self.state.lock(); s.installing = None; s.error = Some(e.to_string()); }
        }
        r
    }

    async fn install_inner(&self, tag: &str, url: &str) -> Result<String> {
        let client = reqwest_shim()?;
        let token = self.token.lock().clone();
        let bytes = get_authed(&client, url, &token, Some("application/octet-stream")).send().await.map_err(|e| anyhow!("download: {e}"))?.error_for_status().map_err(|e| anyhow!("download: {e}"))?.bytes().await.map_err(|e| anyhow!("download: {e}"))?;
        let exe_bytes = extract_exe(&bytes)?;
        let _ = tag;
        // Page scripts and the console travel in the same zip: stage them next to the exe so the supervisor swaps
        // them in with it (otherwise a self-updated install keeps the OLD index.html — the exe and the page must match).
        let staged = self.stage_assets(&bytes)?;
        eprintln!("update: staged {staged} asset files to {}", self.exe.with_extension("assets").display());
        let new = self.exe.with_extension("new.exe");
        {
            let mut f = std::fs::File::create(&new).with_context(|| format!("write {}", new.display()))?;
            f.write_all(&exe_bytes)?;
            f.sync_all().ok();
        }
        // Marker for the supervisor: it swaps `<exe>.new` over `<exe>` and restarts us.
        let marker = self.exe.with_extension("update");
        std::fs::write(&marker, format!("{}\n", tag))?;
        Ok(tag.to_string())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn semver_ordering() {
        use super::{cmp_version, newer};
        use std::cmp::Ordering::*;
        assert!(newer("v0.3.75", "0.3.74"));
        assert!(!newer("0.3.74", "0.3.74"));
        assert!(newer("0.4.0", "0.3.99"));
        assert!(newer("1.0.0", "1.0.0-rc.1"));
        assert_eq!(cmp_version("1.0.0-alpha", "1.0.0-alpha.1"), Less);
        assert_eq!(cmp_version("1.0.0-alpha.1", "1.0.0-alpha.beta"), Less);
        assert_eq!(cmp_version("1.0.0-beta", "1.0.0-beta.2"), Less);
        assert_eq!(cmp_version("1.0.0-beta.2", "1.0.0-beta.11"), Less);
        assert_eq!(cmp_version("1.0.0-beta.11", "1.0.0-rc.1"), Less);
        assert_eq!(cmp_version("1.0.0+build5", "1.0.0"), Equal);
        assert_eq!(cmp_version("v2", "2.0.0"), Equal);
    }

    #[test]
    fn release_repo_shape_is_owner_slash_repo_only() {
        for ok in ["o3ku/agent-browse-bridge", "iiwu/agent-browse-bridge", "a.b-c_d/e.f-g_h"] {
            assert!(super::valid_release_repo(ok), "{ok}");
        }
        for bad in ["", "noslash", "a/b/c", "../evil", "owner/..", "https://evil.example/x",
                    "owner/repo?x=1", "owner/repo#frag", "/repo", "owner/", "own er/repo", "owner/re po"] {
            assert!(!super::valid_release_repo(bad), "{bad}");
        }
    }

    /// The CI packs with PowerShell's Compress-Archive, whose entry names use backslashes ("page\\muse\\x.js").
    /// Point AB_ZIP at a downloaded Release zip to prove the real layout yields >= 25 assets (skipped otherwise).
    #[test]
    fn release_zip_assets_are_found() {
        let Ok(path) = std::env::var("AB_ZIP") else { eprintln!("AB_ZIP not set: skipped"); return };
        let bytes = std::fs::read(&path).expect("read zip");
        let u = super::Updater::new();
        let n = u.stage_assets(&bytes).expect("stage");
        let _ = std::fs::remove_dir_all(u.exe.with_extension("assets"));
        assert!(n >= 25, "only {n} assets from {path}");
    }
}

/// GET with the token only when one is configured (an empty `Authorization: Bearer ` header is rejected as 401).
fn get_authed(client: &reqwest::Client, url: &str, token: &str, accept: Option<&str>) -> reqwest::RequestBuilder {
    let rb = client.get(url).header("User-Agent", "agent-bridge");
    let rb = match accept { Some(a) => rb.header("Accept", a), None => rb };
    if token.is_empty() { rb } else { rb.bearer_auth(token) }
}

fn reqwest_shim() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder().user_agent("agent-bridge").timeout(Duration::from_secs(60)).build()?)
}

/// Pull the single .exe out of the release zip (first entry ending in .exe).
fn extract_exe(zip: &[u8]) -> Result<Vec<u8>> {
    let cursor = std::io::Cursor::new(zip);
    let mut archive = zip::ZipArchive::new(cursor).map_err(|e| anyhow!("zip: {e}"))?;
    for i in 0..archive.len() {
        let mut f = archive.by_index(i).map_err(|e| anyhow!("zip: {e}"))?;
        let name = f.name().to_string();
        if name.to_ascii_lowercase().ends_with(".exe") && !name.contains('/') {
            let mut buf = Vec::with_capacity(f.size() as usize);
            f.read_to_end(&mut buf)?;
            return Ok(buf);
        }
    }
    bail!("zip: no .exe at top level")
}

impl Updater {
    /// Entries under `page/`, `public/` and `extension/` from the zip, written to `<exe>.assets/` (same relative paths).
    /// Returns how many files were staged. Never touches config.yaml (it is not in the zip).
    fn stage_assets(&self, zip: &[u8]) -> Result<usize> {
        let cursor = std::io::Cursor::new(zip);
        let mut archive = zip::ZipArchive::new(cursor).map_err(|e| anyhow!("zip: {e}"))?;
        let dir = self.exe.with_extension("assets");
        let _ = std::fs::remove_dir_all(&dir);
        let mut n = 0;
        for i in 0..archive.len() {
            let mut f = archive.by_index(i).map_err(|e| anyhow!("zip: {e}"))?;
            let name = f.name().to_string();
            // PowerShell's Compress-Archive (the CI packer) writes entry names with BACKSLASHES; Python normalises
            // them, the Rust zip crate does not — "page/" never matched and no asset was ever staged.
            let norm = name.replace('\\', "/");
            // page/, public/ and the dedicated extension (issue #4) travel with the exe; config.yaml never does.
            let rel = if norm.starts_with("page/") || norm.starts_with("public/") || norm.starts_with("extension/") { norm } else { continue };
            if rel.contains("..") || rel.ends_with('/') { continue; }
            let out = dir.join(&rel);
            if let Some(p) = out.parent() { std::fs::create_dir_all(p)?; }
            let mut buf = Vec::with_capacity(f.size() as usize);
            f.read_to_end(&mut buf)?;
            std::fs::write(&out, &buf)?;
            n += 1;
        }
        Ok(n)
    }
}
/// env!("CARGO_PKG_VERSION") > "0.2.0"; pre-release tags (0.3.0-beta) sort below their release.
pub fn newer(a: &str, b: &str) -> bool { cmp_version(a, b) == std::cmp::Ordering::Greater }

/// Semver ordering (build metadata ignored): core numeric, a release beats
/// its prereleases, prerelease identifiers compare numerically when numeric
/// (numeric < alphanumeric, shorter list < longer when prefix-equal).
/// Unparseable input compares as 0.0.0-ish rather than panicking.
pub fn cmp_version(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    fn parse(s: &str) -> ([u64; 3], Option<Vec<String>>) {
        let s = s.trim().trim_start_matches('v');
        let s = s.split('+').next().unwrap_or("");
        let (core, pre) = match s.split_once('-') { Some((c, p)) => (c, Some(p)), None => (s, None) };
        let mut nums = [0u64; 3];
        for (i, part) in core.split('.').take(3).enumerate() {
            nums[i] = part.parse().unwrap_or(0);
        }
        (nums, pre.map(|p| p.split('.').map(str::to_string).collect()))
    }
    let (ma, pa) = parse(a);
    let (mb, pb) = parse(b);
    match ma.cmp(&mb) {
        Equal => {}
        o => return o,
    }
    match (&pa, &pb) {
        (None, None) => Equal,
        (None, Some(_)) => Greater,
        (Some(_), None) => Less,
        (Some(x), Some(y)) => {
            for i in 0..x.len().max(y.len()) {
                let (Some(xi), Some(yi)) = (x.get(i), y.get(i)) else {
                    return x.len().cmp(&y.len());
                };
                let o = match (xi.parse::<u64>(), yi.parse::<u64>()) {
                    (Ok(m), Ok(n)) => m.cmp(&n),
                    (Ok(_), Err(_)) => Less,
                    (Err(_), Ok(_)) => Greater,
                    (Err(_), Err(_)) => xi.cmp(yi),
                };
                if o != Equal { return o; }
            }
            Equal
        }
    }
}

/// Path of the pending marker, if any (supervisor side).
pub fn pending_marker(exe: &Path) -> Option<PathBuf> {
    let m = exe.with_extension("update");
    m.exists().then_some(m)
}
