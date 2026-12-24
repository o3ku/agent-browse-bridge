//! config.yaml — the Rust hub's config. Only fields with a reader live here; the Node-era dead sections
//! (`browsers`, `channels`, `notify`, `web.enabled`) were removed, and an old config.yaml still carrying them
//! parses fine (unknown fields are tolerated — no `deny_unknown_fields`) but earns a startup warning per key
//! via [`dead_key_warnings`], so nobody thinks they still do something.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct Config {
    pub relay: Option<String>,
    pub relay_token: Option<String>,
    pub browse_cli: Option<String>,
    pub group: Option<String>,
    pub tabs: BTreeMap<String, String>,
    /// Browser for sites WITHOUT an `@browser` suffix (`edge`, or `helium-this-computer`). Unset = the relay's default
    /// browser, which is whichever extension paired first — fine on a single-browser machine, wrong on a two-browser
    /// one where the tab ids would then be created in the second browser.
    pub default_browser: Option<String>,
    pub tracker: Option<TrackerCfg>,
    pub web: Option<WebCfg>,
    /// Directed remote access (v0.3.59): keys THIS node issued so other hubs/browsers can drive
    /// it (one per controller, revocable), and `remotes` this node controls. Both live in
    /// config.yaml (not .runtime) so a reinstall that keeps config.yaml keeps the relationships.
    pub remote_access: Option<RemoteAccessCfg>,
    pub remotes: Option<Vec<RemoteNodeCfg>>,
    /// Page driver: `browse` (default: the Browse relay + its extension) or `extension` (the dedicated
    /// MV3 extension in extension/ speaking docs/ext-protocol.md over /api/ext). Any other value warns and
    /// behaves as browse.
    pub driver: Option<String>,
    /// Dedicated-extension pairing tokens (issue #4): one per browser, bound to the browser label at first
    /// hello, revocable from the console. Same masking/round-trip rules as directed-access keys.
    pub extension: Option<ExtensionCfg>,
    pub heartbeat_minutes: Option<u64>,
    /// Page heartbeat interval in seconds (read-only eval per managed tab, keeps the page from being
    /// discarded by the browser while idle). Default 60; 0 disables.
    pub heartbeat_seconds: Option<u64>,
    /// Keep Windows awake while an ask waits for its reply (SetThreadExecutionState). Default true.
    pub prevent_sleep: Option<bool>,
    /// Startup warnings for dead keys found in the file by [`Config::load`] (see [`dead_key_warnings`]).
    /// Not a config key itself; main.rs logs these once at startup.
    #[serde(skip)]
    pub dead_config_warnings: Vec<String>,
}


#[derive(Debug, Clone, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct TrackerCfg {
    pub poll_ms: u64,
    pub quiet_polls: u32,
    pub timeout_ms: u64,
}
impl Default for TrackerCfg {
    fn default() -> Self {
        Self { poll_ms: 1500, quiet_polls: 3, timeout_ms: 600_000 }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct WebCfg {
    // No `enabled`: the console always starts. An old config's `web.enabled` is ignored + warned about.
    pub host: Option<String>,
    pub port: Option<u16>,
    pub token: Option<String>,
    /// GitHub token with repo read scope: lets the update check/download work on a private repository.
    #[serde(rename = "releaseToken")]
    pub release_token: Option<String>,
    /// owner/repo for self-update releases (default o3ku/agent-browse-bridge). Fork installs set this
    /// to the fork so the 6 h check + console update button follow the fork's releases.
    #[serde(rename = "releaseRepo")]
    pub release_repo: Option<String>,
}

/// Keys this node issued for directed remote access: whoever holds a key may drive this node's
/// sites (session surface only — never config/restart/key management). One key per controller
/// (label = which machine), so revoking one controller does not disturb the others.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct RemoteAccessCfg {
    pub keys: Vec<RemoteKeyCfg>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct RemoteKeyCfg {
    pub id: String,
    pub label: String,
    /// >=32 random bytes, hex. Masked in GET /api/config like every other credential.
    pub key: String,
    pub created_at: i64,
}

/// A remote node this hub controls, added by pasting its access link. Directional: listing a
/// node here grants it nothing on this machine.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct RemoteNodeCfg {
    pub node: String,
    pub name: String,
    pub addr: String,
    pub key: String,
    pub added_at: i64,
    #[serde(skip)]
    pub last_seen: Option<i64>,
}

/// Pairing tokens for the dedicated extension (issue #4, docs/ext-protocol.md §2.1/§10). A token is minted
/// when the console confirms an auto-pair request and delivered over the extension's own connection; the key
/// never appears in any HTTP response and is masked in GET /api/config like every credential.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ExtensionCfg {
    pub tokens: Vec<ExtTokenCfg>,
    /// Site keys pair approval auto-provisioned (`muse@<node>` …), so rollback/revoke can remove exactly
    /// the auto-added tabs and never a hand-written site. Absent in configs from before auto-provisioning.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auto_tabs: Vec<String>,
    /// Pair approval set `driver: extension` itself (driver was unset): revoking the last browser then
    /// removes it again, back to Browse. A hand-written `driver: extension` is not marked.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub auto_driver: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(default, rename_all = "camelCase")]
pub struct ExtTokenCfg {
    pub id: String,
    pub label: String,
    /// 32 random bytes, hex. Masked in GET /api/config like every other credential.
    pub key: String,
    pub created_at: i64,
    /// The node name (e.g. `vivaldi-dell`) this token is bound to: set at pair approval (or on first hello
    /// for tokens from the old pairing-link flow) and enforced from then on (protocol §2.5).
    pub browser: Option<String>,
}

/// Bare browser product names that mean "this machine's <product>" and expand to `<product>-<machine>`
/// in `browser_id_for`. Anything else after `@` (or in `defaultBrowser`) is a complete browserId routed
/// as-is — including names not in this list (`firefox`, `msedge`, a LAN node like `edge-5` or `c`).
/// Keep in sync with the extension's `detectBrowserKind` and the hub's pair_request kind whitelist.
pub const BROWSER_PRODUCTS: &[&str] = &["edge", "chrome", "chromium", "vivaldi", "helium", "brave", "opera", "arc"];

/// This machine's name for `<product>-<machine>` labels, sanitized to browserId characters
/// (COMPUTERNAME, else HOSTNAME; non `[a-z0-9-]` becomes `-`, empty falls back to `pc`).
/// One implementation for both `browser_id_for` and the pairing suggested name, so they agree
/// even on hostnames containing `.`/`_`.
pub fn machine_name() -> String {
    let raw = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_default().to_lowercase();
    let clean: String = raw.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '-' }).collect();
    let clean = clean.trim_matches('-').to_string();
    if clean.is_empty() { "pc".to_string() } else { clean.chars().take(48).collect() }
}

/// Expand a browser label from config (`defaultBrowser` or a site `@suffix`) to the browserId routing
/// expects: a bare product (`edge`) or legacy `edge-this-computer` means this machine's browser and
/// becomes `edge-<machine>`; anything else is a complete node name routed as-is (trimmed). One
/// implementation for `browser_id_for` and pair-approval coverage, so "already covered" can never
/// disagree with where the site actually routes.
pub fn expand_browser_id(raw: &str) -> String {
    let raw = raw.trim();
    let host = machine_name();
    if let Some(product) = raw.strip_suffix("-this-computer") {
        return format!("{}-{host}", product.to_ascii_lowercase());
    }
    if BROWSER_PRODUCTS.contains(&raw.to_ascii_lowercase().as_str()) {
        format!("{}-{host}", raw.to_ascii_lowercase())
    } else {
        raw.to_string()
    }
}

impl Config {
    pub fn load(path: &PathBuf) -> anyhow::Result<Config> {
        let text = std::fs::read_to_string(path)?;
        let mut cfg: Config = serde_yaml::from_str(&text)?;
        cfg.dead_config_warnings = dead_key_warnings(&text);
        cfg.dead_config_warnings.extend(cfg.driver_warning());
        Ok(cfg)
    }
    pub fn group(&self) -> &str {
        self.group.as_deref().unwrap_or("agent-bridge")
    }
    pub fn tracker(&self) -> TrackerCfg {
        self.tracker.clone().unwrap_or_default()
    }
    /// Site keys in config order: the `tabs` map keys (hark, muse, site@browser …).
    pub fn sites(&self) -> Vec<String> {
        self.tabs.keys().cloned().collect()
    }
    /// `driver: extension` routes every page call to the dedicated extension (issue #4). An unset driver
    /// with a paired token also means extension (pairing is the opt-in); an explicit `browse` (or any
    /// other value, which warns) is the Browse relay and is never overridden.
    pub fn driver_is_extension(&self) -> bool {
        match self.driver.as_deref().map(str::trim) {
            Some(d) if d.eq_ignore_ascii_case("extension") => true,
            // Unset driver + a paired extension = extension (simplification: pairing is the opt-in;
            // an explicit `driver: browse` is never overridden).
            None | Some("") => self.extension.as_ref().is_some_and(|e| e.tokens.iter().any(|t| !t.key.trim().is_empty())),
            _ => false,
        }
    }
    /// Startup warning for a `driver:` value that is neither browse nor extension (the old CDP driver
    /// was removed in v0.3.65); the hub then behaves as browse.
    pub fn driver_warning(&self) -> Option<String> {
        match self.driver.as_deref().map(str::trim) {
            Some(d) if !d.is_empty() && !d.eq_ignore_ascii_case("browse") && !d.eq_ignore_ascii_case("extension") => Some(format!("config: `driver: {d}` 不是 browse 或 extension，按 browse 处理（CDP 驱动已在 v0.3.65 移除）")),
            _ => None,
        }
    }
}

impl Config {
    /// Browser id for a site: its own suffix, else `defaultBrowser`, else None (= relay default).
    /// A suffix is a complete browserId and is used verbatim (`edge-5`, `c`, `edge-dell` — the
    /// single-hub LAN case names remote browsers at pair confirmation, and those names must route
    /// as-is). Only a bare browser product (`edge`, `vivaldi`, …) or the legacy `name-this-computer`
    /// form means "this machine's <product>", and gets `-<COMPUTERNAME lowercase>` appended.
    pub fn browser_id_for(&self, site: &str) -> Option<String> {
        let raw = crate::types::browser_of(site).map(|b| b.to_string()).or_else(|| self.default_browser.clone())?;
        Some(expand_browser_id(&raw))
    }
}

/// One startup warning per dead key still present in config.yaml. The keys themselves are simply ignored by
/// serde (unknown-field tolerance keeps old configs parsing); this raw re-parse exists only so the user is told
/// they do nothing, instead of the sections silently looking configured. Unknown keys NOT on this list stay
/// silent — they may belong to a newer hub.
pub fn dead_key_warnings(text: &str) -> Vec<String> {
    const DEAD: &[(&str, &str)] = &[
        ("browsers", "额外浏览器只需 tabs 里的 站点@浏览器 + defaultBrowser"),
        ("channels", "飞书 / 钉钉 / Runner / console 渠道未移植"),
        ("notify", "主动通知未移植"),
        ("defaultTask", "IM 新会话默认绑定未移植，仅 /api/status 回显"),
        ("cdp", "CDP 驱动已在 v0.3.65 移除，这一段不再读取"),
    ];
    let Ok(serde_yaml::Value::Mapping(root)) = serde_yaml::from_str::<serde_yaml::Value>(text) else { return Vec::new() };
    let has = |m: &serde_yaml::Mapping, k: &str| m.contains_key(k);
    let mut out: Vec<String> = DEAD.iter().filter(|(k, _)| has(&root, k)).map(|(k, why)| format!("config: `{k}:` 未移植/不生效，已忽略（{why}），可从 config.yaml 删除")).collect();
    if let Some(serde_yaml::Value::Mapping(web)) = root.get("web") {
        if has(web, "enabled") { out.push("config: `web.enabled` 不生效，已忽略（控制台总是启动），可从 config.yaml 删除".to_string()); }
    }
    out
}

/// Relay tab ids must be slugs (lowercase letters, digits, dashes, <= 64). Site keys are unique, so the slug of
/// the site key is a unique tab id: `muse@helium-this-computer` -> `muse-helium-this-computer`.
pub fn site_slug(site: &str) -> String {
    let mut s: String = site.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '-' }).collect();
    while s.contains("--") { s = s.replace("--", "-"); }
    s.trim_matches('-').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn yaml_keys_are_camel_case_and_reach_the_structs() {
        // Before rename_all, pollMs / quietPolls were silently None and fell back to hard-coded
        // defaults that happened to match; defaultBrowser then made the Edge sites land in Helium.
        // Constructed from the config.yaml.example shape, NOT the developer's own config.yaml (gitignored,
        // absent in CI — this test used to fail there and pass only on one machine).
        let text =
            "relay: http://127.0.0.1:19988\n\
             group: hark-muse\n\
             defaultBrowser: edge\n\
             tabs:\n  hark: hark\n  muse: muse\n\
             tracker:\n  pollMs: 1000\n  quietPolls: 2\n  timeoutMs: 600000\n\
             heartbeatMinutes: 10\n\
             preventSleep: true\n\
             heartbeatSeconds: 60\n\
             web:\n  host: 0.0.0.0\n  port: 3220\n";
        let c: Config = serde_yaml::from_str(text).expect("example-shaped config parses");
        assert_eq!(c.default_browser.as_deref(), Some("edge"));
        assert!(dead_key_warnings(text).is_empty(), "example shape has no dead keys");
        let t = c.tracker(); assert_eq!((t.poll_ms, t.quiet_polls, t.timeout_ms), (1000, 2, 600_000));
        assert_eq!(c.heartbeat_seconds, Some(60));
        assert_eq!(c.prevent_sleep, Some(true));
        assert_eq!(c.web.as_ref().and_then(|w| w.port), Some(3220));
        assert_eq!(c.sites(), vec!["hark".to_string(), "muse".to_string()]);
        // browser_id_for appends this machine's name (COMPUTERNAME, else HOSTNAME) to a bare product name.
        let host = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_default().to_lowercase();
        assert_eq!(c.browser_id_for("muse"), Some(format!("edge-{host}")));
        // A full relay id (already ends in -<host>) is left alone; only a bare product gets the host appended.
        assert_eq!(c.browser_id_for(&format!("muse@edge-{host}")), Some(format!("edge-{host}")));
        assert_eq!(c.browser_id_for("muse@helium-this-computer"), Some(format!("helium-{host}")));
        // Complete browserIds route verbatim (single hub + LAN extensions): a remote node named at
        // pair confirmation must not gain this machine's name. Bare products still expand locally.
        assert_eq!(c.browser_id_for("muse@edge-5"), Some("edge-5".to_string()));
        assert_eq!(c.browser_id_for("muse@c"), Some("c".to_string()));
        assert_eq!(c.browser_id_for("muse@vivaldi"), Some(format!("vivaldi-{host}")));
        assert_eq!(expand_browser_id("edge"), format!("edge-{host}"));
        assert_eq!(expand_browser_id("Edge-this-computer"), format!("edge-{host}"));
        assert_eq!(expand_browser_id(" edge-5 "), "edge-5");
        assert_eq!(site_slug("muse@helium-this-computer"), "muse-helium-this-computer");
        assert_eq!(site_slug("hark"), "hark");
    }


    #[test]
    fn old_config_with_dead_sections_still_parses_and_warns() {
        // Pre-cleanup config.yaml (dead sections + an unknown future key): unknown-field tolerance must keep
        // it parsing with live fields intact, and every dead key must earn exactly one startup warning.
        let text =
            "relay: http://127.0.0.1:19988\n\
             tabs:\n  hark: hark\n\
             driver: cdp\ncdp:\n  port: 9333\n\
             browsers:\n  helium-this-computer:\n    connect: false\n\
             defaultTask:\n  site: hark\n  name: Main chat\n\
             channels:\n  console:\n    enabled: true\n  feishu:\n    enabled: false\n    appId: cli_xxx\n    appSecret: xxx\n\
             notify:\n  enabled: true\n  pollMs: 20000\n\
             web:\n  enabled: false\n  port: 3220\n\
             someFutureKey: true\n";
        let c: Config = serde_yaml::from_str(text).expect("old config still parses");
        assert_eq!(c.sites(), vec!["hark".to_string()]);
        assert_eq!(c.web.as_ref().and_then(|w| w.port), Some(3220));
        let w = dead_key_warnings(text);
        assert_eq!(w.len(), 6, "one warning per dead key: {w:?}");
        for key in ["browsers", "channels", "notify", "defaultTask", "web.enabled", "cdp"] {
            assert!(w.iter().any(|m| m.contains(key) && m.contains("不生效")), "warning for {key}: {w:?}");
        }
        // `driver:` is live again (browse | extension); the removed CDP value warns separately instead of being dead.
        assert!(!w.iter().any(|m| m.contains("`driver")), "driver is no longer a dead key: {w:?}");
        assert!(c.driver_warning().is_some_and(|m| m.contains("cdp") && m.contains("按 browse")));
        assert!(!c.driver_is_extension());
        let ext: Config = serde_yaml::from_str("driver: extension\nextension:\n  tokens:\n    - id: a\n      label: vivaldi\n      key: k\n      createdAt: 1\n").unwrap();
        assert!(ext.driver_is_extension() && ext.driver_warning().is_none());
        // Unset driver + paired token = extension; explicit browse is never overridden.
        let auto: Config = serde_yaml::from_str("extension:\n  tokens:\n    - id: a\n      label: edge-x\n      key: k\n      createdAt: 1\n").unwrap();
        assert!(auto.driver_is_extension());
        let explicit: Config = serde_yaml::from_str("driver: browse\nextension:\n  tokens:\n    - id: a\n      label: edge-x\n      key: k\n      createdAt: 1\n").unwrap();
        assert!(!explicit.driver_is_extension());
        assert_eq!(ext.extension.as_ref().unwrap().tokens[0].label, "vivaldi");
        let marked: Config = serde_yaml::from_str("extension:\n  tokens: []\n  autoTabs: [muse@edge-x]\n  autoDriver: true\n").unwrap();
        let me = marked.extension.as_ref().unwrap();
        assert_eq!(me.auto_tabs, vec!["muse@edge-x".to_string()]);
        assert!(me.auto_driver);
        assert!(!w.iter().any(|m| m.contains("someFutureKey")), "unknown keys stay silent: {w:?}");
    }
}
