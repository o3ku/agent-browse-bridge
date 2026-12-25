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
    // Directed remote access (`remoteAccess` / `remotes`, v0.3.59) was removed: cross-machine is
    // single-hub + dedicated extension (`muse@<node>`). Old configs still carrying those sections
    // parse fine (unknown fields ignored) and earn a dead-key warning; a console save strips them.
    /// Page driver: `browse` (default: the Browse relay + its extension) or `extension` (the dedicated
    /// MV3 extension in extension/ speaking docs/ext-protocol.md over /api/ext). Any other value warns and
    /// behaves as browse.
    pub driver: Option<String>,
    /// Dedicated-extension pairing tokens (issue #4): one per browser, bound to the browser label at first
    /// hello, revocable from the console. Masked in GET /api/config like every credential.
    pub extension: Option<ExtensionCfg>,
    pub heartbeat_minutes: Option<u64>,
    /// Page heartbeat interval in seconds: low-priority health eval
    /// per managed tab (muse gateway runtime snapshot / hark status),
    /// skipped after recent real calls or while the site is busy.
    /// Default 15; 0 disables (then heartbeatMinutes recover remains
    /// as the last-resort keepalive). An explicitly configured value
    /// is always respected.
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
    // No `releaseRepo`: self-update is fixed to o3ku/agent-browse-bridge.
    // An old config's `web.releaseRepo` is ignored + warned about.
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
    /// Browsers explicitly marked as sharing THIS machine's filesystem
    /// (`extension.localBrowsers: [vivaldi-dell]`): only these may use the
    /// path-based upload fast path. Loopback alone does not prove same
    /// machine (port forwards / virtual NICs), so the default is chunked
    /// content upload for every browser.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub local_browsers: Vec<String>,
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
    /// Previous node name after a console rename: hello with the old name
    /// is accepted once (registered under the new name, welcome carries it
    /// so the extension updates its storage), then cleared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prev_browser: Option<String>,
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
    // Node names are lowercase end to end (pair approval folds case, tokens
    // bind lowercase): fold here too, or `muse@Edge-Dell` routes to a browser
    // no token can ever bind.
    let raw = raw.trim().to_ascii_lowercase();
    let host = machine_name();
    if let Some(product) = raw.strip_suffix("-this-computer") {
        return format!("{product}-{host}");
    }
    if BROWSER_PRODUCTS.contains(&raw.as_str()) {
        format!("{raw}-{host}")
    } else {
        raw
    }
}

/// A routable browserId: 1-64 chars of `[a-z0-9._-]`, starting alphanumeric
/// (after the lowercase fold in [`expand_browser_id`]). Anything else in a
/// site suffix / `defaultBrowser` can never match a paired node name.
pub fn valid_browser_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 64
        && id.chars().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-')
}

/// Site families with an adapter + claim host. Anything else in `tabs:` is a
/// config typo, not a muse site.
pub fn valid_family(family: &str) -> bool { matches!(family, "muse" | "hark") }

impl Config {
    pub fn heartbeat_seconds(&self) -> u64 { self.heartbeat_seconds.unwrap_or(15) }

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
        // An empty suffix (`muse@`) or empty/whitespace `defaultBrowser: ""`
        // means "no browser named", never a browser literally named "".
        let raw = crate::types::browser_of(site).map(str::trim).filter(|b| !b.is_empty()).map(str::to_string)
            .or_else(|| self.default_browser.clone().filter(|d| !d.trim().is_empty()))?;
        let id = expand_browser_id(&raw);
        if id.is_empty() { None } else { Some(id) }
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
        ("remoteAccess", "有向远程节点已移除，跨机改用单 hub + 专用扩展（muse@<节点名>）"),
        ("remotes", "有向远程节点已移除，跨机改用单 hub + 专用扩展（muse@<节点名>）"),
    ];
    let Ok(serde_yaml::Value::Mapping(root)) = serde_yaml::from_str::<serde_yaml::Value>(text) else { return Vec::new() };
    let has = |m: &serde_yaml::Mapping, k: &str| m.contains_key(k);
    let mut out: Vec<String> = DEAD.iter().filter(|(k, _)| has(&root, k)).map(|(k, why)| format!("config: `{k}:` 未移植/不生效，已忽略（{why}），可从 config.yaml 删除")).collect();
    if let Some(serde_yaml::Value::Mapping(web)) = root.get("web") {
        if has(web, "enabled") { out.push("config: `web.enabled` 不生效，已忽略（控制台总是启动），可从 config.yaml 删除".to_string()); }
        if web.get("releaseRepo").and_then(|v| v.as_str()).is_some_and(|x| !x.trim().is_empty()) {
            out.push("config: `web.releaseRepo` 不生效，已忽略（自更新固定 o3ku/agent-browse-bridge），可从 config.yaml 删除".to_string());
        }
    }
    out
}

/// Relay tab ids must be slugs (lowercase letters, digits, dashes, <= 64). Site keys are unique, so the slug of
/// the site key is a unique tab id: `muse@helium-this-computer` -> `muse-helium-this-computer`.
pub fn site_slug(site: &str) -> String {
    let mut s: String = site.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_lowercase() } else { '-' }).collect();
    while s.contains("--") { s = s.replace("--", "-"); }
    let s = s.trim_matches('-').to_string();
    // Relay ids cap at 64: truncate with a hash of the full site key so two
    // long keys sharing a prefix still get different ids.
    if s.len() <= 64 { return s; }
    format!("{}-{}", &s[..55], slug_hash(site))
}

fn slug_hash(site: &str) -> String {
    let mut h: u64 = 14_695_981_039_346_656_037;
    for b in site.bytes() { h ^= b as u64; h = h.wrapping_mul(1_099_511_628_211); }
    format!("{h:08x}")[..8].to_string()
}

/// Tab slug per site, collision-free: `muse@a.b`, `muse@a-b` and `muse@a_b`
/// all slug to `muse-a-b`, and a shared slug would cross-route two sites'
/// tabs/families/browsers in every slug-keyed map. Colliding sites get a
/// deterministic hash suffix of their full key; the rest keep the plain slug
/// (existing tab ids stay stable).
pub fn unique_site_slugs<'a>(sites: impl Iterator<Item = &'a str>) -> Vec<(String, String)> {
    let sites: Vec<&str> = sites.collect();
    let mut counts: std::collections::HashMap<String, usize> = Default::default();
    for site in &sites { *counts.entry(site_slug(site)).or_default() += 1; }
    let mut used: std::collections::HashSet<String> = Default::default();
    sites.iter().map(|site| {
        let base = site_slug(site);
        let slug = if counts[&base] > 1 || used.contains(&base) {
            let stem: String = base.chars().take(55).collect();
            let mut cand = format!("{stem}-{}", slug_hash(site));
            let mut n = 2;
            while used.contains(&cand) { cand = format!("{stem}-{}-{n}", slug_hash(site)); n += 1; }
            cand
        } else { base };
        used.insert(slug.clone());
        (site.to_string(), slug)
    }).collect()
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
        assert_eq!(c.heartbeat_seconds(), 60, "explicit heartbeatSeconds respected");
        assert_eq!(Config::default().heartbeat_seconds(), 15, "page heartbeat default 15s");
        let off: Config = serde_yaml::from_str("heartbeatSeconds: 0\n").unwrap();
        assert_eq!(off.heartbeat_seconds(), 0, "0 disables page heartbeat");
        assert_eq!(c.prevent_sleep, Some(true));
        assert_eq!(c.web.as_ref().and_then(|w| w.port), Some(3220));
        assert_eq!(c.sites(), vec!["hark".to_string(), "muse".to_string()]);
        // browser_id_for appends this machine's name (COMPUTERNAME, else HOSTNAME) to a bare product name.
        let host = machine_name();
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
        // Case folds everywhere; empty names mean "unnamed", not browser "".
        assert_eq!(expand_browser_id("Edge-Dell"), "edge-dell");
        assert_eq!(expand_browser_id(" VIVALDI "), format!("vivaldi-{host}"));
        let empty: Config = serde_yaml::from_str("defaultBrowser: '  '\ntabs:\n  muse: muse\n").unwrap();
        assert_eq!(empty.browser_id_for("muse"), None);
        assert_eq!(empty.browser_id_for("muse@"), None);
        assert_eq!(c.browser_id_for("muse@Edge-5"), Some("edge-5".to_string()));
        assert!(valid_browser_id("vivaldi-dell") && valid_browser_id("116.vivaldi"));
        assert!(!valid_browser_id("") && !valid_browser_id("-x") && !valid_browser_id("a b") && !valid_browser_id("a/b"));
        assert!(valid_family("muse") && valid_family("hark") && !valid_family("chatgpt"));
        // Slug collisions get distinct deterministic ids; plain sites keep theirs.
        let slugs = unique_site_slugs(["muse@a.b", "muse@a-b", "muse@a_b", "hark"].into_iter());
        let ids: Vec<&str> = slugs.iter().map(|(_, s)| s.as_str()).collect();
        assert_eq!(ids.iter().collect::<std::collections::HashSet<_>>().len(), 4, "{ids:?}");
        assert_eq!(ids[3], "hark");
        assert!(ids[..3].iter().all(|s| s.starts_with("muse-a-b-") && s.len() <= 64));
        assert_eq!(slugs, unique_site_slugs(["muse@a.b", "muse@a-b", "muse@a_b", "hark"].into_iter()), "deterministic");
        assert!(site_slug(&format!("muse@{}", "x".repeat(100))).len() <= 64);
    }


    #[test]
    fn old_config_with_dead_sections_still_parses_and_warns() {
        // Pre-cleanup config.yaml (dead sections + an unknown future key): unknown-field tolerance must keep
        // it parsing with live fields intact, and every dead key must earn exactly one startup warning.
        let text =
            "relay: http://127.0.0.1:19988\n\
             tabs:\n  hark: hark\n\
             driver: cdp\ncdp:\n  port: 9333\n\
             remoteAccess:\n  keys:\n    - { id: k1, label: b, key: aaaa, createdAt: 1 }\n\
             remotes:\n  - { node: n1, name: c, addr: 192.168.1.5:3220, key: bbbb, addedAt: 2 }\n\
             browsers:\n  helium-this-computer:\n    connect: false\n\
             defaultTask:\n  site: hark\n  name: Main chat\n\
             channels:\n  console:\n    enabled: true\n  feishu:\n    enabled: false\n    appId: cli_xxx\n    appSecret: xxx\n\
             notify:\n  enabled: true\n  pollMs: 20000\n\
             web:\n  enabled: false\n  releaseRepo: iiwu/agent-browse-bridge\n  port: 3220\n\
             someFutureKey: true\n";
        let c: Config = serde_yaml::from_str(text).expect("old config still parses");
        assert_eq!(c.sites(), vec!["hark".to_string()]);
        assert_eq!(c.web.as_ref().and_then(|w| w.port), Some(3220));
        let w = dead_key_warnings(text);
        assert_eq!(w.len(), 9, "one warning per dead key: {w:?}");
        for key in ["browsers", "channels", "notify", "defaultTask", "web.enabled", "web.releaseRepo", "cdp", "remoteAccess", "remotes"] {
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
