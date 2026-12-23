//! Federation: this hub drives sites on other hubs (and, when it has issued access keys, is driven by them).
//!
//! One trust model: directed remote access. The controlled node issues a per-controller key as a link
//! (`http://host:port/#remote=<key>&node=<id>`); the controller pastes the link once and stores addr+key
//! in config.yaml `remotes`. Direction is one-way — holding a node's key grants nothing back. (The old
//! symmetric PIN pairing was removed in v0.3.61: `.runtime/peers.json` is no longer read, so nodes that
//! only ever PIN-paired must re-add each other by access link.)
//!
//! Site keys grow a node suffix: `muse@helium` here, `muse@helium@<nodeId>` on the peer. `family_of`/`browser_of`
//! read only the first `@`, so the local key is unchanged; `node_of` reads the last one.
use crate::config::{Config, RemoteKeyCfg, RemoteNodeCfg};
use anyhow::{anyhow, bail, Result};
use parking_lot::Mutex;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub struct Federate {
    pub node: Mutex<NodeInfo>,
    /// Directed remotes this hub controls (config.yaml `remotes`).
    remotes: Mutex<Vec<RemoteNodeCfg>>,
    /// Access keys this hub issued to its controllers (config.yaml `remoteAccess.keys`).
    access_keys: Mutex<Vec<RemoteKeyCfg>>,
    cfg_path: Mutex<Option<PathBuf>>,
    http: reqwest::Client,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NodeInfo {
    pub id: String,
    pub name: String,
}

pub(crate) fn rand_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    rand::rngs::OsRng.fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn now_ms() -> i64 { chrono::Local::now().timestamp_millis() }

impl Federate {
    /// Load (or create) the node id under `<root>/.runtime/`. (A legacy `peers.json` there is
    /// left untouched but no longer read — PIN pairing was removed in v0.3.61.)
    pub fn load(root: &std::path::Path) -> Result<Arc<Self>> {
        let dir = root.join(".runtime");
        std::fs::create_dir_all(&dir)?;
        let id_path = dir.join("node.id");
        let id = match std::fs::read_to_string(&id_path) { Ok(s) if s.trim().len() >= 8 => s.trim().to_string(), _ => { let id = rand_hex(8); std::fs::write(&id_path, &id)?; id } };
        let name = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")).unwrap_or_else(|_| "node".into());
        Ok(Arc::new(Federate {
            node: Mutex::new(NodeInfo { id, name }),
            remotes: Mutex::new(Vec::new()),
            access_keys: Mutex::new(Vec::new()),
            cfg_path: Mutex::new(None),
            http: reqwest::Client::builder().connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(20)).build()?,
        }))
    }

    pub fn node_info(&self) -> NodeInfo { self.node.lock().clone() }

    /// Suffix a local site key gets on peers: `<site>@<nodeId>`.
    /// Always two `@` on the wire so peers can tell node from browser: `muse` -> `muse@@node`, `muse@helium` -> `muse@helium@node`.
    pub fn qualify(site: &str, node: &str) -> String { if site.contains('@') { format!("{site}@{node}") } else { format!("{site}@@{node}") } }

    /// Every node this hub can drive (config.yaml `remotes`), sorted by name for routing/status/events.
    pub fn remotes(&self) -> Vec<RemoteNodeCfg> {
        let mut v = self.remotes.lock().clone();
        v.sort_by(|a, b| a.name.cmp(&b.name));
        v
    }
    pub fn access_keys(&self) -> Vec<RemoteKeyCfg> { self.access_keys.lock().clone() }

    fn remote_by_node(&self, node: &str) -> Option<RemoteNodeCfg> { self.remotes.lock().iter().find(|r| r.node == node).cloned() }

    /// Load directed-access state from config (startup, and after a console config save).
    pub fn init_remote(&self, cfg: &Config, cfg_path: PathBuf) {
        *self.remotes.lock() = cfg.remotes.clone().unwrap_or_default().into_iter()
            .filter(|r| !r.node.trim().is_empty() && !r.key.trim().is_empty()).collect();
        *self.access_keys.lock() = cfg.remote_access.clone().unwrap_or_default().keys.into_iter()
            .filter(|k| !k.key.trim().is_empty()).collect();
        *self.cfg_path.lock() = Some(cfg_path);
    }

    /// Persist remotes + access keys back into config.yaml, preserving every other key. The file
    /// is rewritten as YAML (comments are lost, same as a console config save).
    fn persist_remote(&self) -> Result<()> {
        let path = self.cfg_path.lock().clone().ok_or_else(|| anyhow!("config path unknown"))?;
        let text = std::fs::read_to_string(&path).unwrap_or_default();
        let mut root: serde_yaml::Value = serde_yaml::from_str(&text).unwrap_or(serde_yaml::Value::Mapping(Default::default()));
        if !matches!(root, serde_yaml::Value::Mapping(_)) { root = serde_yaml::Value::Mapping(Default::default()); }
        let map = root.as_mapping_mut().unwrap();
        let keys = self.access_keys.lock().clone();
        if keys.is_empty() { map.remove("remoteAccess"); }
        else { map.insert("remoteAccess".into(), serde_yaml::to_value(crate::config::RemoteAccessCfg { keys })?); }
        let remotes = self.remotes.lock().clone();
        if remotes.is_empty() { map.remove("remotes"); }
        else { map.insert("remotes".into(), serde_yaml::to_value(&remotes)?); }
        std::fs::write(&path, serde_yaml::to_string(&root)?)?;
        Ok(())
    }

    /// Issue a fresh access key for one controller (label = which machine). 32 bytes from the OS RNG.
    pub fn create_access_key(&self, label: &str) -> Result<RemoteKeyCfg> {
        let k = RemoteKeyCfg { id: rand_hex(8), label: label.trim().to_string(), key: rand_hex(32), created_at: now_ms() };
        self.access_keys.lock().push(k.clone());
        if let Err(e) = self.persist_remote() { self.access_keys.lock().retain(|x| x.id != k.id); return Err(e); }
        Ok(k)
    }
    pub fn revoke_access_key(&self, id: &str) -> Result<bool> {
        let before = self.access_keys.lock().clone();
        self.access_keys.lock().retain(|x| x.id != id);
        if self.access_keys.lock().len() == before.len() { return Ok(false); }
        if let Err(e) = self.persist_remote() { *self.access_keys.lock() = before; return Err(e); }
        Ok(true)
    }
    /// Rotate: same id/label, new secret — links already handed out stop working immediately.
    pub fn rotate_access_key(&self, id: &str) -> Result<Option<RemoteKeyCfg>> {
        let before = self.access_keys.lock().clone();
        let out = {
            let mut keys = self.access_keys.lock();
            match keys.iter_mut().find(|x| x.id == id) {
                Some(k) => { k.key = rand_hex(32); k.created_at = now_ms(); Some(k.clone()) }
                None => None,
            }
        };
        if out.is_some() {
            if let Err(e) = self.persist_remote() { *self.access_keys.lock() = before; return Err(e); }
        }
        Ok(out)
    }

    /// Add or update a directed remote (keyed by node id: re-adding refreshes addr/key, never duplicates).
    /// Returns true when an existing entry was updated.
    pub fn upsert_remote(&self, r: RemoteNodeCfg) -> Result<bool> {
        let before = self.remotes.lock().clone();
        let existed = {
            let mut v = self.remotes.lock();
            match v.iter_mut().find(|x| x.node == r.node) {
                Some(x) => { let seen = x.last_seen; *x = r; x.last_seen = seen; true }
                None => { v.push(r); false }
            }
        };
        if let Err(e) = self.persist_remote() { *self.remotes.lock() = before; return Err(e); }
        Ok(existed)
    }
    pub fn remove_remote(&self, node: &str) -> Result<bool> {
        let before = self.remotes.lock().clone();
        self.remotes.lock().retain(|x| x.node != node);
        if self.remotes.lock().len() == before.len() { return Ok(false); }
        if let Err(e) = self.persist_remote() { *self.remotes.lock() = before; return Err(e); }
        Ok(true)
    }
    pub fn update_remote_addr(&self, node: &str, addr: &str) -> Result<bool> {
        let addr = normalize_addr(addr)?;
        let before = self.remotes.lock().clone();
        let found = match self.remotes.lock().iter_mut().find(|x| x.node == node) {
            Some(x) => { x.addr = addr; true }
            None => false,
        };
        if found {
            if let Err(e) = self.persist_remote() { *self.remotes.lock() = before; return Err(e); }
        }
        Ok(found)
    }

    /// Constant-time credential checks. An empty presented/stored credential never matches.
    pub fn remote_key_matches(&self, presented: &str) -> bool {
        !presented.is_empty() && self.access_keys.lock().iter().any(|k| ct_eq(&k.key, presented))
    }

    fn note_seen(&self, node: &str) {
        if let Some(r) = self.remotes.lock().iter_mut().find(|r| r.node == node) { r.last_seen = Some(now_ms()); }
    }

    /// Call a remote node's API with its access key. `path` is under /api/.
    pub async fn call(&self, node: &str, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
        self.call_timeout(node, method, path, body, None).await
    }

    /// `ask` runs a whole page round trip (minutes); everything else is a quick read.
    pub async fn call_timeout(&self, node: &str, method: &str, path: &str, body: Option<Value>, timeout: Option<Duration>) -> Result<Value> {
        let peer = self.remote_by_node(node).ok_or_else(|| anyhow!("remote {node} not added"))?;
        let url = format!("http://{}/api/{}", peer.addr, path);
        let mut rb = self.http.request(reqwest::Method::from_bytes(method.as_bytes())?, &url).header("User-Agent", "agent-bridge-fed").bearer_auth(&peer.key);
        if let Some(b) = body { rb = rb.json(&b); }
        let mut rb = rb; if let Some(t) = timeout { rb = rb.timeout(t); }
        let resp = rb.send().await.map_err(|e| anyhow!("remote {} unreachable: {e}", peer.name))?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() { bail!("peer {}: {} {}", peer.name, status, text.chars().take(300).collect::<String>()); }
        self.note_seen(node);
        serde_json::from_str(&text).map_err(|e| anyhow!("remote {}: bad json: {e}", peer.name))
    }

    /// GET a binary response from a remote node (attachment download): (content-type, bytes) verbatim.
    pub async fn call_bytes(&self, node: &str, path: &str) -> Result<(String, Vec<u8>)> {
        let peer = self.remote_by_node(node).ok_or_else(|| anyhow!("remote {node} not added"))?;
        let url = format!("http://{}/api/{}", peer.addr, path);
        let resp = self.http.get(&url).header("User-Agent", "agent-bridge-fed").bearer_auth(&peer.key)
            .timeout(Duration::from_secs(180)).send().await.map_err(|e| anyhow!("remote {} unreachable: {e}", peer.name))?;
        let status = resp.status();
        let mime = resp.headers().get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("application/octet-stream").to_string();
        let bytes = resp.bytes().await.map_err(|e| anyhow!("remote {}: {e}", peer.name))?.to_vec();
        if !status.is_success() { bail!("peer {}: {} {}", peer.name, status, String::from_utf8_lossy(&bytes).chars().take(300).collect::<String>()); }
        self.note_seen(node);
        Ok((mime, bytes))
    }

    /// Reach a node we do not control yet (verifying an access link before storing it).
    pub async fn call_probe(&self, addr: &str, method: &str, path: &str, body: Option<Value>, token: Option<&str>) -> Result<(u16, Value)> {
        let url = format!("http://{}/api/{}", normalize_addr(addr)?, path);
        let mut rb = self.http.request(reqwest::Method::from_bytes(method.as_bytes())?, &url).header("User-Agent", "agent-bridge-fed");
        if let Some(t) = token { rb = rb.bearer_auth(t); }
        if let Some(b) = body { rb = rb.json(&b); }
        let resp = rb.send().await.map_err(|e| anyhow!("unreachable: {e}"))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.unwrap_or_default();
        let v = serde_json::from_str(&text).unwrap_or(json!({ "raw": text }));
        Ok((status, v))
    }
}

/// Accept `host:port`, `http://host:port/`, or a bare host (port defaults to 3220).
pub fn normalize_addr(addr: &str) -> Result<String> {
    let a = addr.trim().trim_end_matches('/').to_string();
    let a = a.strip_prefix("http://").or_else(|| a.strip_prefix("https://")).unwrap_or(&a).to_string();
    let a = a.split('/').next().unwrap_or("").to_string();
    if a.is_empty() { bail!("address required"); }
    if !a.contains(':') { return Ok(format!("{a}:3220")); }
    // An IPv6 literal in brackets: [::1]:3220 — the port is after ']'.
    if a.starts_with('[') { if !a.contains("]:") { return Ok(format!("{a}:3220")); } return Ok(a); }
    if a.matches(':').count() > 1 { return Ok(format!("{a}:3220")); }
    Ok(a)
}

/// The node segment of a site key (`muse@helium@abc` -> `abc`), None when it is local.
pub fn node_of(site: &str) -> Option<&str> {
    // A local key has at most one `@` (site@browser); a federated one has exactly two (site@browser@node or site@@node).
    if site.matches('@').count() < 2 { return None; }
    Some(site.rsplit('@').next().unwrap_or(""))
}

/// Strip the node segment: `muse@helium@abc` -> `muse@helium`.
pub fn unqualify(site: &str) -> &str {
    if site.matches('@').count() < 2 { return site; }
    let i = site.rfind('@').unwrap_or(0);
    let local = &site[..i];
    // `muse@@node` was `muse` locally (no browser segment): drop the empty segment.
    match local.strip_suffix('@') { Some(s) if !s.contains('@') => s, _ => local }
}

/// Constant-time string equality for credentials (lengths are not secret here: keys are fixed-size hex).
pub fn ct_eq(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() || a.len() != b.len() { return false; }
    let mut diff = 0u8;
    for (x, y) in a.bytes().zip(b.bytes()) { diff |= x ^ y; }
    diff == 0
}

/// A parsed directed-access link: `http://host:port/#remote=<key>&node=<id>&name=<name>`.
#[derive(Debug, Clone, PartialEq)]
pub struct RemoteLink { pub addr: String, pub key: String, pub node: Option<String>, pub name: Option<String> }

pub fn parse_remote_link(link: &str) -> Result<RemoteLink> {
    let link = link.trim();
    if link.is_empty() { bail!("链接为空"); }
    let (before_frag, frag) = match link.split_once('#') { Some((a, b)) => (a, b), None => (link, "") };
    let (authority, query) = match before_frag.split_once('?') { Some((a, b)) => (a, b), None => (before_frag, "") };
    let params = |s: &str| -> HashMap<String, String> {
        s.split('&').filter_map(|kv| kv.split_once('=')).map(|(k, v)| (k.to_string(), pct_decode(v))).collect()
    };
    let mut p = params(query);
    p.extend(params(frag)); // fragment wins (that is where generated links put the key)
    let key = p.get("remote").cloned().unwrap_or_default();
    if key.trim().len() < 16 { bail!("链接里没有有效的 remote 密钥（请粘贴被控端生成的完整访问链接）"); }
    let addr = normalize_addr(authority)?;
    Ok(RemoteLink {
        addr,
        key: key.trim().to_string(),
        node: p.get("node").filter(|v| !v.trim().is_empty()).cloned(),
        name: p.get("name").filter(|v| !v.trim().is_empty()).cloned(),
    })
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes(); let mut out = Vec::new(); let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match u8::from_str_radix(&s[i + 1..i + 3], 16) {
                Ok(v) => { out.push(v); i += 3; }
                Err(_) => { out.push(b'%'); i += 1; }
            },
            b'+' => { out.push(b' '); i += 1; }
            c => { out.push(c); i += 1; }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Build the access link a controller pastes (or a browser opens). `host` may carry its own port.
pub fn remote_link(host: &str, port: u16, key: &str, node: &NodeInfo) -> String {
    let host = host.trim().trim_end_matches('/');
    let authority = if host.contains(':') && !host.ends_with(']') { host.to_string() } else { format!("{host}:{port}") };
    format!("http://{authority}/#remote={key}&node={}&name={}", node.id, pct_encode(&node.name))
}

fn pct_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() { match b { b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => out.push(b as char), _ => out.push_str(&format!("%{b:02X}")) } }
    out
}

/// Best-effort LAN address candidates for the link host field (the user can edit it before copying).
/// A UDP "connect" picks the outbound interface without sending anything.
pub fn lan_hosts() -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    if let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(a) = sock.local_addr() { out.push(a.ip().to_string()); }
        }
    }
    if let Ok(name) = std::env::var("COMPUTERNAME").or_else(|_| std::env::var("HOSTNAME")) {
        if !name.trim().is_empty() && !out.contains(&name) { out.push(name); }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn keys() {
        assert_eq!(node_of("muse"), None);
        assert_eq!(node_of("muse@helium"), None);
        assert_eq!(node_of("muse@helium@abc"), Some("abc"));
        assert_eq!(unqualify("muse@helium@abc"), "muse@helium");
        assert_eq!(unqualify("muse@helium"), "muse@helium");
        assert_eq!(unqualify("hark"), "hark");
        assert_eq!(Federate::qualify("hark", "abc"), "hark@@abc");
        assert_eq!(Federate::qualify("muse@helium", "abc"), "muse@helium@abc");
        assert_eq!(node_of(&Federate::qualify("hark", "abc")), Some("abc"));
        assert_eq!(unqualify(&Federate::qualify("muse", "abc")), "muse");
        assert_eq!(unqualify("hark@@abc"), "hark");
        assert_eq!(node_of("hark@@abc"), Some("abc"));
        assert_eq!(unqualify("muse@@abc"), "muse");
    }
    #[test]
    fn remote_link_round_trip_and_rejects() {
        let node = NodeInfo { id: "abc123".into(), name: "DELL PC".into() };
        let link = remote_link("192.168.1.5", 3220, &"k".repeat(64), &node);
        let p = parse_remote_link(&link).unwrap();
        assert_eq!(p.addr, "192.168.1.5:3220");
        assert_eq!(p.key.len(), 64);
        assert_eq!(p.node.as_deref(), Some("abc123"));
        assert_eq!(p.name.as_deref(), Some("DELL PC"));
        // Host with its own port, bare host (default port), query form.
        assert_eq!(parse_remote_link(&format!("http://nas:4000/#remote={}", "x".repeat(32))).unwrap().addr, "nas:4000");
        assert_eq!(parse_remote_link(&format!("http://nas/#remote={}", "x".repeat(32))).unwrap().addr, "nas:3220");
        assert!(parse_remote_link("http://192.168.1.5:3220/").is_err());
        assert!(parse_remote_link("http://192.168.1.5:3220/#remote=short").is_err());
        assert!(parse_remote_link("").is_err());
        assert!(parse_remote_link(&format!("http://h:1/#token={}", "x".repeat(64))).is_err(), "console token link is not a remote link");
    }
    #[test]
    fn ct_eq_never_matches_empty() {
        assert!(ct_eq("abcd", "abcd"));
        assert!(!ct_eq("abcd", "abce"));
        assert!(!ct_eq("", ""));
        assert!(!ct_eq("abcd", ""));
        assert!(!ct_eq("", "abcd"));
        assert!(!ct_eq("abc", "abcd"));
    }
    #[test]
    fn addrs() {
        assert_eq!(normalize_addr("192.168.1.5:3220").unwrap(), "192.168.1.5:3220");
        assert_eq!(normalize_addr("http://192.168.1.5:3220/").unwrap(), "192.168.1.5:3220");
        assert_eq!(normalize_addr("192.168.1.5").unwrap(), "192.168.1.5:3220");
        assert_eq!(normalize_addr("[::1]:3221").unwrap(), "[::1]:3221");
        assert_eq!(normalize_addr("fe80::1").unwrap(), "fe80::1:3220");
    }
}
