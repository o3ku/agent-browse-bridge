//! Shared data model — mirrors src/adapters/types.ts. Every doc comment on the TS side applies here.
use chrono::Datelike;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// A site is addressed per browser: `hark` / `muse` (the default browser) or `hark@firefox` when the same site is
/// also driven in a second browser. The part before `@` picks the adapter's DOM rules; the whole key is what
/// bindings, locks, tabs and the console use.
pub type SiteId = String;

pub fn family_of(site: &str) -> &str {
    site.split('@').next().unwrap_or(site)
}

pub fn browser_of(site: &str) -> Option<&str> {
    site.split_once('@').map(|(_, b)| b)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Task {
    pub id: String,
    pub name: String,
    pub kind: TaskKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TaskKind {
    Main,
    Project,
    Side,
}

/// A pending authorization on the page (only while the agent waits for the user).
/// Field names are camelCase on the wire (page scripts and the console both use them) — without the rename every
/// approval silently failed to deserialise and the console never showed a choice.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalRequest {
    pub kind: ApprovalKind,
    pub message_id: String,
    pub summary: String,
    pub options: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected: Option<String>,
    pub yes_option: String,
    pub no_option: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ApprovalKind {
    Approval,
    Choice,
}

/// Page state sampled while waiting for a reply (src/adapters/types.ts PageState).
#[derive(Debug, Clone, Default)]
pub struct PageState {
    pub url: String,
    /// The THIS-round user message is in history: after the ask boundary
    /// (or matching the sent message id), never an older same-text one.
    pub saw_user: bool,
    pub after_user: String,
    pub len: usize,
    pub busy: bool,
    /// Pending card of this round only (after the new user message,
    /// unselected); a selected/history card never interrupts an ask.
    pub approval: Option<ApprovalRequest>,
    /// History was fetched fresh for THIS sample (issue #13 item 4).
    /// A cached/429-stale history repeats byte-identical samples:
    /// wait_reply may update its partial from them but must never
    /// count them as quiet polls or judge completion on them.
    pub fresh: bool,
    /// Activity (busy/idle) was actually read for this sample. An
    /// activity error is UNKNOWN, not idle: treating it as idle let
    /// a failed probe complete a reply that was still generating.
    pub activity_known: bool,
    /// Transcript signature computed in the same eval (send confirmation used to pay a second eval for it).
    pub sig: String,
    /// Last history message id + history length in this snapshot: the
    /// boundary a following ask round is delimited by.
    pub tail_id: Option<String>,
    pub count: usize,
}

impl PageState {
    pub fn boundary(&self) -> AskBoundary {
        AskBoundary { tail_id: self.tail_id.clone(), count: self.count }
    }
}

/// Pre-send history boundary for one ask round (issue #12 review):
/// everything at or before `tail_id` is previous rounds, however
/// identical its text. `count` disambiguates a duplicated tail id in
/// an untruncated snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AskBoundary {
    pub tail_id: Option<String>,
    pub count: usize,
}

/// The pending card rule shared by ask, decide, MCP card lookup and
/// the console transcript (issue #12 item 6): the LAST card in scope,
/// only while unselected, and only while no user message follows it.
/// A user message after the card means the conversation moved to a
/// new round — the unselected card is cross-round expired, however
/// the assistant answered afterwards. An earlier unselected card
/// behind a selected later one is not pending either.
pub fn pending_card<'a>(msgs: impl Iterator<Item = &'a TranscriptMessage>) -> Option<ApprovalRequest> {
    let msgs: Vec<&TranscriptMessage> = msgs.collect();
    let (idx, card) = msgs.iter().enumerate().rev()
        .find_map(|(i, m)| m.approval.as_ref().map(|c| (i, c)))?;
    if card.selected.is_some() { return None; }
    if msgs[idx + 1..].iter().any(|m| m.role == "user") { return None; }
    Some(card.clone())
}

/// Reply state for one ask round, delimited by message identity, not
/// text: only messages after `boundary` can be this round; within
/// them the sent message id wins, else the first matching user
/// message. Until that user message appears (history lagging behind
/// the send), nothing accumulates — no reply text, no partial, no
/// card — so a busy->idle flap over the old snapshot, or a timeout,
/// can never return a previous round's reply. `boundary: None` is
/// the pre-send baseline read itself (whole history in scope).
pub fn state_after(
    msgs: &[TranscriptMessage],
    user_text: &str,
    boundary: Option<&AskBoundary>,
    sent_id: Option<&str>,
) -> (bool, String, usize, Option<ApprovalRequest>) {
    let start = match boundary {
        None => 0,
        Some(b) => match &b.tail_id {
            // Empty baseline history: everything present is new.
            None if b.count == 0 => 0,
            None => msgs.len(),
            Some(tail) => {
                if b.count > 0 && b.count <= msgs.len() && &msgs[b.count - 1].id == tail {
                    b.count
                } else if let Some(p) = msgs.iter().rposition(|m| &m.id == tail) {
                    p + 1
                } else {
                    // Boundary not in this snapshot (lagging/truncated
                    // history): prove nothing rather than guess.
                    msgs.len()
                }
            }
        },
    };
    // Issue #13 A: boundary tail slid out of the history window
    // (start == len) but the sent id itself is still in the window:
    // locate this round by id over the whole window instead of
    // never claiming it. Without a sent id there is no proof the
    // matching text is this round, so the boundary still gates.
    let sent = sent_id.filter(|sid| !sid.is_empty());
    let slice_start = if start >= msgs.len() {
        match sent.and_then(|sid| msgs.iter().position(|m| m.role == "user" && m.id == sid)) {
            Some(p) => p,
            None => msgs.len(),
        }
    } else { start };
    let slice = &msgs[slice_start..];
    // Issue #12 item 4: a known sent id is the ONLY identity for this
    // round — if it has not appeared yet, history is lagging and
    // nothing counts; never fall back to text, or a browser-side
    // "please continue now" would adopt the hub's "please continue"
    // round (and its reply) before the hub message even lands.
    // Without an id, only a normalized FULL-text equality counts:
    // substring (contains) matching adopted similar-but-other rounds.
    let needle = user_text.split_whitespace().collect::<Vec<_>>().join(" ");
    let user_idx = match sent {
        Some(sid) => slice.iter().position(|m| m.role == "user" && m.id == sid),
        None => slice.iter().position(|m| {
            m.role == "user" && !needle.is_empty()
                && m.text.split_whitespace().collect::<Vec<_>>().join(" ") == needle
        }),
    };
    let Some(user_idx) = user_idx else { return (false, String::new(), 0, None) };
    let rest: Vec<&TranscriptMessage> = slice[user_idx + 1..].iter().take_while(|r| r.role != "user").collect();
    let after = rest.iter().map(|r| r.text.as_str()).collect::<Vec<_>>().join(" ");
    let len = slice[user_idx].text.len() + rest.iter().map(|r| r.text.len()).sum::<usize>();
    // Issue #12 A: expiry evidence ("a user message follows the
    // card") lives AFTER the truncated rest, so pending_card(rest)
    // alone resurrects cross-round cards decide would reject. The
    // card must be inside this round AND still pending over the
    // whole history (same id).
    let approval = pending_card(rest.iter().copied()).filter(|card| {
        pending_card(msgs.iter()).is_some_and(|p| p.message_id == card.message_id)
    });
    (true, direct_links(after.trim()), len, approval)
}

/// What each site instance is doing right now (Activity).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Activity {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub busy: bool,
    /// False = busy/idle is NOT actually known for the addressed
    /// session (e.g. muse bound to a thread the page is not showing
    /// and no recent per-session delta): `busy=false` then means
    /// "unknown", never "idle" — completion must not count it as
    /// quiet (activity_known=false in PageState). Default (no data
    /// at all) is unknown; only a real probe sets known=true.
    #[serde(default = "default_true")]
    pub known: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
    /// Diagnostics (muse): the gateway link as the page reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connected: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaiting: Option<String>,
}
fn default_true() -> bool { true }
impl Default for Activity {
    fn default() -> Self { Activity { text: String::new(), busy: false, known: false, blocked: None, connection_state: None, connected: None, awaiting: None } }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attachment {
    pub name: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub href: Option<String>,
    /// Data-URL thumbnail for images (the page draws it on a canvas: blob: and cookie-gated http: sources
    /// cannot be loaded by the console directly).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thumb: Option<String>,
    /// muse: display label apart from the file name, the sandbox path the bytes are read from
    /// (gateway fs.raw/fs.thumbnail), and the site's own mime/size when it sent them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TranscriptMessage {
    pub id: String,
    pub role: String,
    #[serde(default)]
    pub text: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub html: String,
    #[serde(default)]
    pub time: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub date: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts: Option<i64>,
    #[serde(default)]
    pub attachments: Vec<Attachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval: Option<ApprovalRequest>,
    /// Message shape for the console: "" = ordinary message, "card" = document card (hark summary/artifact),
    /// "widget" = non-text card the console cannot render inline (muse/hark widget/letter/space iframe etc.),
    /// degraded to a title placeholder. Choice/approval need no kind: the approval field already carries them.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub kind: String,
    /// Card/widget title (kind == "card" | "widget"); empty otherwise.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub title: String,
    /// Existing reactions on this message, as short display strings (e.g. "❤️", "👍 2"), muse only for now.
    /// Wire name is `reactions`; omitted when empty so ordinary messages keep their old shape.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reactions: Vec<String>,
    /// Summary of the message this one replies to / quotes (plain text, truncated hub-side), when the page
    /// marks one explicitly. Wire name is `replyTo` (camelCase like approval's fields); omitted when absent.
    #[serde(default, rename = "replyTo", skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
}

/// Kind whitelist for page-reported message shapes: anything else degrades to an ordinary message.
pub fn clean_kind(kind: &str) -> String {
    match kind.trim() {
        "card" | "widget" => kind.trim().to_string(),
        _ => String::new(),
    }
}

/// Page-reported reactions are untrusted display strings: trim, unwrap tracker links, drop empties and
/// duplicates, cap count and length so a misread container cannot flood the console.
pub fn clean_reactions(raw: Vec<String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for r in raw {
        let r: String = direct_links(r.trim()).chars().take(64).collect();
        let r = r.trim().to_string();
        if !r.is_empty() && !out.contains(&r) {
            out.push(r);
        }
        if out.len() >= 12 {
            break;
        }
    }
    out
}

/// Quoted/replied-to summary: one line, tracker links unwrapped, truncated; empty means no quote.
pub fn clean_reply_to(raw: Option<String>) -> Option<String> {
    let s = raw?;
    let s: String = direct_links(&s.split_whitespace().collect::<Vec<_>>().join(" ")).chars().take(300).collect();
    let s = s.trim().to_string();
    if s.is_empty() { None } else { Some(s) }
}

/// Initial-read estimate of whether older history may exist beyond the rows already in the DOM. Neither site
/// exposes a reliable "has older" flag, so this is a heuristic over the loaded row count and the transcript
/// scroller's geometry (reported by the page script): no rows or no scroll overflow means everything fits;
/// a handful of rows is below any plausible initial page batch, so it is the whole history; a batch-sized
/// row count with overflow means older rows may still be unloaded. `load_older` + session::older give the
/// exact answer once the user actually asks (no growth = no more), and the adapters remember an exhausted
/// head row so this estimate does not resurrect "load more" afterwards.
pub fn estimate_has_more_older(count: usize, scroll_top: f64, scroll_height: f64, client_height: f64) -> bool {
    if count == 0 {
        return false;
    }
    // No overflow: the whole transcript fits the viewport, there is nothing to scroll up into.
    if scroll_height > 0.0 && client_height > 0.0 && scroll_height <= client_height + 4.0 {
        return false;
    }
    // Below a plausible initial batch: assume the site handed us the whole history, wherever we are scrolled.
    if count < 12 {
        return false;
    }
    // Batch-sized and scrollable (scrolled down to the newest, or sitting at the top of a full batch).
    // Unknown geometry (page script found no scroller) keeps the batch-size guess rather than hiding history.
    scroll_height <= 0.0 || client_height <= 0.0 || scroll_top > 4.0 || scroll_height > client_height + 4.0
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Transcript {
    pub messages: Vec<TranscriptMessage>,
    pub has_more_older: bool,
}

/// A message fetched through the page's own session into a local temp file.
#[derive(Debug, Clone)]
pub struct DownloadedFile {
    pub path: std::path::PathBuf,
    pub file_name: String,
    pub mime: String,
}

/// The tracker options (src/tracker.ts).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackerOptions {
    pub poll_ms: u64,
    pub quiet_polls: u32,
    pub timeout_ms: u64,
}

impl Default for TrackerOptions {
    fn default() -> Self {
        Self { poll_ms: 3000, quiet_polls: 3, timeout_ms: 600_000 }
    }
}

/// hark's limit card repeats its own sentence twice and ends in button labels; keep the sentence once and append the
/// reset time when there is one ("Monthly resets Dec 18, 2026 at 12:08 PM").
pub fn dedupe_blocked(t: &str) -> String {
    let head = &t[..t.char_indices().nth(40).map(|(i, _)| i).unwrap_or(t.len())];
    let again = t[head.len()..].find(head).map(|i| i + head.len());
    let mut body = match again {
        Some(i) if i > 0 => t[..i].to_string(),
        _ => t.to_string(),
    };
    body = regex::Regex::new(r"(?i)\s*hark pro\s*$").unwrap().replace(&body, "").trim().to_string();
    static RESET: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| {
        regex::Regex::new(r"(?i)Monthly resets?\s*([A-Z][a-z]{2} \d{1,2}, \d{4}[\s\w:]*\d{1,2}:\d{2}\s*[AP]M)").unwrap()
    });
    if let Some(m) = RESET.find(t) {
        body.push('（');
        body.push_str(&regex::Regex::new(r"(?i)Monthly resets?\s*").unwrap().replace(m.as_str(), "重置于 ").to_string());
        body.push('）');
    }
    body.chars().take(240).collect()
}

/// muse wraps outgoing links in a tracker (https://l.meta.ai/?u=<url>&h=…): show and follow the destination instead.
/// Applied to all returned text, rich HTML, attachment names/hrefs and reply text.
pub fn direct_links(text: &str) -> String {
    static RE: once_cell::sync::Lazy<regex::Regex> = once_cell::sync::Lazy::new(|| {
        regex::Regex::new(r#"(?i)https?://l\.meta\.ai/\?u=([^&\s<>"')]+)(?:&[^\s<>"')]*)?"#).unwrap()
    });
    if !text.is_empty() && regex::Regex::new(r"(?i)l\.meta\.ai/?\?u=").unwrap().is_match(text) {
        return RE.replace_all(text, |caps: &regex::Captures| {
            let u = &caps[1];
            match percent_decode(u) {
                d if d.starts_with("http://") || d.starts_with("https://") => d,
                _ => caps[0].to_string(),
            }
        }).into_owned();
    }
    text.to_string()
}

/// Minimal percent-decoding (the relay only ever hands us ASCII URLs).
pub fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Clock time "h:mm AM/PM" (fmtClock).
pub fn fmt_clock(d: chrono::DateTime<chrono::Local>) -> String {
    d.format("%-I:%M %p").to_string()
}

/// "Dec 11" with the year when it is not the current one (fmtDate).
pub fn fmt_date(d: chrono::DateTime<chrono::Local>) -> String {
    let now = chrono::Local::now();
    if d.year() == now.year() { d.format("%b %-d").to_string() } else { d.format("%b %-d, %Y").to_string() }
}

/// Stable hash id: 64-bit FNV-1a over UTF-16 code units, base36. Was 32-bit (identical to the old TS hub);
/// widened because message ids are now hashes of the sites' native ids and a 32-bit space collides at
/// birthday scale (~65k messages) inside long transcripts. Console caches are versioned (tx9) for the change.
pub fn hash_id(s: &str) -> String {
    let mut h: u64 = 14_695_981_039_346_656_037;
    for u in s.encode_utf16() {
        h ^= u as u64;
        h = h.wrapping_mul(1_099_511_628_211);
    }
    to_base36(h)
}

fn to_base36(mut n: u64) -> String {
    const D: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    if n == 0 {
        return "0".into();
    }
    let mut out = Vec::new();
    while n > 0 {
        out.push(D[(n % 36) as usize]);
        n /= 36;
    }
    out.reverse();
    String::from_utf8(out).unwrap()
}

/// A task list per site (web API shape): tasks plus an optional error.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TaskListEntry {
    pub tasks: Vec<Task>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
}

pub type TaskList = BTreeMap<SiteId, TaskListEntry>;

/// Identity segment of a task URL: the id after `/thread/` (muse) or
/// `/project/` (hark), without query/fragment/trailing path.
pub fn url_identity(url: &str) -> Option<String> {
    for marker in ["/thread/", "/project/"] {
        if let Some(rest) = url.split(marker).nth(1) {
            let id = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
            if !id.is_empty() { return Some(id.to_string()); }
        }
    }
    None
}

/// Identity of a task from its URL, else from its id field when that id is
/// a real thread/project id (not the name, not a URL, not "main"). Older
/// extensions / cached refs may carry the id without a usable URL.
pub fn task_identity(task: &Task) -> Option<String> {
    if let Some(id) = task.url.as_deref().and_then(url_identity) { return Some(id); }
    let id = task.id.trim();
    if id.is_empty() || id == task.name || id == "main" { return None; }
    if let Some(x) = url_identity(id) { return Some(x); }
    if id.contains("://") || id.contains(char::is_whitespace) { return None; }
    Some(id.to_string())
}

/// Is this name just an unknown-identity placeholder (URL / thread/<id> /
/// bare uuid), never a display name worth adopting over a known one?
pub fn name_is_unknown(name: &str) -> bool {
    let n = name.trim();
    n.is_empty() || n.contains("://") || n.starts_with("thread/") || n.starts_with("project/")
        || (n.len() == 36 && n.chars().all(|c| c.is_ascii_hexdigit() || c == '-'))
}

/// Does the page's current task provably IS `task`? The console must never
/// show B's transcript under A's name, so this is strict:
/// - both URLs carry an identity: ids must match AND the page's readable
///   name must match the target (a stale name->URL mapping pointing at B
///   fails on the name even though the URL "matches" the mapping);
/// - target has no URL: exact name match only, and an ordinal duplicate
///   (`Name #2`) can never be proven by name alone;
/// - page name unknown (empty or the URL itself): identity must match.
pub fn page_task_matches(task: &Task, page: &Task) -> bool {
    // A side chat misresolved as kind=Main (empty/home URL) must not match
    // the Main page by kind alone: only the real Main chat matches Main.
    if task.kind == TaskKind::Main { return page.kind == TaskKind::Main && task.name == "Main chat"; }
    if page.kind == TaskKind::Main { return false; }
    let base = strip_ordinal(&task.name);
    let ordinal = base != task.name;
    // Unknown name forms: empty, the URL itself, or just the URL identity
    // (hark falls back to the project uuid when its name heuristic misses,
    // e.g. a Chinese project name — that uuid must not read as a real name
    // and veto an identity match).
    let page_id0 = task_identity(page);
    let page_name_known = !name_is_unknown(&page.name)
        && page.url.as_deref() != Some(page.name.as_str())
        && page_id0.as_deref() != Some(page.name.as_str());
    let name_ok = !page_name_known || page.name == task.name || page.name == base;
    let task_id = task_identity(task);
    let page_id = task_identity(page);
    match (task_id, page_id) {
        // Identity is authoritative; name is display only and may have been
        // renamed since the caller learned it.
        (Some(a), Some(b)) => a == b,
        (Some(_), None) => false,
        (None, _) => {
            if ordinal { return false; }
            if let (Some(tu), Some(pu)) = (&task.url, &page.url) {
                return tu.trim_end_matches('/') == pu.trim_end_matches('/') && name_ok;
            }
            page_name_known && page.name == task.name
        }
    }
}

fn strip_ordinal(name: &str) -> &str {
    if let Some((base, n)) = name.rsplit_once(" #") {
        if !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()) { return base; }
    }
    name
}

#[cfg(test)]
mod identity_tests {
    use super::*;
    fn task(name: &str, url: Option<&str>) -> Task {
        Task { id: name.into(), name: name.into(), kind: TaskKind::Side, url: url.map(String::from) }
    }
    #[test]
    fn page_identity_never_crosses_tasks() {
        let a = task("Fix Word doc", None);
        let page_b = task("Deploy Cloudflare", Some("https://muse.ai/thread/bbb"));
        assert!(!page_task_matches(&a, &page_b), "no-url target on another thread is not showing");
        let page_a = task("Fix Word doc", Some("https://muse.ai/thread/aaa"));
        assert!(page_task_matches(&a, &page_a));
        // Stale mapping: A name carrying B's URL, page really is B.
        let stale = task("Fix Word doc", Some("https://muse.ai/thread/bbb"));
        assert!(page_task_matches(&stale, &page_b), "identity is authoritative; a renamed chat still matches by id");
        let a_url = task("Fix Word doc", Some("https://muse.ai/thread/aaa?x=1"));
        assert!(page_task_matches(&a_url, &page_a));
        assert!(!page_task_matches(&a_url, &page_b));
        // Page name unreadable: identity alone decides.
        let unknown = task("https://muse.ai/thread/aaa", Some("https://muse.ai/thread/aaa"));
        assert!(page_task_matches(&a_url, &unknown));
        assert!(!page_task_matches(&a, &unknown), "unknown page + no target url proves nothing");
        // Ordinal duplicate: name alone insufficient, identity+base name ok.
        let dup = task("Fix Word doc #2", None);
        assert!(!page_task_matches(&dup, &page_a));
        let dup_url = task("Fix Word doc #2", Some("https://muse.ai/thread/aaa"));
        assert!(page_task_matches(&dup_url, &page_a));
        // Main.
        let main = Task { id: "main".into(), name: "Main chat".into(), kind: TaskKind::Main, url: None };
        assert!(!page_task_matches(&main, &page_a));
        assert!(page_task_matches(&main, &main));
        // Side chat misresolved as kind=Main (tab persisted url:''): never
        // matches the Main page, or its transcript renders under this name.
        let misresolved = Task { id: "".into(), name: "Deploy updated Cloudflare worker".into(), kind: TaskKind::Main, url: Some("".into()) };
        assert!(!page_task_matches(&misresolved, &main));
        // Hark uuid-as-name (name heuristic missed): identity decides.
        let hark = Task { id: "自动化测试".into(), name: "自动化测试".into(), kind: TaskKind::Project, url: Some("https://hark.com/project/34159f79-09bc-4a5a-91ff-ff86a2270eaa".into()) };
        let hark_page = Task { id: "34159f79-09bc-4a5a-91ff-ff86a2270eaa".into(), name: "34159f79-09bc-4a5a-91ff-ff86a2270eaa".into(), kind: TaskKind::Project, url: Some("https://hark.com/project/34159f79-09bc-4a5a-91ff-ff86a2270eaa".into()) };
        assert!(page_task_matches(&hark, &hark_page));
        let hark_other = Task { url: Some("https://hark.com/project/other".into()), ..hark_page.clone() };
        assert!(!page_task_matches(&hark, &hark_other));
        // Older extension / collapsed sidebar: page name is the raw URL and
        // the listed task carries only its id (no URL) — identity still binds.
        let listed = Task { id: "d2d0f334-1111-2222-3333-444444444444".into(), name: "Deploy updated Cloudflare worker".into(), kind: TaskKind::Side, url: None };
        let page = Task { id: "d2d0f334-1111-2222-3333-444444444444".into(), name: "https://muse.ai/thread/d2d0f334-1111-2222-3333-444444444444".into(), kind: TaskKind::Side, url: Some("https://muse.ai/thread/d2d0f334-1111-2222-3333-444444444444".into()) };
        assert!(page_task_matches(&listed, &page));
        assert!(name_is_unknown("thread/d2d0f334-1111-2222-3333-444444444444"));
        assert!(!name_is_unknown("Deploy updated Cloudflare worker"));
        assert_eq!(url_identity("https://hark.com/project/abc-123?x=1").as_deref(), Some("abc-123"));
        assert_eq!(url_identity("https://muse.ai/"), None);
    }
}

#[cfg(test)]
mod round_scope_tests {
    use super::*;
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

    #[test]
    fn sent_id_never_falls_back_to_text() {
        // Issue #12 item 4: boundary after a0; a browser-side similar
        // message + its reply land before the hub's own message does.
        let boundary = AskBoundary { tail_id: Some("a0".into()), count: 2 };
        let lagging = vec![
            msg("u0", "user", "earlier"), msg("a0", "assistant", "earlier reply"),
            msg("u-browser", "user", "please continue now"),
            msg("a-browser", "assistant", "browser reply"),
        ];
        let (saw, after, _, approval) = state_after(&lagging, "please continue", Some(&boundary), Some("u-hub"));
        assert!(!saw, "sent id absent: similar browser text must not be adopted");
        assert!(after.is_empty() && approval.is_none());
        // The hub message lands later: only ITS round counts, the
        // browser round before it is not merged in.
        let mut landed = lagging.clone();
        landed.push(msg("u-hub", "user", "please continue"));
        landed.push(msg("a-hub", "assistant", "hub reply"));
        let (saw, after, _, _) = state_after(&landed, "please continue", Some(&boundary), Some("u-hub"));
        assert!(saw);
        assert_eq!(after, "hub reply");
    }

    #[test]
    fn no_sent_id_requires_full_normalized_equality() {
        let boundary = AskBoundary { tail_id: Some("a0".into()), count: 2 };
        let similar = vec![
            msg("u0", "user", "earlier"), msg("a0", "assistant", "earlier reply"),
            msg("u-browser", "user", "please continue now"),
            msg("a-browser", "assistant", "browser reply"),
        ];
        let (saw, _, _, _) = state_after(&similar, "please continue", Some(&boundary), None);
        assert!(!saw, "substring/similar text is not this round");
        // Full equality after whitespace normalization counts.
        let exact = vec![
            msg("u0", "user", "earlier"), msg("a0", "assistant", "earlier reply"),
            msg("u1", "user", "please   continue\n"),
            msg("a1", "assistant", "reply"),
        ];
        let (saw, after, _, _) = state_after(&exact, "please continue", Some(&boundary), None);
        assert!(saw && after == "reply");
        // Empty sent id behaves as no id (text equality), not id match.
        let (saw, _, _, _) = state_after(&exact, "please continue", Some(&boundary), Some(""));
        assert!(saw);
    }

    #[test]
    fn ask_cross_round_card_not_awaiting_and_window_slide_claims_by_id() {
        // #12 A: card in this round, then a browser user message —
        // decide rejects it, ask must not report awaiting either.
        let boundary = AskBoundary { tail_id: Some("a0".into()), count: 1 };
        let crossed = vec![msg("a0", "assistant", "prev"),
            msg("u-hub", "user", "go"), card("c1", None),
            msg("u-browser", "user", "new question"), msg("a2", "assistant", "answer")];
        let (saw, _, _, approval) = state_after(&crossed, "go", Some(&boundary), Some("u-hub"));
        assert!(saw && approval.is_none(), "cross-round card must not be awaiting: {approval:?}");
        // Legit current card still awaiting.
        let current = vec![msg("a0", "assistant", "prev"),
            msg("u-hub", "user", "go"), card("c1", None)];
        let (_, _, _, approval) = state_after(&current, "go", Some(&boundary), Some("u-hub"));
        assert_eq!(approval.unwrap().message_id, "c1");
        // #13 A: boundary tail slid out of the window, sent id +
        // reply still inside — claim by id, keep partial.
        let slid = vec![msg("u-hub", "user", "go"), msg("a1", "assistant", "partial reply")];
        let gone = AskBoundary { tail_id: Some("a-gone".into()), count: 200 };
        let (saw, after, _, _) = state_after(&slid, "go", Some(&gone), Some("u-hub"));
        assert!(saw && after == "partial reply", "sent id in window claims the round");
        // No sent id + slid boundary: text alone proves nothing.
        let (saw, _, _, _) = state_after(&slid, "go", Some(&gone), None);
        assert!(!saw);
    }

    #[test]
    fn pending_card_expires_across_rounds() {
        // Issue #12 item 6: old unselected card, then a new user
        // question and the assistant's answer — card is expired.
        let crossed = vec![
            msg("u1", "user", "q1"), card("old", None),
            msg("u2", "user", "new question"), msg("a2", "assistant", "answer"),
        ];
        assert!(pending_card(crossed.iter()).is_none(), "user message after card expires it");
        // Same card with only assistant text after it: still pending.
        let current = vec![msg("u1", "user", "q1"), card("cur", None), msg("a1", "assistant", "补充")];
        assert_eq!(pending_card(current.iter()).unwrap().message_id, "cur");
        // A fresh card in the new round is pending; the old one is not.
        let mut renewed = crossed.clone();
        renewed.push(card("new", None));
        assert_eq!(pending_card(renewed.iter()).unwrap().message_id, "new");
        // Selected last card / earlier unselected behind it: not pending.
        let buried = vec![card("early", None), card("late", Some("方案 A"))];
        assert!(pending_card(buried.iter()).is_none());
    }
}
