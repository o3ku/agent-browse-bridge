//! Small shared helpers: credential comparison and random hex ids/keys.
use rand::RngCore;

/// RFC 4122 v4 UUID from OS randomness: hub-generated idempotency
/// keys (hark idempotencyKey/responseMessageId, muse message_hint_id,
/// P0-5) — one per logical message, stable across hub-side retries.
pub fn new_uuid() -> String {
    let mut b = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    format!("{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15])
}

pub(crate) fn rand_hex(n: usize) -> String {
    let mut b = vec![0u8; n];
    rand::rngs::OsRng.fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Constant-time string equality for credentials (lengths are not secret here: keys are fixed-size hex).
/// An empty presented/stored credential never matches.
pub fn ct_eq(a: &str, b: &str) -> bool {
    if a.is_empty() || b.is_empty() || a.len() != b.len() { return false; }
    let mut diff = 0u8;
    for (x, y) in a.bytes().zip(b.bytes()) { diff |= x ^ y; }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn new_uuid_is_v4_and_unique() {
        let a = new_uuid();
        let b = new_uuid();
        assert_ne!(a, b);
        assert_eq!(a.len(), 36);
        assert_eq!(&a[14..15], "4", "version nibble: {a}");
        assert!(matches!(&a[19..20], "8" | "9" | "a" | "b"), "variant nibble: {a}");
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
}

/// Host of an http(s) URL, parsed properly: scheme, optional userinfo, port,
/// case. `https://muse.ai@evil.example/` is evil.example, and
/// `https://user@MUSE.AI:443/x` is muse.ai — a naive split('/') got both
/// wrong in opposite directions.
pub fn url_host(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://").or_else(|| url.strip_prefix("http://"))?;
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit('@').next()?;
    let host = if let Some(v6) = authority.strip_prefix('[') {
        v6.split(']').next()?
    } else {
        authority.split(':').next()?
    };
    if host.is_empty() { None } else { Some(host.to_ascii_lowercase()) }
}

/// A tab id from JSON: Chrome sends integers, but some paths surface them as
/// floats (`42.0`). Accept integral floats; reject fractions/strings/bools.
pub fn tab_id_of(v: Option<&serde_json::Value>) -> Option<i64> {
    let v = v?;
    if let Some(n) = v.as_i64() { return Some(n); }
    let f = v.as_f64()?;
    if f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64 { Some(f as i64) } else { None }
}

/// First `max` chars (never a byte slice: `&s[..50]` panics mid-char).
pub fn truncate_chars(s: &str, max: usize) -> String { s.chars().take(max).collect() }

/// Per-key log rate limiter: the first line passes, repeats within the window
/// are dropped (unknown-event / claim-failure spam from a misbehaving
/// extension must not flood the log ring or the file).
#[derive(Default)]
pub struct LogLimiter {
    last: parking_lot::Mutex<std::collections::HashMap<String, std::time::Instant>>,
}
impl LogLimiter {
    pub fn allow(&self, key: &str, window: std::time::Duration) -> bool {
        let now = std::time::Instant::now();
        let mut m = self.last.lock();
        if m.get(key).is_some_and(|t| now.duration_since(*t) < window) { return false; }
        if m.len() > 256 { m.retain(|_, t| now.duration_since(*t) < window); }
        m.insert(key.to_string(), now);
        true
    }
}

#[cfg(test)]
mod util_tests {
    use super::*;
    #[test]
    fn url_host_parses_authority() {
        assert_eq!(url_host("https://muse.ai/thread/x").as_deref(), Some("muse.ai"));
        assert_eq!(url_host("https://muse.ai@evil.example/").as_deref(), Some("evil.example"));
        assert_eq!(url_host("https://user@MUSE.AI:443/x").as_deref(), Some("muse.ai"));
        assert_eq!(url_host("http://hark.com").as_deref(), Some("hark.com"));
        assert_eq!(url_host("https://muse.ai.evil.example/").as_deref(), Some("muse.ai.evil.example"));
        assert_eq!(url_host("javascript:alert(1)"), None);
        assert_eq!(url_host("https:///x"), None);
    }
    #[test]
    fn tab_id_accepts_integral_floats_only() {
        assert_eq!(tab_id_of(Some(&serde_json::json!(42))), Some(42));
        assert_eq!(tab_id_of(Some(&serde_json::json!(42.0))), Some(42));
        assert_eq!(tab_id_of(Some(&serde_json::json!(42.5))), None);
        assert_eq!(tab_id_of(Some(&serde_json::json!("42"))), None);
        assert_eq!(tab_id_of(None), None);
    }
    #[test]
    fn truncate_and_limiter() {
        assert_eq!(truncate_chars("中文中文中文", 3), "中文中");
        let l = LogLimiter::default();
        assert!(l.allow("k", std::time::Duration::from_secs(60)));
        assert!(!l.allow("k", std::time::Duration::from_secs(60)));
        assert!(l.allow("other", std::time::Duration::from_secs(60)));
    }
}
