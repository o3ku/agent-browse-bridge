//! Small shared helpers: credential comparison and random hex ids/keys.
use rand::RngCore;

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
    fn ct_eq_never_matches_empty() {
        assert!(ct_eq("abcd", "abcd"));
        assert!(!ct_eq("abcd", "abce"));
        assert!(!ct_eq("", ""));
        assert!(!ct_eq("abcd", ""));
        assert!(!ct_eq("", "abcd"));
        assert!(!ct_eq("abc", "abcd"));
    }
}
