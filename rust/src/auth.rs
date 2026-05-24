use base64::Engine;
use rand::Rng;
use sha2::{Digest, Sha256};

const PUBLIC_PREFIX: &str = "pk-lf-";
const SECRET_PREFIX: &str = "sk-lf-";

fn random_token(len: usize) -> String {
    const CHARSET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::thread_rng();
    (0..len)
        .map(|_| CHARSET[rng.gen_range(0..CHARSET.len())] as char)
        .collect()
}

/// Generates a (public_key, secret_key) pair using the Langfuse key format.
pub fn generate_key_pair() -> (String, String) {
    (
        format!("{PUBLIC_PREFIX}{}", random_token(36)),
        format!("{SECRET_PREFIX}{}", random_token(36)),
    )
}

/// Salted SHA-256 hash of a secret key. Used for fast per-request lookups; the
/// raw secret is never persisted.
pub fn hash_secret(secret: &str, salt: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(salt.as_bytes());
    hasher.update(secret.as_bytes());
    hex::encode(hasher.finalize())
}

/// Masked representation safe to display in the UI / API, e.g. `sk-lf-...AbCd`.
pub fn display_secret(secret: &str) -> String {
    let tail: String = secret.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    format!("{SECRET_PREFIX}...{tail}")
}

/// Constant-time comparison of two hex-encoded hashes.
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Parses an HTTP `Authorization: Basic` header into (username, password).
/// For the Langfuse public API the username is the public key and the password
/// is the secret key.
pub fn parse_basic_auth(header: &str) -> Option<(String, String)> {
    let encoded = header.strip_prefix("Basic ").or_else(|| header.strip_prefix("basic "))?;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(encoded.trim())
        .ok()?;
    let decoded = String::from_utf8(decoded).ok()?;
    let (user, pass) = decoded.split_once(':')?;
    Some((user.to_string(), pass.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_keys_have_expected_prefixes() {
        let (public, secret) = generate_key_pair();
        assert!(public.starts_with("pk-lf-"));
        assert!(secret.starts_with("sk-lf-"));
        assert_ne!(generate_key_pair().0, public);
    }

    #[test]
    fn hash_is_deterministic_and_salted() {
        assert_eq!(hash_secret("s", "salt"), hash_secret("s", "salt"));
        assert_ne!(hash_secret("s", "salt"), hash_secret("s", "other"));
    }

    #[test]
    fn constant_time_eq_matches() {
        assert!(constant_time_eq("abc", "abc"));
        assert!(!constant_time_eq("abc", "abd"));
        assert!(!constant_time_eq("abc", "abcd"));
    }

    #[test]
    fn parses_basic_auth_header() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("pk:sk");
        let header = format!("Basic {encoded}");
        assert_eq!(
            parse_basic_auth(&header),
            Some(("pk".to_string(), "sk".to_string()))
        );
        assert_eq!(parse_basic_auth("Bearer x"), None);
    }

    #[test]
    fn display_secret_is_masked() {
        let d = display_secret("sk-lf-abcdef1234");
        assert!(d.starts_with("sk-lf-..."));
        assert!(d.ends_with("1234"));
        assert!(!d.contains("abcdef"));
    }
}
