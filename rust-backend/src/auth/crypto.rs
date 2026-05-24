use sha2::{Digest, Sha256};

/// Port of `createShaHash(privateKey, salt)` from
/// `packages/shared/src/server/auth/apiKeys.ts`:
///
/// ```ts
/// crypto.createHash("sha256")
///   .update(privateKey)
///   .update(crypto.createHash("sha256").update(salt, "utf8").digest("hex"))
///   .digest("hex");
/// ```
///
/// i.e. `sha256( privateKey_bytes || hex(sha256(salt)) )`, hex-encoded.
pub fn create_sha_hash(private_key: &str, salt: &str) -> String {
    let salt_hash_hex = hex::encode(Sha256::digest(salt.as_bytes()));

    let mut hasher = Sha256::new();
    hasher.update(private_key.as_bytes());
    hasher.update(salt_hash_hex.as_bytes());
    hex::encode(hasher.finalize())
}

/// Port of `verifySecretKey` (bcryptjs `compare`). The stored hashes use the
/// `$2a$`/`$2b$` bcrypt format, which the `bcrypt` crate verifies natively.
pub fn verify_secret_key(key: &str, hashed_key: &str) -> bool {
    bcrypt::verify(key, hashed_key).unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha_hash_matches_reference_vector() {
        // Cross-language reference vectors (computed independently with Python's
        // hashlib) that the Node implementation also produces.
        assert_eq!(
            create_sha_hash("sk-lf-secret", "mysalt"),
            "cdd5629dbce8eeb49534ffcf7672bb82f76cd81fcd5f91646e297a7010ba376b"
        );
        assert_eq!(
            create_sha_hash("sk-lf-0000", "test-salt"),
            "05fe041a1b7c36ddb3ad8dff03d7d20987ef19289c16e2510a4a477c0aadc7c4"
        );
        assert_ne!(
            create_sha_hash("sk-lf-secret", "mysalt"),
            create_sha_hash("sk-lf-secret", "othersalt")
        );
    }

    #[test]
    fn verify_secret_key_roundtrip() {
        // bcrypt hash of "secret" (cost 4) generated for the test.
        let hash = bcrypt::hash("secret", 4).unwrap();
        assert!(verify_secret_key("secret", &hash));
        assert!(!verify_secret_key("wrong", &hash));
    }
}
