//! Constant-time SHA-256 bearer/protocol token validator.

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// Constant-time token validator storing SHA-256 digests of configured tokens.
#[derive(Debug, Clone)]
pub struct AuthValidator {
    token_hashes: Vec<[u8; 32]>,
}

impl AuthValidator {
    pub fn new(tokens: &[String]) -> Self {
        let token_hashes = tokens
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(|t| {
                let mut h = Sha256::new();
                h.update(t.as_bytes());
                let out = h.finalize();
                let mut arr = [0u8; 32];
                arr.copy_from_slice(&out);
                arr
            })
            .collect();
        Self { token_hashes }
    }

    pub fn is_enabled(&self) -> bool {
        !self.token_hashes.is_empty()
    }

    /// Constant-time verification across ALL configured tokens (no early exit).
    /// Both configured and presented tokens are trimmed; blank tokens never authenticate.
    pub fn verify(&self, candidate: &str) -> bool {
        if self.token_hashes.is_empty() {
            return true;
        }
        let presented = candidate.trim();
        if presented.is_empty() {
            return false;
        }
        let mut h = Sha256::new();
        h.update(presented.as_bytes());
        let cand_digest = h.finalize();
        let cand_slice = cand_digest.as_slice();
        let mut matched = 0u8;
        for expected in &self.token_hashes {
            let eq = expected.as_slice().ct_eq(cand_slice);
            matched |= eq.unwrap_u8();
        }
        matched == 1
    }
}
