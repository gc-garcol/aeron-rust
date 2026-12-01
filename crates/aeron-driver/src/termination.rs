//! Authenticated driver termination (Req 9.7), following upstream `TerminationValidator`.
//!
//! A client sends `TERMINATE_DRIVER` with an opaque token; the driver asks its validator
//! whether to honour it. The default denies every request, like upstream
//! `DefaultDenyTerminationValidator`.

use std::path::Path;

/// Decides whether a terminate-driver request is allowed.
pub trait TerminationValidator: Send {
    /// Returns `true` to terminate the driver running in `aeron_dir`.
    fn allow_termination(&mut self, aeron_dir: &Path, token: &[u8]) -> bool;
}

/// Denies all requests (`io.aeron.driver.DefaultDenyTerminationValidator`).
#[derive(Debug, Default, Clone, Copy)]
pub struct DenyTerminationValidator;

impl TerminationValidator for DenyTerminationValidator {
    fn allow_termination(&mut self, _aeron_dir: &Path, _token: &[u8]) -> bool {
        false
    }
}

/// Allows all requests (`io.aeron.driver.DefaultAllowTerminationValidator`).
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowTerminationValidator;

impl TerminationValidator for AllowTerminationValidator {
    fn allow_termination(&mut self, _aeron_dir: &Path, _token: &[u8]) -> bool {
        true
    }
}

/// Allows requests whose token equals a shared secret (compared in constant time).
#[derive(Clone)]
pub struct TokenTerminationValidator {
    token: Vec<u8>,
}

impl std::fmt::Debug for TokenTerminationValidator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokenTerminationValidator")
            .finish_non_exhaustive()
    }
}

impl TokenTerminationValidator {
    /// Creates a validator accepting exactly `token`.
    pub fn new(token: impl Into<Vec<u8>>) -> Self {
        Self {
            token: token.into(),
        }
    }
}

impl TerminationValidator for TokenTerminationValidator {
    fn allow_termination(&mut self, _aeron_dir: &Path, token: &[u8]) -> bool {
        if token.len() != self.token.len() {
            return false;
        }
        token
            .iter()
            .zip(&self.token)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }
}

impl<F: FnMut(&Path, &[u8]) -> bool + Send> TerminationValidator for F {
    fn allow_termination(&mut self, aeron_dir: &Path, token: &[u8]) -> bool {
        self(aeron_dir, token)
    }
}

/// Builds the validator named by `aeron.driver.termination.validator`: `allow` or
/// `io.aeron.driver.DefaultAllowTerminationValidator` allow all; anything else (including
/// the default `deny` / `io.aeron.driver.DefaultDenyTerminationValidator`) denies.
pub fn validator_from_config(name: &str) -> Box<dyn TerminationValidator> {
    let simple = name.trim().rsplit('.').next().unwrap_or(name);
    match (name.trim(), simple) {
        ("allow", _) | (_, "DefaultAllowTerminationValidator") => {
            Box::new(AllowTerminationValidator)
        }
        _ => Box::new(DenyTerminationValidator),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validators() {
        let dir = Path::new("/tmp/aeron");
        assert!(!DenyTerminationValidator.allow_termination(dir, b"x"));
        assert!(AllowTerminationValidator.allow_termination(dir, b""));
        let mut token = TokenTerminationValidator::new(b"secret".to_vec());
        assert!(token.allow_termination(dir, b"secret"));
        assert!(!token.allow_termination(dir, b"secreT"));
        assert!(!token.allow_termination(dir, b"secret!"));
        assert!(
            validator_from_config("io.aeron.driver.DefaultAllowTerminationValidator")
                .allow_termination(dir, b"")
        );
        assert!(
            !validator_from_config("io.aeron.driver.DefaultDenyTerminationValidator")
                .allow_termination(dir, b"")
        );
        assert!(!validator_from_config("deny").allow_termination(dir, b""));
    }
}
