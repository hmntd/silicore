use std::fmt;

use thiserror::Error;

use crate::config::is_valid_secret_ref;

/// Secret wrapper whose `Debug` and `Display` impls always emit `"[REDACTED]"`.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretValue(String);

impl SecretValue {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl fmt::Display for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

#[derive(Debug, Error)]
pub enum SecretError {
    #[error("invalid secret reference {0:?} (must match ^(env|file|vault):[A-Za-z0-9_./-]+$)")]
    InvalidSecretRef(String),

    #[error("environment variable {0:?} is not set")]
    EnvVarMissing(String),

    #[error("failed to read secret file {path:?}: {source}")]
    FileReadFailed {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("unsupported secret provider: {0}")]
    UnsupportedProvider(&'static str),
}

/// Resolves an RFC-003 secret pointer (`env:<VAR>` or `file:<PATH>`).
///
/// Raw credentials are rejected with [`SecretError::InvalidSecretRef`], and
/// `vault:<PATH>` explicitly returns [`SecretError::UnsupportedProvider`].
pub fn resolve_secret_ref(secret_ref: &str) -> Result<SecretValue, SecretError> {
    if !is_valid_secret_ref(secret_ref) {
        return Err(SecretError::InvalidSecretRef(secret_ref.to_owned()));
    }

    let Some((scheme, target)) = secret_ref.split_once(':') else {
        return Err(SecretError::InvalidSecretRef(secret_ref.to_owned()));
    };

    match scheme {
        "env" => std::env::var(target)
            .map(SecretValue::new)
            .map_err(|_| SecretError::EnvVarMissing(target.to_owned())),
        "file" => std::fs::read_to_string(target)
            .map(|raw| SecretValue::new(raw.trim_end_matches(['\r', '\n']).to_owned()))
            .map_err(|source| SecretError::FileReadFailed {
                path: target.to_owned(),
                source,
            }),
        "vault" => Err(SecretError::UnsupportedProvider("vault")),
        _ => Err(SecretError::InvalidSecretRef(secret_ref.to_owned())),
    }
}
