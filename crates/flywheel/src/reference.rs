use serde::{Deserialize, Serialize};
use std::fmt;

const MAX_REFERENCE_LEN: usize = 512;

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct Reference(String);

impl Reference {
    pub fn parse(value: impl Into<String>) -> Result<Self, ReferenceError> {
        let value = value.into();
        if !Self::is_valid(&value) {
            return Err(ReferenceError);
        }
        Ok(Self(value))
    }

    /// The same rule `parse` applies, for callers that only need the verdict and
    /// would otherwise allocate an owned reference just to drop it.
    ///
    /// Note that `:` is deliberately excluded: internal `ReferenceKey` namespaces
    /// (`build:*`, `proxy:*`) rely on `:` as their prefix separator so user references
    /// can never collide with internal build-cache or proxy bindings.
    pub fn is_valid(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= MAX_REFERENCE_LEN
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
            })
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Typed key partitioning the RocksDB `references` column family across user
/// references, build-cache entries, and package-proxy entries.
///
/// Encoding is centralized here so internal namespaces cannot drift or collide with
/// caller-supplied [`Reference`] names.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ReferenceKey {
    User(Reference),
    BuildHttp(String),
    BuildBazelAc(String),
    Proxy {
        protocol: &'static str,
        digest: String,
    },
}

impl ReferenceKey {
    pub fn encode(&self) -> String {
        match self {
            Self::User(reference) => reference.as_str().to_owned(),
            Self::BuildHttp(key) => format!("build:http:{key}"),
            Self::BuildBazelAc(hash) => format!("build:bazel-ac:{hash}"),
            Self::Proxy { protocol, digest } => format!("proxy:{protocol}:{digest}"),
        }
    }
}

impl fmt::Display for Reference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("reference must contain 1 to 512 URL-safe characters")]
pub struct ReferenceError;
