mod identity;
mod metadata;

#[cfg(test)]
mod identity_test;

pub use identity::{ArtifactId, Digest, IdentityError};
pub use metadata::{ArtifactMetadata, StoredEncoding};
