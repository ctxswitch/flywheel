//! Go module proxy (`GOPROXY`) protocol adapter.
//!
//! Go module responses require no payload transformation; every request passes
//! straight through the shared upstream fetch and cache pipeline.

use super::{Protocol, ProxyError, ProxyOutcome, ProxyService, Transform};

pub(crate) async fn fetch(proxy: &ProxyService, path: &str) -> Result<ProxyOutcome, ProxyError> {
    proxy.fetch(Protocol::Go, path, Transform::None, None).await
}
