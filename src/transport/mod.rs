pub mod http;
pub(crate) mod routes;

use ::http::{HeaderMap, header};

/// Parses a `Content-Length` header so uploads can size their reservation up front.
pub(crate) fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}
