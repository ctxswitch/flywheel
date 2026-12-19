//! Shared HTTP header names and parsing helpers across `flywheel`,
//! `flywheel-router`, and `cacheprog`.

use http::{
    HeaderMap, HeaderName,
    header::{self, AsHeaderName},
};
use std::borrow::Cow;

/// Telemetry-only header naming why a request was sent. The shard and router
/// count speculative prefetch traffic separately from foreground traffic; the
/// header never changes routing, admission, or the response.
pub const REQUEST_PURPOSE_HEADER: &str = "x-flywheel-request-purpose";
pub const REQUEST_PURPOSE_PREFETCH: &str = "prefetch";
pub const REQUEST_PREFETCH_CONCURRENCY_HEADER: &str = "x-flywheel-prefetch-concurrency";
/// Telemetry-only correlation label attached to prefetch object requests. The
/// value is the manifest key of the session being prefetched and never affects
/// routing or cache identity.
pub const REQUEST_SESSION_HEADER: &str = "x-flywheel-session";

pub const REQUEST_ID_HEADER: HeaderName = HeaderName::from_static("x-request-id");

pub fn request_id(headers: &HeaderMap) -> &str {
    header_str(headers, &REQUEST_ID_HEADER).unwrap_or("invalid")
}

/// Returns a header's UTF-8/ASCII string value when present and valid.
pub fn header_str(headers: &HeaderMap, name: impl AsHeaderName) -> Option<&str> {
    headers.get(name)?.to_str().ok()
}

/// Returns a header's owned string value when present and valid.
pub fn header_string(headers: &HeaderMap, name: impl AsHeaderName) -> Option<String> {
    header_str(headers, name).map(str::to_owned)
}

/// Joins all valid string values for a repeatable comma-separated header (such as
/// `Accept`) without allocating when only a single header is present.
pub fn joined_header<'a>(headers: &'a HeaderMap, name: impl AsHeaderName) -> Option<Cow<'a, str>> {
    let mut values = headers.get_all(name).iter().filter_map(|v| v.to_str().ok());
    let first = values.next()?;
    match values.next() {
        None => Some(Cow::Borrowed(first)),
        Some(second) => {
            let mut joined = String::with_capacity(first.len() + 1 + second.len());
            joined.push_str(first);
            joined.push(',');
            joined.push_str(second);
            for next in values {
                joined.push(',');
                joined.push_str(next);
            }
            Some(Cow::Owned(joined))
        }
    }
}

/// Parses a `Content-Length` header so uploads can size their reservation up front.
pub fn content_length(headers: &HeaderMap) -> Option<u64> {
    header_str(headers, header::CONTENT_LENGTH)?.parse().ok()
}
