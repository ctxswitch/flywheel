use super::artifacts::accepts_zstd;
use crate::transport::joined_header;
use axum::http::{HeaderMap, HeaderValue, header};

#[test]
fn accepts_zstd_handles_case_q_values_and_multiple_headers() {
    let mut headers = HeaderMap::new();
    assert!(!accepts_zstd(&headers));

    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, ZSTD"),
    );
    assert!(accepts_zstd(&headers));

    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, zstd; q=0"),
    );
    assert!(!accepts_zstd(&headers));

    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("zstd;q=0.0, br"),
    );
    assert!(!accepts_zstd(&headers));

    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("gzip, zstd;q=0.5"),
    );
    assert!(accepts_zstd(&headers));

    let mut multi = HeaderMap::new();
    multi.append(header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"));
    multi.append(header::ACCEPT_ENCODING, HeaderValue::from_static("zstd"));
    assert!(accepts_zstd(&multi));
}

#[test]
fn joined_header_merges_multiple_accept_values() {
    let mut headers = HeaderMap::new();
    assert_eq!(joined_header(&headers, header::ACCEPT), None);

    headers.append(header::ACCEPT, HeaderValue::from_static("text/html"));
    assert_eq!(
        joined_header(&headers, header::ACCEPT).as_deref(),
        Some("text/html")
    );

    headers.append(
        header::ACCEPT,
        HeaderValue::from_static("application/vnd.pypi.simple.v1+json"),
    );
    assert_eq!(
        joined_header(&headers, header::ACCEPT).as_deref(),
        Some("text/html,application/vnd.pypi.simple.v1+json")
    );
}
