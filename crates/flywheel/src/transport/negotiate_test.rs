use super::{
    joined_header,
    negotiate::{
        PythonRepresentation, accepts_zstd, negotiate_npm, negotiate_python, parse_qvalue,
    },
};
use axum::http::{HeaderMap, HeaderValue, header};

#[test]
fn parse_qvalue_rejects_non_finite_signed_and_out_of_range_values() {
    assert_eq!(parse_qvalue("0"), Some(0.0));
    assert_eq!(parse_qvalue("0.5"), Some(0.5));
    assert_eq!(parse_qvalue("1.0"), Some(1.0));
    assert_eq!(parse_qvalue("NaN"), None);
    assert_eq!(parse_qvalue("inf"), None);
    assert_eq!(parse_qvalue("-0.5"), None);
    assert_eq!(parse_qvalue("+0.5"), None);
    assert_eq!(parse_qvalue("1.5"), None);
    assert_eq!(parse_qvalue(""), None);
    assert_eq!(parse_qvalue("abc"), None);
}

#[test]
fn accepts_zstd_handles_case_q_values_invalid_q_and_multiple_headers() {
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
        HeaderValue::from_static("zstd;q=NaN"),
    );
    assert!(!accepts_zstd(&headers));

    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("zstd;q=inf"),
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
fn negotiate_rejects_malformed_qvalues_instead_of_promoting_them() {
    assert_eq!(
        negotiate_python(Some("application/vnd.pypi.simple.v1+json;q=NaN")),
        None
    );
    assert_eq!(
        negotiate_python(Some(
            "application/vnd.pypi.simple.v1+json;q=inf, text/html;q=0.5"
        )),
        Some(PythonRepresentation::Html)
    );
    assert_eq!(negotiate_npm(Some("application/json;q=NaN")), None);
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
