//! Unified HTTP content-negotiation and byte-range parsing (RFC 9110).
//!
//! Shared across artifact serving (`Accept-Encoding`, `Range`) and package
//! proxy metadata negotiation (`Accept` for Python Simple API and npm).

use http::{HeaderMap, HeaderValue, header};

/// Parses an RFC 9110 quality value in `0.0..=1.0`, rejecting `NaN`, `inf`,
/// signs, and out-of-range values.
pub(crate) fn parse_qvalue(raw: &str) -> Option<f32> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return None;
    }
    let value = trimmed.parse::<f32>().ok()?;
    (value.is_finite() && (0.0..=1.0).contains(&value)).then_some(value)
}

/// Extracts the `q` parameter from a semicolon-delimited parameter iterator.
/// Returns `Some(1.0)` when no `q` parameter is present, and `None` if a `q`
/// parameter is present but syntactically invalid.
fn quality_param<'a>(params: impl Iterator<Item = &'a str>) -> Option<f32> {
    for param in params {
        if let Some((name, value)) = param.trim().split_once('=')
            && name.trim().eq_ignore_ascii_case("q")
        {
            return parse_qvalue(value);
        }
    }
    Some(1.0)
}

/// Whether the client accepts `zstd` content coding with positive quality across
/// all `Accept-Encoding` header values.
pub(crate) fn accepts_zstd(headers: &HeaderMap) -> bool {
    let mut best: Option<f32> = None;
    for value in headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
    {
        for item in value.split(',') {
            let mut parts = item.split(';');
            let Some(coding) = parts.next().map(str::trim) else {
                continue;
            };
            if !coding.eq_ignore_ascii_case("zstd") {
                continue;
            }
            let Some(quality) = quality_param(parts) else {
                continue;
            };
            best = Some(best.map_or(quality, |current| current.max(quality)));
        }
    }
    best.is_some_and(|quality| quality > 0.0)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RangeSelection {
    Full,
    Partial { start: u64, end: u64 },
    Unsatisfiable,
}

/// Selects one identity-byte range. Invalid syntax, unsupported units, numeric
/// overflow, and multipart requests are ignored as a normal full response; only a
/// syntactically valid range that cannot overlap the representation is unsatisfiable.
pub(crate) fn parse_range(value: Option<&HeaderValue>, len: u64) -> RangeSelection {
    let Some(value) = value else {
        return RangeSelection::Full;
    };
    let Ok(value) = value.to_str() else {
        return RangeSelection::Full;
    };
    let Some(range) = value.strip_prefix("bytes=") else {
        return RangeSelection::Full;
    };
    if range.contains(',') {
        return RangeSelection::Full;
    }
    let Some((start, end)) = range.split_once('-') else {
        return RangeSelection::Full;
    };
    if start.is_empty() {
        let Ok(suffix) = end.parse::<u64>() else {
            return RangeSelection::Full;
        };
        if suffix == 0 || len == 0 {
            return RangeSelection::Unsatisfiable;
        }
        let start = len.saturating_sub(suffix);
        return RangeSelection::Partial {
            start,
            end: len - 1,
        };
    }
    let Ok(start) = start.parse::<u64>() else {
        return RangeSelection::Full;
    };
    let end = if end.is_empty() {
        None
    } else {
        let Ok(end) = end.parse::<u64>() else {
            return RangeSelection::Full;
        };
        if end < start {
            return RangeSelection::Full;
        }
        Some(end)
    };
    if start >= len {
        return RangeSelection::Unsatisfiable;
    }
    RangeSelection::Partial {
        start,
        end: end.unwrap_or(len - 1).min(len - 1),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PythonRepresentation {
    Html,
    Json,
}

/// Splits one `Accept` media range into its lowercased media type and its `q` value.
/// Returns `None` if an explicit `q` parameter is invalid.
fn media_range(range: &str) -> Option<(String, f32)> {
    let mut fields = range.split(';');
    let media_type = fields
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let quality = quality_param(fields)?;
    Some((media_type, quality))
}

/// Records one media range against a candidate representation as `(specificity,
/// quality)`, keeping the most specific range that named it — 2 for an exact media
/// type, 1 for a subtype wildcard, 0 for `*/*` — and the best quality among equally
/// specific ones.
fn offer(candidate: &mut Option<(u8, f32)>, specificity: u8, quality: f32) {
    if candidate.is_none_or(|(current_specificity, current_quality)| {
        specificity > current_specificity
            || (specificity == current_specificity && quality > current_quality)
    }) {
        *candidate = Some((specificity, quality));
    }
}

/// Whether `preferred` beats `other`. Equal qualities go to `preferred` whenever it was
/// named at least as specifically, so a wildcard range covering both — `application/*` —
/// resolves to whichever representation the caller passes first. That choice is the
/// protocol default and differs per protocol: Python serves JSON, npm serves abbreviated.
fn outranks(preferred: (u8, f32), other: (u8, f32)) -> bool {
    preferred.1 > other.1 || (preferred.1 == other.1 && preferred.0 > 0 && preferred.0 >= other.0)
}

/// Drops a candidate the client explicitly refused with `q=0`.
fn acceptable(candidate: Option<(u8, f32)>) -> Option<(u8, f32)> {
    candidate.filter(|(_, quality)| *quality > 0.0)
}

pub(crate) fn negotiate_python(accept: Option<&str>) -> Option<PythonRepresentation> {
    let Some(accept) = accept.filter(|value| !value.trim().is_empty()) else {
        return Some(PythonRepresentation::Html);
    };
    let mut html = None;
    let mut json = None;
    for range in accept.split(',') {
        let Some((media_type, quality)) = media_range(range) else {
            continue;
        };
        match media_type.as_str() {
            "application/vnd.pypi.simple.v1+json" | "application/vnd.pypi.simple.latest+json" => {
                offer(&mut json, 2, quality);
            }
            "application/vnd.pypi.simple.v1+html"
            | "application/vnd.pypi.simple.latest+html"
            | "text/html" => offer(&mut html, 2, quality),
            "application/*" => {
                offer(&mut html, 1, quality);
                offer(&mut json, 1, quality);
            }
            "text/*" => offer(&mut html, 1, quality),
            "*/*" => {
                offer(&mut html, 0, quality);
                offer(&mut json, 0, quality);
            }
            _ => {}
        }
    }
    match (acceptable(html), acceptable(json)) {
        (None, None) => None,
        (Some(_), None) => Some(PythonRepresentation::Html),
        (None, Some(_)) => Some(PythonRepresentation::Json),
        // JSON is Python's default, so it takes the ties `application/*` produces.
        (Some(html), Some(json)) if outranks(json, html) => Some(PythonRepresentation::Json),
        (Some(_), Some(_)) => Some(PythonRepresentation::Html),
    }
}

pub(crate) fn negotiate_npm(accept: Option<&str>) -> Option<bool> {
    let Some(accept) = accept.filter(|value| !value.trim().is_empty()) else {
        return Some(false);
    };
    let mut abbreviated = None;
    let mut full = None;
    for range in accept.split(',') {
        let Some((media_type, quality)) = media_range(range) else {
            continue;
        };
        match media_type.as_str() {
            "application/vnd.npm.install-v1+json" => offer(&mut abbreviated, 2, quality),
            "application/json" => offer(&mut full, 2, quality),
            "application/*" => {
                offer(&mut abbreviated, 1, quality);
                offer(&mut full, 1, quality);
            }
            "*/*" => {
                offer(&mut abbreviated, 0, quality);
                offer(&mut full, 0, quality);
            }
            _ => {}
        }
    }
    match (acceptable(abbreviated), acceptable(full)) {
        (None, None) => None,
        (Some(_), None) => Some(true),
        (None, Some(_)) => Some(false),
        // Abbreviated is npm's default, so it takes the ties `application/*` produces.
        (Some(abbreviated), Some(full)) => Some(outranks(abbreviated, full)),
    }
}
