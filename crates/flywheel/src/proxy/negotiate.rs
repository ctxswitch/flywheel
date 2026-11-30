#[derive(Clone, Copy)]
pub(super) enum PythonRepresentation {
    Html,
    Json,
}

/// Splits one `Accept` media range into its lowercased media type and its `q` value,
/// defaulting to 1.0 and clamping to the range the grammar allows.
fn media_range(range: &str) -> (String, f32) {
    let mut fields = range.split(';');
    let media_type = fields
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let quality = fields
        .filter_map(|field| field.trim().split_once('='))
        .find_map(|(name, value)| {
            name.trim()
                .eq_ignore_ascii_case("q")
                .then(|| value.trim().parse::<f32>().ok())
                .flatten()
        })
        .unwrap_or(1.0)
        .clamp(0.0, 1.0);
    (media_type, quality)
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

pub(super) fn negotiate_python(accept: Option<&str>) -> Option<PythonRepresentation> {
    let Some(accept) = accept.filter(|value| !value.trim().is_empty()) else {
        return Some(PythonRepresentation::Html);
    };
    let mut html = None;
    let mut json = None;
    for range in accept.split(',') {
        let (media_type, quality) = media_range(range);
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

pub(super) fn negotiate_npm(accept: Option<&str>) -> Option<bool> {
    let Some(accept) = accept.filter(|value| !value.trim().is_empty()) else {
        return Some(false);
    };
    let mut abbreviated = None;
    let mut full = None;
    for range in accept.split(',') {
        let (media_type, quality) = media_range(range);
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
