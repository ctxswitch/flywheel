use http::Method;
use std::borrow::Cow;

/// Shared HTTP route prefixes emitted by proxy metadata rewriters and matched by
/// HTTP transport handlers.
pub(crate) const PYTHON_SIMPLE_PREFIX: &str = "/proxy/python/simple";
pub(crate) const PYTHON_FILES_PREFIX: &str = "/proxy/python/files";
pub(crate) const NPM_TARBALL_SUBPATH: &str = "-/tarball/";
pub(crate) const NPM_TARBALL_PREFIX: &str = "/proxy/npm/-/tarball";
pub(crate) const CARGO_CRATES_PREFIX: &str = "/proxy/cargo/crates";

/// How a route degrades when no owner can serve it: build-cache traffic fails
/// open, everything else surfaces an upstream error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouteClass {
    BuildCacheRead,
    BuildCacheWrite,
    Passthrough,
}

impl RouteClass {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::BuildCacheRead => "build_cache_read",
            Self::BuildCacheWrite => "build_cache_write",
            Self::Passthrough => "passthrough",
        }
    }
}

/// The canonical semantic identity and degradation class derived from a data route
/// path. Shared by server request spans (`transport/http`) and consistent-hash
/// placement (`router`) so the two can never drift.
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct RouteIdentity<'a> {
    pub kind: &'a str,
    pub id: Cow<'a, str>,
    pub class: RouteClass,
}

/// Classifies a Flywheel data route path into its canonical `(kind, id, class)`.
/// Returns `None` for control routes and unrecognized paths.
///
/// The method never contributes to `(kind, id)` — `GET`, `HEAD`, and `PUT` for one
/// object select the same owner — it only picks the degradation class for
/// build-cache routes.
pub(crate) fn classify_route<'a>(method: &Method, path: &'a str) -> Option<RouteIdentity<'a>> {
    let segments: Vec<&'a str> = path.trim_start_matches('/').split('/').collect();
    let (kind, id) = match segments.as_slice() {
        ["artifacts", _algorithm, digest] => ("artifact", Cow::Borrowed(*digest)),
        ["build-cache", "bazel", "cas", hash] => ("artifact", Cow::Borrowed(*hash)),
        ["build-cache", "bazel", "ac", hash] => ("bazel-action", Cow::Borrowed(*hash)),
        ["build-cache", "http", key] => ("http-cache", Cow::Borrowed(*key)),
        ["references", reference] => ("reference", Cow::Borrowed(*reference)),
        ["proxy", "python", "simple"] | ["proxy", "python", "simple", ""] => {
            return Some(RouteIdentity {
                kind: "python",
                id: Cow::Borrowed("simple"),
                class: RouteClass::Passthrough,
            });
        }
        ["proxy", protocol, rest @ ..] if !rest.is_empty() => {
            return Some(RouteIdentity {
                kind: protocol,
                id: Cow::Owned(rest.join("/")),
                class: RouteClass::Passthrough,
            });
        }
        _ => return None,
    };
    let is_bazel_cas = matches!(segments.as_slice(), ["build-cache", "bazel", "cas", _]);
    let class = if segments.first() == Some(&"build-cache") {
        match *method {
            Method::GET | Method::HEAD => RouteClass::BuildCacheRead,
            // Bazel CAS writes are durable on shards and must not silently bypass
            // when a shard is unavailable, or Bazel may publish an ActionCache
            // entry pointing at a missing CAS blob.
            Method::PUT | Method::POST if !is_bazel_cas => RouteClass::BuildCacheWrite,
            _ => RouteClass::Passthrough,
        }
    } else {
        RouteClass::Passthrough
    };
    Some(RouteIdentity { kind, id, class })
}
