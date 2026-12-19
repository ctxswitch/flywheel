use super::{RouteClass, RouterOptions, classify};
use axum::http::Method;
use std::time::Duration;

const DIGEST: &str = "0f7fe6f9a72d9298a0295e64c400b485b0a4118bcdcd7d100e9d9c1a1ea115c5";

#[test]
fn raw_artifact_and_bazel_cas_share_a_routing_object() {
    let raw = classify(&Method::GET, &format!("/artifacts/sha256/{DIGEST}"));
    let cas = classify(&Method::PUT, &format!("/build-cache/bazel/cas/{DIGEST}"));
    assert_eq!(raw.kind, "artifact");
    assert_eq!(cas.kind, "artifact");
    assert_eq!(raw.id, cas.id);
    // Both raw artifact and Bazel CAS writes keep durable error semantics so
    // an unavailable CAS shard never lets Bazel publish a dangling AC entry.
    assert_eq!(raw.class, RouteClass::Passthrough);
    assert_eq!(cas.class, RouteClass::Passthrough);
    let cas_read = classify(&Method::GET, &format!("/build-cache/bazel/cas/{DIGEST}"));
    assert_eq!(cas_read.class, RouteClass::BuildCacheRead);
}

#[test]
fn method_selects_class_but_never_the_key() {
    let read = classify(&Method::GET, "/build-cache/http/some-key");
    let head = classify(&Method::HEAD, "/build-cache/http/some-key");
    let write = classify(&Method::PUT, "/build-cache/http/some-key");
    assert_eq!(read.kind, write.kind);
    assert_eq!(read.id, write.id);
    assert_eq!(read.class, RouteClass::BuildCacheRead);
    assert_eq!(head.class, RouteClass::BuildCacheRead);
    assert_eq!(write.class, RouteClass::BuildCacheWrite);
}

#[test]
fn build_cache_routes_map_to_their_kinds() {
    assert_eq!(
        classify(&Method::GET, &format!("/build-cache/bazel/ac/{DIGEST}")).kind,
        "bazel-action"
    );
    assert_eq!(
        classify(&Method::GET, "/build-cache/http/go-abc123").id,
        "go-abc123"
    );
    assert_eq!(
        classify(&Method::GET, "/references/latest").kind,
        "reference"
    );
}

#[test]
fn proxy_routes_key_on_protocol_and_canonical_remainder() {
    let go = classify(&Method::GET, "/proxy/go/github.com/foo/@v/v1.0.0.zip");
    assert_eq!(go.kind, "go");
    assert_eq!(go.id, "github.com/foo/@v/v1.0.0.zip");
    assert_eq!(go.class, RouteClass::Passthrough);
    let cargo = classify(&Method::GET, "/proxy/cargo/index/config.json");
    assert_eq!(cargo.kind, "cargo");
    assert_eq!(cargo.id, "index/config.json");
    let py_bare = classify(&Method::GET, "/proxy/python/simple");
    let py_slash = classify(&Method::GET, "/proxy/python/simple/");
    assert_eq!(py_bare, py_slash);
    assert_eq!(py_bare.kind, "python");
    assert_eq!(py_bare.id, "simple");
}

#[test]
fn unrecognized_paths_fall_back_to_the_full_path_key() {
    let routed = classify(&Method::GET, "/future/route");
    assert_eq!(routed.kind, "path");
    assert_eq!(routed.id, "/future/route");
    assert_eq!(routed.class, RouteClass::Passthrough);
    let bare_proxy = classify(&Method::GET, "/proxy/go");
    assert_eq!(bare_proxy.kind, "path");
}

#[test]
fn router_options_validate_rejects_zero_bounds_and_blank_srv() {
    let valid = RouterOptions {
        srv: "_flywheel._tcp.shards.svc".to_owned(),
        refresh_max: Duration::from_secs(30),
        failure_limit: 1,
        retry_timeout: Duration::from_secs(30),
        connect_timeout: Duration::from_secs(5),
        idle_read_timeout: Duration::from_secs(60),
    };
    assert!(valid.validate().is_ok());

    let mut blank_srv = valid.clone();
    blank_srv.srv = "  ".to_owned();
    assert!(blank_srv.validate().is_err());

    let mut zero_failure = valid.clone();
    zero_failure.failure_limit = 0;
    assert!(zero_failure.validate().is_err());

    let mut zero_retry = valid.clone();
    zero_retry.retry_timeout = Duration::ZERO;
    assert!(zero_retry.validate().is_err());

    let mut zero_idle_read = valid;
    zero_idle_read.idle_read_timeout = Duration::ZERO;
    assert!(zero_idle_read.validate().is_err());
}

#[test]
fn cli_parses_standalone_router_flags_and_defaults() {
    use clap::Parser;

    let parsed = super::cli::Cli::try_parse_from([
        "flywheel-router",
        "--srv",
        "_flywheel._tcp.flywheel-shards.cache.svc.cluster.local",
    ])
    .expect("standalone router CLI parses");
    assert!(!parsed.debug);
    assert_eq!(parsed.args.listen.to_string(), "127.0.0.1:9080");
    assert_eq!(parsed.args.refresh_max, 30);
    assert_eq!(parsed.args.failure_limit, 1);
    assert_eq!(parsed.args.retry_timeout, 30);
    assert_eq!(parsed.args.connect_timeout, 5);
    assert_eq!(parsed.args.idle_read_timeout, 60);

    assert!(
        super::cli::Cli::try_parse_from(["flywheel-router"]).is_err(),
        "the SRV name is required"
    );
}
