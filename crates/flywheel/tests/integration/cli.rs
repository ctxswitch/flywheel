use clap::Parser;
use flywheel::cli::{Cli, Command};
use std::path::Path;

#[test]
fn exposes_serve_command_and_rejects_extracted_standalone_binaries() {
    let serve = Cli::try_parse_from(["flywheel", "serve", "--data-dir", "/tmp/flywheel-test"])
        .expect("serve command parses");
    assert!(matches!(serve.command, Command::Serve(_)));

    assert!(
        Cli::try_parse_from([
            "flywheel",
            "cacheprog",
            "--url",
            "http://127.0.0.1:9999/build-cache/http/",
        ])
        .is_err(),
        "cacheprog is a standalone binary, not a flywheel subcommand"
    );
    assert!(
        Cli::try_parse_from([
            "flywheel",
            "router",
            "--srv",
            "_flywheel._tcp.flywheel-shards.cache.svc.cluster.local",
        ])
        .is_err(),
        "flywheel-router is a standalone binary, not a flywheel subcommand"
    );
    assert!(
        Cli::try_parse_from(["flywheel", "agent", "--srv", "shards"]).is_err(),
        "agent subcommand was extracted as standalone flywheel-router"
    );
}

/// Every serve flag carries a value distinct from every other flag's, so a field wired
/// to the wrong argument — the failure mode the struct literal in `ServeArgs::config`
/// cannot catch — surfaces as a mismatch rather than a coincidence.
#[test]
fn serve_arguments_map_onto_the_configuration() {
    let serve = Cli::try_parse_from([
        "flywheel",
        "serve",
        "--data-dir",
        "/tmp/flywheel-mapping",
        "--max-upload-bytes",
        "11",
        "--expiry-seconds",
        "12",
        "--foreground-concurrency",
        "13",
        "--reservation-extent-bytes",
        "14",
        "--low-watermark-bytes",
        "15",
        "--high-watermark-bytes",
        "16",
        "--emergency-headroom-bytes",
        "17",
        "--bloom-bits",
        "18",
        "--reclaim-candidate-limit",
        "19",
        "--reclaim-byte-limit",
        "20",
        "--orphan-scan-limit",
        "21",
        "--proxy-revalidation-seconds",
        "22",
        "--proxy-concurrency",
        "23",
        "--upstream-connect-timeout-seconds",
        "24",
        "--upstream-read-timeout-seconds",
        "25",
        "--max-metadata-bytes",
        "26",
        "--public-url",
        "https://cache.example",
        "--go-upstream",
        "https://go.example/",
        "--python-upstream",
        "https://python.example/",
        "--npm-upstream",
        "https://npm.example/",
        "--cargo-index-upstream",
        "https://cargo-index.example/",
        "--cargo-crate-upstream",
        "https://cargo-crate.example/",
        "--proxy-allowed-origin",
        "https://mirror.example",
    ])
    .expect("serve command parses");
    let Command::Serve(arguments) = serve.command;
    let config = arguments.config();
    config.validate().expect("mapped configuration is valid");

    assert_eq!(config.storage.data_dir, Path::new("/tmp/flywheel-mapping"));
    assert_eq!(config.storage.max_upload_bytes, 11);
    assert_eq!(config.eviction.expiry_seconds, 12);
    assert_eq!(config.foreground_concurrency, 13);
    assert_eq!(config.storage.reservation_extent_bytes, 14);
    assert_eq!(config.storage.low_watermark_bytes, 15);
    assert_eq!(config.storage.high_watermark_bytes, 16);
    assert_eq!(config.storage.emergency_headroom_bytes, 17);
    assert_eq!(config.eviction.bloom_bits, 18);
    assert_eq!(config.eviction.reclaim_candidate_limit, 19);
    assert_eq!(config.eviction.reclaim_byte_limit, 20);
    assert_eq!(config.storage.orphan_scan_limit, 21);
    assert_eq!(config.proxy.revalidation_seconds, 22);
    assert_eq!(config.proxy.concurrency, 23);
    assert_eq!(config.proxy.connect_timeout_seconds, 24);
    assert_eq!(config.proxy.read_timeout_seconds, 25);
    assert_eq!(config.proxy.max_metadata_bytes, 26);
    assert_eq!(
        config.proxy.public_url.as_deref(),
        Some("https://cache.example")
    );
    assert_eq!(config.proxy.upstreams.go, "https://go.example/");
    assert_eq!(config.proxy.upstreams.python, "https://python.example/");
    assert_eq!(config.proxy.upstreams.npm, "https://npm.example/");
    assert_eq!(
        config.proxy.upstreams.cargo_index,
        "https://cargo-index.example/"
    );
    assert_eq!(
        config.proxy.upstreams.cargo_crate,
        "https://cargo-crate.example/"
    );
    assert_eq!(
        config.proxy.upstreams.allowed_origins,
        ["https://mirror.example"]
    );
}
