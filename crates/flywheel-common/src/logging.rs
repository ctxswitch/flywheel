//! Shared structured JSON logging initialization for Flywheel binaries.

pub fn init_json_logging(crate_target: &str, debug: bool) {
    let mut filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::Level::INFO.into())
        .from_env_lossy();
    if debug {
        let directive = format!("{crate_target}=debug")
            .parse()
            .expect("valid debug directive");
        filter = filter.add_directive(directive).add_directive(
            "tower_http=debug"
                .parse()
                .expect("valid HTTP debug directive"),
        );
    }
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .flatten_event(true)
        .with_current_span(true)
        .with_span_list(false)
        .with_ansi(false)
        .with_writer(std::io::stdout)
        .init();
}
