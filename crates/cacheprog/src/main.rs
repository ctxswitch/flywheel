use cacheprog::cli::Cli;
use clap::Parser;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_logging(cli.debug);
    cacheprog::run(cli.options).await
}

fn init_logging(debug: bool) {
    let mut filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::Level::INFO.into())
        .from_env_lossy();
    if debug {
        filter = filter.add_directive("cacheprog=debug".parse().expect("valid debug directive"));
    }
    // Cacheprog speaks the GOCACHEPROG protocol on stdout. Its diagnostics must
    // stay on stderr so a log record cannot corrupt the protocol stream.
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .json()
        .flatten_event(true)
        .with_current_span(true)
        .with_span_list(false)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
}
