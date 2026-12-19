use clap::Parser;
use flywheel::cli::{Cli, Command};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_logging(cli.debug);
    match cli.command {
        Command::Serve(arguments) => flywheel::serve(*arguments).await,
        Command::Router(arguments) => flywheel::router::run(arguments).await,
    }
}

fn init_logging(debug: bool) {
    let mut filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing::Level::INFO.into())
        .from_env_lossy();
    if debug {
        filter = filter
            .add_directive("flywheel=debug".parse().expect("valid debug directive"))
            .add_directive(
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
