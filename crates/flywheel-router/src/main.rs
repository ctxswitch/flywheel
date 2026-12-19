use clap::Parser;
use flywheel_router::cli::Cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    flywheel_common::logging::init_json_logging("flywheel_router", cli.debug);
    flywheel_router::run(cli.args).await
}
