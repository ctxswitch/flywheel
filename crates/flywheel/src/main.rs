use clap::Parser;
use flywheel::cli::{Cli, Command};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    flywheel_common::logging::init_json_logging("flywheel", cli.debug);
    match cli.command {
        Command::Serve(arguments) => flywheel::serve(*arguments).await,
    }
}
