mod commands;
mod output;
mod store_choice;

use std::process::ExitCode;

use clap::Parser;
use liminal_ds::ClockCheck;

#[derive(Parser)]
#[command(name = "lds", version, about = "Explore a LiminalDS store.")]
struct Cli {
    /// S3 root URI (repeatable). Overrides config file.
    #[arg(short = 's', long = "store", global = true)]
    roots: Vec<String>,
    /// JSON output: JSONL for ls (including ls --uncommitted), history,
    /// rm -R (including --hard), rm --all-versions, purge-staging and abandon;
    /// one JSON value for other commands.
    /// Streaming cat writes raw bytes, not JSON.
    #[arg(long = "json", global = true)]
    json_output: bool,
    /// Check the local clock: off, warn (default), or error.
    #[arg(long, global = true, value_name = "off|warn|error")]
    clock_check: Option<ClockCheck>,
    #[command(subcommand)]
    command: commands::Command,
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let mut choice = store_choice::StoreChoice::new(cli.roots)
        .with_clock_check(cli.clock_check);
    match commands::run(cli.command, &mut choice, cli.json_output).await {
        Ok(status) => status,
        Err(error) => {
            let _ = output::error(&error.to_string());
            ExitCode::FAILURE
        }
    }
}
