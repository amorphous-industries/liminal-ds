mod commands;
mod output;
mod store_choice;

use std::process::ExitCode;

use clap::Parser;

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
    #[command(subcommand)]
    command: commands::Command,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let mut choice = store_choice::StoreChoice::new(cli.roots);
    match commands::run(cli.command, &mut choice, cli.json_output).await {
        Ok(status) => status,
        Err(error) => {
            let _ = output::error(&error.to_string());
            ExitCode::FAILURE
        }
    }
}
