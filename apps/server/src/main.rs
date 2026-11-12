use clap::Parser;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(about = "Raft KV server")]
struct Args {
    /// Node configuration file.
    #[arg(long)]
    config: PathBuf,
    /// Validate configuration and exit without starting the server.
    #[arg(long)]
    check_config: bool,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match start(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn start(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    if args.check_config {
        let config = raft_runtime::config::NodeConfig::load(&args.config)?;
        println!("configuration valid for node {}", config.node_id.as_ref());
        return Ok(());
    }
    raft_runtime::run(&args.config)?;
    Ok(())
}
