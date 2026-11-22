use clap::Parser;
use raft_runtime::LogFormat;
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
    /// Runtime event format on stderr.
    #[arg(long, env = "RAFT_LOG_FORMAT", default_value = "json")]
    log_format: LogFormat,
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
    raft_runtime::run_with_log_format(&args.config, args.log_format)?;
    Ok(())
}
