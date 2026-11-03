//! Server entry point; runtime implementation belongs to PIC4.
use clap::Parser;
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(about = "Raft KV server (scaffold; service unavailable)")]
struct Args {
    /// Node configuration file.
    #[arg(long)]
    config: PathBuf,
}

fn main() -> Result<(), raft_types::Unsupported> {
    let args = Args::parse();
    raft_runtime::run(&args.config)
}
