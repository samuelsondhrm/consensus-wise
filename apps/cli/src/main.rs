//! Client entry point; command grammar and retries belong to PIC3.
use clap::Parser;

#[derive(Debug, Parser)]
#[command(about = "Raft KV client (scaffold; requests unavailable)")]
struct Args {
    /// Seed server address; repeat for discovery.
    #[arg(long, required = true)]
    node: Vec<String>,
}

fn main() -> Result<(), raft_types::Unsupported> {
    let _args = Args::parse();
    Err(raft_types::Unsupported {
        feature: "client commands and transport",
    })
}
