use std::{
    fs,
    path::PathBuf,
    process::ExitCode,
    time::{Duration, Instant},
};

use clap::{Parser, Subcommand};
use raft_transport::protocol::{Request, RequestEnvelope, Response, ResponseResult};
use raft_types::{
    ClientCommand, ClientResult, ClientSuccess, LogIndex, NodeId, Operation, OperationResult,
    RequestKey,
};
use serde::Deserialize;

#[derive(Debug, Parser)]
#[command(about = "Raft KV client")]
struct Args {
    /// Seed server address (host:port); repeat for discovery.
    #[arg(long = "node", required = true, value_name = "ADDR")]
    nodes: Vec<String>,
    /// Total deadline across every attempt.
    #[arg(long, default_value_t = 10_000)]
    timeout_ms: u64,
    /// Client identity to reuse when retrying an uncertain request.
    #[arg(long, requires = "request_id")]
    client_id: Option<String>,
    /// Request sequence number to reuse when retrying an uncertain request.
    #[arg(long, requires = "client_id")]
    request_id: Option<u64>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run one key-value operation.
    Execute {
        #[command(subcommand)]
        operation: OperationArgs,
    },
    /// Run the operations of a JSON file as one atomic transaction.
    Transaction {
        /// File shaped as {"operations": [...]}.
        #[arg(long)]
        file: PathBuf,
    },
    /// Show the leader's retained log.
    RequestLog {
        /// First index to return (inclusive).
        #[arg(long)]
        from: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    /// Add or remove a voting member.
    Member {
        #[command(subcommand)]
        change: MemberArgs,
    },
    /// Show the leader's view of the cluster.
    ClusterStatus,
}

#[derive(Debug, Clone, Subcommand)]
enum OperationArgs {
    Ping,
    Get {
        key: String,
    },
    Set {
        key: String,
        #[arg(allow_hyphen_values = true)]
        value: String,
    },
    #[command(alias = "strlen")]
    Strln {
        key: String,
    },
    Del {
        key: String,
    },
    Append {
        key: String,
        #[arg(allow_hyphen_values = true)]
        value: String,
    },
}

#[derive(Debug, Subcommand)]
enum MemberArgs {
    Add {
        #[arg(value_parser = parse_node_id)]
        node_id: NodeId,
        address: String,
    },
    Remove {
        #[arg(value_parser = parse_node_id)]
        node_id: NodeId,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionFile {
    operations: Vec<Operation>,
}

fn parse_node_id(text: &str) -> Result<NodeId, raft_types::EmptyNodeId> {
    NodeId::try_from(text.to_owned())
}

impl From<OperationArgs> for Operation {
    fn from(args: OperationArgs) -> Self {
        match args {
            OperationArgs::Ping => Self::Ping {},
            OperationArgs::Get { key } => Self::Get { key },
            OperationArgs::Set { key, value } => Self::Set { key, value },
            OperationArgs::Strln { key } => Self::Strlen { key },
            OperationArgs::Del { key } => Self::Del { key },
            OperationArgs::Append { key, value } => Self::Append { key, value },
        }
    }
}

impl Args {
    fn request_key(&self) -> Result<RequestKey, String> {
        // shortcut: identity comes only from overrides, allocate it from the session file once that exists.
        match (&self.client_id, self.request_id) {
            (Some(client_id), Some(request_id)) => Ok(RequestKey {
                client_id: client_id.clone(),
                request_id: request_id.to_string(),
            }),
            _ => Err(
                "session identity allocation is not implemented; pass --client-id and --request-id"
                    .into(),
            ),
        }
    }

    fn request(&self) -> Result<Request, String> {
        Ok(match &self.command {
            Command::Execute { operation } => Request::Execute {
                key: self.request_key()?,
                command: ClientCommand::Single(operation.clone().into()),
            },
            Command::Transaction { file } => Request::Execute {
                key: self.request_key()?,
                command: ClientCommand::Transaction(read_transaction(file)?),
            },
            Command::RequestLog { from, limit } => Request::RequestLog {
                from_index: from.map(LogIndex),
                limit: *limit,
            },
            Command::Member {
                change: MemberArgs::Add { node_id, address },
            } => Request::AddMember {
                key: self.request_key()?,
                node_id: node_id.clone(),
                address: address.clone(),
            },
            Command::Member {
                change: MemberArgs::Remove { node_id },
            } => Request::RemoveMember {
                key: self.request_key()?,
                node_id: node_id.clone(),
            },
            Command::ClusterStatus => Request::ClusterStatus {},
        })
    }

    fn send(&self, request: Request) -> Result<Response, String> {
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(self.timeout_ms))
            .ok_or("timeout is too large")?;
        let envelope = RequestEnvelope {
            version: 1,
            id: "cli-1".into(),
            request,
        };
        let mut last_error = String::new();
        for address in &self.nodes {
            if Instant::now() >= deadline {
                return Err("deadline expired".into());
            }
            match raft_transport::send(address, &envelope) {
                Ok(reply) => return Ok(reply.response),
                Err(error) => {
                    eprintln!("{address}: {error}");
                    last_error = error.to_string();
                }
            }
        }
        Err(format!("no seed node answered: {last_error}"))
    }
}

fn read_transaction(path: &PathBuf) -> Result<Vec<Operation>, String> {
    let text = fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let file: TransactionFile = serde_json::from_str(&text)
        .map_err(|error| format!("invalid transaction file {}: {error}", path.display()))?;
    Ok(file.operations)
}

fn render(result: &OperationResult) -> String {
    match result {
        OperationResult::Pong {} => "PONG".into(),
        OperationResult::Ok {} => "OK".into(),
        OperationResult::Value(value) => serde_json::Value::String(value.clone()).to_string(),
        OperationResult::Length(length) => length.to_string(),
    }
}

fn report(response: Response) -> ExitCode {
    match response {
        Response::Ok {
            result: ResponseResult::Client(ClientSuccess::Execution(result)),
        } => {
            let results = match &result {
                ClientResult::Single(single) => std::slice::from_ref(single),
                ClientResult::Transaction(batch) => batch.as_slice(),
            };
            for result in results {
                println!("{}", render(result));
            }
            ExitCode::SUCCESS
        }
        Response::Ok {
            result: ResponseResult::Client(success),
        } => match serde_json::to_string_pretty(&success) {
            Ok(text) => {
                println!("{text}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("cannot print response: {error}");
                ExitCode::FAILURE
            }
        },
        Response::Ok { result } => {
            eprintln!("unexpected response: {result:?}");
            ExitCode::FAILURE
        }
        // shortcut: redirects are reported, not followed, until the redirect loop exists.
        Response::NotLeader {
            leader_id,
            leader_address,
            ..
        } => {
            eprintln!("not leader; leader hint: {leader_id:?} at {leader_address:?}");
            ExitCode::FAILURE
        }
        Response::Error { error } => {
            eprintln!(
                "{:?}: {} (retryable: {}, outcome: {:?})",
                error.code, error.message, error.retryable, error.outcome
            );
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    let args = Args::parse();
    match args.request().and_then(|request| args.send(request)) {
        Ok(response) => report(response),
        Err(message) => {
            eprintln!("error: {message}");
            ExitCode::FAILURE
        }
    }
}
