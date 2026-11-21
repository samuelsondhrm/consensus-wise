use std::{
    collections::VecDeque,
    fs::{self, OpenOptions},
    io::{self, Read, Seek},
    path::{Path, PathBuf},
    process::ExitCode,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use clap::{Parser, Subcommand};
use raft_transport::protocol::{Request, RequestEnvelope, Response, ResponseResult};
use raft_types::{
    ClientCommand, ClientResult, ClientSuccess, ConfigurationChange, LogIndex, LogPayload, LogView,
    NodeId, Operation, OperationResult, Outcome, RequestKey,
};
use serde::{Deserialize, Serialize};

/// Total sends across seeds and redirects for one request.
const MAX_ATTEMPTS: usize = 5;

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
    /// File holding this client's identity and next request ID; created on first use.
    #[arg(long, default_value = ".raft-cli-session.json", value_name = "PATH")]
    session: PathBuf,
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
        if let (Some(client_id), Some(request_id)) = (&self.client_id, self.request_id) {
            return Ok(RequestKey {
                client_id: client_id.clone(),
                request_id: request_id.to_string(),
            });
        }
        let key = allocate(&self.session)
            .map_err(|error| format!("session {}: {error}", self.session.display()))?;
        eprintln!(
            "request key: --client-id {} --request-id {}",
            key.client_id, key.request_id
        );
        Ok(key)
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
        let mut pending: VecDeque<String> = self.nodes.iter().cloned().collect();
        let mut last = Err("no seed node answered".to_owned());
        // shortcut: no backoff retry while an election is in progress, rerun with the same identity.
        for _ in 0..MAX_ATTEMPTS {
            let Some(address) = pending.pop_front() else {
                break;
            };
            if Instant::now() >= deadline {
                return Err("deadline expired".into());
            }
            match raft_transport::send_with_deadline(&address, &envelope, deadline) {
                Ok(reply) => match reply.response {
                    Response::NotLeader {
                        ref leader_address, ..
                    } => {
                        match leader_address {
                            Some(hint) if *hint != address => {
                                eprintln!("{address}: not leader, redirecting to {hint}");
                                pending.retain(|queued| queued != hint);
                                pending.push_front(hint.clone());
                            }
                            _ => eprintln!("{address}: not leader, no usable hint"),
                        }
                        last = Ok(reply.response);
                    }
                    response => return Ok(response),
                },
                Err(error) => {
                    eprintln!("{address}: {error}");
                    last = Err(format!("no node answered: {error}"));
                }
            }
        }
        last
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    client_id: String,
    next_request_id: u64,
}

/// Takes the next request ID under an exclusive lock and persists the increment before
/// returning, so no ID is handed out twice even if the request is never sent.
fn allocate(path: &Path) -> io::Result<RequestKey> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    file.lock()?;
    let mut text = String::new();
    file.read_to_string(&mut text)?;
    let mut session = if text.is_empty() {
        Session {
            client_id: new_client_id(),
            next_request_id: 1,
        }
    } else {
        serde_json::from_str(&text)?
    };
    if session.client_id.trim().is_empty() {
        return Err(io::Error::other("client_id is blank"));
    }
    let request_id = session.next_request_id;
    session.next_request_id = request_id
        .checked_add(1)
        .ok_or_else(|| io::Error::other("request IDs exhausted"))?;
    file.set_len(0)?;
    file.rewind()?;
    serde_json::to_writer(&mut file, &session)?;
    file.sync_all()?;
    Ok(RequestKey {
        client_id: session.client_id,
        request_id: request_id.to_string(),
    })
}

fn new_client_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos());
    format!("cli-{}-{nanos}", std::process::id())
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

/// One header line, one line per retained entry, and a paging hint when more remain.
fn render_log(view: &LogView) -> Vec<String> {
    let leader = view.leader_id.as_ref().map_or("none", AsRef::as_ref);
    let snapshot = view.snapshot_meta.as_ref().map_or_else(
        || "none".to_owned(),
        |meta| {
            format!(
                "through {} (term {})",
                meta.last_included_index.0, meta.last_included_term.0
            )
        },
    );
    let mut lines = vec![format!(
        "term {} leader {leader} commit {} applied {} snapshot {snapshot}",
        view.term.0, view.commit_index.0, view.last_applied.0
    )];
    for logged in &view.entries {
        let state = if logged.committed {
            "committed"
        } else {
            "uncommitted"
        };
        let payload = match &logged.entry.payload {
            LogPayload::Noop => "noop".to_owned(),
            LogPayload::Client { key, command } => format!(
                "{}:{} {}",
                key.client_id,
                key.request_id,
                serde_json::to_string(command).unwrap_or_else(|error| format!("<{error}>"))
            ),
            LogPayload::ConfigChange { key, change, .. } => {
                let change = match change {
                    ConfigurationChange::Add { member } => {
                        format!("add {} {}", member.node_id.as_ref(), member.address)
                    }
                    ConfigurationChange::Remove { node_id } => {
                        format!("remove {}", node_id.as_ref())
                    }
                };
                format!("{}:{} {change}", key.client_id, key.request_id)
            }
        };
        lines.push(format!(
            "{} t{} {state} {payload}",
            logged.entry.index.0, logged.entry.term.0
        ));
    }
    if let Some(next) = view.next_from {
        lines.push(format!("more: --from {}", next.0));
    }
    lines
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
            result: ResponseResult::Client(ClientSuccess::Log(view)),
        } => {
            for line in render_log(&view) {
                println!("{line}");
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

/// A request that may have been proposed can be resumed only with its original key.
fn retry_hint(request: &Request) -> Option<String> {
    match request {
        Request::Execute { key, .. }
        | Request::AddMember { key, .. }
        | Request::RemoveMember { key, .. } => Some(format!(
            "outcome unknown; retry with --client-id {} --request-id {}",
            key.client_id, key.request_id
        )),
        _ => None,
    }
}

fn main() -> ExitCode {
    let args = Args::parse();
    let request = match args.request() {
        Ok(request) => request,
        Err(message) => {
            eprintln!("error: {message}");
            return ExitCode::FAILURE;
        }
    };
    let hint = retry_hint(&request);
    match args.send(request) {
        Ok(response) => {
            if let (Response::Error { error }, Some(hint)) = (&response, &hint)
                && error.outcome == Outcome::Unknown
            {
                eprintln!("{hint}");
            }
            report(response)
        }
        Err(message) => {
            eprintln!("error: {message}");
            if let Some(hint) = hint {
                eprintln!("{hint}");
            }
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_types::{ClientError, ErrorCode, Outcome};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn parse(words: &[&str]) -> Result<Args, clap::Error> {
        Args::try_parse_from(["raft-cli", "--node", "a:1"].iter().chain(words))
    }

    fn with_identity(words: &[&str]) -> Result<Args, clap::Error> {
        parse(&[&["--client-id", "c", "--request-id", "7"], words].concat())
    }

    fn key() -> RequestKey {
        RequestKey {
            client_id: "c".into(),
            request_id: "7".into(),
        }
    }

    #[test]
    fn render_matches_assignment_output() {
        assert_eq!(render(&OperationResult::Pong {}), "PONG");
        assert_eq!(render(&OperationResult::Ok {}), "OK");
        assert_eq!(render(&OperationResult::Value(String::new())), r#""""#);
        assert_eq!(
            render(&OperationResult::Value("SISTER".into())),
            r#""SISTER""#
        );
        assert_eq!(
            render(&OperationResult::Value(r#"a"b"#.into())),
            r#""a\"b""#
        );
        assert_eq!(
            render(&OperationResult::Value("日本🍣".into())),
            r#""日本🍣""#
        );
        assert_eq!(render(&OperationResult::Length(3)), "3");
    }

    #[test]
    fn execute_builds_single_command_and_accepts_strlen_alias() -> TestResult {
        for spelling in ["strln", "strlen"] {
            assert_eq!(
                with_identity(&["execute", spelling, "k"])?.request()?,
                Request::Execute {
                    key: key(),
                    command: ClientCommand::Single(Operation::Strlen { key: "k".into() }),
                }
            );
        }
        Ok(())
    }

    #[test]
    fn values_may_be_empty_or_start_with_a_hyphen() -> TestResult {
        for value in ["", "-5"] {
            assert_eq!(
                with_identity(&["execute", "append", "k", value])?.request()?,
                Request::Execute {
                    key: key(),
                    command: ClientCommand::Single(Operation::Append {
                        key: "k".into(),
                        value: value.into(),
                    }),
                }
            );
        }
        Ok(())
    }

    #[test]
    fn bad_arity_and_invalid_arguments_are_rejected() {
        for words in [
            &["execute", "get"][..],
            &["execute", "set", "k"],
            &["execute", "get", "a", "b"],
            &["execute", "ping", "extra"],
            &["execute", "incr", "k"],
            &["--client-id", "c", "execute", "ping"],
            &["--client-id", "c", "--request-id", "x", "execute", "ping"],
            &["--client-id", "c", "--request-id", "-1", "execute", "ping"],
            &["member", "add", "", "b:2"],
            &["member", "remove"],
            &["transaction"],
        ] {
            assert!(parse(words).is_err(), "accepted {words:?}");
        }
        assert!(Args::try_parse_from(["raft-cli", "execute", "ping"]).is_err());
    }

    struct TempSession(PathBuf);

    impl TempSession {
        fn new(name: &str) -> Self {
            Self(std::env::temp_dir().join(format!("raft-cli-{name}-{}.json", std::process::id())))
        }

        fn arg(&self) -> String {
            self.0.display().to_string()
        }
    }

    impl Drop for TempSession {
        fn drop(&mut self) {
            fs::remove_file(&self.0).ok();
        }
    }

    #[test]
    fn session_allocates_increasing_ids_for_one_client() -> TestResult {
        let session = TempSession::new("increasing");
        let keys = (0..3)
            .map(|_| allocate(&session.0))
            .collect::<io::Result<Vec<_>>>()?;
        let ids = keys
            .iter()
            .map(|key| key.request_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["1", "2", "3"]);
        let client = keys.first().map(|key| &key.client_id);
        assert!(keys.iter().all(|key| Some(&key.client_id) == client));
        let stored: Session = serde_json::from_str(&fs::read_to_string(&session.0)?)?;
        assert_eq!(stored.next_request_id, 4);
        Ok(())
    }

    #[test]
    fn separate_sessions_get_distinct_clients() -> TestResult {
        let (first, second) = (TempSession::new("first"), TempSession::new("second"));
        assert_ne!(
            allocate(&first.0)?.client_id,
            allocate(&second.0)?.client_id
        );
        Ok(())
    }

    #[test]
    fn concurrent_allocation_never_reuses_an_id() -> TestResult {
        let session = TempSession::new("concurrent");
        let workers = (0..4)
            .map(|_| {
                let path = session.0.clone();
                std::thread::spawn(move || {
                    (0..25)
                        .map(|_| allocate(&path).map(|key| key.request_id))
                        .collect::<io::Result<Vec<_>>>()
                })
            })
            .collect::<Vec<_>>();
        let mut ids = vec![];
        for worker in workers {
            ids.extend(worker.join().map_err(|_| "allocation thread panicked")??);
        }
        let mut numbers = ids
            .iter()
            .map(|id| id.parse())
            .collect::<Result<Vec<u64>, _>>()?;
        numbers.sort_unstable();
        assert_eq!(numbers, (1..=100).collect::<Vec<_>>());
        Ok(())
    }

    #[test]
    fn corrupt_or_blank_session_is_rejected_unchanged() -> TestResult {
        let session = TempSession::new("corrupt");
        for text in ["not json", r#"{"client_id":" ","next_request_id":1}"#] {
            fs::write(&session.0, text)?;
            assert!(allocate(&session.0).is_err());
            assert_eq!(fs::read_to_string(&session.0)?, text);
        }
        Ok(())
    }

    #[test]
    fn requests_take_identity_from_session_unless_overridden() -> TestResult {
        let session = TempSession::new("requests");
        let request = parse(&["--session", &session.arg(), "member", "remove", "n1"])?.request()?;
        let Request::RemoveMember { key, .. } = request else {
            return Err("unexpected request".into());
        };
        assert_eq!(key.request_id, "1");

        let unused = TempSession::new("unused");
        with_identity(&["--session", &unused.arg(), "execute", "ping"])?.request()?;
        assert!(!unused.0.exists());
        Ok(())
    }

    #[test]
    fn retry_hint_names_the_original_key_only_for_keyed_requests() -> TestResult {
        let keyed = with_identity(&["execute", "append", "k", "v"])?.request()?;
        assert_eq!(
            retry_hint(&keyed).as_deref(),
            Some("outcome unknown; retry with --client-id c --request-id 7")
        );
        assert_eq!(retry_hint(&parse(&["cluster-status"])?.request()?), None);
        Ok(())
    }

    #[test]
    fn request_log_lines_label_commitment_snapshot_and_paging() -> TestResult {
        use raft_types::{Configuration, LogEntry, LogViewEntry, Member, SnapshotMeta, Term};
        let node = |id: &str| NodeId::try_from(id.to_owned());
        let entry = |index, committed, payload| LogViewEntry {
            entry: LogEntry {
                index: LogIndex(index),
                term: Term(2),
                payload,
            },
            committed,
        };
        let configuration = Configuration {
            index: LogIndex(0),
            voters: std::collections::BTreeMap::new(),
        };
        let view = LogView {
            term: Term(2),
            leader_id: Some(node("n1")?),
            commit_index: LogIndex(4),
            last_applied: LogIndex(4),
            snapshot_meta: Some(SnapshotMeta {
                format_version: 1,
                snapshot_id: "s".into(),
                last_included_index: LogIndex(2),
                last_included_term: Term(1),
                committed_configuration: configuration.clone(),
                byte_len: 0,
                sha256: String::new(),
            }),
            entries: vec![
                entry(3, true, LogPayload::Noop),
                entry(
                    4,
                    true,
                    LogPayload::Client {
                        key: key(),
                        command: ClientCommand::Transaction(vec![
                            Operation::Set {
                                key: "a".into(),
                                value: "1".into(),
                            },
                            Operation::Get { key: "a".into() },
                        ]),
                    },
                ),
                entry(
                    5,
                    false,
                    LogPayload::ConfigChange {
                        key: key(),
                        change: ConfigurationChange::Add {
                            member: Member {
                                node_id: node("n5")?,
                                address: "n5:7000".into(),
                            },
                        },
                        resulting_configuration: configuration,
                    },
                ),
            ],
            next_from: Some(LogIndex(6)),
        };
        assert_eq!(
            render_log(&view),
            [
                "term 2 leader n1 commit 4 applied 4 snapshot through 2 (term 1)",
                "3 t2 committed noop",
                r#"4 t2 committed c:7 {"transaction":[{"set":{"key":"a","value":"1"}},{"get":{"key":"a"}}]}"#,
                "5 t2 uncommitted c:7 add n5 n5:7000",
                "more: --from 6",
            ]
        );

        let empty = LogView {
            leader_id: None,
            snapshot_meta: None,
            entries: vec![],
            next_from: None,
            ..view
        };
        assert_eq!(
            render_log(&empty),
            ["term 2 leader none commit 4 applied 4 snapshot none"]
        );
        Ok(())
    }

    #[test]
    fn read_only_admin_requests_need_no_identity() -> TestResult {
        assert_eq!(
            parse(&["request-log", "--from", "4", "--limit", "10"])?.request()?,
            Request::RequestLog {
                from_index: Some(LogIndex(4)),
                limit: Some(10),
            }
        );
        assert_eq!(
            parse(&["cluster-status"])?.request()?,
            Request::ClusterStatus {}
        );
        Ok(())
    }

    #[test]
    fn member_commands_carry_identity_and_node() -> TestResult {
        let node_id = NodeId::try_from("n5".to_owned())?;
        assert_eq!(
            with_identity(&["member", "add", "n5", "n5:7005"])?.request()?,
            Request::AddMember {
                key: key(),
                node_id: node_id.clone(),
                address: "n5:7005".into(),
            }
        );
        assert_eq!(
            with_identity(&["member", "remove", "n5"])?.request()?,
            Request::RemoveMember {
                key: key(),
                node_id
            }
        );
        Ok(())
    }

    #[test]
    fn transaction_file_requires_operations_field() -> TestResult {
        let file: TransactionFile = serde_json::from_str(
            r#"{"operations":[{"set":{"key":"a","value":"1"}},{"strlen":{"key":"a"}}]}"#,
        )?;
        assert_eq!(
            file.operations,
            vec![
                Operation::Set {
                    key: "a".into(),
                    value: "1".into(),
                },
                Operation::Strlen { key: "a".into() },
            ]
        );
        for invalid in [
            r#"{"ops":[]}"#,
            "{}",
            r#"{"operations":[{"incr":{"key":"a"}}]}"#,
            r#"{"operations":[{"get":{}}]}"#,
            r#"[{"ping":{}}]"#,
        ] {
            assert!(
                serde_json::from_str::<TransactionFile>(invalid).is_err(),
                "accepted {invalid}"
            );
        }
        assert!(read_transaction(&PathBuf::from("missing-transaction.json")).is_err());
        Ok(())
    }

    #[test]
    fn only_applied_results_exit_successfully() {
        assert_eq!(
            report(Response::Ok {
                result: ResponseResult::Client(ClientSuccess::Execution(
                    ClientResult::Transaction(vec![
                        OperationResult::Ok {},
                        OperationResult::Value("12".into())
                    ])
                )),
            }),
            ExitCode::SUCCESS
        );
        assert_eq!(
            report(Response::NotLeader {
                leader_id: None,
                leader_address: None,
                retryable: true,
            }),
            ExitCode::FAILURE
        );
        assert_eq!(
            report(Response::Error {
                error: ClientError {
                    code: ErrorCode::Timeout,
                    message: "deadline expired".into(),
                    retryable: true,
                    outcome: Outcome::Unknown,
                },
            }),
            ExitCode::FAILURE
        );
    }
}

#[cfg(test)]
mod course_tests {
    use super::*;
    use kv_state_machine::{KvStateMachine, StateMachine};
    use raft_types::{ApplyResult, LogPayload};

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Step {
        args: Vec<String>,
        stdout: Vec<String>,
    }

    /// Each step's CLI words, applied in order to one state machine, print the expected stdout.
    #[test]
    fn course_sequence_prints_expected_stdout() -> Result<(), Box<dyn std::error::Error>> {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let steps: Vec<Step> =
            serde_json::from_str(include_str!("../../../tests/fixtures/course-sequence.json"))?;
        let mut kv = KvStateMachine::default();
        for (index, step) in (1..).zip(&steps) {
            let identity =
                ["--client-id", "course", "--request-id", &index.to_string()].map(String::from);
            let words = step.args.iter().map(|word| {
                if Path::new(word).extension().is_some_and(|ext| ext == "json") {
                    root.join(word).display().to_string()
                } else {
                    word.clone()
                }
            });
            let args = Args::try_parse_from(
                ["raft-cli", "--node", "a:1"]
                    .map(String::from)
                    .into_iter()
                    .chain(identity)
                    .chain(words),
            )?;
            let Request::Execute { key, command } = args.request()? else {
                return Err(format!("step {index} is not an execute request").into());
            };
            let ApplyResult::Client(result) =
                kv.apply(LogIndex(index), &LogPayload::Client { key, command })?
            else {
                return Err(format!("step {index} produced no client result").into());
            };
            let printed = match &result {
                ClientResult::Single(single) => vec![render(single)],
                ClientResult::Transaction(batch) => batch.iter().map(render).collect(),
            };
            assert_eq!(printed, step.stdout, "step {index}: {:?}", step.args);
        }
        Ok(())
    }
}

#[cfg(test)]
mod redirect_tests {
    use super::*;
    use raft_transport::codec::{WIRE_VERSION, decode_request, encode_response};
    use raft_transport::protocol::ResponseEnvelope;
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
        sync::mpsc::{self, Receiver},
        thread,
    };

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    enum Reply {
        Send(Response),
        Garbage,
        Silent,
        Disconnect,
    }

    fn bind() -> std::io::Result<(TcpListener, String)> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?.to_string();
        Ok((listener, address))
    }

    /// Answers one connection per reply and reports every request it read.
    fn serve(listener: TcpListener, replies: Vec<Reply>) -> Receiver<RequestEnvelope> {
        let (seen, received) = mpsc::channel();
        thread::spawn(move || {
            for reply in replies {
                let Ok((mut stream, _)) = listener.accept() else {
                    return;
                };
                let Some(request) = read_request(&mut stream) else {
                    return;
                };
                let id = request.id.clone();
                // Tests that ignore a node drop its receiver; keep answering anyway.
                seen.send(request).ok();
                let written = match reply {
                    Reply::Send(response) => encode_response(&ResponseEnvelope {
                        version: WIRE_VERSION,
                        id,
                        response,
                    })
                    .map_or(Ok(()), |frame| stream.write_all(&frame)),
                    Reply::Garbage => stream.write_all(&[0, 0, 0, 3, b'{', b'{', b'{']),
                    Reply::Silent => {
                        thread::sleep(Duration::from_secs(2));
                        Ok(())
                    }
                    Reply::Disconnect => Ok(()),
                };
                if written.is_err() {
                    return;
                }
            }
        });
        received
    }

    fn read_request(stream: &mut TcpStream) -> Option<RequestEnvelope> {
        let mut header = [0; 4];
        stream.read_exact(&mut header).ok()?;
        let length = usize::try_from(u32::from_be_bytes(header)).ok()?;
        let mut frame = header.to_vec();
        frame.resize(header.len() + length, 0);
        stream.read_exact(frame.get_mut(header.len()..)?).ok()?;
        decode_request(&frame).ok()
    }

    fn not_leader(hint: Option<&str>) -> Reply {
        Reply::Send(Response::NotLeader {
            leader_id: None,
            leader_address: hint.map(Into::into),
            retryable: true,
        })
    }

    fn appended() -> Response {
        Response::Ok {
            result: ResponseResult::Client(ClientSuccess::Execution(ClientResult::Single(
                OperationResult::Ok {},
            ))),
        }
    }

    fn append_request() -> Request {
        Request::Execute {
            key: RequestKey {
                client_id: "ruby".into(),
                request_id: "9".into(),
            },
            command: ClientCommand::Single(Operation::Append {
                key: "k".into(),
                value: "v".into(),
            }),
        }
    }

    fn client(seeds: &[&str], timeout_ms: u64) -> Result<Args, clap::Error> {
        let mut words = vec!["raft-cli".to_owned()];
        for seed in seeds {
            words.extend(["--node".to_owned(), (*seed).to_owned()]);
        }
        words.extend(["--timeout-ms".into(), timeout_ms.to_string()]);
        words.push("cluster-status".into());
        Args::try_parse_from(words)
    }

    fn requests(received: &Receiver<RequestEnvelope>) -> Vec<Request> {
        received
            .try_iter()
            .map(|envelope| envelope.request)
            .collect()
    }

    #[test]
    fn follows_hints_across_leader_changes_with_the_same_key() -> TestResult {
        let (old_listener, old) = bind()?;
        let (stale_listener, stale) = bind()?;
        let (leader_listener, leader) = bind()?;
        let old_seen = serve(old_listener, vec![not_leader(Some(&stale))]);
        let stale_seen = serve(stale_listener, vec![not_leader(Some(&leader))]);
        let leader_seen = serve(leader_listener, vec![Reply::Send(appended())]);

        let response = client(&[&old], 5_000)?.send(append_request())?;

        assert_eq!(response, appended());
        let sent = [old_seen, stale_seen, leader_seen]
            .iter()
            .flat_map(requests)
            .collect::<Vec<_>>();
        assert_eq!(sent, vec![append_request(); 3]);
        Ok(())
    }

    #[test]
    fn missing_or_self_hint_moves_to_the_next_seed() -> TestResult {
        let (silent_listener, no_hint) = bind()?;
        let (self_listener, self_hint) = bind()?;
        let (leader_listener, leader) = bind()?;
        serve(silent_listener, vec![not_leader(None)]);
        serve(self_listener, vec![not_leader(Some(&self_hint))]);
        let leader_seen = serve(leader_listener, vec![Reply::Send(appended())]);

        let response = client(&[&no_hint, &self_hint, &leader], 5_000)?.send(append_request())?;

        assert_eq!(response, appended());
        assert_eq!(requests(&leader_seen), vec![append_request()]);
        Ok(())
    }

    #[test]
    fn malformed_reply_and_dead_seed_fall_through() -> TestResult {
        let (dead_listener, dead) = bind()?;
        drop(dead_listener);
        let (broken_listener, broken) = bind()?;
        let (leader_listener, leader) = bind()?;
        serve(broken_listener, vec![Reply::Garbage]);
        serve(leader_listener, vec![Reply::Send(appended())]);

        let response = client(&[&dead, &broken, &leader], 5_000)?.send(append_request())?;

        assert_eq!(response, appended());
        Ok(())
    }

    #[test]
    fn redirect_loop_stops_after_the_attempt_limit() -> TestResult {
        let (first_listener, first) = bind()?;
        let (second_listener, second) = bind()?;
        let first_seen = serve(
            first_listener,
            (0..MAX_ATTEMPTS)
                .map(|_| not_leader(Some(&second)))
                .collect(),
        );
        let second_seen = serve(
            second_listener,
            (0..MAX_ATTEMPTS)
                .map(|_| not_leader(Some(&first)))
                .collect(),
        );

        let response = client(&[&first], 5_000)?.send(append_request())?;

        assert!(matches!(response, Response::NotLeader { .. }));
        let attempts = requests(&first_seen).len() + requests(&second_seen).len();
        assert_eq!(attempts, MAX_ATTEMPTS);
        Ok(())
    }

    #[test]
    fn silent_leader_fails_at_the_total_deadline() -> TestResult {
        let (silent_listener, silent) = bind()?;
        let (unused_listener, unused) = bind()?;
        serve(silent_listener, vec![Reply::Silent]);
        let unused_seen = serve(unused_listener, vec![Reply::Send(appended())]);
        let started = Instant::now();

        let result = client(&[&silent, &unused], 300)?.send(append_request());

        assert!(result.is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(requests(&unused_seen), []);
        Ok(())
    }

    #[test]
    fn removed_leader_disconnect_resends_the_same_admin_request() -> TestResult {
        let (old_listener, old_leader) = bind()?;
        let (follower_listener, follower) = bind()?;
        let (new_listener, new_leader) = bind()?;
        let removal = Request::RemoveMember {
            key: RequestKey {
                client_id: "admin".into(),
                request_id: "4".into(),
            },
            node_id: NodeId::try_from("n1".to_owned())?,
        };
        let committed = Response::Ok {
            result: ResponseResult::Client(ClientSuccess::Configuration(
                raft_types::Configuration {
                    index: LogIndex(9),
                    voters: std::collections::BTreeMap::new(),
                },
            )),
        };
        let old_seen = serve(old_listener, vec![Reply::Disconnect]);
        let follower_seen = serve(follower_listener, vec![not_leader(Some(&new_leader))]);
        let new_seen = serve(new_listener, vec![Reply::Send(committed.clone())]);

        let response = client(&[&old_leader, &follower], 5_000)?.send(removal.clone())?;

        assert_eq!(response, committed);
        let sent = [old_seen, follower_seen, new_seen]
            .iter()
            .flat_map(requests)
            .collect::<Vec<_>>();
        assert_eq!(sent, vec![removal; 3]);
        Ok(())
    }
}
