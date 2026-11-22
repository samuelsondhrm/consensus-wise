use raft_transport::{
    protocol::{Request, RequestEnvelope, Response, ResponseResult},
    send_with_deadline,
};
use raft_types::{
    ClientCommand, ClientResult, ClientSuccess, HardState, LogIndex, Operation, RequestKey, Term,
};
use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{Mutex, MutexGuard, PoisonError},
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const RETRY: Duration = Duration::from_millis(40);
const RPC: Duration = Duration::from_millis(1_000);
const ELECTION: Duration = Duration::from_secs(30);

// Both tests fsync from four processes; running them together starves slow CI disks.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(PoisonError::into_inner)
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TestResult<Self> {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path =
            std::env::temp_dir().join(format!("raft-process-{}-{stamp}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct Fixture {
    id: String,
    address: SocketAddr,
    config: PathBuf,
    data: PathBuf,
    log: PathBuf,
}

fn fixtures(root: &TempDir) -> TestResult<Vec<Fixture>> {
    let listeners: Vec<_> = (0..4)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<Result<_, _>>()?;
    let addresses: Vec<_> = listeners
        .iter()
        .map(TcpListener::local_addr)
        .collect::<Result<_, _>>()?;
    let voters: BTreeMap<_, _> = addresses
        .iter()
        .enumerate()
        .map(|(index, address)| (format!("node-{}", index + 1), address.to_string()))
        .collect();
    let mut fixtures = Vec::new();
    for (index, address) in addresses.into_iter().enumerate() {
        let id = format!("node-{}", index + 1);
        let dir = root.0.join(&id);
        fs::create_dir_all(&dir)?;
        let config = dir.join("node.json");
        let data = dir.join("data");
        let log = dir.join("server.log");
        let template =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/node.example.json");
        let mut value: Map<String, Value> = serde_json::from_slice(&fs::read(template)?)?;
        value.insert("cluster_id".into(), json!("process-election"));
        value.insert("node_id".into(), json!(id));
        value.insert("listen_address".into(), json!(address.to_string()));
        value.insert("advertise_address".into(), json!(address.to_string()));
        value.insert("data_dir".into(), json!(data));
        value.insert(
            "initial_configuration".into(),
            json!({"index": 0, "voters": voters}),
        );
        let timing = value
            .get_mut("timing")
            .and_then(Value::as_object_mut)
            .ok_or("missing timing")?;
        // Vote replies wait for an fsync, which takes hundreds of milliseconds on CI runners.
        timing.insert("heartbeat_ms".into(), json!(300));
        timing.insert("election_min_ms".into(), json!(2_000));
        timing.insert("election_max_ms".into(), json!(4_000));
        timing.insert("rpc_timeout_ms".into(), json!(1_500));
        fs::write(&config, serde_json::to_vec(&value)?)?;
        fixtures.push(Fixture {
            id: format!("node-{}", index + 1),
            address,
            config,
            data,
            log,
        });
    }
    drop(listeners);
    Ok(fixtures)
}

struct Server {
    child: Child,
    id: String,
    log: PathBuf,
}

impl Server {
    fn start(fixture: &Fixture) -> TestResult<Self> {
        let stderr = File::create(&fixture.log)?;
        let child = Command::new(env!("CARGO_BIN_EXE_raft-server"))
            .arg("--config")
            .arg(&fixture.config)
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr))
            .spawn()?;
        Ok(Self {
            child,
            id: fixture.id.clone(),
            log: fixture.log.clone(),
        })
    }

    fn kill(&mut self) -> TestResult {
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
        }
        self.child.wait()?;
        Ok(())
    }

    fn context(&self) -> String {
        format!(
            "{} stderr:\n{}",
            self.id,
            fs::read_to_string(&self.log).unwrap_or_default()
        )
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn request(id: &str, request: Request) -> RequestEnvelope {
    RequestEnvelope {
        version: 1,
        id: id.to_owned(),
        request,
    }
}

fn exchange(address: SocketAddr, req: &RequestEnvelope, deadline: Instant) -> Option<Response> {
    send_with_deadline(&address.to_string(), req, deadline)
        .ok()
        .map(|reply| reply.response)
}

fn exec(key: RequestKey, op: Operation) -> Request {
    Request::Execute {
        key,
        command: ClientCommand::Single(op),
    }
}

fn wait_execution(
    nodes: &[Fixture],
    req: &RequestEnvelope,
    deadline: Instant,
) -> TestResult<(usize, ClientResult)> {
    let mut last = String::new();
    while Instant::now() < deadline {
        for (i, node) in nodes.iter().enumerate() {
            match exchange(node.address, req, (Instant::now() + RPC).min(deadline)) {
                Some(Response::Ok {
                    result: ResponseResult::Client(ClientSuccess::Execution(result)),
                }) => return Ok((i, result)),
                Some(response) => last = format!("{} returned {response:?}", node.id),
                None => last = format!("{} unavailable", node.id),
            }
        }
        thread::sleep(RETRY);
    }
    Err(format!("mutation was not accepted before deadline; last response: {last}").into())
}

fn find_leader(nodes: &[Fixture], req: &RequestEnvelope, duration: Duration) -> TestResult<usize> {
    wait_execution(nodes, req, Instant::now() + duration).map(|(index, _)| index)
}

fn stop_all(servers: &mut [Server]) -> TestResult {
    for server in servers {
        server
            .kill()
            .map_err(|error| format!("{error}; {}", server.context()))?;
    }
    Ok(())
}

fn wait_applied(fixture: &Fixture, key: &RequestKey, deadline: Instant) -> TestResult {
    while Instant::now() < deadline {
        let applied = fs::read_to_string(&fixture.log)?
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record.get("event").and_then(Value::as_str) == Some("entries_applied"))
            .flat_map(|record| {
                record
                    .get("entries")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default()
            })
            .any(|entry| entry.get("request_key") == Some(&json!(key)));
        if applied {
            return Ok(());
        }
        thread::sleep(RETRY);
    }
    Err(format!(
        "{} did not apply request {key:?} before deadline",
        fixture.id
    )
    .into())
}

fn recovered_log(fixture: &Fixture) -> TestResult<Vec<raft_types::LogEntry>> {
    use raft_runtime::config::NodeConfig;
    use raft_storage::{FileStorage, Storage};

    let config = NodeConfig::load(&fixture.config)?;
    let mut storage = FileStorage::open(
        &fixture.data,
        config.cluster_id,
        config.node_id,
        config.initial_configuration,
    );
    Ok(storage.recover()?.log)
}

fn append_index(log: &[raft_types::LogEntry], value: &str) -> Option<LogIndex> {
    log.iter()
        .find(|entry| {
            matches!(
                &entry.payload,
                raft_types::LogPayload::Client {
                    command: ClientCommand::Single(Operation::Append { value: actual, .. }),
                    ..
                } if actual == value
            )
        })
        .map(|entry| entry.index)
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the regression verifies disk recovery across a complete process failover"
)]
fn minority_wal_conflict_is_replaced_and_removed_after_restart() -> TestResult {
    let _serial = serial();
    let root = TempDir::new()?;
    let nodes = fixtures(&root)?;
    let mut servers: Vec<_> = nodes.iter().map(Server::start).collect::<TestResult<_>>()?;
    let prefix_key = RequestKey {
        client_id: "recovery-client".into(),
        request_id: "1".into(),
    };
    let prefix = request(
        "recovery-prefix",
        exec(
            prefix_key,
            Operation::Append {
                key: "recovery".into(),
                value: "committed-prefix".into(),
            },
        ),
    );
    let (leader, committed_prefix_result) =
        wait_execution(&nodes, &prefix, Instant::now() + ELECTION)?;
    let old_fixture = nodes
        .get(leader)
        .ok_or("leader fixture index is outside the cluster")?;
    assert!(
        matches!(committed_prefix_result, ClientResult::Single(_)),
        "the prefix write was not acknowledged as an executed mutation: {committed_prefix_result:?}"
    );

    // Isolate the original leader so no other replica can retain its uncommitted append.
    for (index, server) in servers.iter_mut().enumerate() {
        if index != leader {
            server.kill()?;
        }
    }
    let old_key = RequestKey {
        client_id: "recovery-client".into(),
        request_id: "2".into(),
    };
    let old_append = request(
        "minority-append",
        exec(
            old_key,
            Operation::Append {
                key: "recovery".into(),
                value: "discarded-minority-suffix".into(),
            },
        ),
    );
    let _ = exchange(
        old_fixture.address,
        &old_append,
        Instant::now() + Duration::from_secs(5),
    );
    servers
        .get_mut(leader)
        .ok_or("leader process index is outside the cluster")?
        .kill()?;
    let old_log = recovered_log(old_fixture)?;
    let prefix_index = append_index(&old_log, "committed-prefix").ok_or("lost committed prefix")?;
    let old_suffix_index = append_index(&old_log, "discarded-minority-suffix")
        .ok_or("minority suffix was not durable")?;
    assert!(
        prefix_index < old_suffix_index,
        "minority suffix preceded committed prefix"
    );

    for (index, server) in servers.iter_mut().enumerate() {
        if index != leader {
            *server = Server::start(
                nodes
                    .get(index)
                    .ok_or("peer index is outside the cluster")?,
            )?;
        }
    }
    let peers: Vec<_> = nodes
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != leader)
        .map(|(_, node)| node.clone())
        .collect();
    let replacement_key = RequestKey {
        client_id: "recovery-client".into(),
        request_id: "3".into(),
    };
    let replacement = request(
        "quorum-replacement",
        exec(
            replacement_key.clone(),
            Operation::Append {
                key: "recovery".into(),
                value: "quorum-replacement".into(),
            },
        ),
    );
    wait_execution(&peers, &replacement, Instant::now() + ELECTION)?;

    // Keep the restarted old node from campaigning while the healthy quorum replicates to it.
    let mut config: Map<String, Value> = serde_json::from_slice(&fs::read(&old_fixture.config)?)?;
    let timing = config
        .get_mut("timing")
        .and_then(Value::as_object_mut)
        .ok_or("missing timing")?;
    timing.insert("election_min_ms".into(), json!(30_000));
    timing.insert("election_max_ms".into(), json!(31_000));
    fs::write(&old_fixture.config, serde_json::to_vec(&config)?)?;
    *servers
        .get_mut(leader)
        .ok_or("leader process index is outside the cluster")? = Server::start(old_fixture)?;
    wait_applied(old_fixture, &replacement_key, Instant::now() + ELECTION)?;
    servers
        .get_mut(leader)
        .ok_or("leader process index is outside the cluster")?
        .kill()?;

    let recovered = recovered_log(old_fixture)?;
    let replayed_prefix =
        append_index(&recovered, "committed-prefix").ok_or("replay lost committed prefix")?;
    let replacement_index =
        append_index(&recovered, "quorum-replacement").ok_or("replay lost quorum replacement")?;
    assert_eq!(
        replayed_prefix, prefix_index,
        "committed prefix moved during repair"
    );
    assert!(
        replacement_index > replayed_prefix,
        "replacement did not follow committed prefix"
    );
    assert!(
        append_index(&recovered, "discarded-minority-suffix").is_none(),
        "replayed WAL retained the discarded minority suffix"
    );
    stop_all(&mut servers)?;
    Ok(())
}

fn poll_vote_response(
    address: SocketAddr,
    req: &RequestEnvelope,
    server: &Server,
) -> TestResult<raft_types::VoteResponse> {
    let deadline = Instant::now() + ELECTION;
    loop {
        if Instant::now() >= deadline {
            return Err(format!("vote RPC deadline expired; {}", server.context()).into());
        }
        if let Some(Response::Ok {
            result: ResponseResult::Vote(response),
        }) = exchange(address, req, (Instant::now() + RPC).min(deadline))
        {
            return Ok(response);
        }
        thread::sleep(RETRY);
    }
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "the regression covers one complete process lifecycle"
)]
fn four_server_failover_retries_dedup_and_preserves_vote_after_restart() -> TestResult {
    use raft_runtime::config::NodeConfig;
    use raft_storage::{FileStorage, Storage};

    let _serial = serial();
    let root = TempDir::new()?;
    let mut nodes = fixtures(&root)?;
    let mut servers: Vec<_> = nodes.iter().map(Server::start).collect::<TestResult<_>>()?;
    let append_key = RequestKey {
        client_id: "process-client".into(),
        request_id: "1".into(),
    };
    let append = request(
        "append-once",
        exec(
            append_key,
            Operation::Append {
                key: "k".into(),
                value: "x".into(),
            },
        ),
    );
    let leader = find_leader(&nodes, &append, ELECTION).map_err(|error| {
        format!(
            "{error}\n{}",
            servers
                .iter()
                .map(Server::context)
                .collect::<Vec<_>>()
                .join("\n")
        )
    })?;

    let original_voters: Vec<_> = nodes
        .iter()
        .map(|node| (node.id.clone(), node.address.to_string()))
        .collect();
    let dead_fixture = nodes
        .get(leader)
        .cloned()
        .ok_or("leader fixture index is outside the cluster")?;
    let dead_id = servers
        .get(leader)
        .ok_or("leader process index is outside the cluster")?
        .id
        .clone();
    servers
        .get_mut(leader)
        .ok_or("leader process index is outside the cluster")?
        .kill()
        .map_err(|error| {
            format!(
                "{error}; {}",
                servers
                    .get(leader)
                    .map_or_else(String::new, Server::context)
            )
        })?;
    nodes.remove(leader);
    let failover_until = Instant::now() + ELECTION;
    wait_execution(&nodes, &append, failover_until).map_err(|error| {
        format!(
            "leader {dead_id} failed; remaining processes: {}; {error}",
            servers
                .iter()
                .map(Server::context)
                .collect::<Vec<_>>()
                .join("\n")
        )
    })?;
    for (index, server) in servers.iter_mut().enumerate() {
        if index != leader {
            assert!(
                server.child.try_wait()?.is_none(),
                "surviving voter exited; {}",
                server.context()
            );
        }
    }

    let del = request(
        "verify-once",
        exec(
            RequestKey {
                client_id: "process-client".into(),
                request_id: "2".into(),
            },
            Operation::Del { key: "k".into() },
        ),
    );
    let del_deadline = Instant::now() + ELECTION;
    wait_execution(&nodes, &del, del_deadline).map_err(|error| {
        format!(
            "{error}\n{}",
            servers
                .iter()
                .map(Server::context)
                .collect::<Vec<_>>()
                .join("\n")
        )
    })?;
    let (_, cached_del) = wait_execution(&nodes, &del, Instant::now() + ELECTION)
        .map_err(|error| format!("duplicate Del did not return a cached result: {error}"))?;
    assert!(
        matches!(cached_del, ClientResult::Single(raft_types::OperationResult::Value(ref value)) if value == "x"),
        "expected duplicate Del to return the original value after exactly one append, got {cached_del:?}"
    );

    // Membership is immutable in these requests; the original voter set remains configured on disk.
    let config = NodeConfig::load(&dead_fixture.config)?;
    assert_eq!(config.initial_configuration.voters.len(), 4);
    assert_eq!(
        config
            .initial_configuration
            .voters
            .iter()
            .map(|(id, address)| (id.as_ref().to_owned(), address.clone()))
            .collect::<Vec<_>>(),
        original_voters
    );

    stop_all(&mut servers)?;
    let config = NodeConfig::load(&dead_fixture.config)?;
    let mut storage = FileStorage::open(
        &dead_fixture.data,
        config.cluster_id,
        config.node_id.clone(),
        config.initial_configuration,
    );
    let recovered = storage.recover()?;
    let hard_state: HardState = recovered.hard_state;
    let last = recovered.log.last();
    let last_log_index = last.map_or(LogIndex(0), |entry| entry.index);
    let last_log_term = last.map_or(Term(0), |entry| entry.term);
    let fresh_term = Term(
        hard_state
            .current_term
            .0
            .checked_add(1)
            .ok_or("term overflow during vote recovery probe")?,
    );
    drop(storage);

    let mut restart_config: Map<String, Value> =
        serde_json::from_slice(&fs::read(&dead_fixture.config)?)?;
    let timing = restart_config
        .get_mut("timing")
        .and_then(Value::as_object_mut)
        .ok_or("missing timing")?;
    timing.insert("election_min_ms".into(), json!(30_000));
    timing.insert("election_max_ms".into(), json!(31_000));
    fs::write(&dead_fixture.config, serde_json::to_vec(&restart_config)?)?;
    let candidate_a = nodes.first().ok_or("no remaining voter")?.id.clone();
    let candidate_b = nodes
        .get(1)
        .ok_or("fewer than two remaining voters")?
        .id
        .clone();
    assert_ne!(candidate_a, candidate_b);
    let first_vote = request(
        "recover-vote-a",
        Request::RequestVote(raft_types::VoteRequest {
            term: fresh_term,
            candidate_id: serde_json::from_value(json!(candidate_a))?,
            last_log_index,
            last_log_term,
        }),
    );
    let mut recovered_server = Server::start(&dead_fixture)?;
    let vote_response = poll_vote_response(dead_fixture.address, &first_vote, &recovered_server)?;
    assert_eq!(vote_response.term, fresh_term);
    assert!(
        vote_response.vote_granted,
        "restarted node did not grant the fresh-term vote"
    );
    recovered_server.kill()?;

    let mut restarted_server = Server::start(&dead_fixture)?;
    let second_vote = request(
        "recover-vote-b",
        Request::RequestVote(raft_types::VoteRequest {
            term: fresh_term,
            candidate_id: serde_json::from_value(json!(candidate_b))?,
            last_log_index,
            last_log_term,
        }),
    );
    let vote_response = poll_vote_response(dead_fixture.address, &second_vote, &restarted_server)?;
    assert_eq!(vote_response.term, fresh_term);
    assert!(
        !vote_response.vote_granted,
        "restarted node granted a different candidate a second vote in the same term"
    );
    restarted_server.kill()?;
    Ok(())
}
