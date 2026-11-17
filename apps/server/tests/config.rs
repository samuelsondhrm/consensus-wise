use serde_json::{Map, Value, json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn server_command(path: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_raft-server"));
    command.arg("--config").arg(path);
    command
}

fn run(path: &Path, check_only: bool) -> std::io::Result<Output> {
    let mut command = server_command(path);
    if check_only {
        command.arg("--check-config");
    }
    command.output()
}

fn example_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/node.example.json")
}

#[derive(Debug)]
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "raft-server-config-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn check_config_reports_success_without_starting_runtime() -> TestResult {
    let dir = TempDir::new()?;
    let port = std::net::TcpListener::bind("127.0.0.1:0")?;
    let fixture = fixture(&dir, port.local_addr()?)?;
    let output = run(&fixture.config, true)?;
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "configuration valid for node node-1\n"
    );
    assert_eq!(output.stderr, b"");
    assert!(!fixture.data.exists());
    Ok(())
}

#[test]
fn missing_config_file_reports_path_and_failure() -> TestResult {
    let dir = TempDir::new()?;
    let path = dir.0.join("missing.json");
    let output = run(&path, true)?;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    let message = String::from_utf8(output.stderr)?;
    assert!(message.contains("cannot read configuration"));
    assert!(message.contains(&path.display().to_string()));
    Ok(())
}

#[test]
fn invalid_settings_are_rejected_before_check_or_startup() -> TestResult {
    let dir = TempDir::new()?;
    let path = dir.0.join("invalid.json");
    let contents =
        fs::read_to_string(example_path())?.replace("\"heartbeat_ms\": 200", "\"heartbeat_ms\": 0");
    fs::write(&path, contents)?;
    for check_only in [false, true] {
        let output = run(&path, check_only)?;
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(output.stdout, b"");
        let message = String::from_utf8(output.stderr)?;
        assert!(message.contains("timing.heartbeat_ms"));
    }
    Ok(())
}

struct Fixture {
    config: PathBuf,
    data: PathBuf,
}

fn fixture(
    dir: &TempDir,
    address: std::net::SocketAddr,
) -> Result<Fixture, Box<dyn std::error::Error>> {
    let config = dir.0.join("node.json");
    let data = dir.0.join("data");
    let mut config_json: Map<String, Value> = serde_json::from_slice(&fs::read(example_path())?)?;
    config_json.insert("listen_address".into(), json!(address.to_string()));
    config_json.insert("data_dir".into(), json!(data));
    // Keep the initial election timer outside the subprocess test deadline.
    let timing = config_json
        .get_mut("timing")
        .and_then(Value::as_object_mut)
        .ok_or("missing timing object")?;
    timing.insert("election_min_ms".into(), json!(30_000));
    timing.insert("election_max_ms".into(), json!(31_000));
    fs::write(&config, serde_json::to_vec(&config_json)?)?;
    Ok(Fixture { config, data })
}

fn seed_wal(fixture: &Fixture) -> TestResult {
    use raft_storage::{FileStorage, Storage};
    use raft_types::{EffectId, HardState, LogEntry, LogIndex, LogPayload, PersistBatch, Term};

    let config = raft_runtime::config::NodeConfig::load(&fixture.config)?;
    let mut storage = FileStorage::open(
        &fixture.data,
        config.cluster_id,
        config.node_id.clone(),
        config.initial_configuration,
    );
    storage.recover()?;
    storage.persist(&PersistBatch {
        effect_id: EffectId(1),
        hard_state: Some(HardState {
            current_term: Term(7),
            voted_for: Some(config.node_id),
        }),
        truncate_from: None,
        entries: vec![LogEntry {
            index: LogIndex(1),
            term: Term(7),
            payload: LogPayload::Noop,
        }],
    })?;
    Ok(())
}

fn failure_message(path: &Path) -> Result<String, Box<dyn std::error::Error>> {
    let output = run(path, false)?;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    Ok(String::from_utf8(output.stderr)?)
}

#[test]
fn rejects_identity_mismatch_and_corrupt_wal_before_binding() -> TestResult {
    let dir = TempDir::new()?;
    let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
    let fixture = fixture(&dir, occupied.local_addr()?)?;
    seed_wal(&fixture)?;
    let config = fs::read(&fixture.config)?;
    let wal = fixture.data.join("wal.log");
    let original_wal = fs::read(&wal)?;
    let mut wrong_cluster: Map<String, Value> = serde_json::from_slice(&config)?;
    wrong_cluster.insert("cluster_id".into(), json!("wrong-cluster"));
    let mut wrong_node: Map<String, Value> = serde_json::from_slice(&config)?;
    wrong_node.insert("node_id".into(), json!("node-2"));
    wrong_node.insert("advertise_address".into(), json!("127.0.0.1:7002"));
    for invalid in [wrong_cluster, wrong_node] {
        fs::write(&fixture.config, serde_json::to_vec(&invalid)?)?;
        let error = failure_message(&fixture.config)?;
        assert!(
            error.contains("data directory belongs to cluster"),
            "{error}"
        );
        assert_eq!(fs::read(&wal)?, original_wal);
    }

    fs::write(&fixture.config, config)?;
    let mut corrupt = original_wal.clone();
    *corrupt.get_mut(4).ok_or("missing checksum byte")? ^= 1;
    corrupt.push(0); // Force a checksum error before later data.
    fs::write(&wal, &corrupt)?;
    let error = failure_message(&fixture.config)?;
    assert!(error.contains("WAL checksum mismatch"), "{error}");
    assert_eq!(fs::read(&wal)?, corrupt);

    fs::write(&wal, original_wal)?;
    let error = failure_message(&fixture.config)?;
    assert!(error.contains("cannot bind listener"), "{error}");
    assert!(
        error.contains(&occupied.local_addr()?.to_string()),
        "{error}"
    );
    Ok(())
}

#[cfg(unix)]
mod process {
    use super::*;
    use raft_transport::{
        protocol::{RequestEnvelope, Response},
        send_with_deadline,
    };
    use raft_types::{CoreStatus, LogIndex, Term};
    use std::{
        io::{self, Read},
        net::{SocketAddr, TcpListener},
        process::{Child, Stdio},
        thread,
        time::{Duration, Instant},
    };

    const WAIT: Duration = Duration::from_secs(5);

    struct RunningServer(Child);

    impl RunningServer {
        fn spawn(config: &Path) -> io::Result<Self> {
            Ok(Self(
                server_command(config)
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .spawn()?,
            ))
        }

        fn wait_for_reply(&mut self, address: SocketAddr) -> TestResult {
            let request: RequestEnvelope =
                serde_json::from_str(include_str!("../../../tests/fixtures/execute-ping.json"))?;
            let deadline = Instant::now() + WAIT;
            loop {
                if let Some(status) = self.0.try_wait()? {
                    return Err(format!("server exited with {status}: {}", self.read_log()?).into());
                }
                let now = Instant::now();
                if now >= deadline {
                    return Err("server did not answer before the deadline".into());
                }
                if let Ok(reply) = send_with_deadline(
                    &address.to_string(),
                    &request,
                    deadline.min(now + Duration::from_millis(100)),
                ) {
                    assert!(matches!(reply.response, Response::NotLeader { .. }));
                    return Ok(());
                }
                thread::sleep(Duration::from_millis(10));
            }
        }

        fn stop(&mut self, signal: &str) -> Result<String, Box<dyn std::error::Error>> {
            let status = Command::new("kill")
                .arg(signal)
                .arg(self.0.id().to_string())
                .status()?;
            assert!(status.success());
            let deadline = Instant::now() + WAIT;
            loop {
                if let Some(status) = self.0.try_wait()? {
                    let log = self.read_log()?;
                    assert!(status.success(), "{status}: {log}");
                    return Ok(log);
                }
                if Instant::now() >= deadline {
                    return Err("server did not exit after shutdown signal".into());
                }
                thread::sleep(Duration::from_millis(10));
            }
        }

        fn read_log(&mut self) -> io::Result<String> {
            let mut log = String::new();
            if let Some(mut stderr) = self.0.stderr.take() {
                stderr.read_to_string(&mut log)?;
            }
            Ok(log)
        }
    }

    impl Drop for RunningServer {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    #[test]
    fn serves_with_disk_state_excludes_second_process_and_restarts_after_signals() -> TestResult {
        let dir = TempDir::new()?;
        let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        let fixture = fixture(&dir, address)?;
        let mut server = RunningServer::spawn(&fixture.config)?;
        server.wait_for_reply(address)?;
        let identity = fs::read(fixture.data.join("meta.json"))?;
        let error = failure_message(&fixture.config)?;
        assert!(
            error.contains("data directory is already locked"),
            "{error}"
        );
        assert!(server.stop("-TERM")?.contains("\"event\":\"node_stopped\""));

        seed_wal(&fixture)?;
        let wal = fixture.data.join("wal.log");
        let persisted = fs::read(&wal)?;
        let mut restarted = RunningServer::spawn(&fixture.config)?;
        restarted.wait_for_reply(address)?;
        let log = restarted.stop("-INT")?;
        let records: Vec<Value> = log
            .lines()
            .map(serde_json::from_str)
            .collect::<Result<_, _>>()?;
        let started = records
            .iter()
            .find(|record| record.get("event").and_then(Value::as_str) == Some("node_started"))
            .ok_or("missing startup status log")?;
        let status: CoreStatus =
            serde_json::from_value(started.get("status").ok_or("missing core status")?.clone())?;
        assert_eq!(status.term, Term(7));
        assert_eq!(status.commit_index, LogIndex(0));
        assert_eq!(status.last_applied, LogIndex(0));
        assert!(
            records.iter().any(|record| {
                record.get("event").and_then(Value::as_str) == Some("node_stopped")
            })
        );
        assert_eq!(fs::read(fixture.data.join("meta.json"))?, identity);
        assert_eq!(fs::read(wal)?, persisted);
        Ok(())
    }
}
