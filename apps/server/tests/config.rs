use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{SystemTime, UNIX_EPOCH},
};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn run(path: &Path, check_only: bool) -> std::io::Result<Output> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_raft-server"));
    command.arg("--config").arg(path);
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
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path =
            std::env::temp_dir().join(format!("raft-server-config-{}-{stamp}", std::process::id()));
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
    let output = run(&example_path(), true)?;
    assert!(output.status.success());
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "configuration valid for node node-1\n"
    );
    assert_eq!(output.stderr, b"");
    Ok(())
}

#[test]
fn ordinary_startup_does_not_fabricate_a_running_server() -> TestResult {
    let output = run(&example_path(), false)?;
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"");
    assert!(String::from_utf8(output.stderr)?.contains("server runtime is not implemented"));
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
        assert!(!message.contains("runtime is not implemented"));
    }
    Ok(())
}
