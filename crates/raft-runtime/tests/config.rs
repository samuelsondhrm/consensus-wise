use raft_runtime::config::{ConfigError, NodeConfig, StartupMode};
use serde_json::{Value, json};
use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

type TestResult = Result<(), Box<dyn std::error::Error>>;
const EXAMPLE: &str = include_str!("../../../configs/node.example.json");

fn example() -> Result<Value, serde_json::Error> {
    serde_json::from_str(EXAMPLE)
}

fn replace(config: &mut Value, field: &str, value: Value) -> TestResult {
    *config.pointer_mut(field).ok_or("missing test field")? = value;
    Ok(())
}

fn parse(value: &Value) -> Result<NodeConfig, ConfigError> {
    NodeConfig::from_json(&serde_json::to_vec(value)?)
}

fn invalid(config: &Value, expected_field: &str) -> TestResult {
    let Err(ConfigError::Invalid { field, .. }) = parse(config) else {
        return Err(format!("expected validation error for {expected_field}").into());
    };
    assert_eq!(field, expected_field);
    Ok(())
}

#[derive(Debug)]
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Result<Self, Box<dyn std::error::Error>> {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let path = std::env::temp_dir().join(format!("raft-config-{}-{stamp}", std::process::id()));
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
fn example_loads_with_existing_defaults() -> TestResult {
    let config = NodeConfig::from_json(EXAMPLE.as_bytes())?;
    assert_eq!(config.cluster_id, "if3130-demo");
    assert_eq!(config.node_id.as_ref(), "node-1");
    assert_eq!(config.mode, StartupMode::Bootstrap);
    assert_eq!(config.initial_configuration.voters.len(), 4);
    assert_eq!(config.limits.max_frame_bytes, 1_048_576);
    assert_eq!(config.limits.max_append_batch_bytes, 524_288);
    assert_eq!(config.timing.election_min_ms, 900);
    assert_eq!(config.timing.election_max_ms, 1800);
    assert_eq!(config.data_dir, PathBuf::from("data/node-1"));
    Ok(())
}

#[test]
fn load_reads_file_without_creating_data_directory() -> TestResult {
    let dir = TempDir::new()?;
    let file = dir.0.join("node.json");
    let data = dir.0.join("node-data");
    let mut value = example()?;
    replace(&mut value, "/data_dir", json!(data))?;
    fs::write(&file, serde_json::to_vec(&value)?)?;
    let config = NodeConfig::load(&file)?;
    assert_eq!(config.data_dir, data);
    assert!(!data.exists());
    Ok(())
}

#[test]
fn missing_file_reports_path_and_io_error() -> TestResult {
    let dir = TempDir::new()?;
    let file = dir.0.join("missing.json");
    let Err(ConfigError::Read { path, source }) = NodeConfig::load(&file) else {
        return Err("missing file must report a read error".into());
    };
    assert_eq!(path, file);
    assert_eq!(source.kind(), std::io::ErrorKind::NotFound);
    Ok(())
}

#[test]
fn malformed_json_utf8_and_multiple_documents_are_rejected() {
    for bytes in [b"{".as_slice(), b"{}{}", b"null", b"[]", &[0xff]] {
        assert!(matches!(
            NodeConfig::from_json(bytes),
            Err(ConfigError::Json(_))
        ));
    }
}

#[test]
fn unknown_fields_are_rejected_at_each_object_level() -> TestResult {
    for pointer in ["", "/limits", "/timing", "/initial_configuration"] {
        let mut config = example()?;
        config
            .pointer_mut(pointer)
            .and_then(Value::as_object_mut)
            .ok_or("test object")?
            .insert("typo".into(), json!(1));
        let Err(ConfigError::Json(error)) = parse(&config) else {
            return Err("unknown field must fail".into());
        };
        assert!(error.to_string().contains("typo"));
    }
    Ok(())
}

#[test]
fn missing_fields_do_not_silently_use_defaults() -> TestResult {
    for (pointer, key) in [
        ("", "mode"),
        ("/limits", "max_frame_bytes"),
        ("/timing", "heartbeat_ms"),
    ] {
        let mut config = example()?;
        config
            .pointer_mut(pointer)
            .and_then(Value::as_object_mut)
            .ok_or("test object")?
            .remove(key);
        assert!(matches!(parse(&config), Err(ConfigError::Json(_))));
    }
    Ok(())
}

#[test]
fn duplicate_fields_and_voter_ids_are_rejected_before_map_overwrite() -> TestResult {
    let duplicate_id = EXAMPLE.replace("\"node-2\":", "\"node-1\":");
    let Err(ConfigError::Json(error)) = NodeConfig::from_json(duplicate_id.as_bytes()) else {
        return Err("duplicate voter identity must fail".into());
    };
    assert!(
        error
            .to_string()
            .contains("duplicate initial_configuration.voters node ID")
    );
    let duplicate_field = EXAMPLE.replacen(
        "\"cluster_id\":",
        "\"cluster_id\":\"other\",\"cluster_id\":",
        1,
    );
    assert!(matches!(
        NodeConfig::from_json(duplicate_field.as_bytes()),
        Err(ConfigError::Json(_))
    ));
    Ok(())
}

#[test]
fn invalid_types_numbers_and_mode_are_rejected() -> TestResult {
    for (pointer, value) in [
        ("/mode", json!("leader")),
        ("/limits/max_frame_bytes", json!(-1)),
        ("/limits/max_command_bytes", json!(1.5)),
        ("/timing/heartbeat_ms", json!("200")),
        ("/data_dir", Value::Null),
        ("/node_id", json!("")),
    ] {
        let mut config = example()?;
        replace(&mut config, pointer, value)?;
        assert!(matches!(parse(&config), Err(ConfigError::Json(_))));
    }
    Ok(())
}

#[test]
fn blank_identity_and_data_path_are_rejected() -> TestResult {
    for (pointer, field, value) in [
        ("/cluster_id", "cluster_id", " "),
        ("/node_id", "node_id", "\t"),
        ("/data_dir", "data_dir", ""),
        ("/data_dir", "data_dir", "\0"),
        (
            "/initial_configuration/voters/node-1",
            "initial_configuration.voters.node-1",
            "",
        ),
    ] {
        let mut config = example()?;
        replace(&mut config, pointer, json!(value))?;
        invalid(&config, field)?;
    }
    Ok(())
}

#[test]
fn listening_requires_literal_ip_and_nonzero_port() -> TestResult {
    for address in [
        "localhost:7001",
        "127.0.0.1:0",
        "127.0.0.1",
        "127.0.0.1:65536",
    ] {
        let mut config = example()?;
        replace(&mut config, "/listen_address", json!(address))?;
        invalid(&config, "listen_address")?;
    }
    for address in ["0.0.0.0:7001", "[::]:7001", "[::1]:7001"] {
        let mut config = example()?;
        replace(&mut config, "/listen_address", json!(address))?;
        parse(&config)?;
    }
    Ok(())
}

#[test]
fn advertised_addresses_reject_wildcards_bad_hosts_and_ports() -> TestResult {
    for address in [
        "0.0.0.0:7001",
        "[::]:7001",
        "node:0",
        "node:65536",
        "node",
        "http://node:7001",
        "node:7001/path",
        "a b:7001",
        "a..b:7001",
        "::1:7001",
    ] {
        let mut config = example()?;
        replace(&mut config, "/advertise_address", json!(address))?;
        invalid(&config, "advertise_address")?;
    }
    Ok(())
}

#[test]
fn dns_and_ipv6_endpoints_are_accepted_without_resolution() -> TestResult {
    for address in [
        "node-1:7001",
        "raft_node.example:7001",
        "[2001:db8::1]:7001",
    ] {
        let mut config = example()?;
        replace(&mut config, "/advertise_address", json!(address))?;
        replace(
            &mut config,
            "/initial_configuration/voters/node-1",
            json!(address),
        )?;
        parse(&config)?;
    }
    Ok(())
}

#[test]
fn initial_configuration_requires_four_voters_at_index_zero() -> TestResult {
    let mut config = example()?;
    replace(&mut config, "/initial_configuration/index", json!(1))?;
    invalid(&config, "initial_configuration.index")?;
    let mut config = example()?;
    config
        .pointer_mut("/initial_configuration/voters")
        .and_then(Value::as_object_mut)
        .ok_or("voters")?
        .remove("node-4");
    invalid(&config, "initial_configuration.voters")?;
    Ok(())
}

#[test]
fn duplicate_endpoints_are_rejected_with_dns_case_normalization() -> TestResult {
    let mut config = example()?;
    replace(
        &mut config,
        "/initial_configuration/voters/node-2",
        json!("127.0.0.1:7001"),
    )?;
    invalid(&config, "initial_configuration.voters.node-2")?;
    replace(
        &mut config,
        "/initial_configuration/voters/node-1",
        json!("NODE:7001"),
    )?;
    replace(
        &mut config,
        "/initial_configuration/voters/node-2",
        json!("node:7001"),
    )?;
    invalid(&config, "initial_configuration.voters.node-2")?;
    Ok(())
}

#[test]
fn endpoint_normalization_matches_trailing_dns_dot_without_rewriting_config() -> TestResult {
    let mut config = example()?;
    replace(&mut config, "/advertise_address", json!("NODE-1.:07001"))?;
    replace(
        &mut config,
        "/initial_configuration/voters/node-1",
        json!("node-1:7001"),
    )?;
    let parsed = parse(&config)?;
    assert_eq!(parsed.advertise_address, "NODE-1.:07001");
    replace(
        &mut config,
        "/initial_configuration/voters/node-2",
        json!("node-1.:7001"),
    )?;
    invalid(&config, "initial_configuration.voters.node-2")?;
    Ok(())
}

#[test]
fn bootstrap_identity_and_address_must_match_initial_voter() -> TestResult {
    let mut config = example()?;
    replace(&mut config, "/node_id", json!("node-5"))?;
    invalid(&config, "mode")?;
    replace(&mut config, "/node_id", json!("node-1"))?;
    replace(&mut config, "/advertise_address", json!("127.0.0.1:9001"))?;
    invalid(&config, "advertise_address")?;
    Ok(())
}

#[test]
fn join_uses_same_initial_configuration_but_distinct_identity_and_endpoint() -> TestResult {
    let original = NodeConfig::from_json(EXAMPLE.as_bytes())?;
    let mut config = example()?;
    replace(&mut config, "/mode", json!("join"))?;
    invalid(&config, "mode")?;
    replace(&mut config, "/node_id", json!("node-5"))?;
    invalid(&config, "advertise_address")?;
    replace(&mut config, "/advertise_address", json!("node-5:7005"))?;
    let joined = parse(&config)?;
    assert_eq!(joined.mode, StartupMode::Join);
    assert_eq!(joined.initial_configuration, original.initial_configuration);
    Ok(())
}

#[test]
fn every_limit_must_be_nonzero() -> TestResult {
    let fields = example()?
        .get("limits")
        .and_then(Value::as_object)
        .ok_or("limits")?
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    for field in fields {
        let mut config = example()?;
        replace(&mut config, &format!("/limits/{field}"), json!(0))?;
        invalid(&config, &format!("limits.{field}"))?;
    }
    Ok(())
}

#[test]
fn frame_limit_and_payload_budgets_are_checked() -> TestResult {
    for (pointer, field, value) in [
        (
            "/limits/max_frame_bytes",
            "limits.max_frame_bytes",
            4_294_967_296_u64,
        ),
        ("/limits/max_frame_bytes", "limits.max_frame_bytes", 1024),
        (
            "/limits/max_command_bytes",
            "limits.max_command_bytes",
            1_048_575,
        ),
        (
            "/limits/max_append_batch_bytes",
            "limits.max_append_batch_bytes",
            1_048_575,
        ),
        (
            "/limits/snapshot_chunk_bytes",
            "limits.snapshot_chunk_bytes",
            800_000,
        ),
    ] {
        let mut config = example()?;
        replace(&mut config, pointer, json!(value))?;
        invalid(&config, field)?;
    }
    Ok(())
}

#[test]
fn base64_size_arithmetic_cannot_overflow() -> TestResult {
    let mut config = example()?;
    replace(
        &mut config,
        "/limits/snapshot_chunk_bytes",
        json!(usize::MAX),
    )?;
    invalid(&config, "limits.snapshot_chunk_bytes")?;
    Ok(())
}

#[test]
fn channel_capacity_above_tokio_limit_is_rejected() -> TestResult {
    let mut config = example()?;
    replace(
        &mut config,
        "/limits/actor_channel_capacity",
        json!(usize::MAX),
    )?;
    invalid(&config, "limits.actor_channel_capacity")?;
    Ok(())
}

#[test]
fn exact_payload_budget_and_base64_padding_boundaries_are_enforced() -> TestResult {
    let mut config = NodeConfig::from_json(EXAMPLE.as_bytes())?;
    let reserve = serde_json::to_vec(&config.initial_configuration)?.len() + 4096;
    let budget = config.limits.max_frame_bytes - reserve;
    config.limits.max_command_bytes = budget;
    config.limits.max_append_batch_bytes = budget;
    config.limits.snapshot_chunk_bytes = budget / 4 * 3;
    config.validate()?;
    config.limits.snapshot_chunk_bytes += 1;
    assert!(
        matches!(config.validate(), Err(ConfigError::Invalid { field, .. }) if field == "limits.snapshot_chunk_bytes")
    );
    Ok(())
}

#[test]
fn timing_is_positive_and_election_range_exceeds_heartbeat() -> TestResult {
    for field in [
        "heartbeat_ms",
        "election_min_ms",
        "election_max_ms",
        "rpc_timeout_ms",
        "client_deadline_ms",
    ] {
        let mut config = example()?;
        replace(&mut config, &format!("/timing/{field}"), json!(0))?;
        invalid(&config, &format!("timing.{field}"))?;
    }
    for (pointer, field, value) in [
        ("/timing/heartbeat_ms", "timing.heartbeat_ms", 900),
        ("/timing/election_max_ms", "timing.election_max_ms", 900),
        ("/timing/election_max_ms", "timing.election_max_ms", 899),
    ] {
        let mut config = example()?;
        replace(&mut config, pointer, json!(value))?;
        invalid(&config, field)?;
    }
    Ok(())
}

#[test]
fn validation_can_be_repeated_after_programmatic_changes() -> TestResult {
    let mut config = NodeConfig::from_json(EXAMPLE.as_bytes())?;
    config.timing.heartbeat_ms = config.timing.election_min_ms;
    assert!(
        matches!(config.validate(), Err(ConfigError::Invalid { field, .. }) if field == "timing.heartbeat_ms")
    );
    Ok(())
}
