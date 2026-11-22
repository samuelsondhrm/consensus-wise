//! Snapshot creation, chunked transfer and catch-up through four real cores.
use raft_types::{
    ClientCommand, ClientRequest, ClientResponse, ClientSuccess, Effect, LocalToken, LogEntry,
    LogPayload, LogicalTime, NodeId, Operation, RaftEvent, RequestKey, RpcRequest, RpcResponse,
};
use std::collections::BTreeSet;

use crate::elections::{ElectionCluster, SNAPSHOT_CHUNK_BYTES, TestResult};
use crate::support::node;

const NODES: [&str; 4] = ["n1", "n2", "n3", "n4"];
const WRITES: u64 = 10;

fn write(token: u64) -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key: RequestKey {
            client_id: "writer".into(),
            request_id: token.to_string(),
        },
        // Values large enough that the snapshot spans several chunks.
        request: ClientRequest::Execute(ClientCommand::Single(Operation::Set {
            key: format!("k{token}"),
            value: "v".repeat(64),
        })),
        deadline: LogicalTime(u64::MAX),
    }
}

fn applied_writes(cluster: &ElectionCluster, id: &str) -> TestResult<BTreeSet<u64>> {
    let entries: &[LogEntry] = cluster.applied.get(&node(id)?).map_or(&[], Vec::as_slice);
    Ok(entries
        .iter()
        .filter_map(|entry| match &entry.payload {
            LogPayload::Client { key, .. } => key.request_id.parse().ok(),
            _ => None,
        })
        .collect())
}

fn successes(cluster: &ElectionCluster) -> BTreeSet<u64> {
    cluster
        .replies
        .iter()
        .filter(|(_, _, response)| {
            matches!(
                response,
                ClientResponse::Success(ClientSuccess::Execution(_))
            )
        })
        .map(|(_, token, _)| token.0)
        .collect()
}

fn snapshot_index(cluster: &ElectionCluster, id: &str) -> TestResult<u64> {
    let core = cluster.sim.node(&node(id)?).ok_or("node missing")?;
    Ok(core
        .log_view(None, Some(0))
        .snapshot_meta
        .map_or(0, |meta| meta.last_included_index.0))
}

/// Snapshot requests the leader sent to `peer`, as (offset, done).
fn snapshot_requests(cluster: &ElectionCluster, peer: &NodeId) -> Vec<(u64, bool)> {
    cluster
        .sim
        .trace
        .iter()
        .filter(|(delivery, _)| &delivery.node_id == peer)
        .filter_map(|(delivery, _)| match &delivery.event {
            RaftEvent::RpcReceived {
                message: RpcRequest::Snapshot(request),
                ..
            } => Some((request.offset, request.done)),
            _ => None,
        })
        .collect()
}

/// n4 is down while n1 commits and compacts every write, so it can only
/// catch up through a snapshot.
fn compacted_behind_n4() -> TestResult<ElectionCluster> {
    let mut cluster = ElectionCluster::with_snapshots(4)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    cluster.run_until(|c| Ok(c.applied.len() == NODES.len()))?;
    cluster.crash("n4")?;
    let at = cluster.sim.now().0 + 1;
    for token in 1..=WRITES {
        cluster.schedule(node("n1")?, at, write(token))?;
    }
    cluster.run_until(|c| {
        Ok(successes(c) == (1..=WRITES).collect() && snapshot_index(c, "n1")? >= 8)
    })?;
    Ok(cluster)
}

fn rejoin_n4(cluster: &mut ElectionCluster) -> TestResult {
    // A late election deadline keeps n4 a follower while it catches up.
    let at = cluster.sim.now().0 + 5000;
    cluster.restart("n4", at)?;
    cluster.run_until(|c| Ok(applied_writes(c, "n4")? == (1..=WRITES).collect()))
}

fn applied_prefixes_agree(cluster: &ElectionCluster) -> TestResult {
    for a in NODES {
        for b in NODES {
            let (Some(x), Some(y)) = (
                cluster.applied.get(&node(a)?),
                cluster.applied.get(&node(b)?),
            ) else {
                continue;
            };
            cluster.check(
                x.iter().zip(y).all(|(a, b)| a == b),
                &format!("{a} and {b} applied different entries"),
            )?;
        }
    }
    Ok(())
}

#[test]
fn applied_entries_trigger_snapshots_that_compact_every_log() -> TestResult {
    let mut cluster = compacted_behind_n4()?;
    // Followers learn the commit index on the next heartbeat.
    cluster.run_until(|c| {
        Ok(["n2", "n3"]
            .iter()
            .all(|id| snapshot_index(c, id).is_ok_and(|index| index >= 8)))
    })?;
    for id in ["n1", "n2", "n3"] {
        let boundary = snapshot_index(&cluster, id)?;
        let retained = cluster
            .sim
            .node(&node(id)?)
            .ok_or("node missing")?
            .log_view(None, None)
            .entries;
        cluster.check(
            retained.iter().all(|entry| entry.entry.index.0 > boundary),
            "compacted entries are still retained",
        )?;
    }
    applied_prefixes_agree(&cluster)
}

#[test]
fn follower_behind_the_compacted_log_catches_up_through_a_snapshot() -> TestResult {
    let mut cluster = compacted_behind_n4()?;
    rejoin_n4(&mut cluster)?;
    let n4 = node("n4")?;
    let requests = snapshot_requests(&cluster, &n4);
    cluster.check(
        requests.len() >= 2 && requests.last().is_some_and(|(_, done)| *done),
        "snapshot was not sent in several chunks ending with done",
    )?;
    cluster.check(
        cluster.sim.trace.iter().any(|(delivery, effects)| {
            delivery.node_id == n4
                && effects
                    .iter()
                    .any(|effect| matches!(effect, Effect::InstallSnapshot { .. }))
        }),
        "n4 never installed a snapshot",
    )?;
    cluster.check(snapshot_index(&cluster, "n4")? >= 8, "n4 has no snapshot")?;
    applied_prefixes_agree(&cluster)?;

    // The installed snapshot and retained log survive a restart.
    let at = cluster.sim.now().0 + 5000;
    cluster.restart("n4", at)?;
    cluster.check(
        cluster.status("n4")?.commit_index.0 >= 8,
        "restart lost the installed snapshot boundary",
    )?;
    cluster.run_until(|c| Ok(applied_writes(c, "n4")? == (1..=WRITES).collect()))?;
    applied_prefixes_agree(&cluster)
}

#[test]
fn interrupted_snapshot_transfer_resumes_from_the_followers_offset() -> TestResult {
    let mut cluster = compacted_behind_n4()?;
    let first_chunk = u64::try_from(SNAPSHOT_CHUNK_BYTES)?;
    // Lose the reply to the second chunk; n4 has already staged it.
    cluster.drop_snapshot_reply_after = Some(first_chunk);
    rejoin_n4(&mut cluster)?;
    cluster.check(
        cluster.drop_snapshot_reply_after.is_none(),
        "no snapshot reply was dropped",
    )?;
    let n4 = node("n4")?;
    let requests = snapshot_requests(&cluster, &n4);
    cluster.check(
        requests.iter().filter(|(offset, _)| *offset == 0).count() == 1,
        "transfer restarted from offset 0",
    )?;
    cluster.check(
        requests
            .iter()
            .filter(|(offset, _)| *offset == first_chunk)
            .count()
            == 2,
        "the unanswered chunk was not resent",
    )?;
    // n4 answered the resent chunk with the offset it already reached.
    cluster.check(
        cluster.sim.trace.iter().any(|(delivery, _)| {
            matches!(&delivery.event, RaftEvent::RpcCompleted {
                peer,
                result: Ok(RpcResponse::Snapshot(reply)),
                ..
            } if peer == &n4 && !reply.accepted && reply.next_offset == 2 * first_chunk)
        }),
        "n4 did not report its resume offset",
    )?;
    applied_prefixes_agree(&cluster)
}
