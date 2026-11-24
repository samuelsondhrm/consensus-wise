//! Replication through four real cores: commitment, apply, catch-up and repair.
use raft_types::{
    ClientCommand, ClientRequest, ClientResponse, ClientResult, ClientSuccess, LocalToken,
    LogEntry, LogPayload, LogicalTime, Operation, OperationResult, Outcome, RaftEvent, RequestKey,
    Role,
};
use std::collections::BTreeSet;

use crate::elections::{ElectionCluster, TestResult};
use crate::support::node;

const NODES: [&str; 4] = ["n1", "n2", "n3", "n4"];

fn write(token: u64, command: ClientCommand) -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key: RequestKey {
            client_id: "writer".into(),
            request_id: token.to_string(),
        },
        request: ClientRequest::Execute(command),
        deadline: LogicalTime(u64::MAX),
    }
}

fn submit(cluster: &mut ElectionCluster, to: &str, tokens: &[u64]) -> TestResult {
    let at = cluster.sim.now().0 + 1;
    for &token in tokens {
        let command = ClientCommand::Single(Operation::Set {
            key: format!("k{token}"),
            value: "v".into(),
        });
        cluster.schedule(node(to)?, at, write(token, command))?;
    }
    Ok(())
}

/// Tokens of the client writes `id` has applied.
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

fn tokens(range: std::ops::RangeInclusive<u64>) -> BTreeSet<u64> {
    range.collect()
}

/// The durable leader of the highest term; a cut-off stale leader may still exist.
fn leader(cluster: &ElectionCluster) -> TestResult<Option<&'static str>> {
    let mut best = None;
    for id in NODES {
        let status = cluster.status(id)?;
        if status.role == Role::Leader
            && cluster.durable_leader(id, status.term.0)?
            && best.is_none_or(|(term, _)| status.term > term)
        {
            best = Some((status.term, id));
        }
    }
    Ok(best.map(|(_, id)| id))
}

#[test]
fn writes_commit_on_quorum_and_every_node_applies_the_same_prefix() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    submit(&mut cluster, "n1", &[1, 2])?;
    let transaction = ClientCommand::Transaction(vec![
        Operation::Append {
            key: "k1".into(),
            value: "!".into(),
        },
        Operation::Get { key: "k1".into() },
    ]);
    cluster.schedule(node("n1")?, cluster.sim.now().0 + 1, write(3, transaction))?;
    cluster.run_until(|c| {
        Ok(successes(c) == tokens(1..=3)
            && NODES
                .iter()
                .all(|id| applied_writes(c, id).is_ok_and(|w| w == tokens(1..=3))))
    })?;
    let expected =
        ClientResponse::Success(ClientSuccess::Execution(ClientResult::Transaction(vec![
            OperationResult::Ok {},
            OperationResult::Value("v!".into()),
        ])));
    cluster.check(
        cluster
            .replies
            .iter()
            .any(|(_, token, reply)| *token == LocalToken(3) && *reply == expected),
        "transaction did not observe its own append to the preceding write",
    )?;
    cluster.check(
        cluster
            .replies
            .iter()
            .all(|(owner, _, _)| owner.as_ref() == "n1"),
        "a non-leader answered a write",
    )?;
    for id in NODES {
        cluster.check(
            cluster.status(id)?.commit_index.0 >= 4,
            "commit index did not cover the no-op and three writes",
        )?;
    }
    Ok(())
}

#[test]
fn isolated_follower_misses_writes_then_catches_up() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    cluster.isolated.insert(node("n4")?);
    submit(&mut cluster, "n1", &[1, 2, 3])?;
    // Three of four voters are a quorum.
    cluster.run_until(|c| Ok(successes(c) == tokens(1..=3)))?;
    cluster.check(
        applied_writes(&cluster, "n4")?.is_empty(),
        "isolated follower applied writes",
    )?;
    cluster.isolated.clear();
    cluster.run_until(|c| Ok(applied_writes(c, "n4")? == tokens(1..=3)))
}

#[test]
fn stale_leader_suffix_is_truncated_and_its_waiter_gets_unknown() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    // Every node has applied the committed term-1 no-op.
    cluster.run_until(|c| Ok(c.applied.len() == NODES.len()))?;
    cluster.isolated.insert(node("n1")?);
    // Appended by the cut-off leader but never replicated.
    submit(&mut cluster, "n1", &[1])?;
    cluster.run_until(|c| Ok(leader(c)?.is_some_and(|id| id != "n1")))?;
    let new_leader = leader(&cluster)?.ok_or("no new leader")?;
    submit(&mut cluster, new_leader, &[2])?;
    cluster.run_until(|c| Ok(successes(c).contains(&2)))?;
    cluster.isolated.clear();
    cluster.run_until(|c| {
        Ok(applied_writes(c, "n1")?.contains(&2)
            && c.replies
                .iter()
                .any(|(owner, token, _)| owner.as_ref() == "n1" && token.0 == 1))
    })?;
    for id in NODES {
        cluster.check(
            !applied_writes(&cluster, id)?.contains(&1),
            "the uncommitted stale-leader write was applied",
        )?;
    }
    cluster.check(
        cluster.replies.iter().any(|(_, token, response)| {
            token.0 == 1
                && matches!(response, ClientResponse::Error(e) if e.outcome == Outcome::Unknown)
        }),
        "stale proposal was not answered with an unknown outcome",
    )
}

#[test]
fn restarted_follower_replays_committed_prefix_from_durable_log() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    submit(&mut cluster, "n1", &[1, 2])?;
    cluster.run_until(|c| {
        Ok(successes(c) == tokens(1..=2) && applied_writes(c, "n3")? == tokens(1..=2))
    })?;
    let at = cluster.sim.now().0 + 1500;
    cluster.restart("n3", at)?;
    cluster.check(
        cluster.status("n3")?.commit_index.0 == 0,
        "recovered suffix was marked committed",
    )?;
    submit(&mut cluster, "n1", &[3])?;
    // The fresh state machine re-applies the whole committed prefix once.
    cluster.run_until(|c| Ok(applied_writes(c, "n3")? == tokens(1..=3)))
}
