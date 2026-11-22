//! Deterministic partition checks against four real Raft cores.
use raft_types::{
    ClientCommand, ClientRequest, ClientResponse, Effect, LocalToken, LogicalTime, Operation,
    RaftEvent, RequestKey, RpcRequest, RpcResponse, TransportError,
};
use std::collections::BTreeSet;

use crate::elections::{ElectionCluster, TestResult};
use crate::support::node;

const SCHEDULE_SEED: u64 = 0x5343_0001;
const NODES: [&str; 4] = ["n1", "n2", "n3", "n4"];

fn client(token: u64, request: ClientRequest) -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key: RequestKey {
            client_id: "partition-test".into(),
            request_id: token.to_string(),
        },
        request,
        deadline: LogicalTime(u64::MAX),
    }
}

fn write(token: u64) -> RaftEvent {
    client(
        token,
        ClientRequest::Execute(ClientCommand::Single(Operation::Set {
            key: format!("key-{token}"),
            value: format!("value-{token}"),
        })),
    )
}

fn read(token: u64, key: &str) -> RaftEvent {
    client(
        token,
        ClientRequest::Execute(ClientCommand::Single(Operation::Get { key: key.into() })),
    )
}

fn successful_writes(cluster: &ElectionCluster) -> BTreeSet<u64> {
    cluster
        .replies
        .iter()
        .filter(|(_, _, response)| {
            matches!(
                response,
                ClientResponse::Success(raft_types::ClientSuccess::Execution(_))
            )
        })
        .map(|(_, token, _)| token.0)
        .collect()
}

fn applied<'a>(cluster: &'a ElectionCluster, id: &str) -> TestResult<&'a [raft_types::LogEntry]> {
    Ok(cluster.applied.get(&node(id)?).map_or(&[], Vec::as_slice))
}

fn establish_prefix(cluster: &mut ElectionCluster) -> TestResult<Vec<raft_types::LogEntry>> {
    cluster.run_until(|c| c.durable_leader("n1", 1))?;
    cluster.run_until(|c| {
        Ok(NODES
            .iter()
            .all(|id| applied(c, id).is_ok_and(|entries| !entries.is_empty())))
    })?;

    // Establish an identical committed prefix before the partition.
    cluster.schedule(node("n1")?, cluster.sim.now().0 + 1, write(1))?;
    cluster.run_until(|c| {
        Ok(successful_writes(c).contains(&1)
            && NODES.iter().all(|id| {
                applied(c, id).is_ok_and(|entries| {
                    entries.iter().any(|entry| {
                        matches!(&entry.payload,
                    raft_types::LogPayload::Client { key, .. } if key.request_id == "1")
                    })
                })
            }))
    })?;
    let committed_prefix = applied(cluster, "n1")?.to_vec();
    cluster.check(
        NODES
            .iter()
            .all(|id| applied(cluster, id).is_ok_and(|entries| entries == committed_prefix)),
        "nodes did not begin the split with a matching applied prefix",
    )?;
    Ok(committed_prefix)
}

fn check_two_two_split(
    cluster: &mut ElectionCluster,
    committed_prefix: &[raft_types::LogEntry],
) -> TestResult {
    // Deterministic script: at the current logical time, drop every cross-cut
    // RPC request/reply; same-side RPCs retain the harness's fixed 2ms legs.
    cluster.partition_2_2();
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(node("n1")?, at, write(2))?;
    cluster.schedule(node("n1")?, at, read(3, "key-2"))?;

    cluster.run_until(|c| {
        Ok(c.sim
            .trace
            .iter()
            .filter(|(delivery, _)| {
                matches!(
                    &delivery.event,
                    RaftEvent::RpcCompleted {
                        peer,
                        result: Err(TransportError::Timeout),
                        ..
                    } if delivery.at.0 >= at && (peer.as_ref() == "n2" || peer.as_ref() == "n4")
                )
            })
            .count()
            >= 4)
    })?;
    cluster.check(
        !successful_writes(cluster).contains(&2),
        &format!("seed {SCHEDULE_SEED}: 2+2 partition committed the fresh write"),
    )?;
    cluster.check(
        !cluster.replies.iter().any(|(_, token, response)| {
            token.0 == 3 && matches!(response, ClientResponse::Success(_))
        }),
        "partitioned read unexpectedly received success",
    )?;
    cluster.check(
        !cluster.replies.iter().any(|(_, token, response)| {
            token.0 == 2 && matches!(response, ClientResponse::Success(_))
        }),
        "partitioned write unexpectedly received success",
    )?;
    cluster.check(
        !cluster.sim.trace.iter().any(|(_, effects)| {
            effects.iter().any(|effect| {
                matches!(
                    effect,
                    Effect::ServeRead {
                        local_token: LocalToken(3),
                        ..
                    }
                )
            })
        }),
        "partitioned read produced ServeRead",
    )?;
    cluster.check(
        applied(cluster, "n1")? == committed_prefix,
        "partitioned write advanced the leader's applied prefix",
    )?;
    cluster.check(
        cluster.status("n1")?.role == raft_types::Role::Leader,
        "old leader unexpectedly stepped down before completing the partition check",
    )?;
    Ok(())
}

fn progress_three_one_and_heal(cluster: &mut ElectionCluster) -> TestResult {
    // Heal the 2+2 cut, then isolate only n4: n1,n2,n3 are a 3/4 quorum.
    cluster.heal();
    cluster.isolated.insert(node("n4")?);
    // Delay n3's Append replies by 100ms. The baseline peer n2 reply arrives
    // first, giving the deterministic response reordering used in this run.
    cluster.delay_responses("n1", "n3", 100)?;
    let progress_trace_start = cluster.sim.trace.len();
    cluster.schedule(node("n1")?, cluster.sim.now().0 + 1, write(4))?;
    cluster.run_until(|c| {
        Ok(successful_writes(c).contains(&4)
            && ["n1", "n2", "n3"].iter().all(|id| {
                applied(c, id).is_ok_and(|entries| {
                    entries.iter().any(|entry| {
                        matches!(&entry.payload,
                    raft_types::LogPayload::Client { key, .. } if key.request_id == "4")
                    })
                })
            }))
    })?;
    let write_rpc = |peer: &str| {
        cluster
            .sim
            .trace
            .iter()
            .skip(progress_trace_start)
            .flat_map(|(_, effects)| effects)
            .find_map(|effect| match effect {
                Effect::SendRpc {
                    rpc_id,
                    peer: target,
                    message: RpcRequest::Append(append),
                    ..
                } if target.as_ref() == peer
                    && append.entries.iter().any(|entry| {
                        matches!(&entry.payload,
                        raft_types::LogPayload::Client { key, .. } if key.request_id == "4")
                    }) =>
                {
                    Some(*rpc_id)
                }
                _ => None,
            })
    };
    let response_at = |rpc_id| {
        cluster
            .sim
            .trace
            .iter()
            .find_map(|(delivery, _)| match &delivery.event {
                RaftEvent::RpcCompleted {
                    rpc_id: completed,
                    result: Ok(RpcResponse::Append(_)),
                    ..
                } if *completed == rpc_id => Some(delivery.at.0),
                _ => None,
            })
    };
    cluster.check(
        write_rpc("n2")
            .and_then(response_at)
            .zip(write_rpc("n3").and_then(response_at))
            .is_some_and(|(n2, n3)| n2 < n3),
        "scripted 100ms n3 response delay did not reorder the n2/n3 replies",
    )?;
    cluster.isolated.clear();
    cluster.run_until(|c| {
        Ok(NODES.iter().all(|id| {
            applied(c, id).is_ok_and(|entries| {
                entries.iter().any(|entry| {
                    matches!(&entry.payload,
                raft_types::LogPayload::Client { key, .. } if key.request_id == "4")
                })
            })
        }))
    })?;
    let expected = applied(cluster, "n1")?.to_vec();
    cluster.check(
        NODES
            .iter()
            .all(|id| applied(cluster, id).is_ok_and(|entries| entries == expected)),
        "healed nodes did not converge on the same applied prefix",
    )?;
    Ok(())
}

#[test]
fn established_leader_loses_write_and_read_authority_in_two_two_then_three_one_progresses()
-> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    let prefix = establish_prefix(&mut cluster)?;
    check_two_two_split(&mut cluster, &prefix)?;
    progress_three_one_and_heal(&mut cluster)
}
