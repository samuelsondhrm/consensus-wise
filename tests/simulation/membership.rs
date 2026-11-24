use std::collections::BTreeSet;

use raft_core::membership::{effective_configuration, has_quorum};
use raft_types::{
    ClientCommand, ClientRequest, ClientResponse, ClientSuccess, Configuration,
    ConfigurationChange, Effect, ErrorCode, LocalToken, LogEntry, LogIndex, LogPayload,
    LogicalTime, Member, Operation, Outcome, RaftEvent, RequestKey, Role, Term,
};

use crate::elections::{ElectionCluster, TestResult};
use crate::support::{node, recovered};

#[test]
fn four_voters_require_three_distinct_eligible_acks() -> Result<(), Box<dyn std::error::Error>> {
    let configuration = recovered()?.initial_configuration;
    let mut acknowledgments = BTreeSet::from([node("n1")?, node("n2")?, node("learner")?]);
    assert!(!has_quorum(&configuration, &acknowledgments));
    acknowledgments.insert(node("n2")?);
    assert!(!has_quorum(&configuration, &acknowledgments));
    acknowledgments.insert(node("n3")?);
    assert!(has_quorum(&configuration, &acknowledgments));
    Ok(())
}

#[test]
fn latest_uncommitted_configuration_is_effective_and_truncation_restores_prior()
-> Result<(), Box<dyn std::error::Error>> {
    let boundary = recovered()?.initial_configuration;
    let mut expanded = boundary.clone();
    expanded.index = LogIndex(5);
    expanded.voters.insert(node("n5")?, "localhost:7005".into());
    let mut suffix = vec![LogEntry {
        index: LogIndex(5),
        term: Term(2),
        payload: LogPayload::ConfigChange {
            key: RequestKey {
                client_id: "admin".into(),
                request_id: "1".into(),
            },
            change: ConfigurationChange::Add {
                member: Member {
                    node_id: node("n5")?,
                    address: "localhost:7005".into(),
                },
            },
            resulting_configuration: expanded.clone(),
        },
    }];
    assert_eq!(effective_configuration(&boundary, &suffix), &expanded);
    suffix.clear();
    assert_eq!(effective_configuration(&boundary, &suffix), &boundary);
    Ok(())
}

fn request(token: u64, id: u64, request: ClientRequest, deadline: u64) -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key: RequestKey {
            client_id: "admin".into(),
            request_id: id.to_string(),
        },
        request,
        deadline: LogicalTime(deadline),
    }
}

fn configuration(cluster: &ElectionCluster, token: u64) -> Option<&Configuration> {
    cluster
        .replies
        .iter()
        .find_map(|(_, id, response)| match response {
            ClientResponse::Success(ClientSuccess::Configuration(config)) if id.0 == token => {
                Some(config)
            }
            _ => None,
        })
}

#[test]
fn staged_add_serializes_with_leader_removal_and_retries_after_failover() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.add_node("n5", 1400)?;
    cluster.isolated.insert(node("n5")?);
    cluster.run_until(|c| Ok(c.status("n1")?.commit_index.0 >= 1))?;
    let add = ClientRequest::ChangeMembership(ConfigurationChange::Add {
        member: Member {
            node_id: node("n5")?,
            address: "localhost:7005".into(),
        },
    });
    let remove = ClientRequest::ChangeMembership(ConfigurationChange::Remove {
        node_id: node("n1")?,
    });
    let write = ClientRequest::Execute(ClientCommand::Single(Operation::Set {
        key: "while-staged".into(),
        value: "committed".into(),
    }));
    let at = cluster.sim.now().0 + 1;
    for (token, command) in [(1, add), (2, remove.clone()), (3, write)] {
        cluster.schedule(node("n1")?, at, request(token, token, command, at + 4000))?;
    }
    cluster.run_until(|c| Ok(c.replies.iter().any(|(_, id, _)| id.0 == 3)))?;
    let staged = cluster.status("n1")?;
    assert_eq!(
        staged
            .staged_learners
            .first()
            .map(|member| member.node_id.as_ref()),
        Some("n5")
    );
    assert_eq!(staged.effective_configuration.voters.len(), 4);
    assert!(cluster.replies.iter().all(|(_, id, _)| id.0 == 3));
    cluster.isolated.clear();
    cluster.run_until(|c| Ok(configuration(c, 2).is_some()))?;
    let added = configuration(&cluster, 1).ok_or("add did not commit before removal")?;
    assert!(added.voters.contains_key(&node("n5")?));
    let removed = configuration(&cluster, 2)
        .ok_or("remove did not commit")?
        .clone();
    assert!(added.index < removed.index);
    assert!(!removed.voters.contains_key(&node("n1")?));
    assert_eq!(cluster.status("n1")?.role, Role::Follower);
    cluster.run_until(|c| {
        Ok(c.leaders.last_key_value().is_some_and(|(_, leader)| {
            c.status(leader.as_ref())
                .is_ok_and(|s| s.term.0 > 1 && s.commit_index > removed.index)
        }))
    })?;
    let leader = cluster
        .leaders
        .last_key_value()
        .ok_or("new leader missing")?
        .1
        .clone();
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(leader, at, request(4, 2, remove, at + 4000))?;
    cluster.run_until(|c| Ok(c.replies.iter().any(|(_, id, _)| id.0 == 4)))?;
    assert_eq!(configuration(&cluster, 4), Some(&removed));
    Ok(())
}

#[test]
fn new_leader_rolls_back_an_uncommitted_removal_recovered_from_disk() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| Ok(c.status("n1")?.commit_index.0 >= 1))?;
    cluster.isolated.insert(node("n1")?);
    let at = cluster.sim.now().0 + 1;
    let remove = ClientRequest::ChangeMembership(ConfigurationChange::Remove {
        node_id: node("n4")?,
    });
    cluster.schedule(node("n1")?, at, request(1, 1, remove, at + 4000))?;
    cluster.run_until(|c| {
        Ok(c.sim.trace.iter().any(|(delivery, _)| {
            delivery.node_id.as_ref() == "n1"
                && matches!(&delivery.event, RaftEvent::Persisted { result: Ok(receipt), .. }
                if receipt.durable_log_end.0 == 2 && delivery.at.0 >= at)
        }))
    })?;
    let old = cluster.status("n1")?;
    assert_eq!(old.effective_configuration.index, LogIndex(2));
    assert_eq!(old.committed_configuration.index, LogIndex(0));
    assert!(configuration(&cluster, 1).is_none());
    cluster.restart("n1", cluster.sim.now().0 + 5000)?;
    assert_eq!(
        cluster.status("n1")?.effective_configuration,
        old.effective_configuration
    );
    cluster.run_until(|c| {
        Ok(c.leaders.last_key_value().is_some_and(|(_, leader)| {
            leader.as_ref() != "n1"
                && c.status(leader.as_ref())
                    .is_ok_and(|s| s.commit_index.0 >= 2)
        }))
    })?;
    cluster.heal();
    cluster.run_until(|c| Ok(c.status("n1")?.commit_index.0 >= 2))?;
    let healed = cluster.status("n1")?;
    assert_eq!(healed.effective_configuration, old.committed_configuration);
    assert_eq!(healed.committed_configuration, old.committed_configuration);
    assert!(configuration(&cluster, 1).is_none());
    Ok(())
}

#[test]
fn expired_learner_does_not_block_the_queue_or_accept_a_conflicting_key() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| Ok(c.status("n1")?.commit_index.0 >= 1))?;
    let at = cluster.sim.now().0 + 1;
    let unreachable = ClientRequest::ChangeMembership(ConfigurationChange::Add {
        member: Member {
            node_id: node("n5")?,
            address: "localhost:7005".into(),
        },
    });
    let remove = ClientRequest::ChangeMembership(ConfigurationChange::Remove {
        node_id: node("n4")?,
    });
    for (token, key, command, deadline) in [
        (1, 1, unreachable, at + 500),
        (2, 1, remove.clone(), at + 4000),
        (3, 3, remove, at + 4000),
    ] {
        cluster.schedule(node("n1")?, at, request(token, key, command, deadline))?;
    }
    cluster.run_until(|c| Ok(configuration(c, 3).is_some()))?;
    for (token, code) in [(1, ErrorCode::Timeout), (2, ErrorCode::RequestConflict)] {
        assert!(cluster.replies.iter().any(|(_, id, response)| id.0 == token
            && matches!(response, ClientResponse::Error(error)
                if error.code == code && error.outcome == Outcome::NotSubmitted)));
    }
    let final_status = cluster.status("n1")?;
    assert_eq!(final_status.staged_learners, [] as [Member; 0]);
    assert_eq!(final_status.committed_configuration.voters.len(), 3);
    Ok(())
}

#[test]
fn staged_joiner_restores_compacted_kv_and_admin_retry_returns_original_configuration() -> TestResult
{
    let mut cluster = ElectionCluster::with_snapshots(1)?;
    let leader = node("n1")?;
    cluster.run_until(|c| {
        Ok(c.sim
            .node(&leader)
            .is_some_and(|core| core.log_view(None, None).snapshot_meta.is_some()))
    })?;
    let at = cluster.sim.now().0 + 1;
    let write = ClientRequest::Execute(ClientCommand::Single(Operation::Set {
        key: "before-compaction".into(),
        value: "durable".into(),
    }));
    cluster.schedule(leader.clone(), at, request(1, 1, write, at + 4000))?;
    cluster.run_until(|c| {
        Ok(c.sim.node(&leader).is_some_and(|core| {
            core.log_view(None, None)
                .snapshot_meta
                .is_some_and(|meta| meta.last_included_index.0 >= 2)
        }))
    })?;
    cluster.add_node("n5", cluster.sim.now().0 + 2000)?;
    let add = ClientRequest::ChangeMembership(ConfigurationChange::Add {
        member: Member {
            node_id: node("n5")?,
            address: "localhost:7005".into(),
        },
    });
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(leader.clone(), at, request(2, 2, add.clone(), at + 4000))?;
    cluster.run_until(|c| Ok(configuration(c, 2).is_some()))?;
    let committed = configuration(&cluster, 2).ok_or("add missing")?.clone();
    assert!(cluster.sim.trace.iter().any(|(delivery, effects)| {
        delivery.node_id.as_ref() == "n5"
            && effects
                .iter()
                .any(|effect| matches!(effect, Effect::InstallSnapshot { .. }))
    }));
    cluster.run_until(|c| {
        Ok(c.sim.node(&leader).is_some_and(|core| {
            core.log_view(None, None)
                .snapshot_meta
                .is_some_and(|meta| meta.last_included_index >= committed.index)
        }))
    })?;
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(leader.clone(), at, request(3, 2, add, at + 4000))?;
    cluster.run_until(|c| Ok(configuration(c, 3).is_some()))?;
    assert_eq!(configuration(&cluster, 3), Some(&committed));
    let log = cluster
        .sim
        .node(&leader)
        .ok_or("leader missing")?
        .log_view(None, None);
    assert_eq!(log.entries, [] as [raft_types::LogViewEntry; 0]);
    let joiner = node("n5")?;
    cluster.run_until(|c| {
        Ok(c.sim.node(&joiner).is_some_and(|core| {
            core.log_view(None, None)
                .snapshot_meta
                .is_some_and(|meta| meta.last_included_index >= committed.index)
        }))
    })?;
    cluster.restart("n5", cluster.sim.now().0 + 2000)?;
    assert_eq!(cluster.status("n5")?.committed_configuration, committed);
    Ok(())
}

#[test]
fn oversized_admin_entry_is_rejected_without_changing_the_voters() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| Ok(c.status("n1")?.commit_index.0 >= 1))?;
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(
        node("n1")?,
        at,
        RaftEvent::ClientReceived {
            local_token: LocalToken(1),
            key: RequestKey {
                client_id: "c".repeat(262_144),
                request_id: "1".into(),
            },
            request: ClientRequest::ChangeMembership(ConfigurationChange::Remove {
                node_id: node("n4")?,
            }),
            deadline: LogicalTime(at + 4000),
        },
    )?;
    cluster.run_until(|c| Ok(!c.replies.is_empty()))?;
    assert!(cluster.replies.iter().any(
        |(_, _, response)| matches!(response, ClientResponse::Error(error)
            if error.code == ErrorCode::FrameTooLarge && error.outcome == Outcome::NotSubmitted)
    ));
    assert_eq!(
        cluster.status("n1")?.effective_configuration.index,
        LogIndex(0)
    );
    Ok(())
}

#[test]
fn a_removed_voter_restarting_from_an_old_log_cannot_disrupt_the_leader() -> TestResult {
    let mut cluster = ElectionCluster::new(false)?;
    cluster.run_until(|c| Ok(c.status("n1")?.last_applied.0 >= 1))?;
    cluster.crash("n4")?;
    let at = cluster.sim.now().0 + 1;
    cluster.schedule(
        node("n1")?,
        at,
        request(
            1,
            1,
            ClientRequest::ChangeMembership(ConfigurationChange::Remove {
                node_id: node("n4")?,
            }),
            at + 4000,
        ),
    )?;
    cluster.run_until(|c| Ok(configuration(c, 1).is_some()))?;
    let at = cluster.sim.now().0 + 50;
    cluster.restart("n4", at)?;
    assert_eq!(
        cluster.status("n4")?.effective_configuration.index,
        LogIndex(0)
    );
    cluster.run_until(|c| {
        Ok(c.sim.trace.iter().any(|(delivery, effects)| {
            delivery.node_id.as_ref() == "n1"
                && matches!(&delivery.event, RaftEvent::RpcReceived { from, message: raft_types::RpcRequest::Vote(vote), .. }
                    if from.as_ref() == "n4" && vote.term > Term(1))
                && effects.iter().any(|effect| matches!(effect, Effect::ReplyRpc {
                    response: raft_types::RpcResponse::Vote(reply), ..
                } if !reply.vote_granted && reply.term == Term(1)))
        }))
    })?;
    assert_eq!(cluster.status("n1")?.role, Role::Leader);
    Ok(())
}
