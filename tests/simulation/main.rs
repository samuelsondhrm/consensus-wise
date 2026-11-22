//! Deterministic scheduler; effects are recorded, never implicitly completed.
mod elections;
mod engine;
mod membership;
mod partition;
mod recovery;
mod replication;
mod snapshots;
mod support;

use engine::{Delivery, Simulator};
use raft_types::{
    ClientCommand, ClientRequest, ClientResponse, Effect, LeaderHint, LocalToken, LogicalTime,
    Operation, RaftEvent, RequestKey, TimerGeneration, TimerKind,
};
use support::{core, node, recovered};

fn client(token: u64) -> RaftEvent {
    RaftEvent::ClientReceived {
        local_token: LocalToken(token),
        key: RequestKey {
            client_id: "cli-a".into(),
            request_id: token.to_string(),
        },
        request: ClientRequest::Execute(ClientCommand::Single(Operation::Ping {})),
        deadline: LogicalTime(10_000),
    }
}

#[test]
fn follower_redirects_through_simulator() -> Result<(), Box<dyn std::error::Error>> {
    let mut sim = Simulator::default();
    sim.add_node(node("n1")?, core(recovered()?)?);
    sim.schedule(Delivery {
        at: LogicalTime(1),
        node_id: node("n1")?,
        event: client(7),
    })?;
    assert_eq!(
        sim.step(),
        Some(vec![Effect::ReplyClient {
            local_token: LocalToken(7),
            response: ClientResponse::NotLeader(LeaderHint::default()),
        }])
    );
    Ok(())
}

#[test]
fn queue_orders_by_time_then_insertion_and_replays() -> Result<(), Box<dyn std::error::Error>> {
    let mut traces = Vec::new();
    for _ in 0..2 {
        let mut sim = Simulator::default();
        sim.add_node(node("n1")?, core(recovered()?)?);
        for (at, token) in [(20, 1), (10, 2), (10, 3)] {
            sim.schedule(Delivery {
                at: LogicalTime(at),
                node_id: node("n1")?,
                event: client(token),
            })?;
        }
        while sim.step().is_some() {}
        assert_eq!(
            sim.trace
                .iter()
                .map(|(delivery, _)| delivery.event.clone())
                .collect::<Vec<_>>(),
            vec![client(2), client(3), client(1)]
        );
        assert!(
            sim.schedule(Delivery {
                at: LogicalTime(19),
                node_id: node("n1")?,
                event: client(4)
            })
            .is_err()
        );
        traces.push(sim.trace);
    }
    assert_eq!(traces.first(), traces.last());
    Ok(())
}

#[test]
fn stale_or_early_timer_cannot_trigger_work() -> Result<(), Box<dyn std::error::Error>> {
    let mut raft = core(recovered()?)?;
    for (generation, time) in [(3, 1000), (5, 1000), (4, 899)] {
        assert_eq!(
            raft.step(RaftEvent::TimerFired {
                kind: TimerKind::Election,
                generation: TimerGeneration(generation),
                logical_time: LogicalTime(time),
            }),
            Vec::<Effect>::new()
        );
    }
    assert_eq!(raft.status()?.term, raft_types::Term(0));
    Ok(())
}

#[test]
fn active_timer_persists_campaign_instead_of_stopping() -> Result<(), Box<dyn std::error::Error>> {
    let mut raft = core(recovered()?)?;
    let effects = raft.step(RaftEvent::TimerFired {
        kind: TimerKind::Election,
        generation: TimerGeneration(4),
        logical_time: LogicalTime(900),
    });
    assert!(
        effects
            .iter()
            .any(|effect| matches!(effect, Effect::Persist { .. }))
    );
    assert!(
        !effects
            .iter()
            .any(|effect| matches!(effect, Effect::StopNode { .. }))
    );
    Ok(())
}

#[test]
fn scheduler_rejects_unknown_destination_and_inconsistent_timer_time()
-> Result<(), Box<dyn std::error::Error>> {
    let mut sim = Simulator::default();
    assert!(
        sim.schedule(Delivery {
            at: LogicalTime(0),
            node_id: node("n1")?,
            event: client(1)
        })
        .is_err()
    );
    sim.add_node(node("n1")?, core(recovered()?)?);
    assert!(
        sim.schedule(Delivery {
            at: LogicalTime(900),
            node_id: node("n1")?,
            event: RaftEvent::TimerFired {
                kind: TimerKind::Election,
                generation: TimerGeneration(4),
                logical_time: LogicalTime(901),
            },
        })
        .is_err()
    );
    Ok(())
}
