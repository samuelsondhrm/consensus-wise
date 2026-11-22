use std::collections::{BTreeMap, VecDeque};

use raft_core::RaftCore;
use raft_types::{Effect, LogicalTime, NodeId, RaftEvent};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delivery {
    pub at: LogicalTime,
    pub node_id: NodeId,
    pub event: RaftEvent,
}

#[derive(Debug, Default)]
pub struct Simulator {
    nodes: BTreeMap<NodeId, RaftCore>,
    queue: BTreeMap<LogicalTime, VecDeque<Delivery>>,
    now: LogicalTime,
    pub trace: Vec<(Delivery, Vec<Effect>)>,
}

impl Simulator {
    pub fn add_node(&mut self, node_id: NodeId, core: RaftCore) {
        self.nodes.insert(node_id, core);
    }

    pub fn remove_node(&mut self, node_id: &NodeId) {
        self.nodes.remove(node_id);
        self.queue.retain(|_, deliveries| {
            deliveries.retain(|delivery| &delivery.node_id != node_id);
            !deliveries.is_empty()
        });
    }

    pub fn node(&self, node_id: &NodeId) -> Option<&RaftCore> {
        self.nodes.get(node_id)
    }

    pub fn now(&self) -> LogicalTime {
        self.now
    }

    pub fn schedule(&mut self, delivery: Delivery) -> Result<(), &'static str> {
        if delivery.at < self.now {
            return Err("cannot schedule in the logical past");
        }
        if !self.nodes.contains_key(&delivery.node_id) {
            return Err("unknown destination");
        }
        if let RaftEvent::TimerFired { logical_time, .. } = &delivery.event
            && *logical_time != delivery.at
        {
            return Err("timer timestamp must match delivery time");
        }
        self.queue
            .entry(delivery.at)
            .or_default()
            .push_back(delivery);
        Ok(())
    }

    /// Steps a node now, ahead of queued deliveries, like the runtime's
    /// synchronous snapshot completions.
    pub fn deliver_now(&mut self, node_id: NodeId, event: RaftEvent) -> Option<Vec<Effect>> {
        let effects = self.nodes.get_mut(&node_id)?.step(event.clone());
        let delivery = Delivery {
            at: self.now,
            node_id,
            event,
        };
        self.trace.push((delivery, effects.clone()));
        Some(effects)
    }

    pub fn step(&mut self) -> Option<Vec<Effect>> {
        let mut entry = self.queue.first_entry()?;
        let delivery = entry.get_mut().pop_front()?;
        if entry.get().is_empty() {
            entry.remove();
        }
        self.now = delivery.at;
        let effects = self
            .nodes
            .get_mut(&delivery.node_id)?
            .step(delivery.event.clone());
        self.trace.push((delivery, effects.clone()));
        Some(effects)
    }
}

#[cfg(test)]
mod tests {
    use super::{Delivery, Simulator};
    use crate::support::{core, node, recovered};
    use raft_types::{LogicalTime, RaftEvent};

    fn ping(token: u64) -> RaftEvent {
        RaftEvent::ClientReceived {
            local_token: raft_types::LocalToken(token),
            key: raft_types::RequestKey {
                client_id: "test".into(),
                request_id: token.to_string(),
            },
            request: raft_types::ClientRequest::Execute(raft_types::ClientCommand::Single(
                raft_types::Operation::Ping {},
            )),
            deadline: LogicalTime(10_000),
        }
    }

    #[test]
    fn removing_node_discards_its_queued_deliveries_and_keeps_other_fifo()
    -> Result<(), Box<dyn std::error::Error>> {
        let n1 = node("n1")?;
        let n2 = node("n2")?;
        let mut sim = Simulator::default();
        sim.add_node(n1.clone(), core(recovered()?)?);
        sim.add_node(n2.clone(), core(recovered()?)?);
        for (node_id, token) in [
            (n1.clone(), 1),
            (n2.clone(), 2),
            (n1.clone(), 3),
            (n2.clone(), 4),
        ] {
            sim.schedule(Delivery {
                at: LogicalTime(5),
                node_id,
                event: ping(token),
            })?;
        }
        sim.schedule(Delivery {
            at: LogicalTime(6),
            node_id: n1.clone(),
            event: RaftEvent::Persisted {
                effect_id: raft_types::EffectId(1),
                result: Err(raft_types::StorageError::Unsupported("test")),
            },
        })?;

        sim.remove_node(&n1);

        assert!(sim.node(&n1).is_none());
        assert_eq!(
            sim.node(&n2)
                .ok_or("remaining node missing")?
                .status()?
                .term,
            raft_types::Term(0)
        );
        assert_eq!(sim.now(), LogicalTime(0));
        sim.add_node(n1.clone(), core(recovered()?)?);
        while sim.step().is_some() {}
        assert_eq!(
            sim.trace
                .iter()
                .map(|(d, _)| d.event.clone())
                .collect::<Vec<_>>(),
            vec![ping(2), ping(4)]
        );
        assert_eq!(sim.now(), LogicalTime(5));
        Ok(())
    }
}
