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

    pub fn schedule(&mut self, delivery: Delivery) -> Result<(), &'static str> {
        if delivery.at < self.now {
            return Err("cannot schedule in the logical past");
        }
        if !self.nodes.contains_key(&delivery.node_id) {
            return Err("unknown destination");
        }
        match &delivery.event {
            RaftEvent::TimerFired { logical_time, .. } if *logical_time != delivery.at => {
                return Err("timer timestamp must match delivery time");
            }
            RaftEvent::TimerFired { .. }
            | RaftEvent::RpcReceived { .. }
            | RaftEvent::RpcCompleted { .. }
            | RaftEvent::ClientReceived { .. }
            | RaftEvent::Persisted { .. }
            | RaftEvent::Applied { .. }
            | RaftEvent::SnapshotPrepared { .. }
            | RaftEvent::SnapshotInstalled { .. }
            | RaftEvent::ClientExpired { .. } => {}
        }
        self.queue
            .entry(delivery.at)
            .or_default()
            .push_back(delivery);
        Ok(())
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
