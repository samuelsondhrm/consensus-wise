use super::{Actor, ActorError, EventCore};
use kv_state_machine::StateMachine;
use raft_types::{AppliedEntry, Effect, LogEntry, LogPayload, RaftEvent};
use serde_json::json;

impl<C: EventCore> Actor<C> {
    /// Applies in order and returns the core's effects for the `Applied` acknowledgement.
    pub(super) fn apply_committed(
        &mut self,
        entries: &[LogEntry],
    ) -> Result<Vec<Effect>, ActorError> {
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let result = self.kv.apply(entry.index, &entry.payload)?;
            results.push(AppliedEntry {
                index: entry.index,
                result,
            });
        }
        let Some(last) = entries.last() else {
            return Ok(Vec::new());
        };
        let applied = self.core.step(RaftEvent::Applied {
            through_index: last.index,
            results,
        });
        emit(self, entries);
        Ok(applied)
    }
}

pub(super) fn emit<C: EventCore>(actor: &Actor<C>, entries: &[LogEntry]) {
    let applied: Vec<_> = entries
        .iter()
        .map(|entry| {
            let key = match &entry.payload {
                LogPayload::Client { key, .. } | LogPayload::ConfigChange { key, .. } => Some(key),
                LogPayload::Noop => None,
            };
            json!({ "index": entry.index, "request_key": key })
        })
        .collect();
    actor.log(
        "entries_applied",
        json!({ "entries": applied, "status": actor.core.status().ok() }),
    );
}
