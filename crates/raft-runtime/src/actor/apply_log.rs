use super::{Actor, EventCore};
use raft_types::{LogEntry, LogPayload};
use serde_json::json;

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
