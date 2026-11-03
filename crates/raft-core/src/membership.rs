use std::collections::BTreeSet;

use raft_types::{Configuration, LogEntry, LogPayload, NodeId};

#[must_use]
pub fn has_quorum(configuration: &Configuration, acknowledgments: &BTreeSet<NodeId>) -> bool {
    let eligible = configuration
        .voters
        .keys()
        .filter(|node| acknowledgments.contains(*node))
        .count();
    eligible > configuration.voters.len() / 2
}

#[must_use]
pub fn effective_configuration<'a>(
    boundary_configuration: &'a Configuration,
    retained_suffix: &'a [LogEntry],
) -> &'a Configuration {
    retained_suffix
        .iter()
        .rev()
        .find_map(|entry| match &entry.payload {
            LogPayload::ConfigChange {
                resulting_configuration,
                ..
            } => Some(resulting_configuration),
            LogPayload::Noop | LogPayload::Client { .. } => None,
        })
        .unwrap_or(boundary_configuration)
}
