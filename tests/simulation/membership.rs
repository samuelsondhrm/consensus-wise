use std::collections::BTreeSet;

use raft_core::membership::{effective_configuration, has_quorum};
use raft_types::{ConfigurationChange, LogEntry, LogIndex, LogPayload, Member, RequestKey, Term};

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
