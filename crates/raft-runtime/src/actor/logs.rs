use raft_types::{NodeId, StructuredEvent};
use serde::Serialize;
use serde_json::{Value, json};
use std::io::{self, Write};

#[derive(Serialize)]
struct Record<'a> {
    event: &'a str,
    node_id: &'a str,
    #[serde(flatten)]
    fields: Value,
}

impl Record<'_> {
    fn write(&self, mut output: impl Write) -> io::Result<()> {
        let line = serde_json::to_string(self)?;
        writeln!(output, "{line}")
    }
}

pub(super) fn emit(node_id: &NodeId, event: &str, fields: Value) {
    let record = Record {
        event,
        node_id: node_id.as_ref(),
        fields,
    };
    // Logging failures must not change the outcome of a Raft operation.
    let _ = record.write(io::stderr().lock());
}

pub(super) fn core_event(event: &StructuredEvent) {
    emit(
        &event.node_id,
        &event.event,
        json!({ "status": event.status }),
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_one_parseable_json_line_per_event() -> Result<(), Box<dyn std::error::Error>> {
        let mut output = Vec::new();
        Record {
            event: "storage_completed",
            node_id: "n1",
            fields: json!({ "effect_id": 9, "error": "line 1\nline 2" }),
        }
        .write(&mut output)?;
        let line = String::from_utf8(output)?;
        assert_eq!(line.lines().count(), 1);
        assert!(line.ends_with('\n'));
        assert_eq!(
            serde_json::from_str::<Value>(&line)?,
            json!({
                "event": "storage_completed",
                "node_id": "n1",
                "effect_id": 9,
                "error": "line 1\nline 2",
            })
        );
        Ok(())
    }
}
