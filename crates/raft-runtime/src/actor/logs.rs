use raft_types::{CoreStatus, LogIndex, NodeId, Role, StructuredEvent, Term};
use serde::Serialize;
use serde_json::{Value, json};
use std::io::{self, Write};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LogFormat {
    #[default]
    Json,
    Human,
}

impl std::str::FromStr for LogFormat {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "json" => Ok(Self::Json),
            "human" => Ok(Self::Human),
            _ => Err("expected json or human"),
        }
    }
}

#[derive(Debug, Default, Serialize)]
struct Context<'a> {
    term: Option<Term>,
    role: Option<Role>,
    leader_id: Option<&'a str>,
    commit_index: Option<LogIndex>,
    last_applied: Option<LogIndex>,
}

impl<'a> From<&'a CoreStatus> for Context<'a> {
    fn from(status: &'a CoreStatus) -> Self {
        Self {
            term: Some(status.term),
            role: Some(status.role),
            leader_id: status.leader_hint.leader_id.as_ref().map(NodeId::as_ref),
            commit_index: Some(status.commit_index),
            last_applied: Some(status.last_applied),
        }
    }
}

#[derive(Serialize)]
struct Record<'a> {
    event: &'a str,
    node_id: &'a str,
    #[serde(flatten)]
    context: Context<'a>,
    #[serde(flatten)]
    fields: Value,
}

impl Record<'_> {
    fn write(&self, format: LogFormat, mut output: impl Write) -> io::Result<()> {
        match format {
            LogFormat::Json => {
                let line = serde_json::to_string(self)?;
                writeln!(output, "{line}")
            }
            LogFormat::Human => writeln!(
                output,
                "{} node={:?} term={} role={} leader={:?} commit={} applied={} {}",
                self.event.escape_default(),
                self.node_id,
                self.context
                    .term
                    .map_or_else(|| "-".into(), |term| term.0.to_string()),
                match self.context.role {
                    Some(Role::Follower) => "follower",
                    Some(Role::Candidate) => "candidate",
                    Some(Role::Leader) => "leader",
                    None => "unknown",
                },
                self.context.leader_id.unwrap_or("-"),
                self.context
                    .commit_index
                    .map_or_else(|| "-".into(), |index| index.0.to_string()),
                self.context
                    .last_applied
                    .map_or_else(|| "-".into(), |index| index.0.to_string()),
                self.fields,
            ),
        }
    }
}

pub(super) struct Logger<'a> {
    pub format: LogFormat,
    pub node_id: &'a NodeId,
    pub status: Option<CoreStatus>,
}

impl Logger<'_> {
    pub fn emit(&self, event: &str, fields: Value) {
        let record = Record {
            event,
            node_id: self.node_id.as_ref(),
            context: self.status.as_ref().map(Context::from).unwrap_or_default(),
            fields,
        };
        // Logging failures must not change the outcome of a Raft operation.
        let _ = record.write(self.format, io::stderr().lock());
    }
}

pub(super) fn core_event(format: LogFormat, event: StructuredEvent) {
    let fields = json!({ "status": event.status });
    Logger {
        format,
        node_id: &event.node_id,
        status: Some(event.status),
    }
    .emit(&event.event, fields);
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
            context: Context::default(),
            fields: json!({ "effect_id": 9, "error": "line 1\nline 2" }),
        }
        .write(LogFormat::Json, &mut output)?;
        let line = String::from_utf8(output)?;
        assert_eq!(line.lines().count(), 1);
        assert!(line.ends_with('\n'));
        assert_eq!(
            serde_json::from_str::<Value>(&line)?,
            json!({
                "event": "storage_completed",
                "node_id": "n1",
                "term": null,
                "role": null,
                "leader_id": null,
                "commit_index": null,
                "last_applied": null,
                "effect_id": 9,
                "error": "line 1\nline 2",
            })
        );
        Ok(())
    }
}
