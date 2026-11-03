//! PIC3's serialized application boundary; no placeholder reports successful apply.
use raft_types::{
    ApplyResult, ClientCommand, CommandLimits, LogIndex, LogPayload, Operation, OperationResult,
    StateMachineSnapshot, Unsupported,
};

pub trait StateMachine {
    /// # Errors
    /// Rejects unsupported or invalid commands before proposal.
    fn validate(
        &self,
        _command: &ClientCommand,
        _limits: &CommandLimits,
    ) -> Result<(), Unsupported> {
        Err(Unsupported {
            feature: "command validation",
        })
    }

    /// # Errors
    /// Returns an error if complete atomic application is unavailable.
    fn apply(
        &mut self,
        _index: LogIndex,
        _payload: &LogPayload,
    ) -> Result<ApplyResult, Unsupported> {
        Err(Unsupported {
            feature: "state machine apply",
        })
    }

    /// # Errors
    /// Returns an error if the query cannot be served.
    fn query(&self, _operation: &Operation) -> Result<OperationResult, Unsupported> {
        Err(Unsupported {
            feature: "state machine query",
        })
    }

    /// # Errors
    /// Returns an error if a coherent application snapshot cannot be captured.
    fn export_snapshot(&self) -> Result<StateMachineSnapshot, Unsupported> {
        Err(Unsupported {
            feature: "state machine snapshot export",
        })
    }

    /// # Errors
    /// Returns an error if snapshot validation or complete restoration fails.
    fn restore_snapshot(&mut self, _snapshot: StateMachineSnapshot) -> Result<(), Unsupported> {
        Err(Unsupported {
            feature: "state machine snapshot restore",
        })
    }
}

#[derive(Debug, Default)]
pub struct UnavailableStateMachine;

impl StateMachine for UnavailableStateMachine {}
