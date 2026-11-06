//! Pure consensus core: events in, effects out, no I/O.
pub mod election;
pub mod log;
pub mod membership;
pub mod replication;
pub mod state;

pub use raft_types::{CoreStatus, Effect, RaftEvent};
pub use state::CoreConfig;

use log::LogError;
use raft_types::{ClientResponse, TimerKind};
use state::State;

#[derive(Debug)]
pub struct RaftCore {
    state: State,
    config: CoreConfig,
    stopped: bool,
}

impl RaftCore {
    /// Accepts storage-validated recovery, including a fully restored snapshot payload.
    /// A durable suffix is not evidence of commitment.
    ///
    /// # Errors
    /// Rejects a recovered log suffix that is not contiguous with its boundary.
    pub fn new(
        recovered: raft_types::RecoveredState,
        config: CoreConfig,
    ) -> Result<Self, LogError> {
        Ok(Self {
            state: State::new(recovered)?,
            config,
            stopped: false,
        })
    }

    /// # Errors
    /// Returns a log lookup error if the commit index is outside the retained log.
    pub fn status(&self) -> Result<CoreStatus, LogError> {
        self.state.status()
    }

    /// Returns decisions only. The caller must execute effects and deliver acknowledgments.
    #[must_use]
    pub fn step(&mut self, event: RaftEvent) -> Vec<Effect> {
        if self.stopped {
            return Vec::new();
        }
        match event {
            RaftEvent::ClientReceived { local_token, .. } => vec![Effect::ReplyClient {
                local_token,
                response: ClientResponse::NotLeader(raft_types::LeaderHint::default()),
            }],
            RaftEvent::ClientExpired { .. } => Vec::new(),
            RaftEvent::TimerFired {
                kind,
                generation,
                logical_time,
            } => match kind {
                TimerKind::Election => {
                    if logical_time < self.state.logical_time
                        || !self.config.election_timer.accepts(generation, logical_time)
                    {
                        return Vec::new();
                    }
                    self.state.logical_time = logical_time;
                    self.stop("unsupported: election transitions".into())
                }
                TimerKind::Heartbeat => Vec::new(),
            },
            RaftEvent::Persisted {
                result: Err(error), ..
            }
            | RaftEvent::SnapshotPrepared {
                result: Err(error), ..
            }
            | RaftEvent::SnapshotInstalled {
                result: Err(error), ..
            } => self.stop(error.to_string()),
            RaftEvent::RpcReceived { .. }
            | RaftEvent::RpcCompleted { .. }
            | RaftEvent::Persisted { result: Ok(_), .. }
            | RaftEvent::Applied { .. }
            | RaftEvent::SnapshotPrepared { result: Ok(_), .. }
            | RaftEvent::SnapshotInstalled { result: Ok(_), .. } => {
                self.stop("unsupported: consensus event handling".into())
            }
        }
    }

    fn stop(&mut self, reason: String) -> Vec<Effect> {
        self.stopped = true;
        vec![Effect::StopNode { reason }]
    }
}
