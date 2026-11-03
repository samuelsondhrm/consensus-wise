use raft_types::{LogicalTime, TimerGeneration};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElectionTimer {
    pub generation: TimerGeneration,
    pub deadline: LogicalTime,
}

impl ElectionTimer {
    #[must_use]
    pub fn accepts(self, generation: TimerGeneration, now: LogicalTime) -> bool {
        generation == self.generation && now >= self.deadline
    }
}
