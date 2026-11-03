use serde::{Deserialize, Serialize};

macro_rules! scalar_ids {
    ($($name:ident),+ $(,)?) => {$(
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub u64);
    )+};
}

scalar_ids!(
    Term,
    LogIndex,
    RpcId,
    EffectId,
    TimerGeneration,
    ReadContext,
    LocalToken,
    LogicalTime,
    Millis
);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct NodeId(String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("node identity must be nonempty")]
pub struct EmptyNodeId;

impl TryFrom<String> for NodeId {
    type Error = EmptyNodeId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_empty() {
            Err(EmptyNodeId)
        } else {
            Ok(Self(value))
        }
    }
}

impl From<NodeId> for String {
    fn from(value: NodeId) -> Self {
        value.0
    }
}

impl AsRef<str> for NodeId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RequestKey {
    pub client_id: String,
    pub request_id: String,
}
