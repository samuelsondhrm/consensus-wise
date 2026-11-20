use super::{Actor, ActorError, EventCore, ReplyKind, unavailable, wire};
use kv_state_machine::StateMachine;
use raft_types::{
    ClientCommand, ClientRequest, ClientResult, ClientSuccess, Configuration, ErrorCode,
    LocalToken, LogIndex, Outcome, Role, Term,
};

const MAX_LOG_PAGE_ENTRIES: u64 = 128;

pub(super) struct AuthorizedRead {
    index: LogIndex,
    term: Term,
    configuration: Configuration,
    request: ClientRequest,
}

impl<C: EventCore> Actor<C> {
    pub(super) fn authorize_read(
        &mut self,
        token: LocalToken,
        index: LogIndex,
        request: ClientRequest,
    ) -> Result<(), ActorError> {
        let Some(waiter) = self.waiters.get_mut(&token.0) else {
            return Ok(());
        };
        if waiter.kind != ReplyKind::Client {
            return Err(ActorError::ReplyKind);
        }
        if waiter.read.is_some() {
            return Err(ActorError::ReplyKind);
        }
        let status = self.core.status()?;
        waiter.read = Some(AuthorizedRead {
            index,
            term: status.term,
            configuration: status.effective_configuration,
            request,
        });
        self.serve_ready_reads()
    }

    pub(super) fn serve_ready_reads(&mut self) -> Result<(), ActorError> {
        let ids: Vec<_> = self
            .waiters
            .iter()
            .filter_map(|(&id, waiter)| waiter.read.as_ref().map(|_| id))
            .collect();
        for id in ids {
            let Some(read) = self
                .waiters
                .get_mut(&id)
                .and_then(|waiter| waiter.read.take())
            else {
                continue;
            };
            let status = self.core.status()?;
            if status.role != Role::Leader
                || status.term != read.term
                || status.effective_configuration != read.configuration
            {
                self.reply(id, ReplyKind::Client, unavailable(Outcome::NotSubmitted))?;
                continue;
            }
            if self.kv.last_applied() < read.index {
                if let Some(waiter) = self.waiters.get_mut(&id) {
                    waiter.read = Some(read);
                }
                continue;
            }
            let success = match read.request {
                ClientRequest::Execute(ClientCommand::Single(operation)) => {
                    let result = self.kv.query(&operation).map_err(|_| {
                        ActorError::UnsupportedEffect("ServeRead for a mutating operation")
                    })?;
                    ClientSuccess::Execution(ClientResult::Single(result))
                }
                ClientRequest::ClusterStatus => ClientSuccess::Status(Box::new(status)),
                ClientRequest::RequestLog { from_index, limit } => {
                    if limit == Some(0) {
                        self.reply(
                            id,
                            ReplyKind::Client,
                            wire::error(
                                ErrorCode::InvalidRequest,
                                "log page limit must be positive",
                                false,
                                Outcome::NotSubmitted,
                            ),
                        )?;
                        continue;
                    }
                    let limit = Some(
                        limit
                            .unwrap_or(MAX_LOG_PAGE_ENTRIES)
                            .min(MAX_LOG_PAGE_ENTRIES),
                    );
                    ClientSuccess::Log(Box::new(self.core.log_view(from_index, limit)))
                }
                _ => {
                    return Err(ActorError::UnsupportedEffect(
                        "ServeRead for a write request",
                    ));
                }
            };
            self.reply(
                id,
                ReplyKind::Client,
                wire::client_response(raft_types::ClientResponse::Success(success)),
            )?;
        }
        Ok(())
    }
}
