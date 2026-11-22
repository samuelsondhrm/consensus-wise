use super::*;
use raft_types::{ClientResult, ClientSuccess, LogEntry, LogPayload, OperationResult};

#[tokio::test]
async fn read_waits_for_apply_and_returns_the_committed_value() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let mut actor = actor(config, storage, |_| Vec::new());
    actor.core.status.role = Role::Leader;
    actor.core.status.term = Term(2);
    let (reply, mut receive) = oneshot::channel();
    actor.waiters.insert(
        1,
        Waiter {
            kind: ReplyKind::Client,
            deadline: Instant::now() + WAIT,
            reply,
            read: None,
        },
    );
    actor.authorize_read(
        LocalToken(1),
        LogIndex(1),
        ClientRequest::Execute(ClientCommand::Single(Operation::Get { key: "k".into() })),
    )?;
    assert!(receive.try_recv().is_err());
    actor.dispatch(vec![Effect::ApplyCommitted {
        entries: vec![LogEntry {
            index: LogIndex(1),
            term: Term(2),
            payload: LogPayload::Client {
                key: RequestKey {
                    client_id: "writer".into(),
                    request_id: "1".into(),
                },
                command: ClientCommand::Single(Operation::Set {
                    key: "k".into(),
                    value: "value".into(),
                }),
            },
        }],
    }])?;
    actor.serve_ready_reads()?;
    assert!(matches!(
        timeout(WAIT, receive).await??,
        Response::Ok { result: ResponseResult::Client(ClientSuccess::Execution(ClientResult::Single(OperationResult::Value(value)))) }
            if value == "value"
    ));
    actor.finish(Ok(())).await?;
    Ok(())
}

#[tokio::test]
async fn delayed_read_is_rejected_when_authority_changes() -> TestResult {
    for change in 0..3 {
        let config = config()?;
        let (storage, _) = memory(&config).await?;
        let mut actor = actor(config, storage, |_| Vec::new());
        actor.core.status.role = Role::Leader;
        let (reply, receive) = oneshot::channel();
        actor.waiters.insert(
            1,
            Waiter {
                kind: ReplyKind::Client,
                deadline: Instant::now() + WAIT,
                reply,
                read: None,
            },
        );
        actor.authorize_read(LocalToken(1), LogIndex(1), ClientRequest::ClusterStatus)?;
        match change {
            0 => actor.core.status.role = Role::Follower,
            1 => actor.core.status.term = Term(1),
            _ => actor.core.status.effective_configuration.index = LogIndex(1),
        }
        actor.serve_ready_reads()?;
        assert!(matches!(
            timeout(WAIT, receive).await??,
            Response::Error { error } if error.code == ErrorCode::Unavailable
        ));
        actor.finish(Ok(())).await?;
    }
    Ok(())
}

#[tokio::test]
async fn expired_authorized_read_releases_its_waiter() -> TestResult {
    let config = config()?;
    let (storage, _) = memory(&config).await?;
    let mut actor = actor(config, storage, |_| Vec::new());
    actor.core.status.role = Role::Leader;
    let (reply, receive) = oneshot::channel();
    actor.waiters.insert(
        1,
        Waiter {
            kind: ReplyKind::Client,
            deadline: Instant::now() + WAIT,
            reply,
            read: None,
        },
    );
    actor.authorize_read(LocalToken(1), LogIndex(1), ClientRequest::ClusterStatus)?;
    actor.waiters.get_mut(&1).ok_or("missing waiter")?.deadline = Instant::now();
    actor.expire_waiters()?;
    assert!(
        matches!(timeout(WAIT, receive).await??, Response::Error { error }
        if error.code == ErrorCode::Timeout)
    );
    assert_eq!(actor.waiters.len(), 0);
    actor.finish(Ok(())).await?;
    Ok(())
}
