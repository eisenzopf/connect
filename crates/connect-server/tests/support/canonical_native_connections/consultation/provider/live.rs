//! What the running Store holds for one private provider. The Session owner
//! keeps these facts in memory and signs each into the journal, so the retired
//! SQL tables stay empty. `provider_closed` reads the journal on its own.
use super::*;
use connect_protocol::{events::SnapshotItem, transitions::OperationRecord};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Phases {
    pub started: bool,
    pub uncertain: bool,
    pub created: bool,
    pub export_started: bool,
    pub export_uncertain: bool,
    pub delivered: bool,
    pub closed: bool,
    /// Consultation attempts, which hold the only audience change.
    pub attempts: u64,
}

pub(super) fn row<T>(
    f: &Fixture,
    sql: &str,
    params: impl rusqlite::Params,
    read: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> T {
    f.server
        .store
        .with_committed_sql_reader_for_test(|c| c.query_row(sql, params, read))
        .unwrap()
        .unwrap()
}

/// How many provider contexts this consultation ever reserved.
pub(super) fn contexts(f: &Fixture, record: &str) -> u64 {
    row(
        f,
        "SELECT COUNT(*) FROM issued_private_provider_contexts WHERE operation_record_id=?1",
        [record],
        |r| r.get(0),
    )
}

pub(super) fn attempts(f: &Fixture, record: &str) -> u64 {
    row(
        f,
        "SELECT COUNT(*) FROM issued_native_consultations WHERE operation_record_id=?1",
        [record],
        |r| r.get(0),
    )
}

pub(super) fn phases(f: &Fixture, record: &str) -> Phases {
    assert_eq!(contexts(f, record), 1, "one reserved provider context");
    let attempts = attempts(f, record);
    row(
        f,
        "SELECT started,uncertain,provider_ref IS NOT NULL AND created_at IS NOT NULL,
         export_started,export_uncertain,delivered_at IS NOT NULL,closed_at IS NOT NULL
         FROM issued_private_provider_contexts WHERE operation_record_id=?1",
        [record],
        |r| {
            Ok(Phases {
                started: r.get(0)?,
                uncertain: r.get(1)?,
                created: r.get(2)?,
                export_started: r.get(3)?,
                export_uncertain: r.get(4)?,
                delivered: r.get(5)?,
                closed: r.get(6)?,
                attempts,
            })
        },
    )
}

/// The issuer's own authorized answer about the original operation.
pub(super) async fn operation(f: &Fixture, credential: &str, operation: &str) -> OperationRecord {
    observe_control(
        f,
        credential,
        operation,
        ControlNeed::Current,
        Duration::from_secs(5),
    )
    .await
}

/// The public receipts of one conversation, read through the named HTTP API
/// with the original owner's credential. The journal body is encrypted, and
/// this is the owner's own account of it.
pub(super) async fn deliveries(f: &Fixture, cid: &str) -> Vec<connect_protocol::ContextDelivery> {
    let mut api = connect_client::application::ApplicationClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let operation = connect_client::application::ApplicationOperation::try_from(
        connect_protocol::Operation::ContextDeliveries {
            conversation_id: cid.into(),
            before: None,
            limit: 100,
        },
    )
    .unwrap();
    let connect_protocol::Outcome::ContextDeliveries(page) = api.execute(operation).await.unwrap()
    else {
        panic!("HTTP context receipts")
    };
    page.deliveries
}

/// Run a setup call again after a busy answer, which has changed nothing.
pub(super) async fn unbusy<T>(mut work: impl FnMut() -> connect_protocol::Result<T>) -> T {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match work() {
            Ok(value) => return value,
            Err(error) if error.code == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("refused: {error:?}"),
        }
    }
}

/// Ask again, as a client does, while a request is refused as busy.
pub(super) async fn unbusy_reply<T>(
    mut request: impl AsyncFnMut() -> connect_client::Result<T>,
) -> T {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match request().await {
            Ok(value) => return value,
            Err(connect_client::ClientError::Application(error))
                if error.code == "authority-busy" && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("refused: {error:?}"),
        }
    }
}

/// Request a cancellation as a client does: a busy answer has changed nothing,
/// and the same command is sent again. A request still under way at the
/// provider may take five seconds. The decision must not wait for it.
pub(super) async fn cancel(client: &mut CanonicalHttpClient, body: &Value, scope: &CommandScope) {
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let answer = client
            .request_value("operation.cancel", body.clone(), scope.clone())
            .await
            .and_then(|reply| reply.ack().map(drop));
        match answer {
            Ok(()) => return,
            Err(connect_client::ClientError::Application(error))
                if error.code == "authority-busy" && tokio::time::Instant::now() < until =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("cancellation refused: {error:?}"),
        }
    }
}

pub(super) fn connections(f: &Fixture) -> usize {
    f.server
        .service
        .canonical_runtime_snapshot()
        .unwrap()
        .connections
}

/// Whether the primary's own snapshot still shows this connection as live.
/// `f.client` is in every audience that these cases use.
pub(super) fn shown_live(f: &Fixture, cid: &str, id: &str) -> bool {
    let store = &f.server.store;
    let key = store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    unless_busy(|| store.conversation_snapshot(&key, cid, Default::default()))
        .unwrap()
        .items
        .into_iter()
        .any(|item| {
            matches!(item, SnapshotItem::Connection(c)
                if c.connection_id == id && !matches!(c.state.as_str(), "retired" | "failed"))
        })
}

/// Refuse one kind of signed observation before it reaches the journal.
pub(super) fn refuse_observation(f: &Fixture, name: &str, condition: &str) {
    rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER {name} BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind=39 AND {condition}
             BEGIN SELECT RAISE(ABORT,'controlled observation recording outage'); END;"
        ))
        .unwrap();
}

pub(super) fn accept_observations(f: &Fixture, name: &str) {
    rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .execute_batch(&format!("DROP TRIGGER {name}"))
        .unwrap();
}
