//! The switch to the phone happened, and its result cannot be saved yet.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_sip_cut_recovers_original_projection_after_unrelated_writer_outage() {
    ringing_case(Stop::ProjectionRecovery).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn known_sip_cut_revoked_during_projection_outage_retires_without_programme() {
    ringing_case(Stop::ProjectionRevocation).await;
}

/// The database refuses the end of this move, and nothing else.
pub(super) fn hold_original(f: &Fixture, operation: &str) -> rusqlite::Connection {
    let connection = rusqlite::Connection::open(&f.config.database).unwrap();
    let root: i64 = connection
        .query_row(
            "SELECT seq FROM durable_journal_facts
             WHERE subject_kind=12 AND mutation_id=?1 AND seq=original_seq",
            [operation],
            |r| r.get(0),
        )
        .unwrap();
    connection
        .execute_batch(&format!(
            "CREATE TRIGGER hold_original_move_result BEFORE INSERT ON durable_journal_facts
             WHEN NEW.subject_kind=12 AND NEW.terminal=1 AND NEW.original_seq={root}
             BEGIN SELECT RAISE(ABORT,'original move result temporarily unavailable'); END;"
        ))
        .unwrap();
    connection
}

fn finished(steps: &[Value]) -> usize {
    steps.iter().filter(|s| s.get("Finish").is_some()).count()
}

/// While the result waits for its save, the move is neither finished nor given
/// up, however long that takes.
pub(super) async fn waits(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    peer: &PeerSip,
) {
    let first = wire_until(controller, command, &["committing"]).await;
    // Outlive the time that the server gives one attempt to save.
    let until = tokio::time::Instant::now() + Duration::from_millis(6500);
    while tokio::time::Instant::now() < until {
        let waiting = wire(controller, command).await;
        assert_eq!(said(&waiting), "committing", "{waiting:?}");
        assert_eq!(waiting.record_id, first.record_id);
        assert!(waiting.result.is_none());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let steps = movement(&saved(f), &command.operation_id);
    assert_eq!(finished(&steps), 0, "saved although refused: {steps:?}");
    assert_eq!(steps.iter().filter(|s| s.get("Issue").is_some()).count(), 1);
    assert_eq!(peer.unique(), 1);
}

/// The database accepts the result again.
pub(super) async fn release(
    held: &rusqlite::Connection,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
) {
    held.execute_batch("DROP TRIGGER hold_original_move_result")
        .unwrap();
    // A result that waits is not saved by a timer. The owner's repeat of the
    // same command wakes it.
    controller.transition(command.clone()).await.unwrap();
}

/// The switch came before the withdrawal, so the move is completed history. Its
/// receipt stays the same and brings no line back.
pub(super) async fn verify_history(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    peer: &PeerSip,
) {
    let end = wire_end(controller, command).await;
    assert_eq!(said(&end), "completed", "{end:?}");
    assert!(end.result.is_some());
    controller.transition(command.clone()).await.unwrap();
    let again = wire(controller, command).await;
    assert_eq!(
        serde_json::to_value(&again).unwrap(),
        serde_json::to_value(&end).unwrap()
    );
    let steps = movement(&saved(f), &command.operation_id);
    assert_eq!(finished(&steps), 1, "{steps:?}");
    assert_eq!(steps.iter().filter(|s| s.get("Issue").is_some()).count(), 1);
    assert_eq!(peer.unique(), 1, "the phone was called again");
}

pub(super) async fn revoke_route(f: &Fixture, route: &str) {
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let route = route.to_owned();
    tokio::task::spawn_blocking(move || store.revoke(&admin, &route))
        .await
        .unwrap()
        .unwrap();
}

/// Nobody may use the phone any more: it is hung up, once, and the move never
/// says that it completed.
pub(super) async fn verify_refused(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    command: &TransitionCommand,
    peer: &PeerSip,
) {
    until(|| peer.methods.lock().unwrap().contains(&Method::Bye)).await;
    let end = wire_end(controller, command).await;
    assert!(
        matches!(said(&end).as_str(), "failed" | "unknown"),
        "{}",
        serde_json::to_value(&end).unwrap()
    );
    assert!(end.result.is_none());
    let steps = movement(&saved(f), &command.operation_id);
    assert_eq!(finished(&steps), 1, "{steps:?}");
    assert_eq!(steps.iter().filter(|s| s.get("Issue").is_some()).count(), 1);
    assert_eq!(peer.unique(), 1);
}
