//! What is left of a called phone once its Session has ended: one retired
//! connection at generation two, and no key signal in either direction.
use super::*;

/// Old Store test: initial_confirmed_cleanup_retires_an_already_fenced_session_end…
///
/// The end of the Session closed generation one. The confirmed cleanup
/// retires that same connection, once, and makes no further generation.
pub(super) fn retired_once_at_generation_two(db: &rusqlite::Connection, call: &journal::Connected) {
    assert_eq!(
        journal::connection_notices(db, &call.connection),
        [("ready".to_owned(), 1), ("retired".to_owned(), 2)],
        "one connection, announced ready at generation one and retired at two"
    );
    let attempt = journal::attempt(db).unwrap();
    let proof = attempt.retired.expect("the confirmed cleanup");
    assert_eq!(proof["kind"], "owned-runtime-absent");
    assert_eq!(proof["runtime_connection_id"], call.runtime);
    assert_eq!(proof["call_id"], call.call);
    assert_eq!(proof["generation"], 1, "the cleanup names what it closed");
}

fn received(db: &rusqlite::Connection) -> u64 {
    db.query_row(
        signal_evidence!("SELECT count(*) FROM received_signals"),
        [],
        |row| row.get(0),
    )
    .unwrap()
}

/// While the Session runs, a key pressed on the phone reaches the person.
pub(super) async fn key_from_the_phone_arrives(
    peer: &PeerSip,
    client: &mut CanonicalClient,
    db: &rusqlite::Connection,
) {
    let before = received(db);
    let (request, _) = received::send_info(peer).await;
    let (status, frame) = tokio::join!(
        peer.info_response(&request),
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = client.receive().await.unwrap();
                if frame.kind() == "dtmf.received" {
                    return frame;
                }
            }
        })
    );
    assert_eq!(status, format!("{:?}", StatusCode::Ok));
    let frame = frame.expect("the key pressed on the phone");
    assert_eq!(frame.original()["payload"]["digits"], "5");
    assert_eq!(received(db), before + 1);
}

/// After the Session's end no key signal passes, to the phone or from it,
/// and neither attempt leaves a signal in the journal.
pub(super) async fn keys_are_refused(
    peer: &PeerSip,
    client: &mut CanonicalClient,
    cid: &str,
    db: &rusqlite::Connection,
) {
    let sent = |db: &rusqlite::Connection| -> u64 {
        db.query_row(
            signal_evidence!("SELECT count(*) FROM sent_initial"),
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let (on_the_wire, saved, heard) = (peer.info.lock().unwrap().len(), sent(db), received(db));
    // To the phone.
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("initial-native".into()),
        operation_id: Some("native-sip-after-the-end".into()),
        expected_revision: None,
    };
    match client
        .send_native_dtmf(scope.clone(), "5", 100, "info")
        .await
    {
        // Refused at the command: nothing is admitted.
        Err(_) => {}
        Ok(update) => {
            assert_eq!(
                update.state,
                rvoip_uctp::v2::payloads::OperationState::Failed,
                "a key signal was taken after the Session's end: {update:?}"
            );
            assert!(update.result.is_none());
        }
    }
    // From the phone: the call it belonged to is gone.
    let (request, _) = received::send_info(peer).await;
    let status = peer.info_response(&request).await;
    assert_eq!(
        status,
        format!("{:?}", StatusCode::CallOrTransactionDoesNotExist),
        "a key from the phone was taken after the Session's end"
    );
    // The same asked again changes nothing either.
    assert!(client
        .send_native_dtmf(scope, "5", 100, "info")
        .await
        .map_or(true, |update| update.state
            == rvoip_uctp::v2::payloads::OperationState::Failed));
    assert_eq!(peer.info.lock().unwrap().len(), on_the_wire);
    assert_eq!((sent(db), received(db)), (saved, heard));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_initial_telephone_key_signals_are_refused_both_ways_after_the_session_end() {
    initial_selected_signal_case(
        true,
        "EdDSA",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("info"),
    )
    .await;
}
