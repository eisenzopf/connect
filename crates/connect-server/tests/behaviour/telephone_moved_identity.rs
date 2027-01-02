//! The published telephone, the SIP dialog and the sealed delivery must name
//! one target. A copy taken before settlement cannot inherit live IO custody.
use super::*;
use connect_service::{ToneGate, ToneStop};
use connect_store::Store;
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn binding(value: &str) -> String {
    hex::encode(
        Sha256::new()
            .chain_update(b"signal-binding-v1")
            .chain_update(value.as_bytes())
            .finalize(),
    )
}

// Always unblock the real delivery if an assertion fails during inspection.
struct Pause(Arc<ToneGate>);
impl Drop for Pause {
    fn drop(&mut self) {
        self.0.release();
    }
}
impl Pause {
    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.0.met(1))
            .await
            .expect("one gateway delivery");
    }
}

/// Issue a single signed tone. Inspect the admission before IO and the issued
/// frame after IO but before settlement, then read its authenticated result.
async fn deliver<T>(
    m: &mut Moved,
    id: &str,
    mut inspect: impl FnMut(&Store) -> T,
) -> (T, T, OperationUpdated) {
    let server = m.host.server();
    let store = &server.store;
    let progress = store.signal_progress_for_test();
    let pause = |stop| Pause(server.service.stop_tones_for_test(stop).unwrap());
    let prepared = pause(ToneStop::Prepared);
    let scope = CommandScope {
        conversation_id: Some(m.call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        ..Default::default()
    };
    let send = m.call.remote.client.send_native_dtmf(
        CommandScope {
            operation_id: Some(id.into()),
            ..scope.clone()
        },
        "5",
        100,
        "info",
    );
    let capture = async {
        prepared.reached().await;
        assert_eq!(m.route.phone.count(Method::Info), 0);
        let start = progress.generation();
        let before = inspect(store);
        let settling = pause(ToneStop::GatewaySettling);
        drop(prepared);
        settling.reached().await;
        let issued = inspect(store);
        // An unrelated writer commit would invalidate digest attribution.
        assert_eq!(progress.generation(), start + 1);
        drop(settling);
        // Other Sessions can also advance this installation's writer.
        // Require the sealed outcome of this operation before reading status.
        super::moved_recovery::settled_sibling(store, id).await;
        (before, issued)
    };
    let (accepted, (before, issued)) = tokio::join!(send, capture);
    let accepted = accepted.unwrap();
    let mut reader =
        CanonicalHttpClient::open(m.host.http_config(&m.call.remote_config.credential))
            .await
            .unwrap();
    let done = reader.operation_get(id, scope).await.unwrap();
    assert_eq!(state_of(&done), "completed");
    assert_eq!(done.record_id, accepted.record_id);
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(2))
            .await
    );
    assert_eq!(m.route.phone.count(Method::Info), 1);
    (before, issued, done)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_info_uses_the_published_phone_generation_and_dialog() {
    let mut m = Moved::new().await;
    let moved = m
        .transfer
        .controller
        .status(&m.transfer.command)
        .await
        .unwrap();
    assert_eq!(state_of(&moved), "completed");
    let record = moved.record_id.unwrap();
    let (state, generation) = connection_state(&m.transfer.reader, &m.call.cid, &m.phone)
        .await
        .unwrap();
    assert_eq!(state, "ready");
    let route = m
        .host
        .server()
        .store
        .authenticate(&m.route.route_token)
        .unwrap();
    let id = "tone-installed-line";
    let read = |store: &Store| store.signal_facts_for_test(store.path(), id);
    let (before, issued, done) = deliver(&mut m, id, read).await;
    let facts = read(&m.host.server().store);
    assert_eq!(facts.len(), 3);
    assert!(before == facts[..1]);
    assert!(issued == facts[..2]);
    let open = &facts[0]["Open"];
    assert_eq!(open["record"], done.record_id.unwrap().as_str());
    assert_eq!(open["connection"], REMOTE);
    let targets = open["targets"].as_object().unwrap();
    assert_eq!(targets.len(), 1);
    let phone = &targets[record.as_str()];
    assert_eq!(phone["kind"], "sip-established");
    assert_eq!(phone["connection_id"], m.phone);
    assert_eq!(phone["participant_id"], m.call.owner_participant);
    assert_eq!(phone["identity_id"], m.host.owner.identity_id);
    assert_eq!(phone["generation"], generation);
    assert_eq!(phone["registration_tag"], binding(&m.phone));
    assert_eq!(phone["route_owner_id"], route.identity_id);
    assert_eq!(phone["route_tag"], binding(&route.credential_id));
    assert_eq!(phone.get("credential_tag"), Some(&Value::Null));
    assert_eq!(phone.get("credential_epoch"), Some(&Value::Null));
    assert_eq!(m.route.phone.calls(), 1);
    let call = m.route.phone.invites.lock().unwrap()[0].clone();
    assert_eq!(phone["call_tag"], binding(&call));
    assert!(m.route.phone.info_calls.lock().unwrap().as_slice() == [call]);
    let start = &facts[1]["Start"];
    assert_eq!(start["target"], record.as_str());
    assert_eq!(start["channel"], "sip-info");
    let frame = start["frame"].as_str().unwrap();
    assert!(!frame.is_empty());
    assert_eq!(facts[2]["Outcome"]["target"], record.as_str());
    assert_eq!(facts[2]["Outcome"]["disposition"], "local_submitted");
    let result = done.result.unwrap();
    let recipients = result["recipients"].as_array().unwrap();
    assert_eq!(recipients.len(), 1);
    assert_eq!(recipients[0]["connection_id"], m.phone);
    assert_eq!(recipients[0]["generation"], generation);
    assert_eq!(recipients[0]["frame_id"], frame);
    assert_eq!(recipients[0]["disposition"], "local_submitted");
    m.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_phone_reservation_alone_changes_the_backup_and_recovers_as_unknown() {
    let mut m = Moved::new().await;
    let id = "tone-reservation-backup";
    let (before, issued, done) = deliver(&mut m, id, |store| {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite3");
        let snapshot = store.backup(&path).unwrap();
        (dir, path, snapshot)
    })
    .await;
    let store = &m.host.server().store;
    assert!(Store::inspect_snapshot(&before.1).unwrap() == before.2);
    assert!(Store::inspect_snapshot(&issued.1).unwrap() == issued.2);
    assert_eq!(before.2.installation_id, issued.2.installation_id);
    assert_eq!(before.2.schema, issued.2.schema);
    assert_ne!(before.2.digest, issued.2.digest);
    let opening = store.signal_facts_for_test(&before.1, id);
    let reserved = store.signal_facts_for_test(&issued.1, id);
    assert_eq!(opening.len(), 1);
    assert_eq!(reserved.len(), 2);
    assert!(opening[0] == reserved[0]);
    let attempt = &reserved[1]["Start"];
    assert_eq!(attempt["channel"], "sip-info");
    let frame = attempt["frame"].as_str().unwrap();
    let unissued = store.replay_signal_for_test(&before.1, id);
    let pending = store.replay_signal_for_test(&issued.1, id);
    assert_eq!(unissued.record_id, pending.record_id);
    assert_eq!(pending.record_id, done.record_id.unwrap().as_str());
    assert_eq!(unissued.state.as_str(), "interrupted");
    assert_eq!(pending.state.as_str(), "unknown");
    let interruption = unissued.problem.unwrap();
    let first = &interruption["signal"]["recipients"][0];
    assert_eq!(first["disposition"], "not_started");
    assert_eq!(first.get("frame_id"), Some(&Value::Null));
    let uncertainty = pending.problem.unwrap();
    let unknown = &uncertainty["signal"]["recipients"][0];
    assert_eq!(unknown["disposition"], "outcome_unknown");
    assert_eq!(unknown["connection_id"], m.phone);
    assert_eq!(unknown["frame_id"], frame);
    let result = done.result.unwrap();
    let live = &result["recipients"][0];
    assert_eq!(live["disposition"], "local_submitted");
    assert_eq!(live["frame_id"], frame);
    assert_eq!(m.route.phone.count(Method::Info), 1);
    m.finish().await;
}
