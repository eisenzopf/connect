//! Controlled attribution/rollback fixtures; production owns actual IO proof.
use super::*;
mod activation;
pub(super) struct Observation(crate::NativeConnectionFlowFact);
impl crate::NativeConnectionFlowObservation for Observation {
    fn observe(&self) -> crate::Result<crate::NativeConnectionFlowFact> {
        Ok(self.0.clone())
    }
}
pub(super) fn observed(origin: &crate::NativeMediaOrigin) -> Observation {
    Observation(crate::NativeConnectionFlowFact {
        runtime_connection_id: origin.runtime_connection_id().into(),
        generation: origin.generation(),
        stream_revision: 1,
        credential_revision: 1,
        observed_at_millis: chrono::Utc::now().timestamp_millis(),
        streams: vec!["audio".into()],
        negotiated_capabilities: json!({"audio_codecs":[{"name":"g.711-mu","params":{"sample_rate":8000,"channels":1}}]}),
    })
}
/// What the Session owner would count now: each connection whose first flow
/// this process observed and whose authority is still current.
pub(super) fn ready(f: &Fixture) -> Vec<(String, u64)> {
    f.store
        .observed_session_offers(&f.cid, "session", None)
        .unwrap()
        .into_iter()
        .map(|(_, row)| (row.connection.connid, row.observed_at_millis as u64))
        .collect()
}
#[test]
fn original_flow_fact_is_immutable_and_recapture_does_not_create_effects_or_rewrite_time() {
    let (f, _, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin();
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let first = observed(origin);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert!(ready(&f).is_empty());
    // Another handle did not observe this connection and cannot record it.
    let foreign = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    assert!(foreign
        .record_native_connection_flow(origin, &read, &first)
        .is_err());
    assert!(ready(&f).is_empty());
    let saved = f
        .store
        .record_native_connection_flow(origin, &read, &first)
        .unwrap();
    assert!(saved == first.0);
    let recorded = [(
        origin.connection_id().to_owned(),
        first.0.observed_at_millis as u64,
    )];
    assert_eq!(ready(&f), recorded);
    let mut again = observed(origin);
    again.0.observed_at_millis = first.0.observed_at_millis - 1;
    again.0.negotiated_capabilities = json!({"audio_codecs":[{"name":"opus"}]});
    assert!(
        f.store
            .record_native_connection_flow(origin, &read, &again)
            .unwrap()
            == saved
    );
    assert_eq!(ready(&f), recorded);
    // The observation belongs to this process. The Session owner journals the
    // appearance; recording it here adds no operation, effect or event.
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    leases[0].retire();
    assert!(!read.current());
    assert!(f
        .store
        .record_native_connection_flow(origin, &read, &first)
        .is_err());
    drop(read);
    assert!(f.store.try_native_media_read(origin, None).is_err());
    assert!(ready(&f).is_empty());
}
#[test]
fn a_refused_flow_observation_leaves_the_original_source_able_to_record() {
    let (f, _, leases) = signal_fixture::native_pair();
    let [origin, peer] = [leases[0].origin(), leases[1].origin()];
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let refuse = |change: fn(&mut crate::NativeConnectionFlowFact)| {
        let mut wrong = observed(origin);
        change(&mut wrong.0);
        assert!(f
            .store
            .record_native_connection_flow(origin, &read, &wrong)
            .is_err());
    };
    let refuse_all = || {
        refuse(|v| v.runtime_connection_id = "another-core".into());
        refuse(|v| v.streams = vec!["audio".into(), "audio".into()]);
        refuse(|v| v.streams.clear());
        refuse(|v| v.generation += 1);
        refuse(|v| v.stream_revision += 1);
        refuse(|v| v.observed_at_millis += 60_000);
    };
    refuse_all();
    // Neither can another connection's reader or observation.
    let other = f.store.try_native_media_read(peer, None).unwrap();
    assert!(f
        .store
        .record_native_connection_flow(origin, &other, &observed(origin))
        .is_err());
    drop(other);
    assert!(ready(&f).is_empty());
    let first = observed(origin);
    assert!(
        f.store
            .record_native_connection_flow(origin, &read, &first)
            .unwrap()
            == first.0
    );
    refuse_all();
    assert_eq!(
        ready(&f),
        [(
            origin.connection_id().to_owned(),
            first.0.observed_at_millis as u64
        )]
    );
}

// Membership publication, departure addresses, and re-entry after rollback
// are owner tests in membership_journal/delivery/lifecycle/receipt/tests/native.
#[test]
fn lifecycle_hint_metadata_poll_does_not_take_the_foreground_connection_mutex() {
    let (f, _, leases) = signal_fixture::native_pair();
    let origin = leases[0].origin();
    let mut first = observed(origin);
    first.0.negotiated_capabilities = json!({"audio_codecs":[{"name":"opus","params":{"sample_rate":48000,"channels":1,"payload_type":111}}]});
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let capture = f
        .store
        .record_native_connection_flow(origin, &read, &first)
        .unwrap();
    drop(read);
    let store = &f.store;
    let held = store.connection().unwrap();
    let (send, receive) = std::sync::mpsc::sync_channel(1);
    std::thread::scope(|scope| {
        let cid = &f.cid;
        scope.spawn(move || {
            let result = store
                .observed_session_offers(cid, "session", None)
                .map(|rows| {
                    rows.into_iter()
                        .map(|(_, r)| (r.connection.connid, r.epoch, r.observed_at_millis))
                        .collect::<Vec<_>>()
                });
            let _ = send.send(result);
        });
        let result = receive.recv_timeout(Duration::from_secs(1));
        drop(held);
        assert_eq!(
            result.unwrap().unwrap(),
            vec![(
                origin.connection_id().to_owned(),
                origin.membership_epoch(),
                capture.observed_at_millis
            )]
        );
    });
}

// The Session owner keeps the reconnect grace, its deadline and its expiry
// (connect-session-runtime `membership::lifecycle`, connect-service
// `membership_journal::delivery::lifecycle`). The Store keeps the installed
// policy, the refusal of a late offer, and a read-only inspection.
fn engaged() -> (Fixture, std::sync::Arc<crate::NativeMediaOrigin>) {
    let (f, _, _, origin) = parent_permissions_origin(true, true, true, false, true);
    f._session_host
        .as_ref()
        .unwrap()
        .engage(&f.store, &f.keys[0], &f.cid, "session");
    (f, origin)
}
fn state(f: &Fixture, origin: &crate::NativeMediaOrigin) -> String {
    f.store
        .session_view(&f.keys[0], origin.conversation_id(), origin.session_id())
        .unwrap()
        .state
}
#[test]
fn reconnect_policy_defaults_to_thirty_seconds_and_is_bounded() {
    let f = Fixture::new();
    let grace = || f.store.session_reconnect_grace_ms().unwrap();
    assert_eq!(grace(), 30_000);
    assert!(f.store.configure_session_reconnect_grace(301).is_err());
    assert_eq!(grace(), 30_000);
    for seconds in [300, 0, 1] {
        f.store.configure_session_reconnect_grace(seconds).unwrap();
        assert_eq!(grace(), u64::from(seconds) * 1000);
    }
}
#[test]
fn reconnect_scan_is_read_only_and_connected_session_never_expires_from_silence() {
    let (f, origin) = engaged();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for _ in 0..3 {
        assert!(!f
            .store
            .reconcile_session_reconnect(origin.conversation_id(), origin.session_id())
            .unwrap());
        assert_eq!(state(&f, &origin), "active");
    }
    assert!(f
        .store
        .reconcile_session_reconnect("another-conversation", origin.session_id())
        .is_err());
    // The page reads the resident owner, never the foreground connection.
    let page = || {
        let held = f.store.connection().unwrap();
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| {
            let store = &f.store;
            scope.spawn(move || send.send(store.session_reconnect_page("")).unwrap());
            let page = receive.recv_timeout(Duration::from_secs(1));
            drop(held);
            page.unwrap().unwrap().1
        })
    };
    assert!(page().is_empty());
    // Only the owner's elapsed deadline is work, and reading it settles nothing.
    f._session_host
        .as_ref()
        .unwrap()
        .public_loss_for_test("session");
    for _ in 0..2 {
        assert_eq!(page(), [(f.cid.clone(), "session".to_owned())]);
    }
    assert_eq!(state(&f, &origin), "active");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn idle_connected_reconnect_reconciliation_does_not_queue_a_writer_behind_live_media() {
    let (f, origin) = engaged();
    let held = f.store.try_native_media_read(&origin, None).unwrap();
    let before = f.store.connection().unwrap().total_changes();
    assert!(!f
        .store
        .reconcile_session_reconnect(origin.conversation_id(), origin.session_id())
        .unwrap());
    assert!(held.current());
    assert_eq!(f.store.connection().unwrap().total_changes(), before);
    assert_eq!(state(&f, &origin), "active");
}
#[test]
fn reconnect_expired_before_timer_reconciliation_refuses_preparation_without_a_dormant_slot() {
    let (f, origin) = engaged();
    let host = f._session_host.as_ref().unwrap();
    // The Session owner publishes the deadline with its unchanged roster.
    let publish = |deadline: i64| {
        let mut roster = host.roster_before_removal(&f.keys[0], &f.cid, "session");
        roster.reconnect_deadline = Some(chrono::Utc::now().timestamp_millis() + deadline);
        f.store.publish_runtime_roster(roster).unwrap();
    };
    let offer = f.native_request_for(1, 600, "late-before-timer");
    let prepare = || {
        let proof = f.admit(&offer);
        let plan = f.store.plan_session_offer(&f.keys[1], &proof)?;
        plan.check_session_admission(&f.store, &proof)
    };
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    publish(30_000);
    prepare().unwrap();
    // A plan made in time is refused once its own deadline passed.
    publish(1_000);
    let proof = f.admit(&offer);
    let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
    plan.check_session_admission(&f.store, &proof).unwrap();
    std::thread::sleep(Duration::from_millis(1_100));
    for _ in 0..2 {
        assert_eq!(
            plan.check_session_admission(&f.store, &proof)
                .unwrap_err()
                .code,
            "conflict"
        );
        assert_eq!(prepare().unwrap_err().code, "conflict");
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(
        state(&f, &origin),
        "active",
        "the timer deliberately has not run yet"
    );
    // A confirmed reconnection withdraws the deadline.
    let roster = host.roster_before_removal(&f.keys[0], &f.cid, "session");
    f.store.publish_runtime_roster(roster).unwrap();
    prepare().unwrap();
}

mod moved_out;
mod reconnect_wakes;
