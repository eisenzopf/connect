//! A control whose result is not saved yet lets nothing pass but the end of
//! its connection, and that end waits its turn. A control whose result is lost
//! lets nothing pass but that end either, and it waits for nothing.
use super::*;
use crate::{
    connection_control::tests::{
        control_receipt::Attempt, native_stream_authority::credential_refresh::bind_successor,
    },
    AuthorityWait, PeerAuthorityGuard, PeerCommand, PreparedControl,
};
use connect_protocol::{
    events::SnapshotItem,
    native_audience::AudienceStreamState,
    native_gates::{GateObservation, GateStream},
    native_streams::{CodecBinding, Command, Intent, QualityObservation},
};
use serde_json::{json, Value};
use std::{future::Future, task::Poll, time::Duration};
use tokio::sync::Notify;

pub(super) type Prepared = (PreparedControl, PeerAuthorityGuard);

/// One live connection of a member who may change and end it.
pub(super) struct Call {
    pub(super) f: Fixture,
    pub(super) db: Arc<durable::Durable>,
    _watcher: crate::media_authorization::OwnedWatcher,
    pub(super) lease: crate::SessionOfferLease,
    pub(super) signed: crate::PeerAuthorityRequest,
}

fn binding() -> CodecBinding {
    CodecBinding {
        stream_id: "audio".into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: json!({"name":"opus","params":{"sample_rate":48000,"channels":2}}),
        stream_local_id: 1,
        stream_generation: 1,
        connection_generation: 1,
    }
}

impl Call {
    async fn new() -> Self {
        Self::offering(None).await
    }

    /// The same from a browser, if its description is given.
    pub(super) async fn offering(sdp: Option<&str>) -> Self {
        let mut f = Fixture::new();
        let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        for operation in ["connection.update", "connection.end", "operation.cancel"] {
            if !scope.operations.iter().any(|s| s == operation) {
                scope.operations.push(operation.into());
            }
        }
        f.keys[0] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
        let db = open(&f);
        if sdp.is_some() {
            let endpoint = extra_endpoint_for_transport(&f, EndpointTransport::Webrtc);
            verify_web_rtc(&f, &endpoint);
        }
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        f.store.bind_session_writer(&db).unwrap();
        f.store.load_runtime_memberships().unwrap();
        f.store.endpoint_directory().unwrap();
        let host = f.durable_principal(&db, 0).await;
        let mut signed = f.native_request_for(0, 600, "active-0");
        if let Some(sdp) = sdp {
            as_web_rtc(&mut signed);
            if let PeerCommand::NativeConnectionOffer(wire) = &mut signed.command {
                wire.offer["substrate_setup"]["sdp"] = json!(sdp);
            }
        }
        let streams = [binding()];
        f.bind_principal(host, 0);
        let lease = role_wake::activate_with(&f, &db, host, 0, &signed, Some(&streams)).await;
        Self {
            f,
            db,
            _watcher,
            lease,
            signed,
        }
    }

    fn prepare(&self, command: Command, id: &str, revision: u64, payload: Value) -> Prepared {
        let origin = self.lease.origin();
        let mut request = self.signed.clone();
        request.command = PeerCommand::NativeStream(Intent {
            command,
            operation_id: id.into(),
            session_id: origin.session_id().into(),
            conversation_id: origin.conversation_id().into(),
            connection_id: origin.connection_id().into(),
            by_participant: None,
            expected_revision: Some(revision),
            payload,
        });
        let store = &self.f.store;
        let wait = AuthorityWait::new(Duration::from_secs(1));
        let proof = store
            .admit_session_control_peer(&request, &wait, None)
            .unwrap()
            .unwrap();
        (store.prepare_session_control(&proof).unwrap(), proof)
    }

    pub(super) fn quality(&self, id: &str, revision: u64) -> Prepared {
        let payload = json!({"action":"quality","quality_interval_ms":700});
        self.prepare(Command::Update, id, revision, payload)
    }

    pub(super) fn mute(&self, id: &str, revision: u64) -> Prepared {
        let payload = json!({"action":"mute","streams":["audio"]});
        self.prepare(Command::Update, id, revision, payload)
    }

    pub(super) fn end(&self, id: &str) -> Prepared {
        let payload = json!({"reason_code":1000,"reason":"finished"});
        self.prepare(Command::End, id, 1, payload)
    }

    pub(super) fn reserve(&self, (control, proof): &Prepared) -> crate::Result<crate::ControlSlot> {
        control.reserve(&self.f.store, proof)
    }

    pub(super) fn refused(&self, prepared: &Prepared) -> bool {
        self.reserve(prepared)
            .err()
            .is_some_and(|e| e.code == "conflict")
    }

    fn quality_result(&self, revision: u64) -> Value {
        let origin = self.lease.origin();
        serde_json::to_value(QualityObservation {
            connection_id: origin.connection_id().into(),
            connection_generation: origin.generation(),
            stream_revision: revision,
            resources_changed: false,
            quality_interval_ms: 700,
        })
        .unwrap()
    }

    fn mute_result(&self, revision: u64) -> Value {
        let origin = self.lease.origin();
        serde_json::to_value(GateObservation {
            connection_id: origin.connection_id().into(),
            connection_generation: origin.generation(),
            stream_revision: revision,
            resources_changed: false,
            action: "mute".into(),
            gate_streams: vec![GateStream {
                binding: binding(),
                state: "active".into(),
                source_muted: true,
                held_direction: None,
            }],
        })
        .unwrap()
    }

    /// The control has done its work and is about to save its result.
    pub(super) async fn issue(&self, prepared: &Prepared) -> (crate::ControlSlot, Attempt) {
        let mut slot = self.reserve(prepared).unwrap();
        let issued = Attempt::begin(&self.db, &prepared.0).await;
        issued.dispatch(&mut slot, &prepared.0).unwrap();
        (slot, issued)
    }

    /// The control has done its work and its result cannot be saved at once.
    async fn owe(&self, prepared: &Prepared) -> (crate::ControlSlot, Attempt, Arc<Notify>) {
        let (slot, issued) = self.issue(prepared).await;
        let wanted = slot.owe().unwrap().expect("its own result");
        (slot, issued, wanted)
    }

    /// A handoff between others paused what this connection receives.
    fn paused_by_others(&self, from: u64) {
        let gates = [AudienceStreamState {
            stream_id: "audio".into(),
            stream_generation: 1,
            state: "paused".into(),
        }];
        let owner = self.f.store.require_runtime_owner().unwrap();
        let origin = self.lease.origin();
        let (session, id) = (origin.session_id(), origin.connection_id());
        let known = owner.session_offers.receiver(
            session,
            id,
            origin.generation(),
            origin.runtime_connection_id(),
            from,
        );
        assert_eq!(known, Some(true), "the step was not recognised");
        owner
            .session_offers
            .audience_applied(session, id, from, from + 1, &gates);
    }

    /// The stream as every member reads it, and its connection's revision.
    fn stream(&self) -> (String, Option<u64>) {
        let query = connect_protocol::events::SnapshotQuery {
            page: None,
            limit: Some(100),
        };
        let store = &self.f.store;
        let page = store
            .conversation_snapshot(&self.f.keys[0], &self.f.cid, query)
            .unwrap();
        let mut state = None;
        let mut revision = None;
        for item in page.items {
            match item {
                SnapshotItem::Connection(v) => revision = v.stream_revision,
                SnapshotItem::Stream(v) => state = Some(v.state),
                _ => {}
            }
        }
        (state.expect("one stream"), revision)
    }
}

#[tokio::test]
async fn an_owed_result_admits_only_the_end_and_keeps_the_order_of_results() {
    let call = Call::new().await;
    let first = call.quality("first", 1);
    let second = call.quality("second", 1);
    let end = call.end("end");
    let again = call.end("end-again");

    let mut slot = call.reserve(&first).unwrap();
    let issued = Attempt::begin(&call.db, &first.0).await;
    issued.dispatch(&mut slot, &first.0).unwrap();
    assert!(call.refused(&end), "a working control was overtaken");
    slot.owe().unwrap();
    assert!(!slot.behind().unwrap());
    assert!(call.refused(&second), "an update passed an unsaved result");

    let ending = call.reserve(&end).unwrap();
    assert!(ending.behind().unwrap());
    assert!(call.refused(&again), "two ends passed one unsaved result");
    let mut turn = Box::pin(ending.turn());
    let polled = std::future::poll_fn(|cx| Poll::Ready(turn.as_mut().poll(cx).is_pending()));
    assert!(polled.await, "the end did not wait for its turn");

    let (row, mut receipt) = issued.finish(&call.quality_result(1), false).await;
    slot.publish(&first.0, &mut receipt, &row).unwrap();
    drop(slot);
    tokio::time::timeout(Duration::from_secs(1), turn)
        .await
        .expect("the saved result gave the end its turn")
        .unwrap();
    assert!(!ending.behind().unwrap());
    assert!(call.refused(&second), "an update passed an open end");
    drop(ending);
    assert!(call.reserve(&second).is_ok());
}

#[tokio::test]
async fn a_control_that_an_owed_result_refuses_asks_for_it_to_be_saved() {
    let call = Call::new().await;
    let first = call.quality("first", 1);
    let second = call.quality("second", 1);
    let (_slot, _issued, wanted) = call.owe(&first).await;
    let asked = || async {
        tokio::time::timeout(Duration::from_millis(50), wanted.notified())
            .await
            .is_ok()
    };
    assert!(!asked().await);
    assert!(call.refused(&second));
    assert!(asked().await, "a refused control did not ask");
    assert!(!asked().await);
}

#[tokio::test]
async fn only_an_end_that_waits_behind_a_result_outlives_the_revision_it_names() {
    let call = Call::new().await;
    let first = call.mute("first", 1);
    let end = call.end("end");
    let late = call.end("late-end");
    let (mut slot, issued, _) = call.owe(&first).await;
    let ending = call.reserve(&end).unwrap();
    let (row, mut receipt) = issued.finish(&call.mute_result(2), false).await;
    slot.publish(&first.0, &mut receipt, &row).unwrap();
    drop(slot);
    assert!(end.0.check(&call.f.store, &end.1).is_ok());
    drop(ending);
    // This one named the first revision too, and never had a place.
    assert!(late.0.check(&call.f.store, &late.1).is_err());
}

#[tokio::test]
async fn an_audience_change_before_a_result_is_published_follows_it_and_blocks_nothing() {
    // The result keeps the revision, or raises it by one before the change.
    // It waits for a later save, or is just being saved.
    for (raises, owed) in [(false, true), (true, true), (false, false), (true, false)] {
        let call = Call::new().await;
        let (first, observed) = if raises {
            (call.mute("first", 1), call.mute_result(2))
        } else {
            (call.quality("first", 1), call.quality_result(1))
        };
        let before = if raises { 2 } else { 1 };
        let (mut slot, issued) = call.issue(&first).await;
        if owed {
            slot.owe().unwrap();
        }
        call.paused_by_others(before);
        call.paused_by_others(before + 1);

        let (row, mut receipt) = issued.finish(&observed, false).await;
        slot.publish(&first.0, &mut receipt, &row).unwrap();
        drop(slot);
        let now = before + 2;
        assert_eq!(
            call.stream(),
            ("paused".into(), Some(now)),
            "{raises} {owed}"
        );

        let next = call.quality("next", now);
        let (mut slot, issued, _) = call.owe(&next).await;
        let (row, mut receipt) = issued.finish(&call.quality_result(now), false).await;
        slot.publish(&next.0, &mut receipt, &row).unwrap();
        drop(slot);
        // Without an open control the change applies directly, as before.
        call.paused_by_others(now);
        assert_eq!(call.stream().1, Some(now + 1));
    }
}

/// A control that was dispatched and ends without a result has the outcome
/// "unknown". It closes the connection to everything but its end.
#[tokio::test]
async fn a_lost_result_admits_only_the_end_which_waits_for_nothing() {
    let call = Call::new().await;
    let first = call.quality("first", 1);
    let end = call.end("end");
    let (slot, _issued) = call.issue(&first).await;
    assert!(call.refused(&end), "a working control was overtaken");
    drop(slot);
    assert!(call.refused(&call.quality("second", 1)));
    assert!(call.refused(&call.mute("mute", 1)));

    let ending = call.reserve(&end).expect("an unknown result kept the end");
    assert!(!ending.behind().unwrap());
    tokio::time::timeout(Duration::from_secs(1), ending.turn())
        .await
        .expect("the end waited for a result that never comes")
        .unwrap();
    assert!(end.0.check(&call.f.store, &end.1).is_ok());
    assert!(call.refused(&call.end("end-beside")), "two ends at once");
    // An end that did nothing leaves the connection as it was.
    drop(ending);
    assert!(call.refused(&call.mute("mute-after", 1)));
    assert!(call.reserve(&call.end("end-again")).is_ok());
}

/// The same when it is an end that was lost: as the first command, behind a
/// lost one, and behind one that is saved afterwards.
#[tokio::test]
async fn a_lost_end_admits_another_end_and_nothing_else() {
    for before in ["nothing", "lost", "saved"] {
        let call = Call::new().await;
        let first = call.quality("first", 1);
        let mut saved = None;
        if before != "nothing" {
            let (slot, issued) = call.issue(&first).await;
            if before == "saved" {
                slot.owe().unwrap();
                saved = Some((slot, issued));
            }
        }
        let (ending, _issued) = call.issue(&call.end("end")).await;
        drop(ending);
        if let Some((mut slot, issued)) = saved {
            let (row, mut receipt) = issued.finish(&call.quality_result(1), false).await;
            slot.publish(&first.0, &mut receipt, &row).unwrap();
        }
        assert!(call.refused(&call.quality("second", 1)), "{before}");
        assert!(call.reserve(&call.end("end-again")).is_ok(), "{before}");
    }
}

/// A new login for the connection would carry a state over that nobody
/// knows. After a lost end it stays refused, unlike after one that did nothing.
#[tokio::test]
async fn a_lost_end_keeps_a_login_renewal_refused() {
    for lost in [false, true] {
        let call = Call::new().await;
        let end = call.end("end");
        if lost {
            let (slot, _issued) = call.issue(&end).await;
            drop(slot);
        } else {
            drop(call.reserve(&end).unwrap());
        }
        drop(end);
        let mut request = call.signed.clone();
        request.command = PeerCommand::Binding;
        bind_successor(&call.f, &mut request);
        let renewal = call.f.store.admit_native_credential_refresh(
            &request,
            std::slice::from_ref(call.lease.origin()),
            &AuthorityWait::new(Duration::from_millis(200)),
        );
        let refused = renewal.err().map(|error| error.code);
        assert_eq!(refused.as_deref(), lost.then_some("authority-busy"));
    }
}
