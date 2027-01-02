//! A network restart owns its connection while somebody works on it. After
//! that nothing passes but the end of the connection, until the journal
//! learns what the restart did. Synthetic descriptions, no media evidence.
use super::owed::Call;
use super::*;
use crate::{NativeStreamLease, PeerCommand};
use connect_durable::session_journal::{Phase, SUBJECT_ICE};
use connect_protocol::{
    native_streams::{Command, Intent},
    transitions::{OperationAction, OperationState},
};
use serde_json::json;
use webrtc_ice::{local, offer};

struct Restart {
    call: Call,
    request: crate::PeerAuthorityRequest,
}

/// What became of the restart before the person hangs up.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Fate {
    Unknown,
    Cancelled,
    ResultNotSaved,
    NeverBegun,
}

impl Restart {
    async fn new() -> Self {
        let call = Call::offering(Some(&offer(1, "old"))).await;
        let origin = call.lease.origin();
        let mut request = call.signed.clone();
        request.command = PeerCommand::NativeStream(Intent {
            operation_id: "restart".into(),
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            expected_revision: Some(1),
            by_participant: None,
            command: Command::Update,
            payload: json!({"action":"ice-restart","details":{"expected_ice_generation":0,
                "setup":{"kind":"websocket+webrtc","sdp":offer(2, "new")}}}),
        });
        Self { call, request }
    }

    fn accept(&self, seconds: i64) {
        let f = &self.call.f;
        let mut proof = f.admit(&self.request);
        proof.limit_expiry(crate::now() + seconds).unwrap();
        let record = f.store.accept_native_stream_with_peer(&f.keys[0], &proof);
        assert_eq!(record.unwrap().state, OperationState::Accepted);
    }

    fn begin(&self) -> crate::Result<NativeStreamLease> {
        let f = &self.call.f;
        let proof = f.admit(&self.request);
        let begun = f.store.begin_native_stream_with_peer(&f.keys[0], &proof)?;
        Ok(begun.expect("the first attempt").0)
    }

    /// The restart was answered and may have changed the network path.
    fn answered(&self) -> NativeStreamLease {
        self.accept(30);
        let store = &self.call.f.store;
        let mut lease = self.begin().unwrap();
        store
            .capture_native_ice_baseline(&mut lease, &local(1, "first"), &offer(1, "old"))
            .unwrap();
        store
            .capture_native_ice_answer(&mut lease, &local(2, "next"))
            .unwrap();
        lease
    }

    /// The next fact about this restart that `hit` picks is not saved.
    fn lose(&self, hit: fn(&Phase) -> bool) {
        self.call.db.fault_fail_next_commit(move |facts| {
            facts
                .iter()
                .any(|fact| fact.subject_kind == SUBJECT_ICE && hit(&fact.phase))
        });
    }

    fn becomes(&self, fate: Fate) -> Option<NativeStreamLease> {
        let f = &self.call.f;
        if fate == Fate::NeverBegun {
            self.accept(30);
            self.lose(|phase| matches!(phase, Phase::Attempt { .. }));
            assert!(self.begin().is_err());
            return None;
        }
        let lease = self.answered();
        match fate {
            Fate::Unknown => {
                let record = f.store.native_stream_attempt_uncertain(&lease).unwrap();
                assert_eq!(record.state, OperationState::Unknown);
            }
            Fate::Cancelled => {
                let cancel = OperationAction::Cancel {
                    operation_id: "cancels".into(),
                    target_operation_id: "restart".into(),
                    reason: None,
                };
                f.store
                    .execute_operation_action(&f.keys[0], cancel)
                    .unwrap();
            }
            _ => {
                self.lose(|phase| matches!(phase, Phase::Settlement { .. }));
                let worked = lease.ice_committed(1).unwrap();
                assert!(f.store.complete_native_stream(&worked).is_err());
                return None;
            }
        }
        Some(lease)
    }

    /// The revision at which this connection takes its next command.
    fn revision(&self) -> u64 {
        let origin = self.call.lease.origin();
        origin.retained_stream_revision_for_test().unwrap()
    }

    /// The journal learns after all that the restart worked.
    fn worked(&self, lease: NativeStreamLease) {
        let worked = lease.ice_committed(1).unwrap();
        let record = self.call.f.store.complete_native_stream(&worked).unwrap();
        assert_eq!(record.state, OperationState::Completed);
    }
}

#[tokio::test]
async fn a_running_restart_is_not_overtaken_by_the_end() {
    let restart = Restart::new().await;
    let call = &restart.call;
    restart.accept(30);
    assert!(call.refused(&call.end("accepted")));
    let lease = restart.begin().unwrap();
    assert!(call.refused(&call.end("begun")));
    assert!(call.refused(&call.quality("quality", 1)));
    drop(lease);
    assert!(call.refused(&call.end("still-begun")));
}

#[tokio::test]
async fn a_restart_with_no_known_end_admits_only_the_end() {
    for fate in [
        Fate::Unknown,
        Fate::Cancelled,
        Fate::ResultNotSaved,
        Fate::NeverBegun,
    ] {
        let restart = Restart::new().await;
        let call = &restart.call;
        restart.becomes(fate);
        assert!(call.refused(&call.quality("quality", 1)), "{fate:?}");
        assert!(call.refused(&call.mute("mute", 1)), "{fate:?}");
        let Ok(ending) = call.reserve(&call.end("end")) else {
            panic!("{fate:?} kept the end")
        };
        assert!(!ending.behind().unwrap(), "{fate:?}");
        assert!(call.refused(&call.end("end-beside")), "{fate:?}");
        // An end that did nothing leaves the connection as it was.
        drop(ending);
        assert!(call.refused(&call.mute("mute-after", 1)), "{fate:?}");
        assert!(call.reserve(&call.end("end-again")).is_ok(), "{fate:?}");
    }
}

#[tokio::test]
async fn a_restart_that_nobody_settled_keeps_the_end_no_longer_than_its_own_time() {
    let restart = Restart::new().await;
    let call = &restart.call;
    restart.accept(5);
    let end = call.end("end");
    assert!(call.refused(&end), "overtaken while it could still begin");
    tokio::time::sleep(std::time::Duration::from_millis(5100)).await;
    assert!(call.refused(&call.mute("mute", 1)));
    assert!(call.reserve(&end).is_ok());
}

/// The outcome arrives late: with no end beside it, and during one that then
/// does nothing. It is recorded, the connection takes commands again, and a
/// step of somebody else that waited applies.
#[tokio::test]
async fn an_outcome_known_later_is_recorded_and_applies_what_waited() {
    for fate in [Fate::Unknown, Fate::Cancelled] {
        for ends in [false, true] {
            let restart = Restart::new().await;
            let call = &restart.call;
            let lease = restart.becomes(fate).unwrap();
            call.lease
                .origin()
                .observe_other_move(1, 2, Vec::new())
                .unwrap();
            assert_eq!(restart.revision(), 1, "{fate:?} {ends}");
            let ending = ends.then(|| call.reserve(&call.end("end")).unwrap());
            restart.worked(lease);
            if let Some(ending) = ending {
                assert_eq!(restart.revision(), 1, "{fate:?} {ends}");
                drop(ending);
            }
            assert_eq!(restart.revision(), 2, "{fate:?} {ends}");
            assert!(call.reserve(&call.quality("next", 2)).is_ok());
        }
    }
}
