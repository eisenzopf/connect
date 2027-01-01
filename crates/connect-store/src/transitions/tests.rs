#![allow(clippy::unwrap_used)]
use super::*;
use crate::changed_rows::Changed as _;
mod authority_rows;
mod authority_tests;
mod consultation;
mod operation_namespace;
mod peer_operations;
use crate::{Scope, Store};
use connect_protocol::{Limits, Operation, Outcome};
use std::sync::Arc;
struct Fixture {
    // A signed journal result alone does not own a live physical registration.
    offers: Vec<crate::SessionOfferLease>,
    // The runtime test Session host; Session commands run there.
    _session_host: Option<crate::connection_control::TaskSessionHost>,
    dir: tempfile::TempDir,
    store: Arc<Store>,
    ids: Vec<String>,
    keys: Vec<String>,
    parts: Vec<String>,
    cid: String,
    sid: String,
    // The Session's topology revision after the fixture's accepts.
    rev: u64,
}
// Exact fixture state edits retain the real installation and row fences.
fn fixture_write<'a>(
    store: &'a Store,
    cid: &str,
) -> crate::installation_ownership::ConnectionGuard<'a> {
    let scopes = {
        let c = store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, cid, crate::AuthorityMode::Write)
            .unwrap()
    };
    let writer = store
        .acquire_authority(
            &scopes,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    store.connection_with_authority(&writer).unwrap()
}
impl Fixture {
    fn new() -> Self {
        Self::limits(Limits::default())
    }
    fn limits(limits: Limits) -> Self {
        Self::with_observations(limits, true, |_, _| {})
    }
    fn with_observations(
        limits: Limits,
        publish_retained: bool,
        history: impl FnOnce(&Connection, &str),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        // The isolated adapter still owns a physical endpoint FK. Import
        // those exact device and identity parents before claiming the writer.
        // Room, Session and peer operations below all run with it installed.
        let store = Store::initialize(&dir.path().join("state.sqlite3"), limits).unwrap();
        let mut ids = vec![];
        let mut keys = vec![];
        for alias in ["alice", "bob", "carol"] {
            let id = store.create_identity(alias).unwrap().id;
            keys.push(
                store
                    .issue(&id, Scope::operator(), crate::now() + 3600)
                    .unwrap()
                    .id,
            );
            ids.push(id);
        }
        {
            let scopes = ids
                .iter()
                .map(|id| crate::AuthorityScope::identity(id, crate::AuthorityMode::Write).unwrap())
                .collect::<Vec<_>>();
            let guard = store.try_acquire_authority(&scopes).unwrap();
            let mut c = store.connection_with_authority(&guard).unwrap();
            let tx = c.transaction().unwrap();
            for n in 0..3 {
                let device = format!("dev-{n}");
                let ep = format!("ep-{n}");
                tx.execute("INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES(?1,?2,'tnt_default','fixture','fixture')",params![device,ids[n]]).unwrap();
                tx.execute("INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,verification_state,verification_evidence,verified_at) VALUES(?1,?2,'tnt_default',?3,'quic',?4,'[\"audio\"]','verified','fixture-proof',?5)",params![ep,ids[n],device,format!("quic://localhost:{}",4444 + n),crate::now()]).unwrap();
            }
            // Historical SQL fixtures import their existing names before the
            // mounted journal takes over the namespace.
            history(&tx, &ids[0]);
            tx.commit().unwrap();
        }
        let store = Arc::new(store.owned_for_test().unwrap());
        for n in 0..3 {
            peer_operations::enroll(
                &store,
                &keys[n],
                &ids[n],
                &format!("dev-{n}"),
                &format!("offer-key-{n}"),
            );
        }
        let Outcome::Conversation(conv) = store
            .execute(
                &keys[0],
                &Operation::Create {
                    request_id: "create".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(
                        ids[1..].to_vec(),
                    ),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        let parts = ids
            .iter()
            .map(|id| {
                store
                    .membership_snapshot(&keys[0], &conv.id)
                    .unwrap()
                    .participants
                    .into_iter()
                    .find(|p| &p.identity_id == id)
                    .unwrap()
                    .participant_id
            })
            .collect::<Vec<_>>();
        // Session commands run in the runtime host, which owns the Session
        // roster: Bob and Carol are invited and accept, so both are present.
        let session_host = store.session_host_for_test();
        let control = |key: &str, id: &str, expected, action| {
            let Outcome::SessionControl(outcome) = store
                .execute(
                    key,
                    &Operation::SessionControl {
                        request: connect_protocol::session_control::Request {
                            operation_id: id.into(),
                            conversation_id: conv.id.clone(),
                            session_id: "session".into(),
                            by_participant: None,
                            expected_revision: expected,
                            action,
                        },
                    },
                )
                .unwrap()
            else {
                panic!()
            };
            outcome.session
        };
        use connect_protocol::session_control::Action;
        let mut session = control(
            &keys[0],
            "invite",
            None,
            Action::Invite {
                participants: parts[1..].to_vec(),
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["opus"]}),
            },
        );
        for n in 1..3 {
            session = control(
                &keys[n],
                &format!("accept-{n}"),
                Some(n as u64 - 1),
                Action::Accept {
                    capabilities: serde_json::json!({"audio":["opus"]}),
                },
            );
        }
        // The controlled adapter publishes the exact registration attached
        // to each signed offer. Keep each lease through the test, as the
        // Session owner does. These observations exercise Store custody only.
        let offers = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    ["conn-alice", "conn-bob", "conn-carol"]
                        .into_iter()
                        .enumerate()
                        .map(|(n, connection)| {
                            let offer = connect_protocol::connection_control::OfferIntent {
                                operation_id: format!("observe-{n}"),
                                conversation_id: conv.id.clone(),
                                session_id: session.id.clone(),
                                connection_id: connection.into(),
                                by_participant: Some(parts[n].clone()),
                                expected_revision: None,
                                offer: serde_json::json!({
                                    "substrate":"quic", "capabilities":{},
                                    "streams_offered":[{"id":"audio","kind":"audio",
                                    "direction":"sendrecv","codec_preferences":["opus"]}]
                                }),
                            };
                            let request = crate::PeerAuthorityRequest {
                                credentials: vec![keys[n].clone()],
                                device: crate::PeerDeviceClaim {
                                    id: format!("dev-{n}"),
                                    kind: "fixture".into(),
                                    platform: "fixture".into(),
                                },
                                key_id: format!("offer-key-{n}"),
                                algorithm: "EdDSA".into(),
                                command: crate::PeerCommand::NativeConnectionOffer(offer),
                            };
                            let publish = n != 1 || publish_retained;
                            let lease = runtime.block_on(
                                store.register_offer_for_test(&keys[n], &request, publish),
                            );
                            let c = store.connection().unwrap();
                            let held =
                                crate::peer_authority::held_connection(&c, &session.id, connection);
                            if publish {
                                let held = held.unwrap().unwrap();
                                assert_eq!(held.identity().unwrap(), ids[n]);
                                assert_eq!(held.origin().participant_id(), parts[n]);
                                assert_eq!(held.origin().generation(), 1);
                                assert_eq!(held.endpoint(), format!("ep-{n}"));
                            } else {
                                assert!(held.unwrap().is_none());
                            }
                            lease
                        })
                        .collect()
                })
                .join()
                .unwrap()
        });
        if publish_retained {
            session_host.engage(&store, &keys[0], &conv.id, &session.id);
        }
        Self {
            offers,
            _session_host: Some(session_host),
            dir,
            store,
            ids,
            keys,
            parts,
            cid: conv.id,
            sid: session.id,
            rev: session.topology_revision,
        }
    }
    fn assert_consultation(&self, operation: &str, expected: Option<&str>) {
        let c = self.store.connection().unwrap();
        let original = native_control::find(&c, "tnt_default", &self.ids[0], operation).unwrap();
        assert_eq!(original.as_deref(), expected);
        let found = rows::find(&c, "tnt_default", &self.ids[0], operation).unwrap();
        assert_eq!(
            found.as_ref().map(|s| s.record.record_id.as_str()),
            expected
        );
        let legacy: u64 = c
            .query_row(
                "SELECT COUNT(*) FROM operations WHERE operation_id=?1",
                [operation],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(legacy, 0);
    }
    fn republish(&self) {
        self._session_host
            .as_ref()
            .unwrap()
            .republish(&self.keys[0], &self.cid, &self.sid)
            .unwrap();
    }
    fn request(&self, id: &str) -> TransitionRequest {
        TransitionRequest {
            payload_extensions: Default::default(),
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            session_id: self.sid.clone(),
            connection_id: None,
            expected_revision: self.rev,
            expires_at: crate::now() + 300,
            intent: TransitionIntent::Consult {
                retained_connid: "conn-bob".into(),
                private_participants: vec![self.parts[0].clone(), self.parts[2].clone()],
                hold_treatment: HoldTreatment::Silence,
            },
        }
    }
    fn admit(&self, id: &str) -> OperationRecord {
        self.store
            .admit_transition(&self.keys[0], self.request(id))
            .unwrap()
    }
    fn get(&self, id: &str) -> OperationRecord {
        self.store
            .execute_operation_action(
                &self.keys[0],
                OperationAction::Get {
                    operation_id: id.into(),
                },
            )
            .unwrap()
    }
    fn claim(&self, id: &str) -> TransitionLease {
        self.store
            .claim_transition(&self.keys[0], id, 60)
            .unwrap()
            .unwrap()
            .0
    }
    fn cancel(&self, id: &str, target: &str) -> OperationRecord {
        self.store
            .execute_operation_action(
                &self.keys[0],
                OperationAction::Cancel {
                    operation_id: id.into(),
                    target_operation_id: target.into(),
                    reason: None,
                },
            )
            .unwrap()
    }
    fn effect(&self, lease: &TransitionLease, id: &str) -> OperationEffect {
        self.store
            .prepare_transition_effect(
                &self.keys[0],
                lease,
                id,
                "fixture",
                id,
                IdempotencyMode::None,
                None,
            )
            .unwrap();
        self.store
            .begin_transition_effect(&self.keys[0], lease, id)
            .unwrap()
    }
    fn observe(
        &self,
        op: &str,
        effect: &OperationEffect,
        event: &str,
        state: EffectState,
    ) -> OperationRecord {
        self.store
            .observe_transition_effect(
                &self.keys[0],
                op,
                &effect.id,
                "fixture",
                event,
                effect.submission_generation,
                state,
                Some(&format!("provider-{}", effect.id)),
            )
            .unwrap()
    }
    fn completion(&self) -> TransitionCompletion {
        TransitionCompletion {
            retained_connection_ids: vec!["conn-bob".into()],
            admitted_connection_ids: vec!["conn-carol".into()],
            retired_connection_ids: vec![],
            session_revision: 1,
            conversation_revision: None,
        }
    }
    fn commit(&self, lease: &TransitionLease) -> Result<OperationRecord> {
        self.store.commit_transition(&self.keys[0], lease, |c, r| {
            c.execute(
                "UPDATE sessions SET topology_revision=topology_revision+1 WHERE id=?1",
                [&r.session_id],
            )
            .map_err(|_| Error::storage())?;
            c.execute(
                "UPDATE connections SET state='active' WHERE id='conn-carol'",
                [],
            )
            .map_err(|_| Error::storage())?;
            Ok(self.completion())
        })
    }
}
#[test]
fn stable_owner_replay_conflict_current_scope_and_connection_epoch_are_enforced() {
    let f = Fixture::new();
    let request = f.request("one");
    let accepted = f
        .store
        .admit_transition(&f.keys[0], request.clone())
        .unwrap();
    assert_eq!(accepted.state, OperationState::Accepted);
    let rotated = f
        .store
        .issue(&f.ids[0], Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    assert_eq!(
        f.store.admit_transition(&rotated, request.clone()).unwrap(),
        accepted
    );
    let mut changed = request.clone();
    changed.expires_at += 1;
    assert_eq!(
        f.store
            .admit_transition(&rotated, changed)
            .unwrap_err()
            .code,
        "conflict"
    );
    let narrowed = f
        .store
        .issue(
            &f.ids[0],
            Scope {
                operations: vec!["session.consult".into(), "operation.get".into()],
                recipients: vec![f.ids[1].clone()],
            },
            crate::now() + 600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_operation_action(
                &narrowed.id,
                OperationAction::Get {
                    operation_id: "one".into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.keys[1],
                OperationAction::Get {
                    operation_id: "one".into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("competing"))
            .unwrap_err()
            .code,
        "conflict"
    );
    // A signed admission has no ledger worker. The owner runs it under this
    // same check, which a changed connection ends.
    assert!(f
        .store
        .claim_transition(&rotated, "one", 60)
        .unwrap()
        .is_none());
    let execution = || {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &rotated).unwrap();
        rows::for_authority(&c, &accepted.record_id)
            .unwrap()
            .require_execution(&c, &actor, &f.store)
            .map_err(|e| e.code)
    };
    assert_eq!(execution(), Ok(()));
    f.offers[1].retire();
    assert_eq!(execution(), Err("forbidden".into()));
}

#[test]
fn concurrent_workers_and_duplicate_submission_have_one_external_attempt() {
    let f = Fixture::new();
    f.admit("one");
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut joins = vec![];
    for _ in 0..2 {
        let store = f.store.clone();
        let key = f.keys[0].clone();
        let barrier = barrier.clone();
        joins.push(std::thread::spawn(move || {
            barrier.wait();
            store.claim_transition(&key, "one", 60).unwrap()
        }));
    }
    let leases = joins
        .into_iter()
        .filter_map(|j| j.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(leases.len(), 1);
    let lease = &leases[0].0;
    f.store
        .prepare_transition_effect(
            &f.keys[0],
            lease,
            "call-once",
            "fixture",
            "call-once",
            IdempotencyMode::None,
            None,
        )
        .unwrap();
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut dispatches = vec![];
    for _ in 0..2 {
        let store = f.store.clone();
        let key = f.keys[0].clone();
        let lease = lease.clone();
        let calls = calls.clone();
        dispatches.push(std::thread::spawn(move || {
            let result = store.begin_transition_effect(&key, &lease, "call-once");
            if result.is_ok() {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            } // actual fixture callback, outside SQL
            result
        }));
    }
    let mut accepted = dispatches
        .into_iter()
        .filter_map(|j| j.join().unwrap().ok())
        .collect::<Vec<_>>();
    assert_eq!(accepted.len(), 1);
    let effect = accepted.pop().unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

    assert_eq!(effect.attempt, 1);
    assert_eq!(
        f.store
            .begin_transition_effect(&f.keys[0], lease, "call-once")
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    assert_eq!(f.get("one").effects[0].attempt, 1);
    f.observe("one", &effect, "accepted-once", EffectState::Confirmed);
    let before = f.get("one");
    f.observe("one", &effect, "accepted-once", EffectState::Confirmed);
    assert_eq!(f.get("one"), before);
    assert_eq!(
        f.store
            .observe_transition_effect(
                &f.keys[0],
                "one",
                &effect.id,
                "fixture",
                "accepted-once",
                effect.submission_generation,
                EffectState::Failed,
                Some("provider-call-once")
            )
            .unwrap_err()
            .code,
        "conflict"
    );
}
#[test]
fn backup_after_submit_is_unknown_reserved_and_never_automatically_submitted_again() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    let effect = f.effect(&lease, "external");
    let backup = f.dir.path().join("restored.sqlite3");
    f.store.backup(&backup).unwrap();
    let restored = Store::open_owned_for_test(&backup, Limits::default()).unwrap();
    let row = restored
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "one".into(),
            },
        )
        .unwrap();
    assert_eq!(row.state, OperationState::Unknown);
    assert_eq!(row.effects[0].state, EffectState::Unknown);
    assert_eq!(row.effects[0].attempt, 1);
    assert!(restored
        .claim_transition(&f.keys[0], "one", 60)
        .unwrap()
        .is_none());
    assert_eq!(
        restored
            .admit_transition(&f.keys[0], f.request("competing"))
            .unwrap_err()
            .code,
        "forbidden"
    );
    // A restored graph needs a fresh trusted adapter observation. This local
    // fixture re-observes it explicitly; it cannot release the unknown reservation.
    fixture_write(&restored, &f.cid).execute("UPDATE connections SET observed_runtime_id=?1,state=CASE WHEN id='conn-carol' THEN 'ready' ELSE 'active' END,readiness_json='{\"ingress\":true,\"egress\":true}'", [restored.runtime_epoch()]).changed();
    assert_eq!(
        restored
            .admit_transition(&f.keys[0], f.request("competing"))
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        restored
            .advance_transition(&f.keys[0], &lease, OperationState::Ready)
            .unwrap_err()
            .code,
        "forbidden"
    );
    restored
        .observe_transition_effect(
            &f.keys[0],
            "one",
            &effect.id,
            "fixture",
            "verified-failure",
            effect.submission_generation,
            EffectState::Failed,
            Some("provider-external"),
        )
        .unwrap();
    let evidence = restored
        .record_transition_evidence(
            &f.keys[0],
            "one",
            "probe-failed",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Failed,
            None,
        )
        .unwrap();
    restored
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Reconcile {
                operation_id: "settle".into(),
                target_operation_id: "one".into(),
                outcome: ReconcileOutcome::Failed,
                evidence_id: evidence,
                release: None,
            },
        )
        .unwrap();
    assert_eq!(
        restored
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: "one".into()
                }
            )
            .unwrap()
            .state,
        OperationState::Failed
    );
    assert_eq!(
        restored
            .admit_transition(&f.keys[0], f.request("new-one"))
            .unwrap()
            .state,
        OperationState::Accepted
    );
}
#[test]
fn cancellation_before_commit_fences_late_worker_and_new_controller_can_reserve() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    let cancel = f.cancel("cancel-one", "one");
    assert_eq!(
        cancel.result.as_ref().unwrap()["state_at_decision"],
        "cancelled"
    );
    assert_eq!(f.get("one").state, OperationState::Cancelled);
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Committing)
            .unwrap_err()
            .code,
        "forbidden"
    );
    f.admit("two");
    assert_eq!(f.commit(&lease).unwrap_err().code, "forbidden");
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT topology_revision FROM sessions WHERE id=?1",
                [&f.sid],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(f.cancel("cancel-one", "one"), cancel);
}
#[test]
fn confirmed_creation_requires_explicit_compensation_before_cancel_reconciliation() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    let effect = f.effect(&lease, "create-candidate");
    f.observe("one", &effect, "created", EffectState::Confirmed);
    f.cancel("cancel-one", "one");
    assert_eq!(f.get("one").state, OperationState::Unknown);
    let evidence = f
        .store
        .record_transition_evidence(
            &f.keys[0],
            "one",
            "not-enough",
            EvidenceSource::OperatorAttestation,
            ReconcileOutcome::Cancelled,
            None,
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Reconcile {
                    operation_id: "bad-settle".into(),
                    target_operation_id: "one".into(),
                    outcome: ReconcileOutcome::Cancelled,
                    evidence_id: evidence,
                    release: None
                }
            )
            .unwrap_err()
            .code,
        "reconciliation-required"
    );
    let cleanup = f
        .store
        .claim_transition_cleanup(&f.keys[0], "one", 60)
        .unwrap()
        .unwrap();
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &cleanup, OperationState::Committing)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.commit(&cleanup).unwrap_err().code, "forbidden");
    f.store
        .prepare_transition_effect(
            &f.keys[0],
            &cleanup,
            "cleanup-candidate",
            "fixture",
            "cleanup-candidate",
            IdempotencyMode::StatusQuery,
            Some("create-candidate"),
        )
        .unwrap();
    let cleanup_effect = f
        .store
        .begin_transition_effect(&f.keys[0], &cleanup, "cleanup-candidate")
        .unwrap();
    f.observe("one", &cleanup_effect, "cleaned", EffectState::Confirmed);
    let evidence = f
        .store
        .record_transition_evidence(
            &f.keys[0],
            "one",
            "cleanup-probe",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Cancelled,
            None,
        )
        .unwrap();
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Reconcile {
                operation_id: "settled-cancel".into(),
                target_operation_id: "one".into(),
                outcome: ReconcileOutcome::Cancelled,
                evidence_id: evidence,
                release: None,
            },
        )
        .unwrap();
    assert_eq!(f.get("one").state, OperationState::Cancelled);
    assert!(f
        .get("one")
        .effects
        .iter()
        .all(|e| e.state == EffectState::Confirmed));
}
#[test]
fn full_effect_budget_keeps_a_separate_bounded_compensation_lane() {
    // Ledger workers run only the movements of an earlier installation.
    crate::authority_facts::retired_history::import(full_effect_budget);
}
fn full_effect_budget() {
    let (f, request) = authority_tests::prior_admission();
    let full = request.operation_id.as_str();
    let lease = f.claim(full);
    for n in 0..32 {
        let effect = f.effect(&lease, &format!("create-{n}"));
        f.observe(
            full,
            &effect,
            &format!("created-{n}"),
            EffectState::Confirmed,
        );
    }
    assert_eq!(
        f.store
            .prepare_transition_effect(
                &f.keys[0],
                &lease,
                "overflow",
                "fixture",
                "overflow",
                IdempotencyMode::None,
                None,
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    f.cancel("cancel-full", full);
    let cleanup = f
        .store
        .claim_transition_cleanup(&f.keys[0], full, 60)
        .unwrap()
        .unwrap();
    for n in 0..32 {
        let id = format!("compensate-{n}");
        f.store
            .prepare_transition_effect(
                &f.keys[0],
                &cleanup,
                &id,
                "fixture",
                &id,
                IdempotencyMode::StatusQuery,
                Some(&format!("create-{n}")),
            )
            .unwrap();
        let effect = f
            .store
            .begin_transition_effect(&f.keys[0], &cleanup, &id)
            .unwrap();
        f.observe(
            full,
            &effect,
            &format!("compensated-{n}"),
            EffectState::Confirmed,
        );
    }
    assert_eq!(f.get(full).effects.len(), 64);
    assert_eq!(
        f.store
            .prepare_transition_effect(
                &f.keys[0],
                &cleanup,
                "over-compensation",
                "fixture",
                "over-compensation",
                IdempotencyMode::StatusQuery,
                Some("create-0"),
            )
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let evidence = f
        .store
        .record_transition_evidence(
            &f.keys[0],
            full,
            "full-cleanup-proof",
            EvidenceSource::ProviderStatus,
            ReconcileOutcome::Cancelled,
            None,
        )
        .unwrap();
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Reconcile {
                operation_id: "settle-full".into(),
                target_operation_id: full.into(),
                outcome: ReconcileOutcome::Cancelled,
                evidence_id: evidence,
                release: None,
            },
        )
        .unwrap();
    assert_eq!(f.get(full).state, OperationState::Cancelled);
    assert!(f
        .get(full)
        .effects
        .iter()
        .all(|effect| effect.state == EffectState::Confirmed));
}
#[test]
fn local_decision_and_completion_are_atomic_and_cancel_after_commit_cannot_undo_it() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Ready)
        .unwrap();
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Committing)
        .unwrap();
    let result = f.commit(&lease).unwrap();
    assert_eq!(result.state, OperationState::Completed);
    assert_eq!(result.result.as_ref().unwrap()["session_revision"], 1);
    let cancel = f.cancel("late-cancel", "one");
    assert_eq!(
        cancel.result.as_ref().unwrap()["disposition"],
        "already_terminal"
    );
    assert_eq!(f.get("one").state, OperationState::Completed);
    assert_eq!(f.commit(&lease).unwrap_err().code, "forbidden");
}
#[test]
fn administration_child_cannot_adopt_live_transition_worker() {
    use std::{
        process::{Command, Stdio},
        time::{Duration, Instant},
    };
    let f = Fixture::new();
    let request = f.request("live-worker");
    f.store
        .admit_transition(&f.keys[0], request.clone())
        .unwrap();
    let lease = f.claim("live-worker");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "transitions::tests::administration_worker",
            "--ignored",
            "--nocapture",
        ])
        .env("CONNECT_LEDGER_FIXTURE_DB", f.store.path())
        .env("CONNECT_LEDGER_FIXTURE_KEY", &f.keys[0])
        .env(
            "CONNECT_LEDGER_FIXTURE_REQUEST",
            serde_json::to_string(&request).unwrap(),
        )
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            assert!(status.success());
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("administration child timed out");
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(f.get("live-worker").state, OperationState::Preparing);
    f.store
        .renew_transition_lease(&f.keys[0], &lease, 60)
        .unwrap();
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Ready)
        .unwrap();
}
#[test]
#[ignore = "subprocess fixture, explicitly invoked by crash and administration parent tests"]
fn administration_worker() {
    let path = std::path::PathBuf::from(std::env::var_os("CONNECT_LEDGER_FIXTURE_DB").unwrap());
    let store = Store::open_administration(&path, Limits::default()).unwrap();
    let key = std::env::var("CONNECT_LEDGER_FIXTURE_KEY").unwrap();
    let request: TransitionRequest =
        serde_json::from_str(&std::env::var("CONNECT_LEDGER_FIXTURE_REQUEST").unwrap()).unwrap();
    {
        // Get can perform lazy durable reconciliation; a foreign administration
        // handle must not borrow the active runtime's mutation ownership.
        let before = Store::inspect_snapshot(&path).unwrap();
        assert_eq!(
            store
                .execute_operation_action(
                    &key,
                    OperationAction::Get {
                        operation_id: request.operation_id.clone(),
                    }
                )
                .unwrap_err()
                .code,
            "installation-busy"
        );
        assert_eq!(
            store
                .admit_transition(&key, request.clone())
                .unwrap_err()
                .code,
            "installation-busy"
        );
        assert_eq!(
            store
                .claim_transition(&key, &request.operation_id, 60)
                .unwrap_err()
                .code,
            "installation-busy"
        );
        assert_eq!(Store::inspect_snapshot(&path).unwrap(), before);
    }
}
#[test]
#[ignore = "subprocess fixture, run by the crash-boundary parent test"]
fn decision_crash_worker() {
    use crate::crash_boundary::{boundary, note, stage};
    let f = Fixture::new();
    let record = f.admit("crash-operation");
    note(&serde_json::json!({
        "path": f.store.path(), "key": f.keys[0],
        "keys": f.keys, "participants": f.parts, "conversation": f.cid,
        "request": f.request("crash-operation"), "record": record.record_id,
    }));
    if stage().starts_with("decision-cancel:") {
        boundary(&f.store, "decision-cancel", || {
            f.cancel("cancel-crash", "crash-operation")
        });
        panic!("cancel crash boundary was not reached");
    }
    // The owner alone settles a lost worker, when it next opens.
    let f = decision_journal::restart(f);
    let evidence = boundary(&f.store, "evidence", || {
        failure_evidence(&f.store, &f.keys[0]).unwrap()
    });
    boundary(&f.store, "decision-reconcile", || {
        f.store
            .execute_operation_action(&f.keys[0], failure_reconcile(evidence))
            .unwrap()
    });
    panic!("evidence/reconciliation crash boundary was not reached");
}
/// Seat the original members again, as the Session owner's restore does. The
/// test host keeps its roster in memory, so it died with the child.
fn reseat(
    store: &Store,
    crashed: &crate::crash_boundary::Crashed,
) -> crate::connection_control::TaskSessionHost {
    use connect_protocol::session_control::{Action, Request};
    store.load_runtime_memberships().unwrap();
    let host = store.task_media_host_observed_for_test();
    let list = |name: &str| -> Vec<String> {
        serde_json::from_value(crashed.state[name].clone()).unwrap()
    };
    let members = list("participants");
    let capabilities = serde_json::json!({"audio":["opus"]});
    for (n, key) in list("keys").iter().enumerate() {
        let action = if n == 0 {
            Action::Invite {
                participants: members[1..].to_vec(),
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: capabilities.clone(),
            }
        } else {
            Action::Accept {
                capabilities: capabilities.clone(),
            }
        };
        let request = Request {
            operation_id: format!("seat-{n}"),
            conversation_id: crashed.text("conversation").into(),
            session_id: "session".into(),
            by_participant: None,
            expected_revision: (n > 0).then(|| n as u64 - 1),
            action,
        };
        store
            .execute(key, &Operation::SessionControl { request })
            .unwrap();
    }
    host
}
fn failure_evidence(store: &Store, key: &str) -> connect_protocol::Result<String> {
    store.record_transition_evidence(
        key,
        "crash-operation",
        "absence-proof",
        EvidenceSource::ProviderStatus,
        ReconcileOutcome::Failed,
        None,
    )
}
fn failure_reconcile(evidence_id: String) -> OperationAction {
    OperationAction::Reconcile {
        operation_id: "reconcile-crash".into(),
        target_operation_id: "crash-operation".into(),
        outcome: ReconcileOutcome::Failed,
        evidence_id,
        release: None,
    }
}
fn facts(store: &Store, filter: &str, value: &str) -> u64 {
    store
        .connection()
        .unwrap()
        .query_row(
            &format!("SELECT COUNT(*) FROM durable_journal_facts WHERE {filter}"),
            [value],
            |r| r.get(0),
        )
        .unwrap()
}
/// Signed movements that this operation committed to the Session topology.
fn committed(store: &Store, record: &str) -> u64 {
    let filter = format!(
        "subject_kind={} AND json_extract(CAST(body AS TEXT),'$.record')=?1
         AND json_extract(CAST(body AS TEXT),'$.state')='completed'",
        connect_durable::session_journal::SUBJECT_TOPOLOGY_PROGRESS
    );
    facts(store, &filter, record)
}
fn named(store: &Store, operation: &str) -> u64 {
    facts(store, "mutation_id=?1 AND original_seq=seq", operation)
}
#[test]
fn process_crashes_cover_durable_boundaries_without_duplicate_callbacks_or_partial_local_commit() {
    let stages = [
        "admit:before-commit",
        "admit:after-commit",
        "effect-prepare:before-commit",
        "effect-prepare:after-commit",
        "effect-submit:before-commit",
        "effect-submit:after-commit",
        "external:after-submit",
        "effect-observe:before-commit",
        "effect-observe:after-commit",
        "advance-ready:before-commit",
        "advance-ready:after-commit",
        "late-cancel:before-commit",
        "late-cancel:after-commit",
        "local-commit:before-commit",
        "local-commit:after-commit",
        "reconcile-local:before-commit",
        "reconcile-local:after-commit",
    ];
    let position = |stage: &str| stages.iter().position(|v| *v == stage).unwrap();
    let worker = "connection_control::tests::consultation_attempts::crashes::crash_worker";
    for stage in stages {
        let crashed = crate::crash_boundary::Crashed::run(worker, stage);
        let restored = crashed.open();
        let _host = reseat(&restored, &crashed);
        let key = crashed.text("key");
        let get = || {
            restored.execute_operation_action(
                key,
                OperationAction::Get {
                    operation_id: "native-consultation".into(),
                },
            )
        };
        if stage == "admit:before-commit" {
            assert_eq!(named(&restored, "native-consultation"), 0);
            assert!(get().is_err());
            continue;
        }
        assert_eq!(named(&restored, "native-consultation"), 1, "{stage}");
        let should_call = position(stage) >= position("external:after-submit");
        assert_eq!(crashed.calls(), usize::from(should_call), "{stage}");
        let record = get().unwrap_or_else(|e| panic!("{stage}: {e:?}"));
        assert_eq!(record.record_id, crashed.text("record"));
        let command: connect_protocol::transitions::TransitionCommand =
            serde_json::from_value(crashed.state["command"].clone()).unwrap();
        assert_eq!(
            restored
                .admit_transition_command(key, command.clone())
                .unwrap_or_else(|e| panic!("{stage}: {e:?}"))
                .record_id,
            record.record_id,
            "same business ID must replay {stage}"
        );
        if ["local-commit:after-commit", "reconcile-local:after-commit"].contains(&stage) {
            assert_eq!(record.state, OperationState::Completed);
            assert_eq!(committed(&restored, &record.record_id), 1, "{stage}");
            continue;
        }
        assert_eq!(committed(&restored, &record.record_id), 0, "{stage}");
        // Once the switch itself is recorded, the restart completes the
        // consultation from that record (a_recorded_switch_completes_its_
        // consultation_after_a_restart). Nothing is sent again.
        if position(stage) >= position("effect-observe:after-commit") {
            assert_eq!(record.state, OperationState::Completed, "{stage}");
            assert!(record.result.is_some(), "{stage}");
            assert_eq!(record.effects.len(), 1, "{stage}");
            assert_eq!(record.effects[0].state, EffectState::Confirmed, "{stage}");
            assert_eq!(record.effects[0].attempt, 1, "{stage}");
            assert_eq!(crashed.calls(), 1, "{stage}");
            continue;
        }
        assert_ne!(record.state, OperationState::Completed, "{stage}");
        assert!(record.result.is_none(), "{stage}");
        // Exactly the effect facts that committed before the death survive.
        let prepared = position(stage) >= position("effect-prepare:after-commit");
        assert_eq!(record.effects.len(), usize::from(prepared), "{stage}");
        let applied = position(stage) >= position("effect-observe:after-commit");
        assert_eq!(
            record
                .effects
                .iter()
                .any(|e| e.state == EffectState::Confirmed),
            applied,
            "{stage}"
        );
        if position(stage) >= position("effect-submit:after-commit") {
            assert_eq!(record.state, OperationState::Unknown, "{stage}");
            assert_eq!(record.effects.len(), 1);
            assert_eq!(record.effects[0].attempt, 1, "{stage}");
            assert!(restored
                .claim_transition(crashed.text("admin"), "native-consultation", 60)
                .unwrap()
                .is_none());
            let mut competing = command;
            competing.operation_id = "competing".into();
            assert_eq!(
                restored
                    .admit_transition_command(key, competing)
                    .unwrap_err()
                    .code,
                "forbidden",
                "{stage}"
            );
            // An uncertain outcome is never settled by assertion, before or
            // after the crash. Only the original runtime receipt can do that.
            let admin = crashed.text("admin");
            let total = || facts(&restored, "seq>?1", "0");
            let before = total();
            for (n, outcome) in [
                ReconcileOutcome::Cancelled,
                ReconcileOutcome::Failed,
                ReconcileOutcome::Completed,
            ]
            .into_iter()
            .enumerate()
            {
                if outcome != ReconcileOutcome::Completed {
                    assert_eq!(
                        restored
                            .record_transition_evidence(
                                admin,
                                "native-consultation",
                                "absence-proof",
                                EvidenceSource::ProviderStatus,
                                outcome,
                                None,
                            )
                            .unwrap_err()
                            .code,
                        "forbidden",
                        "{stage}"
                    );
                }
                assert_eq!(
                    restored
                        .execute_operation_action(
                            admin,
                            OperationAction::Reconcile {
                                operation_id: format!("reconcile-{n}"),
                                target_operation_id: "native-consultation".into(),
                                outcome,
                                evidence_id: "absence-proof".into(),
                                release: None,
                            },
                        )
                        .unwrap_err()
                        .code,
                    "reconciliation-required",
                    "{stage}"
                );
            }
            assert_eq!(total(), before, "{stage}");
            // A late cancel is one decision. It leaves the outcome uncertain.
            let kept = position(stage) >= position("late-cancel:after-commit")
                && !stage.starts_with("local-commit:");
            assert_eq!(named(&restored, "late-cancel"), u64::from(kept), "{stage}");
            let cancel = || {
                restored
                    .execute_operation_action(
                        key,
                        OperationAction::Cancel {
                            operation_id: "late-cancel".into(),
                            target_operation_id: "native-consultation".into(),
                            reason: None,
                        },
                    )
                    .unwrap()
            };
            let decision = cancel();
            assert_eq!(cancel(), decision, "{stage}");
            assert_eq!(named(&restored, "late-cancel"), 1, "{stage}");
            assert_eq!(
                decision.result.unwrap()["disposition"],
                // Before the crash the original could still report. Afterwards
                // nobody can.
                if kept {
                    "cancel_requested"
                } else {
                    "reconciliation_required"
                },
                "{stage}"
            );
            assert_eq!(get().unwrap().state, OperationState::Unknown, "{stage}");
            assert_eq!(crashed.calls(), usize::from(should_call), "{stage}");
        } else {
            assert_eq!(record.state, OperationState::Failed, "{stage}");
            assert!(record.effects.iter().all(|e| e.attempt == 0), "{stage}");
        }
    }
}
#[test]
fn process_crashes_commit_a_handoff_and_its_roles_together() {
    let worker = "connection_control::tests::consultation_attempts::crashes::handoff_crash_worker";
    for stage in [
        "handoff-commit:before-commit",
        "handoff-commit:after-commit",
    ] {
        let crashed = crate::crash_boundary::Crashed::run(worker, stage);
        let store = crashed.open();
        let _host = reseat(&store, &crashed);
        let committed_here = stage.ends_with(":after-commit");
        let record = store
            .execute_operation_action(
                crashed.text("key"),
                OperationAction::Get {
                    operation_id: crashed.text("operation").into(),
                },
            )
            .unwrap();
        assert_eq!(record.record_id, crashed.text("record"));
        assert_eq!(
            record.state,
            if committed_here {
                OperationState::Completed
            } else {
                OperationState::Unknown
            },
            "{stage}"
        );
        assert_eq!(
            committed(&store, &record.record_id),
            u64::from(committed_here),
            "{stage}"
        );
        // The Session owner reads the roles back from this one signed fact.
        let filter = format!(
            "subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.effect.record')=?1
             AND json_extract(CAST(body AS TEXT),'$.effect.handoff.outgoing')='{}'
             AND json_extract(CAST(body AS TEXT),'$.effect.handoff.incoming')='{}'
             AND json_extract(CAST(body AS TEXT),'$.effect.handoff.role')='participant'",
            crashed.state["participants"][0].as_str().unwrap(),
            crashed.state["participants"][2].as_str().unwrap(),
        );
        assert_eq!(
            facts(&store, &filter, &record.record_id),
            u64::from(committed_here),
            "{stage}"
        );
        assert_eq!(crashed.calls(), 1, "{stage}");
    }
}
#[test]
fn process_crashes_keep_cancellation_evidence_reconciliation_and_cleanup_atomic() {
    use crate::crash_boundary::Crashed;
    for stage in [
        "decision-cancel:before-commit",
        "decision-cancel:after-commit",
        "evidence:before-commit",
        "evidence:after-commit",
        "decision-reconcile:before-commit",
        "decision-reconcile:after-commit",
    ] {
        let crashed = Crashed::run("transitions::tests::decision_crash_worker", stage);
        let store = crashed.open();
        let _host = reseat(&store, &crashed);
        let key = crashed.text("key");
        let get = |operation: &str| {
            store
                .execute_operation_action(
                    key,
                    OperationAction::Get {
                        operation_id: operation.into(),
                    },
                )
                .unwrap()
        };
        let committed_here = stage.ends_with(":after-commit");
        let cancel = stage.starts_with("decision-cancel:");
        let record = get("crash-operation");
        assert_eq!(record.record_id, crashed.text("record"));
        assert_eq!(
            record.state,
            if cancel && committed_here {
                OperationState::Cancelled
            } else {
                OperationState::Failed
            },
            "{stage}"
        );
        assert_eq!(committed(&store, &record.record_id), 0, "{stage}");
        let name = if cancel {
            "cancel-crash"
        } else {
            "reconcile-crash"
        };
        let terminal = committed_here && !stage.starts_with("evidence:");
        assert_eq!(named(&store, name), u64::from(terminal), "{stage}");
        let total = || facts(&store, "seq>?1", "0");
        let decision = if cancel {
            store
                .execute_operation_action(
                    key,
                    OperationAction::Cancel {
                        operation_id: name.into(),
                        target_operation_id: "crash-operation".into(),
                        reason: None,
                    },
                )
                .unwrap()
        } else {
            let before = total();
            let proof = failure_evidence(&store, key).unwrap();
            // Only evidence that never reached the disk is written now.
            let lost = stage == "evidence:before-commit";
            assert_eq!(total() - before, u64::from(lost), "{stage}");
            assert_eq!(failure_evidence(&store, key).unwrap(), proof, "{stage}");
            assert_eq!(total() - before, u64::from(lost), "{stage}");
            if stage.starts_with("evidence:") {
                assert!(store
                    .claim_transition(key, "crash-operation", 60)
                    .unwrap()
                    .is_none());
                continue;
            }
            store
                .execute_operation_action(key, failure_reconcile(proof))
                .unwrap()
        };
        assert_eq!(decision.state, OperationState::Completed);
        assert_eq!(get(name).record_id, decision.record_id);
        let request = serde_json::from_value(crashed.state["request"].clone()).unwrap();
        assert_eq!(
            store.admit_transition(key, request).unwrap(),
            get("crash-operation")
        );
        assert_eq!(get("crash-operation").state, record.state);
        assert_eq!(named(&store, name), 1, "{stage}");
        assert_eq!(crashed.calls(), 0);
    }
    // Cleanup of a prepared effect that was never submitted.
    let worker = "connection_control::tests::consultation_attempts::crashes::crash_worker";
    for stage in [
        "cleanup-decision:before-commit",
        "cleanup-decision:after-commit",
    ] {
        let crashed = Crashed::run(worker, stage);
        let store = crashed.open();
        let _host = reseat(&store, &crashed);
        let record = store
            .execute_operation_action(
                crashed.text("key"),
                OperationAction::Get {
                    operation_id: "native-consultation".into(),
                },
            )
            .unwrap();
        assert_eq!(record.state, OperationState::Failed, "{stage}");
        assert_eq!(record.effects.len(), 1);
        assert_eq!(record.effects[0].state, EffectState::Cancelled, "{stage}");
        assert_eq!(record.effects[0].attempt, 0);
        assert_eq!(committed(&store, &record.record_id), 0);
        // Settled once, by the runtime or by the recovery that replaced it.
        let filter = format!(
            "subject_kind={} AND json_extract(CAST(body AS TEXT),'$.data.progress.record')=?1
             AND json_extract(CAST(body AS TEXT),'$.data.progress.state')='failed'",
            connect_durable::session_journal::SUBJECT_NATIVE_CONTROL
        );
        assert_eq!(facts(&store, &filter, &record.record_id), 1, "{stage}");
        assert_eq!(crashed.calls(), 0, "{stage}");
    }
}
#[test]
fn stale_lease_and_membership_readmission_cannot_restore_old_execution_authority() {
    let f = Fixture::new();
    f.admit("one");
    let old = f.claim("one");
    // Ordinary setup DML is still a real coordinated mutation. Include every
    // original principal so membership restoration cannot borrow a new identity
    // or silently escape the current Conversation Writer after withdrawal.
    let change = || {
        let scopes = {
            let c = f.store.connection().unwrap();
            let mut scopes = crate::authority_admission::conversation_scopes(
                &c,
                &f.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap();
            for identity in &f.ids {
                scopes.push(
                    crate::AuthorityScope::identity(identity, crate::AuthorityMode::Write).unwrap(),
                );
            }
            scopes
        };
        let writer = f.store.try_acquire_authority(&scopes).unwrap();
        f.store.connection_with_authority(&writer).unwrap()
    };
    {
        let c = change();
        c.execute(
            "UPDATE operations SET lease_expires_at=?1 WHERE operation_id='one'",
            [crate::now() - 1],
        )
        .changed();
    }
    let new = f.claim("one");
    assert_ne!(old.generation, new.generation);
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &old, OperationState::Ready)
            .unwrap_err()
            .code,
        "forbidden"
    );
    {
        let c = change();
        c.execute(
            "UPDATE participants SET active=0 WHERE participant_id=?1",
            [&f.parts[2]],
        )
        .changed();
        c.execute("UPDATE participants SET active=1,membership_epoch=membership_epoch+1 WHERE participant_id=?1",[&f.parts[2]]).changed();
    }
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &new, OperationState::Ready)
            .unwrap_err()
            .code,
        "forbidden"
    );
    // Cancellation can clean up the owner's old intent without readmitting its target.
    f.cancel("cancel-old", "one");
    assert_eq!(f.get("one").state, OperationState::Cancelled);
}
#[test]
fn expired_unclaimed_work_settles_without_dispatch_and_tombstones_never_reuse_ids() {
    let f = Fixture::new();
    let mut request = f.request("one");
    // Leave admission headroom when the full suite performs concurrent SQL
    // and crash recovery. Then wait for that same immutable deadline, rather
    // than racing the next wall-clock second before admission can commit.
    request.expires_at = crate::now() + 10;
    f.store
        .admit_transition(&f.keys[0], request.clone())
        .unwrap();
    let wait_until = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while crate::now() < request.expires_at {
        assert!(
            std::time::Instant::now() < wait_until,
            "bounded expiry wait elapsed"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(f.get("one").state, OperationState::Failed);
    assert!(f
        .store
        .claim_transition(&f.keys[0], "one", 60)
        .unwrap()
        .is_none());
    // Retention leaves tombstones only in the ledger of an earlier
    // installation, whose journal was not mounted yet.
    drop(f);
    let (f, request) = authority_tests::prior_consult();
    {
        let c = fixture_write(&f.store, &f.cid);
        c.execute("UPDATE conversations SET closed=1 WHERE id=?1", [&f.cid])
            .changed();
        c.execute(
            "UPDATE conversations SET closed_at=?2 WHERE id=?1",
            params![f.cid, crate::now() - 31 * 86400],
        )
        .changed();
        c.execute(
            "UPDATE operations SET state='failed',revision=revision+1,lease_owner=NULL,
             lease_expires_at=NULL,worker_runtime=NULL,updated_at=?1 WHERE operation_id=?2",
            params![crate::now() - 31 * 86400, request.operation_id],
        )
        .changed();
        c.execute(
            "UPDATE operation_effects SET state='failed' WHERE operation_record_id='prior-record'",
            [],
        )
        .changed();
    }
    assert_eq!(f.store.purge_transition_results(10).unwrap(), 1);
    // The owner publishes the roster again after the conversation changed.
    authority_tests::publish_prior_roster(&f.store, &f.ids, &f.ids, &f.cid, &f.sid, 2);
    let gone = f
        .store
        .admit_transition(&f.keys[0], request.clone())
        .unwrap_err();
    assert_eq!(gone.code, "gone", "{}", gone.message);
    let mut changed = request;
    changed.expected_revision += 1;
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], changed)
            .unwrap_err()
            .code,
        "conflict"
    );
}
#[test]
fn completion_storage_failure_rolls_back_local_role_change_and_same_worker_recovers() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Ready)
        .unwrap();
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Committing)
        .unwrap();
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER fail_ledger_commit BEFORE UPDATE OF state ON operations WHEN NEW.state='completed' BEGIN SELECT RAISE(ABORT,'injected completion failure'); END;").unwrap();
    assert_eq!(f.commit(&lease).unwrap_err().code, "storage-unavailable");
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT topology_revision FROM sessions WHERE id=?1",
                [&f.sid],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        0
    );
    assert_eq!(f.get("one").state, OperationState::Committing);
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fail_ledger_commit;")
        .unwrap();
    assert_eq!(f.commit(&lease).unwrap().state, OperationState::Completed);
}
#[test]
fn shared_capacity_keeps_room_for_a_terminal_cancel_decision_and_its_causal_event() {
    let f = Fixture::new();
    let admission = f.admit("one");
    let c = f.store.connection().unwrap();
    let (events, receipts) = crate::tasks::budget::restore(&c).unwrap();
    // What the running movement already holds for its own end is not free.
    let (held_events, held_receipts) = crate::session_control::ending::budget::pending(&c);
    let (events, consumed) = (events + held_events, receipts + held_receipts);
    drop(c);
    let tiny = Store::open_owned_for_test(
        &f.dir.path().join("state.sqlite3"),
        Limits {
            operation_receipts: consumed + 1,
            journal_events: events + 1,
            ..Limits::default()
        },
    )
    .unwrap();
    assert_eq!(
        tiny.admit_transition(&f.keys[0], f.request("cannot-fit"))
            .unwrap_err()
            .code,
        "capacity-exceeded"
    );
    let cancelled = tiny
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "cancel-one".into(),
                target_operation_id: "one".into(),
                reason: None,
            },
        )
        .unwrap();
    assert_eq!(cancelled.state, OperationState::Completed);
    assert_eq!(
        cancelled.result.as_ref().unwrap()["state_at_decision"],
        "cancelled"
    );
    assert_eq!(cancelled.causal_event_ids.len(), 1);
    assert_ne!(cancelled.record_id, admission.record_id);
}
#[test]
fn legacy_provisioning_and_membership_status_reuses_current_source_replay_policy() {
    use connect_protocol::{membership::*, provisioning::*};
    let f = Fixture::new();
    f.store
        .execute_provisioning(
            &f.keys[0],
            ProvisioningCommand::Identity {
                operation_id: "provisioned".into(),
                alias: "new-identity".into(),
                kind: IdentityKind::Human,
                display_name: None,
            },
        )
        .unwrap();
    let status = f.get("provisioned");
    assert_eq!(status.state, OperationState::Completed);
    assert!(status.result.is_some());
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "role-change".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::UpdateRole {
                    participant_id: f.parts[2].clone(),
                    role: "reviewer".into(),
                },
            },
        )
        .unwrap();
    assert_eq!(f.get("role-change").state, OperationState::Completed);
    let denied = f
        .store
        .issue(
            &f.ids[0],
            Scope {
                operations: vec!["operation.get".into()],
                recipients: vec!["*".into()],
            },
            crate::now() + 600,
        )
        .unwrap();
    for id in ["provisioned", "role-change"] {
        assert_eq!(
            f.store
                .execute_operation_action(
                    &denied.id,
                    OperationAction::Get {
                        operation_id: id.into()
                    }
                )
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}
#[test]
fn revoked_owner_does_not_make_uncertainty_unrepairable_or_grant_a_new_operator_live_commit() {
    // Only a movement that predates the mounted owner has a worker.
    let (f, request) = authority_tests::prior_consult();
    let one = request.operation_id.as_str();
    let record = f.get(one);
    let effect = record.effects[0].clone();
    f.observe(one, &effect, "created", EffectState::Confirmed);
    authority_tests::prior_unknown(&f);
    let current = f
        .store
        .authenticate(
            &f.store
                .issue(&f.ids[1], Scope::operator(), crate::now() + 600)
                .unwrap()
                .token,
        )
        .unwrap();
    authority_tests::revoke_prior_owner(&f);
    assert_eq!(
        f.store
            .execute_operation_action(
                &current.credential_id,
                OperationAction::Get {
                    operation_id: one.into()
                }
            )
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .inspect_transition_for_cleanup(&current.credential_id, &record.record_id)
            .unwrap()
            .state,
        OperationState::Unknown
    );
    let narrow = f
        .store
        .issue(
            &f.ids[1],
            Scope {
                operations: vec!["operation.cleanup".into(), "session_get".into()],
                recipients: vec![f.ids[0].clone()],
            },
            crate::now() + 600,
        )
        .unwrap();
    assert_eq!(
        f.store
            .inspect_transition_for_cleanup(&narrow.id, &record.record_id)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let settlement = CleanupSettlement::Compensated {
        effect_id: effect.id.clone(),
        provider: "fixture".into(),
        submission_generation: effect.submission_generation,
    };
    assert_eq!(
        f.store
            .settle_abandoned_transition(
                &current.credential_id,
                &record.record_id,
                "repair",
                "probe",
                EvidenceSource::OperatorAttestation,
                &[settlement.clone()],
                ReconcileOutcome::Cancelled
            )
            .unwrap_err()
            .code,
        "invalid-request"
    );
    assert_eq!(
        f.store
            .settle_abandoned_transition(
                &current.credential_id,
                &record.record_id,
                "repair",
                "probe",
                EvidenceSource::ProviderStatus,
                &[settlement.clone()],
                ReconcileOutcome::Completed
            )
            .unwrap_err()
            .code,
        "invalid-request"
    );
    let result = f
        .store
        .settle_abandoned_transition(
            &current.credential_id,
            &record.record_id,
            "repair",
            "probe",
            EvidenceSource::ProviderStatus,
            &[settlement.clone()],
            ReconcileOutcome::Cancelled,
        )
        .unwrap();
    assert_eq!(result.command_type, "operation.cleanup");
    assert_eq!(
        result.result.as_ref().unwrap()["state_at_decision"],
        "cancelled"
    );
    assert_eq!(result.causal_event_ids.len(), 1);
    assert_eq!(
        f.store
            .settle_abandoned_transition(
                &current.credential_id,
                &record.record_id,
                "repair",
                "probe",
                EvidenceSource::ProviderStatus,
                &[settlement],
                ReconcileOutcome::Cancelled
            )
            .unwrap(),
        result
    );
    let inspected = f
        .store
        .inspect_transition_for_cleanup(&current.credential_id, &record.record_id)
        .unwrap();
    assert_eq!(inspected.state, OperationState::Cancelled);
    assert_eq!(inspected.effects[0].attempt, 0);
    assert!(inspected
        .effects
        .iter()
        .all(|e| e.state == EffectState::Confirmed));
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT owner_id FROM operations WHERE record_id=?1",
            [&record.record_id],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        f.ids[0]
    );
    // The repair moved no live Session.
    assert_eq!(
        crate::runtime_membership::adapters::live(&c, &f.sid)
            .unwrap()
            .session
            .topology_revision,
        1
    );
}
#[test]
fn authority_is_rechecked_after_commit_callback_and_invalid_local_scope_rolls_back() {
    let f = Fixture::new();
    f.admit("one");
    let lease = f.claim("one");
    f.store
        .advance_transition(&f.keys[0], &lease, OperationState::Committing)
        .unwrap();
    let error = f
        .store
        .commit_transition(&f.keys[0], &lease, |c, r| {
            c.execute(
                "UPDATE sessions SET topology_revision=1 WHERE id=?1",
                [&r.session_id],
            )
            .map_err(|_| Error::storage())?;
            c.execute(
                "UPDATE connections SET state='active' WHERE id='conn-carol'",
                [],
            )
            .map_err(|_| Error::storage())?;
            c.execute(
                "UPDATE participants SET active=0 WHERE participant_id=?1",
                [&f.parts[2]],
            )
            .map_err(|_| Error::storage())?;
            Ok(f.completion())
        })
        .unwrap_err();
    assert_eq!(error.code, "forbidden");
    let c = f.store.connection().unwrap();
    assert!(c
        .query_row(
            "SELECT active FROM participants WHERE participant_id=?1",
            [&f.parts[2]],
            |r| r.get::<_, bool>(0)
        )
        .unwrap());
    assert_eq!(
        c.query_row(
            "SELECT topology_revision FROM sessions WHERE id=?1",
            [&f.sid],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}
#[test]
fn credential_expiry_while_waiting_for_writer_does_not_admit_intent_or_a_receipt() {
    let f = Fixture::new();
    let expiry = crate::now() + 1;
    let short = f.store.issue(&f.ids[0], Scope::operator(), expiry).unwrap();
    let c = rusqlite::Connection::open(f.dir.path().join("state.sqlite3")).unwrap();
    c.execute_batch("BEGIN IMMEDIATE;").unwrap();
    let store = f.store.clone();
    let request = f.request("expires-under-lock");
    let key = short.id.clone();
    let worker = std::thread::spawn(move || store.admit_transition(&key, request));
    std::thread::sleep(std::time::Duration::from_millis(1100));
    c.execute_batch("COMMIT;").unwrap();
    assert_eq!(worker.join().unwrap().unwrap_err().code, "unauthorized");
    assert_eq!(
        c.query_row(
            "SELECT COUNT(*) FROM operations WHERE operation_id='expires-under-lock'",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}
#[test]
fn one_principal_business_id_cannot_execute_in_both_core_receipt_families() {
    let f = Fixture::new();
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "message-key".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("existing mutation"),
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .admit_transition(&f.keys[0], f.request("message-key"))
            .unwrap_err()
            .code,
        "conflict"
    );
    f.admit("transition-key");
    assert_eq!(
        f.store
            .execute(
                &f.keys[0],
                &Operation::Send {
                    request_id: "transition-key".into(),
                    conversation_id: f.cid.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all("must not execute")
                }
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        f.store
            .create_identity_as(
                &f.store
                    .authenticate(
                        &f.store
                            .issue(&f.ids[0], Scope::operator(), crate::now() + 600)
                            .unwrap()
                            .token
                    )
                    .unwrap(),
                "transition-key",
                "must-not-create"
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    let Outcome::History { messages, .. } = f
        .store
        .execute(
            &f.keys[0],
            &Operation::History {
                conversation_id: f.cid.clone(),
                after: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("history")
    };
    assert_eq!(messages.len(), 1);
    // Each name still answers with its one original.
    let sent = f.get("message-key");
    assert_eq!(sent.command_type, "send");
    assert_eq!(f.get("transition-key").command_type, "session.consult");
}
#[test]
fn full_journal_cannot_keep_an_old_worker_authorized_and_explicit_repair_uses_terminal_room() {
    // Ledger workers run only the movements of an earlier installation.
    crate::authority_facts::retired_history::import(full_journal_keeps_no_worker);
}
fn full_journal_keeps_no_worker() {
    let (mut f, request) = authority_tests::prior_admission();
    let record = f.get(&request.operation_id);
    let old = f.claim(&request.operation_id);
    let (events, _) = crate::tasks::budget::restore(&f.store.connection().unwrap()).unwrap();
    let limits = Limits {
        journal_events: events.max(1),
        ..Limits::default()
    };
    let tiny = Store::open(&f.dir.path().join("state.sqlite3"), limits.clone()).unwrap();
    assert_eq!(tiny.fence_transition_workers(1000).unwrap(), 1);
    assert_eq!(
        tiny.recover_transition_work(1000).unwrap_err().code,
        "capacity-exceeded"
    );
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &old, OperationState::Ready)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(tiny);
    assert_eq!(
        Store::open(&f.dir.path().join("state.sqlite3"), limits.clone())
            .err()
            .unwrap()
            .code,
        "capacity-exceeded"
    );
    let admin = Store::open_administration(f.store.path(), Limits::default()).unwrap();
    f.store = Arc::new(admin); // The simulated runtime is stopped before offline repair.
                               // The same full limit: the repair uses the room kept for the end.
    let repair = Store::open_for_recovery(&f.dir.path().join("state.sqlite3"), limits).unwrap();
    let _host = repair.session_host_for_test(); // Journal readers come from the Session owner.
    repair.load_runtime_memberships().unwrap();
    authority_tests::publish_prior_roster(&repair, &f.ids, &f.ids, &f.cid, &f.sid, 1);
    let decision = repair
        .settle_abandoned_transition(
            &f.keys[0],
            &record.record_id,
            "repair-full-journal",
            "local-unsubmitted-proof",
            EvidenceSource::LocalState,
            &[],
            ReconcileOutcome::Cancelled,
        )
        .unwrap();
    assert_eq!(
        decision.result.as_ref().unwrap()["state_at_decision"],
        "cancelled"
    );
    assert_eq!(decision.causal_event_ids.len(), 1);
    assert_eq!(
        repair
            .advance_transition(&f.keys[0], &old, OperationState::Committing)
            .unwrap_err()
            .code,
        "forbidden"
    );
}
#[test]
fn conversation_role_revision_race_prevents_an_incompatible_handoff_commit() {
    use connect_protocol::membership::*;
    let f = Fixture::new();
    let revision = f
        .store
        .membership_snapshot(&f.keys[0], &f.cid)
        .unwrap()
        .revision;
    let mut request = f.request("handoff");
    request.connection_id = Some("conn-alice".into());
    request.intent = TransitionIntent::Handoff {
        source_participant: f.parts[0].clone(),
        target_participant: f.parts[2].clone(),
        retained_connid: "conn-bob".into(),
        candidate_connid: Some("conn-carol".into()),
        outgoing: OutgoingDisposition::Leave,
        role_scope: RoleScope::Conversation,
        expected_conversation_revision: Some(revision),
    };
    f.store.admit_transition(&f.keys[0], request).unwrap();
    let lease = f.claim("handoff");
    f.store
        .execute_membership(
            &f.keys[0],
            MembershipRequest {
                operation_id: "competing-role".into(),
                conversation_id: f.cid.clone(),
                expected_revision: revision,
                change: MembershipAction::UpdateRole {
                    participant_id: f.parts[2].clone(),
                    role: "supervisor".into(),
                },
            },
        )
        .unwrap();
    assert_eq!(
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Committing)
            .unwrap_err()
            .code,
        "conflict"
    );
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT role FROM participants WHERE participant_id=?1",
            [&f.parts[2]],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "supervisor"
    );
    assert_eq!(
        c.query_row(
            "SELECT topology_revision FROM sessions WHERE id=?1",
            [&f.sid],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}
#[test]
fn protected_graph_commit_and_reconciliation_wait_for_current_delivery() {
    for reconcile in [false, true] {
        let f = Fixture::new();
        f.admit("one");
        let lease = f.claim("one");
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Ready)
            .unwrap();
        f.store
            .advance_transition(&f.keys[0], &lease, OperationState::Committing)
            .unwrap();
        let proof = if reconcile {
            f.store
                .advance_transition(&f.keys[0], &lease, OperationState::Unknown)
                .unwrap();
            Some(
                f.store
                    .record_transition_evidence(
                        &f.keys[0],
                        "one",
                        "local-proof",
                        EvidenceSource::LocalState,
                        ReconcileOutcome::Completed,
                        Some(f.completion()),
                    )
                    .unwrap(),
            )
        } else {
            None
        };
        let read = f
            .store
            .read_authority(
                &f.keys[0],
                Some(&f.cid),
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
            )
            .unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                if let Some(proof) = proof.as_ref() {
                    f.store.reconcile_transition_commit(
                        &f.keys[0],
                        "one",
                        "reconcile",
                        proof,
                        |c, r| {
                            c.execute(
                                "UPDATE sessions SET topology_revision=1 WHERE id=?1",
                                [&r.session_id],
                            )
                            .map_err(|_| Error::storage())?;
                            c.execute(
                                "UPDATE connections SET state='active' WHERE id='conn-carol'",
                                [],
                            )
                            .map_err(|_| Error::storage())?;
                            Ok(f.completion())
                        },
                    )
                } else {
                    f.commit(&lease)
                }
            });
            crate::authority_fences::test_wait_for_writer(
                &f.store,
                &crate::AuthorityScope::identity(
                    f.ids.iter().min().unwrap(),
                    crate::AuthorityMode::Write,
                )
                .unwrap(),
            );
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            drop(read);
            assert_eq!(
                worker.join().unwrap().unwrap().state,
                OperationState::Completed
            );
        });
        assert_eq!(f.get("one").result.unwrap()["session_revision"], 1);
    }
}

#[test]
fn snapshot_scope_plan_preserves_owned_operation_decision_provenance() {
    let f = Fixture::new();
    f.admit("snapshot-source");
    f.cancel("snapshot-decision", "snapshot-source");
    let items = crate::events::assert_snapshot_scope_plan_for_test(&f.store, &f.keys[0], &f.cid);
    for operation_id in ["snapshot-source", "snapshot-decision"] {
        assert!(items.iter().any(|item| matches!(item,
            connect_protocol::events::SnapshotItem::Operation(value)
                if value.operation_id == operation_id)));
    }
}

mod decision_journal;
