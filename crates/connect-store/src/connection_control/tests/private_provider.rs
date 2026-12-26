//! Controlled provider custody/content probes. These do not call Vapi or claim
//! actual provider initialization or native audio behavior.
use super::*;
use crate::changed_rows::Changed as _;
mod earlier_transcripts;
mod media_route;
mod readers;
pub(super) mod record_custody;
mod released_claims;
use crate::{
    NativeConsultationOrigin, NativeMediaOrigin, PrivateProviderApplied, PrivateProviderContext,
};
use connect_protocol::transitions::{
    EffectState, OperationAction, OperationRecord, OperationState,
};
use std::sync::Arc;
mod cancel_during_request;
mod contention;
mod session_held;
type ProviderFixture = (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    NativeConsultationOrigin,
    String,
    String,
);
/// An AI consultant with its own execution credential. Nothing is prepared.
fn fixture() -> ProviderFixture {
    let (f, sources, candidate, origin, execution) =
        consultation_audiences::unprepared_fixture(IdentityKind::Ai, false);
    let endpoint = ai_endpoint(&f, &candidate);
    (f, sources, candidate, origin, execution, endpoint)
}
/// The private audio, which the Store admits only after `delivered`.
fn established(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &NativeConsultationOrigin,
) -> crate::NativeConsultationApplied {
    consultation_audiences::establish(f, sources, candidate, origin, |_, _, _, _, _| ()).0
}
/// A private consultation with an AI: its context delivered, its audio recorded.
pub(super) fn established_fixture() -> consultation_audiences::EstablishedFixture {
    let (f, sources, candidate, origin, execution, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    delivered(&f, &context);
    let receipt = established(&f, &sources, &candidate, &origin);
    (f, sources, candidate, origin, execution, receipt)
}
fn ai_endpoint(f: &Fixture, candidate: &Arc<NativeMediaOrigin>) -> String {
    ai_endpoint_profile(f, candidate, true)
}
fn ai_endpoint_profile(f: &Fixture, candidate: &Arc<NativeMediaOrigin>, private: bool) -> String {
    let name = if private { "private" } else { "public" };
    let endpoint_id = unverified_ai_endpoint(f, candidate, 2, name, private);
    verify_endpoint(&f.store, &f.admin, &endpoint_id);
    endpoint_id
}
/// A provider endpoint of one member, which nobody has verified yet.
fn unverified_ai_endpoint(
    f: &Fixture,
    candidate: &Arc<NativeMediaOrigin>,
    owner: usize,
    name: &str,
    private: bool,
) -> String {
    // The consultant was created as an AI; no command changes a kind later.
    assert_eq!(
        f.store
            .membership_snapshot(&f.admin, &f.cid)
            .unwrap()
            .participants
            .iter()
            .find(|m| m.participant_id == candidate.participant_id())
            .unwrap()
            .kind,
        IdentityKind::Ai
    );
    let identity = f.store.revalidate(&f.keys[owner]).unwrap().identity_id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::Endpoint {
                operation_id: format!("{name}-provider-endpoint"),
                identity_id: identity,
                device: DeviceSpec {
                    id: format!("{name}-provider-device"),
                    kind: "service".into(),
                    platform: "isolated-provider-fixture".into(),
                },
                transport: EndpointTransport::VapiVoice,
                address: if name == "private" {
                    "fixture-assistant".into()
                } else {
                    format!("fixture-{name}-assistant")
                },
                capabilities: if private {
                    vec!["audio".into(), "private-consultation".into()]
                } else {
                    vec!["audio".into()]
                },
                secret_ref: Some("fixture_private_vapi_key".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    endpoint_id
}
fn fresh_fixture() -> (
    Fixture,
    Vec<Arc<NativeMediaOrigin>>,
    Arc<NativeMediaOrigin>,
    NativeConsultationOrigin,
    String,
) {
    let (f, sources, _, origin) =
        consultation_reads::fixture_with_consultant(IdentityKind::Ai, false);
    let candidate = consultation_audiences::candidate(&f, &origin);
    let endpoint = ai_endpoint(&f, &candidate);
    (f, sources, candidate, origin, endpoint)
}
fn media_plan(
    origin: &NativeConsultationOrigin,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
) -> Value {
    let (p, r, c, outside) = (
        sources[0].runtime_connection_id(),
        sources[1].runtime_connection_id(),
        candidate.runtime_connection_id(),
        sources[2].runtime_connection_id(),
    );
    json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[p,c],"receivers":{p:[c],c:[p],r:[]},"activate_muted":c,"expected_receiver_revisions":{p:1,r:1,c:2,outside:1}})
}
fn read(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &NativeConsultationOrigin,
) -> crate::NativeConsultationRead {
    unbusy(|| try_read(f, sources, candidate, origin))
}
fn try_read(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &NativeConsultationOrigin,
) -> crate::Result<crate::NativeConsultationRead> {
    f.store.try_native_consultation_scene_read(
        origin,
        &crate::ConsultationMediaOrigin::Native(sources[1].clone()),
        &[sources[0].clone(), candidate.clone()]
            .into_iter()
            .map(crate::ConsultationMediaOrigin::Native)
            .collect::<Vec<_>>(),
        &[sources[2].clone()],
        &[],
    )
}
fn prepared(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &NativeConsultationOrigin,
    endpoint: &str,
) -> PrivateProviderContext {
    unbusy(|| {
        f.store.prepare_private_provider_context(
            read(f, sources, candidate, origin),
            &f.keys[0],
            endpoint,
        )
    })
}
/// The media preparation of a consultation whose context was delivered.
fn prepared_media(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    candidate: &Arc<NativeMediaOrigin>,
    origin: &NativeConsultationOrigin,
) -> crate::NativeConsultationLease {
    unbusy(|| {
        f.store.prepare_native_consultation(
            read(f, sources, candidate, origin),
            media_plan(origin, sources, candidate),
        )
    })
    .unwrap()
}
fn state(f: &Fixture, origin: &NativeConsultationOrigin) -> OperationState {
    let action = OperationAction::Get {
        operation_id: origin.request().operation_id.clone(),
    };
    unbusy(|| f.store.execute_operation_action(&f.keys[0], action.clone())).state
}
/// The immediate reads never wait. A background publication of the last commit
/// may still hold the fence for a moment, which callers retry as busy.
fn unbusy<T>(read: impl FnMut() -> crate::Result<T>) -> T {
    settled(read).unwrap()
}
/// The first answer that is not busy.
fn settled<T>(mut read: impl FnMut() -> crate::Result<T>) -> crate::Result<T> {
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match read() {
            Err(error) if error.code == "authority-busy" && std::time::Instant::now() < until => {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            result => return result,
        }
    }
}
fn created(
    f: &Fixture,
    context: &PrivateProviderContext,
    reference: &str,
) -> crate::PrivateProviderCreated {
    let read = unbusy(|| f.store.try_private_provider_read(context));
    assert_eq!(read.assistant_id().unwrap(), "fixture-assistant");
    assert_eq!(read.secret_ref().unwrap(), "fixture_private_vapi_key");
    assert_eq!(read.json().unwrap_err().code, "not-ready");
    let mut read = Some(read);
    let attempt = unbusy(|| {
        let read = read
            .take()
            .map_or_else(|| f.store.try_private_provider_read(context), Ok)?;
        f.store
            .begin_private_provider_context(context.clone(), read)
    });
    let read = unbusy(|| f.store.try_private_provider_creation_read(&attempt));
    assert!(read.json().is_err());
    drop(read);
    let receipt = attempt.created(reference.into()).unwrap();
    f.store.record_private_provider_created(&receipt).unwrap();
    receipt
}
fn export_attempt(f: &Fixture, context: &PrivateProviderContext) -> crate::PrivateProviderExport {
    let read = unbusy(|| f.store.try_private_provider_read(context));
    assert!(read.provider_ref().is_ok());
    assert!(read.json().is_ok());
    let mut read = Some(read);
    let attempt = unbusy(|| {
        let read = read
            .take()
            .map_or_else(|| f.store.try_private_provider_read(context), Ok)?;
        f.store.begin_private_provider_export(context.clone(), read)
    });
    let read = unbusy(|| f.store.try_private_provider_export_read(&attempt));
    assert!(read.json().is_ok());
    assert!(read.provider_ref().is_ok());
    drop(read);
    attempt
}
fn delivered(f: &Fixture, context: &PrivateProviderContext) -> PrivateProviderApplied {
    let _creation = created(f, context, "actual-controlled-fresh-private-context");
    let proof = export_attempt(f, context).delivered();
    f.store.record_private_provider_delivered(&proof).unwrap();
    proof
}

#[test]
fn protected_initializer_target_is_current_original_member_metadata_without_an_idle_grant() {
    let (f, _, candidate, origin, _) = fresh_fixture();
    let view = f.store.native_consultation_target(&origin).unwrap();
    assert_eq!(
        view.identity_id,
        f.store.revalidate(&f.keys[2]).unwrap().identity_id
    );
    assert_eq!(view.participant_id, candidate.participant_id());
    assert_eq!(view.membership_epoch, 1);
    assert_eq!(view.kind, "ai");
    assert!(view.present && view.registered);
    let (other, _, _, _, _) = fresh_fixture();
    assert!(other.store.native_consultation_target(&origin).is_err());
    f.leave_session(2);
    // The Session changed under the consultation, so it gives no target now.
    assert_eq!(
        f.store
            .native_consultation_target(&origin)
            .err()
            .unwrap()
            .code,
        "conflict"
    );
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    assert!(f.store.native_consultation_target(&origin).is_err());
    assert_eq!(view.membership_epoch, 1); // The old facts cannot become a grant.
}

#[test]
fn captured_initialization_failure_records_only_an_exact_zero_io_intention() {
    for started in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let _pending = if started {
            let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
            Some(created(&f, &context, "initializer-started-provider"))
        } else {
            None
        };
        let (other, _, _, _, _) = fresh_fixture();
        assert!(other
            .store
            .fail_native_consultation_initialization(&origin, "forbidden")
            .is_err());
        assert_eq!(
            f.store
                .fail_native_consultation_initialization(&origin, "forbidden")
                .unwrap(),
            !started
        );
        let get = f
            .store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        if !started {
            assert_eq!(get.state, OperationState::Failed);
            assert!(!f
                .store
                .fail_native_consultation_initialization(&origin, "forbidden")
                .unwrap());
        } else {
            assert_ne!(get.state, OperationState::Failed);
        }
        assert!(f
            .store
            .try_native_media_read(&sources[0], Some(&sources[1]))
            .is_ok());
    }
}

#[test]
fn initialization_failure_receipt_survives_source_revocation_and_rolls_back_recording_failure() {
    let (f, _, _, origin, _) = fresh_fixture();
    let state = |key: &str| {
        f.store
            .execute_operation_action(
                key,
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap()
            .state
    };
    f.fail_native_facts();
    assert!(f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden")
        .is_err());
    assert_eq!(state(&f.keys[0]), OperationState::Accepted);
    f.restore_native_facts();
    // A second credential of the same owner reads the receipt afterwards.
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let reader = f
        .store
        .issue(&owner.identity_id, owner.scope, crate::now() + 600)
        .unwrap()
        .id;
    f.revoke_key(&f.keys[0]);
    assert!(f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden")
        .unwrap());
    assert_eq!(state(&reader), OperationState::Failed);
}

/// The consultation's owner reads its original operation.
fn original(f: &Fixture, origin: &NativeConsultationOrigin) -> OperationRecord {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            },
        )
        .unwrap()
}
fn lease_end(f: &Fixture, origin: &NativeConsultationOrigin) -> i64 {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT lease_expires_at FROM private_execution_operations WHERE record_id=?1",
            [origin.record_id()],
            |r| r.get(0),
        )
        .unwrap()
}
fn cancel(f: &Fixture, origin: &NativeConsultationOrigin, id: &str) -> Value {
    f.store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: id.into(),
                target_operation_id: origin.request().operation_id.clone(),
                reason: None,
            },
        )
        .unwrap()
        .result
        .unwrap()
}
/// The Session that admitted the consultation is over, but its record stays.
fn after_restart(f: Fixture, origin: &NativeConsultationOrigin) -> OperationRecord {
    let (key, action) = (
        f.keys[0].clone(),
        OperationAction::Get {
            operation_id: origin.request().operation_id.clone(),
        },
    );
    let next = f.restart();
    let written = || -> i64 {
        let c = next.store.connection().unwrap();
        c.query_row("SELECT count(*) FROM journal", [], |r| r.get(0))
            .unwrap()
    };
    let before = written();
    let result = next.store.execute_operation_action(&key, action).unwrap();
    // Start-up already settled it. This read decided nothing.
    assert_eq!(written(), before);
    result
}

/// The history that this consultation's private pair may read.
fn private_view(
    f: &Fixture,
    origin: &NativeConsultationOrigin,
) -> crate::Result<connect_protocol::ContextView> {
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.keys[0])?;
    let delegate = crate::identity::actor_from_connection(&c, &f.keys[2])?;
    crate::context::view_for_private_scope_at(
        &f.store,
        &c,
        &actor,
        &f.cid,
        100,
        Some(&delegate.identity_id),
        Some(&delegate),
        None,
        Some(origin.record_id()),
    )
}

#[test]
fn initialization_cancellation_settles_only_after_captured_provider_close_without_native_io() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let capture = created(&f, &context, "cancelled-initialization-instance");
    assert!(private_view(&f, &origin).is_ok());
    settled(|| f.store.native_consultation_target(&origin)).unwrap();
    let id = "cancel-before-native-initialization";
    assert_eq!(cancel(&f, &origin, id)["disposition"], "cancel_requested");
    assert!(!f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden")
        .unwrap());
    let waiting = original(&f, &origin);
    assert_eq!(waiting.state, OperationState::Preparing);
    assert!(waiting.cancel_requested);
    // The request already ended every use of the private context.
    assert_eq!(
        settled(|| f.store.try_private_provider_read(&context))
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    assert_eq!(
        settled(|| f.store.native_consultation_target(&origin))
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    assert_eq!(private_view(&f, &origin).unwrap_err().code, "forbidden");
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    assert!(f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden")
        .unwrap());
    let result = original(&f, &origin);
    assert_eq!(result.state, OperationState::Cancelled);
    assert!(result.cancel_requested);
    assert_eq!(result.problem.as_ref().unwrap()["code"], "cancelled");
    assert!(!f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden")
        .unwrap());
    // A repeated request returns its first answer and changes nothing.
    assert_eq!(cancel(&f, &origin, id)["disposition"], "cancel_requested");
    assert_eq!(original(&f, &origin), result);
    assert_eq!(f.count("issued_native_consultations"), 0);
    assert_eq!(after_restart(f, &origin), result);
}

#[test]
fn a_provider_closed_before_the_cancellation_leaves_nothing_uncertain() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let capture = created(&f, &context, "closed-before-cancellation");
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    assert_eq!(
        cancel(&f, &origin, "cancel-after-close")["disposition"],
        "cancelled_before_commit"
    );
    let result = original(&f, &origin);
    assert_eq!(result.state, OperationState::Cancelled);
    assert_eq!(after_restart(f, &origin), result);
}

#[test]
fn an_unconfirmed_provider_end_stays_unknown_even_after_a_later_close() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    assert!(!f
        .store
        .abandon_native_consultation_initialization(&origin)
        .unwrap());
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let capture = created(&f, &context, "never-confirmed-instance");
    cancel(&f, &origin, "cancel-unconfirmed");
    // A second request finds the first one and gains no second abort.
    assert_eq!(
        cancel(&f, &origin, "cancel-again")["disposition"],
        "cancel_requested"
    );
    assert!(f
        .store
        .abandon_native_consultation_initialization(&origin)
        .unwrap());
    let result = original(&f, &origin);
    assert_eq!(result.state, OperationState::Unknown);
    assert!(!f
        .store
        .abandon_native_consultation_initialization(&origin)
        .unwrap());
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    let _ = f
        .store
        .fail_native_consultation_initialization(&origin, "forbidden");
    assert_eq!(
        cancel(&f, &origin, "cancel-after-unknown")["disposition"],
        "reconciliation_required"
    );
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    assert_eq!(after_restart(f, &origin).state, OperationState::Unknown);
}

#[test]
fn an_unconfirmed_creation_stays_unknown_after_its_instance_is_found_and_closed() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let attempt = f
        .store
        .begin_private_provider_context(context, read)
        .unwrap();
    f.store.private_provider_uncertain(&attempt).unwrap();
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    let capture = attempt.created("found-after-uncertainty".into()).unwrap();
    f.store.record_private_provider_created(&capture).unwrap();
    f.store
        .record_private_provider_created_closed(&capture)
        .unwrap();
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
    assert_eq!(
        cancel(&f, &origin, "cancel-found-instance")["disposition"],
        "reconciliation_required"
    );
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
}

#[test]
fn a_cancelled_creation_nobody_reported_is_settled_unknown_at_its_limit() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = unbusy(|| f.store.try_private_provider_read(&context));
    let attempt = f
        .store
        .begin_private_provider_context(context, read)
        .unwrap();
    cancel(&f, &origin, "cancel-unreported");
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    assert_eq!(f.store.recover_transition_work(10).unwrap(), 0);
    let journal = f.count("journal");
    {
        let _clock = crate::test_clock::Clock::at(attempt.expires_at() + 1);
        assert!(f.store.recover_transition_work(10).unwrap() > 0);
    }
    assert!(f.count("journal") > journal);
    assert_eq!(original(&f, &origin).state, OperationState::Unknown);
}

#[test]
fn a_restart_during_cancellation_uses_only_a_close_recorded_before_it() {
    for closed in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let capture = created(&f, &context, "instance-at-restart");
        cancel(&f, &origin, "cancel-before-restart");
        if closed {
            f.store
                .record_private_provider_created_closed(&capture)
                .unwrap();
        }
        // The journaled close settles the original in the same commit.
        assert_eq!(
            original(&f, &origin).state,
            if closed {
                OperationState::Cancelled
            } else {
                OperationState::Preparing
            }
        );
        let result = after_restart(f, &origin);
        assert!(result.cancel_requested);
        assert_eq!(
            result.state,
            if closed {
                OperationState::Cancelled
            } else {
                OperationState::Unknown
            }
        );
    }
}

#[test]
fn stopped_native_preparation_keeps_provider_uncertainty_until_actual_captured_termination() {
    for started in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let receipt = delivered(&f, &context);
        let lease = prepared_media(&f, &sources, &candidate, &origin);
        let proof = lease.preparation();
        if started {
            let read = f.store.native_consultation_attempt_read(&lease).unwrap();
            let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
            drop(read);
            f.store.native_consultation_uncertain(attempt).unwrap();
        }
        assert_eq!(
            f.store
                .settle_native_consultation_preparation(&proof)
                .unwrap(),
            !started
        );
        let get = || {
            f.store
                .execute_operation_action(
                    &f.keys[0],
                    OperationAction::Get {
                        operation_id: origin.request().operation_id.clone(),
                    },
                )
                .unwrap()
        };
        // The provider still exists and its owner still reports its end, so a
        // stopped preparation decides nothing. A possible switch does.
        assert_eq!(
            get().state,
            if started {
                OperationState::Unknown
            } else {
                OperationState::Preparing
            }
        );
        if !started {
            assert_eq!(get().effects[0].state, EffectState::Cancelled);
            assert_eq!(f.store.recover_transition_work(10).unwrap(), 0);
            assert!(f
                .store
                .try_native_media_read(&sources[0], Some(&sources[1]))
                .is_ok());
            // Nothing new may use the private context.
            assert_eq!(
                settled(|| f.store.native_consultation_target(&origin))
                    .err()
                    .unwrap()
                    .code,
                "forbidden"
            );
            assert_eq!(private_view(&f, &origin).unwrap_err().code, "forbidden");
        }
        f.store.record_private_provider_closed(&receipt).unwrap();
        let ended = get();
        if started {
            assert_eq!(ended.state, OperationState::Unknown);
            assert!(f
                .store
                .try_native_media_read(&sources[0], Some(&sources[1]))
                .is_err());
        } else {
            assert_eq!(ended.state, OperationState::Failed);
            assert_eq!(
                ended.problem.unwrap()["code"],
                "native-consultation-preflight-stopped"
            );
        }
        assert!(!f
            .store
            .settle_native_consultation_preparation(&proof)
            .unwrap());
    }
}

#[test]
fn expired_unstarted_native_preparation_waits_for_its_provider_to_report_its_end() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let _lease = prepared_media(&f, &sources, &candidate, &origin);
    // The worker's lease ends. Nobody renewed it.
    let expired = lease_end(&f, &origin);
    let _clock = crate::test_clock::Clock::at(expired);
    let get = || {
        f.store
            .execute_operation_action(
                &f.keys[0],
                OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap()
    };
    let pending = get();
    assert_eq!(pending.state, OperationState::Preparing);
    assert_eq!(
        pending.effects[0].state,
        connect_protocol::transitions::EffectState::Cancelled
    );
    assert!(f
        .store
        .try_native_media_read(&sources[0], Some(&sources[1]))
        .is_ok());
    f.store.record_private_provider_closed(&receipt).unwrap();
    assert_eq!(get().state, OperationState::Failed);
}

#[test]
fn a_cancelled_unstarted_preparation_settles_on_its_providers_end() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let lease = prepared_media(&f, &sources, &candidate, &origin);
    let decision = cancel(&f, &origin, "cancel-prepared");
    assert_eq!(decision["disposition"], "cancel_requested");
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    // The prepared switch can no longer be submitted.
    assert!(f.store.native_consultation_attempt_read(&lease).is_err());
    f.store.record_private_provider_closed(&receipt).unwrap();
    assert_eq!(original(&f, &origin).state, OperationState::Cancelled);
}

#[test]
fn the_providers_owner_does_not_decide_a_submitted_switch() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _receipt = delivered(&f, &context);
    let lease = prepared_media(&f, &sources, &candidate, &origin);
    let read = f.store.native_consultation_attempt_read(&lease).unwrap();
    let (attempt, read) = f.store.begin_native_consultation(lease, read).unwrap();
    drop(read);
    cancel(&f, &origin, "cancel-submitted");
    // The switch can still be reported, whatever became of the provider.
    assert!(!f
        .store
        .abandon_native_consultation_initialization(&origin)
        .unwrap());
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    f.store.native_consultation_uncertain(attempt).unwrap();
}

#[test]
fn a_cancelled_consultation_admits_no_private_connection_while_its_provider_ends() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _capture = created(&f, &context, "ending-while-offered");
    let mut intent = f.request(2, "late-private").intent;
    intent.session_id = origin.request().session_id.clone();
    let digest = {
        let c = f.store.connection().unwrap();
        crate::runtime_membership::topology::attempts::control::parent(&c, origin.record_id())
            .unwrap()
            .unwrap()
            .progress
            .original_digest
    };
    // Every offer for the private leg first asks for its open consultation.
    let parent = || {
        settled(|| {
            crate::connection_control::private_consultation::session::current_parent(
                &f.store,
                origin.record_id(),
                &digest,
                &f.keys[0],
                &intent,
            )
            .map(|_| ())
        })
    };
    parent().unwrap();
    cancel(&f, &origin, "cancel-before-offer");
    assert_eq!(original(&f, &origin).state, OperationState::Preparing);
    assert_eq!(parent().unwrap_err().code, "forbidden");
}

#[test]
fn private_provider_context_requires_current_private_source_and_verified_ai_destination_before_reservation(
) {
    for refusal in [
        "remote-owner",
        "wrong-endpoint",
        "other-owner-endpoint",
        "unverified",
        "revoked-endpoint",
        "context-permission",
        "delegate-permission",
        "public-provider-profile",
    ] {
        let (f, sources, candidate, origin, _, endpoint) = fixture();
        let mut key = f.keys[0].clone();
        let mut target = endpoint.clone();
        match refusal {
            "remote-owner" => key = f.keys[1].clone(),
            "wrong-endpoint" => target = f.endpoints[1].clone(),
            "other-owner-endpoint" => {
                target = unverified_ai_endpoint(&f, &candidate, 0, "other-owner", true);
                verify_endpoint(&f.store, &f.admin, &target);
            }
            "public-provider-profile" => {
                target = ai_endpoint_profile(&f, &candidate, false);
            }
            "unverified" => {
                target = unverified_ai_endpoint(&f, &candidate, 2, "unverified", true);
            }
            "revoked-endpoint" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-private-provider".into(),
                            endpoint_id: endpoint.clone(),
                            expected_revision: 1,
                        },
                    )
                    .unwrap();
            }
            "context-permission" => {
                let actor = f.store.revalidate(&key).unwrap();
                let mut scope = actor.scope;
                scope.operations.retain(|p| p != "context_view");
                key = f
                    .store
                    .issue(&actor.identity_id, scope, crate::now() + 600)
                    .unwrap()
                    .id;
            }
            "delegate-permission" => f.drop_operation(&f.keys[2], "context_view"),
            _ => unreachable!(),
        }
        assert!(
            f.store
                .prepare_private_provider_context(
                    read(&f, &sources, &candidate, &origin),
                    &key,
                    &target
                )
                .is_err(),
            "{refusal}"
        );
        assert_eq!(f.count("issued_private_context_deliveries"), 0);
        assert_eq!(f.count("issued_private_provider_contexts"), 0);
    }
}
#[test]
fn private_provider_exact_selection_and_one_attempt_cannot_complete_through_generic_context_api() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "shared-memory".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "authorized shared history",
                ),
            },
        )
        .unwrap();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    assert!(f
        .store
        .finish_context_delivery(
            context.delivery_id(),
            "delivered",
            Some("forged-public-memory")
        )
        .is_err());
    let read = f.store.try_private_provider_read(&context).unwrap();
    assert!(read.json().is_err());
    assert!(!format!("{read:?}").contains("authorized shared history"));
    let duplicate = f.store.try_private_provider_read(&context).unwrap();
    assert_eq!(
        f.store
            .begin_private_provider_context(context.clone(), read)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(duplicate);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    let duplicate = f
        .store
        .try_private_provider_creation_read(&attempt)
        .unwrap();
    assert!(f
        .store
        .begin_private_provider_context(context.clone(), duplicate)
        .is_err());
    assert!(f.store.try_private_provider_read(&context).is_err());
    let creation = attempt.created("fresh-private-memory".into()).unwrap();
    f.store.record_private_provider_created(&creation).unwrap();
    f.store.record_private_provider_created(&creation).unwrap();
    let read = f.store.try_private_provider_read(&context).unwrap();
    assert!(read.json().unwrap().contains("authorized shared history"));
    assert_eq!(read.provider_ref().unwrap(), "fresh-private-memory");
    let duplicate = f.store.try_private_provider_read(&context).unwrap();
    assert_eq!(
        f.store
            .begin_private_provider_export(context.clone(), read)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(duplicate);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let export = f
        .store
        .begin_private_provider_export(context.clone(), read)
        .unwrap();
    let duplicate = f.store.try_private_provider_export_read(&export).unwrap();
    assert!(f
        .store
        .begin_private_provider_export(context.clone(), duplicate)
        .is_err());
    assert!(f.store.try_private_provider_read(&context).is_err());
    let receipt = export.delivered();
    f.store.record_private_provider_delivered(&receipt).unwrap();
    f.store.record_private_provider_delivered(&receipt).unwrap();
    let c = f.store.connection().unwrap();
    let audience: String = c
        .query_row(
            "SELECT audience_json FROM issued_private_provider_contexts WHERE delivery_id=?1",
            [context.delivery_id()],
            |r| r.get(0),
        )
        .unwrap();
    let audience: Value = serde_json::from_str(&audience).unwrap();
    let audience = audience
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member[1].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    assert_eq!(audience.len(), 2);
    assert!(audience.contains(&f.pids[0]));
    assert!(audience.contains(&f.pids[2]));
    assert!(!audience.contains(&f.pids[1]));
}

/// The participants whose own delivery address the committed transcript has.
fn transcript_recipients(c: &rusqlite::Connection, message: &str) -> Vec<String> {
    c.prepare(
        "SELECT a.value->>'$.participant' FROM durable_journal_facts f
           JOIN durable_journal_deliveries d ON d.seq=f.seq
           JOIN json_each(CAST(f.body AS TEXT),'$.change.recipients') a
             ON a.value->>'$.principal'=d.recipient_k AND a.value->>'$.epoch'=d.membership_epoch
          WHERE f.subject_kind=?1 AND json_extract(CAST(f.body AS TEXT),'$.change.message')=?2",
    )
    .unwrap()
    .query_map(
        params![connect_durable::session_journal::SUBJECT_MESSAGE, message],
        |r| r.get(0),
    )
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

#[test]
fn private_provider_final_transcripts_keep_original_audience_and_never_enter_public_provider_memory(
) {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    assert!(f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "interim",
            "user",
            "partial",
            "not-final"
        )
        .unwrap()
        .is_none());
    thread_local! {
        static APPENDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        // One immutable fact, whoever it is addressed to, is one append.
        if sql
            .trim_start()
            .starts_with("INSERT INTO durable_journal_facts ")
        {
            APPENDS.set(APPENDS.get() + 1);
        }
    }
    APPENDS.set(0);
    f.store.connection().unwrap().trace(Some(trace));
    let message = f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "transcript-1",
            "user",
            "final",
            "private user marker",
        )
        .unwrap()
        .unwrap();
    assert_eq!(APPENDS.get(), 1, "both private recipients share one append");
    assert_eq!(
        f.store
            .record_private_provider_transcript(
                &context,
                &receipt,
                "transcript-1",
                "user",
                "final",
                "private user marker"
            )
            .unwrap()
            .unwrap(),
        message
    );
    {
        let mut c = f.store.connection().unwrap();
        c.trace(None);
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::watch(&mut c);
        assert_eq!(APPENDS.get(), 1, "a replay must not journal twice");
        // Read who the committed fact was really delivered to.
        let recipients = transcript_recipients(&c, &message.id);
        assert_eq!(recipients.len(), 2);
        assert!(recipients.contains(&f.pids[0]));
        assert!(recipients.contains(&f.pids[2]));
    }
    assert_eq!(
        f.store
            .record_private_provider_transcript(
                &context,
                &receipt,
                "transcript-1",
                "user",
                "final",
                "changed marker"
            )
            .unwrap_err()
            .code,
        "conflict"
    );
    let response = f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "transcript-2",
            "assistant",
            "final",
            "private assistant marker",
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        response.sender,
        f.store.revalidate(&f.keys[2]).unwrap().identity_id
    );
    assert_eq!(message.audience.len(), 2);
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let ai = f.store.revalidate(&f.keys[2]).unwrap();
    let remote = f.store.revalidate(&f.keys[1]).unwrap();
    let c = f.store.connection().unwrap();
    assert!(crate::audience::visible(
        &c,
        &owner,
        &f.cid,
        connect_protocol::membership::ContentKind::Message,
        &message.id
    )
    .unwrap());
    assert!(!crate::audience::visible(
        &c,
        &remote,
        &f.cid,
        connect_protocol::membership::ContentKind::Message,
        &message.id
    )
    .unwrap());
    let public = crate::context::view_for_scope(
        &f.store,
        &c,
        &owner,
        &f.cid,
        1000,
        Some(&ai.identity_id),
        Some(&ai),
    )
    .unwrap();
    assert!(!serde_json::to_string(&public)
        .unwrap()
        .contains("private user marker"));
    assert!(!serde_json::to_string(&public)
        .unwrap()
        .contains("private assistant marker"));
    let private = crate::context::view_for_private_scope_at(
        &f.store,
        &c,
        &owner,
        &f.cid,
        1000,
        Some(&ai.identity_id),
        Some(&ai),
        None,
        Some(origin.record_id()),
    )
    .unwrap();
    assert!(serde_json::to_string(&private)
        .unwrap()
        .contains("private user marker"));
    let ordinary =
        crate::context::view_for_scope(&f.store, &c, &owner, &f.cid, 1000, None, None).unwrap();
    assert!(serde_json::to_string(&ordinary)
        .unwrap()
        .contains("private user marker"));
    for item in private.items.iter().filter(|i| i.source_id == message.id) {
        assert!(crate::context::authorize_export_event(
            &c,
            &owner,
            &ai.identity_id,
            Some(&ai),
            &f.cid,
            item.sequence
        )
        .is_err());
    }
}
#[test]
fn private_provider_captured_delivery_survives_revocation_but_cannot_authorize_new_transcripts() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _creation = created(&f, &context, "captured-before-revocation");
    let receipt = export_attempt(&f, &context).delivered();
    let messages = f.count("messages");
    f.revoke_key(&f.keys[0]);
    f.store.record_private_provider_delivered(&receipt).unwrap();
    assert!(f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "late",
            "user",
            "final",
            "must not publish"
        )
        .is_err());
    // The one private source is the original delivery, without a transcript.
    assert_eq!(f.count("issued_private_context_deliveries"), 1);
    assert_eq!(f.count("messages"), messages);
}

#[test]
fn private_provider_uncertainty_reserves_the_original_context_and_never_reexports() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    f.store.private_provider_uncertain(&attempt).unwrap();
    assert!(f.store.try_private_provider_read(&context).is_err());
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT state FROM issued_private_context_deliveries WHERE id=?1",
                [context.delivery_id()],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "uncertain"
    );
}

#[test]
fn private_ai_completion_requires_independent_context_and_decoded_audio_then_follows_current_physical_grants(
) {
    let (f, sources, candidate, origin, execution, endpoint) = fixture();
    let refused = || {
        f.store
            .prepare_native_consultation(
                read(&f, &sources, &candidate, &origin),
                media_plan(&origin, &sources, &candidate),
            )
            .unwrap_err()
            .code
    };
    assert_eq!(refused(), "not-ready");
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    assert_eq!(refused(), "not-ready");
    let proof = delivered(&f, &context);
    let native_receipt = established(&f, &sources, &candidate, &origin);
    // The context alone completes nothing before the AI's audio is decoded.
    assert_eq!(
        f.store
            .complete_native_consultation(&native_receipt)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(f.count("confirmed_private_lifetimes"), 0);
    f.store
        .record_native_consultation_decoded(&native_receipt)
        .unwrap();
    let completed = f
        .store
        .complete_native_consultation(&native_receipt)
        .unwrap()
        .unwrap();
    assert_eq!(
        completed.state,
        connect_protocol::transitions::OperationState::Completed
    );
    let operator = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&operator, &execution).unwrap();
    let transcript = f
        .store
        .record_private_provider_transcript(
            &context,
            &proof,
            "after-source-revocation",
            "assistant",
            "final",
            "private established provider",
        )
        .unwrap()
        .unwrap();
    assert_eq!(transcript.audience.len(), 2);
    f.store.revoke(&operator, &f.keys[2]).unwrap();
    assert!(f
        .store
        .record_private_provider_transcript(
            &context,
            &proof,
            "after-native-revocation",
            "assistant",
            "final",
            "must not publish"
        )
        .is_err());
}

#[test]
fn private_provider_context_precedes_native_ai_audience_attempt_and_cancellation_preserves_uncertainty(
) {
    for started in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let before = f.count("operation_effects");
        assert_eq!(
            f.store
                .prepare_native_consultation(
                    read(&f, &sources, &candidate, &origin),
                    media_plan(&origin, &sources, &candidate)
                )
                .unwrap_err()
                .code,
            "not-ready"
        );
        assert_eq!(f.count("operation_effects"), before);
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let attempt = if started {
            let read = f.store.try_private_provider_read(&context).unwrap();
            let attempt = f
                .store
                .begin_private_provider_context(context.clone(), read)
                .unwrap();
            Some(attempt)
        } else {
            None
        };
        assert!(f
            .store
            .claim_transition(&f.admin, &origin.request().operation_id, 60)
            .unwrap()
            .is_none());
        assert_eq!(
            f.store
                .claim_transition_cleanup(&f.admin, &origin.request().operation_id, 60)
                .unwrap_err()
                .code,
            "reconciliation-required"
        );
        f.store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Cancel {
                    operation_id: "cancel-private-provider".into(),
                    target_operation_id: origin.request().operation_id.clone(),
                    reason: None,
                },
            )
            .unwrap();
        let state = f
            .store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        assert_eq!(
            state.state,
            if started {
                connect_protocol::transitions::OperationState::Preparing
            } else {
                connect_protocol::transitions::OperationState::Cancelled
            }
        );
        assert!(state.cancel_requested);
        assert!(f.store.try_private_provider_read(&context).is_err());
        if let Some(attempt) = attempt {
            let capture = attempt
                .created("late-controlled-initialization".into())
                .unwrap();
            f.store.record_private_provider_created(&capture).unwrap();
            assert!(f.store.try_private_provider_read(&context).is_err());
            f.store
                .record_private_provider_created_closed(&capture)
                .unwrap();
            f.store
                .record_private_provider_created_closed(&capture)
                .unwrap();
            f.store
                .execute_operation_action(
                    &f.keys[0],
                    connect_protocol::transitions::OperationAction::Cancel {
                        operation_id: "settle-closed-private-provider".into(),
                        target_operation_id: origin.request().operation_id.clone(),
                        reason: None,
                    },
                )
                .unwrap();
            let settled = f
                .store
                .execute_operation_action(
                    &f.keys[0],
                    connect_protocol::transitions::OperationAction::Get {
                        operation_id: origin.request().operation_id.clone(),
                    },
                )
                .unwrap();
            assert_eq!(
                settled.state,
                connect_protocol::transitions::OperationState::Cancelled
            );
        }
    }
}
#[test]
fn private_provider_confirmed_initialization_allows_one_native_ai_preparation() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let lease = prepared_media(&f, &sources, &candidate, &origin);
    assert_eq!(lease.record_id(), origin.record_id());
    f.store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "pre-media",
            "assistant",
            "final",
            "private configured provider",
        )
        .unwrap();
    let held = f.store.native_consultation_attempt_read(&lease).unwrap();
    assert_eq!(
        f.store
            .record_private_provider_closed(&receipt)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(held);
    f.store.record_private_provider_closed(&receipt).unwrap();
    assert!(f.store.native_consultation_attempt_read(&lease).is_err());
    assert!(f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "closed",
            "assistant",
            "final",
            "must not publish"
        )
        .is_err());
}

#[test]
fn private_provider_context_source_loss_recovery_distinguishes_unstarted_from_possible_creation() {
    for started in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        if started {
            let read = f.store.try_private_provider_read(&context).unwrap();
            let attempt = f
                .store
                .begin_private_provider_context(context, read)
                .unwrap();
            drop(attempt);
        }
        let operator = f.store.revalidate(&f.admin).unwrap();
        f.store.revoke(&operator, &f.keys[2]).unwrap();
        let status = f
            .store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        if started {
            // The provider may be created. Its owner still has to report that.
            assert_eq!(status.state, OperationState::Preparing);
            // A status check now needs no writer, so running audio cannot refuse it.
            let packet = f.store.try_native_media_read(&sources[1], None).unwrap();
            let action = OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            };
            let again = f
                .store
                .execute_operation_action(&f.keys[0], action)
                .unwrap();
            assert_eq!(again, status);
            drop(packet);
            assert!(!f
                .store
                .fail_native_consultation_initialization(&origin, "gave-up")
                .unwrap());
            assert!(f
                .store
                .abandon_native_consultation_initialization(&origin)
                .unwrap());
            assert_eq!(state(&f, &origin), OperationState::Unknown);
        } else {
            assert_eq!(status.state, OperationState::Failed);
        }
        assert_eq!(f.count("native_consultation_attempts"), 0);
    }
}
#[test]
fn private_provider_capture_rolls_back_recording_failure_then_records_exact_result_once() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _creation = created(&f, &context, "captured-controlled-context");
    let receipt = export_attempt(&f, &context).delivered();
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER fixture_private_provider_capture BEFORE INSERT ON durable_journal_facts
              WHEN NEW.subject_kind={}
              BEGIN SELECT RAISE(ABORT,'fixture context record unavailable'); END;",
            connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION
        ))
        .unwrap();
    assert!(f.store.record_private_provider_delivered(&receipt).is_err());
    {
        let c = f.store.connection().unwrap();
        assert!(c
            .query_row(
                "SELECT delivered_at FROM issued_private_provider_contexts WHERE delivery_id=?1",
                [context.delivery_id()],
                |r| r.get::<_, Option<i64>>(0)
            )
            .unwrap()
            .is_none());
        c.execute_batch("DROP TRIGGER fixture_private_provider_capture")
            .unwrap();
    }
    f.store.record_private_provider_delivered(&receipt).unwrap();
    f.store.record_private_provider_delivered(&receipt).unwrap();
    assert!(f.store.try_private_provider_read(&context).is_err());
}

#[test]
fn private_provider_current_export_reader_blocks_revocation_then_releases_it_without_idle_grants() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _creation = created(&f, &context, "before-export-writer-ordering");
    let read = f.store.try_private_provider_read(&context).unwrap();
    let f = Arc::new(f);
    let operator = f.store.revalidate(&f.admin).unwrap();
    let (started, ready) = std::sync::mpsc::channel();
    let (sender, result) = std::sync::mpsc::channel();
    let worker = f.clone();
    let thread = std::thread::spawn(move || {
        started.send(()).unwrap();
        sender
            .send(worker.store.revoke(&operator, &worker.keys[0]))
            .unwrap();
    });
    ready
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    assert!(result
        .recv_timeout(std::time::Duration::from_millis(60))
        .is_err());
    assert!(read.current());
    drop(read);
    result
        .recv_timeout(std::time::Duration::from_secs(3))
        .unwrap()
        .unwrap();
    thread.join().unwrap();
    assert!(f.store.try_private_provider_read(&context).is_err());
}

/// An ordinary Session's context, delivered to a public provider memory.
fn public_delivery(f: &Fixture, reference: &str) -> String {
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionInvite {
                request_id: "public-session".into(),
                conversation_id: f.cid.clone(),
                participant_id: f.store.revalidate(&f.keys[1]).unwrap().identity_id,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("invited Session")
    };
    f.store
        .execute(
            &f.keys[1],
            &Operation::SessionAccept {
                request_id: "accept-public-session".into(),
                conversation_id: f.cid.clone(),
                session_id: session.id.clone(),
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: "public-memory-source".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("public history"),
            },
        )
        .unwrap();
    let view = f
        .store
        .context_for_session(&f.keys[0], &session.id)
        .unwrap();
    let id = f
        .store
        .begin_context_delivery(&f.keys[0], &session.id, "vapi", &view)
        .unwrap();
    f.store
        .finish_context_delivery(&id, "delivered", Some(reference))
        .unwrap();
    id
}
#[test]
fn private_provider_reused_public_memory_refuses_before_private_json_is_exportable() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let public = public_delivery(&f, "public-memory");
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    assert!(read.json().is_err());
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    let creation = attempt.created("public-memory".into()).unwrap();
    assert_eq!(
        f.store
            .record_private_provider_created(&creation)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(f.store.try_private_provider_read(&context).is_err());
    assert!(f
        .store
        .record_private_provider_created_closed(&creation)
        .is_err());
    f.store
        .private_provider_created_uncertain(&creation)
        .unwrap();
    f.store
        .private_provider_created_uncertain(&creation)
        .unwrap();
    let Outcome::ContextDeliveries(page) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::ContextDeliveries {
                conversation_id: f.cid.clone(),
                before: None,
                limit: 100,
            },
        )
        .unwrap()
    else {
        panic!("receipts")
    };
    let kept = page.deliveries.iter().find(|d| d.id == public).unwrap();
    assert_eq!(kept.state, "delivered");
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT export_started FROM issued_private_provider_contexts WHERE delivery_id=?1",
            [context.delivery_id()],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
}
#[test]
fn private_provider_late_export_ack_records_only_the_original_reserved_instance_after_uncertainty()
{
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _creation = created(&f, &context, "one-fresh-private-instance");
    let export = export_attempt(&f, &context);
    f.store.private_provider_export_uncertain(&export).unwrap();
    assert!(f.store.try_private_provider_read(&context).is_err());
    let receipt = export.delivered();
    f.store.record_private_provider_delivered(&receipt).unwrap();
    f.store.record_private_provider_delivered(&receipt).unwrap();
    assert!(f.store.try_private_provider_read(&context).is_err());
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT provider_ref FROM issued_private_context_deliveries WHERE id=?1",
            [context.delivery_id()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "one-fresh-private-instance"
    );
}

#[test]
fn private_provider_lost_creation_worker_expires_as_uncertain_without_repeating_creation() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let expires = read.expires_at();
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    drop(attempt);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT creation_expires_at FROM issued_private_provider_contexts WHERE delivery_id=?1",
                [context.delivery_id()],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        expires
    );
    while crate::now() <= expires {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let record = f
        .store
        .execute_operation_action(
            &f.keys[0],
            connect_protocol::transitions::OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(
        record.state,
        connect_protocol::transitions::OperationState::Unknown
    );
    assert!(f.store.try_private_provider_read(&context).is_err());
    assert_eq!(f.count("native_consultation_attempts"), 0);
}

#[test]
fn native_consultation_cannot_turn_an_existing_public_context_into_a_private_attempt() {
    let (f, sources, _, origin) =
        consultation_reads::fixture_with_consultant(IdentityKind::Ai, false);
    let before = f.count("operation_effects");
    let read = f
        .store
        .try_native_consultation_read(
            &origin,
            &sources[1],
            &[sources[0].clone(), sources[2].clone()],
        )
        .unwrap();
    let (p, r, c) = (
        sources[0].runtime_connection_id(),
        sources[1].runtime_connection_id(),
        sources[2].runtime_connection_id(),
    );
    let plan = json!({"operation_id":origin.record_id(),"audience_revision":0,"private_connections":[p,c],"receivers":{p:[c],c:[p],r:[]},"activate_muted":c,"expected_receiver_revisions":{p:1,r:1,c:1}});
    assert_eq!(
        f.store
            .prepare_native_consultation(read, plan)
            .unwrap_err()
            .code,
        "not-ready"
    );
    assert_eq!(f.count("operation_effects"), before);
    assert_eq!(f.count("native_consultation_attempts"), 0);
}

#[test]
fn private_provider_changed_session_revision_settles_stopped_preparation_without_claiming_provider_cleanup(
) {
    for started in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        if started {
            let read = f.store.try_private_provider_read(&context).unwrap();
            let attempt = f
                .store
                .begin_private_provider_context(context.clone(), read)
                .unwrap();
            drop(attempt);
        }
        // The Session moves past the revision this consultation was admitted at.
        f.session_control(
            0,
            "unrelated-role",
            origin.request().expected_revision,
            Action::Role {
                participant_id: f.pids[3].clone(),
                role: "observer".into(),
            },
        )
        .unwrap();
        let status = f
            .store
            .execute_operation_action(
                &f.keys[0],
                connect_protocol::transitions::OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                },
            )
            .unwrap();
        if started {
            // The provider may be created. Its owner still has to report that.
            assert_eq!(status.state, OperationState::Preparing);
            assert!(!f
                .store
                .fail_native_consultation_initialization(&origin, "gave-up")
                .unwrap());
            assert!(f
                .store
                .abandon_native_consultation_initialization(&origin)
                .unwrap());
            assert_eq!(state(&f, &origin), OperationState::Unknown);
        } else {
            assert_eq!(status.state, OperationState::Failed);
        }
        assert!(f.store.try_private_provider_read(&context).is_err());
        assert_eq!(f.count("native_consultation_attempts"), 0);
    }
}

fn ready_named(f: &Fixture, actor: usize, name: &str) -> Arc<NativeMediaOrigin> {
    let request = if actor < 3 {
        crate::PeerAuthorityRequest {
            credentials: vec![f.keys[actor].clone()],
            device: crate::PeerDeviceClaim {
                id: format!("device-{actor}"),
                kind: "desktop".into(),
                platform: "isolated-store-fixture".into(),
            },
            key_id: format!("native-key-{actor}"),
            algorithm: "EdDSA".into(),
            command: crate::PeerCommand::NativeConnectionOffer(f.request(actor, name).intent),
        }
    } else {
        f.native_request_for(actor, 600, name)
    };
    f.observed_offer(actor, &request).1
}
#[test]
fn a_fresh_private_context_recalls_authorized_private_history_without_exporting_it_to_public_memory(
) {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let native_receipt = established(&f, &sources, &candidate, &origin);
    f.store
        .record_native_consultation_decoded(&native_receipt)
        .unwrap();
    unbusy(|| f.store.complete_native_consultation(&native_receipt)).unwrap();
    let transcript = f
        .store
        .record_private_provider_transcript(
            &context,
            &receipt,
            "old-private-history",
            "user",
            "final",
            "earlier authorized private decision",
        )
        .unwrap()
        .unwrap();
    let primary = ready_named(&f, 0, "another-primary");
    let remote = ready_named(&f, 3, "another-remote");
    let command = connect_protocol::transitions::TransitionCommand {
        operation_id: "another-private-context".into(),
        conversation_id: f.cid.clone(),
        session_id: "session".into(),
        connection_id: Some(primary.connection_id().into()),
        expected_revision: 4,
        intent: connect_protocol::transitions::TransitionIntent::Consult {
            retained_connid: remote.connection_id().into(),
            private_participants: vec![f.pids[0].clone(), f.pids[2].clone()],
            hold_treatment: connect_protocol::transitions::HoldTreatment::Silence,
        },
        payload_extensions: Default::default(),
    };
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let next = f
        .store
        .native_consultation_origin(&f.keys[0], command)
        .unwrap();
    let next_candidate =
        consultation_audiences::candidate_named(&f, &next, "another-private-candidate");
    let outside = [
        sources[0].clone(),
        sources[1].clone(),
        sources[2].clone(),
        candidate.clone(),
    ];
    let scene = || {
        f.store.try_native_consultation_scene_read(
            &next,
            &crate::ConsultationMediaOrigin::Native(remote.clone()),
            &[primary.clone(), next_candidate.clone()]
                .into_iter()
                .map(crate::ConsultationMediaOrigin::Native)
                .collect::<Vec<_>>(),
            &outside,
            &[],
        )
    };
    let read = unbusy(scene);
    assert!(read
        .media(candidate.connection_id(), Some(sources[0].connection_id()))
        .is_some());
    assert!(read
        .media(
            next_candidate.connection_id(),
            Some(sources[0].connection_id())
        )
        .is_none());
    assert!(read
        .media(sources[2].connection_id(), Some(sources[0].connection_id()))
        .is_none());
    drop(read);
    let next_context = unbusy(|| {
        f.store
            .prepare_private_provider_context(scene()?, &f.keys[0], &endpoint)
    });
    let _creation = created(&f, &next_context, "another-actual-fresh-private-call");
    let read = unbusy(|| f.store.try_private_provider_read(&next_context));
    assert!(read
        .json()
        .unwrap()
        .contains("earlier authorized private decision"));
    drop(read);
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let ai = f.store.revalidate(&f.keys[2]).unwrap();
    let c = f.store.connection().unwrap();
    let public = crate::context::view_for_scope(
        &f.store,
        &c,
        &owner,
        &f.cid,
        1000,
        Some(&ai.identity_id),
        Some(&ai),
    )
    .unwrap();
    assert!(!public.items.iter().any(|i| i.source_id == transcript.id));
    assert!(crate::context::view_for_private_scope_at(
        &f.store,
        &c,
        &owner,
        &f.cid,
        1000,
        Some(&ai.identity_id),
        Some(&ai),
        None,
        Some("unregistered-private-context"),
    )
    .is_err());
}

#[test]
fn private_provider_opaque_memory_and_new_transcripts_require_current_history_recipient_policy() {
    // A credential's recipients are fixed when it is issued. The two policies
    // that can still change are its right to read context, and whether the
    // human listener may see a source that the AI has already been given.
    for change in ["context-permission", "history-share"] {
        let (f, sources, candidate, origin, _, endpoint) = fixture();
        use connect_protocol::membership::*;
        use connect_protocol::messages::{MessageAudience, MessageDraft};
        let share = |operation_id: &str, change: MembershipAction| {
            f.store
                .execute_membership(
                    &f.keys[1],
                    MembershipRequest {
                        operation_id: operation_id.into(),
                        conversation_id: f.cid.clone(),
                        expected_revision: f
                            .store
                            .membership_snapshot(&f.keys[1], &f.cid)
                            .unwrap()
                            .revision,
                        change,
                    },
                )
                .unwrap()
        };
        let connect_protocol::Outcome::Accepted { message_id, .. } = f
            .store
            .execute(
                &f.keys[1],
                &Operation::Send {
                    request_id: "retained-history-before-private".into(),
                    conversation_id: f.cid.clone(),
                    message: MessageDraft::text(
                        MessageAudience::Participants(vec![f.pids[1].clone(), f.pids[2].clone()]),
                        "history later outside the context grant",
                    ),
                },
            )
            .unwrap()
        else {
            panic!("history source")
        };
        let MembershipOutcome::Sharing { sharing_id, .. } = share(
            "share-history-with-listener",
            MembershipAction::ShareHistory {
                resources: vec![ContentRef {
                    kind: ContentKind::Message,
                    id: message_id,
                }],
                participants: vec![f.pids[0].clone()],
                provenance: "explicit controlled private-listener grant".into(),
            },
        ) else {
            panic!("shared source")
        };
        let owner = f.store.revalidate(&f.keys[0]).unwrap();
        let context_key = f
            .store
            .issue(&owner.identity_id, owner.scope, crate::now() + 600)
            .unwrap()
            .id;
        let context = f
            .store
            .prepare_private_provider_context(
                read(&f, &sources, &candidate, &origin),
                &context_key,
                &endpoint,
            )
            .unwrap();
        let receipt = delivered(&f, &context);
        let native_receipt = established(&f, &sources, &candidate, &origin);
        f.store
            .record_native_consultation_decoded(&native_receipt)
            .unwrap();
        unbusy(|| f.store.complete_native_consultation(&native_receipt));
        assert!(f
            .store
            .try_native_media_read(&candidate, Some(&sources[0]))
            .is_ok());
        let held = f
            .store
            .try_private_provider_media_read(&context, &receipt)
            .unwrap();
        assert!(held.current());
        drop(held);
        // Both physical private recipients remain permitted. Only the use of
        // the history already exported to the AI is withdrawn.
        if change == "history-share" {
            share(
                "revoke-listener-history",
                MembershipAction::RevokeHistoryShare { sharing_id },
            );
        } else {
            f.drop_operation(&context_key, "context_view");
        }
        assert!(
            f.store.try_native_media_read(&sources[0], None).is_ok(),
            "{change}"
        );
        assert!(
            f.store.try_native_media_read(&candidate, None).is_err(),
            "{change}"
        );
        assert!(
            f.store
                .try_native_media_read(&sources[0], Some(&candidate))
                .is_err(),
            "{change}"
        );
        assert!(
            f.store
                .try_private_provider_media_read(&context, &receipt)
                .is_err(),
            "{change}"
        );
        assert!(
            f.store
                .record_private_provider_transcript(
                    &context,
                    &receipt,
                    "after-history-policy",
                    "assistant",
                    "final",
                    "derived from stale private memory"
                )
                .is_err(),
            "{change}"
        );
    }
}

// Exercise an imported credential before installing the runtime writer.
// The same update must never be used to mutate a journal-only credential.
#[test]
fn standalone_credential_recipient_change_uses_foreign_authority() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize(&dir.path().join("state.sqlite3"), crate::Limits::default()).unwrap();
    let identity = store.create_identity("history-owner").unwrap().id;
    let sender = store.create_identity("history-author").unwrap().id;
    let key = store
        .issue(
            &identity,
            Scope::collaboration(vec!["*".into()]),
            crate::now() + 600,
        )
        .unwrap()
        .id;
    assert!(store.revalidate(&key).unwrap().permits_recipient(&sender));
    let other = Store::open_administration(store.path(), store.limits.clone()).unwrap();
    {
        let held = other
            .try_acquire_authority(&[crate::AuthorityScope::identity(
                &identity,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap();
        other
            .connection_with_authority(&held)
            .unwrap()
            .execute(
                "UPDATE credentials SET recipients='[]' WHERE id=?1 AND identity_id=?2",
                params![key, identity],
            )
            .changed();
    }
    let reader = store.revalidate(&key).unwrap();
    assert!(reader.permits_recipient(&identity));
    assert!(!reader.permits_recipient(&sender));
}

#[test]
fn private_provider_native_policy_tracks_foreign_sqlite_writes_and_clock_expiry() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    f.store
        .execute(
            &f.keys[1],
            &Operation::Send {
                request_id: "foreign-history-source".into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all(
                    "current foreign-writer history policy",
                ),
            },
        )
        .unwrap();
    let owner = f.store.revalidate(&f.keys[0]).unwrap();
    let ai = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let clock = crate::test_clock::Clock::at(crate::now());
    let expires = crate::now() + 4;
    let key = f
        .store
        .issue(&owner.identity_id, owner.scope.clone(), expires)
        .unwrap()
        .id;
    let mut pair_scope = owner.scope.clone();
    pair_scope.recipients = vec![owner.identity_id.clone(), ai.clone()];
    let pair_key = f
        .store
        .issue(&owner.identity_id, pair_scope, crate::now() + 600)
        .unwrap()
        .id;
    let context = f
        .store
        .prepare_private_provider_context(read(&f, &sources, &candidate, &origin), &key, &endpoint)
        .unwrap();
    let _receipt = delivered(&f, &context);
    let native_receipt = established(&f, &sources, &candidate, &origin);
    f.store
        .record_native_consultation_decoded(&native_receipt)
        .unwrap();
    unbusy(|| f.store.complete_native_consultation(&native_receipt));
    assert!(f.store.try_native_media_read(&candidate, None).is_ok());
    {
        thread_local! {
            static LOOKUPS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
        }
        fn trace(sql: &str) {
            if sql.contains("issued_private_provider_contexts")
                || sql.contains("issued_private_context_deliveries")
            {
                LOOKUPS.set(LOOKUPS.get() + 1);
            }
        }
        let _clock = crate::test_clock::Clock::at(crate::now());
        let mut c = f.store.connection().unwrap();
        let pair = crate::transitions::private_execution::links::applied_lifetime(
            &c,
            origin.record_id(),
            true,
        )
        .unwrap()
        .unwrap();
        let (selection, audience) = (pair.selection, pair.audience);
        let mut different: Value = serde_json::from_str(&selection).unwrap();
        different["private"][0]["generation"] = json!(9999);
        let different = different.to_string();
        let permitted = |conn: &rusqlite::Connection, selected: &str| {
            crate::private_provider::ready_until(
                conn,
                &f.store,
                origin.record_id(),
                selected,
                &audience,
            )
            .unwrap()
            .is_some()
        };
        LOOKUPS.set(0);
        c.trace(Some(trace));
        for expected in [false, true] {
            let selected = if expected { &selection } else { &different };
            // Neither an absent nor a present policy can satisfy another call.
            for _ in 0..2 {
                assert_eq!(permitted(&c, selected), expected);
                assert!(c.is_autocommit());
            }
            let tx = c.unchecked_transaction().unwrap();
            for _ in 0..2 {
                assert_eq!(permitted(&tx, selected), expected);
                assert!(
                    !tx.is_autocommit(),
                    "policy lookup ended caller transaction"
                );
            }
            tx.commit().unwrap();
        }
        c.trace(None);
        assert_eq!(
            LOOKUPS.get(),
            0,
            "journaled delivery must use the provider owner"
        );
    }
    // A second credential for the same principal permits the entire private
    // pair, but cannot authorize the remote author's already exported history.
    {
        let actor = f.store.revalidate(&key).unwrap();
        let restricted = f.store.revalidate(&pair_key).unwrap();
        let c = f.store.connection().unwrap();
        let delivery = crate::transitions::private_execution::provider::delivered(
            &c,
            origin.record_id(),
            f.store.runtime_epoch(),
        )
        .unwrap()
        .unwrap();
        let (receipt, cid) = delivery.receipt();
        let delegate = crate::identity::actor_from_connection(&c, &receipt.delegate).unwrap();
        let view: connect_protocol::ContextView = serde_json::from_str(&receipt.view).unwrap();
        let sequences: Vec<_> = view.items.iter().map(|item| item.sequence).collect();
        assert!(!sequences.is_empty());
        let authorize = |reader| {
            crate::context::authorize_private_export_events(
                &c,
                reader,
                &ai,
                Some(&delegate),
                cid,
                &sequences,
                Some(origin.record_id()),
            )
        };
        assert!(restricted.permits("context_view") && restricted.permits_recipient(&ai));
        authorize(&actor).unwrap();
        assert!(matches!(authorize(&restricted), Err(e) if e.code == "forbidden"));
    }
    // Neither a foreign SQL connection nor an ownerless administrative handle
    // can change a mounted credential. The second authorized Store shares
    // the installation's grant journal and publishes the scope change.
    let raw = rusqlite::Connection::open(&f.store.path).unwrap();
    assert!(raw
        .execute("UPDATE credentials SET recipients='[]' WHERE id=?1", [&key])
        .is_err());
    drop(raw);
    let offline = Store::open_administration(f.store.path(), f.store.limits.clone()).unwrap();
    assert!(offline.revalidate(&key).is_err());
    let installation = f.store.require_runtime_owner().unwrap();
    let other =
        Store::open_with_ownership(f.store.path(), f.store.limits.clone(), &installation).unwrap();
    let admin = other.revalidate(&f.admin).unwrap();
    let mut withdrawn = owner.scope.operations.clone();
    withdrawn.retain(|op| op != "context_view" && op != "*");
    assert!(other
        .set_credential_operations_for_test(&admin, &ai, &key, &withdrawn)
        .is_err());
    let version_connection = f.store.connection().unwrap();
    let changes = || {
        version_connection
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=?1
          AND json_extract(CAST(body AS TEXT),'$.change.Scope.credential')=?2",
                params![
                    connect_durable::session_journal::SUBJECT_CREDENTIAL_GRANT,
                    key
                ],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };
    let before = changes();
    other
        .set_credential_operations_for_test(&admin, &owner.identity_id, &key, &withdrawn)
        .unwrap();
    assert_eq!(changes(), before + 1);
    drop(version_connection);
    assert!(!f.store.revalidate(&key).unwrap().permits("context_view"));
    assert!(f.store.try_native_media_read(&candidate, None).is_err());
    assert!(f.store.try_native_media_read(&sources[0], None).is_ok());
    other
        .set_credential_operations_for_test(
            &admin,
            &owner.identity_id,
            &key,
            &owner.scope.operations,
        )
        .unwrap();
    assert!(f.store.revalidate(&key).unwrap().permits("context_view"));
    let current = f.store.try_native_media_read(&candidate, None).unwrap();
    assert!(current.current());
    assert!(current.expires_at() <= expires);
    drop(current);
    clock.set(expires);
    assert!(f.store.try_native_media_read(&candidate, None).is_err());
    assert!(f.store.try_native_media_read(&sources[0], None).is_ok());
    assert!(
        crate::transitions::private_execution::provider::delivered(
            &f.store.connection().unwrap(),
            origin.record_id(),
            f.store.runtime_epoch(),
        )
        .unwrap()
        .is_some(),
        "Policy refusal must preserve the delivered, unclosed provider receipt"
    );
}

#[test]
fn ai_owned_private_context_requires_every_private_listener_for_all_sources() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    use connect_protocol::messages::*;
    for (operation, to, body) in [
        (
            "pair-source",
            vec![f.pids[0].clone(), f.pids[2].clone()],
            "PAIR-CONTEXT-PERMITTED",
        ),
        (
            "ai-only-source",
            vec![f.pids[2].clone()],
            "AI-ONLY-NOT-FOR-PRIMARY",
        ),
    ] {
        f.store
            .execute(
                &f.keys[2],
                &Operation::Send {
                    request_id: operation.into(),
                    conversation_id: f.cid.clone(),
                    message: MessageDraft::text(MessageAudience::Participants(to), body),
                },
            )
            .unwrap();
    }
    let Outcome::Accepted {
        message_id: message,
        ..
    } = f
        .store
        .execute(
            &f.keys[2],
            &Operation::Send {
                request_id: "revocable-private-listener-source".into(),
                conversation_id: f.cid.clone(),
                message: MessageDraft::text(
                    MessageAudience::Participants(vec![f.pids[2].clone()]),
                    "REVOKABLE-SHARED-CONTEXT",
                ),
            },
        )
        .unwrap()
    else {
        panic!("private source")
    };
    use connect_protocol::membership::*;
    let MembershipOutcome::Sharing { sharing_id, .. } = f
        .store
        .execute_membership(
            &f.keys[2],
            MembershipRequest {
                operation_id: "allow-private-primary-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.keys[2], &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::ShareHistory {
                    resources: vec![ContentRef {
                        kind: ContentKind::Message,
                        id: message.clone(),
                    }],
                    participants: vec![f.pids[0].clone()],
                    provenance: "explicit controlled private-listener grant".into(),
                },
            },
        )
        .unwrap()
    else {
        panic!("shared source")
    };
    let context = f
        .store
        .prepare_private_provider_context(
            read(&f, &sources, &candidate, &origin),
            &f.keys[2],
            &endpoint,
        )
        .unwrap();
    let json: String = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT selection_json FROM issued_private_context_deliveries WHERE id=?1",
            [context.delivery_id()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(json.contains("PAIR-CONTEXT-PERMITTED"));
    assert!(json.contains("REVOKABLE-SHARED-CONTEXT"));
    assert!(
        !json.contains("AI-ONLY-NOT-FOR-PRIMARY"),
        "the AI's own credential is not the human listener's permission"
    );
    let delivered = delivered(&f, &context);
    assert!(f
        .store
        .try_private_provider_media_read(&context, &delivered)
        .is_ok());
    f.store
        .execute_membership(
            &f.keys[2],
            MembershipRequest {
                operation_id: "revoke-private-primary-source".into(),
                conversation_id: f.cid.clone(),
                expected_revision: f
                    .store
                    .membership_snapshot(&f.keys[2], &f.cid)
                    .unwrap()
                    .revision,
                change: MembershipAction::RevokeHistoryShare { sharing_id },
            },
        )
        .unwrap();
    {
        let c = f.store.connection().unwrap();
        let ai = f.store.native_media_route_actor(&c, &candidate).unwrap();
        assert!(crate::audience::visible_to_identity(
            &c,
            &ai.identity_id,
            &f.cid,
            ContentKind::Message,
            &message
        )
        .unwrap());
    }
    assert!(
        f.store
            .try_private_provider_media_read(&context, &delivered)
            .is_err(),
        "opaque AI memory must stop when the human listener loses a source"
    );
}

#[test]
fn private_context_receipt_keeps_original_native_generation_and_private_audience() {
    use connect_protocol::{ContextDeliveryPurpose, Operation, Outcome};
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let applied = delivered(&f, &context);
    f.store.record_private_provider_closed(&applied).unwrap();
    let original_generation = candidate.generation();
    // The consultant's device really goes away and its generation advances.
    f.retire_offer(&candidate);
    let page = |key: &str| {
        let Outcome::ContextDeliveries(page) = f
            .store
            .execute(
                key,
                &Operation::ContextDeliveries {
                    conversation_id: f.cid.clone(),
                    before: None,
                    limit: 100,
                },
            )
            .unwrap()
        else {
            panic!("receipts")
        };
        page
    };
    assert_eq!(f.count("issued_private_context_deliveries"), 1);
    let own = page(&f.keys[0]);
    let receipt = own
        .deliveries
        .iter()
        .find(|d| d.id == context.delivery_id())
        .unwrap();
    let destination = receipt.destination.as_ref().unwrap();
    assert_eq!(destination.connection_id, candidate.connection_id());
    assert_eq!(destination.generation, original_generation);
    assert_eq!(
        destination.purpose,
        ContextDeliveryPurpose::PrivateConsultation
    );
    let lifecycle = receipt.lifecycle.as_ref().unwrap();
    assert!(lifecycle.creation_confirmed && lifecycle.delivery_confirmed && lifecycle.closed);
    assert_eq!(lifecycle.cleanup_admitted, None);
    assert_eq!(lifecycle.cleanup_uncertain, None);
    assert!(
        !page(&f.keys[1])
            .deliveries
            .iter()
            .any(|d| d.id == context.delivery_id()),
        "retained remote received private context receipt"
    );
    assert!(page(&f.keys[2])
        .deliveries
        .iter()
        .any(|d| d.id == context.delivery_id()));
}

mod observation_sources;

#[test]
fn private_provider_metadata_wait_rechecks_current_authority_after_sql_contention() {
    for revoked in [false, true] {
        let (f, sources, candidate, origin, _, endpoint) = fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let c = f.change_fixture();
        std::thread::scope(|threads| {
            let (started, waiting) = std::sync::mpsc::channel();
            let store = &f.store;
            let context = &context;
            let pending = threads.spawn(move || {
                started.send(()).unwrap();
                store.private_provider_read(
                    context,
                    &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
                )
            });
            waiting.recv().unwrap();
            assert_eq!(
                f.store.try_private_provider_read(context).unwrap_err().code,
                "authority-busy"
            );
            if revoked {
                // Withdraw the grant before the waiting reader can get the
                // connection. A real revocation would need that connection.
                crate::operations::application::installed(&c)
                    .unwrap()
                    .credentials
                    .withdraw(&f.keys[0], &owner)
                    .unwrap();
                crate::identity::direct::Directory::refresh_subject(&c, &owner).unwrap();
            }
            drop(c);
            let result = pending.join().unwrap();
            if revoked {
                assert!(matches!(
                    result.unwrap_err().code.as_str(),
                    "unauthorized" | "forbidden"
                ));
            } else {
                let read = result.unwrap();
                assert!(read.current());
                assert_eq!(read.assistant_id().unwrap(), "fixture-assistant");
                assert_eq!(read.json().unwrap_err().code, "not-ready");
            }
        });
    }
}

#[test]
fn private_provider_metadata_cancelled_wait_cannot_start_or_export() {
    let (f, sources, candidate, origin, _, endpoint) = fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(2));
    wait.cancel();
    assert_eq!(
        f.store
            .private_provider_read(&context, &wait)
            .unwrap_err()
            .code,
        "cancelled"
    );
    let c = f.store.connection().unwrap();
    let starts: (bool, bool) = c
        .query_row(
            "SELECT started,export_started FROM issued_private_provider_contexts WHERE delivery_id=?1",
            [context.delivery_id()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(starts, (false, false));
}

#[test]
fn private_provider_reservation_drains_real_reader_alias_and_releases_writer_before_phase_io() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let original_until = read.expires_at();
    let alias = f.store.try_private_provider_read(&context).unwrap();
    let before = f.count("journal");
    assert_eq!(
        f.store
            .begin_private_provider_context_before(context.clone(), read, original_until)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(f.count("journal"), before);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT started FROM issued_private_provider_contexts WHERE delivery_id=?1",
                [context.delivery_id()],
                |row| row.get::<_, bool>(0)
            )
            .unwrap(),
        false
    );
    drop(alias);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let attempt = f
        .store
        .begin_private_provider_context_before(context.clone(), read, original_until)
        .unwrap();
    assert!(attempt.expires_at() <= original_until);
    let io = f
        .store
        .try_private_provider_creation_read(&attempt)
        .unwrap();
    assert!(io.current());
    assert!(io.expires_at() <= original_until);
    assert_eq!(io.assistant_id().unwrap(), "fixture-assistant");
    assert_eq!(io.secret_ref().unwrap(), "fixture_private_vapi_key");
    assert_eq!(io.json().unwrap_err().code, "not-ready");
    // Controlled receipt represents one local creation; the test does not
    // invoke any provider, socket or private-context export.
    let captured = attempt
        .created("controlled-original-created-instance".into())
        .unwrap();
    assert_eq!(
        f.store
            .record_private_provider_created(&captured)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(f.count("journal"), before + 1);
    drop(io);
    f.store.record_private_provider_created(&captured).unwrap();
    let after = f.count("journal");
    f.store.record_private_provider_created(&captured).unwrap();
    assert_eq!(f.count("journal"), after);
    let read = f.store.try_private_provider_read(&context).unwrap();
    assert_eq!(
        read.provider_ref().unwrap(),
        "controlled-original-created-instance"
    );
}

#[test]
fn private_provider_fresh_creation_refusal_keeps_same_attempt_uncertainty_without_provider_io() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let attempt = f
        .store
        .begin_private_provider_context(context.clone(), read)
        .unwrap();
    let until = attempt.expires_at();
    let actor = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&actor, &f.keys[0]).unwrap();
    assert!(f
        .store
        .try_private_provider_creation_read(&attempt)
        .is_err());
    // No creation happened: the original owner retains conservative metadata
    // uncertainty instead of obtaining a new attempt after fresh admission loss.
    f.store.private_provider_uncertain(&attempt).unwrap();
    let after = f.count("journal");
    f.store.private_provider_uncertain(&attempt).unwrap();
    assert_eq!(f.count("journal"), after);
    let c = f.store.connection().unwrap();
    let row: (bool, bool, i64, Option<String>, Option<i64>, bool) = c.query_row(
        "SELECT started,uncertain,creation_expires_at,provider_ref,created_at,export_started FROM issued_private_provider_contexts WHERE delivery_id=?1",
        [context.delivery_id()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?)),
    ).unwrap();
    assert_eq!(row, (true, true, until, None, None, false));
    drop(c);
    assert!(f.store.try_private_provider_read(&context).is_err());
    assert!(f
        .store
        .try_private_provider_creation_read(&attempt)
        .is_err());
    assert_eq!(f.count("issued_private_provider_contexts"), 1);
}

#[test]
fn private_provider_export_uses_same_body_reference_and_cutoff_then_drains_before_ack_history() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let _created = created(&f, &context, "controlled-original-export-instance");
    let read = f.store.try_private_provider_read(&context).unwrap();
    let body = read.json().unwrap().to_owned();
    let until = read.expires_at();
    let export = f
        .store
        .begin_private_provider_export_before(context.clone(), read, until)
        .unwrap();
    assert!(export.expires_at() <= until);
    let io = f.store.try_private_provider_export_read(&export).unwrap();
    assert!(io.current());
    assert!(io.expires_at() <= until);
    assert_eq!(
        io.provider_ref().unwrap(),
        "controlled-original-export-instance"
    );
    assert_eq!(io.json().unwrap(), body);
    let receipt = export.delivered();
    assert_eq!(
        f.store
            .record_private_provider_delivered(&receipt)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(io);
    f.store.record_private_provider_delivered(&receipt).unwrap();
    let after = f.count("journal");
    f.store.record_private_provider_delivered(&receipt).unwrap();
    assert_eq!(f.count("journal"), after);
    assert!(f.store.try_private_provider_read(&context).is_err());
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT provider_ref FROM issued_private_context_deliveries WHERE id=?1",
                [context.delivery_id()],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
        "controlled-original-export-instance"
    );
}

#[test]
fn private_provider_fresh_export_refusal_keeps_original_capture_for_uncertainty_and_close() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let creation = created(&f, &context, "controlled-original-cleanup-instance");
    let read = f.store.try_private_provider_read(&context).unwrap();
    let export = f
        .store
        .begin_private_provider_export(context.clone(), read)
        .unwrap();
    let until = export.expires_at();
    let actor = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&actor, &f.keys[0]).unwrap();
    assert!(f.store.try_private_provider_export_read(&export).is_err());
    f.store.private_provider_export_uncertain(&export).unwrap();
    let after = f.count("journal");
    f.store.private_provider_export_uncertain(&export).unwrap();
    assert_eq!(f.count("journal"), after);
    let row: (bool, bool, i64, String, Option<i64>) = f.store.connection().unwrap().query_row(
        "SELECT export_started,export_uncertain,export_expires_at,provider_ref,delivered_at FROM issued_private_provider_contexts WHERE delivery_id=?1",
        [context.delivery_id()], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?)),
    ).unwrap();
    assert_eq!(
        row,
        (
            true,
            true,
            until,
            "controlled-original-cleanup-instance".into(),
            None
        )
    );
    // Controlled fixture captures termination of the same created instance;
    // no provider creation, export or cleanup network command is issued here.
    f.store
        .record_private_provider_created_closed(&creation)
        .unwrap();
    let after_close = f.count("journal");
    f.store
        .record_private_provider_created_closed(&creation)
        .unwrap();
    assert_eq!(f.count("journal"), after_close);
    assert!(f.store.try_private_provider_export_read(&export).is_err());
    assert_eq!(f.count("issued_private_provider_contexts"), 1);
}

#[test]
fn native_consultation_get_uses_read_until_recovery_then_drains_before_original_effect_mutation() {
    use connect_protocol::transitions::EffectState;
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let receipt = delivered(&f, &context);
    let _lease = prepared_media(&f, &sources, &candidate, &origin);
    let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let scopes = [
        crate::AuthorityScope::identity(&owner, crate::AuthorityMode::Read).unwrap(),
        crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Read).unwrap(),
    ];
    let action = OperationAction::Get {
        operation_id: origin.request().operation_id.clone(),
    };
    // A prepared private consultation installs its primary/candidate privacy
    // floor before possible audience IO. The retained/public pair is therefore
    // intentionally refused; this is not a replacement-handoff continuity test.
    assert_eq!(
        f.store
            .try_native_media_read(&sources[0], Some(&sources[1]))
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let packet = f.store.try_native_media_read(&sources[2], None).unwrap();
    assert_eq!(packet.target().connection.conversation_id, f.cid);
    assert!(!packet.target().publication_suspended);
    assert!(packet.source().is_none());
    let held = f.store.try_acquire_authority(&scopes).unwrap();
    let healthy = f
        .store
        .execute_operation_action_with_authority(&f.keys[0], action.clone(), &held)
        .unwrap();
    assert_eq!(healthy.state, OperationState::Preparing);
    assert_eq!(healthy.effects[0].state, EffectState::Prepared);
    drop(held);
    drop(packet);
    // The worker's lease ends. Nobody renewed it.
    let expired = lease_end(&f, &origin);
    let _clock = crate::test_clock::Clock::at(expired);
    assert_eq!(
        f.store
            .try_native_media_read(&sources[0], Some(&sources[1]))
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    let packet = f.store.try_native_media_read(&sources[2], None).unwrap();
    let held = f.store.try_acquire_authority(&scopes).unwrap();
    let before = f.count("journal");
    assert_eq!(
        f.store
            .execute_operation_action_with_authority(&f.keys[0], action.clone(), &held)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(f.count("journal"), before);
    // The direct proof exercised no-upgrade above. Only the actual media
    // reader must block the ordinary recovery worker below.
    drop(held);
    let recovered = std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        let store = &f.store;
        let credential = f.keys[0].clone();
        let worker = scope.spawn(move || {
            let _clock = crate::test_clock::Clock::at(expired);
            tx.send(store.execute_operation_action(&credential, action))
                .unwrap();
        });
        assert!(matches!(
            rx.recv_timeout(std::time::Duration::from_millis(60)),
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        let unchanged: String = f.store.connection().unwrap().query_row(
            "SELECT state FROM issued_consultation_effects WHERE operation_record_id=?1 AND provider='native-consultation'",
            [origin.record_id()], |row| row.get(0),
        ).unwrap();
        assert_eq!(unchanged, "prepared");
        drop(packet);
        let result = rx.recv_timeout(std::time::Duration::from_secs(3)).unwrap();
        worker.join().unwrap();
        result.unwrap()
    });
    assert_eq!(recovered.state, OperationState::Preparing);
    assert_eq!(recovered.effects[0].state, EffectState::Cancelled);
    // No audience IO started. The provider's owner still has to report its end,
    // and only that closure receipt settles the original.
    let packet = f.store.try_native_media_read(&sources[2], None).unwrap();
    let again = f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(again, recovered);
    drop(packet);
    f.store.record_private_provider_closed(&receipt).unwrap();
    let closed = f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: origin.request().operation_id.clone(),
            },
        )
        .unwrap();
    assert_eq!(closed.state, OperationState::Failed);
    assert_eq!(closed.effects[0].id, recovered.effects[0].id);
}

#[test]
fn private_provider_lifecycle_preserves_unrelated_identity_readers_and_exact_cid_exclusion() {
    for completed in [false, true] {
        let (f, sources, candidate, origin, endpoint) = if completed {
            let (f, sources, candidate, origin, _, endpoint) = fixture();
            (f, sources, candidate, origin, endpoint)
        } else {
            fresh_fixture()
        };
        let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let identity_scope =
            crate::AuthorityScope::identity(&actor, crate::AuthorityMode::Read).unwrap();
        let identity_reader = f.store.try_acquire_authority(&[identity_scope]).unwrap();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        // A real reader of the metadata actually modified still excludes begin.
        let cid_reader = f
            .store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Read,
            )
            .unwrap()])
            .unwrap();
        let read = f.store.try_private_provider_read(&context).unwrap();
        assert_eq!(
            f.store
                .begin_private_provider_context(context.clone(), read)
                .unwrap_err()
                .code,
            "authority-busy"
        );
        assert_eq!(
            f.store
                .connection()
                .unwrap()
                .query_row(
                    "SELECT started FROM issued_private_provider_contexts WHERE delivery_id=?1",
                    [context.delivery_id()],
                    |row| row.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        drop(cid_reader);
        // Controlled custody only: the signed provider fixture proves real IO.
        let receipt = delivered(&f, &context);
        f.store.record_private_provider_closed(&receipt).unwrap();
        f.store.record_private_provider_closed(&receipt).unwrap();
        assert_eq!(f.store.connection().unwrap().query_row(
            "SELECT started=1 AND export_started=1 AND delivered_at IS NOT NULL AND closed_at IS NOT NULL FROM issued_private_provider_contexts WHERE delivery_id=?1",
            [context.delivery_id()], |row| row.get::<_, bool>(0)).unwrap(), true);
        assert_eq!(
            settled(|| f.store.try_private_provider_read(&context))
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert!(
            f.store
                .try_acquire_authority(&[crate::AuthorityScope::identity(
                    &actor,
                    crate::AuthorityMode::Write
                )
                .unwrap()])
                .is_err(),
            "original identity reader must remain held through lifecycle recording"
        );
        drop(identity_reader);
    }
}

#[test]
fn private_provider_current_read_uses_one_full_fact_capture_per_sql_interval() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicUsize, Ordering};
    for original_first in [false, true] {
        let (f, sources, candidate, origin, endpoint) = fresh_fixture();
        let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        // Warm both real paths before observing, then check both orders. This
        // cannot credit one path merely because its neighbor warmed a memo.
        drop(f.store.try_private_provider_read(&context).unwrap());
        drop(
            f.store
                .private_provider_original_repeated_read_for_test(&context)
                .unwrap(),
        );
        let mut counts = [0, 0];
        let mut metadata = Vec::new();
        for original in [original_first, !original_first] {
            let predicates = Arc::new(AtomicUsize::new(0));
            let counted = predicates.clone();
            {
                let c = f.store.connection().unwrap();
                c.flush_prepared_statement_cache();
                c.authorizer(Some(move |action: AuthContext<'_>| {
                    if matches!(
                        action.action,
                        AuthAction::Read {
                            table_name: "private_provider_contexts",
                            column_name: "closed_at"
                        }
                    ) {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                    // Observer only: actual Write triggers and Units remain.
                    Authorization::Allow
                }));
            }
            let (read, captures) = f
                .store
                .private_provider_counted_read_for_test(&context, original);
            counts[usize::from(original)] = predicates.load(Ordering::SeqCst);
            {
                let c = f.store.connection().unwrap();
                c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
            }
            let read = read.unwrap();
            if original {
                assert!(
                    captures > 2,
                    "original repeated scaffold did not measure repeated full captures"
                );
            } else {
                assert_eq!(
                    captures, 2,
                    "public optimized read must capture facts once before and once after admission"
                );
            }
            assert!(read.current());
            metadata.push((
                read.assistant_id().unwrap().to_owned(),
                read.secret_ref().unwrap().to_owned(),
            ));
            assert_eq!(read.json().unwrap_err().code, "not-ready");
            drop(read);
        }
        assert_eq!(metadata[0], metadata[1], "authorization result changed");
        assert_eq!(metadata[0].0, "fixture-assistant");
        // Nested source/currentness predicates also touch closed_at. Compare
        // actual original work rather than guessing a flat absolute count.
        assert!(counts[0] > 0);
        assert!(
            counts[0] < counts[1],
            "single capture did not reduce original SQL dependency work: optimized={} repeated={}",
            counts[0],
            counts[1]
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

#[test]
fn private_provider_hinted_begin_sql_refusal_releases_writer_and_keeps_original_unstarted() {
    let (f, sources, candidate, origin, endpoint) = fresh_fixture();
    let context = prepared(&f, &sources, &candidate, &origin, &endpoint);
    let read = f.store.try_private_provider_read(&context).unwrap();
    let original_until = read.expires_at();
    let before = f.count("journal");
    // The original metadata read is consumed before Writer admission. This
    // primary SQL owner carries no authority proof and must not park a Writer.
    let sql = f.store.connection().unwrap();
    let error = f
        .store
        .begin_private_provider_context_before(context.clone(), read, original_until)
        .unwrap_err();
    assert_eq!(error.code, "authority-busy");
    assert!(!sql
        .query_row(
            "SELECT started OR export_started FROM issued_private_provider_contexts WHERE delivery_id=?1",
            [context.delivery_id()],
            |row| row.get::<_, bool>(0)
        )
        .unwrap());
    let fresh = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .expect("failed SQL reacquire parked the original mutation Writer");
    drop(fresh);
    drop(sql);
    assert_eq!(f.count("journal"), before);
    let current = f.store.try_private_provider_read(&context).unwrap();
    let original = f
        .store
        .begin_private_provider_context_before(context.clone(), current, original_until)
        .unwrap();
    assert!(original.expires_at() <= original_until);
    let io = f
        .store
        .try_private_provider_creation_read(&original)
        .unwrap();
    assert!(io.current());
    assert_eq!(io.assistant_id().unwrap(), "fixture-assistant");
    assert!(io.expires_at() <= original_until);
    drop(io);
    assert_eq!(f.count("journal"), before + 1);
    let sql = f.store.connection().unwrap();
    assert!(sql.query_row(
        "SELECT started=1 AND export_started=0 AND provider_ref IS NULL FROM issued_private_provider_contexts WHERE delivery_id=?1",
        [context.delivery_id()], |row| row.get::<_, bool>(0)).unwrap());
    // No external provider call or export is performed by this controlled test.
}
