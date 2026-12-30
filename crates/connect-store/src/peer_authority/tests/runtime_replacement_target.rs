use super::*;
use connect_protocol::connection_control::OfferIntent;
use serde_json::json;

fn target_setup() -> (Fixture, RuntimeReplacement, PeerAuthorityRequest, String) {
    let (f, mut original) = setup();
    let endpoint = f.endpoint.clone();
    let controller = f
        .store
        .issue(&f.identity, Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    original.target = Some(RuntimeTarget {
        source_phone: None,
        runtime_connection_id: "replace-target-test".into(),
        endpoint: endpoint.clone(),
        endpoint_revision: 1,
        device: "device".into(),
        route_owner: f.identity.clone(),
        generation: None,
        transport: EndpointTransport::Quic,
        controller: controller.clone(),
        controller_witness: None,
        expires_at: crate::now() + 40,
    });
    let mut request = f.request.clone();
    request.command = PeerCommand::NativeConnectionOffer(OfferIntent {
        operation_id: "move".into(),
        conversation_id: original.conversation.clone(),
        session_id: original.session.clone(),
        connection_id: "replacement_original".into(),
        by_participant: Some(original.participant.clone()),
        expected_revision: Some(0),
        offer: json!({"substrate":"quic","replacement_preparation":{
            "profile":"connect-replacement-preparation-v1","operation_record_id":"original"}}),
    });
    let admit = |request: &PeerAuthorityRequest, original: &RuntimeReplacement| {
        f.store.admit_runtime_peer(request, &wait(), original)
    };
    assert!(admit(&request, &original).is_err());
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify".into(),
                endpoint_id: endpoint,
                expected_revision: 0,
                evidence_ref: "fixture".into(),
            },
        )
        .unwrap();
    // The current endpoint by name alone cannot replace an admitted generation.
    assert!(admit(&request, &original).is_err());
    let directory = f.store.endpoint_directory().unwrap();
    let target = original.target.as_mut().unwrap();
    target.generation = Some(directory.verified(&target.endpoint).unwrap());
    (f, original, request, controller)
}

#[test]
fn target_requires_the_signed_device_bound_endpoint_current_controller_and_original_record() {
    let (f, mut original, request, controller) = target_setup();
    let admit = |request: &PeerAuthorityRequest, original: &RuntimeReplacement| {
        f.store.admit_runtime_peer(request, &wait(), original)
    };
    let held = f.store.connection().unwrap();
    #[cfg(feature = "test-support")]
    {
        assert!(f.store.has_session_journal());
        f.store
            .with_conversation_readers_held_for_test(|| {
                let signed = admit(&request, &original).unwrap();
                assert!(signed.current());
                assert_eq!(
                    signed.native_member(),
                    Some((original.participant.as_str(), original.epoch))
                );
                assert!(signed.runtime_session_witness().is_some());
                assert!(f.store.runtime_target_witness(&signed).unwrap().current());
                drop(signed);
                let mut wrong = request.clone();
                let PeerCommand::NativeConnectionOffer(intent) = &mut wrong.command else {
                    unreachable!()
                };
                intent.operation_id = "wrong-original".into();
                assert!(admit(&wrong, &original).is_err_and(|e| e.code == "forbidden"));
            })
            .unwrap();
    }
    let guard = admit(&request, &original).unwrap();
    assert_eq!(guard.replacement_record(), Some("original"));
    assert_eq!(
        guard.native_member(),
        Some((original.participant.as_str(), original.epoch))
    );
    assert!(guard.expires_at() <= original.target.as_ref().unwrap().expires_at);
    assert_eq!(guard.key_id(), "key");
    let witness = f.store.runtime_target_witness(&guard).unwrap();
    assert!(witness.current());
    drop(guard);
    drop(held);
    for profile in [
        "connect-replacement-media-v1",
        "connect-replacement-ready-v1",
    ] {
        let mut phase = request.clone();
        let PeerCommand::NativeConnectionOffer(intent) = &mut phase.command else {
            unreachable!()
        };
        let marker = &mut intent.offer["replacement_preparation"];
        marker["profile"] = json!(profile);
        if profile == "connect-replacement-ready-v1" {
            marker["readiness"] = json!({"nonce":"n","source_generation":1,"target_generation":2,
                "stream_revision":2,"audio":{"stream_id":"a","decoded_samples":960}});
        }
        assert!(admit(&phase, &original).unwrap().current());
    }
    for n in 0..11 {
        let mut forged = request.clone();
        let PeerCommand::NativeConnectionOffer(intent) = &mut forged.command else {
            unreachable!()
        };
        let marker = &mut intent.offer["replacement_preparation"];
        match n {
            0 => forged.device.id = "new".into(),
            1 => forged.key_id = "rotated".into(),
            2 => forged.credentials = vec![controller.clone()],
            3 => intent.operation_id = "other".into(),
            4 => intent.connection_id = "other".into(),
            5 => intent.by_participant = Some("other".into()),
            6 => intent.expected_revision = Some(1),
            7 => marker["operation_record_id"] = json!("other"),
            8 => marker["profile"] = json!("unknown"),
            9 => intent.offer["handoff_preparation"] = json!({}),
            _ => intent.offer["substrate"] = json!("webtransport"),
        }
        assert!(admit(&forged, &original).is_err(), "forged case {n}");
    }
    original.target.as_mut().unwrap().route_owner = original.retained_owner.clone();
    assert!(admit(&request, &original).is_err());
    original.target.as_mut().unwrap().route_owner = f.identity.clone();
    original.target.as_mut().unwrap().endpoint_revision += 1;
    assert!(admit(&request, &original).is_err());
    original.target.as_mut().unwrap().endpoint_revision -= 1;
    assert!(admit(&request, &original).unwrap().current());
    assert!(witness.current());
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &controller)
        .unwrap();
    assert!(admit(&request, &original).is_err());
    assert!(!witness.current());
    assert_no_legacy(&f);
}

#[test]
fn a_revoked_endpoint_ends_its_prepared_target() {
    let (f, original, request, _) = target_setup();
    let live = witness(&f, &original, &request);
    let generation = original
        .target
        .as_ref()
        .unwrap()
        .generation
        .clone()
        .unwrap();
    assert!(!generation.withdrawn());
    assert!(live.current());
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "revoke-target-endpoint".into(),
                endpoint_id: f.endpoint.clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    assert!(generation.withdrawn());
    assert!(!f.store.endpoint_directory().unwrap().current(&generation));
    let after = f.store.connection().unwrap().total_changes();
    assert!(f
        .store
        .admit_runtime_peer(&request, &wait(), &original)
        .is_err());
    // The refused admission recorded nothing.
    assert_eq!(f.store.connection().unwrap().total_changes(), after);
    assert_no_legacy(&f);
}

fn witness(
    f: &Fixture,
    original: &RuntimeReplacement,
    request: &PeerAuthorityRequest,
) -> crate::RuntimeSessionWitness {
    let guard = f
        .store
        .admit_runtime_peer(request, &wait(), original)
        .unwrap();
    let retained = guard.retained_custody_probe_for_test();
    let witness = guard.runtime_session_witness().unwrap();
    let copy = witness.clone();
    drop(guard);
    assert!(!retained(), "a witness retained reader custody");
    assert!(copy.current() && witness.current());
    copy
}

#[test]
fn a_binding_only_proof_cannot_become_a_replacement_target() {
    let (f, original, request, _) = target_setup();
    let live = f
        .store
        .admit_runtime_peer(&request, &wait(), &original)
        .unwrap();
    assert!(f.store.runtime_target_witness(&live).unwrap().current());
    drop(live);
    let mut binding = request.clone();
    binding.command = PeerCommand::Binding;
    assert!(f
        .store
        .admit_runtime_peer(&binding, &wait(), &original)
        .is_err());
    let mut proof = f.admit(&binding).unwrap();
    assert!(proof.current() && proof.replacement_record().is_none());
    // Internal negative fixture: even a forged command field cannot turn an
    // identity-only held fence into the target of this move.
    proof.request.command = request.command.clone();
    assert!(f.store.runtime_target_witness(&proof).is_err());
}

#[test]
fn witness_expires_and_cannot_survive_installation_retirement() {
    let (f, original, request, _) = target_setup();
    let mut guard = f
        .store
        .admit_runtime_peer(&request, &wait(), &original)
        .unwrap();
    let until = crate::now() + 2;
    guard.limit_expiry(until).unwrap();
    let short = guard.runtime_session_witness().unwrap();
    assert!(short.current());
    let remaining = until * 1000 - chrono::Utc::now().timestamp_millis();
    std::thread::sleep(Duration::from_millis(remaining.max(0) as u64 + 10));
    assert!(!short.current());
    assert!(guard.runtime_session_witness().is_none());
    drop(guard);
    let live = witness(&f, &original, &request);
    f.store.require_runtime_owner().unwrap().retire();
    assert!(!live.current());
}

#[test]
fn released_witness_loses_each_exact_session_generation_before_writer_release() {
    for name in ["role", "departure", "audience", "revocation"] {
        let (f, original, request, _) = target_setup();
        let live = witness(&f, &original, &request);
        let mut next = roster(&f, &original, 2);
        membership::change(&f, &original, |c| {
            match name {
                "role" => actor_member(&mut next, &original).role = "observer".into(),
                "departure" => actor_member(&mut next, &original).state = "left".into(),
                "audience" => {
                    next.members
                        .retain(|m| m.member.participant_id != original.participant);
                    assert_eq!(next.members.len(), 1);
                }
                "revocation" => membership::revoke(&f, c, &original),
                _ => unreachable!(),
            }
            if name != "revocation" {
                f.store.publish_runtime_roster(next).unwrap();
            }
            assert!(!live.current(), "{name}");
        });
        assert!(!live.current(), "{name}");
        let admitted = || {
            f.store
                .admit_runtime_peer(&request, &wait(), &original)
                .is_ok()
        };
        assert_eq!(admitted(), name == "role", "{name}");
        if name == "revocation" {
            membership::rejoin(&f, &original);
            assert!(
                !live.current() && !admitted(),
                "rejoining must not revive the previous epoch"
            );
        }
        if name == "role" {
            let fresh = witness(&f, &original, &request);
            assert!(fresh.current() && !live.current());
        }
    }
}

#[test]
fn target_witness_drops_all_guards_and_only_tracks_the_required_keys() {
    for fault in ["key", "device", "target", "expiry"] {
        let (f, original, request, _) = target_setup();
        let foreign = Fixture::new(600);
        let mut guard = f
            .store
            .admit_runtime_peer(&request, &wait(), &original)
            .unwrap();
        if fault == "expiry" {
            guard.limit_expiry(crate::now() + 2).unwrap();
        }
        let deadline = guard.expires_at();
        let witness = f.store.runtime_target_witness(&guard).unwrap();
        let clone = witness.clone();
        assert!(witness.current());
        assert!(foreign.store.runtime_target_witness(&guard).is_err());
        drop(guard);
        let admin = f.store.revalidate(&f.admin).unwrap();
        let unrelated = f
            .store
            .issue(&f.identity, Scope::operator(), crate::now() + 300)
            .unwrap()
            .id;
        f.store.revoke(&admin, &unrelated).unwrap();
        assert!(witness.current());
        match fault {
            "key" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "retire-key".into(),
                            key_id: "key".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "device" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeDevice {
                            operation_id: "retire-device".into(),
                            device_id: "device".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "target" => f.store.revoke(&admin, &f.user).unwrap(),
            _ => {
                let remaining = deadline * 1000 - chrono::Utc::now().timestamp_millis();
                std::thread::sleep(Duration::from_millis(remaining.max(0) as u64 + 10));
            }
        }
        assert!(!witness.current() && !clone.current(), "{fault}");
    }
}

#[test]
fn observed_public_appearance_fences_an_earlier_private_target() {
    let (f, original, request, _) = target_setup();
    let prior = witness(&f, &original, &request);
    let owner = f.store.require_runtime_owner().unwrap();
    let actor = f.store.revalidate(&f.user).unwrap();
    membership::change(&f, &original, |c| {
        let observed = crate::media_authorization::established::Key::new(
            "session-observation",
            &original.session,
            None,
        );
        let mut pending = crate::runtime_membership::Suspended::new();
        owner
            .memberships
            .suspend(&[observed].into(), &mut pending)
            .unwrap();
        assert!(pending.contains_key(&original.session));
        assert!(!prior.current());
        assert_eq!(
            owner
                .memberships
                .permit(&actor, &original)
                .err()
                .unwrap()
                .code,
            "authority-busy"
        );
        let connection = f.store.connection_with_authority(c).unwrap();
        owner.memberships.settle(&connection, pending, true);
        assert!(!prior.current());
    });
    let next = witness(&f, &original, &request);
    assert!(next.current() && !prior.current());
}

#[test]
fn controller_generation_cannot_revive_after_permission_loss_or_owner_retirement() {
    let (f, _) = setup();
    let actor = f.store.revalidate(&f.user).unwrap();
    let until = actor.expires_at;
    let pin = || f.store.observe_runtime_controller(&actor, until, &wait());
    let (_, first) = pin().unwrap();
    assert!(first.current());
    assert!(f
        .store
        .observe_runtime_controller(&actor, crate::now(), &wait())
        .is_err());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &["operation.get".into()])
        .unwrap();
    assert!(!first.current());
    assert!(pin().is_err());
    f.store
        .set_credential_operations_for_test(&admin, &f.identity, &f.user, &actor.scope.operations)
        .unwrap();
    let (_, second) = pin().unwrap();
    assert!(!first.current() && second.current());
    drop(first);
    f.store.require_runtime_owner().unwrap().retire();
    assert!(!second.current());
}

#[path = "controller_witness.rs"]
mod controller_witness;

#[test]
fn device_withdrawal_wakes_only_its_bound_endpoint_including_late_waiters() {
    use std::{
        future::Future,
        pin::pin,
        task::{Context, Waker},
    };
    let (f, original, _, _) = target_setup();
    let (other, other_original, _, _) = target_setup();
    let prior = original
        .target
        .as_ref()
        .unwrap()
        .generation
        .as_ref()
        .unwrap();
    let foreign = other_original
        .target
        .as_ref()
        .unwrap()
        .generation
        .as_ref()
        .unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut waiting = pin!(prior.invalidated());
    let mut different = pin!(foreign.invalidated());
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    assert!(different.as_mut().poll(&mut cx).is_pending());
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeDevice {
                operation_id: "retire-device".into(),
                device_id: "device".into(),
                expected_revision: 0,
            },
        )
        .unwrap();
    assert!(prior.withdrawn() && waiting.poll(&mut cx).is_ready());
    assert!(pin!(prior.invalidated()).poll(&mut cx).is_ready());
    assert!(!foreign.withdrawn() && different.poll(&mut cx).is_pending());
    assert!(other.store.endpoint_directory().unwrap().current(foreign));
}

#[test]
fn installed_target_does_not_inherit_its_controllers_credential_loss() {
    let (f, original, request, controller) = target_setup();
    let guard = f
        .store
        .admit_runtime_peer(&request, &wait(), &original)
        .unwrap();
    let signed = guard
        .runtime_session_witness()
        .unwrap()
        .signed_target_credential();
    drop(guard);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &controller).unwrap();
    assert!(signed.current());
    f.store.revoke(&admin, &f.user).unwrap();
    assert!(!signed.current());
}
