//! Controlled reservation and authorization evidence only; no physical SIP IO.
use crate::transitions::private_execution::sip::reservation::{slot, Issued, Slot};
use initial::faults;

fn current(f: &Fixture, origin: &NativeConsultationOrigin) -> Box<Issued> {
    let Slot::Issued(issued) = slot(&f.store.connection().unwrap(), origin.record_id()).unwrap()
    else {
        panic!("missing mounted private SIP reservation");
    };
    issued
}
fn occupied(f: &Fixture) -> usize {
    crate::connection_control::occupied_connections(&f.store.connection().unwrap()).unwrap()
}

mod initial;
mod planning;
mod scheduling;
use super::super::private_consultation as private;
use super::*;
use crate::{AuthorityMode, AuthorityScope, InitialTelephonePolicy, NativeConsultationOrigin};

// The database backup excludes the installation key. Store::open replays
// signed controls before the test writer is attached, so restore the same
// isolated verifier first, including for snapshots with damaged consent.
fn open_backup(f: &Fixture, path: &std::path::Path) -> Result<Store> {
    let verifier = |db: &std::path::Path| {
        let mut file = db.as_os_str().to_owned();
        file.push(".durable-installation");
        std::path::PathBuf::from(file)
    };
    let destination = verifier(path);
    assert!(!destination.exists());
    std::fs::copy(verifier(f.store.path()), destination).unwrap();
    Store::open_owned_for_test(path, Limits::default())
}

fn fixture() -> (Fixture, NativeConsultationOrigin, InitialTelephonePolicy) {
    let (f, _sources, origin, policy) = fixture_with_sources();
    (f, origin, policy)
}
fn fixture_with_sources() -> (
    Fixture,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    NativeConsultationOrigin,
    InitialTelephonePolicy,
) {
    fixture_for(IdentityKind::External)
}
fn fixture_for(
    kind: IdentityKind,
) -> (
    Fixture,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    NativeConsultationOrigin,
    InitialTelephonePolicy,
) {
    fixture_with_route(kind, false)
}
fn fixture_with_route(
    kind: IdentityKind,
    independent_route: bool,
) -> (
    Fixture,
    Vec<std::sync::Arc<crate::NativeMediaOrigin>>,
    NativeConsultationOrigin,
    InitialTelephonePolicy,
) {
    let (f, sources, _, origin) = consultation_reads::fixture_with_consultant(kind, false);
    let route = if independent_route {
        f.store
            .create_identity("private-sip-route-owner")
            .unwrap()
            .id
    } else {
        f.store.revalidate(&f.keys[3]).unwrap().identity_id
    };
    let policy = phone_of(&f, 2, &route);
    (f, sources, origin, policy)
}

/// A verified telephone of this person, dialled through this route's owner.
pub(super) fn phone_of(f: &Fixture, person: usize, route: &str) -> InitialTelephonePolicy {
    let route_admin = f
        .store
        .issue(route, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
        .store
        .execute_provisioning(
            &route_admin,
            ProvisioningCommand::Endpoint {
                operation_id: "private-sip-endpoint".into(),
                identity_id: f.store.revalidate(&f.keys[person]).unwrap().identity_id,
                device: DeviceSpec {
                    id: "private-sip-device".into(),
                    kind: "telephone".into(),
                    platform: "controlled-store-fixture".into(),
                },
                transport: EndpointTransport::Telephone,
                address: "+14155550123".into(),
                capabilities: vec!["audio".into()],
                secret_ref: Some("private-sip-route".into()),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute_provisioning(
            &route_admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: "verify-private-sip-endpoint".into(),
                endpoint_id: endpoint_id.clone(),
                expected_revision: 0,
                evidence_ref: "controlled-store-fixture".into(),
            },
        )
        .unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("sip_dial".into());
    let route_credential = f.store.issue(route, scope, crate::now() + 600).unwrap().id;
    InitialTelephonePolicy {
        endpoint_id,
        endpoint_credential_id: f.keys[person].clone(),
        route_credential_id: route_credential,
        route_reference: "private-sip-route".into(),
        sip_authority: "127.0.0.1:5099".into(),
        timeout_seconds: 30,
        release_unanswered: false,
    }
}

fn counts(f: &Fixture) -> Vec<u64> {
    [
        "operations",
        "operation_effects",
        "journal",
        "connection_offers",
        "issued_initial_telephone_operations",
        "native_connection_lifetimes",
        "sip_legs",
        "external_effects",
    ]
    .iter()
    .map(|name| f.count(name))
    .collect()
}

#[test]
fn sip_reservation_is_fresh_metadata_with_stable_replay_and_no_idle_readers_or_call() {
    let (f, origin, policy) = fixture();
    let before = counts(&f);
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    assert_eq!(reservation.consultation_record_id(), origin.record_id());
    assert_eq!(reservation.participant_id(), f.pids[2]);
    assert_eq!(occupied(&f), 4);
    assert_eq!(counts(&f), before);
    f.store
        .validate_sip_consultation_reservation(&reservation)
        .unwrap();
    let replay = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    assert_eq!(replay.connection_id(), reservation.connection_id());
    assert_eq!(f.count("issued_sip_consultation_reservations"), 1);
    let mut changed = policy.clone();
    changed.sip_authority = "127.0.0.1:5098".into();
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, changed)
        .is_err());
    for key in [&f.keys[0], &f.keys[2], &policy.route_credential_id] {
        let actor = f.store.revalidate(key).unwrap();
        drop(
            f.store
                .try_acquire_authority(&[AuthorityScope::identity(
                    &actor.identity_id,
                    AuthorityMode::Write,
                )
                .unwrap()])
                .unwrap(),
        );
    }
    drop(
        f.store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
            ])
            .unwrap(),
    );
    let issued = current(&f, &origin);
    assert_eq!(issued.leg.connection, reservation.connection_id());
    assert!(issued.usable(false));
    assert!(!issued.linked && !issued.discarded);
    let row: (String, u64, Option<String>, Option<String>) = f.store.connection().unwrap().query_row(
        "SELECT state,generation,observed_runtime_id,readiness_json FROM current_native_connections WHERE id=?1", [reservation.connection_id()],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
    assert_eq!(row, ("preparing".into(), 1, None, None));
    assert_eq!(counts(&f), before);
}

#[test]
fn sip_reservation_hides_metadata_and_never_asserts_a_current_physical_source() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    for index in 0..4 {
        let snapshot = f
            .store
            .conversation_snapshot(&f.keys[index], &f.cid, Default::default())
            .unwrap();
        let events = f
            .store
            .conversation_events(&f.keys[index], &f.cid, Default::default())
            .unwrap();
        let raw = serde_json::to_string(&(snapshot, events)).unwrap();
        assert_eq!(
            raw.contains(reservation.connection_id()),
            index == 0 || index == 2,
            "identity {index}"
        );
    }
    let c = f.store.connection().unwrap();
    assert!(private::observation_allowed(
        &c,
        reservation.connection_id(),
        &[(f.pids[0].clone(), 1), (f.pids[2].clone(), 1)]
    )
    .unwrap());
    for selected in [&[(f.pids[1].clone(), 1)][..], &[(f.pids[2].clone(), 2)][..]] {
        assert!(!private::observation_allowed(&c, reservation.connection_id(), selected).unwrap());
    }
    assert!(
        !private::observation_source_current(&f.store, &c, reservation.connection_id()).unwrap()
    );
}

#[test]
fn sip_reservation_cannot_be_borrowed_by_public_or_private_native_offers() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    let before = counts(&f);
    let mut offer = f.request(2, "borrowed-private-sip");
    offer.intent.connection_id = reservation.connection_id().into();
    assert_eq!(f.apply(2, offer.clone()).unwrap_err().code, "conflict");
    assert_eq!(counts(&f), before);
    offer.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    assert!(f
        .store
        .register_native_consultation_leg(&origin, offer.intent.clone(), &offer.endpoint_id)
        .is_err());
    assert!(f.apply(2, offer.clone()).is_err());
    offer.intent.connection_id = "other-native-private-candidate".into();
    assert!(f
        .store
        .register_native_consultation_leg(&origin, offer.intent, &offer.endpoint_id)
        .is_err());
    assert_eq!(f.count("issued_native_consultation_legs"), 0);
    // The occupied name is rejected at admission. No accepted command
    // or public offer exists to replay against this private reservation.
    assert_eq!(counts(&f), before);
    let issued = current(&f, &origin);
    assert_eq!(issued.leg.connection, reservation.connection_id());
    assert!(!issued.linked && !issued.discarded);
}

#[test]
fn native_candidate_prevents_a_second_sip_candidate_without_partial_reservation() {
    let (f, origin, policy) = fixture();
    let mut offer = f.request(2, "native-before-sip");
    offer.intent.offer["private_consultation"] =
        json!({"profile":"connect-private-audio-v1","operation_record_id":origin.record_id()});
    f.store
        .register_native_consultation_leg(&origin, offer.intent, &offer.endpoint_id)
        .unwrap();
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .is_err());
    assert_eq!(occupied(&f), 3);
    assert_eq!(f.count("issued_sip_consultation_reservations"), 0);
}

#[test]
fn sip_reservation_rechecks_each_authority_and_exact_endpoint_and_epoch() {
    for fault in 0..16 {
        let (f, origin, policy) = fixture();
        let reservation = f
            .store
            .reserve_sip_consultation_leg(&origin, policy.clone())
            .unwrap();
        let mut reservation = reservation;
        match fault {
            0 => faults::revoke(&f, &f.keys[0]),
            1 => faults::revoke(&f, &policy.endpoint_credential_id),
            2 => faults::revoke(&f, &policy.route_credential_id),
            3 => faults::clear_operations(&f, &policy.endpoint_credential_id),
            4 => faults::clear_operations(&f, &policy.route_credential_id),
            5 | 6 => {
                let key = if fault == 5 {
                    &policy.endpoint_credential_id
                } else {
                    &policy.route_credential_id
                };
                let id = f.store.revalidate(key).unwrap().identity_id;
                let writer = f
                    .store
                    .try_acquire_authority(&[
                        AuthorityScope::identity(&id, AuthorityMode::Write).unwrap()
                    ])
                    .unwrap();
                let c = f.store.connection_with_authority(&writer).unwrap();
                crate::identity::direct::Directory::restrict_for_test(&c, key, false);
            }
            7 => reservation = reservation.altered_for_test("revision", ""),
            8 => faults::endpoint(&f, &policy),
            9 => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeDevice {
                            operation_id: "withdraw-sip-device".into(),
                            device_id: "private-sip-device".into(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            10 => {
                let owner = f
                    .store
                    .revalidate(&policy.route_credential_id)
                    .unwrap()
                    .identity_id;
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeIdentity {
                            operation_id: "withdraw-sip-route".into(),
                            identity_id: owner,
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            11 => faults::remove(&f, 2),
            12 => faults::leave(&f, 2),
            // The pre-allocation slot has no writable generation or observed
            // runtime. A new slot identity or a foreign issuer cannot reuse it.
            13 => reservation = reservation.altered_for_test("connection", "other-generation"),
            14 => reservation = reservation.altered_for_test("runtime", "foreign-runtime"),
            _ => faults::cancel(&f, &origin),
        }
        assert!(
            f.store
                .validate_sip_consultation_reservation(&reservation)
                .is_err(),
            "fault {fault}"
        );
        assert_eq!(f.count("issued_sip_consultation_reservations"), 1);
        assert_eq!(f.count("issued_initial_telephone_operations"), 0);
    }
}

#[test]
fn sip_reservation_capacity_refusal_and_unused_retirement_do_not_leak_slots() {
    let (mut f, origin, policy) = fixture();
    f.store.limits.connections = 3;
    let before = counts(&f);
    let error = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap_err();
    assert_eq!(error.code, "capacity-exceeded");
    assert_eq!(occupied(&f), 3);
    assert_eq!(f.count("issued_sip_consultation_reservations"), 0);
    f.store.limits.connections = 4;
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    f.store
        .retire_unused_sip_consultation_reservation(&reservation)
        .unwrap();
    assert_eq!(occupied(&f), 3);
    let replay = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    assert_eq!(replay.connection_id(), reservation.connection_id());
    assert!(f
        .store
        .validate_sip_consultation_reservation(&replay)
        .is_err());
    assert_eq!(counts(&f), before);
}

#[test]
fn sip_reservation_original_scope_must_authorize_both_private_identities() {
    for endpoint in [true, false] {
        for allowed in [0, 2] {
            let (f, origin, mut policy) = fixture();
            let identity = f.store.revalidate(&f.keys[allowed]).unwrap().identity_id;
            let key = if endpoint {
                &mut policy.endpoint_credential_id
            } else {
                &mut policy.route_credential_id
            };
            let actor = f.store.revalidate(key).unwrap();
            let mut scope = actor.scope;
            scope.recipients = vec![identity];
            *key = f
                .store
                .issue(&actor.identity_id, scope, crate::now() + 600)
                .unwrap()
                .id;
            let result = f.store.reserve_sip_consultation_leg(&origin, policy);
            // An endpoint implicitly permits its own identity. Naming the
            // primary then covers both peers. A route owner needs both.
            if endpoint && allowed == 0 {
                f.store
                    .validate_sip_consultation_reservation(&result.unwrap())
                    .unwrap();
                assert_eq!(occupied(&f), 4);
            } else {
                assert!(result.is_err());
                assert_eq!(occupied(&f), 3);
                assert_eq!(f.count("issued_sip_consultation_reservations"), 0);
            }
        }
    }
}

#[test]
fn sip_reservation_is_immutable_and_retirement_survives_revocation_without_resurrection() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    let before = counts(&f);
    let issued = current(&f, &origin);
    crate::transitions::private_execution::links::refuse_reissue_for_test(
        &f.store,
        origin.record_id(),
    );
    let mut changed = policy.clone();
    changed.route_reference = "changed-route".to_owned();
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, changed)
        .is_err());
    faults::revoke(&f, &f.keys[0]);
    assert!(f
        .store
        .validate_sip_consultation_reservation(&reservation)
        .is_err());
    f.store
        .retire_unused_sip_consultation_reservation(&reservation)
        .unwrap();
    f.store
        .retire_unused_sip_consultation_reservation(&reservation)
        .unwrap();
    let retired = current(&f, &origin);
    assert!(retired.discarded && !retired.usable(false));
    assert_eq!(retired.leg.connection, issued.leg.connection);
    assert_eq!(retired.leg.sip_policy, issued.leg.sip_policy);
    assert_eq!(retired.runtime, issued.runtime);
    assert_eq!(occupied(&f), 3);
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .is_err());
    assert_eq!(counts(&f), before);
}

#[test]
fn sip_reservation_cleanup_refuses_foreign_owner_or_observed_physical_custody() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    let foreign = Fixture::new();
    assert!(foreign
        .store
        .validate_sip_consultation_reservation(&reservation)
        .is_err());
    assert!(foreign
        .store
        .retire_unused_sip_consultation_reservation(&reservation)
        .is_err());
    let initial = f
        .store
        .prepare_private_initial_telephone(&reservation)
        .unwrap();
    let _signal = initial::signaling(&f, &initial);
    let issued = current(&f, &origin);
    assert!(issued.linked && !issued.discarded);
    assert!(f
        .store
        .retire_unused_sip_consultation_reservation(&reservation)
        .is_err());
    let after = current(&f, &origin);
    assert_eq!(after.leg.connection, issued.leg.connection);
    assert!(after.linked && !after.discarded);
    assert_eq!(occupied(&f), 4);
}

#[test]
fn sip_reservation_cannot_rebind_to_a_later_membership_epoch() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    let member = f.remove_member(2);
    f.change_member(
        &f.admin,
        "readmit-sip-peer".into(),
        connect_protocol::membership::MembershipAction::Add {
            identity_id: member.identity_id,
            kind: member.kind,
            role: "participant".into(),
        },
    );
    let next = f
        .store
        .membership_snapshot(&f.admin, &f.cid)
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.participant_id == f.pids[2])
        .unwrap();
    assert!(next.active);
    assert_eq!(next.membership_epoch, member.membership_epoch + 1);
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.keys[2]).unwrap();
    assert!(!private::visible(&c, &actor, reservation.connection_id()).unwrap());
    drop(c);
    assert!(f
        .store
        .validate_sip_consultation_reservation(&reservation)
        .is_err());
    f.store
        .retire_unused_sip_consultation_reservation(&reservation)
        .unwrap();
}

#[test]
fn sip_reservation_canonical_connection_and_route_owner_cannot_be_rewritten() {
    let (f, origin, policy) = fixture();
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    let peer = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let connect_protocol::Outcome::Session(other) = f
        .store
        .execute(
            &f.keys[0],
            &Operation::SessionInvite {
                request_id: "other-sip-reservation-session".into(),
                conversation_id: f.cid.clone(),
                participant_id: peer,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!("sibling Session was not created");
    };
    for (field, replacement) in [
        ("endpoint", f.endpoints[2].as_str()),
        ("epoch", ""),
        ("session", other.id.as_str()),
        ("secret", "changed-route"),
        ("route", policy.endpoint_credential_id.as_str()),
    ] {
        let forged = reservation.altered_for_test(field, replacement);
        assert!(
            f.store
                .validate_sip_consultation_reservation(&forged)
                .is_err(),
            "{field}"
        );
        assert!(
            f.store
                .retire_unused_sip_consultation_reservation(&forged)
                .is_err(),
            "{field}"
        );
    }
    f.store
        .validate_sip_consultation_reservation(&reservation)
        .unwrap();
}

#[test]
fn sip_reservation_refuses_unknown_physical_custody_before_creating_a_slot() {
    let (f, sources, origin, policy) = fixture_with_sources();
    f.store
        .unknown_observation_for_test(sources[2].connection_id());
    assert!(crate::transitions::private_execution::sip::session_unknown(
        &f.store.connection().unwrap(),
        &origin.request().session_id
    )
    .unwrap());
    let before = counts(&f);
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .is_err());
    assert_eq!(occupied(&f), 3);
    assert_eq!(f.count("issued_sip_consultation_reservations"), 0);
    assert_eq!(counts(&f), before);
}

#[test]
fn protected_target_reports_its_original_sip_candidate_without_native_registration_or_io() {
    let (f, origin, policy) = fixture();
    let before = f.store.native_consultation_target(&origin).unwrap();
    assert!(!before.registered && before.candidate_kind.is_none());
    let reserved = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    let target = f.store.native_consultation_target(&origin).unwrap();
    assert!(target.registered);
    assert_eq!(target.candidate_kind.as_deref(), Some("sip"));
    assert_eq!(target.participant_id, reserved.participant_id());
    assert_eq!(target.identity_id, before.identity_id);
    assert_eq!(f.count("issued_native_consultation_legs"), 0);
    assert_eq!(f.count("issued_initial_telephone_operations"), 0);
}

#[test]
fn mounted_sip_reserve_replay_and_discard_preserve_capacity_without_relation_reads() {
    use crate::connection_control::{ledger_name_taken, occupied_connections};
    use crate::SipConsultationReservation;
    thread_local! {
        static READS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }
    fn trace(sql: &str) {
        let sql = sql.to_ascii_lowercase();
        if [
            "issued_sip_consultation_reservations",
            "consultation_candidate_bindings",
            "issued_initial_telephone_operations",
            "current_native_connections",
            "handoff_members",
            "connect_current_participants_v161",
            "issued_consultation_effects",
            "private_execution_operations",
            "durable_operations",
            "from endpoints",
        ]
        .iter()
        .any(|relation| sql.contains(relation))
        {
            READS.set(READS.get() + 1);
        }
    }
    let (mut f, origin, policy) = fixture();
    let used = |store: &Store| occupied_connections(&store.connection().unwrap()).unwrap();
    let original = used(&f.store);
    assert_eq!(original, 3);
    f.store.connection().unwrap().trace(Some(trace));
    let before = f.store.native_consultation_target(&origin).unwrap();
    assert!(before.present && !before.registered && before.candidate_kind.is_none());
    f.store.limits.connections = original;
    let refused = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap_err();
    assert_eq!(refused.code, "capacity-exceeded");
    f.store.limits.connections += 1;
    let reservation = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    let id = reservation.connection_id();
    let after = f.store.native_consultation_target(&origin).unwrap();
    assert!(after.present && after.registered);
    assert_eq!(after.identity_id, before.identity_id);
    assert_eq!(after.participant_id, reservation.participant_id());
    assert_eq!(after.candidate_kind.as_deref(), Some("sip"));
    assert_eq!(used(&f.store), original + 1);
    f.store
        .validate_sip_consultation_reservation(&reservation)
        .unwrap();
    let replay = f
        .store
        .reserve_sip_consultation_leg(&origin, policy.clone())
        .unwrap();
    assert_eq!(replay.connection_id(), id);
    let mut changed = policy.clone();
    changed.sip_authority = "127.0.0.1:5098".into();
    assert!(f
        .store
        .reserve_sip_consultation_leg(&origin, changed)
        .is_err());
    {
        let c = f.store.connection().unwrap();
        assert!(ledger_name_taken(&c, id).unwrap());
        assert_eq!(
            SipConsultationReservation::from_connection(&f.store, &c, id)
                .unwrap()
                .consultation_record_id(),
            origin.record_id()
        );
        assert!(
            SipConsultationReservation::from_connection(&f.store, &c, "no-issued-leg").is_err()
        );
    }
    f.store
        .retire_unused_sip_consultation_reservation(&reservation)
        .unwrap();
    f.store
        .retire_unused_sip_consultation_reservation(&replay)
        .unwrap();
    let retired = f
        .store
        .reserve_sip_consultation_leg(&origin, policy)
        .unwrap();
    assert_eq!(retired.connection_id(), id);
    assert!(f
        .store
        .validate_sip_consultation_reservation(&retired)
        .is_err());
    assert!(ledger_name_taken(&f.store.connection().unwrap(), id).unwrap());
    assert_eq!(used(&f.store), original);
    f.store.connection().unwrap().trace(None);
    assert_eq!(READS.get(), 0);
}
