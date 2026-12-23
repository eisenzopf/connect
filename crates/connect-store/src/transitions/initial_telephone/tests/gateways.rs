use super::*;
use crate::changed_rows::Changed as _;
fn request(f: &Fixture, name: &str, targets: Vec<String>) -> session_control::Request {
    let mut r = f.request.clone();
    r.operation_id = format!("gateway-{name}");
    r.session_id = format!("gateway-session-{name}");
    let session_control::Action::Invite { participants, .. } = &mut r.action else {
        unreachable!()
    };
    *participants = targets;
    r
}
fn apply(f: &Fixture, r: &session_control::Request) -> Result<Outcome> {
    // The controlled Session host admits on a joined Store handle.
    *f._session_host
        .reader
        .initial_telephone_gateways
        .lock()
        .unwrap() = f.store.initial_telephone_gateways.lock().unwrap().clone();
    f.store.execute(
        &f.keys[0],
        &Operation::SessionControl { request: r.clone() },
    )
}
fn endpoint_for(
    f: &Fixture,
    id: &str,
    identity: usize,
    transport: &str,
    address: &str,
) -> InitialTelephonePolicy {
    use connect_protocol::provisioning::EndpointTransport;
    let mut policy = f.policy.clone();
    policy.endpoint_id = crate::provisioning::endpoint_fixture::verified(
        &f.store,
        &f.keys[0],
        &f.ids[identity],
        id,
        "phone",
        match transport {
            "sip" => EndpointTransport::Sip,
            "telephone" => EndpointTransport::Telephone,
            _ => panic!("unexpected transport"),
        },
        address,
    );
    policy.endpoint_credential_id = f.keys[identity].clone();
    policy
}
#[test]
fn configured_gateway_tel_and_identity_selectors_keep_original_member_and_once_only_intent() {
    let f = Fixture::new();
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    for (name, target) in [
        ("tel", "tel:+15555550111".into()),
        ("identity", f.ids[1].clone()),
        ("participant", f.parts[1].clone()),
    ] {
        let r = request(&f, name, vec![target]);
        let first = apply(&f, &r).unwrap();
        assert_eq!(apply(&f, &r).unwrap(), first);
        let members = f.store.initial_telephone_invitees(&f.keys[0], &r).unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].participant_id, f.parts[1]);
        let origin = f
            .store
            .prepare_initial_telephone(&f.keys[0], r.clone(), &f.parts[1], f.policy.clone())
            .unwrap();
        assert!(
            matches!(&origin.source().parent, InitialTelephoneParent::Invitation { request, .. } if request == &r)
        );
        assert_eq!(
            origin.source().destination,
            "sip:+15555550111@127.0.0.1:5099"
        );
        assert_eq!(
            f.store
                .prepare_initial_telephone(&f.keys[0], r, &f.parts[1], f.policy.clone())
                .unwrap()
                .operation_id(),
            origin.operation_id()
        );
    }
    let c = f.store.connection().unwrap();
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.gateway_digest') IS NOT NULL",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM issued_initial_telephone_operations",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        3
    );
}
#[test]
fn configured_gateway_sip_uri_uses_only_verified_endpoint_and_exact_configured_authority() {
    let f = Fixture::new();
    let policy = endpoint_for(&f, "sip-gateway", 1, "sip", "sip:bob@127.0.0.1:5099");
    let mut wrong = policy.clone();
    wrong.sip_authority = "127.0.0.1:5100".into();
    assert_eq!(
        f.store
            .install_initial_telephone_gateways(vec![wrong])
            .unwrap_err()
            .code,
        "forbidden"
    );
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![policy.clone()])
        .unwrap();
    let r = request(&f, "sip", vec!["sip:bob@127.0.0.1:5099".into()]);
    apply(&f, &r).unwrap();
    let origin = f
        .store
        .prepare_initial_telephone(&f.keys[0], r, &f.parts[1], policy)
        .unwrap();
    assert_eq!(origin.source().destination, "sip:bob@127.0.0.1:5099");
    for target in [
        "sip:bob@127.0.0.1:5100",
        "sip:other@127.0.0.1:5099",
        "sip:bob@example.com",
    ] {
        assert_eq!(
            apply(&f, &request(&f, "unknown", vec![target.into()]))
                .unwrap_err()
                .code,
            "forbidden"
        );
    }
}
#[test]
fn gateway_selectors_refuse_current_credential_device_endpoint_host_and_recipient_withdrawal() {
    for case in [
        "missing-host",
        "closed",
        "dropped",
        "device",
        "endpoint",
        "endpoint-revision",
        "endpoint-key",
        "route-key",
        "ceiling",
        "member",
    ] {
        let mut f = Fixture::new();
        f.policy.route_credential_id = f
            .store
            .issue(&f.ids[0], crate::Scope::operator(), crate::now() + 3600)
            .unwrap()
            .id;
        let gateway = f
            .store
            .install_initial_telephone_gateways(vec![f.policy.clone()])
            .unwrap();
        if case == "closed" {
            gateway.close();
        }
        let _gateway = if matches!(case, "missing-host" | "dropped") {
            drop(gateway);
            None
        } else {
            Some(gateway)
        };
        match case {
            "device" => f.revoke_phone(),
            "endpoint" | "endpoint-revision" => crate::provisioning::endpoint_fixture::withdraw(
                &f.store,
                &f.keys[0],
                &f.policy.endpoint_id,
            ),
            "endpoint-key" | "route-key" => f
                .store
                .revoke(
                    &f.store.revalidate(&f.keys[2]).unwrap(),
                    if case == "endpoint-key" {
                        &f.policy.endpoint_credential_id
                    } else {
                        &f.policy.route_credential_id
                    },
                )
                .unwrap(),
            "ceiling" => {
                f.keys[0] = f
                    .store
                    .issue(
                        &f.ids[0],
                        crate::Scope::collaboration(vec![]),
                        crate::now() + 300,
                    )
                    .unwrap()
                    .id
            }
            "member" => f.remove_phone(),
            _ => (),
        }
        let r = request(&f, case, vec!["tel:+15555550111".into()]);
        assert!(apply(&f, &r).is_err(), "withdrawal case {case}");
        let c = f.store.connection().unwrap();
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.gateway_digest') IS NOT NULL",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM issued_initial_telephone_operations",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
    }
}
#[test]
fn uri_aliases_cannot_invite_one_participant_twice_or_resolve_an_outside_identity() {
    let f = Fixture::new();
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    let r = request(
        &f,
        "duplicate",
        vec![f.ids[1].clone(), "tel:+15555550111".into()],
    );
    assert_eq!(apply(&f, &r).unwrap_err().code, "invalid-request");
    let id = f.store.create_identity("outside-gateway").unwrap().id;
    let key = f
        .store
        .issue(&id, crate::Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    _gateway.close();
    let mut policy = f.policy.clone();
    policy.endpoint_id = crate::provisioning::endpoint_fixture::verified(
        &f.store,
        &f.keys[0],
        &id,
        "outside-endpoint",
        "phone",
        connect_protocol::provisioning::EndpointTransport::Telephone,
        "+15555550222",
    );
    policy.endpoint_credential_id = key;
    let _outside = f
        .store
        .install_initial_telephone_gateways(vec![policy])
        .unwrap();
    assert_eq!(
        apply(&f, &request(&f, "outside", vec!["tel:+15555550222".into()]))
            .unwrap_err()
            .code,
        "forbidden"
    );
}
/// OPS-006. A caller who may not reach a person gets one answer for every
/// telephone address, whether it is that person's, somebody else's or nobody's.
#[test]
fn an_unauthorized_invitation_never_tells_whose_telephone_address_it_named() {
    let f = Fixture::new();
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    let issue = |id: &str, scope| f.store.issue(id, scope, crate::now() + 300).unwrap().id;
    let outside = f.store.create_identity("no-member").unwrap().id;
    let revoked = issue(&f.ids[0], crate::Scope::operator());
    f.store
        .revoke(&f.store.revalidate(&f.keys[2]).unwrap(), &revoked)
        .unwrap();
    let answer = |key: &str, name: &str, targets: &[&str]| {
        // Only a request in its normal form reaches the target checks.
        let mut targets = targets.iter().map(|t| t.to_string()).collect::<Vec<_>>();
        targets.sort();
        f.store
            .admit_runtime_session(key, &request(&f, name, targets), None)
            .map(drop)
            .unwrap_err()
    };
    let (theirs, nobodys) = ("tel:+15555550111", "tel:+15555550999");
    let callers = [
        ("invented", "no-such-credential".into(), "unauthorized"),
        ("revoked", revoked, "unauthorized"),
        (
            "outside",
            issue(&outside, crate::Scope::operator()),
            "forbidden",
        ),
        (
            "no-invite-right",
            issue(&f.ids[0], crate::Scope::messaging(vec!["*".into()])),
            "forbidden",
        ),
        (
            "no-recipients",
            issue(&f.ids[0], crate::Scope::collaboration(vec![])),
            "forbidden",
        ),
        (
            "other-recipients",
            issue(
                &f.ids[0],
                crate::Scope::collaboration(vec![f.ids[2].clone()]),
            ),
            "forbidden",
        ),
    ];
    for (name, key, code) in &callers {
        let expected = answer(key, name, &[nobodys]);
        assert_eq!(expected.code, *code, "{name}");
        for targets in [
            vec![theirs],
            vec![theirs, &f.parts[1]],
            vec![theirs, &f.ids[1]],
            vec![theirs, &f.parts[2]],
            vec![nobodys, &f.parts[1]],
            vec![nobodys, &f.parts[2]],
        ] {
            assert_eq!(answer(key, name, &targets), expected, "{name} {targets:?}");
        }
    }
    // An issuer who may reach that person is told what is wrong.
    let error = answer(&f.keys[0], "allowed", &[theirs, &f.parts[1]]);
    assert_eq!(error.code, "invalid-request");
}
#[test]
fn original_uri_receipt_cannot_retarget_after_endpoint_revocation_and_address_reassignment() {
    let f = Fixture::new();
    let old = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    let r = request(&f, "frozen", vec!["tel:+15555550111".into()]);
    let first = apply(&f, &r).unwrap();
    {
        let c = f.store.connection().unwrap();
        assert!(c
            .execute(
                "UPDATE session_invitation_gateway_targets SET reference='tel:+15555550999'",
                []
            )
            .is_err());
        assert!(c
            .execute("DELETE FROM session_invitation_gateway_targets", [])
            .is_err());
        drop(c);
        crate::provisioning::endpoint_fixture::withdraw(
            &f.store,
            &f.keys[0],
            &f.policy.endpoint_id,
        );
    }
    old.close();
    let replacement = endpoint_for(&f, "reassigned-phone", 2, "telephone", "+15555550111");
    let _new = f
        .store
        .install_initial_telephone_gateways(vec![replacement.clone()])
        .unwrap();
    assert_eq!(apply(&f, &r).unwrap(), first);
    assert_eq!(
        f.store.initial_telephone_invitees(&f.keys[0], &r).unwrap()[0].participant_id,
        f.parts[1]
    );
    assert!(f
        .store
        .prepare_initial_telephone(&f.keys[0], r.clone(), &f.parts[1], f.policy.clone())
        .is_err());
    assert!(f
        .store
        .prepare_initial_telephone(&f.keys[0], r, &f.parts[2], replacement.clone())
        .is_err());
    let fresh = request(&f, "new-intent", vec!["tel:+15555550111".into()]);
    apply(&f, &fresh).unwrap();
    assert_eq!(
        f.store
            .prepare_initial_telephone(&f.keys[0], fresh, &f.parts[2], replacement)
            .unwrap()
            .source()
            .target
            .participant_id,
        f.parts[2]
    );
}
#[test]
fn gateway_resolution_and_invitation_rows_roll_back_together_then_same_intent_recovers() {
    let f = Fixture::new();
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    let r = request(&f, "storage", vec!["tel:+15555550111".into()]);
    f.store.connection().unwrap().execute_batch("CREATE TRIGGER fail_gateway_capture BEFORE INSERT ON durable_journal_deliveries WHEN EXISTS(SELECT 1 FROM durable_journal_facts f WHERE f.seq=NEW.seq AND f.subject_kind=7 AND f.mutation_id='gateway-storage') BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    assert_eq!(apply(&f, &r).unwrap_err().code, "storage-unavailable");
    {
        let c = f.store.connection().unwrap();
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.request.session_id')=?1",
                [&r.session_id],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        assert_eq!(
            c.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.gateway_digest') IS NOT NULL",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
            0
        );
        c.execute_batch("DROP TRIGGER fail_gateway_capture")
            .unwrap();
    }
    let first = apply(&f, &r).unwrap();
    assert_eq!(apply(&f, &r).unwrap(), first);
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND json_extract(CAST(body AS TEXT),'$.gateway_digest') IS NOT NULL",
                [],
                |r| r.get::<_, u64>(0)
            )
            .unwrap(),
        1
    );
}

#[test]
fn frozen_uri_revision_cannot_adopt_a_later_verified_endpoint_revision() {
    let f = Fixture::new();
    let _gateway = f
        .store
        .install_initial_telephone_gateways(vec![f.policy.clone()])
        .unwrap();
    let original = request(&f, "old-revision", vec!["tel:+15555550111".into()]);
    let first = apply(&f, &original).unwrap();
    f.store
        .execute_provisioning(
            &f.keys[0],
            connect_protocol::provisioning::ProvisioningCommand::VerifyEndpoint {
                operation_id: "later-verification".into(),
                endpoint_id: f.policy.endpoint_id.clone(),
                expected_revision: 1,
                evidence_ref: "later-confirmed-endpoint".into(),
            },
        )
        .unwrap();
    // Receipt replay is history; it cannot renew a pending physical target.
    assert_eq!(apply(&f, &original).unwrap(), first);
    assert_eq!(
        f.store
            .prepare_initial_telephone(&f.keys[0], original, &f.parts[1], f.policy.clone(),)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .connection()
            .unwrap()
            .query_row(
                "SELECT count(*) FROM issued_initial_telephone_operations",
                [],
                |r| r.get::<_, u64>(0),
            )
            .unwrap(),
        0
    );
    let fresh = request(&f, "new-revision", vec!["tel:+15555550111".into()]);
    apply(&f, &fresh).unwrap();
    let origin = f
        .store
        .prepare_initial_telephone(&f.keys[0], fresh, &f.parts[1], f.policy.clone())
        .unwrap();
    assert_eq!(origin.source().endpoint_revision, 2);
}
