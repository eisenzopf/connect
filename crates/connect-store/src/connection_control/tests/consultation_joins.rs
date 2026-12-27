//! Controlled durable join probes; actual signed/media evidence is separate.
use super::*;
use crate::NativeConsultationOrigin;
fn fixture() -> (Fixture, NativeConsultationOrigin) {
    let f = Fixture::provisioned_session(
        vec!["audio".into(), "video".into()],
        [IdentityKind::Ai, IdentityKind::Ai, IdentityKind::System],
        None,
        "voice",
        json!({"audio":["opus","g.711-mu"], "video":["vp8"]}),
        json!({"audio":["opus"]}),
    );
    f.leave_session(2);
    let (f, _, _, origin) = consultation_reads::fixture_sources(f, false, 2);
    assert!(!f.store.native_consultation_target(&origin).unwrap().present);
    (f, origin)
}
fn receipts(f: &Fixture) -> u64 {
    // Session commands belong to the Session owner, outside the private operation index.
    let children: u64 = f.store.connection().unwrap().query_row(
        "SELECT count(*) FROM durable_journal_facts WHERE subject_kind=7 AND mutation_id GLOB 'pvj_*'",
        [],
        |row| row.get(0)
    ).unwrap();
    f.count("operations") + children
}
fn join(f: &Fixture, origin: &NativeConsultationOrigin) -> connect_protocol::Result<bool> {
    f.store
        .join_configured_native_consultant(origin, &f.keys[2], &f.endpoints[2])
}

#[test]
fn signed_consultation_revision_uses_only_its_own_published_join_without_sql() {
    use crate::runtime_membership::topology::attempts::control;
    use crate::transitions::consultation_source::{admission_revision, effective_revision};

    let (f, origin) = fixture();
    let actor = f.store.revalidate(&f.keys[0]).unwrap();
    let other = f.store.revalidate(&f.keys[1]).unwrap();
    let original = origin.request();
    let base = original.expected_revision;
    let check = |expected| {
        let mut c = f.store.connection().unwrap();
        let mut row = control::row(&c, origin.record_id(), false)
            .unwrap()
            .unwrap();
        thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        SQL.set(0);
        assert_eq!(effective_revision(&c, &row).unwrap(), expected);
        let revision =
            |who: &crate::Actor, request: &connect_protocol::transitions::TransitionRequest| {
                admission_revision(&c, who, request, &f.store).unwrap()
            };
        assert_eq!(revision(&actor, original), expected);
        assert_eq!(revision(&other, original), base);
        let mut different = original.clone();
        different.expires_at += 1;
        assert_eq!(revision(&actor, &different), base);
        different = original.clone();
        different.operation_id.push_str("-other");
        assert_eq!(revision(&actor, &different), base);
        row.digest.push('0');
        assert!(effective_revision(&c, &row).is_err());
        c.trace(None);
        assert_eq!(SQL.get(), 0, "signed join revision consulted SQLite");
    };
    check(base);
    assert!(join(&f, &origin).unwrap());
    check(base + 2);
    assert!(!join(&f, &origin).unwrap());
    check(base + 2);
}

#[test]
fn configured_join_commits_two_current_receipts_once_and_absorbs_only_its_own_revision_delta() {
    let (f, origin) = fixture();
    let before = (receipts(&f), f.count("journal"));
    assert!(join(&f, &origin).unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert!(f.count("journal") > before.1);
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
    assert!(!join(&f, &origin).unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert!(f.store.native_consultation_target(&origin).unwrap().present);
    assert!(f
        .store
        .native_consultation_origin(
            &f.keys[0],
            connect_protocol::transitions::TransitionCommand {
                operation_id: origin.request().operation_id.clone(),
                conversation_id: f.cid.clone(),
                session_id: "session".into(),
                connection_id: origin.request().connection_id.clone(),
                expected_revision: origin.request().expected_revision,
                intent: origin.request().intent.clone(),
                payload_extensions: Default::default()
            }
        )
        .is_ok());
    drop(
        f.store
            .try_acquire_authority(&[crate::AuthorityScope::conversation(
                &f.cid,
                crate::AuthorityMode::Write,
            )
            .unwrap()])
            .unwrap(),
    );
    f.session_control(
        0,
        "unrelated-role",
        origin.request().expected_revision + 2,
        Action::Role {
            participant_id: f.pids[0].clone(),
            role: "observer".into(),
        },
    )
    .unwrap();
    assert!(f.store.native_consultation_target(&origin).is_err());
    assert!(join(&f, &origin).is_err());
}
#[test]
fn configured_join_cannot_borrow_invite_accept_or_recipient_authority() {
    for mode in ["invite", "accept", "recipients"] {
        let (f, mut origin) = fixture();
        let owner = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
        let target = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.consult".into());
        let credential = if mode == "invite" {
            scope.operations.retain(|v| v != "session.invite");
            let key = f.store.issue(&owner, scope, crate::now() + 600).unwrap().id;
            origin.credential = key;
            f.keys[2].clone()
        } else {
            if mode == "accept" {
                scope.operations.retain(|v| v != "session.accept");
            } else {
                scope.recipients = vec![];
            }
            f.store
                .issue(&target, scope, crate::now() + 600)
                .unwrap()
                .id
        };
        let before = (receipts(&f), f.count("journal"));
        assert!(
            f.store
                .join_configured_native_consultant(&origin, &credential, &f.endpoints[2])
                .is_err(),
            "{mode}"
        );
        assert_eq!((receipts(&f), f.count("journal")), before);
        assert_eq!(f.count("issued_native_consultation_joins"), 0);
        assert!(!f.store.native_consultation_target(&origin).unwrap().present);
    }
}
#[test]
fn configured_join_record_failure_rolls_back_invitation_consent_and_both_receipts() {
    let (f, origin) = fixture();
    f.store
        .connection()
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER refuse_join BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind={} AND NEW.mutation_id GLOB 'private_exec_link_*_1'
         BEGIN SELECT RAISE(ABORT,'controlled join recording failure'); END;",
            connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION,
        ))
        .unwrap();
    let before = (receipts(&f), f.count("journal"));
    assert!(join(&f, &origin).is_err());
    assert_eq!((receipts(&f), f.count("journal")), before);
    assert!(!f.store.native_consultation_target(&origin).unwrap().present);
    assert_eq!(f.count("issued_native_consultation_joins"), 0);
    assert_eq!(
        f.runtime_session().session.topology_revision,
        origin.request().expected_revision
    );
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER refuse_join;")
        .unwrap();
    assert!(join(&f, &origin).unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
    assert_eq!(
        f.runtime_session().session.topology_revision,
        origin.request().expected_revision + 2
    );
}
#[test]
fn configured_join_rejects_foreign_kernel_wrong_endpoint_and_revoked_delegate() {
    let (f, origin) = fixture();
    let (other, _) = fixture();
    assert!(other
        .store
        .join_configured_native_consultant(&origin, &other.keys[2], &other.endpoints[2])
        .is_err());
    assert!(f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &f.endpoints[1])
        .is_err());
    assert!(join(&f, &origin).unwrap());
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(join(&f, &origin).is_err());
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
}

#[test]
fn configured_webtransport_join_requires_verified_native_endpoint_and_retains_current_delegate_authority(
) {
    let (f, origin) = fixture();
    let identity = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let provision = |transport, name: &str| {
        let ProvisioningOutcome::Endpoint { endpoint_id, .. } = f
            .store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::Endpoint {
                    operation_id: format!("provision-{name}"),
                    identity_id: identity.clone(),
                    device: DeviceSpec {
                        id: format!("device-{name}"),
                        kind: "desktop".into(),
                        platform: "controlled-store-test".into(),
                    },
                    transport,
                    address: format!("https://consultant.fixture.invalid/{name}"),
                    capabilities: vec!["audio".into()],
                    secret_ref: None,
                },
            )
            .unwrap()
        else {
            panic!()
        };
        endpoint_id
    };
    let endpoint = provision(EndpointTransport::Webtransport, "wt");
    let before = (receipts(&f), f.count("journal"));
    assert!(f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &endpoint)
        .is_err());
    assert_eq!((receipts(&f), f.count("journal")), before);
    let verify = |endpoint: &str, name: &str| {
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::VerifyEndpoint {
                    operation_id: format!("verify-{name}"),
                    endpoint_id: endpoint.into(),
                    expected_revision: 0,
                    evidence_ref: "controlled-store-verified-transport".into(),
                },
            )
            .unwrap();
    };
    verify(&endpoint, "wt");
    let browser = provision(EndpointTransport::Webrtc, "webrtc");
    verify(&browser, "webrtc");
    let before = (receipts(&f), f.count("journal"));
    assert!(f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &browser)
        .is_err());
    assert_eq!((receipts(&f), f.count("journal")), before);
    assert_eq!(f.count("issued_native_consultation_joins"), 0);
    assert!(f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &endpoint)
        .unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert!(!f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &endpoint)
        .unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(f
        .store
        .join_configured_native_consultant(&origin, &f.keys[2], &endpoint)
        .is_err());
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
}

#[test]
fn configured_join_waits_for_real_conversation_reader_then_commits_both_original_receipts() {
    let (f, origin) = fixture();
    let scope = crate::AuthorityScope::conversation(&f.cid, crate::AuthorityMode::Write).unwrap();
    let read = f
        .store
        .try_acquire_authority(&[crate::AuthorityScope::conversation(
            &f.cid,
            crate::AuthorityMode::Read,
        )
        .unwrap()])
        .unwrap();
    let before = (receipts(&f), f.count("journal"));
    let result = std::thread::scope(|threads| {
        let worker = threads.spawn(|| join(&f, &origin));
        crate::authority_fences::test_wait_for_writer(&f.store, &scope);
        let while_waiting = (receipts(&f), f.count("journal"));
        drop(read);
        let result = worker.join().unwrap();
        (while_waiting, result)
    });
    assert_eq!(result.0, before);
    assert!(result.1.unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert_eq!(f.count("issued_native_consultation_joins"), 1);
    assert!(!join(&f, &origin).unwrap());
    assert_eq!(receipts(&f), before.0 + 2);
    assert!(f.store.try_acquire_authority(&[scope]).is_ok());
}

#[test]
fn configured_join_recovery_requires_both_authenticated_adjacent_child_receipts() {
    for changed in ["none", "time", "orphan"] {
        let (f, origin) = fixture();
        assert!(join(&f, &origin).unwrap());
        let base = origin.request().expected_revision;
        let opened = f.restart_after(|path| {
            let c = rusqlite::Connection::open(path).unwrap();
            let (link, invite, accept): (i64, String, String) = c.query_row(
                "SELECT seq, json_extract(CAST(body AS TEXT),'$.step.link.joined.invite'),
                    json_extract(CAST(body AS TEXT),'$.step.link.joined.accept')
                 FROM durable_journal_facts WHERE subject_kind=?1 AND mutation_id GLOB 'private_exec_link_*_1'",
                [connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            ).unwrap();
            let children = connect_durable::session_journal::consultation_children(&c, link).unwrap();
            assert_eq!(children.len(), 2);
            assert_ne!(children[0].actor_k, children[1].actor_k);
            for (i, (id, kind)) in [(invite, "invite"), (accept, "accept")].into_iter().enumerate() {
                let data: Value = serde_json::from_slice(&children[i].body).unwrap();
                assert_eq!(data["request"]["operation_id"], id);
                assert_eq!(data["request"]["action"]["kind"], kind);
                assert_eq!(data["request"]["expected_revision"], base + i as u64);
                assert_eq!(children[i].revision, Some((base + i as u64 + 1) as i64));
                assert!(!children[i].deliveries.is_empty());
            }
            if changed=="orphan" {
                // A tail cut leaves two valid, independently replayable
                // Session decisions unless the reader also checks forward.
                assert_eq!(c.execute("DELETE FROM durable_journal_facts WHERE seq=?1", [link]).unwrap(),1);
            } else if changed=="time" {
                // Preserve valid JSON, both names, actor, order and revisions.
                // A changed child must still invalidate the signed binding.
                assert_eq!(c.execute(
                    "UPDATE durable_journal_facts SET occurred_ms=occurred_ms+1 WHERE seq=?1",
                    [link - 1],
                ).unwrap(), 1);
            }
        });
        assert_eq!(opened.is_err(), changed != "none", "{changed}");
    }
}
