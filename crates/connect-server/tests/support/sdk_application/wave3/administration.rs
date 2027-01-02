//! Group `administration`: the trusted administration functions of
//! `AdministrativeClient`, each against the real server.
use super::*;
use connect_client::sdk::{
    ApproveEnrollment, ErrorKind, IssueScopedCredential, IssueUserDelegation,
};
use connect_client::sdk::{
    GetIncomingContact, ListIncomingContacts, RejectIncomingContact, ResolveIncomingContact,
};
use connect_protocol::enrollment::EnrollmentTransport;
use connect_protocol::incoming_contacts::{IncomingContactOutcome, IncomingContactState};

pub(crate) async fn functions_match_http() {
    let f = Fixture::with_membership_scope("EdDSA", 32, true).await;
    let (f, held) = incoming_contacts::prepare(f).await;
    // The installation's administrator, on a device of their own.
    let root = f.server.store.authenticate(&f.admin).unwrap().identity_id;
    let operator = party(&f, &root, 1, Scope::operator());
    let admin = administrative(&f, operator).await;
    // The same person without the administrator's right.
    let ordinary = party(
        &f,
        &f.client.identity_id,
        2,
        Scope::collaboration(vec!["*".into()]),
    );
    let plain = administrative(&f, ordinary).await;
    credentials(&f, &admin, &plain).await;
    enrollments(&f, &admin, &plain).await;
    delegations(&f, &plain).await;
    contacts(&f, &held, &admin, &plain).await;
    admin.close(options()).await.unwrap();
    plain.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

async fn credentials(f: &Fixture, admin: &AdministrativeClient, plain: &AdministrativeClient) {
    let input = || IssueScopedCredential {
        identity_id: f.client.identity_id.clone(),
        operations: vec!["operation.get".into()],
        recipients: vec![f.peer.identity_id.clone()],
        expires_at: chrono::Utc::now().timestamp() / 10 * 10 + 240,
    };
    let original = input();
    let issued = admin
        .issue_scoped_credential(original.clone(), mutation("w3-credential"))
        .await
        .unwrap();
    assert_eq!(issued.operation_id, "w3-credential");
    assert_eq!(issued.identity_id, f.client.identity_id);
    assert_eq!(issued.operations, vec!["operation.get".to_owned()]);
    assert_eq!(issued.recipients, vec![f.peer.identity_id.clone()]);
    assert_eq!(issued.expires_at, original.expires_at);
    // The server holds exactly this credential: the secret signs in as it.
    let actor = f.server.store.authenticate(&issued.credential).unwrap();
    assert_eq!(actor.credential_id, issued.credential_id);
    // An exact repeat under the same ID answers the same credential.
    let again = admin
        .issue_scoped_credential(original.clone(), mutation("w3-credential"))
        .await
        .unwrap();
    assert!(again == issued, "the repeat answers the original");
    // A changed body under the same ID is refused.
    let mut changed = original.clone();
    changed.expires_at += 10;
    assert_refused(
        admin
            .issue_scoped_credential(changed, mutation("w3-credential"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("credential.issue", "w3-credential")),
    );
    // Without the administrator's right.
    assert_refused(
        plain
            .issue_scoped_credential(input(), mutation("w3-credential-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("credential.issue", "w3-credential-plain")),
    );
    assert!(f.server.store.authenticate(&issued.credential).is_ok());
    // Wrong input.
    let mut unknown = input();
    unknown.identity_id = "no-such-identity".into();
    assert_refused(
        admin
            .issue_scoped_credential(unknown, mutation("w3-credential-unknown"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("credential.issue", "w3-credential-unknown")),
    );
    let mut past = input();
    past.expires_at = 5;
    assert_refused(
        admin
            .issue_scoped_credential(past, mutation("w3-credential-past"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("credential.issue", "w3-credential-past")),
    );
    let mut extended = mutation("w3-credential-extended");
    extended.extensions = Some(Default::default());
    assert_not_sent(
        admin.issue_scoped_credential(input(), extended).await,
        ErrorKind::Validation,
    );

    // The helper line of Node and Python calls the same function: the same
    // request under the same ID answers the same credential.
    let body = json!({"identity_id":original.identity_id,"operations":original.operations,"recipients":original.recipients,"expires_at":original.expires_at});
    let action = |route: &str, id: &str| json!({"type":"administration_http","route":route,"body":body,"mutation":{"operation_id":id}});
    same(
        admin_line(admin, action("credential.issue", "w3-credential")).await,
        &issued,
    );
    assert_refused(
        admin_line(
            plain,
            action("credential.issue", "w3-credential-plain-line"),
        )
        .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("credential.issue", "w3-credential-plain-line")),
    );
    // Wrong lines are refused before anything is sent.
    line_refused(admin_line(admin, action("credential.mint", "w3-line-1")).await);
    let mut with_id = action("credential.issue", "w3-line-2");
    with_id["id"] = json!("some-id");
    line_refused(admin_line(admin, with_id).await);
    let mut unknown_field = action("credential.issue", "w3-line-3");
    unknown_field["body"]["operation_id"] = json!("w3-line-3");
    line_refused(admin_line(admin, unknown_field).await);
    let mut no_mutation = action("credential.issue", "w3-line-4");
    no_mutation.as_object_mut().unwrap().remove("mutation");
    line_refused(admin_line(admin, no_mutation).await);
}

fn approval(f: &Fixture, id: &str) -> ApproveEnrollment {
    let key = ed25519_dalek::SigningKey::from_bytes(&[42; 32]);
    ApproveEnrollment {
        completion_operation_id: format!("complete-{id}"),
        identity_id: f.client.identity_id.clone(),
        device: DeviceSpec {
            id: format!("device-{id}"),
            kind: "desktop".into(),
            platform: "wave3-fixture".into(),
        },
        key_id: format!("key-{id}"),
        algorithm: SigningAlgorithm::EdDSA,
        public_key: URL_SAFE_NO_PAD.encode(key.verifying_key().to_bytes()),
        transport: EnrollmentTransport::Quic,
        endpoint_address: format!("quic://device.fixture.invalid:4443/{id}"),
        capabilities: vec!["control".into(), "data".into()],
        browser_origin: None,
        operations: vec!["operation.get".into()],
        recipients: vec![f.peer.identity_id.clone()],
        credential_expires_at: chrono::Utc::now().timestamp() / 10 * 10 + 240,
        challenge_expires_at: chrono::Utc::now().timestamp() / 10 * 10 + 120,
    }
}

async fn enrollments(f: &Fixture, admin: &AdministrativeClient, plain: &AdministrativeClient) {
    let original = approval(f, "w3");
    let offer = admin
        .approve_enrollment(original.clone(), mutation("w3-approve"))
        .await
        .unwrap();
    assert_eq!(offer.request.operation_id, "w3-approve");
    assert_eq!(offer.request.key_id, "key-w3");
    assert_eq!(
        offer.installation_id,
        f.server.store.installation_id().unwrap()
    );
    let again = admin
        .approve_enrollment(original.clone(), mutation("w3-approve"))
        .await
        .unwrap();
    assert!(again == offer, "the repeat answers the original offer");
    let mut changed = original.clone();
    changed.capabilities = vec!["control".into()];
    assert_refused(
        admin
            .approve_enrollment(changed, mutation("w3-approve"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("enrollment.approve", "w3-approve")),
    );
    assert_refused(
        plain
            .approve_enrollment(approval(f, "w3-plain"), mutation("w3-approve-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("enrollment.approve", "w3-approve-plain")),
    );
    let mut late = approval(f, "w3-late");
    late.challenge_expires_at += 3600;
    late.credential_expires_at += 7200;
    assert_refused(
        admin
            .approve_enrollment(late, mutation("w3-approve-late"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("enrollment.approve", "w3-approve-late")),
    );

    // The helper line of the approval, again under its ID.
    let body = json!({
        "completion_operation_id": original.completion_operation_id,
        "identity_id": original.identity_id,
        "device": original.device,
        "key_id": original.key_id,
        "algorithm": original.algorithm,
        "public_key": original.public_key,
        "transport": original.transport,
        "endpoint_address": original.endpoint_address,
        "capabilities": original.capabilities,
        "browser_origin": original.browser_origin,
        "operations": original.operations,
        "recipients": original.recipients,
        "credential_expires_at": original.credential_expires_at,
        "challenge_expires_at": original.challenge_expires_at,
    });
    same(
        admin_line(admin, json!({"type":"administration_http","route":"enrollment.approve","body":body,"mutation":{"operation_id":"w3-approve"}})).await,
        &offer,
    );
    // Revocation.
    assert_refused(
        plain
            .revoke_enrollment(&offer.enrollment_id, mutation("w3-revoke-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("enrollment.revoke", "w3-revoke-plain")),
    );
    let revoked = admin
        .revoke_enrollment(&offer.enrollment_id, mutation("w3-revoke"))
        .await
        .unwrap();
    assert_eq!(revoked.enrollment_id, offer.enrollment_id);
    assert!(revoked.revoked);
    let again = admin
        .revoke_enrollment(&offer.enrollment_id, mutation("w3-revoke"))
        .await
        .unwrap();
    assert_eq!(again, revoked);
    // Revoking what is revoked, under a new ID, answers the same state.
    let second = admin
        .revoke_enrollment(&offer.enrollment_id, mutation("w3-revoke-2"))
        .await
        .unwrap();
    assert_eq!(second, revoked);

    assert_refused(
        admin
            .revoke_enrollment("no-such-enrollment", mutation("w3-revoke-unknown"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("enrollment.revoke", "w3-revoke-unknown")),
    );
    assert_refused(
        admin
            .revoke_enrollment("no-such-enrollment", mutation("w3-revoke"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("enrollment.revoke", "w3-revoke")),
    );
    assert_not_sent(
        admin
            .revoke_enrollment("..", mutation("w3-revoke-dots"))
            .await,
        ErrorKind::Validation,
    );

    // The helper line of the revocation, again under its ID.
    same(
        admin_line(admin, json!({"type":"administration_http","route":"enrollment.revoke","id":offer.enrollment_id,"mutation":{"operation_id":"w3-revoke"}})).await,
        &revoked,
    );
    // A revocation names its enrollment in `id` and has no body.
    line_refused(
        admin_line(admin, json!({"type":"administration_http","route":"enrollment.revoke","mutation":{"operation_id":"w3-line-5"}})).await,
    );
    line_refused(
        admin_line(admin, json!({"type":"administration_http","route":"enrollment.revoke","id":offer.enrollment_id,"body":{},"mutation":{"operation_id":"w3-line-6"}})).await,
    );
}

async fn delegations(f: &Fixture, plain: &AdministrativeClient) {
    let user = f
        .server
        .store
        .create_identity("w3-human-consenter")
        .unwrap()
        .id;
    let consenter = party(
        f,
        &user,
        3,
        Scope {
            operations: vec![
                "credential.delegate".into(),
                "close".into(),
                "history".into(),
                "operation.get".into(),
            ],
            recipients: vec![f.client.identity_id.clone(), f.peer.identity_id.clone()],
        },
    );
    let human = administrative(f, consenter).await;
    let input = || IssueUserDelegation {
        identity_id: f.client.identity_id.clone(),
        operations: vec!["history".into()],
        recipients: vec![f.client.identity_id.clone(), f.peer.identity_id.clone()],
        expires_at: chrono::Utc::now().timestamp() / 10 * 10 + 300,
    };
    let original = input();
    let issued = human
        .issue_user_delegation(original.clone(), mutation("w3-delegation"))
        .await
        .unwrap();
    assert_eq!(issued.operation_id, "w3-delegation");
    assert_eq!(issued.user_id, user);
    assert_eq!(issued.identity_id, f.client.identity_id);
    let actor = f.server.store.authenticate(&issued.credential).unwrap();
    assert_eq!(actor.credential_id, issued.credential_id);
    let again = human
        .issue_user_delegation(original.clone(), mutation("w3-delegation"))
        .await
        .unwrap();
    assert_eq!(again.credential, issued.credential);
    assert_eq!(again.credential_id, issued.credential_id);
    let mut changed = original.clone();
    changed.expires_at += 10;
    assert_refused(
        human
            .issue_user_delegation(changed, mutation("w3-delegation"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("delegation.issue", "w3-delegation")),
    );
    assert_refused(
        plain
            .issue_user_delegation(input(), mutation("w3-delegation-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("delegation.issue", "w3-delegation-plain")),
    );
    let mut wider = input();
    wider.operations = vec!["send".into()];
    assert_refused(
        human
            .issue_user_delegation(wider, mutation("w3-delegation-wider"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("delegation.issue", "w3-delegation-wider")),
    );
    same(
        admin_line(&human, json!({"type":"administration_http","route":"delegation.issue","body":{"identity_id":original.identity_id,"operations":original.operations,"recipients":original.recipients,"expires_at":original.expires_at},"mutation":{"operation_id":"w3-delegation"}})).await,
        &issued,
    );
    human.close(options()).await.unwrap();
}

async fn contacts(
    f: &Fixture,
    held: &incoming_contacts::Held,
    admin: &AdministrativeClient,
    plain: &AdministrativeClient,
) {
    held.arrive("w3-held-one").await;
    held.arrive("w3-held-two").await;
    // list: one page for one call.
    let IncomingContactOutcome::Page { page } = admin
        .list_incoming_contacts(
            ListIncomingContacts {
                after: None,
                limit: 1,
            },
            options(),
        )
        .await
        .unwrap()
    else {
        panic!("a list answers a page")
    };
    assert_eq!(page.contacts.len(), 1);
    let next = page
        .next
        .clone()
        .expect("a second page waits for a second call");
    let first = page.contacts[0].clone();
    assert_eq!(first.state, IncomingContactState::Held);
    assert_eq!(first.candidates.len(), 2);
    let IncomingContactOutcome::Page { page } = admin
        .list_incoming_contacts(
            ListIncomingContacts {
                after: Some(next),
                limit: 1,
            },
            options(),
        )
        .await
        .unwrap()
    else {
        panic!("a list answers a page")
    };
    assert_eq!(page.contacts.len(), 1);
    let second = page.contacts[0].clone();
    assert_ne!(second.id, first.id);
    assert_refused(
        plain
            .list_incoming_contacts(
                ListIncomingContacts {
                    after: None,
                    limit: 8,
                },
                options(),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );
    assert_refused(
        admin
            .list_incoming_contacts(
                ListIncomingContacts {
                    after: Some("not-a-cursor".into()),
                    limit: 8,
                },
                options(),
            )
            .await,
        400,
        "invalid_request",
        ErrorKind::Validation,
        None,
    );
    assert_not_sent(
        admin
            .list_incoming_contacts(
                ListIncomingContacts {
                    after: None,
                    limit: 0,
                },
                options(),
            )
            .await,
        ErrorKind::Validation,
    );

    // get
    let IncomingContactOutcome::Contact { contact } = admin
        .incoming_contact(
            GetIncomingContact {
                contact_id: first.id.clone(),
            },
            options(),
        )
        .await
        .unwrap()
    else {
        panic!("a get answers a contact")
    };
    assert_eq!(contact, first);
    assert_refused(
        plain
            .incoming_contact(
                GetIncomingContact {
                    contact_id: first.id.clone(),
                },
                options(),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );
    assert_refused(
        admin
            .incoming_contact(
                GetIncomingContact {
                    contact_id: "no-such-contact".into(),
                },
                options(),
            )
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );

    // resolve
    let chosen = first
        .candidates
        .iter()
        .find(|c| c.conversation_id == held.rooms[1])
        .unwrap();
    let selection = || ResolveIncomingContact {
        contact_id: first.id.clone(),
        candidate_id: chosen.id.clone(),
        expected_revision: 0,
    };
    assert_refused(
        plain
            .resolve_incoming_contact(selection(), mutation("w3-resolve-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("incoming-contact.resolve", "w3-resolve-plain")),
    );
    let mut stale = selection();
    stale.expected_revision = 1;
    assert_refused(
        admin
            .resolve_incoming_contact(stale, mutation("w3-resolve-stale"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("incoming-contact.resolve", "w3-resolve-stale")),
    );
    let IncomingContactOutcome::Contact { contact: resolved } = admin
        .resolve_incoming_contact(selection(), mutation("w3-resolve"))
        .await
        .unwrap()
    else {
        panic!("a decision answers a contact")
    };
    assert_eq!(resolved.state, IncomingContactState::Resolved);
    let decision = resolved.decision.as_ref().unwrap();
    assert_eq!(decision.operation_id, "w3-resolve");
    assert_eq!(decision.candidate_id.as_deref(), Some(chosen.id.as_str()));
    // The held message is now in the chosen conversation and not in the other.
    let mut native = CanonicalClient::open(f.client.clone()).await.unwrap();
    for (room, expected) in [(&held.rooms[1], 1), (&held.rooms[0], 0)] {
        let history = native
            .history(room, serde_json::from_value(json!({"limit":100})).unwrap())
            .await
            .unwrap();
        assert_eq!(
            history
                .messages
                .iter()
                .filter(|m| m.body == "held for a decision")
                .count(),
            expected
        );
    }
    native.close();
    let IncomingContactOutcome::Contact { contact: again } = admin
        .resolve_incoming_contact(selection(), mutation("w3-resolve"))
        .await
        .unwrap()
    else {
        panic!("a decision answers a contact")
    };
    assert_eq!(again, resolved);
    let other = first
        .candidates
        .iter()
        .find(|c| c.conversation_id == held.rooms[0])
        .unwrap();
    let mut changed = selection();
    changed.candidate_id = other.id.clone();
    assert_refused(
        admin
            .resolve_incoming_contact(changed, mutation("w3-resolve"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("incoming-contact.resolve", "w3-resolve")),
    );

    // reject
    let rejection = || RejectIncomingContact {
        contact_id: second.id.clone(),
        expected_revision: 0,
        reason: "not for these rooms".into(),
    };
    assert_refused(
        plain
            .reject_incoming_contact(rejection(), mutation("w3-reject-plain"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("incoming-contact.reject", "w3-reject-plain")),
    );
    let IncomingContactOutcome::Contact { contact: rejected } = admin
        .reject_incoming_contact(rejection(), mutation("w3-reject"))
        .await
        .unwrap()
    else {
        panic!("a decision answers a contact")
    };
    assert_eq!(rejected.state, IncomingContactState::Rejected);
    assert_eq!(
        rejected.decision.as_ref().unwrap().operation_id,
        "w3-reject"
    );
    let IncomingContactOutcome::Contact { contact: again } = admin
        .reject_incoming_contact(rejection(), mutation("w3-reject"))
        .await
        .unwrap()
    else {
        panic!("a decision answers a contact")
    };
    assert_eq!(again, rejected);
    let mut changed = rejection();
    changed.reason = "another reason".into();
    assert_refused(
        admin
            .reject_incoming_contact(changed, mutation("w3-reject"))
            .await,
        409,
        "operation_conflict",
        ErrorKind::Conflict,
        Some(("incoming-contact.reject", "w3-reject")),
    );
    let mut unknown = rejection();
    unknown.contact_id = "no-such-contact".into();
    assert_refused(
        admin
            .reject_incoming_contact(unknown, mutation("w3-reject-unknown"))
            .await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        Some(("incoming-contact.reject", "w3-reject-unknown")),
    );
    // Both are decided: a get reads what the decisions left.
    let IncomingContactOutcome::Contact { contact } = admin
        .incoming_contact(
            GetIncomingContact {
                contact_id: second.id.clone(),
            },
            options(),
        )
        .await
        .unwrap()
    else {
        panic!("a get answers a contact")
    };
    assert_eq!(contact, rejected);
    // The helper lines of the four contact functions.
    let page = admin
        .list_incoming_contacts(
            ListIncomingContacts {
                after: None,
                limit: 8,
            },
            options(),
        )
        .await
        .unwrap();
    same(
        admin_line(admin, json!({"type":"administration_http","route":"incoming-contact.list","body":{"after":null,"limit":8}})).await,
        &page,
    );
    same(
        admin_line(admin, json!({"type":"administration_http","route":"incoming-contact.get","body":{"contact_id":second.id}})).await,
        &IncomingContactOutcome::Contact {
            contact: rejected.clone(),
        },
    );
    same(
        admin_line(admin, json!({"type":"administration_http","route":"incoming-contact.resolve","body":{"contact_id":first.id,"candidate_id":chosen.id,"expected_revision":0},"mutation":{"operation_id":"w3-resolve"}})).await,
        &IncomingContactOutcome::Contact {
            contact: resolved.clone(),
        },
    );
    same(
        admin_line(admin, json!({"type":"administration_http","route":"incoming-contact.reject","body":{"contact_id":second.id,"expected_revision":0,"reason":"not for these rooms"},"mutation":{"operation_id":"w3-reject"}})).await,
        &IncomingContactOutcome::Contact {
            contact: rejected.clone(),
        },
    );
    // A read carries no mutation.
    line_refused(
        admin_line(admin, json!({"type":"administration_http","route":"incoming-contact.get","body":{"contact_id":second.id},"mutation":{"operation_id":"w3-line-7"}})).await,
    );
    assert_refused(
        admin_line(plain, json!({"type":"administration_http","route":"incoming-contact.list","body":{"after":null,"limit":8}})).await,
        403,
        "forbidden",
        ErrorKind::Authentication,
        None,
    );
}
