//! A retired observation outlives its physical registration. Reauthorize
//! the issuing appearance against the same provisioning owner used at Ready.
use super::*;

pub(in crate::events) fn endpoint_visible(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    state: &ConnectionState,
    issuer: Option<(&str, i64)>,
) -> Result<bool> {
    let permits = |identity: &str, principal: Option<i64>| {
        actor.permits_recipient(identity)
            && issuer.is_none_or(|(who, key)| who == identity && principal == Some(key))
    };
    if let Some(index) = crate::operations::application::installed(c) {
        // Missing, revoked and superseded bindings are final. The physical
        // endpoint tables contain only the initial provisioning parents.
        let Some(endpoint) = index.resources.endpoint(&state.endpoint_id)? else {
            return Ok(false);
        };
        let device = &endpoint.device;
        if !endpoint.verified() || device.spec.id != state.device_id {
            return Ok(false);
        }
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::storage)?;
        if let Some(directory) = owner.session_directories.live(cid)? {
            let Ok(entry) = directory.resolve(&device.identity) else {
                return Ok(false);
            };
            let member = &entry.member;
            return Ok(directory.tenant == device.tenant
                && member.active
                && member.identity_id == device.identity
                && member.participant_id == state.participant_id
                && member.membership_epoch == state.membership_epoch
                && permits(&member.identity_id, Some(entry.principal_k))
                && directory.current());
        }
        // A released room keeps only its journal-derived grant directory.
        let member = match crate::audience::member(c, &device.identity, cid, true) {
            Ok(m) => m,
            Err(e) if e.code == "forbidden" => return Ok(false),
            Err(e) => return Err(e),
        };
        let subject = crate::identity::directory::lookup(c, &device.identity)?;
        let principal = subject.keys.map(|(_, key)| key).filter(|key| *key > 0);
        return Ok(!subject.revoked
            && subject.tenant_id == device.tenant
            && member.participant_id == state.participant_id
            && member.membership_epoch == state.membership_epoch
            && principal.is_some()
            && permits(&device.identity, principal));
    }
    // Standalone Store readers have no mounted provisioning directory.
    let parent: Option<(String, Option<i64>)> = crate::authority_facts::row(
        c,
        "SELECT p.identity_id,i.durable_principal_k FROM participants p
         JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id AND i.revoked=0
         JOIN endpoints e ON e.identity_id=p.identity_id AND e.tenant_id=p.tenant_id
             AND e.id=?4 AND e.device_id=?5 AND e.verification_state='verified'
         JOIN devices d ON d.id=e.device_id AND d.identity_id=p.identity_id
             AND d.tenant_id=p.tenant_id AND d.revoked=0
         WHERE p.conversation_id=?1 AND p.participant_id=?2 AND p.membership_epoch=?3
             AND p.active=1",
        params![
            cid,
            state.participant_id,
            state.membership_epoch,
            state.endpoint_id,
            state.device_id
        ],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok(parent.is_some_and(|(identity, principal)| permits(&identity, principal)))
}

#[test]
fn retired_journal_endpoint_requires_the_original_owner_device_and_epoch() {
    use connect_protocol::{
        conversations::CreateRequest,
        provisioning::{
            DeviceSpec, EndpointTransport, ProvisioningCommand as Command, ProvisioningOutcome,
        },
        Operation, Outcome,
    };
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    let host = store.create_identity("host").unwrap().id;
    let guest = store.create_identity("guest").unwrap().id;
    let key = store
        .issue(&host, crate::Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let _writer = crate::artifacts::bind_test_writer(&store, &[&host, &guest]);
    store.load_runtime_memberships().unwrap();
    let Outcome::Conversation(room) = store
        .execute(
            &key,
            &Operation::Create {
                request_id: "open".into(),
                request: CreateRequest::persistent(vec![guest.clone()]),
            },
        )
        .unwrap()
    else {
        panic!("expected a conversation")
    };
    let provision = |command| store.execute_provisioning(&key, command).unwrap();
    let ProvisioningOutcome::Endpoint {
        endpoint_id,
        revision,
        ..
    } = provision(Command::Endpoint {
        operation_id: "native-device".into(),
        identity_id: host.clone(),
        device: DeviceSpec {
            id: "endpoint-device".into(),
            kind: "desktop".into(),
            platform: "fixture".into(),
        },
        transport: EndpointTransport::Quic,
        address: "quic://localhost:4555".into(),
        capabilities: vec!["audio".into()],
        secret_ref: None,
    })
    else {
        panic!("expected a provisioned endpoint")
    };
    let ProvisioningOutcome::Endpoint { revision, .. } = provision(Command::VerifyEndpoint {
        operation_id: "verify-endpoint".into(),
        endpoint_id: endpoint_id.clone(),
        expected_revision: revision,
        evidence_ref: "controlled-test".into(),
    }) else {
        panic!("expected verification")
    };
    let actor = store.revalidate(&key).unwrap();
    let directory = store.runtime_session_directory(&room.id).unwrap();
    let original = directory.resolve(&host).unwrap();
    let principal = original.principal_k;
    let state = ConnectionState {
        connection_id: "retired-offer".into(),
        session_id: "session".into(),
        participant_id: original.member.participant_id.clone(),
        membership_epoch: original.member.membership_epoch,
        endpoint_id: endpoint_id.clone(),
        device_id: "endpoint-device".into(),
        generation: 2,
        revision: 2,
        stream_revision: None,
        state: "retired".into(),
        replaces: None,
    };
    let c = store.connection().unwrap();
    let physical: i64 = c
        .query_row(
            "SELECT count(*) FROM main.endpoints WHERE id=?1",
            [&endpoint_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(physical, 0);
    let allowed = |v: &ConnectionState, identity: &str, owner: i64| {
        endpoint_visible(&c, &actor, &room.id, v, Some((identity, owner))).unwrap()
    };
    assert!(allowed(&state, &host, principal));
    assert!(endpoint_visible(&c, &actor, &room.id, &state, None).unwrap());
    assert!(!allowed(&state, &guest, principal));
    assert!(!allowed(
        &state,
        &host,
        directory.resolve(&guest).unwrap().principal_k
    ));
    let mut crossed = state.clone();
    crossed.membership_epoch += 1;
    assert!(!allowed(&crossed, &host, principal));
    let mut other = state.clone();
    other.device_id = "another-device".into();
    assert!(!allowed(&other, &host, principal));
    drop(directory);
    assert!(allowed(&state, &host, principal));
    assert!(!allowed(&crossed, &host, principal));
    drop(c);
    // A waiter with no transport event learns of the withdrawal only here.
    let mut commits = store.movement_cursor().unwrap();
    commits.begin_scan();
    assert!(!commits.pending());
    provision(Command::RevokeEndpoint {
        operation_id: "revoke-endpoint".into(),
        endpoint_id,
        expected_revision: revision,
    });
    assert!(commits.pending(), "revocation announces lapsed authority");
    let c = store.connection().unwrap();
    assert!(!endpoint_visible(&c, &actor, &room.id, &state, Some((&host, principal))).unwrap());
}
