//! The same physical origin stays active while another signer of the
//! same actor replays the original. Both credentials must independently
//! permit the command and every recipient under the same key.
use super::*;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ring::signature::{Ed25519KeyPair, KeyPair};

const ROTATED: &str = "current-secondary";

fn credentials(f: &Fixture, actor: &str) -> Vec<String> {
    let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
    let key = Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap();
    let now = crate::now();
    let mut ids = vec![];
    for index in 0..4 {
        let scope = Scope {
            operations: if index == 3 {
                vec!["operation.get".into()]
            } else {
                vec!["connection.end".into(), "operation.get".into()]
            },
            recipients: vec![if index == 2 { actor.into() } else { "*".into() }],
        };
        let credential = f.store.issue(actor, scope, now + 350 + index).unwrap().id;
        f.store
            .execute_provisioning(
                &f.admin,
                ProvisioningCommand::SigningKey {
                    operation_id: format!("rotate-key-{index}"),
                    identity_id: actor.into(),
                    credential_id: credential.clone(),
                    device_id: "device-1".into(),
                    key_id: ROTATED.into(),
                    algorithm: SigningAlgorithm::EdDSA,
                    public_key: URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
                    not_before: now - 1,
                    expires_at: now + 600,
                    expected_revision: (index > 0).then(|| (index - 1) as u64),
                },
            )
            .unwrap();
        ids.push(credential);
    }
    ids
}

#[tokio::test]
async fn warm_control_replay_never_combines_two_partial_grants_after_rotation() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    f.keys[1] = f
        .store
        .issue(&actor, Scope::operator(), crate::now() + 3600)
        .unwrap()
        .id;
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let owner = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "guest")
        })
        .await
        .unwrap()
        .value;
    let (lease, mut signed) = role_wake::activate_signed(&f, &db, owner, 1).await;
    let origin = lease.origin();
    let wire = Intent {
        command: Command::End,
        operation_id: "replay-end".into(),
        conversation_id: origin.conversation_id().into(),
        session_id: origin.session_id().into(),
        connection_id: origin.connection_id().into(),
        expected_revision: Some(1),
        by_participant: None,
        payload: serde_json::json!({"reason_code":1000,"reason":"finished"}),
    };
    signed.command = PeerCommand::NativeStream(wire.clone());
    let control = grant(&f, &signed, None).unwrap().unwrap();
    assert!(control.metadata.actor.expires_at > control.key.expires_at);
    assert_eq!(control.expires_at(), control.key.expires_at);
    let prepared = f.store.prepare_session_control(&control).unwrap();
    let attempt = Attempt::begin(&db, &prepared).await;
    let prior = RuntimeOffer {
        observed_generation: Some(origin.generation()),
        command: RuntimeConnectionCommand::End(prepared.audience().request_digest()),
        tenant: prepared.tenant().into(),
        owner: actor.clone(),
        durable_keys: prepared.keys(),
        operation: wire.operation_id.clone(),
        record: attempt.record(),
        conversation: wire.conversation_id.clone(),
        session: wire.session_id.clone(),
        source: wire.connection_id.clone(),
        participant: origin.participant_id().into(),
        epoch: origin.membership_epoch(),
        accepted_revision: 1,
        audience: Some(prepared.audience().clone()),
    };
    drop(control);
    let rotated = credentials(&f, &actor);
    let replay = |indices: &[usize]| {
        let mut other = signed.clone();
        other.key_id = ROTATED.into();
        other.credentials = indices.iter().map(|i| rotated[*i].clone()).collect();
        assert!(grant(&f, &other, None).is_err());
        grant(&f, &other, Some(&prior)).map(|p| p.unwrap())
    };
    assert!(lease.current());
    for indices in [&[0][..], &[1], &[0, 1], &[1, 0]] {
        let proof = replay(indices).unwrap();
        assert_eq!(proof.offer_record(), Some(prior.record.as_str()));
        assert!(f.store.prepare_session_control(&proof).is_err());
        assert!(prepared.check(&f.store, &proof).is_err());
        if indices.len() == 2 {
            assert_eq!(
                proof.expires_at(),
                f.store.revalidate(&rotated[0]).unwrap().expires_at
            );
        }
    }
    for indices in [[2, 3], [3, 2], [2, 0], [0, 2], [3, 1], [1, 3]] {
        assert_eq!(replay(&indices).err().unwrap().code, "forbidden");
    }
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeCredential {
                operation_id: "revoke-rotated".into(),
                credential_id: rotated[0].clone(),
            },
        )
        .unwrap();
    assert!(replay(&[0, 1]).is_err());
    assert!(replay(&[1, 0]).is_err());
    assert_eq!(
        replay(&[1]).unwrap().offer_record(),
        Some(prior.record.as_str())
    );
    assert!(lease.current());
    attempt.refuse_before_dispatch().await;
}
