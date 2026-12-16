//! Actual signed refresh of private members, followed by original Return and revoke.
use super::*;

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_private_credential_rotation_preserves_pair_return_and_exact_revocation() {
    disjoint_private_consultations(true, true).await;
}

pub(super) async fn rotate(f: &Fixture, peers: &mut [Peer], member: usize) {
    use base64::Engine;
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let member_id = peers[member].id.clone();
    let (old, key, device, algorithm): (String, String, String, String) = db.query_row(
        "SELECT n.credential_id,n.key_id,n.device_id,k.algorithm FROM native_admission_sources n JOIN peer_signing_keys k ON k.key_id=n.key_id WHERE n.connection_id=?1",
        [&member_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?))).unwrap();
    let physical = || {
        db.query_row("SELECT json_object('record',n.operation_record_id,'connection',n.connection_id,'runtime',m.runtime_connection_id,'generation',n.generation,'participant',n.participant_id,'membership',n.membership_epoch,'endpoint',n.endpoint_id,'stream_revision',json_extract(c.readiness_json,'$.stream_revision')) FROM native_admission_sources n JOIN connections c ON c.id=n.connection_id JOIN connection_offers m ON m.connection_id=c.id WHERE n.connection_id=?1", [&member_id], |row| row.get::<_,String>(0)).unwrap()
    };
    let before = physical();
    let actor = f.server.store.revalidate(&old).unwrap();
    let next = f
        .server
        .store
        .issue(
            &actor.identity_id,
            actor.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let public = f
        .server
        .store
        .resolve_peer_signing_key(&old, "tnt_default", &key, &algorithm)
        .unwrap();
    let revision = f
        .server
        .store
        .signing_key_revision_for_test(
            &f.server.store.authenticate(&f.admin).unwrap().credential_id,
            &key,
        )
        .unwrap();
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    f.server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::SigningKey {
                operation_id: format!("private-credential-successor-{member}"),
                identity_id: actor.identity_id.clone(),
                credential_id: next.id.clone(),
                device_id: device,
                key_id: key,
                algorithm: if algorithm == "ES256" {
                    SigningAlgorithm::ES256
                } else {
                    SigningAlgorithm::EdDSA
                },
                public_key: base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .encode(public.public_key),
                not_before: public.not_before,
                expires_at: public.expires_at,
                expected_revision: Some(revision),
            },
        )
        .unwrap();
    let authenticated = peers[member]
        .client
        .refresh_credential(next.token.clone())
        .await
        .unwrap();
    assert_eq!(authenticated.identity_id, actor.identity_id);
    assert_eq!(
        before,
        physical(),
        "credential refresh changed physical Port/stream identity"
    );
    assert_eq!(
        db.query_row(
            "SELECT credential_id FROM native_admission_sources WHERE connection_id=?1",
            [&member_id],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        next.id
    );
    assert_eq!(db.query_row("SELECT count(*) FROM native_media_credential_bindings b JOIN native_admission_sources n ON n.operation_record_id=b.parent_record_id WHERE n.connection_id=?1 AND b.state='applied' AND b.started=1", [&member_id], |row|row.get::<_,u64>(0)).unwrap(), 1);
    // The installed successor must survive retirement of the exact predecessor.
    f.server.store.revoke(&admin, &old).unwrap();
    if let Some(config) = &mut peers[member].config {
        config.credential = next.token;
    }
}
