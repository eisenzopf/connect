//! Actual signed refresh of private members, followed by original Return and revoke.
use super::*;

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_private_credential_rotation_preserves_pair_return_and_exact_revocation() {
    disjoint_private_consultations(true, true).await;
}

// The Session holds every member's connection, public or private. Its live
// origin exposes the current signer and the applied credential epoch.
fn binding(f: &Fixture, id: &str) -> (Value, String, u64) {
    let store = &f.server.store;
    let origin = store.held_origin_for_test("native-session", id).unwrap();
    let selection = store.try_native_reconciliation_read(&origin).unwrap();
    assert!(selection.current());
    let physical = json!({
        "record":origin.offer_record_id(),
        "connection":origin.connection_id(),
        "runtime":origin.runtime_connection_id(),
        "generation":origin.generation(),
        "participant":origin.participant_id(),
        "membership":origin.membership_epoch(),
        "endpoint":selection.media().target().connection.endpoint_id,
        "stream_revision":selection.stream_revision(),
    });
    (
        physical,
        selection.credential_metadata().actor.credential_id.clone(),
        origin.credential_epoch(),
    )
}

pub(super) async fn rotate(f: &mut Fixture, peers: &mut [Peer], member: usize) {
    let member_id = peers[member].id.clone();
    let config = if member == PA {
        &f.client
    } else {
        peers[member].config.as_ref().unwrap()
    };
    let actor = f.server.store.authenticate(&config.credential).unwrap();
    let (before, old, epoch) = binding(f, &member_id);
    assert_eq!(actor.credential_id, old);
    assert_eq!(epoch, 0);
    let next = f
        .server
        .store
        .issue(
            &actor.identity_id,
            actor.scope.clone(),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    dtmf::bind_fixture_successor(
        f,
        config,
        &next.id,
        &format!("private-credential-successor-{member}"),
    );
    let authenticated = peers[member]
        .client
        .refresh_credential(next.token.clone())
        .await
        .unwrap();
    assert_eq!(authenticated.identity_id, actor.identity_id);
    let (after, current, applied) = binding(f, &member_id);
    assert_eq!(
        before, after,
        "credential refresh changed physical Port/stream identity"
    );
    assert_eq!(current, next.id);
    assert_eq!(applied, 1);
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    // The installed successor must survive retirement of the exact predecessor.
    f.server.store.revoke(&admin, &old).unwrap();
    if member == PA {
        // Subsequent Session reads must use the same current signer.
        f.client.credential = next.token;
    } else {
        peers[member].config.as_mut().unwrap().credential = next.token;
    }
}
