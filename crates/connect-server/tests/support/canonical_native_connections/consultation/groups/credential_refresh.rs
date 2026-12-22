//! Actual signed refresh of private members, followed by original Return and revoke.
use super::*;

#[cfg(feature = "test-support")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_private_credential_rotation_preserves_pair_return_and_exact_revocation() {
    disjoint_private_consultations(true, true).await;
}

// Session-owned public sources expose their live signer and epoch. A private
// preparation's signer is the applied rotation on the original captured offer.
fn binding(f: &Fixture, id: &str, primary: bool) -> (Value, String, u64) {
    let store = &f.server.store;
    if primary {
        let origin = store.held_origin_for_test("native-session", id).unwrap();
        let selection = store.try_native_reconciliation_read(&origin).unwrap();
        let view = selection.media().target();
        assert!(selection.current());
        let physical = json!({
            "record":origin.offer_record_id(),
            "connection":origin.connection_id(),
            "runtime":origin.runtime_connection_id(),
            "generation":origin.generation(),
            "participant":origin.participant_id(),
            "membership":origin.membership_epoch(),
            "endpoint":view.connection.endpoint_id,
            "stream_revision":selection.stream_revision(),
        });
        return (
            physical,
            selection.credential_metadata().actor.credential_id.clone(),
            origin.credential_epoch(),
        );
    }
    store.with_committed_sql_reader_for_test(|db| {
        db.query_row(
            "SELECT n.operation_record_id, n.connection_id, m.runtime_connection_id,
                    n.generation, n.participant_id, n.membership_epoch, n.endpoint_id,
                    json_extract(c.readiness_json,'$.stream_revision'), n.credential_id,
                    (SELECT count(*) FROM current_native_rotations b
                      WHERE b.parent_record_id=n.operation_record_id AND b.state='applied' AND b.started=1)
               FROM current_native_sources n
               JOIN current_native_connections c ON c.id=n.connection_id AND c.generation=n.generation
               JOIN current_native_offers m ON m.connection_id=c.id
              WHERE n.connection_id=?1 AND n.session_id='native-session'",
            [id], |row| Ok((json!({
                "record":row.get::<_,String>(0)?,
                "connection":row.get::<_,String>(1)?,
                "runtime":row.get::<_,String>(2)?,
                "generation":row.get::<_,u64>(3)?,
                "participant":row.get::<_,String>(4)?,
                "membership":row.get::<_,u64>(5)?,
                "endpoint":row.get::<_,String>(6)?,
                "stream_revision":row.get::<_,u64>(7)?,
            }), row.get(8)?, row.get(9)?))
        ).unwrap()
    }).unwrap()
}

pub(super) async fn rotate(f: &mut Fixture, peers: &mut [Peer], member: usize) {
    let member_id = peers[member].id.clone();
    let config = if member == PA {
        &f.client
    } else {
        peers[member].config.as_ref().unwrap()
    };
    let actor = f.server.store.authenticate(&config.credential).unwrap();
    let (before, old, epoch) = binding(f, &member_id, member == PA);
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
    let (after, current, applied) = binding(f, &member_id, member == PA);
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
