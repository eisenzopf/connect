use super::*;

#[test]
fn a_held_end_prevents_a_new_accept_but_preserves_replay_and_unrelated_sessions() {
    let f = Fixture::new();
    let invite = f.invite();
    let issued = f.apply(0, invite.clone());
    let mut other = invite.clone();
    other.operation_id = "other-invite".into();
    other.session_id = "other-session".into();
    f.apply(0, other);
    f.store.load_runtime_memberships().unwrap();
    let writer = end_projection::open(&f.store);
    f.store
        .bind_session_admission(&writer, |session| {
            if session == "main-session" {
                return Err(connect_protocol::Error::new("conflict", "Session ending"));
            }
            Ok(())
        })
        .unwrap();
    assert!(f.store.bind_session_admission(&writer, |_| Ok(())).is_err());
    assert_eq!(f.apply(0, invite), issued);
    let before = f
        .store
        .session_view(&f.keys[0], &f.cid, "main-session")
        .unwrap();
    let mut request = f.request(
        "held-accept",
        Some(before.topology_revision),
        Action::Accept {
            capabilities: json!({"audio":["opus"],"video":["vp8"]}),
        },
    );
    let denied = f.store.execute(
        &f.keys[1],
        &Operation::SessionControl {
            request: request.clone(),
        },
    );
    assert!(matches!(denied, Err(error) if error.code == "conflict"));
    assert_eq!(
        f.store
            .session_view(&f.keys[0], &f.cid, "main-session")
            .unwrap(),
        before
    );
    // Reuse the ID with a different intent. Even a negative persisted
    // receipt for the refused request would make this operation conflict.
    request.session_id = "other-session".into();
    assert_eq!(result(f.apply(1, request)).session.topology_revision, 1);
}
