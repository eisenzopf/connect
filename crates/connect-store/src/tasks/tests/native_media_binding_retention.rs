use super::native_resource_fixture::MediaFixture;
use connect_protocol::tasks::*;

#[test]
fn retained_binding_metadata_cannot_turn_a_deleted_grant_into_owner_authority() {
    let m = MediaFixture::new();
    let session = m.accepted_outbound("session", true);
    let subject = m.grant(
        &m.task,
        "grant",
        vec![TaskPermission::SessionGet, TaskPermission::SessionInvite],
    );
    m.f.store
        .bind_session_connection(&subject, &session.id, "native")
        .unwrap();
    crate::tasks::grants::journal::index(&m.f.store.connection().unwrap())
        .unwrap()
        .forget_for_test(task_grant_id(&subject).unwrap());
    // The live socket remains an observation. It cannot substitute for its grant.
    assert_eq!(
        m.f.store
            .authorize_session_binding(&m.f.key.id, &session.id)
            .unwrap()
            .state,
        "ready"
    );
    assert!(m
        .f
        .store
        .authorize_native_task_session_binding(&subject, &session.id)
        .is_err());
    assert!(m
        .f
        .store
        .bind_session_connection(&subject, &session.id, "replacement")
        .is_err());
    assert!(m
        .f
        .store
        .authorize_session_binding(&m.f.key.id, &session.id)
        .is_ok());
    let after =
        m.f.store
            .unbind_session_connection("native")
            .unwrap()
            .unwrap();
    assert_eq!(after.id, session.id);
    assert_eq!(after.state, "accepted");
}
