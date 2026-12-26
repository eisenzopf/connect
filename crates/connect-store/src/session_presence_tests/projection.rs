//! Admission may only inspect the installed owner's committed appearances.
//! Rollback, pagination and recovery run at the Service lifecycle writer.
use super::*;

#[test]
fn a_fresh_store_cannot_manufacture_a_session_appearance_from_sql() {
    let dir = tempfile::tempdir().unwrap();
    let store =
        Store::initialize_owned_for_test(&dir.path().join("presence.sqlite"), Limits::default())
            .unwrap();
    store.load_runtime_memberships().unwrap();
    let c = store.connection().unwrap();
    for name in [
        "session_connected_presence",
        "session_participant_facts",
        "session_started_facts",
        "session_terminal_facts",
        "session_participants",
        "sessions",
    ] {
        let count: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name=?1",
                [name],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0, "no shadow owner in {name}");
    }
    assert!(crate::runtime_membership::adapters::require(&c, "call", "member", 1).is_err());
    assert!(crate::session_media::event(&c, "room", "call", "spf_without_owner").is_err());
    assert!(store.session_media().is_err());
}
