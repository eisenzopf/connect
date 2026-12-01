use super::*;
use connect_protocol::Limits;

#[test]
fn exact_previous_writer_programs_upgrade_before_restored_database_admission() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("previous.sqlite3");
    let restored = dir.path().join("restored.sqlite3");
    let store = Store::initialize(&source, Limits::default()).unwrap();
    let identity = store.create_identity("legacy-media-owner").unwrap();
    let installation_id = store.installation_id().unwrap();
    drop(store);
    {
        // Reproduce the exact predecessor's persisted trigger programs on
        // intact ordinary data, without weakening or bypassing a live Store.
        let c = Connection::open(&source).unwrap();
        let current = definitions(&c, WriterPrograms::Current).unwrap();
        let previous = definitions(&c, WriterPrograms::Legacy).unwrap();
        replace_changed(&c, &current, &previous).unwrap();
        validate_programs(&c, &previous).unwrap();
        assert!(validate(&c).is_err());
    }
    Store::backup_database(&source, &restored).unwrap();
    let owner = InstallationOwnership::acquire(&restored).unwrap();
    let store = Store::open_with_ownership(&restored, Limits::default(), &owner).unwrap();
    assert_eq!(store.installation_id().unwrap(), installation_id);
    let c = store.connection().unwrap();
    validate(&c).unwrap();
    let saved: String = c
        .query_row(
            "SELECT alias FROM identities WHERE id=?1",
            [&identity.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(saved, "legacy-media-owner");
    drop(c);
    let admin = Store::open_administration(&restored, Limits::default()).unwrap();
    admin.create_identity("upgraded-administration").unwrap();
    let c = Connection::open(&source).unwrap();
    assert!(
        validate(&c).is_err(),
        "upgrade belongs only to the actual opened installation"
    );
}

#[test]
fn exact_established_writer_programs_upgrade_before_local_record_expiry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("established.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    {
        let c = Connection::open(&path).unwrap();
        let current = definitions(&c, WriterPrograms::Current).unwrap();
        let previous = definitions(&c, WriterPrograms::EstablishedRoutes).unwrap();
        replace_changed(&c, &current, &previous).unwrap();
        assert!(validate(&c).is_err());
    }
    let store = Store::open(&path, Limits::default()).unwrap();
    validate(&store.connection().unwrap()).unwrap();
}

#[test]
fn incomplete_writer_programs_do_not_get_repaired_as_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("incomplete.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER connect_writer_credentials_update")
        .unwrap();
    assert!(Store::open(&path, Limits::default()).is_err());
    let c = Connection::open(&path).unwrap();
    let count: usize = c
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name='connect_writer_credentials_update'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}
