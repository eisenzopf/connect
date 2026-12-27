use super::*;
use connect_protocol::Limits;

#[test]
fn exact_previous_writer_programs_upgrade_before_restored_database_admission() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("previous.sqlite3");
    let restored = dir.path().join("restored.sqlite3");
    // The predecessor kept its identities in ordinary rows, before any Session
    // owner existed to hold them.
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
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    {
        let c = Connection::open(&path).unwrap();
        let current = definitions(&c, WriterPrograms::Current).unwrap();
        let previous = definitions(&c, WriterPrograms::EstablishedRoutes).unwrap();
        replace_changed(&c, &current, &previous).unwrap();
        assert!(validate(&c).is_err());
    }
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    validate(&store.connection().unwrap()).unwrap();
}

#[test]
fn incomplete_writer_programs_do_not_get_repaired_as_predecessor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("incomplete.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    Connection::open(&path)
        .unwrap()
        .execute_batch("DROP TRIGGER connect_writer_credentials_update")
        .unwrap();
    assert!(Store::open_owned_for_test(&path, Limits::default()).is_err());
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

#[test]
fn exact_selected_sip_and_private_predecessors_upgrade_to_both_programs() {
    let dir = tempfile::tempdir().unwrap();
    for (name, program) in [
        ("selected", WriterPrograms::SelectedRtp),
        ("sip", WriterPrograms::SelectedSip),
        ("private", WriterPrograms::PrivateRtp),
        ("prior-credential", WriterPrograms::PriorCredentialEpochs),
        ("prior-sip-scope", WriterPrograms::PriorSipScope),
    ] {
        let path = dir.path().join(format!("{name}.sqlite3"));
        let store = Store::initialize_owned_for_test(&path, Limits::default()).unwrap();
        let identity = store.create_identity(name).unwrap();
        drop(store);
        let c = Connection::open(&path).unwrap();
        let current = definitions(&c, WriterPrograms::Current).unwrap();
        let predecessor = definitions(&c, program).unwrap();
        replace_changed(&c, &current, &predecessor).unwrap();
        assert!(validate(&c).is_err());
        validate_programs(&c, &predecessor).unwrap();
        drop(c);

        let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
        let c = store.connection().unwrap();
        validate_programs(&c, &current).unwrap();
        let actual: String = c
            .query_row(
                "SELECT alias FROM identities WHERE id=?1",
                [&identity.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(actual, name);
    }
}

#[test]
fn mixed_or_unknown_writer_sql_is_refused_without_repair() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    let current = definitions(&c, WriterPrograms::Current).unwrap();
    let sip = definitions(&c, WriterPrograms::SelectedSip).unwrap();
    let selected = definitions(&c, WriterPrograms::SelectedRtp).unwrap();
    let private = definitions(&c, WriterPrograms::PrivateRtp).unwrap();
    replace_changed(&c, &current, &sip).unwrap();

    let altered = "connect_writer_native_private_lifetimes_update";
    let private_sql = private.iter().find(|(name, _, _)| name == altered).unwrap();
    let baseline_sql = sip.iter().find(|(name, _, _)| name == altered).unwrap();
    assert_ne!(baseline_sql.2, private_sql.2);
    c.execute_batch(&format!(
        "DROP TRIGGER {}; {}",
        identifier(altered).unwrap(),
        private_sql.2
    ))
    .unwrap();
    assert!(Store::open_owned_for_test(&path, Limits::default()).is_err());
    validate_programs(&c, &current).unwrap_err();
    validate_programs(&c, &selected).unwrap_err();
    validate_programs(&c, &sip).unwrap_err();
    let actual: String = c
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE name=?1",
            [altered],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(actual, private_sql.2);

    c.execute_batch(&format!(
        "DROP TRIGGER {}; {}",
        identifier(altered).unwrap(),
        baseline_sql.2
    ))
    .unwrap();
    validate_programs(&c, &sip).unwrap();
    c.execute_batch(
        "CREATE TRIGGER connect_writer_unknown AFTER INSERT ON journal BEGIN SELECT 1; END",
    )
    .unwrap();
    assert!(Store::open_owned_for_test(&path, Limits::default()).is_err());
    let extra_count: usize = c
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE name='connect_writer_unknown'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(extra_count, 1);
}

#[test]
fn combined_program_upgrade_rolls_back_earlier_replacements_when_later_ddl_fails() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rollback.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    let current = definitions(&c, WriterPrograms::Current).unwrap();
    let previous = definitions(&c, WriterPrograms::SelectedRtp).unwrap();
    replace_changed(&c, &current, &previous).unwrap();
    let successful_ddl = Arc::new(AtomicUsize::new(0));
    let observed = successful_ddl.clone();
    c.authorizer(Some(move |request: AuthContext<'_>| match request.action {
        AuthAction::CreateTrigger { trigger_name, .. } => {
            // By this point the same transaction has replaced earlier trigger
            // programs. Refuse the real next CREATE, then inspect persisted SQL.
            if trigger_name == "connect_writer_native_private_lifetimes_update" {
                Authorization::Deny
            } else {
                observed.fetch_add(1, Ordering::Relaxed);
                Authorization::Allow
            }
        }
        _ => Authorization::Allow,
    }));
    let owner = InstallationOwnership::acquire(&path).unwrap();
    assert!(validate_or_upgrade(&c, || Ok(owner.clone())).is_err());
    c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert!(successful_ddl.load(Ordering::Relaxed) > 0);
    validate_programs(&c, &previous).unwrap();
    assert!(validate_programs(&c, &current).is_err());
    validate_or_upgrade(&c, || Ok(owner.clone())).unwrap();
    validate_programs(&c, &current).unwrap();
}

#[test]
fn only_the_exact_pre_scope_writer_can_upgrade_with_ownership() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sip-credential.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    let current = definitions(&c, WriterPrograms::Current).unwrap();
    let previous = definitions(&c, WriterPrograms::PriorSipScope).unwrap();
    let differences: Vec<_> = previous
        .iter()
        .filter(|row| !current.contains(row))
        .collect();
    assert_eq!(differences.len(), 1);
    let (name, _, sql) = differences[0];
    assert_eq!(name, "connect_writer_credentials_update");
    replace_changed(&c, &current, &previous).unwrap();
    assert!(validate_or_upgrade(&c, || Err(Error::forbidden())).is_err());
    validate_programs(&c, &previous).unwrap();
    let altered = sql.replacen("BEGIN", "BEGIN SELECT 1;", 1);
    assert_ne!(&altered, sql);
    c.execute_batch(&format!(
        "DROP TRIGGER {}; {}",
        identifier(name).unwrap(),
        altered
    ))
    .unwrap();
    assert!(validate_or_upgrade(&c, || panic!("unrecognized writer requested ownership")).is_err());
    let saved: String = c
        .query_row("SELECT sql FROM sqlite_schema WHERE name=?1", [name], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(saved, altered);
}
