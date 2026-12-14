use super::*;
use crate::Scope;
use connect_protocol::Limits;

struct Fixture {
    _directory: tempfile::TempDir,
    store: Store,
    identity: String,
    credential: String,
}
impl Fixture {
    fn new(alias: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let store =
            Store::initialize(&directory.path().join("state.sqlite3"), Limits::default()).unwrap();
        // The same scope ID in separate Stores catches a foreign Manager proof
        // even when its redacted scope names would otherwise match exactly.
        let identity = "identity_boundary_shared".to_owned();
        store
            .connection()
            .unwrap()
            .execute(
                "INSERT INTO identities(id,alias,capabilities) VALUES(?1,?2,'[]')",
                rusqlite::params![identity, alias],
            )
            .unwrap();
        let credential = store
            .issue(&identity, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        Self {
            _directory: directory,
            store,
            identity,
            credential,
        }
    }
    fn scope(&self, mode: AuthorityMode) -> AuthorityScope {
        AuthorityScope::identity(&self.identity, mode).unwrap()
    }
    fn writer(&self) -> Arc<AuthorityGuardSet> {
        self.store.write_identity_authority(&self.identity).unwrap()
    }
}

#[test]
fn raw_sql_cannot_revoke_a_live_store_credential() {
    let fixture = Fixture::new("boundary-raw");
    let raw = Connection::open(fixture.store.path()).unwrap();
    let error = raw
        .execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&fixture.credential],
        )
        .unwrap_err();
    assert!(
        error.to_string().contains(FUNCTION),
        "wrong refusal: {error}"
    );
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
}

#[test]
fn actual_row_refuses_missing_read_foreign_and_wrong_identity_writers() {
    let fixture = Fixture::new("boundary-owner");
    let other = fixture.store.create_identity("boundary-other").unwrap().id;
    let foreign = Fixture::new("boundary-foreign");
    let foreign_writer = foreign.writer();
    assert!(fixture
        .store
        .connection_with_authority(&foreign_writer)
        .is_err());
    {
        let connection = fixture.store.connection().unwrap();
        assert!(
            connection
                .bind_mutation_authority(
                    &foreign.store,
                    &foreign_writer,
                    &[foreign.scope(AuthorityMode::Write)]
                )
                .is_err(),
            "direct bind must belong to this exact Store SQL state"
        );
    }
    drop(foreign_writer);
    {
        let connection = fixture.store.connection().unwrap();
        assert!(connection
            .execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [&fixture.credential]
            )
            .is_err());
    }
    {
        let read = fixture
            .store
            .try_acquire_authority(&[fixture.scope(AuthorityMode::Read)])
            .unwrap();
        let connection = fixture.store.connection_with_authority(&read).unwrap();
        assert!(connection
            .execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [&fixture.credential]
            )
            .is_err());
    }
    {
        let wrong = fixture.store.write_identity_authority(&other).unwrap();
        let connection = fixture.store.connection_with_authority(&wrong).unwrap();
        assert!(connection
            .execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [&fixture.credential]
            )
            .is_err());
    }
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
}

#[test]
fn sql_unit_pins_the_original_writer_and_rolls_back_before_releasing_it() {
    let fixture = Fixture::new("boundary-custody");
    let writer = fixture.writer();
    let weak = Arc::downgrade(&writer);
    let connection = fixture.store.connection_with_authority(&writer).unwrap();
    drop(writer);
    assert!(
        weak.upgrade().is_some(),
        "SQL must pin the actual original writer"
    );
    connection.execute_batch("BEGIN IMMEDIATE").unwrap();
    connection
        .execute(
            "UPDATE credentials SET revoked=1 WHERE id=?1",
            [&fixture.credential],
        )
        .unwrap();
    assert!(fixture
        .store
        .try_acquire_authority(&[fixture.scope(AuthorityMode::Read)])
        .is_err());
    // Deliberately leave the SQL transaction open. Unit Drop must roll back
    // before releasing its Write proof or permitting the next Store caller.
    drop(connection);
    assert!(weak.upgrade().is_none());
    let read = fixture
        .store
        .try_acquire_authority(&[fixture.scope(AuthorityMode::Read)])
        .unwrap();
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
    drop(read);
    let connection = fixture.store.connection().unwrap();
    assert!(
        connection
            .execute(
                "UPDATE credentials SET revoked=1 WHERE id=?1",
                [&fixture.credential]
            )
            .is_err(),
        "the next SQL caller must not inherit the old permit"
    );
}

#[test]
fn cached_statement_steps_the_current_exact_unit_permit() {
    let fixture = Fixture::new("boundary-step");
    let writer = fixture.writer();
    let connection = fixture.store.connection().unwrap();
    let mut statement = connection
        .prepare_cached("UPDATE credentials SET revoked=1 WHERE id=?1")
        .unwrap();
    assert!(statement.execute([&fixture.credential]).is_err());
    // No SQL/function registration change or statement rebuild: only the actual
    // already-owned writer may make this same statement eligible now.
    connection
        .bind_mutation_authority(
            &fixture.store,
            &writer,
            &[fixture.scope(AuthorityMode::Write)],
        )
        .unwrap();
    connection.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(statement.execute([&fixture.credential]).unwrap(), 1);
    connection.execute_batch("ROLLBACK").unwrap();
    drop(statement);
    drop(writer);
    drop(connection);
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
}

#[test]
fn update_or_replace_cannot_erase_another_identity_with_only_the_source_writer() {
    let fixture = Fixture::new("boundary-replace");
    let other = fixture
        .store
        .create_identity("boundary-replace-other")
        .unwrap()
        .id;
    let other_credential = fixture
        .store
        .issue(&other, Scope::operator(), crate::now() + 600)
        .unwrap()
        .id;
    let writer = fixture.writer();
    {
        let connection = fixture.store.connection_with_authority(&writer).unwrap();
        // Enforcement cannot depend on this connection's DELETE-trigger mode.
        connection
            .execute_batch("PRAGMA recursive_triggers=OFF")
            .unwrap();
        let other_verifier: String = connection
            .query_row(
                "SELECT verifier FROM credentials WHERE id=?1",
                [&other_credential],
                |row| row.get(0),
            )
            .unwrap();
        assert!(connection
            .execute(
                "UPDATE OR REPLACE credentials SET verifier=?1 WHERE id=?2",
                rusqlite::params![other_verifier, fixture.credential]
            )
            .is_err());
        let count: i64 = connection
            .query_row(
                "SELECT count(*) FROM credentials WHERE id IN (?1,?2)",
                rusqlite::params![fixture.credential, other_credential],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 2);
    }
    drop(writer);
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
    assert!(fixture.store.revalidate(&other_credential).is_ok());
}

#[test]
fn original_journal_append_fills_metadata_but_cannot_rewrite_a_saved_export_prefix() {
    let fixture = Fixture::new("boundary-journal");
    let cid = "conv_boundary_journal";
    let writer = fixture
        .store
        .acquire_authority(
            &[
                fixture.scope(AuthorityMode::Write),
                AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap(),
            ],
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    {
        let c = fixture.store.connection_with_authority(&writer).unwrap();
        c.execute("INSERT INTO conversations(id) VALUES(?1)", [cid])
            .unwrap();
        c.execute("INSERT INTO participants(conversation_id,identity_id,participant_id,role) VALUES(?1,?2,'part_boundary','participant')", rusqlite::params![cid, fixture.identity]).unwrap();
    }
    drop(writer);
    let first: i64;
    {
        let c = fixture.store.connection().unwrap();
        crate::journal_append::append(
            &c,
            crate::journal_append::JournalRow::new(
                "evt_boundary_first",
                &fixture.identity,
                cid,
                "boundary",
            ),
        )
        .unwrap();
        let (sequence, participant, epoch, observed): (i64, String, i64, i64) = c.query_row("SELECT sequence,recipient_participant_id,recipient_epoch,observed_at FROM journal WHERE id='evt_boundary_first'", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
        first = sequence;
        assert_eq!(participant, "part_boundary");
        assert_eq!(epoch, 1);
        assert!(observed > 0);
    }
    let writer = fixture
        .store
        .acquire_authority(
            &[
                fixture.scope(AuthorityMode::Write),
                AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap(),
            ],
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    {
        let c = fixture.store.connection_with_authority(&writer).unwrap();
        c.execute("INSERT INTO context_deliveries(id,conversation_id,provider,watermark,selection_json,state,created_at,updated_at,sequence,owner_id) VALUES('ctx_boundary',?1,'fixture',?2,'{}','pending',100,100,1,?3)", rusqlite::params![cid,first,fixture.identity]).unwrap();
    }
    drop(writer);
    {
        let c = fixture.store.connection().unwrap();
        assert!(c
            .execute(
                "UPDATE journal SET kind='rewritten' WHERE id='evt_boundary_first'",
                []
            )
            .is_err());
        for sequence in [-1_i64, 0, first] {
            // Complete rows naming a sequence: no INSERT outside the journal append
            // reaches the table, so no writer can name one (AUTOINCREMENT orders it).
            assert!(c.execute("INSERT INTO journal(sequence,id,recipient,conversation_id,kind,resource_revision,source_json,observed_at,recipient_participant_id,recipient_epoch) VALUES(?1,'evt_boundary_bad',?2,?3,'boundary',1,'{\"kind\":\"connect-journal\",\"correlation_id\":\"c\"}',1,'part_boundary',1)", rusqlite::params![sequence,fixture.identity,cid]).is_err());
        }
        crate::journal_append::append(
            &c,
            crate::journal_append::JournalRow::new(
                "evt_boundary_tail",
                &fixture.identity,
                cid,
                "boundary",
            ),
        )
        .unwrap();
        let unchanged: String = c
            .query_row(
                "SELECT kind FROM journal WHERE id='evt_boundary_first'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(unchanged, "boundary");
    }
    let raw = Connection::open(fixture.store.path()).unwrap();
    let error = raw.execute("INSERT INTO journal(id,recipient,conversation_id,kind) VALUES('evt_boundary_raw',?1,?2,'boundary')", rusqlite::params![fixture.identity,cid]).unwrap_err();
    assert!(
        error.to_string().contains(FUNCTION),
        "wrong refusal: {error}"
    );
}

#[test]
fn watcher_cannot_enable_after_a_guard_trigger_or_schema_table_changes() {
    for ddl in [
        "DROP TRIGGER connect_writer_credentials_update",
        "CREATE TABLE unrecognized_runtime_state(id TEXT PRIMARY KEY)",
    ] {
        let fixture = Fixture::new("boundary-schema");
        fixture
            .store
            .connection()
            .unwrap()
            .execute_batch(ddl)
            .unwrap();
        assert!(fixture.store.start_media_authorization_watcher().is_err());
    }
}

#[test]
fn native_flow_phase_and_join_projection_preserve_permissions_but_control_mutations_need_write() {
    let fixture = Fixture::new("boundary-flow");
    let cid = "conv_boundary_flow";
    let sid = "session_boundary_flow";
    let writer = fixture
        .store
        .acquire_authority(
            &[
                fixture.scope(AuthorityMode::Write),
                AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap(),
            ],
            &crate::AuthorityWait::new(std::time::Duration::from_secs(2)),
        )
        .unwrap();
    {
        let c = fixture.store.connection_with_authority(&writer).unwrap();
        c.execute("INSERT INTO conversations(id) VALUES(?1)", [cid])
            .unwrap();
        c.execute("INSERT INTO participants(conversation_id,identity_id,participant_id,role) VALUES(?1,?2,'part_flow','participant')", rusqlite::params![cid, fixture.identity]).unwrap();
        c.execute("INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,created_at,updated_at) VALUES(?1,?2,?3,?3,'accepted','[\"audio\"]',100,100)", rusqlite::params![sid,cid,fixture.identity]).unwrap();
        c.execute("INSERT INTO session_participants(session_id,conversation_id,tenant_id,participant_id,membership_epoch,role,state) VALUES(?1,?2,'tnt_default','part_flow',1,'participant','present')", rusqlite::params![sid,cid]).unwrap();
        // A public observation is now bound to a named attachment. Seed it
        // under writer custody. The following interval only observes it.
        c.execute("INSERT INTO devices(id,identity_id,tenant_id,kind,platform) VALUES('boundary-device',?1,'tnt_default','fixture','fixture')",[&fixture.identity]).unwrap();
        c.execute("INSERT INTO endpoints(id,identity_id,tenant_id,device_id,transport,address,capabilities_json,verification_state,verification_evidence,verified_at) VALUES('boundary-endpoint',?1,'tnt_default','boundary-device','webrtc','fixture-address','[\"audio\"]','verified','fixture-proof',?2)",rusqlite::params![fixture.identity,crate::now()]).unwrap();
        c.execute("INSERT INTO connections(id,session_id,participant_id,membership_epoch,identity_id,tenant_id,endpoint_id,generation,state,observed_runtime_id,observed_at,readiness_json) VALUES('original_observed_connection',?1,'part_flow',1,?2,'tnt_default','boundary-endpoint',1,'active',?3,?4,'{}')",rusqlite::params![sid,fixture.identity,fixture.store.runtime_epoch(),crate::now()]).unwrap();
    }
    drop(writer);
    let read = fixture
        .store
        .read_authority(
            &fixture.credential,
            Some(cid),
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    {
        let c = fixture.store.connection_with_authority(&read).unwrap();
        // The same statement as verified public flow's Session observation. No
        // media/codec, membership, topology or terminal grant changes here.
        c.execute("UPDATE sessions SET state='active',updated_at=101 WHERE id=?1 AND state IN ('accepted','ready')", [sid]).unwrap();
        // Exercise the actual metadata-only join helper, including its original
        // revision, fact and journal writes. This is not physical IO evidence.
        let before_revision: u64 = c
            .query_row(
                "SELECT state_revision FROM sessions WHERE id=?1",
                [sid],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            crate::session_participant_lifecycle::observed_join(
                &c,
                &fixture.store,
                cid,
                sid,
                "part_flow",
                1,
                "foreign_connection",
                chrono::Utc::now().timestamp_millis(),
            )
            .unwrap_err()
            .code,
            "forbidden"
        );
        crate::session_participant_lifecycle::observed_join(
            &c,
            &fixture.store,
            cid,
            sid,
            "part_flow",
            1,
            "original_observed_connection",
            chrono::Utc::now().timestamp_millis(),
        )
        .unwrap();
        let (state, revision): (String, u64) = c
            .query_row(
                "SELECT state,state_revision FROM sessions WHERE id=?1",
                [sid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, "active");
        assert_eq!(revision, before_revision + 1);
        for sql in [
            "UPDATE sessions SET state='ended' WHERE id=?1",
            "UPDATE sessions SET state='accepted' WHERE id=?1",
            "UPDATE sessions SET media='[\"video\"]' WHERE id=?1",
            "UPDATE sessions SET topology_revision=topology_revision+1 WHERE id=?1",
        ] {
            assert!(
                c.execute(sql, [sid]).is_err(),
                "control mutation borrowed an observation exception: {sql}"
            );
        }
    }
    drop(read);
}

mod message_birth;

mod parent_birth;

thread_local! {
    static WRITER_TRACE: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) };
}
/// Keeps whether each traced line begins a trigger program, ran a body
/// statement, or is a top-level statement; never values.
fn writer_trace(sql: &str) {
    let text = sql.trim_start();
    let line = match text.strip_prefix("-- TRIGGER ") {
        Some(name) => format!("trigger {}", name.trim()),
        None if text.starts_with("--") => "body".to_owned(),
        None => "statement".to_owned(),
    };
    WRITER_TRACE.with(|t| t.borrow_mut().push(line));
}

/// Insert, update and delete without a permit are refused by the writer
/// guard itself; with the exact permit each passes.
#[test]
fn writer_guards_refuse_without_a_permit_and_pass_with_one() {
    let fixture = Fixture::new("boundary-when");
    let insert = "INSERT INTO credentials(id,identity_id,verifier,operations,recipients,expires_at)
                  VALUES('credential_when',?1,'verifier_when','[]','[]',?2)";
    let update = "UPDATE credentials SET expires_at=expires_at+1 WHERE id='credential_when'";
    let delete = "DELETE FROM credentials WHERE id='credential_when'";
    // A new credential row is a dormant birth that needs no permit; one that
    // replaces an existing credential must hold its identity's permit.
    let replace = "INSERT OR REPLACE INTO credentials(id,identity_id,verifier,operations,recipients,expires_at)
                   SELECT id,identity_id,verifier,operations,recipients,?2 FROM credentials WHERE id=?1";
    let expires = crate::now() + 600;
    let refused = |result: rusqlite::Result<usize>, action: &str| {
        let error = result.unwrap_err().to_string();
        // A raw connection lacks the guard; a Store connection's guard refuses.
        assert!(
            error.contains(FUNCTION) || error.contains("Coordinated Store mutation required"),
            "{action}: wrong refusal: {error}"
        );
    };
    // No permit: a raw connection and a Store connection without a writer.
    let raw = Connection::open(fixture.store.path()).unwrap();
    refused(
        raw.execute(replace, rusqlite::params![fixture.credential, expires]),
        "raw insert",
    );
    refused(
        raw.execute(
            "UPDATE credentials SET expires_at=expires_at+1 WHERE id=?1",
            [&fixture.credential],
        ),
        "raw update",
    );
    refused(
        raw.execute("DELETE FROM credentials WHERE id=?1", [&fixture.credential]),
        "raw delete",
    );
    {
        let c = fixture.store.connection().unwrap();
        refused(
            c.execute(replace, rusqlite::params![fixture.credential, expires]),
            "insert",
        );
        refused(
            c.execute(
                "UPDATE credentials SET expires_at=expires_at+1 WHERE id=?1",
                [&fixture.credential],
            ),
            "update",
        );
        refused(
            c.execute("DELETE FROM credentials WHERE id=?1", [&fixture.credential]),
            "delete",
        );
    }
    // A Read permit is no Write permit.
    {
        let read = fixture
            .store
            .try_acquire_authority(&[fixture.scope(AuthorityMode::Read)])
            .unwrap();
        let c = fixture.store.connection_with_authority(&read).unwrap();
        refused(
            c.execute(replace, rusqlite::params![fixture.credential, expires]),
            "read insert",
        );
        refused(
            c.execute(
                "UPDATE credentials SET expires_at=expires_at+1 WHERE id=?1",
                [&fixture.credential],
            ),
            "read update",
        );
        refused(
            c.execute("DELETE FROM credentials WHERE id=?1", [&fixture.credential]),
            "read delete",
        );
    }
    // The exact Write permit: each write passes through its guard program.
    let writer = fixture.writer();
    let mut c = fixture.store.connection_with_authority(&writer).unwrap();
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    for (action, sql) in [("insert", insert), ("update", update), ("delete", delete)] {
        WRITER_TRACE.with(|t| t.borrow_mut().clear());
        c.trace(Some(writer_trace));
        let result = if action == "insert" {
            c.execute(sql, rusqlite::params![fixture.identity, expires])
        } else {
            c.execute(sql, [])
        };
        c.trace(None);
        #[cfg(feature = "test-support")]
        crate::native_handoff_pilot_for_test::watch(&mut c);
        assert_eq!(result.unwrap(), 1, "{action}");
        let lines = WRITER_TRACE.with(|t| t.borrow().clone());
        let guard = format!("trigger connect_writer_credentials_{action}");
        assert!(lines.contains(&guard), "{action}: {lines:?}");
    }
    c.execute_batch("ROLLBACK").unwrap();
    drop(c);
    drop(writer);
    assert!(fixture.store.revalidate(&fixture.credential).is_ok());
}
