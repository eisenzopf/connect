use super::*;
use crate::{Limits, Store};
use rusqlite::StatementStatus;

const LEGACY_COUNT: &str = "SELECT (SELECT count(*) FROM visible_journal WHERE recipient=?1 AND
    (operation_record_id=?2 OR json_extract(data_json,'$.decision_record_id')=?2 OR
     json_extract(data_json,'$.operation_id')=?3)) +
    (SELECT count(*) FROM operation_observations WHERE operation_record_id=?2)";
const LEGACY_PAGE: &str = "SELECT id FROM (
    SELECT id,sequence position,0 family FROM visible_journal WHERE recipient=?1 AND
    (operation_record_id=?2 OR json_extract(data_json,'$.decision_record_id')=?2 OR json_extract(data_json,'$.operation_id')=?3)
    UNION ALL SELECT id,observed_at,1 FROM operation_observations WHERE operation_record_id=?2)
    ORDER BY family,position,id LIMIT 100";
const TARGET: [&str; 4] = ["user", "original", "logical", "room"];

struct Measurement<T> {
    rows: Vec<T>,
    steps: i32,
    scans: i32,
}
fn measure<T>(
    connection: &Connection,
    sql: &str,
    args: &[&str],
    read: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Measurement<T> {
    let mut st = connection.prepare(sql).unwrap();
    let rows = st
        .query_map(rusqlite::params_from_iter(args), read)
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    Measurement {
        rows,
        steps: st.get_status(StatementStatus::VmStep),
        scans: st.get_status(StatementStatus::FullscanStep),
    }
}
fn plan(connection: &Connection, sql: &str, args: &[&str]) -> String {
    measure(
        connection,
        &format!("EXPLAIN QUERY PLAN {sql}"),
        args,
        |r| r.get::<_, String>(3),
    )
    .rows
    .join("\n")
}
fn routes(connection: &Connection) -> Measurement<String> {
    let mut result = measure(
        connection,
        INSTALLED_CONNECTIONS,
        &["session", "runtime"],
        |r| r.get(0),
    );
    result.rows.sort();
    result
}
fn page(connection: &Connection) -> Measurement<(String, u64)> {
    measure(connection, CAUSAL_PAGE, &TARGET, |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
}
fn drop_indexes(connection: &Connection) {
    connection
        .execute_batch(
            "DROP INDEX connections_session_runtime_state;
        DROP INDEX journal_causal_record; DROP INDEX journal_causal_decision;
        DROP INDEX journal_causal_operation; DROP INDEX observations_causal_record;
        DROP INDEX operation_effects_original_id; DROP INDEX unreserved_session_handoffs;",
        )
        .unwrap();
}

#[test]
fn runtime_sql_indexes_bound_native_scene_and_current_visibility_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    // Build disposable synthetic rows against the real table/index/view definitions.
    // Independent signed fixtures cover the writer protocols. Nothing here opens a live store.
    let c = Connection::open(&path).unwrap();
    // The persistent visibility view uses the same membership callbacks
    // as a Store reader. This fixture has only pre-installation rows.
    let offline = std::sync::Weak::new();
    crate::runtime_membership::journal_audience::register(&c, &offline).unwrap();
    crate::membership::journal::register_bindings(&c, &offline).unwrap();
    crate::identity::directory::register(&c, &offline, None).unwrap();
    // The route query reads the journal and the older rows through one view.
    crate::runtime_membership::topology::register(&c, &offline).unwrap();
    crate::runtime_membership::topology::install(&c).unwrap();
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let triggers = measure(&c,
        "SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name IN
        ('participants','identities','journal','connections','native_connection_lifetimes','operation_observations','conversations')",
        &[],|r|r.get::<_,String>(0)).rows;
    for trigger in triggers {
        c.execute_batch(&format!(
            "DROP TRIGGER \"{}\"",
            trigger.replace('"', "\"\"")
        ))
        .unwrap();
    }
    c.execute_batch(include_str!("test_data.sql")).unwrap();
    let small = page(&c);
    let few_routes = routes(&c);
    assert_eq!(
        small
            .rows
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        [
            "direct",
            "multiple-references",
            "related-decision",
            "logical-alias",
            "observation-a",
            "observation-b"
        ]
    );
    c.execute_batch(include_str!("test_unrelated.sql")).unwrap();
    drop_indexes(&c);
    c.execute_batch("ANALYZE").unwrap();
    let old_routes = routes(&c);
    let old_count = measure(&c, LEGACY_COUNT, &TARGET[..3], |r| r.get::<_, u64>(0));
    let old_page = measure(&c, LEGACY_PAGE, &TARGET[..3], |r| r.get::<_, String>(0));
    assert_eq!(old_count.rows, [6]);
    assert!(old_routes.scans >= 10000 && old_page.scans >= 10000);
    install(&c).unwrap();
    c.execute_batch("ANALYZE").unwrap();
    let route = routes(&c);
    assert_eq!(route.rows, ["route-1", "route-2", "route-3"]);
    assert_eq!(route.rows, old_routes.rows);
    assert!(
        // Ten thousand unrelated connections and lifetimes add no work.
        route.steps <= few_routes.steps && route.steps < 450 && route.scans == 0,
        "route steps={} with few rows={} scans={}",
        route.steps,
        few_routes.steps,
        route.scans
    );
    // The merged view also reads each row's payload, so the index seeks this
    // one Session's rows but cannot cover them.
    let detail = plan(&c, INSTALLED_CONNECTIONS, &["session", "runtime"]);
    assert!(
        detail.contains("USING INDEX connections_session_runtime_state (session_id=?)"),
        "{detail}"
    );
    let current = page(&c);
    assert_eq!(current.rows, small.rows);
    assert_eq!(
        current.rows,
        old_page
            .rows
            .into_iter()
            .map(|id| (id, old_count.rows[0]))
            .collect::<Vec<_>>()
    );
    let detail = plan(&c, CAUSAL_PAGE, &TARGET);
    for index in [
        "journal_causal_record",
        "journal_causal_decision",
        "journal_causal_operation",
        "observations_causal_record",
    ] {
        assert!(detail.contains(index), "missing {index} in {detail}");
    }
    assert!(
        current.steps < 2500 && current.scans < 50,
        "page steps={} scans={}",
        current.steps,
        current.scans
    );
    println!(
        "route steps {} -> {}, scans {} -> {}; causal steps {} -> {}, scans {} -> {}",
        old_routes.steps,
        route.steps,
        old_routes.scans,
        route.scans,
        old_count.steps + old_page.steps,
        current.steps,
        old_count.scans + old_page.scans,
        current.scans
    );
    // Exercise both branches of the installed grant projection. An indexed
    // journal candidate must not materialize every unrelated conversation.
    c.execute_batch(
        "INSERT INTO conversations(id) VALUES ('room');
         INSERT INTO conversations(id) SELECT 'other-room-'||n FROM unrelated;
         INSERT INTO participants(conversation_id,identity_id,participant_id)
           SELECT 'other-room-'||n,'user','other-p-'||n FROM unrelated;
         ANALYZE;",
    )
    .unwrap();
    let scoped = page(&c);
    assert_eq!(scoped.rows, current.rows);
    assert!(
        scoped.steps < 2500 && scoped.scans < 50,
        "scoped steps={} scans={}",
        scoped.steps,
        scoped.scans
    );
    c.execute_batch("INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,data_json,observed_at)
        VALUES('internal-binding','original','native-session-owner-admission','original',hex(zeroblob(32)),'{}',1)").unwrap();
    assert_eq!(page(&c).rows, current.rows);
    c.execute_batch("UPDATE participants SET active=0 WHERE participant_id='member'")
        .unwrap();
    assert_eq!(
        page(&c).rows,
        [
            ("observation-a".to_owned(), 2),
            ("observation-b".to_owned(), 2)
        ]
    );
    c.execute_batch("UPDATE participants SET active=1 WHERE participant_id='member';
        INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,data_json,observed_at)
        SELECT 'page-'||n,'original','test','page-'||n,hex(zeroblob(32)),'{}',n FROM unrelated WHERE n<=101;").unwrap();
    let paged = page(&c);
    assert_eq!(paged.rows.len(), 100);
    assert!(paged
        .rows
        .iter()
        .all(|(id, count)| *count == 107 && id != "internal-binding"));
    assert!(measure(
        &c,
        CAUSAL_PAGE,
        &["user", "missing-original", "missing-logical", "room"],
        |r| r.get::<_, String>(0)
    )
    .rows
    .is_empty());

    // The room is a plan hint only, including for related logical IDs.
    c.execute_batch(
        r#"INSERT INTO journal(id,recipient,conversation_id,kind,recipient_participant_id,recipient_epoch,data_json)
         VALUES ('related-room','user','other-room-1','event','other-p-1',1,'{"operation_id":"logical"}'),
                ('stale-room','user','other-room-1','event','other-p-1',2,'{"operation_id":"logical"}');"#,
    )
    .unwrap();
    let mixed = page(&c);
    assert_eq!(mixed.rows[4], ("related-room".to_owned(), 108));
    assert!(mixed.rows.iter().all(|(id, _)| id != "stale-room"));
}

#[test]
fn runtime_sql_indexes_existing_layout_upgrades_once_with_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    drop_indexes(&c);
    assert_eq!(
        ensure(&c, || Err(Error::forbidden())).unwrap_err().code,
        "forbidden"
    );
    drop(c);
    drop(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    ensure(&c, || panic!("already indexed; no DDL owner needed")).unwrap();
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        crate::SCHEMA_VERSION
    );
}

#[test]
fn runtime_sql_indexes_preceding_five_upgrade_the_effect_index_under_the_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    c.execute_batch("DROP INDEX operation_effects_original_id")
        .unwrap();
    assert_eq!(
        ensure(&c, || Err(Error::forbidden())).unwrap_err().code,
        "forbidden"
    );
    let sql = "SELECT id FROM operation_effects WHERE operation_record_id=?1 ORDER BY id";
    assert!(!plan(&c, sql, &["original"]).contains("operation_effects_original_id"));
    drop(c);
    drop(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    ensure(&c, || panic!("index already installed")).unwrap();
    assert!(plan(&c, sql, &["original"]).contains("COVERING INDEX operation_effects_original_id"));
}

#[test]
fn runtime_sql_indexes_bound_effect_reservation_and_ordered_reads_at_scale() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    // Populate the production effects table in this disposable read-plan fixture.
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let triggers = measure(
        &c,
        "SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name='operation_effects'",
        &[],
        |row| row.get::<_, String>(0),
    )
    .rows;
    for trigger in triggers {
        c.execute_batch(&format!(
            "DROP TRIGGER \"{}\"",
            trigger.replace('"', "\"\"")
        ))
        .unwrap();
    }
    c.execute_batch(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<10000)
         INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state)
         SELECT 'unrelated-effect-'||i,'unrelated-original-'||i,'test','correlation-'||i,'none','prepared' FROM n;
         INSERT INTO operation_effects(id,operation_record_id,provider,correlation_key,idempotency_mode,state)
         VALUES('z','original','test','z','none','confirmed'),('a','original','test','a','none','prepared');
         DROP INDEX operation_effects_original_id;
         ANALYZE;",
    ).unwrap();
    let exists = "SELECT EXISTS(SELECT 1 FROM operation_effects WHERE operation_record_id=?1)";
    let ordered = "SELECT id,provider,correlation_key,idempotency_mode,state,attempt,compensates_effect_id,submission_generation
                   FROM operation_effects WHERE operation_record_id=?1 ORDER BY id";
    let probe = || measure(&c, exists, &["new-original"], |r| r.get::<_, bool>(0));
    let effects = || {
        measure(&c, ordered, &["original"], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(4)?))
        })
    };
    let before_probe = probe();
    let before_effects = effects();
    assert!(before_probe.scans >= 10000 && before_effects.scans >= 10000);
    install(&c).unwrap();
    c.execute_batch("ANALYZE").unwrap();
    let current_probe = probe();
    let current_effects = effects();
    assert_eq!(current_probe.rows, [false]);
    assert_eq!(current_probe.rows, before_probe.rows);
    assert_eq!(current_effects.rows, before_effects.rows);
    assert_eq!(
        current_effects.rows,
        [
            ("a".into(), "prepared".into()),
            ("z".into(), "confirmed".into())
        ]
    );
    assert_eq!(
        measure(&c, exists, &["original"], |r| r.get::<_, bool>(0)).rows,
        [true]
    );
    assert!(plan(&c, exists, &["new-original"])
        .contains("COVERING INDEX operation_effects_original_id"));
    let ordered_plan = plan(&c, ordered, &["original"]);
    assert!(
        ordered_plan.contains("USING INDEX operation_effects_original_id"),
        "{ordered_plan}"
    );
    assert!(!ordered_plan.contains("TEMP B-TREE"), "{ordered_plan}");
    assert!(current_probe.steps < 64 && current_probe.scans == 0);
    assert!(current_effects.steps < 100 && current_effects.scans == 0);
    println!("effect absence steps {} -> {}, scans {} -> {}; ordered effect steps {} -> {}, scans {} -> {}",
        before_probe.steps, current_probe.steps, before_probe.scans, current_probe.scans,
        before_effects.steps, current_effects.steps, before_effects.scans, current_effects.scans);
}

#[test]
fn runtime_sql_indexes_seek_only_unreserved_handoffs_after_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize_owned_for_test(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    // Query-planner-only fixture. The signed and Store restart tests create the
    // real operation, private consultation and provenance via production writes.
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let triggers = measure(
        &c,
        "SELECT name FROM sqlite_schema WHERE type='trigger'
        AND tbl_name IN ('operations','operation_observations','native_consultation_attempts')",
        &[],
        |r| r.get::<_, String>(0),
    )
    .rows;
    for name in triggers {
        c.execute_batch(&format!("DROP TRIGGER \"{}\"", name.replace('"', "\"\"")))
            .unwrap();
    }
    c.execute_batch("WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<10000)
        INSERT INTO operations(record_id,owner_id,operation_id,tenant_id,digest,command_type,conversation_id,
        session_id,intent_json,state,ledger_version,created_at,updated_at)
        SELECT 'h'||i,'owner','handoff'||i,'tenant',hex(zeroblob(32)),'session.handoff','room','session',
        json_object('payload_extensions',json_object('consultation_record_id','c2')),
        CASE WHEN i=7 THEN 'accepted' ELSE 'completed' END,1,1,1 FROM ids;
        INSERT INTO operation_observations(id,operation_record_id,source,source_event_id,digest,data_json,observed_at)
        SELECT 'admit-'||record_id,record_id,'native-session-owner-admission',record_id,hex(zeroblob(32)),'{}',1 FROM operations;
        INSERT INTO native_consultation_attempts(operation_record_id,attempt_id,runtime_epoch,credential_id,
        effect_id,source_expires_at,selection_json,plan_json,plan_digest)
        SELECT CASE WHEN record_id='h7' THEN 'c2' ELSE 'c-'||record_id END,'a-'||record_id,
        'previous','cred','e-'||record_id,100,'{}','{}',hex(zeroblob(32)) FROM operations; ANALYZE;").unwrap();
    let args = ["native-session-owner-admission", "", "new"];
    let result = measure(&c, LOST_SESSION_HANDOFFS, &args, |r| r.get::<_, String>(0));
    let explain = plan(&c, LOST_SESSION_HANDOFFS, &args);
    assert_eq!(result.rows, ["h7"]);
    assert_eq!(result.scans, 0);
    assert!(result.steps < 100, "{explain}: {} steps", result.steps);
    assert!(
        explain.contains("SEARCH o USING INDEX unreserved_session_handoffs"),
        "{explain}"
    );
    assert!(
        explain.contains("SEARCH b USING INDEX") && explain.contains("SEARCH n USING INDEX"),
        "{explain}"
    );
    assert!(!explain.contains("TEMP B-TREE"), "{explain}");
    println!(
        "10,000 handoffs, 1 unreserved, {} VM steps, {} scan steps\n{explain}",
        result.steps, result.scans
    );
}
