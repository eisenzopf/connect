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
const TARGET: [&str; 3] = ["user", "original", "logical"];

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
        DROP INDEX journal_causal_operation; DROP INDEX observations_causal_record;",
        )
        .unwrap();
}

#[test]
fn runtime_sql_indexes_bound_native_scene_and_current_visibility_work() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    // Build disposable synthetic rows against the real table/index/view definitions.
    // Independent signed fixtures cover the writer protocols. Nothing here opens a live store.
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
    let triggers = measure(&c,
        "SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name IN
        ('participants','identities','journal','connections','native_connection_lifetimes','operation_observations')",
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
    let old_count = measure(&c, LEGACY_COUNT, &TARGET, |r| r.get::<_, u64>(0));
    let old_page = measure(&c, LEGACY_PAGE, &TARGET, |r| r.get::<_, String>(0));
    assert_eq!(old_count.rows, [6]);
    assert!(old_routes.scans >= 10000 && old_page.scans >= 10000);
    install(&c).unwrap();
    c.execute_batch("ANALYZE").unwrap();
    let route = routes(&c);
    assert_eq!(route.rows, ["route-1", "route-2", "route-3"]);
    assert_eq!(route.rows, old_routes.rows);
    assert!(
        route.steps < 250 && route.scans == 0,
        "route steps={} scans={}",
        route.steps,
        route.scans
    );
    assert!(plan(&c, INSTALLED_CONNECTIONS, &["session", "runtime"])
        .contains("COVERING INDEX connections_session_runtime_state"));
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
        &["user", "missing-original", "missing-logical"],
        |r| r.get::<_, String>(0)
    )
    .rows
    .is_empty());
}

#[test]
fn runtime_sql_indexes_existing_layout_upgrades_once_with_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    drop(Store::initialize(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    drop_indexes(&c);
    assert_eq!(
        ensure(&c, || Err(Error::forbidden())).unwrap_err().code,
        "forbidden"
    );
    drop(c);
    drop(Store::open(&path, Limits::default()).unwrap());
    let c = Connection::open(&path).unwrap();
    ensure(&c, || panic!("already indexed; no DDL owner needed")).unwrap();
    assert_eq!(
        c.query_row("PRAGMA user_version", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        crate::SCHEMA_VERSION
    );
}
