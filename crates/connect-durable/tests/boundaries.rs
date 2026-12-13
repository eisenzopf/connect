//! Structural rules: crate boundaries, one writer module per table, and no
//! SQL rules (triggers or views) on durable tables.
mod common;
use common::*;
use connect_durable::*;
use std::path::Path;
use std::process::Command;

fn normal_dependencies(package: &str) -> String {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    let output = Command::new(env!("CARGO"))
        .args([
            "tree",
            "--offline",
            "--quiet",
            "-e",
            "normal,build",
            "--prefix",
            "none",
            "-p",
            package,
            "--manifest-path",
        ])
        .arg(&manifest)
        .output()
        .expect("cargo tree");
    assert!(output.status.success(), "cargo tree -p {package} failed");
    String::from_utf8(output.stdout).expect("utf-8")
}

fn names(tree: &str) -> Vec<&str> {
    tree.lines()
        .filter_map(|line| line.split_whitespace().next())
        .collect()
}

#[test]
fn runtime_and_durable_store_stay_separate() {
    let runtime = normal_dependencies("connect-session-runtime");
    let runtime = names(&runtime);
    for forbidden in [
        "connect-durable",
        "connect-store",
        "rusqlite",
        "libsqlite3-sys",
    ] {
        assert!(
            !runtime.contains(&forbidden),
            "connect-session-runtime depends on {forbidden}"
        );
    }
    let durable = normal_dependencies("connect-durable");
    let durable = names(&durable);
    for forbidden in [
        "connect-session-runtime",
        "connect-store",
        "connect-service",
    ] {
        assert!(
            !durable.contains(&forbidden),
            "connect-durable depends on {forbidden}"
        );
    }
}

/// Every SQL text naming a durable table appears only in that table's writer
/// module, and no module updates or deletes journal rows.
#[test]
fn one_writer_module_per_table() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let owner = [
        ("durable_schema", "schema.rs"),
        ("durable_operations", "operations.rs"),
        ("durable_journal", "journal.rs"),
        ("durable_external_effects", "external_effects.rs"),
        ("durable_call_records", "call_records.rs"),
    ];
    assert_eq!(owner.len(), TABLES.len());
    for entry in std::fs::read_dir(&src).expect("src") {
        let path = entry.expect("entry").path();
        let file = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_owned();
        let text = std::fs::read_to_string(&path).expect("read");
        let code: String = text
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        for (table, writer) in owner {
            // The schema module names every table only in its trigger check
            // and table list; it issues no row SQL against them.
            let names_it = code.contains(&format!("{table}("))
                || code.contains(&format!("{table} "))
                || code.contains(&format!("FROM {table}"));
            if names_it
                && file != writer
                && !(file == "schema.rs" && !code.contains(&format!("INTO {table}")))
            {
                panic!("{file} issues SQL against {table}, owned by {writer}");
            }
        }
        for verb in [
            "UPDATE durable_journal",
            "DELETE FROM durable_journal",
            "DELETE FROM durable_operations",
            "DELETE FROM durable_external_effects",
            "DELETE FROM durable_call_records",
        ] {
            assert!(!code.contains(verb), "{file} contains {verb}");
        }
    }
    let migrations = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations/001_durable.sql"),
    )
    .expect("migration");
    let sql: String = migrations
        .lines()
        .filter(|l| !l.trim_start().starts_with("--"))
        .collect();
    for forbidden in ["CREATE TRIGGER", "CREATE VIEW", "CHECK("] {
        assert!(
            !sql.to_uppercase().contains(forbidden),
            "migration contains {forbidden}"
        );
    }
}

#[tokio::test]
async fn the_schema_has_no_triggers_or_views_and_refuses_them() {
    let path = db("schema-rules");
    let durable = open(&path);
    durable.close();
    let connection = rusqlite::Connection::open(&path).expect("open");
    let rules: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type IN ('trigger','view')",
            [],
            |r| r.get(0),
        )
        .expect("count");
    assert_eq!(rules, 0);
    // Counter-test: a trigger added behind the writers' back is refused.
    connection
        .execute_batch(
            "CREATE TRIGGER durable_sneak BEFORE INSERT ON durable_journal BEGIN SELECT 1; END;",
        )
        .expect("trigger");
    drop(connection);
    let refused = Durable::open(&path, metered()).err();
    assert!(matches!(refused, Some(Error::Invalid(_))), "{refused:?}");
}

/// Sharing the file: connect-store's own tables and pragma are untouched.
#[tokio::test]
async fn sharing_the_file_leaves_other_tables_and_user_version_alone() {
    let path = db("shared");
    {
        let connection = rusqlite::Connection::open(&path).expect("open");
        connection
            .execute_batch(
                "CREATE TABLE journal(sequence INTEGER PRIMARY KEY); PRAGMA user_version=143;",
            )
            .expect("foreign schema");
    }
    let durable = open(&path);
    durable.close();
    let connection = rusqlite::Connection::open(&path).expect("open");
    let version: i64 = connection
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .expect("version");
    assert_eq!(version, 143);
    let tables: Vec<String> = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
        .expect("prepare")
        .query_map([], |r| r.get(0))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows");
    let mut expected: Vec<String> = TABLES.iter().map(|t| t.to_string()).collect();
    expected.push("journal".into());
    expected.sort();
    assert_eq!(tables, expected);
}
