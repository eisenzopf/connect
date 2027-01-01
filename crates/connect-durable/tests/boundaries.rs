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
        ("durable_key_blocks", "blocks.rs"),
        ("durable_tenants", "provisioning.rs"),
        ("durable_principals", "provisioning.rs"),
        ("durable_operations", "operations.rs"),
        ("durable_operation_outcomes", "operations.rs"),
        ("durable_journal_periods", "journal.rs"),
        ("durable_journal_facts", "session_journal.rs"),
        ("durable_journal_deliveries", "session_journal.rs"),
        ("durable_tenant_period_totals", "journal.rs"),
        ("durable_external_effects", "external_effects.rs"),
        ("durable_call_answers", "call_records.rs"),
        ("durable_call_ends", "call_records.rs"),
    ];
    assert_eq!(owner.len(), TABLES.len());
    let mut files = vec![src.clone()];
    while let Some(path) = files.pop() {
        if path.is_dir() {
            files.extend(
                std::fs::read_dir(&path)
                    .expect("src")
                    .map(|entry| entry.expect("entry").path()),
            );
            continue;
        }
        let file = path
            .strip_prefix(&src)
            .unwrap()
            .to_str()
            .unwrap()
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
        // Per-period journal tables are named only in journal.rs.
        for prefix in PERIOD_TABLES {
            assert!(
                file == "journal.rs"
                    || file == "schema.rs"
                    || file == "lib.rs"
                    || !code.contains(prefix),
                "{file} names {prefix}"
            );
        }
        if file == "journal.rs" {
            // Period tables are inserted, read, created and dropped whole:
            // never updated or deleted from row by row.
            for verb in [
                "UPDATE {",
                "DELETE FROM {",
                "UPDATE durable_journal_e",
                "UPDATE durable_journal_d",
            ] {
                assert!(!code.contains(verb), "journal.rs contains {verb}");
            }
        }
        // History is append-only: no UPDATE of events, deliveries or call
        // rows anywhere, and no DELETE outside retention and purge.
        for verb in [
            "UPDATE durable_journal_events",
            "UPDATE durable_journal_facts",
            "DELETE FROM durable_journal_facts",
            "DELETE FROM durable_journal_deliveries ",
            "UPDATE durable_journal_deliveries",
            "UPDATE durable_call_answers",
            "UPDATE durable_call_ends",
            "DELETE FROM durable_external_effects",
            "DELETE FROM durable_key_blocks",
            "UPDATE durable_key_blocks",
            "DELETE FROM durable_call_answers",
            "DELETE FROM durable_call_ends",
            "DELETE FROM durable_tenants",
            "DELETE FROM durable_principals",
            "DELETE FROM durable_members",
            "DELETE FROM durable_invitations",
            "DELETE FROM durable_session_invitees",
        ] {
            assert!(!code.contains(verb), "{file} contains {verb}");
        }
        if file != "journal.rs" {
            assert!(
                !code.contains("DELETE FROM durable_journal"),
                "{file} deletes journal rows"
            );
        }
        if file != "operations.rs" {
            assert!(
                !code.contains("DELETE FROM durable_operation"),
                "{file} deletes operation rows"
            );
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
    let upper = sql.to_uppercase();
    for forbidden in [
        "CREATE TRIGGER",
        "CREATE VIEW",
        "CHECK(",
        "CHECK (",
        "REFERENCES",
        "AUTOINCREMENT",
        "JSON",
    ] {
        assert!(!upper.contains(forbidden), "migration contains {forbidden}");
    }
    // Integer keys only: every PRIMARY KEY column is an INTEGER.
    for line in sql.split(',') {
        let line = line.trim().to_uppercase();
        if line.contains("PRIMARY KEY") && !line.starts_with("PRIMARY KEY(") {
            assert!(
                line.contains("INTEGER PRIMARY KEY"),
                "non-integer key: {line}"
            );
        }
    }
}

/// The code of a source file without its test modules. rustfmt closes a
/// module on a line of its own, at the indentation of its first line.
fn without_tests(text: &str) -> String {
    let mut code = String::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let bare = line.trim_start();
        if bare.starts_with("//") {
            continue;
        }
        if !bare.starts_with("#[cfg(test)]") && !bare.starts_with("#[cfg(all(test") {
            code.push_str(line);
            code.push('\n');
            continue;
        }
        let Some(item) = lines.find(|l| !l.trim_start().starts_with("#[")) else {
            break;
        };
        if item.contains("mod ") && item.ends_with('{') {
            let end = format!("{}}}", &item[..item.len() - item.trim_start().len()]);
            let _ = lines.find(|l| *l == end);
        } else if !item.ends_with(';') {
            // Another item for tests only. Reading it too is the safe side.
            code.push_str(item);
            code.push('\n');
        }
    }
    code
}

/// The statement that changes or removes a saved journal fact, if there is one.
fn changes_history(code: &str) -> Option<String> {
    let plain = code.replace(['"', '`', '\\'], " ").to_uppercase();
    let words: Vec<_> = plain.split_whitespace().collect();
    words.iter().enumerate().find_map(|(at, word)| {
        let table = word.strip_prefix("MAIN.").unwrap_or(word);
        let table = table
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .next();
        if table != Some("DURABLE_JOURNAL_FACTS") {
            return None;
        }
        let before = &words[at.saturating_sub(3)..at];
        let verb = match before {
            [.., "UPDATE"] | [.., "DELETE", "FROM"] | [.., "REPLACE", "INTO"] => true,
            [.., "UPDATE", "OR", _] => true,
            _ => false,
        };
        verb.then(|| format!("{} {word}", before.join(" ")))
    })
}

/// History is append-only in the crates that hold the same database too. The
/// schema has no trigger that would refuse a change, so the source must not
/// contain one.
#[test]
fn no_code_of_the_store_or_the_service_changes_a_saved_journal_fact() {
    for changed in [
        "c.execute(\"UPDATE durable_journal_facts SET body=?1\")",
        "\"UPDATE\n    main.durable_journal_facts SET body=?1\"",
        "\"update or ignore durable_journal_facts set body=?1\"",
        "\"DELETE FROM durable_journal_facts WHERE seq=?1\"",
        "\"INSERT OR REPLACE INTO durable_journal_facts(seq) VALUES(1)\"",
    ] {
        assert!(changes_history(changed).is_some(), "{changed}");
        let module = format!("fn a() {{}}\n#[cfg(test)]\nmod tests {{\n    {changed};\n}}\n");
        assert_eq!(changes_history(&without_tests(&module)), None);
        let after = format!("{module}fn b() {{\n    {changed};\n}}\n");
        assert!(changes_history(&without_tests(&after)).is_some());
    }
    assert_eq!(changes_history("SELECT 1 FROM durable_journal_facts"), None);

    for name in ["connect-store", "connect-service"] {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join(name)
            .join("src");
        let (mut paths, mut read, mut naming) = (vec![root], 0, 0);
        while let Some(path) = paths.pop() {
            let stem = path.file_stem().unwrap().to_str().unwrap();
            if stem == "tests" || stem.ends_with("_tests") {
                continue;
            }
            if path.is_dir() {
                let entries = std::fs::read_dir(&path).expect("src");
                paths.extend(entries.map(|entry| entry.expect("entry").path()));
                continue;
            }
            if !path.extension().is_some_and(|e| e == "rs" || e == "sql") {
                continue;
            }
            let code = without_tests(&std::fs::read_to_string(&path).expect("read"));
            read += 1;
            naming += usize::from(code.contains("durable_journal_facts"));
            if let Some(statement) = changes_history(&code) {
                panic!("{} changes history: {statement}", path.display());
            }
        }
        assert!(read > 50, "{name}: only {read} files");
        assert!(
            name != "connect-store" || naming > 0,
            "{name} names the table"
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
            "CREATE TRIGGER durable_sneak BEFORE INSERT ON durable_journal_events_p1 BEGIN SELECT 1; END;",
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
    expected.extend(PERIOD_TABLES.iter().map(|p| format!("{p}1")));
    expected.push("journal".into());
    expected.sort();
    assert_eq!(tables, expected);
}
