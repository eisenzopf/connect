//! Executable target storage design. This creates a new disposable file and
//! deliberately uses no Store, live server, legacy tables or migration code.
use rusqlite::{params, params_from_iter, Connection, Params, Result, StatementStatus};
use std::{cell::Cell, time::Instant};

const SCHEMA: &str = include_str!("../migrations/013_session_journal.sql");
const WRITE: &str = "INSERT INTO durable_journal_facts
    (seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,kind,format_version,
     occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body)
    VALUES (?1,1,2,3,7,3,?2,?3,1,1700000000000,4,?4,?5,?6,?7,?8,?9)";
const COLD: &str = "SELECT f.seq,f.digest,coalesce(t.kind,f.kind),coalesce(t.body,f.body)
    FROM durable_journal_facts f LEFT JOIN durable_journal_facts t ON t.original_seq=f.seq AND t.terminal=1
    WHERE f.tenant_k=?1 AND f.actor_k=?2 AND f.mutation_id=?3";
const INBOX: &str = "SELECT f.seq,d.membership_epoch,d.projection,f.body
    FROM durable_journal_deliveries d JOIN durable_journal_facts f ON f.seq=d.seq
    WHERE d.recipient_k=?1 AND d.seq>?2 AND f.tenant_k=?3 ORDER BY d.seq LIMIT ?4";

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct Trace {
    reads: usize,
    writes: usize,
    controls: usize,
    triggers: usize,
    bodies: usize,
}
thread_local! { static TRACE: Cell<Trace> = Cell::default(); }
fn count(sql: &str) {
    let mut t = TRACE.get();
    match sql.split_whitespace().next().unwrap_or_default() {
        "INSERT" => t.writes += 1,
        "BEGIN" | "COMMIT" | "ROLLBACK" => t.controls += 1,
        "--" if sql.starts_with("-- TRIGGER ") => t.triggers += 1,
        "--" => t.bodies += 1,
        _ => t.reads += 1,
    }
    TRACE.set(t);
}

fn run(c: &Connection, sql: &str, args: impl Params) -> Result<i64> {
    let mut stmt = c.prepare_cached(sql)?;
    stmt.reset_status(StatementStatus::VmStep);
    stmt.execute(args)?;
    Ok(i64::from(stmt.get_status(StatementStatus::VmStep)))
}

fn issue(c: &Connection, seq: i64, id: &str, recipients: &[i64]) -> Result<i64> {
    if seq <= 0
        || id.is_empty()
        || id.len() > 128
        || recipients.len() > 4096
        || recipients.iter().any(|&k| k <= 0)
    {
        return Err(rusqlite::Error::InvalidParameterName(
            "invalid append".to_owned(),
        ));
    }
    let digest = [42_u8; 32];
    // Synthetic fixed-size typed payload. This isolates the SQL shape.
    let body = [9_u8; 192];
    let mut vm = run(c, "BEGIN IMMEDIATE", [])?;
    let result = (|| {
        vm += run(
            c,
            WRITE,
            params![seq, seq, 1, id, &digest[..], seq, None::<i64>, 1, &body[..]],
        )?;
        if !recipients.is_empty() {
            let values = (0..recipients.len())
                .map(|_| "(?1,?,?,?)")
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!("INSERT INTO durable_journal_deliveries(seq,recipient_k,membership_epoch,projection) VALUES {values}");
            vm += run(
                c,
                &sql,
                params_from_iter(
                    std::iter::once(seq)
                        .chain(recipients.iter().flat_map(|&k| [k, 1 + k % 8, 1 + k % 2])),
                ),
            )?;
        }
        vm += run(c, "COMMIT", [])?;
        Ok(vm)
    })();
    if result.is_err() && !c.is_autocommit() {
        c.execute_batch("ROLLBACK")?;
    }
    result
}

#[test]
fn warmed_file_appends_have_no_reads_triggers_or_third_write() -> Result<()> {
    // Keep the entire installation and its two WAL sidecars in test scratch.
    let dir = std::env::temp_dir().join(format!(
        "connect-append-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("probe.db");
    let mut c = Connection::open(&path)?;
    c.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
    c.execute_batch(SCHEMA)?;
    c.trace(Some(count));
    for (i, n) in [0, 1, 3, 16, 256, 257, 4096].into_iter().enumerate() {
        let ids = (1..=n).collect::<Vec<i64>>();
        let seq = (i as i64) * 10 + 1;
        issue(&c, seq, &format!("a{seq}"), &ids)?;
        let mut samples = Vec::new();
        for offset in 1..=9 {
            let num = seq + offset;
            let id = format!("b{num}");
            TRACE.set(Trace::default());
            let start = Instant::now();
            let vm = issue(&c, num, &id, &ids)?;
            let us = start.elapsed().as_micros();
            let t = TRACE.get();
            assert_eq!(
                t,
                Trace {
                    controls: 2,
                    writes: 1 + usize::from(n != 0),
                    ..Trace::default()
                }
            );
            let rows: i64 = c.query_row(
                "SELECT COUNT(*) FROM durable_journal_deliveries WHERE seq=?1",
                [num],
                |r| r.get(0),
            )?;
            assert_eq!(rows, n);
            samples.push((us, vm));
        }
        samples.sort_unstable();
        let (us, vm) = samples[4];
        assert!(samples.iter().all(|s| s.1 == vm));
        eprintln!("journal_design n={n} reads=0 writes={} controls=2 triggers=0 bodies=0 vm={vm} us={us} min={} max={}",1+usize::from(n!=0),samples[0].0,samples[8].0);
    }
    drop(c);
    let c = Connection::open(&path)?;
    assert_eq!(
        c.query_row(COLD, params![1, 4, "b70"], |r| r.get::<_, i64>(0))?,
        70
    );
    assert_eq!(
        c.query_row(INBOX, params![4096, 69, 1, 8], |r| r.get::<_, i64>(0))?,
        70
    );
    drop(c);
    std::fs::remove_dir_all(dir).unwrap();
    Ok(())
}

#[test]
fn duplicate_mutation_and_duplicate_delivery_leave_no_partial_facts() -> Result<()> {
    let c = Connection::open_in_memory()?;
    c.execute_batch(SCHEMA)?;
    assert!(issue(&c, 1, "", &[1]).is_err());
    assert!(issue(&c, 1, "invalid", &[0]).is_err());
    assert!(issue(&c, 1, "oversize", &vec![1; 4097]).is_err());
    issue(&c, 1, "first", &[1, 2])?;
    assert!(issue(&c, 2, "first", &[1, 3]).is_err());
    assert!(issue(&c, 2, "second", &[1, 1]).is_err());
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM durable_journal_facts", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM durable_journal_deliveries", [], |r| r
            .get::<_, i64>(0))?,
        2
    );
    issue(&c, 2, "second", &[1, 3])?;
    for q in [COLD, INBOX] {
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {q}"))?
            .query_map(
                params_from_iter(std::iter::repeat_n(1, q.matches('?').count())),
                |r| r.get::<_, String>(3),
            )?
            .collect::<Result<Vec<_>>>()?;
        assert!(plan.iter().all(|p| p.starts_with("SEARCH ")), "{plan:?}");
    }
    Ok(())
}

#[test]
fn only_one_terminal_and_one_definitive_settlement_per_attempt() -> Result<()> {
    let c = Connection::open_in_memory()?;
    c.execute_batch(SCHEMA)?;
    let append = |seq: i64, kind: i64, attempt: Option<i64>, terminal: bool| {
        run(
            &c,
            WRITE,
            params![
                seq,
                seq,
                kind,
                (seq == 1).then_some("replace"),
                (seq == 1).then_some(&[3_u8; 32][..]),
                1,
                attempt,
                terminal,
                &[0_u8][..]
            ],
        )
    };
    append(1, 2, None, false)?;
    append(2, 4, Some(2), false)?;
    append(3, 6, Some(2), false)?;
    append(4, 5, Some(2), false)?;
    assert!(append(5, 5, Some(2), false).is_err());
    append(5, 3, None, true)?;
    assert!(append(6, 3, None, true).is_err());
    assert_eq!(
        c.query_row(COLD, params![1, 4, "replace"], |r| r.get::<_, i64>(2))?,
        3
    );
    Ok(())
}
