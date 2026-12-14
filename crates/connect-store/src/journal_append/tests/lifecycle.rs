//! Count the statements SQLite actually runs, including nested triggers on
//! the installed Store schema. A trigger marker alone is not an executed body.
use super::*;
use crate::session_terminal_lifecycle::{scopes, stored};
use rusqlite::{params, StatementStatus};

fn measured(c: &mut Connection, rows: &[JournalRow<'_>], fact_insert: Option<&str>) {
    let sql = statement(false);
    let steps = |db: &Connection| {
        db.prepare_cached(&sql)
            .unwrap()
            .reset_status(StatementStatus::VmStep)
    };
    let _ = steps(c);
    TRACED.with(|lines| lines.borrow_mut().clear());
    let before = c.total_changes();
    c.trace(Some(traced));
    let started = std::time::Instant::now();
    let result = append_all(c, rows);
    let elapsed = started.elapsed();
    c.trace(None);
    #[cfg(feature = "test-support")]
    crate::native_handoff_pilot_for_test::watch(c);
    result.unwrap();
    let vm = steps(c);
    let lines = TRACED.with(|lines| lines.take());
    let mut writes = Vec::new();
    let mut bodies = 0;
    for line in &lines {
        if line.starts_with("-- TRIGGER") {
            continue;
        }
        if let Some(body) = line.strip_prefix("-- ") {
            bodies += 1;
            if !body.starts_with("SELECT ") {
                writes.push(body);
            }
        }
    }
    println!(
        "{} rows={} trigger_bodies={bodies} dml={} vm={vm} elapsed={elapsed:?}",
        rows[0].kind,
        rows.len(),
        1 + writes.len()
    );
    assert!(vm > 0 && lines[0].starts_with("INSERT INTO journal("));
    assert_eq!(
        lines.iter().filter(|line| !line.starts_with("-- ")).count(),
        1,
        "{lines:?}"
    );
    assert_eq!(
        writes.len(),
        usize::from(fact_insert.is_some()),
        "{lines:?}"
    );
    if let Some(prefix) = fact_insert {
        assert!(writes[0].starts_with(prefix), "{lines:?}");
    }
    // A single nested INSERT must also never fan out into an audience table.
    assert_eq!(
        c.total_changes() - before,
        (rows.len() + writes.len()) as u64
    );
}

#[test]
fn terminal_fanout_freezes_exact_original_audience_in_one_extra_write() {
    for kind in ["session_ended", "session_control"] {
        let f = Fixture::new();
        let proof = f
            .store
            .try_acquire_authority(&[
                AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap(),
                AuthorityScope::identity(&f.ids[1], AuthorityMode::Write).unwrap(),
                AuthorityScope::identity(&f.ids[2], AuthorityMode::Write).unwrap(),
            ])
            .unwrap();
        let mut c = f.store.connection_with_authority(&proof).unwrap();
        let sid = "terminal-test";
        c.execute(
            "INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,
                 topology_revision,created_at,updated_at,terminal_reason_code,ended_reason)
                 VALUES(?1,?2,?3,?4,'ended','[\"audio\"]',2,1,2,488,'done')",
            params![sid, f.cid, f.ids[0], f.ids[1]],
        )
        .unwrap();
        // Carol was in the original Session but lost authority before the fact.
        assert_eq!(
            c.execute(
                "INSERT INTO resource_audiences
            SELECT 'session',?1,conversation_id,participant_id,membership_epoch
            FROM participants WHERE conversation_id=?2 AND identity_id=?3",
                params![sid, f.cid, f.ids[2]]
            )
            .unwrap(),
            1
        );
        c.execute("UPDATE identities SET revoked=1 WHERE id=?1", [&f.ids[2]])
            .unwrap();
        let mut expected: Vec<_> = f.ids[..2]
            .iter()
            .map(|id| {
                let m = crate::audience::member(&c, id, &f.cid, true).unwrap();
                (id.clone(), m.participant_id, m.membership_epoch)
            })
            .collect();
        expected.sort_by(|a, b| a.1.cmp(&b.1));
        let mut session = crate::session_control::view(&c, &f.cid, sid).unwrap();
        if kind == "session_control" {
            session.topology_revision = 33;
        }
        let mut rows: Vec<_> = f.ids[..2]
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let mut row = JournalRow::new(format!("terminal-{i}"), id, &f.cid, kind);
                if kind == "session_control" {
                    row.data_json = Some(serde_json::json!({"session":session}).to_string());
                } else {
                    row.session_json = Some(serde_json::to_string(&session).unwrap());
                }
                row
            })
            .collect();
        measured(&mut c, &rows, Some("INSERT INTO session_terminal_facts"));
        let original = stored(&c, &f.cid, sid).unwrap();
        assert_eq!(original.0.session, session);
        assert_eq!(original.0.reason_code, 488);
        assert_eq!(original.1, expected);
        let actor = |i: usize| crate::Actor {
            identity_id: f.ids[i].clone(),
            credential_id: "key".into(),
            scope: Scope::operator(),
            expires_at: crate::now() + 60,
        };
        scopes(&c, &actor(1), &f.cid, sid).unwrap();
        c.execute(
            "UPDATE identities SET revoked=(id=?1) WHERE id IN (?1,?2)",
            params![f.ids[1], f.ids[2]],
        )
        .unwrap();
        rows[0].id = "terminal-again".into();
        measured(&mut c, &rows[..1], None);
        assert_eq!(stored(&c, &f.cid, sid).unwrap(), original);
        for i in [1, 2] {
            assert_eq!(
                scopes(&c, &actor(i), &f.cid, sid).unwrap_err().code,
                "forbidden"
            );
        }
    }
}

#[test]
fn closure_fanout_checks_the_closed_room_and_writes_only_one_original_fact() {
    let f = Fixture::new();
    let proof = f
        .store
        .try_acquire_authority(&[
            AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()
        ])
        .unwrap();
    let mut c = f.store.connection_with_authority(&proof).unwrap();
    let mut rows: Vec<_> = f.ids[..3]
        .iter()
        .enumerate()
        .map(|(i, id)| JournalRow::new(format!("close-{i}"), id, &f.cid, "conversation_closed"))
        .collect();
    assert!(append_all(&c, &rows).is_err());
    c.execute(
        "UPDATE conversations SET closed=1,reason_code=200,reason='original' WHERE id=?1",
        [&f.cid],
    )
    .unwrap();
    measured(
        &mut c,
        &rows,
        Some("INSERT OR IGNORE INTO conversation_closure_facts"),
    );
    rows[0].id = "close-again".into();
    measured(&mut c, &rows[..1], None);
    let count: usize = c
        .query_row(
            "SELECT COUNT(*) FROM conversation_closure_facts
        WHERE conversation_id=?1 AND reason_code=200 AND reason='original' AND closed_at>0",
            [&f.cid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}
