use super::*;
use rusqlite::Connection;

const READ: &str = "SELECT membership_epoch,state,fact_id FROM session_connected_presence
    WHERE session_id=?1 AND participant_id=?2 ORDER BY membership_epoch";

fn appearances(c: &Connection, sid: &str, pid: &str) -> Vec<(u64, String, String)> {
    c.prepare(READ)
        .unwrap()
        .query_map(params![sid, pid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn latest_committed_fact_is_the_only_presence_across_rollback_rejoin_and_reopen() {
    let f = Fixture::new();
    let pid = f.member(0).participant_id;
    let mut c = f.conversation_fixture_writer();
    let append = |c: &Connection, id: &str, epoch: i64, kind: &str| {
        let mut fact = serde_json::json!({"kind":kind, "data":{
            "fact_id":id,"session":{"id":f.sid,"conversation_id":f.cid},
            "membership_epoch":epoch
        }});
        if kind == JOIN {
            fact["data"]["participant"] = serde_json::json!({"participant_id":pid});
        } else {
            fact["data"]["participant_id"] = serde_json::json!(pid);
        }
        match id {
            "missing" => {
                fact["data"].as_object_mut().unwrap().remove("participant");
            }
            "wrong-epoch" => fact["data"]["membership_epoch"] = serde_json::json!(epoch + 1),
            "wrong-subject" => fact["data"]["participant_id"] = serde_json::json!("other"),
            _ => (),
        }
        c.execute("INSERT INTO session_participant_facts
            (fact_k,fact_id,conversation_id,session_id,participant_id,membership_epoch,kind,fact_json,audience_json)
            VALUES((SELECT next_k FROM next_lifecycle_key),?1,?2,?3,?4,?5,?6,?7,'[]')",
            params![id,f.cid,f.sid,pid,epoch,kind,fact.to_string()])
    };
    const JOIN: &str = "session_participant_joined";
    const LEFT: &str = "session_participant_left";
    assert!(appearances(&c, &f.sid, &pid).is_empty());
    assert!(append(&c, "unbound", 2, JOIN).is_err());
    assert!(append(&c, "missing", 1, JOIN).is_err());
    assert!(append(&c, "wrong-epoch", 1, JOIN).is_err());
    assert!(append(&c, "wrong-subject", 1, LEFT).is_err());
    assert_eq!(append(&c, "z", 1, JOIN).unwrap(), 1);
    {
        let tx = c.transaction().unwrap();
        append(&tx, "a", 1, LEFT).unwrap();
        assert_eq!(
            appearances(&tx, &f.sid, &pid),
            [(1, "left".into(), "a".into())]
        );
        tx.rollback().unwrap();
    }
    assert_eq!(
        appearances(&c, &f.sid, &pid),
        [(1, "joined".into(), "z".into())]
    );
    assert!(c
        .execute("UPDATE session_connected_presence SET state='left'", [])
        .is_err());
    append(&c, "a", 1, LEFT).unwrap();
    c.execute(
        "INSERT INTO session_participants
        SELECT session_id,conversation_id,tenant_id,participant_id,2,role,state
        FROM session_participants WHERE session_id=?1 AND participant_id=?2 AND membership_epoch=1",
        params![f.sid, pid],
    )
    .unwrap();
    append(&c, "b", 2, JOIN).unwrap();
    drop(c);
    let path = f.store.path().to_owned();
    drop(f.store);
    let reopened = Store::open(&path, Limits::default()).unwrap();
    let c = reopened.connection().unwrap();
    assert_eq!(
        appearances(&c, &f.sid, &pid),
        [
            (1, "left".into(), "a".into()),
            (2, "joined".into(), "b".into())
        ]
    );
    let hints: u64 = c
        .query_row(
            "SELECT COUNT(*) FROM session_lifecycle_hints WHERE session_id=?1",
            [&f.sid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(hints, 3);
}

#[test]
fn latest_lookup_seeks_the_session_or_member_and_never_walks_history() {
    let f = Fixture::new();
    let c = f.store.connection().unwrap();
    for predicate in ["session_id=?1", "participant_id=?1 AND membership_epoch=1"] {
        let sql = format!("EXPLAIN QUERY PLAN SELECT fact_id FROM session_connected_presence WHERE {predicate} AND state='joined'");
        let plan = c
            .prepare(&sql)
            .unwrap()
            .query_map(["key"], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        assert!(
            plan.contains("appearance_latest")
                && plan.contains("SEARCH sp")
                && !plan.contains("SCAN ")
                && !plan.contains("TEMP B-TREE"),
            "{plan}"
        );
    }
}

#[test]
fn lifecycle_pages_seek_all_four_sources_and_share_one_rollback_safe_order() {
    let f = Fixture::new();
    let pid = f.member(0).participant_id;
    assert_eq!(f.store.session_lifecycle_hint_watermark().unwrap(), 0);
    {
        let mut c = f.conversation_fixture_writer();
        let sql = "SELECT sequence,kind,fact_id,conversation_id,session_id
            FROM session_lifecycle_hints WHERE sequence>?1 ORDER BY sequence LIMIT ?2";
        let plan = c
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map([0, 16], |r| r.get::<_, String>(3))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        for table in [
            "session_participant_facts",
            "session_started_facts",
            "session_terminal_facts",
            "record_ready_facts",
        ] {
            assert!(
                plan.contains(&format!("SEARCH {table} USING INTEGER PRIMARY KEY")),
                "{plan}"
            );
        }
        assert!(!plan.contains("TEMP B-TREE"), "{plan}");
        for commit in [false, true] {
            let tx = c.transaction().unwrap();
            for k in 1..=35 {
                if k == 17 {
                    let fact = serde_json::json!({"session":{"id":f.sid,"conversation_id":f.cid,"state":"active"}});
                    tx.execute(
                        "INSERT INTO session_started_facts
                        VALUES((SELECT next_k FROM next_lifecycle_key),?1,?2,?3,'[]')",
                        params![f.sid, f.cid, fact.to_string()],
                    )
                    .unwrap();
                    continue;
                }
                let id = format!("test-{k}");
                let kind = if k % 2 == 1 {
                    "session_participant_joined"
                } else {
                    "session_participant_left"
                };
                let mut fact = serde_json::json!({"kind":kind,"data":{
                    "session":{"id":f.sid,"conversation_id":f.cid},"fact_id":id,"membership_epoch":1
                }});
                if k % 2 == 1 {
                    fact["data"]["participant"] = serde_json::json!({"participant_id":pid});
                } else {
                    fact["data"]["participant_id"] = serde_json::json!(pid);
                }
                tx.execute(
                    "INSERT INTO session_participant_facts
                    VALUES((SELECT next_k FROM next_lifecycle_key),?1,?2,?3,?4,1,?5,?6,'[]')",
                    params![id, f.cid, f.sid, pid, kind, fact.to_string()],
                )
                .unwrap();
            }
            if commit {
                tx.commit().unwrap()
            } else {
                tx.rollback().unwrap()
            }
        }
        let mut seen = Vec::new();
        for size in [16, 16, 3, 0] {
            let after = seen.last().copied().unwrap_or(0);
            let page = c
                .prepare(sql)
                .unwrap()
                .query_map(params![after, Store::LIFECYCLE_PAGE_SIZE], |r| {
                    r.get::<_, u64>(0)
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert_eq!(page.len(), size);
            seen.extend(page);
        }
        assert_eq!(seen, (1..=35).collect::<Vec<_>>());
    }
    assert_eq!(f.store.session_lifecycle_hint_watermark().unwrap(), 35);
}
