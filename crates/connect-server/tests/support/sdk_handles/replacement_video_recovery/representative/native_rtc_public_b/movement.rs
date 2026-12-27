//! Independent read-only evidence for one endpoint replacement. The Session
//! owns negotiated readiness. The ledger owns admission, the exact physical
//! attempts and one immutable terminal receipt.
use super::*;

// The other two endpoints belong to a different, pooled Session.
pub(super) const ATTACHMENT_GENERATION: u64 = 3;

struct Fact {
    seq: i64,
    attempt: Option<i64>,
    kind: i64,
    terminal: bool,
    change: Value,
    deliveries: u64,
    revision: u64,
    owner: (i64, i64),
}

fn facts(db: &rusqlite::Connection) -> Vec<Fact> {
    let mut query = db
        .prepare(
            "SELECT x.seq,x.attempt_seq,x.kind,x.terminal,x.body,
            (SELECT count(*) FROM durable_journal_deliveries d WHERE d.seq=x.seq),
            x.format_version=1 AND x.original_seq=a.seq
             AND (x.tenant_k,x.actor_k,x.conversation_k,x.session_k,x.subject_kind,x.subject_k)
             IS (a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_kind,a.subject_k), x.revision, a.tenant_k, a.actor_k
         FROM durable_journal_facts a JOIN durable_journal_facts x
          ON x.original_seq=a.seq OR x.attempt_seq IN
             (SELECT seq FROM durable_journal_facts WHERE original_seq=a.seq)
         WHERE a.mutation_id=?1 AND a.seq=a.original_seq AND a.subject_kind=12 AND a.kind=2
         ORDER BY x.seq",
        )
        .unwrap();
    let rows = query
        .query_map([MIXED], |row| {
            assert!(row.get::<_, bool>(6)?, "crossed original or authority");
            Ok(Fact {
                seq: row.get(0)?,
                attempt: row.get(1)?,
                kind: row.get(2)?,
                terminal: row.get(3)?,
                change: serde_json::from_slice::<Value>(&row.get::<_, Vec<u8>>(4)?).unwrap()
                    ["change"]
                    .clone(),
                deliveries: row.get(5)?,
                revision: row.get(7)?,
                owner: (row.get(8)?, row.get(9)?),
            })
        })
        .unwrap();
    rows.collect::<rusqlite::Result<_>>().unwrap()
}

// Endpoint moves have two distinct names. The browser receives a public
// Connection from the signed record. The journal binds the media owner to
// the initiating principal and logical mutation, even before that cut.
fn check_targets(rows: &[Fact], record: &str, candidate: &str) -> String {
    use sha2::{Digest, Sha256};
    assert_eq!(candidate, format!("replacement_{record}"));
    let (tenant, actor) = rows[0].owner;
    let mut hash = Sha256::new();
    hash.update(b"connect:connection.replace:v1\0");
    hash.update(tenant.to_be_bytes());
    hash.update(actor.to_be_bytes());
    hash.update(MIXED.as_bytes());
    let runtime = format!("replace-target-{}", hex::encode(hash.finalize()));
    assert_eq!(rows[1].change["Setup"]["target"], runtime);
    runtime
}

pub(super) fn allocated(
    path: &Path,
    source: &str,
    retained: &str,
    endpoint: &str,
    record: &str,
    target: &str,
) -> (String, u64, String) {
    let db =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let rows = facts(&db);
    let authority = &rows[0].change["Admit"]["authority"];
    assert_eq!(authority["source_connection_id"], source);
    assert_eq!(authority["retained_connection_id"], retained);
    let reserved = authority["video"]["reservation_id"].as_str().unwrap();
    assert!(!reserved.is_empty());
    let setup = &rows[1].change["Setup"];
    assert_eq!(setup["step"], "Prepare");
    assert_eq!(setup["endpoint"], endpoint);
    let runtime = check_targets(&rows, record, target);
    assert!(rows
        .iter()
        .all(|row| !row.terminal && row.deliveries == 0 && row.change.get("Issue").is_none()));
    (
        reserved.into(),
        setup["generation"].as_u64().unwrap(),
        runtime,
    )
}

pub(in super::super) fn finished(
    db: &rusqlite::Connection,
    source: &str,
    original: &RetiredMove,
) -> Option<Value> {
    let rows = facts(db);
    if !rows.iter().any(|row| row.terminal) {
        return None;
    }
    assert_eq!(
        rows.len(),
        9,
        "one admission, three setup pairs, one cut pair"
    );
    assert_eq!((rows[0].kind, rows[0].attempt), (2, None));
    let authority = &rows[0].change["Admit"]["authority"];
    assert_eq!(authority["source_connection_id"], source);
    assert_eq!(authority["video"]["reservation_id"], original.reservation);
    for (index, pair) in rows[1..].chunks_exact(2).enumerate() {
        let (start, end) = (&pair[0], &pair[1]);
        let terminal = index == 3;
        assert_eq!(
            (start.kind, start.attempt, start.terminal, start.deliveries),
            (4, Some(start.seq), false, 0)
        );
        assert_eq!(
            (end.kind, end.attempt, end.terminal, end.deliveries),
            (5, Some(start.seq), terminal, u64::from(terminal))
        );
        if terminal {
            assert!(start.change["Issue"]["effect"]
                .as_u64()
                .is_some_and(|e| e > 0));
        } else {
            let setup = &start.change["Setup"];
            assert_eq!(setup["step"], ["Prepare", "Allocate", "Start"][index]);
            assert_eq!(setup["target"], original.runtime);
            assert_eq!(setup["generation"], ATTACHMENT_GENERATION);
            assert_eq!(end.change, "Prepared");
        }
    }
    let finish = &rows[8].change["Finish"];
    assert_eq!(finish["state"], "Succeeded");
    assert_eq!(rows[8].revision, rows[7].revision + 1);
    let projection = &finish["projection"];
    assert_eq!(projection["revision"], rows[8].revision);
    assert_eq!(projection["kind"], "operation_updated");
    let delivered: Value = serde_json::from_str(projection["data_json"].as_str().unwrap()).unwrap();
    assert_eq!(delivered["state"], "completed");
    assert_eq!(delivered["command_type"], "connection.replace");
    assert_eq!(delivered["operation_id"], MIXED);
    assert_eq!(delivered["record_id"], original.record);
    assert_eq!(delivered["connection_id"], source);
    let bytes: Vec<u8> = serde_json::from_value(finish["payload"].clone()).unwrap();
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(result["activation_state"], "ready");
    assert_eq!(result["connection_id"], original.candidate);
    assert_eq!(result["generation"], original.generation);
    assert_eq!(result["replaces"], source);
    assert_eq!(
        result["admitted_connection_ids"],
        json!([original.candidate])
    );
    assert_eq!(result["retired_connection_ids"], json!([source]));
    assert_eq!(
        result["retained_connection_ids"],
        json!([authority["retained_connection_id"]])
    );
    let activated = &result["webrtc_public_video_phase"];
    assert_eq!(activated["phase"], "activated");
    assert_eq!(activated["operation_id"], MIXED);
    assert_eq!(activated["operation_record_id"], original.record);
    assert_eq!(activated["reservation_id"], original.reservation);
    assert_eq!(activated["target_connection_id"], original.candidate);
    assert_eq!(activated["target_generation"], original.generation);
    Some(result)
}

/// Read the one cut attempt and its exact settlement, separately from the
/// signed receiver's acknowledgment. An unanswered issue proves no success.
pub(super) fn cut(
    db: &rusqlite::Connection,
    record: &str,
    candidate: &str,
    settled: bool,
) -> Value {
    let rows = facts(db);
    assert_eq!(rows.len(), 8 + usize::from(settled));
    check_targets(&rows, record, candidate);
    let issue = &rows[7];
    assert_eq!((issue.kind, issue.attempt), (4, Some(issue.seq)));
    assert!(rows[..8].iter().all(|r| !r.terminal && r.deliveries == 0));
    if settled {
        assert_eq!(rows[8].deliveries, 1);
        assert_eq!(rows[8].revision, issue.revision + 1);
    }
    let effect = issue.change["Issue"]["effect"].as_u64().unwrap();
    assert!(effect > 0);
    let attempts = rows
        .iter()
        .filter(|f| f.change.get("Issue").is_some())
        .count();
    let confirmations = rows
        .iter()
        .filter(|f| {
            f.kind == 5
                && f.terminal
                && f.attempt == Some(issue.seq)
                && f.change["Finish"]["state"] == "Succeeded"
        })
        .count();
    let activated = rows
        .iter()
        .filter(|f| f.terminal)
        .filter(|f| {
            let payload: Vec<u8> =
                serde_json::from_value(f.change["Finish"]["payload"].clone()).unwrap();
            let result: Value = serde_json::from_slice(&payload).unwrap();
            result["webrtc_public_video_phase"]["phase"] == "activated"
                && result["connection_id"] == candidate
        })
        .count();
    assert_eq!(
        (attempts, confirmations, activated),
        (1, usize::from(settled), usize::from(settled))
    );
    json!({"original_seq":rows[0].seq, "attempt_seq":issue.seq, "revision":rows.last().unwrap().revision,
        "effect":effect,"attempts":attempts,"confirmed":confirmations,"activated":activated})
}
