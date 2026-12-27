//! Independent postconditions for both kinds of signed control decisions.
//! Read the durable bytes on a separate connection, outside the measured turn.
use super::Store;
use connect_durable::session_journal::SUBJECT_NATIVE_CONTROL;
use connect_protocol::{transitions::OperationRecord, Limits};
use rusqlite::{params, Connection};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub(super) fn counts(c: &Connection) -> (u64, u64, u64, u64, u64) {
    c.query_row(
        "SELECT (SELECT count(*) FROM durable_journal_facts),
                (SELECT count(*) FROM durable_journal_deliveries),
                (SELECT count(*) FROM journal),
                (SELECT count(*) FROM operation_decisions),
                (SELECT count(*) FROM operations)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .unwrap()
}

pub(super) fn one_append(c: &Connection, prior: (u64, u64, u64, u64, u64)) {
    assert_eq!(
        counts(c),
        (prior.0 + 1, prior.1 + 1, prior.2, prior.3, prior.4)
    );
}

pub(super) fn verify_link(
    store: &Store,
    c: &Connection,
    decision: &OperationRecord,
    target: &OperationRecord,
    advanced: bool,
) {
    let mut q = c.prepare(
        "SELECT f.body,f.digest,f.revision,f.actor_k,d.recipient_k,d.membership_epoch,d.projection
         FROM durable_journal_facts f JOIN durable_journal_deliveries d ON d.seq=f.seq
         WHERE f.subject_kind=?1 AND f.mutation_id=?2 AND f.original_seq=f.seq",
    ).unwrap();
    let mut rows = q
        .query(params![SUBJECT_NATIVE_CONTROL, decision.operation_id])
        .unwrap();
    let row = rows.next().unwrap().unwrap();
    let body: Vec<u8> = row.get(0).unwrap();
    let digest: Vec<u8> = row.get(1).unwrap();
    let revision: u64 = row.get(2).unwrap();
    let actor: i64 = row.get(3).unwrap();
    let epoch: u64 = row.get(5).unwrap();
    assert_eq!(row.get::<_, i64>(4).unwrap(), actor);
    assert_eq!(row.get::<_, u64>(6).unwrap(), 1);
    assert!(rows.next().unwrap().is_none(), "duplicate delivery");
    assert_eq!(digest, Sha256::digest(&body).to_vec());
    let signed: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(signed["seal"].as_array().unwrap().len(), 32);
    let receipt = if let Some(finished) = signed.get("finished") {
        assert!(!advanced);
        assert_eq!(finished["target"], target.record_id);
        assert_eq!(finished["room"]["epoch"], epoch);
        assert_eq!(finished["actor"], actor);
        &finished["decision"]
    } else {
        let progress = &signed["data"]["progress"];
        assert_eq!(signed["data"]["actor"], actor);
        assert_eq!(progress["record"], target.record_id);
        assert_eq!(progress["operation"], target.operation_id);
        assert_eq!(progress["epoch"], epoch);
        assert_eq!(progress["revision"], revision);
        assert_eq!(progress["previous"], revision - 1);
        assert_eq!(
            progress["state"],
            if advanced {
                target.state.as_str()
            } else {
                "completed"
            }
        );
        &signed["data"]["change"]["decision"]
    };
    assert_eq!(receipt["record"], decision.record_id);
    assert_eq!(receipt["operation"], decision.operation_id);
    assert_eq!(receipt["command"], decision.command_type);
    assert_eq!(&receipt["result"], decision.result.as_ref().unwrap());
    let intent: Value = serde_json::from_str(receipt["intent"].as_str().unwrap()).unwrap();
    assert_eq!(intent["target_operation_id"], target.operation_id);
    assert_eq!(
        intent["action"],
        decision.command_type.strip_prefix("operation.").unwrap()
    );
    assert_eq!(
        revision,
        if advanced {
            target.revision
        } else {
            decision.revision
        }
    );
    let event = format!(
        "native_control_{}_{revision}",
        hex::encode(Sha256::digest(decision.record_id.as_bytes()))
    );
    assert_eq!(decision.causal_event_ids, [event.clone()]);
    assert_eq!(target.causal_event_ids.contains(&event), advanced);

    // An offline copy must be recoverable before the fault. Change the
    // target link in-place and repair the outer digest, but leave the seal.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("relink.sqlite3");
    store.backup(&path).unwrap();
    // Store::open verifies signed history before owned_for_test installs its
    // test writer. Supply the fixture's separate installation file first.
    let sidecar = |db: &std::path::Path| {
        let mut name = db.as_os_str().to_owned();
        name.push(".durable-installation");
        name
    };
    std::fs::copy(sidecar(store.path()), sidecar(&path)).unwrap();
    drop(Store::open_owned_for_test(&path, Limits::default()).unwrap());
    let copy = Connection::open(&path).unwrap();
    let replacement = "x".repeat(target.record_id.len());
    let changed = String::from_utf8(body.clone())
        .unwrap()
        .replacen(&target.record_id, &replacement, 1)
        .into_bytes();
    assert_ne!(changed, body);
    assert_eq!(
        copy.execute(
            "UPDATE durable_journal_facts SET body=?1,digest=?2
         WHERE subject_kind=?3 AND mutation_id=?4 AND body=?5",
            params![
                changed,
                Sha256::digest(&changed).to_vec(),
                SUBJECT_NATIVE_CONTROL,
                decision.operation_id,
                body
            ],
        )
        .unwrap(),
        1
    );
    drop(copy);
    assert!(Store::open_owned_for_test(&path, Limits::default()).is_err());
}
