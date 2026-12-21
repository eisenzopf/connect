//! Read the committed originals from this isolated fixture's journal. SQLite
//! has no installed owner's private views on an independent reader.
use super::*;
use sha2::{Digest, Sha256};

fn parse(value: &Value) -> Value {
    serde_json::from_str(value.as_str().unwrap()).unwrap()
}

fn digest(value: &Value) -> String {
    hex::encode(Sha256::digest(value.as_str().unwrap().as_bytes()))
}

fn only<'a>(mut values: impl Iterator<Item = &'a Value>) -> &'a Value {
    let one = values.next().expect("missing original");
    assert!(values.next().is_none(), "ambiguous original");
    one
}

pub(super) fn assert_private_ancestry(
    f: &Fixture,
    record: &str,
    primary: &str,
    partner: &str,
) -> Value {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut q = db
        .prepare(
            "SELECT body, digest FROM durable_journal_facts
         WHERE subject_kind IN (39,40) ORDER BY seq",
        )
        .unwrap();
    let rows = q
        .query_map([], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Vec<u8>>(1)?))
        })
        .unwrap();
    let events: Vec<Value> = rows
        .map(|r| {
            let (body, stored) = r.unwrap();
            assert_eq!(stored, Sha256::digest(&body).to_vec());
            serde_json::from_slice(&body).unwrap()
        })
        .collect();
    let root = only(
        events
            .iter()
            .map(|e| &e["data"])
            .filter(|d| d["progress"]["record"] == record && d["change"]["admit"].is_object()),
    );
    let progress = &root["progress"];
    let admission = &root["change"]["admit"];
    assert_eq!(progress["command"], "session.consult");
    assert_eq!(progress["session"], "native-session");
    assert_eq!(progress["original_digest"], digest(&admission["intent"]));
    assert_eq!(admission["runtime"], f.server.store.runtime_epoch());
    assert_eq!(admission["connection"], primary);
    let link = only(
        events
            .iter()
            .map(|e| &e["step"])
            .filter(|s| s["origin"]["id"] == record && s["link"]["candidate"].is_object()),
    );
    let origin = &link["origin"];
    for key in ["tenant", "actor", "room"] {
        assert_eq!(origin[key], root[key]);
    }
    assert_eq!(origin["hash"], progress["original_digest"]);
    assert_eq!(origin["session"], progress["session"]);
    assert_eq!(origin["restore"], false);
    assert_eq!(link["runtime"], admission["runtime"]);
    let leg = &link["link"]["candidate"];
    assert_eq!(leg["primary"], primary);
    assert_eq!(leg["connection"], partner);
    let offer = parse(&leg["offer"]);
    assert_eq!(offer["connection_id"], partner);
    assert_eq!(offer["session_id"], progress["session"]);
    assert_eq!(offer["conversation_id"], progress["conversation"]);
    assert_eq!(
        offer["offer"]["private_consultation"]["operation_record_id"],
        record
    );
    let execution: Vec<_> = events
        .iter()
        .map(|e| &e["data"])
        .filter(|d| d["origin"]["id"] == record)
        .collect();
    assert_eq!(execution.len(), 4);
    for (i, data) in execution.iter().enumerate() {
        assert_eq!(data["origin"], *origin);
        assert_eq!(data["version"], i + 1);
        assert_eq!(
            data["progress"]["original_digest"],
            progress["original_digest"]
        );
        assert_eq!(data["progress"]["epoch"], progress["epoch"]);
        assert_eq!(data["progress"]["record"], record);
    }
    let prepared = &execution[0]["change"]["prepare"];
    assert_eq!(prepared["runtime"], link["runtime"]);
    assert_eq!(prepared["credential"], leg["credential"]);
    let plan = &prepared["plan"];
    assert_eq!(plan["digest"], digest(&plan["plan"]));
    assert_eq!(parse(&plan["plan"])["operation_id"], record);
    assert_eq!(execution[1]["change"], "begin");
    assert!(parse(&execution[2]["change"]["applied"]).is_object());
    assert_eq!(execution[3]["change"], "decoded");
    let selection = parse(&plan["selection"]);
    let ports = selection["private"].as_array().unwrap();
    let audience = parse(&leg["audience"]);
    let members = audience.as_array().unwrap();
    assert_eq!(ports.len(), 2);
    assert_eq!(members.len(), 2);
    for (id, participant, epoch) in [
        (primary, &progress["participant"], &progress["epoch"]),
        (partner, &leg["participant"], &leg["epoch"]),
    ] {
        let port = only(ports.iter().filter(|p| p["connection_id"] == id));
        assert_eq!(port["participant_id"], *participant);
        assert_eq!(port["membership_epoch"], *epoch);
        assert_eq!(port["generation"], 1);
        let member = only(members.iter().filter(|m| m[1] == *participant));
        assert_eq!(member[2], *epoch);
        assert_eq!(
            admission["members"][participant.as_str().unwrap()],
            json!([member[0], epoch])
        );
    }
    // A mounted return binds its original in the control admission. Earlier
    // standalone returns carried the same binding in their execution record.
    let restored = events.iter().map(|e| &e["data"]).any(|d| {
        let returning = if d["change"]["admit"]["returning"]["target"]["source"] == record {
            assert_eq!(d["progress"]["command"], "session.consult.return");
            &d["progress"]["record"]
        } else if d["change"]["return"]["target"]["source"] == record {
            &d["origin"]["id"]
        } else {
            return false;
        };
        assert!(returning.is_string());
        events.iter().any(|r| {
            r["data"]["origin"]["id"] == *returning && r["data"]["change"]["applied"].is_string()
        })
    });
    assert!(!restored, "the private grant was already restored");
    plan.clone()
}

// One original move, one irreversible Core attempt, and only after release
// its single owner-addressed terminal settlement. Preparation has no Ready.
pub(super) fn movement(
    f: &Fixture,
    command: &TransitionCommand,
    parent: &str,
    done: bool,
) -> Value {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut q = db
        .prepare(
            "SELECT a.digest,a.body,i.seq,s.seq,s.body,
                (SELECT count(*) FROM durable_journal_deliveries d WHERE d.seq=s.seq
                 AND d.recipient_k=a.actor_k AND d.membership_epoch>0 AND d.projection=1),
                i.body,
                (SELECT count(*) FROM durable_journal_deliveries d
                  JOIN durable_journal_facts x ON x.seq=d.seq WHERE x.original_seq=a.seq)
         FROM durable_journal_facts a
         JOIN durable_journal_facts i ON i.original_seq=a.seq AND i.kind=4 AND i.seq=i.attempt_seq
          AND i.tenant_k=a.tenant_k AND i.actor_k=a.actor_k AND i.subject_k=a.subject_k
         LEFT JOIN durable_journal_facts s ON s.original_seq=a.seq AND s.terminal=1
          AND s.kind=5 AND s.attempt_seq=i.seq AND s.seq>i.seq
          AND s.actor_k=a.actor_k AND s.tenant_k=a.tenant_k AND s.subject_k=a.subject_k
         WHERE a.mutation_id=?1 AND a.seq=a.original_seq AND a.subject_kind=12 AND a.kind=2
           AND NOT EXISTS(SELECT 1 FROM durable_journal_facts x WHERE x.original_seq=a.seq
             AND (x.subject_kind<>12 OR x.subject_k<>a.subject_k
                  OR (x.kind=4 AND x.seq<>i.seq)
                  OR (x.terminal=1 AND x.seq IS NOT s.seq)))",
        )
        .unwrap();
    let mut rows = q.query([&command.operation_id]).unwrap();
    let r = rows
        .next()
        .unwrap()
        .expect("the exact movement must be issued");
    let input = serde_json::to_value(command).unwrap().to_string();
    assert_eq!(
        r.get::<_, Vec<u8>>(0).unwrap(),
        Sha256::digest(input.as_bytes()).to_vec()
    );
    let body: Value = serde_json::from_slice(&r.get::<_, Vec<u8>>(1).unwrap()).unwrap();
    let grant = &body["change"]["Admit"]["authority"];
    assert_eq!(grant["private_consultation"], parent);
    assert_eq!(
        grant["source_connection_id"],
        command.connection_id.as_deref().unwrap()
    );
    let TransitionIntent::Replace {
        retained_connid, ..
    } = &command.intent
    else {
        unreachable!()
    };
    assert_eq!(grant["retained_connection_id"], *retained_connid);
    assert_eq!(r.get::<_, Option<i64>>(3).unwrap().is_some(), done);
    assert_eq!(r.get::<_, i64>(5).unwrap(), i64::from(done));
    // Movement effect IDs are internal to the ledger. Exactly one Issue,
    // exactly its terminal attempt, and no second attempt or compensation.
    let issued: Value = serde_json::from_slice(&r.get::<_, Vec<u8>>(6).unwrap()).unwrap();
    assert!(issued["change"]["Issue"]["effect"]
        .as_i64()
        .is_some_and(|v| v > 0));
    assert_eq!(r.get::<_, i64>(7).unwrap(), i64::from(done));
    let result = if done {
        let terminal: Value = serde_json::from_slice(&r.get::<_, Vec<u8>>(4).unwrap()).unwrap();
        let finish = &terminal["change"]["Finish"];
        let projection = &finish["projection"];
        assert_eq!(projection["kind"], "operation_updated");
        assert_eq!(projection["conversation_id"], command.conversation_id);
        assert_eq!(projection["epoch"], grant["actor_epoch"]);
        let data = parse(&projection["data_json"]);
        assert_eq!(data["command_type"], "connection.replace");
        assert_eq!(data["operation_id"], command.operation_id);
        assert_eq!(data["state"], "completed");
        assert_eq!(data["connection_id"], grant["source_connection_id"]);
        assert_eq!(finish["state"], "Succeeded");
        assert!(finish["code"].is_null());
        let bytes: Vec<u8> =
            serde_json::from_value(terminal["change"]["Finish"]["payload"].clone()).unwrap();
        let receipt: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            receipt["private_successor"]["consultation_record_id"],
            parent
        );
        assert_eq!(
            receipt["native_activation"]["audience"],
            json!({"scope":"private-consultation","original_operation":parent})
        );
        assert_eq!(receipt["generation"], 2);
        let proof = &receipt["native_activation"];
        assert_eq!(proof["operation_record_id"], data["record_id"]);
        assert_eq!(proof["operation_id"], command.operation_id);
        assert_eq!(proof["source_connection_id"], grant["source_connection_id"]);
        assert_eq!(proof["target_connection_id"], receipt["connection_id"]);
        assert_eq!(proof["target_generation"], receipt["generation"]);
        assert_eq!(receipt["retained_connection_ids"], json!([retained_connid]));
        receipt
    } else {
        Value::Null
    };
    assert!(
        rows.next().unwrap().is_none(),
        "more than one original or cut"
    );
    result
}

pub(super) struct Wake {
    owner: String,
    operation: String,
    prepare: bool,
    record: std::sync::OnceLock<String>,
    changed: tokio::sync::Notify,
}

impl connect_store::StoreChangeSignal for Wake {
    fn changed(&self, notification: &connect_store::StoreChange) {
        let connect_store::StoreChange::Operation(row) = notification else {
            return;
        };
        if row.owner_id == self.owner
            && row.operation_id == self.operation
            && ((self.prepare && row.progress && row.state == "preparing")
                || matches!(
                    row.state.as_str(),
                    "completed" | "cancelled" | "unknown" | "failed"
                ))
        {
            let _ = self.record.set(row.record_id.clone());
            self.changed.notify_one();
        }
    }
}

impl Wake {
    pub(super) fn arm(f: &Fixture, operation: &str, prepare: bool) -> std::sync::Arc<Self> {
        let wake = std::sync::Arc::new(Self {
            owner: f.client.identity_id.clone(),
            operation: operation.into(),
            prepare,
            record: Default::default(),
            changed: Default::default(),
        });
        let observe: std::sync::Arc<dyn connect_store::StoreChangeSignal> = wake.clone();
        f.server.store.register_store_changes(&observe).unwrap();
        wake
    }

    pub(super) async fn before(&self, until: tokio::time::Instant, expected: &str) {
        let _ = tokio::time::timeout_at(until, self.changed.notified()).await;
        if let Some(id) = self.record.get() {
            assert_eq!(id, expected);
        }
    }
}
