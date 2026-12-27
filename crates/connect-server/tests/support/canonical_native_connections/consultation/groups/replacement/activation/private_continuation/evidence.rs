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
            "SELECT body, digest, (SELECT count(*) FROM durable_journal_deliveries d
           WHERE d.seq=f.seq) FROM durable_journal_facts f
         WHERE subject_kind IN (39,40) ORDER BY seq",
        )
        .unwrap();
    let rows = q
        .query_map([], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })
        .unwrap();
    let events: Vec<Value> = rows
        .map(|r| {
            let (body, stored, deliveries) = r.unwrap();
            assert_eq!(stored, Sha256::digest(&body).to_vec());
            let mut event: Value = serde_json::from_slice(&body).unwrap();
            // Not part of the saved fact: to how many operation lists it went.
            event["data"]["deliveries"] = deliveries.into();
            event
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
        if i == 3 {
            // The consultation was complete at its switch. Its first sound
            // changes neither its state nor its revision: that fact has no
            // progress, goes to nobody's operation list, and is bound to the
            // original by its origin alone.
            assert!(data["progress"].is_null(), "{data}");
            assert_eq!(data["deliveries"], 0);
            continue;
        }
        assert_eq!(data["deliveries"], 1);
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

// A private setup and an irreversible cut both use kind 4. Read the whole
// original, including any crossed subject or attempt, in one snapshot. An
// inner join on matching pairs would silently discard an orphan.
struct Phase {
    seq: i64,
    kind: i64,
    attempt: Option<i64>,
    terminal: i64,
    revision: u64,
    change: Value,
    deliveries: i64,
    owner_epoch: Option<u64>,
}

impl Phase {
    fn attempt(&self, revision: u64) {
        assert_eq!((self.kind, self.attempt), (4, Some(self.seq)));
        assert_eq!((self.terminal, self.deliveries), (0, 0));
        assert_eq!(self.revision, revision);
    }

    fn settlement(&self, attempt: &Self, terminal: bool) {
        assert!(self.seq > attempt.seq);
        assert_eq!((self.kind, self.attempt), (5, Some(attempt.seq)));
        assert_eq!(self.terminal, i64::from(terminal));
        assert_eq!(self.deliveries, self.terminal);
        assert_eq!(self.revision, attempt.revision + u64::from(terminal));
    }
}

fn phases(f: &Fixture, command: &TransitionCommand) -> Vec<Phase> {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut q = db
        .prepare(
            "SELECT x.seq,x.kind,x.attempt_seq,x.terminal,x.revision,x.body,
                (SELECT count(*) FROM durable_journal_deliveries d WHERE d.seq=x.seq),
                (SELECT membership_epoch FROM durable_journal_deliveries d WHERE d.seq=x.seq
                 AND d.recipient_k=a.actor_k AND d.projection=1 AND d.membership_epoch>0),
                a.digest,
                x.format_version=1 AND x.original_seq=a.seq
                  AND (x.tenant_k,x.actor_k,x.conversation_k,x.session_k,x.subject_kind,x.subject_k)
                   IS (a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_kind,a.subject_k)
                  AND (x.seq=a.seq OR (x.mutation_id IS NULL AND x.digest IS NULL))
             FROM durable_journal_facts a
             JOIN durable_journal_facts x ON x.original_seq=a.seq
               OR (x.tenant_k,x.subject_kind,x.subject_k)=(a.tenant_k,a.subject_kind,a.subject_k)
               OR x.attempt_seq IN (SELECT seq FROM durable_journal_facts WHERE original_seq=a.seq)
             WHERE a.mutation_id=?1 AND a.seq=a.original_seq AND a.subject_kind=12 AND a.kind=2
             ORDER BY x.seq",
        )
        .unwrap();
    let input = serde_json::to_value(command).unwrap().to_string();
    let digest = Sha256::digest(input.as_bytes()).to_vec();
    let mut rows = q.query([&command.operation_id]).unwrap();
    let mut phases = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        assert!(row.get::<_, bool>(9).unwrap(), "crossed movement fact");
        assert_eq!(row.get::<_, Vec<u8>>(8).unwrap(), digest);
        let body: Value = serde_json::from_slice(&row.get::<_, Vec<u8>>(5).unwrap()).unwrap();
        phases.push(Phase {
            seq: row.get(0).unwrap(),
            kind: row.get(1).unwrap(),
            attempt: row.get(2).unwrap(),
            terminal: row.get(3).unwrap(),
            revision: row.get(4).unwrap(),
            change: body["change"].clone(),
            deliveries: row.get(6).unwrap(),
            owner_epoch: row.get(7).unwrap(),
        });
    }
    phases
}

// Require Prepare, Allocate and Start to have confirmed the same private
// attachment before one irreversible Issue. No Ready fact, retry or
// compensation may hide among the setup attempts.
pub(super) fn movement(
    f: &Fixture,
    command: &TransitionCommand,
    parent: &str,
    record: &str,
    done: bool,
) -> Value {
    let phases = phases(f, command);
    assert_eq!(phases.len(), 8 + usize::from(done), "movement fact count");
    let admission = &phases[0];
    assert_eq!((admission.kind, admission.attempt), (2, None));
    assert_eq!((admission.terminal, admission.deliveries), (0, 0));
    assert_eq!(admission.revision, 1);
    let admit = &admission.change["Admit"];
    assert_eq!(admit["conversation"], command.conversation_id);
    assert_eq!(admit["session"], command.session_id);
    assert_eq!(admit["expected_revision"], command.expected_revision);
    let grant = &admit["authority"];
    assert_eq!(grant["private_consultation"], parent);
    assert_eq!(
        grant["source_connection_id"],
        command.connection_id.as_deref().unwrap()
    );
    let TransitionIntent::Replace {
        retained_connid,
        endpoint_id: Some(endpoint),
        candidate_connid: None,
        ..
    } = &command.intent
    else {
        unreachable!()
    };
    assert_eq!(grant["retained_connection_id"], *retained_connid);

    let first = &phases[1].change["Setup"];
    assert_eq!(first["endpoint"], *endpoint);
    assert!(first["target"].as_str().is_some_and(|v| !v.is_empty()));
    assert!(first["device"].as_str().is_some_and(|v| !v.is_empty()));
    assert!(first["generation"].as_u64().is_some_and(|g| g > 0));
    let binding = &phases[3].change["Setup"]["binding"];
    assert!(binding.is_u64());
    for (step, pair) in ["Prepare", "Allocate", "Start"]
        .into_iter()
        .zip(phases[1..7].chunks_exact(2))
    {
        pair[0].attempt(admission.revision);
        pair[1].settlement(&pair[0], false);
        assert_eq!(pair[1].change, "Prepared");
        let setup = &pair[0].change["Setup"];
        assert_eq!(setup["step"], step);
        for field in ["target", "generation", "device", "endpoint"] {
            assert_eq!(setup[field], first[field]);
        }
        let request: [u8; 32] = serde_json::from_value(setup["request"].clone()).unwrap();
        assert_ne!(request, [0; 32]);
        if step == "Prepare" {
            assert_eq!(setup.get("binding"), Some(&Value::Null));
            // This endpoint replacement has no provisional connection.
            // Its runtime candidate and setup target are the same ID.
            let descriptor = json!([
                "connect/native-setup/v2",
                step,
                record,
                admission.revision,
                command.operation_id,
                first["target"],
                first["target"],
                first["generation"],
                first["endpoint"],
                first["device"],
                null
            ]);
            assert_eq!(
                request.to_vec(),
                Sha256::digest(serde_json::to_vec(&descriptor).unwrap()).to_vec()
            );
        } else {
            assert_eq!(setup["binding"], *binding);
        }
    }

    let issue = &phases[7];
    issue.attempt(admission.revision + 1);
    assert!(issue.change["Issue"]["effect"]
        .as_i64()
        .is_some_and(|v| v > 0));
    if !done {
        return Value::Null;
    }
    let terminal = &phases[8];
    terminal.settlement(issue, true);
    assert_eq!(
        terminal.owner_epoch.unwrap(),
        grant["actor_epoch"].as_u64().unwrap()
    );
    let finish = &terminal.change["Finish"];
    let projection = &finish["projection"];
    assert_eq!(projection["kind"], "operation_updated");
    assert_eq!(projection["conversation_id"], command.conversation_id);
    assert_eq!(projection["epoch"], grant["actor_epoch"]);
    let data = parse(&projection["data_json"]);
    assert_eq!(data["command_type"], "connection.replace");
    assert_eq!(data["operation_id"], command.operation_id);
    assert_eq!(data["record_id"], record);
    assert_eq!(data["session_id"], command.session_id);
    assert_eq!(data["state"], "completed");
    assert_eq!(data["connection_id"], grant["source_connection_id"]);
    assert_eq!(finish["state"], "Succeeded");
    assert!(finish["code"].is_null());
    let bytes: Vec<u8> = serde_json::from_value(finish["payload"].clone()).unwrap();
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
    assert_eq!(receipt["endpoint_id"], first["endpoint"]);
    assert_eq!(receipt["device_id"], first["device"]);
    assert_eq!(
        receipt["private_successor"]["target"]["runtime_connection_id"],
        first["target"]
    );
    let proof = &receipt["native_activation"];
    assert_eq!(proof["operation_record_id"], data["record_id"]);
    assert_eq!(proof["operation_id"], command.operation_id);
    assert_eq!(proof["source_connection_id"], grant["source_connection_id"]);
    assert_eq!(proof["target_connection_id"], receipt["connection_id"]);
    assert_eq!(proof["target_generation"], receipt["generation"]);
    assert_eq!(receipt["retained_connection_ids"], json!([retained_connid]));
    receipt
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
