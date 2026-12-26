//! Read ordinary signed connection.offer evidence independently from the
//! mounted runtime. The attempt and the owner result have separate links.
//! Public lifetime events are about a generation, never a live Core owner.
use super::*;
use std::io::Read;

const DEVICE: i64 = 13;
type Address = (i64, i64, i64);

// The supervisor owns this isolated temporary installation. Check the
// installation fingerprint in the same read transaction as the sealed facts.
fn verifier(tx: &Connection) -> Hmac<Sha256> {
    let mut path = Path::new(tx.path().unwrap()).as_os_str().to_owned();
    path.push(".durable-installation");
    let info = std::fs::symlink_metadata(&path).unwrap();
    assert!(info.is_file() && info.len() == 48);
    let file = std::fs::File::open(&path).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let open = file.metadata().unwrap();
        assert_eq!((open.dev(), open.ino()), (info.dev(), info.ino()));
        assert_eq!(open.mode() & 0o077, 0);
    }
    let mut bytes = Vec::with_capacity(48);
    file.take(49).read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes.len(), 48);
    let fingerprint: Vec<u8> = tx
        .query_row(
            "SELECT installation_fingerprint FROM durable_schema WHERE version=5",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let actual: [u8; 32] = Sha256::digest(&bytes).into();
    assert!(actual.as_slice() == fingerprint.as_slice());
    let mut key = Hmac::<Sha256>::new_from_slice(&bytes[16..]).unwrap();
    key.update(b"connect:movement:fact:v1\0");
    key.update(&bytes[..16]);
    key
}

struct Fact {
    seq: i64,
    address: Address,
    op: i64,
    original: i64,
    mutation: Option<String>,
    revision: i64,
    phase: i64,
    attempt: Option<i64>,
    change: Value,
    deliveries: Vec<Address>,
}

impl Fact {
    fn verified(tx: &Connection, key: &Hmac<Sha256>, row: &rusqlite::Row<'_>) -> Self {
        let seq: i64 = row.get(0).unwrap();
        let tenant: i64 = row.get(1).unwrap();
        let actor: i64 = row.get(2).unwrap();
        let room: i64 = row.get(3).unwrap();
        let session: i64 = row.get(4).unwrap();
        let op: i64 = row.get(5).unwrap();
        let revision: i64 = row.get(6).unwrap();
        let at: i64 = row.get(7).unwrap();
        let phase: i64 = row.get(8).unwrap();
        let original: i64 = row.get(9).unwrap();
        let attempt: Option<i64> = row.get(10).unwrap();
        let mutation: Option<String> = row.get(11).unwrap();
        let digest: Option<Vec<u8>> = row.get(12).unwrap();
        let terminal: bool = row.get(13).unwrap();
        let bytes: Vec<u8> = row.get(14).unwrap();
        assert_eq!(row.get::<_, i64>(15).unwrap(), 1);
        assert_eq!(session, address(tenant, room, SID));
        let deliveries: Vec<Address> = tx
            .prepare(
                "SELECT recipient_k,membership_epoch,projection
            FROM durable_journal_deliveries WHERE seq=?1 ORDER BY recipient_k",
            )
            .unwrap()
            .query_map([seq], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        // The producer serializes structs in field order. Preserve that
        // byte order even when serde_json::Value would reorder object keys.
        let tag = match (
            phase,
            attempt,
            terminal,
            mutation.as_deref(),
            digest.as_deref(),
        ) {
            (2, None, false, Some(name), Some(hash)) if original == seq && hash.len() == 32 => {
                format!(
                    r#"{{"Admission":{{"mutation_id":{},"digest":{}}}}}"#,
                    json!(name),
                    json!(hash)
                )
            }
            (4, Some(key), false, None, None) if key == seq && seq > original => {
                format!(r#"{{"Attempt":{{"original_seq":{original}}}}}"#)
            }
            (5, Some(key), false, None, None) if original < key && key < seq => format!(
                r#"{{"Settlement":{{"original_seq":{original},"attempt_seq":{key},"terminal":false}}}}"#
            ),
            (7, None, false, None, None) if seq > original => {
                format!(r#"{{"Observation":{{"original_seq":{original}}}}}"#)
            }
            (3, None, true, None, None) if seq > original => {
                format!(r#"{{"Final":{{"original_seq":{original}}}}}"#)
            }
            _ => panic!("unexpected registration phase at {seq}"),
        };
        let recipients = deliveries
            .iter()
            .map(|(id, epoch, projection)| {
                format!(
                    r#"{{"recipient_k":{id},"membership_epoch":{epoch},"projection":{projection}}}"#
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        let header=format!("[{seq},{tenant},{actor},{room},{session},{DEVICE},{op},{revision},{at},{tag},[{recipients}]]");
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        let proof: [u8; 32] = serde_json::from_value(value["proof"].clone()).unwrap();
        let suffix = format!(",\"proof\":{}}}", value["proof"]);
        let change = bytes
            .strip_prefix(b"{\"change\":")
            .and_then(|b| b.strip_suffix(suffix.as_bytes()))
            .expect("missing sealed device change");
        let mut mac = key.clone();
        mac.update(&(header.len() as u64).to_be_bytes());
        mac.update(header.as_bytes());
        mac.update(change);
        mac.verify_slice(&proof).expect("device journal proof");
        Self {
            seq,
            address: (tenant, actor, room),
            op,
            original,
            mutation,
            revision,
            phase,
            attempt,
            change: serde_json::from_slice(change).unwrap(),
            deliveries,
        }
    }

    fn owner_event(&self, event: &Value, seed: &Value, operation: &str, state: &str) -> String {
        let owner = self.address.1;
        let projection = &event["event"];
        assert_eq!(event["owner"], owner);
        assert_eq!(
            self.deliveries,
            [(owner, seed["epoch"].as_i64().unwrap(), 1)]
        );
        assert_eq!(projection["recipient"], seed["issuer"]);
        assert_eq!(projection["participant"], seed["participant"]);
        assert_eq!(projection["epoch"], seed["epoch"]);
        assert_eq!(projection["revision"], self.revision);
        assert_eq!(
            projection["kind"],
            if state == "accepted" {
                "operation_accepted"
            } else {
                "operation_updated"
            }
        );
        let data: Value = serde_json::from_str(projection["data_json"].as_str().unwrap()).unwrap();
        assert_eq!(data["operation_id"], operation);
        assert_eq!(data["connection_id"], seed["connection"]);
        assert_eq!(data["session_id"], SID);
        assert_eq!(data["command_type"], "connection.offer");
        assert_eq!(data["state"], state);
        data["record_id"].as_str().unwrap().into()
    }
}

pub(super) fn read(tx: &Connection, connection: &str, fresh: bool) -> Option<Offer> {
    // Subject keys come from the admission. Keep every phase for those
    // keys so duplicate admissions or a foreign original cannot disappear.
    let mut statement=tx.prepare("SELECT seq,tenant_k,actor_k,conversation_k,session_k,subject_k,
          revision,occurred_ms,kind,original_seq,attempt_seq,mutation_id,digest,terminal,body,format_version
        FROM durable_journal_facts WHERE subject_kind=13 AND subject_k IN (
          SELECT subject_k FROM durable_journal_facts WHERE subject_kind=13 AND kind=2
            AND json_extract(CAST(body AS TEXT),'$.change.Device.Accept.seed.command')='ConnectionOffer'
            AND json_extract(CAST(body AS TEXT),'$.change.Device.Accept.seed.connection')=?1
        ) ORDER BY seq").unwrap();
    let mut rows = statement.query([connection]).unwrap();
    let first = rows.next().unwrap()?;
    let key = verifier(tx);
    let issued = Fact::verified(tx, &key, first);
    let mut facts = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        let fact = Fact::verified(tx, &key, row);
        assert_eq!(
            (fact.original, fact.address, fact.op),
            (issued.seq, issued.address, issued.op)
        );
        facts.push(fact);
    }
    let [attempt, finish, ready, later @ ..] = facts.as_slice() else {
        panic!("missing device offer phase")
    };
    assert_eq!(
        [issued.phase, attempt.phase, finish.phase, ready.phase],
        [2, 4, 5, 7]
    );
    assert_eq!(
        [
            issued.revision,
            attempt.revision,
            finish.revision,
            ready.revision
        ],
        [1, 2, 3, 3]
    );
    let operation = issued.mutation.as_deref().unwrap();
    let accept = &issued.change["Device"]["Accept"];
    let seed = &accept["seed"];
    assert_eq!(seed["session"], SID);
    assert_eq!(seed["connection"], connection);
    assert_eq!(seed["command"], "ConnectionOffer");
    assert!(accept["epoch"].as_u64().unwrap() > 0);
    let record = issued.owner_event(accept, seed, operation, "accepted");
    assert!(attempt.change["Issue"]["effect"].as_i64().unwrap() > 0);
    assert!(attempt.deliveries.is_empty());
    assert_eq!(finish.attempt, Some(attempt.seq));
    let done = &finish.change["Device"]["Result"];
    assert_eq!(done["state"], "Succeeded");
    assert_eq!(done["generation"], 1);
    assert_eq!(
        finish.owner_event(done, seed, operation, "completed"),
        record
    );
    let payload: Vec<u8> = serde_json::from_value(done["payload"].clone()).unwrap();
    let readiness: Value = serde_json::from_slice(&payload).unwrap();
    assert!(readiness["stream_revision"].as_u64().unwrap() > 0);
    assert_eq!(readiness["streams"], json!([format!("{connection}-voice")]));
    let public = &ready.change["Device"]["Public"];
    assert_eq!(public["generation"], done["generation"]);
    assert_eq!(public["revision"], 1);
    let events = public["events"].as_array().unwrap();
    let mut projected = Vec::with_capacity(events.len());
    let mut own = 0;
    for item in events {
        let projection = &item[1];
        let recipient = item[0].as_i64().unwrap();
        projected.push((recipient, projection["epoch"].as_i64().unwrap(), 2));
        assert_eq!(projection["kind"], "connection_ready");
        let data: Value = serde_json::from_str(projection["data_json"].as_str().unwrap()).unwrap();
        assert_eq!(data["identity_id"], seed["issuer"]);
        let observed = &data["connection"];
        assert_eq!(observed["endpoint_id"], seed["target"][0]);
        assert_eq!(observed["device_id"], seed["target"][1]);
        assert_eq!(observed["participant_id"], seed["participant"]);
        assert_eq!(observed["membership_epoch"], seed["epoch"]);
        assert_eq!(observed["connection_id"], connection);
        assert_eq!(observed["state"], "ready");
        assert_eq!(observed["generation"], 1);
        assert_eq!(observed["stream_revision"], readiness["stream_revision"]);
        assert!(data.get("record_id").is_none());
        if recipient == issued.address.1 {
            assert_eq!(data["operation_id"], operation);
            own += 1;
        } else {
            assert!(data.get("operation_id").is_none());
        }
    }
    projected.sort_unstable();
    assert_eq!(projected, ready.deliveries);
    assert_eq!(own, 1);
    if fresh {
        assert!(later.is_empty(), "fresh offer already retired");
    } else if !later.is_empty() {
        let [end] = later else {
            panic!("duplicate retirement")
        };
        assert_eq!(end.phase, 3);
        assert_eq!(end.change["Device"]["Public"]["generation"], 2);
        assert_eq!(end.change["Device"]["Public"]["revision"], 2);
    }
    let mut admission = seed.clone();
    admission["operation"] = json!(operation);
    admission["generation"] = done["generation"].clone();
    admission["device"] = seed["target"][1].clone();
    admission["endpoint"] = seed["target"][0].clone();
    Some(Offer {
        record,
        owner: issued.address,
        admission,
        physical: None,
    })
}
