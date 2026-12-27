//! Read the isolated qualification installation directly. Each scan sees
//! one committed snapshot, without mounting the server or using its views.
use super::*;
use hmac::{Hmac, Mac};
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};

#[path = "journal/device.rs"]
mod device;

pub(super) const SESSION: i64 = 7;
pub(super) const PROGRESS: i64 = 17;
pub(super) const ATTEMPT: i64 = 34;
pub(super) const CONTROL: i64 = 40;
pub(super) const COMMAND: i64 = 41;

pub(super) struct Entry {
    pub seq: i64,
    pub kind: i64,
    pub revision: u64,
    pub name: String,
    pub body: Value,
    pub seal: Value,
    pub scope: (i64, i64, i64),
}

pub(super) struct Journal(pub Vec<Entry>);

fn address(tenant: i64, parent: i64, public: &str) -> i64 {
    let digest = Sha256::new()
        .chain_update(b"connect/session-address/v1")
        .chain_update(tenant.to_be_bytes())
        .chain_update(parent.to_be_bytes())
        .chain_update(public.as_bytes())
        .finalize();
    (i64::from_be_bytes(digest[..8].try_into().unwrap()) & i64::MAX).max(1)
}

// The serializer preserves struct field order. Verify the original bytes
// between the envelope fields, without re-encoding objects into sorted maps.
fn authenticate(key: &Hmac<Sha256>, domain: &str, bytes: &[u8], seal: &Value) {
    let tag: [u8; 32] = serde_json::from_value(seal.clone()).unwrap();
    let suffix = format!(",\"seal\":{seal}}}");
    let data = bytes
        .strip_prefix(b"{\"data\":")
        .and_then(|v| v.strip_suffix(suffix.as_bytes()))
        .expect("missing signed envelope");
    let mut mac = key.clone();
    mac.update(format!("[\"{domain}\",").as_bytes());
    mac.update(data);
    mac.update(b"]");
    mac.verify_slice(&tag).expect("invalid native journal seal");
}

impl Journal {
    pub fn read(database: &Path) -> Self {
        let c = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let tx = c.unchecked_transaction().unwrap();
        Self::scan(&tx)
    }

    fn scan(tx: &rusqlite::Transaction<'_>) -> Self {
        assert!(tx.is_readonly(rusqlite::DatabaseName::Main).unwrap());
        let version: u32 = tx
            .query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap();
        assert_eq!(version, connect_store::SCHEMA_VERSION);
        let key = tx
            .query_row(
                "SELECT cursor_key FROM installation WHERE singleton=1",
                [],
                |r| {
                    let key: String = r.get(0)?;
                    Ok(Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap())
                },
            )
            .unwrap();
        let mut stmt = tx
            .prepare(
                "SELECT seq,subject_kind,tenant_k,actor_k,conversation_k,session_k,subject_k,
                    revision,mutation_id,digest,body,occurred_ms,
                    kind=1 AND terminal=1 AND original_seq=seq AND attempt_seq IS NULL,
                    (SELECT d.membership_epoch FROM durable_journal_deliveries d
                     WHERE d.seq=f.seq AND d.recipient_k=f.actor_k AND d.projection=1)
               FROM durable_journal_facts f
              WHERE subject_kind IN (7,17,34,40,41) ORDER BY seq",
            )
            .unwrap();
        let mut rows = stmt.query([]).unwrap();
        let mut entries = Vec::new();
        while let Some(row) = rows.next().unwrap() {
            let seq: i64 = row.get(0).unwrap();
            let kind: i64 = row.get(1).unwrap();
            let tenant: i64 = row.get(2).unwrap();
            let actor: i64 = row.get(3).unwrap();
            let room: i64 = row.get(4).unwrap();
            let session: Option<i64> = row.get(5).unwrap();
            let subject: i64 = row.get(6).unwrap();
            let revision: u64 = row.get(7).unwrap();
            let name: String = row.get(8).unwrap();
            let digest: Vec<u8> = row.get(9).unwrap();
            let bytes: Vec<u8> = row.get(10).unwrap();
            assert!(
                row.get::<_, bool>(12).unwrap(),
                "unexpected journal phase at {seq}"
            );
            let mut body: Value = serde_json::from_slice(&bytes).unwrap();
            let mut seal = Value::Null;
            if kind == SESSION && body.get("request").is_some() {
                // Session membership signs a canonical command and its issuer
                // appearance, rather than hashing the surrounding receipt.
                let issuer = &body["issuer"];
                assert_eq!(issuer["principal"], actor);
                assert_eq!(body["request"]["operation_id"], name);
                assert_eq!(body["revision"], revision);
                assert!(body["task_intent"].is_null() && body["consultation_parent"].is_null());
                let input = json!([
                    body["request"],
                    body["original_request"],
                    body["gateway_digest"],
                    body["tenant"],
                    actor,
                    issuer["epoch"],
                    issuer["participant"],
                    tenant,
                    room,
                    session
                ]);
                assert_eq!(
                    digest,
                    Sha256::digest(serde_jcs::to_vec(&input).unwrap()).to_vec()
                );
            } else {
                assert_eq!(digest, Sha256::digest(&bytes).to_vec(), "digest at {seq}");
            }
            if matches!(kind, SESSION | PROGRESS) {
                assert_eq!(session, Some(address(tenant, room, SID)));
                assert_eq!(session, Some(subject));
            } else {
                let domain = match kind {
                    CONTROL => "connect-native-control/v1",
                    ATTEMPT => "connect-native-attempt/v1",
                    COMMAND => "native_command/v1",
                    _ => unreachable!(),
                };
                seal = body["seal"].take();
                authenticate(&key, domain, &bytes, &seal);
                body = body["data"].take();
                assert_eq!(body["tenant"], tenant);
                assert_eq!(body["actor"], actor);
                assert_eq!(body["room"], room);
                assert_eq!(
                    body["at"].as_i64().unwrap() * 1000,
                    row.get::<_, i64>(11).unwrap()
                );
                assert_eq!(session, None);
                let progress = if kind == COMMAND {
                    &body
                } else {
                    &body["progress"]
                };
                assert_eq!(
                    progress[if kind == COMMAND {
                        "ordinal"
                    } else {
                        "revision"
                    }],
                    revision
                );
                let id = progress["record"].as_str().unwrap();
                assert_eq!(subject, address(tenant, actor, id));
                assert_eq!(progress["epoch"], row.get::<_, u64>(13).unwrap());
            }
            entries.push(Entry {
                seq,
                kind,
                revision,
                name,
                body,
                seal,
                scope: (tenant, actor, room),
            });
        }
        Self(entries)
    }

    pub fn successor(&self, original: &str) -> Vec<&Entry> {
        let entries: Vec<_> = self
            .0
            .iter()
            .filter(|f| {
                matches!(f.kind, CONTROL | ATTEMPT) && f.body["progress"]["record"] == original
            })
            .collect();
        let root = entries.first().expect("missing successor admission");
        assert_eq!(root.kind, CONTROL);
        let initial = &root.body["progress"];
        assert_eq!(initial["state"], "accepted");
        assert_eq!(initial["command"], "session.handoff");
        assert_eq!(initial["operation"], setup::SUCCESSOR.handoff);
        assert_eq!(initial["session"], SID);
        let admission = &root.body["change"]["admit"];
        let intent = admission["intent"].as_str().unwrap();
        assert_eq!(
            initial["original_digest"],
            hex::encode(Sha256::digest(intent.as_bytes()))
        );
        assert_eq!(root.name, setup::SUCCESSOR.handoff);
        for (i, entry) in entries.iter().enumerate() {
            let p = &entry.body["progress"];
            assert_eq!(entry.scope, root.scope);
            assert_eq!(entry.revision, (i + 1) as u64);
            assert_eq!(p["previous"], i as u64);
            assert!(p["result"].is_null());
            for field in [
                "operation",
                "issuer",
                "participant",
                "epoch",
                "conversation",
                "session",
                "original_digest",
                "command",
            ] {
                assert_eq!(p[field], initial[field], "changed {field}");
            }
            if i > 0 {
                let prefix = if entry.kind == ATTEMPT {
                    "native_attempt"
                } else {
                    "native_control"
                };
                assert_eq!(entry.name, event_id(prefix, original, entry.revision));
            }
        }
        assert!(!self
            .0
            .iter()
            .any(|e| e.kind == PROGRESS && e.body["record"] == original));
        entries
    }
}

pub(super) fn event_id(prefix: &str, original: &str, revision: u64) -> String {
    format!(
        "{prefix}_{}_{revision}",
        hex::encode(Sha256::digest(original.as_bytes()))
    )
}

impl Journal {
    /// The original consultation must own the full prepared chain through Ready.
    fn prepared_offer(&self, connection: &str) -> Option<&Entry> {
        let mut admissions = self.0.iter().filter(|e| {
            e.kind == COMMAND && {
                let a = &e.body["change"]["admit"]["admission"];
                a["command"] == "connection.offer"
                    && a["connection"] == connection
                    && a["source"]["offer"].is_object()
            }
        });
        let issued = admissions.next()?;
        assert!(admissions.next().is_none());
        let original = &issued.body["record"];
        let admission = &issued.body["change"]["admit"]["admission"];
        assert_eq!(admission["session"], SID);
        assert_eq!(admission["epoch"], issued.body["epoch"]);
        assert_eq!(issued.name, admission["operation"]);
        assert_eq!(issued.revision, 1);
        assert!(issued.body["previous"].is_null());
        let chain: Vec<_> = self
            .0
            .iter()
            .filter(|e| e.kind == COMMAND && e.body["record"] == *original)
            .collect();
        let [_, begin, finish, ..] = chain.as_slice() else {
            panic!("incomplete offer chain");
        };
        for pair in chain.windows(2) {
            let (before, after) = (pair[0], pair[1]);
            assert_eq!(after.body["previous"], before.seal);
            assert_eq!(after.revision, before.revision + 1);
            assert_eq!(after.scope, before.scope);
        }
        let start = &begin.body["change"]["begin"];
        let done = &finish.body["change"]["finish"];
        assert_eq!(start["runtime"], admission["runtime"]);
        assert!(!start["effect"].as_str().unwrap().is_empty());
        assert_eq!(done["effect"], start["effect"]);
        assert_eq!(done["state"], "completed");
        let media = &finish.body["media"];
        assert_eq!(&media["parent"], original);
        assert_eq!(media["state"], "ready");
        assert_eq!(media["generation"], admission["generation"]);
        assert_eq!(media["runtime"], admission["runtime"]);
        assert!(media["snapshot"].is_object());
        assert_eq!(media["readiness"], done["result"]);
        Some(issued)
    }
}

/// Public identity addressed by both prepared consultation offers (41)
/// and ordinary signed device offers (13). Runtime IDs stay off the wire.
pub(super) struct Offer {
    pub record: String,
    pub owner: (i64, i64, i64),
    pub admission: Value,
    pub physical: Option<String>,
}

impl Journal {
    pub fn reconnect(db: &Connection, previous: &str, connection: &str) -> (Self, Offer, Offer) {
        let tx = db.unchecked_transaction().unwrap();
        let journal = Self::scan(&tx);
        let device = device::read(&tx, previous, false);
        let old = match (journal.prepared_offer(previous), device) {
            (None, Some(offer)) => offer,
            (Some(entry), None) => {
                let mut admission = entry.body["change"]["admit"]["admission"].clone();
                admission["endpoint"] = admission["source"]["offer"]["endpoint"].clone();
                Offer {
                    record: entry.body["record"].as_str().unwrap().into(),
                    owner: entry.scope,
                    physical: Some(
                        admission["source"]["offer"]["core"]
                            .as_str()
                            .unwrap()
                            .into(),
                    ),
                    admission,
                }
            }
            _ => panic!("missing or duplicate original offer for {previous}"),
        };
        assert!(journal.prepared_offer(connection).is_none());
        let fresh = device::read(&tx, connection, true).expect("no admitted device offer");
        (journal, old, fresh)
    }
}
