//! What a browser's commands left in the durable journal, read independently
//! of the public answers that the page itself checks. Two test programs share
//! this, and each uses a part.
#![allow(dead_code)]
use serde_json::Value;
use std::{collections::BTreeSet, path::Path};

pub(crate) const MESSAGE: i64 = 21;
pub(crate) const MEMBERSHIP: i64 = 26;

pub(crate) struct Fact {
    pub subject: i64,
    /// The name that the caller gave the command, also for its later phases.
    pub original: String,
    pub first: bool,
    pub terminal: bool,
    pub body: Value,
}
pub(crate) struct Journal(Vec<Fact>);

/// Issued credentials, their devices, endpoints and signing keys, by identity
/// rather than by number of facts: a repeated claim must not add one.
#[derive(Default)]
struct Issued([BTreeSet<String>; 4]);

/// One command to a connection: its verb, revision and final answer.
pub(crate) struct Command<'a> {
    pub original: &'a str,
    pub seed: &'a Value,
    pub result: &'a Value,
    pub attempted: bool,
}
impl Command<'_> {
    pub(crate) fn completed(&self) -> bool {
        self.result["state"] == "Succeeded"
    }
    pub(crate) fn failed(&self, code: &str) -> bool {
        self.result["state"] == "Failed"
            && self.result["code"] == code
            && self.result["payload"].is_null()
            && self.result["generation"].is_null()
    }
    pub(crate) fn payload(&self) -> Value {
        let bytes: Vec<u8> = serde_json::from_value(self.result["payload"].clone()).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}
impl Journal {
    pub(crate) fn read(database: &Path) -> Self {
        let db = rusqlite::Connection::open_with_flags(
            database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        // A second record of the same work in the retired tables is a fault.
        for table in ["operations", "messages", "native_handoffs"] {
            let rows: i64 = db
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(rows, 0, "retired writes to {table}");
        }
        let mut query = db
            .prepare(
                "SELECT f.subject_kind, coalesce(o.mutation_id,''), f.seq=f.original_seq, f.terminal, f.body
                   FROM durable_journal_facts f JOIN durable_journal_facts o ON o.seq=f.original_seq ORDER BY f.seq",
            )
            .unwrap();
        let facts = query
            .query_map([], |r| {
                Ok(Fact {
                    subject: r.get(0)?,
                    original: r.get(1)?,
                    first: r.get(2)?,
                    terminal: r.get(3)?,
                    body: serde_json::from_slice(&r.get::<_, Vec<u8>>(4)?).unwrap_or_default(),
                })
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        Self(facts)
    }
    /// The first facts of one kind: one for each accepted command.
    pub(crate) fn originals(&self, subject: i64) -> Vec<&Fact> {
        let of_kind = self.0.iter().filter(|f| f.subject == subject);
        of_kind.filter(|f| f.first).collect()
    }
    pub(crate) fn commands(&self, verb: &str) -> Vec<Command<'_>> {
        let accepted = self.0.iter().filter_map(|f| {
            let seed = &f.body["change"]["Device"]["Accept"]["seed"];
            (f.first && seed["command"] == verb).then_some((&f.original, seed))
        });
        accepted
            .map(|(original, seed)| {
                let phases = || self.0.iter().filter(|f| f.original == *original);
                let mut results = phases()
                    .map(|f| &f.body["change"]["Device"]["Result"])
                    .filter(|v| !v.is_null());
                let result = results.next().expect("command without a recorded end");
                assert!(results.next().is_none(), "second end of {original}");
                Command {
                    original,
                    seed,
                    result,
                    attempted: phases().any(|f| !f.body["change"]["Issue"].is_null()),
                }
            })
            .collect()
    }
    /// Every recorded state of the role changes and moves, oldest first, with
    /// the problem that ended a refused one.
    pub(crate) fn movements(&self, verb: &str) -> Vec<(String, Vec<String>, Value)> {
        let mut found: Vec<(String, Vec<String>, Value)> = Vec::new();
        for body in self.0.iter().map(|f| &f.body) {
            let progress = match &body["data"]["progress"] {
                Value::Null => body,
                nested => nested,
            };
            let (Some(name), Some(state)) =
                (progress["operation"].as_str(), progress["state"].as_str())
            else {
                continue;
            };
            if progress["command"] != verb {
                continue;
            }
            let at = match found.iter().position(|v| v.0 == name) {
                Some(at) => at,
                None => {
                    found.push((name.into(), Vec::new(), Value::Null));
                    found.len() - 1
                }
            };
            found[at].1.push(state.into());
            let problem = &body["data"]["change"]["settle"]["problem"];
            if !problem.is_null() {
                assert!(found[at].2.is_null(), "second refusal of {name}");
                found[at].2 = problem.clone();
            }
        }
        found
    }
    /// How often a role change or move was applied to the media.
    pub(crate) fn applied(&self, operation: &str) -> usize {
        let mine = self
            .0
            .iter()
            .filter(|f| f.body["data"]["progress"]["operation"] == operation);
        mine.filter(|f| !f.body["data"]["step"]["applied"].is_null())
            .count()
    }
    /// The way that a provisioned device connects.
    pub(crate) fn transport(&self, endpoint: &Value) -> Value {
        let outcomes = self.0.iter().map(|f| &f.body["decision"]["outcome"]);
        let mut found =
            outcomes.filter(|o| o["kind"] == "endpoint" && o["endpoint_id"] == *endpoint);
        found.next().expect("provisioned endpoint")["transport"].clone()
    }
    /// Whether the members were told that this offer's device is gone.
    pub(crate) fn retired(&self, offer: &str) -> bool {
        let mine = self.0.iter().filter(|f| f.original == offer);
        let mut told =
            mine.filter_map(|f| f.body["change"]["Device"]["Public"]["events"].as_array());
        told.any(|events| {
            !events.is_empty() && events.iter().all(|e| e[1]["kind"] == "connection_retired")
        })
    }
    pub(crate) fn decisions(&self, verb: &str) -> Vec<&Value> {
        let finished = self.0.iter().map(|f| &f.body["finished"]["decision"]);
        finished.filter(|d| d["command"] == verb).collect()
    }
    /// Credentials, devices, endpoints and signing keys that exist.
    pub(crate) fn issued(&self) -> (u64, u64, u64, u64) {
        let mut found = Issued::default();
        for body in self.0.iter().map(|f| &f.body) {
            let done = &body["enrollment"]["decision"]["completed"];
            let outcome = &body["decision"]["outcome"];
            found.add(0, &body["change"]["Issue"]["id"]);
            found.add(0, &done["credential"]);
            found.add(1, &done["device"]);
            found.add(3, &done["key"]);
            if !done.is_null() {
                found.add(2, &body["enrollment"]["endpoint"]);
            }
            if outcome["kind"] == "endpoint" {
                found.add(1, &outcome["device_id"]);
                found.add(2, &outcome["endpoint_id"]);
            }
            if outcome["kind"] == "signing_key" {
                found.add(3, &outcome["key_id"]);
            }
        }
        let [credentials, devices, endpoints, keys] = found.0.map(|v| v.len() as u64);
        (credentials, devices, endpoints, keys)
    }
}
impl Issued {
    fn add(&mut self, kind: usize, id: &Value) {
        if let Some(id) = id.as_str() {
            self.0[kind].insert(id.into());
        }
    }
}
