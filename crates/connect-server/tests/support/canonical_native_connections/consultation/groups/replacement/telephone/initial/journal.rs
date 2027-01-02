//! Inspect the exact committed SIP child. Each fixture has a separate
//! installation. The observation stream is independent of the worker.
use super::*;
use connect_store::{StoreChange, StoreChangeSignal};
use rusqlite::Connection;
use serde_json::Value;

fn evidence(db: &Connection) -> Vec<Value> {
    let mut q = db
        .prepare(
            "SELECT CAST(body AS TEXT) FROM durable_journal_facts
         WHERE subject_kind=39 ORDER BY seq",
        )
        .unwrap();
    let rows = q.query_map([], |row| row.get::<_, String>(0)).unwrap();
    rows.filter_map(|row| {
        let mut body: Value = serde_json::from_str(&row.unwrap()).unwrap();
        body.get_mut("sip").map(Value::take)
    })
    .collect()
}

/// A first INVITE must follow the exact allocation and the single durable
/// attempt for that wire call. A refresh cannot reuse the submission window.
pub(in super::super) fn submitting(db: &Connection, call: &str) -> bool {
    let rows = evidence(db);
    let mut allocated = rows
        .iter()
        .filter(|row| row["action"]["allocated"][1] == call);
    let Some(allocation) = allocated.next() else {
        return false;
    };
    assert!(allocated.next().is_none());
    assert!(!allocation["action"]["allocated"][0]
        .as_str()
        .unwrap()
        .is_empty());
    let origin = &allocation["origin"];
    let mut attempts = rows
        .iter()
        .filter(|row| &row["origin"] == origin && row["action"]["signal"].is_string());
    let Some(attempt) = attempts.next() else {
        return false;
    };
    assert!(attempts.next().is_none());
    assert_eq!(
        allocation["progress"]["record"],
        attempt["progress"]["record"]
    );
    assert_eq!(
        allocation["revision"].as_i64().unwrap() + 1,
        attempt["revision"]
    );
    assert!(attempt["action"]["signal"]
        .as_str()
        .unwrap()
        .starts_with("teffect_"));
    attempt["progress"]["state"] == "preparing"
        && rows.iter().rev().find(|row| &row["origin"] == origin) == Some(attempt)
}

/// How many answers of this wire call are recorded.
pub(in super::super) fn answers(db: &Connection, call: &str) -> usize {
    let rows = evidence(db);
    let Some(origin) = rows
        .iter()
        .find(|row| row["action"]["allocated"][1] == call)
        .map(|row| &row["origin"])
    else {
        return 0;
    };
    rows.iter()
        .filter(|row| &row["origin"] == origin && row["action"]["observe"].is_object())
        .count()
}

/// The installation allocated and signalled this one call, once.
pub(super) fn submitted_once(db: &Connection, call: &str) -> bool {
    let rows = evidence(db);
    let allocated = rows
        .iter()
        .filter(|row| row["action"]["allocated"].is_array())
        .collect::<Vec<_>>();
    let signals = rows
        .iter()
        .filter(|row| row["action"]["signal"].is_string())
        .count();
    allocated.len() == 1 && allocated[0]["action"]["allocated"][1] == call && signals == 1
}

/// Everything that was recorded about the only phone call of this installation.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Attempt {
    pub(super) operation: String,
    pub(super) record: String,
    /// The public name of the phone's connection.
    pub(super) connection: String,
    /// The request that dialled, with its resolved destination.
    pub(super) source: Value,
    /// The runtime connection and the SIP call, allocated once.
    pub(super) allocated: (String, String),
    /// How many attempts were made to signal it.
    pub(super) signals: usize,
    /// The codec of an answer, once there is one.
    pub(super) codec: Option<String>,
    pub(super) accepted: bool,
    pub(super) rejected: bool,
    pub(super) ready: bool,
    /// The proof that the call is gone from this server.
    pub(super) retired: Option<Value>,
    /// The last recorded state.
    pub(super) state: String,
}

/// `None` while nothing was recorded, so also when nothing was dialled.
pub(super) fn attempt(db: &Connection) -> Option<Attempt> {
    let rows = evidence(db);
    let origin = rows.first()?["origin"].clone();
    let mut found = Attempt::default();
    for row in rows {
        assert_eq!(row["origin"], origin, "a second call was recorded");
        let action = &row["action"];
        if action["prepare"].is_object() {
            assert!(found.source.is_null(), "prepared twice");
            let start = &action["prepare"];
            found.source = start["source"].clone();
            let text = |value: &Value| value.as_str().unwrap_or_default().to_owned();
            found.operation = text(&start["operation"]);
            found.record = text(&start["record"]);
            found.connection = text(&start["public"]["connection"]);
        }
        if let Some(ids) = action["allocated"].as_array() {
            assert!(found.allocated.0.is_empty(), "allocated twice");
            let id = |i: usize| ids[i].as_str().unwrap().to_owned();
            found.allocated = (id(0), id(1));
        }
        found.signals += usize::from(action["signal"].is_string());
        if let Some(codec) = action["observe"]["codec"].as_str() {
            assert!(
                found.codec.replace(codec.into()).is_none(),
                "answered twice"
            );
        }
        found.accepted |= action["accept"].is_string();
        found.rejected |= action == "reject";
        found.ready |= action["ready"].is_string();
        if let Some(proof) = action["retire"].as_str() {
            let proof = serde_json::from_str(proof).unwrap();
            assert!(found.retired.replace(proof).is_none(), "retired twice");
        }
        if let Some(state) = row["progress"]["state"].as_str() {
            found.state = state.into();
        }
    }
    Some(found)
}

/// Each state this connection was announced in, with its generation.
pub(super) fn connection_notices(db: &Connection, connection: &str) -> Vec<(String, u64)> {
    evidence(db)
        .iter()
        .map(|row| &row["notice"]["connection"])
        .filter(|notice| notice["connection_id"] == connection)
        .map(|notice| {
            let state = notice["state"].as_str().unwrap().to_owned();
            (state, notice["generation"].as_u64().unwrap())
        })
        .collect()
}

/// How many phone calls are connected now, and how many answered ones are over.
pub(super) fn settled(db: &Connection) -> (usize, usize) {
    let mut calls = std::collections::BTreeMap::<String, (bool, bool, bool)>::new();
    for row in evidence(db) {
        let call = calls.entry(row["origin"].to_string()).or_default();
        let action = &row["action"];
        call.0 |= action["observe"].is_object() || action["answer"].is_object();
        call.1 |= action["ready"].is_string();
        call.2 |= action["retire"].is_string();
    }
    let count = |wanted: fn(&(bool, bool, bool)) -> bool| {
        calls.values().filter(|call| wanted(call)).count()
    };
    (
        count(|(_, ready, over)| *ready && !*over),
        count(|(answered, _, over)| *answered && *over),
    )
}

/// The recorded proof that this person now hears the phone, once there is one.
pub(super) fn receive(db: &Connection, participant: &str) -> Option<Value> {
    let mut found = evidence(db).into_iter().filter_map(|row| {
        let details: Value = serde_json::from_str(row["action"]["receive"].as_str()?).unwrap();
        (details["participant_id"] == participant).then_some(details)
    });
    let first = found.next();
    assert!(found.next().is_none(), "recorded twice for one person");
    first
}

/// How many recorded invitations named a gateway address.
pub(super) fn gateway_invitations(db: &Connection) -> u64 {
    db.query_row(
        r#"SELECT count(*) FROM durable_journal_facts
         WHERE CAST(body AS TEXT) LIKE '%"gateway_digest":"%'"#,
        [],
        |r| r.get(0),
    )
    .unwrap()
}

pub(super) struct Admission {
    room: String,
    session: String,
    owner: String,
    /// Another phone rings for the same invitation and is not picked up yet.
    beside_another: bool,
    wake: tokio::sync::Notify,
}

impl StoreChangeSignal for Admission {
    fn changed(&self, change: &StoreChange) {
        let (StoreChange::Operation(row) | StoreChange::OperationLost(row)) = change else {
            return;
        };
        if row.owner_id == self.owner
            && row.operation_id.starts_with("tinit_")
            && row.conversation_id.as_ref() == Some(&self.room)
            && row.session_id.as_ref() == Some(&self.session)
        {
            self.wake.notify_one();
        }
    }
}

impl Admission {
    pub(super) fn arm(f: &Fixture, room: &str, session: &str) -> Arc<Self> {
        Self::arm_beside(f, room, session, false)
    }

    pub(super) fn arm_beside(
        f: &Fixture,
        room: &str,
        session: &str,
        beside_another: bool,
    ) -> Arc<Self> {
        let observer = Arc::new(Self {
            room: room.into(),
            session: session.into(),
            owner: f.client.identity_id.clone(),
            beside_another,
            wake: tokio::sync::Notify::new(),
        });
        let listener: Arc<dyn StoreChangeSignal> = observer.clone();
        f.server.store.register_store_changes(&listener).unwrap();
        observer
    }

    pub(super) fn read(&self, db: &Connection) -> Option<Connected> {
        let rows = evidence(db);
        let matching = |r: &&Value| {
            r["progress"]["session"] == self.session
                && r["progress"]["conversation"] == self.room
                && r["progress"]["issuer"] == self.owner
                && r["progress"]["operation"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("tinit_"))
        };
        // Of two phones, only the one that was picked up is meant.
        let picked_up = rows
            .iter()
            .filter(matching)
            .find(|r| r["action"]["accept"].is_string())
            .map(|r| r["origin"].clone());
        if self.beside_another && picked_up.is_none() {
            return None;
        }
        let meant = |r: &&Value| {
            matching(r) && (!self.beside_another || picked_up.as_ref() == Some(&r["origin"]))
        };
        let mut rows = rows.iter().filter(meant);
        let start = rows.next()?;
        let source = &start["action"]["prepare"];
        let connection = source["public"]["connection"].as_str().unwrap();
        let record = source["record"].as_str().unwrap();
        let mut allocation = None;
        let mut accepted = false;
        let mut observed = false;
        let mut ready = None;
        for row in rows {
            assert_eq!(row["origin"], start["origin"]);
            assert_eq!(row["progress"]["record"], record);
            assert_eq!(row["progress"]["operation"], source["operation"]);
            assert!(!matches!(
                row["progress"]["state"].as_str(),
                Some("failed" | "unknown" | "cancelled" | "interrupted")
            ));
            let action = &row["action"];
            if let Some(ids) = action["allocated"].as_array() {
                assert_eq!(ids.len(), 2);
                assert!(allocation.is_none() && !observed);
                allocation = Some((
                    ids[0].as_str().unwrap().to_owned(),
                    ids[1].as_str().unwrap().to_owned(),
                ));
            }
            if action["observe"].is_object() {
                assert!(!observed);
                assert!(action["observe"]["topology"].is_u64());
                observed = true;
            }
            if let Some(operation) = action["accept"].as_str() {
                assert!(observed && !accepted);
                assert_eq!(operation, format!("answer_{record}"));
                accepted = true;
            }
            let notice = &row["notice"];
            if let Some(details) = action["ready"].as_str() {
                assert!(accepted && ready.is_none());
                assert_eq!(row["progress"]["state"], "completed");
                let details: Value = serde_json::from_str(details).unwrap();
                let connected = &notice["connection"];
                assert_eq!(notice["private"], false);
                assert_eq!(connected["connection_id"], connection);
                assert_eq!(connected["state"], "ready");
                assert_eq!(connected["generation"], 1);
                for key in ["connection_id", "membership_epoch", "participant_id"] {
                    assert_eq!(connected[key], details[key]);
                }
                let (runtime, call) = allocation.take().expect("SIP answer without allocation");
                assert!(!runtime.is_empty() && !call.is_empty());
                ready = Some(Connected {
                    connection: connection.to_owned(),
                    runtime,
                    call,
                    participant: details["participant_id"].as_str().unwrap().to_owned(),
                    epoch: details["membership_epoch"].as_u64().unwrap(),
                    retired: false,
                });
            }
            if action["retire"].is_string() {
                let child = ready
                    .as_mut()
                    .expect("retirement before confirmed readiness");
                assert!(!child.retired);
                assert_eq!(notice["connection"]["connection_id"], connection);
                assert_eq!(notice["connection"]["state"], "retired");
                assert_eq!(notice["connection"]["generation"], 2);
                child.retired = true;
            }
        }
        ready
    }

    /// Wait until the answer is accepted, whether or not the ready
    /// observation can be recorded yet.
    pub(super) async fn answered(&self, db: &Connection) {
        tokio::time::timeout(Duration::from_secs(12), async {
            while !evidence(db).iter().any(|row| {
                row["progress"]["session"] == self.session
                    && row["progress"]["conversation"] == self.room
                    && row["progress"]["issuer"] == self.owner
                    && row["action"]["accept"].is_string()
            }) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("missing accepted SIP answer");
    }

    pub(super) async fn wait(&self, db: &Connection, retired: bool) -> Connected {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if let Some(call) = self.read(db) {
                    if !retired || call.retired {
                        assert_eq!(call.retired, retired);
                        return call;
                    }
                }
                self.wake.notified().await;
            }
        })
        .await
        .expect("missing committed initial SIP state")
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Connected {
    pub(super) connection: String,
    pub(super) runtime: String,
    pub(super) call: String,
    pub(super) participant: String,
    pub(super) epoch: u64,
    pub(super) retired: bool,
}
