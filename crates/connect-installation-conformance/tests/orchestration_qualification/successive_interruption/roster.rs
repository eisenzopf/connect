//! Fold just the Session operations exercised by the interruption fixtures.
//! Any unexpected transition or missing revision invalidates this witness.
use super::*;
use journal::{Entry, Journal, ATTEMPT, CONTROL, PROGRESS, SESSION};
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(super) struct Roster {
    pub revision: u64,
    members: BTreeMap<String, Value>,
    completed: Vec<String>,
}

impl Roster {
    pub fn present(&self, id: &str) -> &Value {
        let m = &self.members[id];
        assert_eq!(m["presence"], "present");
        m
    }

    pub fn appearance(&self, id: &str) -> Value {
        let m = self.present(id);
        json!({"role":m["role"],"epoch":m["epoch"]})
    }

    pub fn completed(&self, operation: &str) -> usize {
        self.completed
            .iter()
            .filter(|id| id.as_str() == operation)
            .count()
    }

    fn add(&mut self, member: &Value, presence: &str) {
        let id = member["participant"].as_str().unwrap();
        assert!(member["epoch"].as_u64().unwrap() > 0);
        assert!(!member["role"].as_str().unwrap().is_empty());
        let mut value = member.clone();
        value["presence"] = json!(presence);
        assert!(self.members.insert(id.into(), value).is_none());
    }

    fn command(&mut self, body: &Value) {
        let req = &body["request"];
        assert_eq!(req["session_id"], SID);
        assert_eq!(body["initial"], self.revision == 0);
        assert_eq!(body["base_revision"], self.revision.saturating_sub(1));
        assert_eq!(body["terminal"], false);
        let issuer = &body["issuer"];
        let action = &req["action"];
        match action["kind"].as_str().unwrap() {
            "invite" => {
                if self.revision == 0 {
                    self.add(issuer, "present");
                }
                let invited = action["participants"].as_array().unwrap();
                let targets = body["targets"].as_array().unwrap();
                assert_eq!(invited.len(), targets.len());
                for (participant, target) in invited.iter().zip(targets) {
                    assert_eq!(participant, &target["participant"]);
                    self.add(target, "invited");
                }
            }
            "accept" => {
                let member = self
                    .members
                    .get_mut(issuer["participant"].as_str().unwrap())
                    .unwrap();
                assert_eq!(member["presence"], "invited");
                assert_eq!(member["identity"], issuer["identity"]);
                assert_eq!(member["epoch"], issuer["epoch"]);
                member["presence"] = json!("present");
            }
            "role" => {
                let id = action["participant_id"].as_str().unwrap();
                let member = self.members.get_mut(id).unwrap();
                assert_eq!(member["presence"], "present");
                member["role"] = action["role"].clone();
            }
            _ => panic!("unexpected interruption fixture command"),
        }
    }

    fn movement(&mut self, event: &Entry, journal: &Journal) {
        let effect = &event.body["effect"];
        let control = &effect["control"];
        assert_eq!(effect["session"], SID);
        assert_eq!(effect["base"].as_u64().unwrap() + 1, self.revision);
        let record = effect["record"].as_str().unwrap();
        assert_eq!(
            event.name,
            format!(
                "topology_{}",
                hex::encode(Sha256::digest(record.as_bytes()))
            )
        );
        if control.is_null() {
            assert!(effect["handoff"].is_null());
            return;
        }
        let receipt = &event.body["receipt"];
        assert_eq!(receipt["id"], SID);
        assert_eq!(receipt["conversation_id"], effect["conversation"]);
        assert_eq!(receipt["topology_revision"], self.revision);
        assert_eq!(control["result"]["session_revision"], self.revision);
        let Some(handoff) = effect["handoff"].as_object() else {
            assert_ne!(control["action"], "session.handoff");
            return;
        };
        assert_eq!(control["action"], "session.handoff");
        let op = control["operation"].as_str().unwrap();
        // Only a projected Session handoff and the matching committed progress
        // count. A signed applied observation alone leaves both roles untouched.
        let step = if control["preparing"] == true { 2 } else { 1 };
        let terminal = journal
            .0
            .iter()
            .find(|e| e.seq == event.seq + step)
            .unwrap();
        assert_eq!(terminal.kind, PROGRESS);
        assert_eq!(terminal.scope, event.scope);
        let p = &terminal.body;
        assert_eq!(p["state"], "completed");
        assert_eq!(p["record"], record);
        assert_eq!(p["operation"], op);
        assert_eq!(p["command"], "session.handoff");
        assert_eq!(p["result"], control["result"]);
        assert_eq!(p["session"], SID);
        let originals: Vec<_> = journal
            .0
            .iter()
            .filter(|e| {
                matches!(e.kind, CONTROL | ATTEMPT) && e.body["progress"]["record"] == record
            })
            .collect();
        let first = originals.first().unwrap();
        assert_eq!(first.kind, CONTROL);
        assert_eq!(first.scope, event.scope);
        assert_eq!(first.name, op);
        assert_eq!(
            first.body["progress"]["original_digest"],
            p["original_digest"]
        );
        let observed = originals.last().unwrap();
        assert!(observed.seq < event.seq);
        assert_eq!(observed.kind, ATTEMPT);
        let notice: Value =
            serde_json::from_str(observed.body["step"]["applied"]["public"].as_str().unwrap())
                .unwrap();
        assert_eq!(notice["operation_id"], op);
        assert_eq!(notice["target_participant"], handoff["incoming"]);
        assert_eq!(notice["source_participant"], handoff["outgoing"]);
        assert_eq!(notice["incoming_role"], handoff["role"]);
        assert_eq!(notice["outgoing_role"], "observer");
        assert_eq!(handoff["leave"], false);
        for (key, epoch, role) in [
            ("incoming", "epoch", &notice["incoming_role"]),
            ("outgoing", "prior_epoch", &notice["outgoing_role"]),
        ] {
            let id = handoff[key].as_str().unwrap();
            let current = self.members.get_mut(id).unwrap();
            assert_eq!(current["presence"], "present");
            assert_eq!(current["epoch"], handoff[epoch]);
            current["role"] = role.clone();
        }
        self.completed.push(op.to_owned());
    }
}

impl Journal {
    pub(super) fn roster(&self) -> Roster {
        let mut view = Roster::default();
        let mut sessions = self.0.iter().filter(|f| f.kind == SESSION).peekable();
        let scope = sessions.peek().unwrap().scope;
        for (n, event) in sessions.enumerate() {
            assert_eq!((event.scope.0, event.scope.2), (scope.0, scope.2));
            assert_eq!(event.revision, n as u64);
            view.revision = event.revision;
            if event.body.get("request").is_some() {
                view.command(&event.body);
            } else {
                view.movement(event, self);
            }
        }
        for id in [setup::FIRST.handoff, setup::SUCCESSOR.handoff] {
            let progress = self
                .0
                .iter()
                .filter(|e| {
                    e.kind == PROGRESS
                        && e.body["session"] == SID
                        && e.body["operation"] == id
                        && e.body["command"] == "session.handoff"
                        && e.body["state"] == "completed"
                })
                .count();
            assert_eq!(progress, view.completed(id));
        }
        view
    }
}
