//! Seed to case. The generator keeps a loose picture of what it has asked for
//! (connections, operation IDs, who was revoked) so that most steps are
//! plausible, and spends a fixed share on deliberate mistakes: a used
//! operation ID with another command, an exact replay, wrong revisions,
//! movements before anybody is connected, other people's connections, and
//! two commands sent together.
use crate::case::{
    connection_name, stream_name, Case, Rev, Step, Transport, ADMIT, CONNECT, DATA, FILL, FORMAT,
    INBOX, KILL, MOVE, PREPARE, REVOKE, TALK,
};
use crate::rng::Rng;
use serde_json::{json, Value};

#[derive(Debug, Clone)]
pub struct Profile {
    pub steps: usize,
    pub max_extras: usize,
    /// Percent of cases that move the call while one person is still outside.
    pub early_movements: usize,
    /// Allow revoking a credential (ends that actor's part in the case).
    pub revocation: bool,
    /// Kill the server process once at a seeded step, restart it, and go on:
    /// used operation IDs again, reads, new connections, further commands.
    /// (Revocation is left out of these cases: the driver revokes through
    /// the Store, which a server running as its own process holds.)
    pub kill: bool,
    /// Percent of cases that start the call properly: everybody connects,
    /// subscribes to everybody else and talks, so the Session becomes active.
    pub live_call: usize,
    /// Percent of cases with a consultant who is admitted, prepares a
    /// connection and is handed the call by a well-formed handoff.
    pub floor: usize,
    /// Percent of the other started calls in which somebody moves to a
    /// second device and everybody is probed before and after.
    pub moves: usize,
    /// Percent of the other started calls that carry data messages, before
    /// and after a device move.
    pub data: usize,
    /// Percent of all cases that run at a full journal: the installation is
    /// restarted with a small limit and filled, before the call or in it.
    pub full: usize,
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            steps: 24,
            max_extras: 2,
            early_movements: 35,
            revocation: true,
            kill: false,
            live_call: 75,
            floor: 40,
            moves: 45,
            data: 35,
            full: 0,
        }
    }
}

struct Picture {
    rng: Rng,
    actors: usize,
    /// People a movement may name; fewer than `actors` while somebody is
    /// still outside the call.
    present: usize,
    planned: usize,
    /// Members of the room proper; the actors after them are consultants.
    ordinary: usize,
    /// Connections each actor has asked for.
    connections: Vec<Vec<String>>,
    /// (actor, operation ID, index of the step that first used it).
    operations: Vec<(usize, String, usize)>,
    consults: Vec<String>,
    /// (actor, connection, operation) of handoff preparations asked for.
    prepared: Vec<(usize, String, String)>,
    /// Actors who have used their second device.
    moved: Vec<usize>,
    messages: usize,
    revoked: Vec<usize>,
    next_operation: usize,
    steps: Vec<Step>,
}

impl Picture {
    fn operation(&mut self, actor: usize) -> String {
        self.next_operation += 1;
        let name = format!("op-{}", self.next_operation);
        self.operations
            .push((actor, name.clone(), self.steps.len()));
        name
    }
    fn actor(&mut self) -> usize {
        // A revoked actor still tries now and then: it must be denied.
        for _ in 0..4 {
            let actor = self.rng.below(self.actors);
            if !self.revoked.contains(&actor) || self.rng.chance(15) {
                return actor;
            }
        }
        0
    }
    fn other(&mut self, actor: usize) -> usize {
        (actor + 1 + self.rng.below(self.actors - 1)) % self.actors
    }
    /// Another person among those present in the call.
    fn present_other(&mut self, actor: usize) -> usize {
        if actor >= self.present || self.present < 2 {
            return self.other(actor);
        }
        (actor + 1 + self.rng.below(self.present - 1)) % self.present
    }
    /// A connection of `actor`: one it asked for, or a name it never opened.
    fn connection_of(&mut self, actor: usize) -> String {
        match self.rng.pick(&self.connections[actor]).cloned() {
            Some(name) if !self.rng.chance(5) => name,
            _ => connection_name(actor, 9),
        }
    }
    fn revision(&mut self) -> Rev {
        match self.rng.weighted(&[88, 6, 4, 2]) {
            0 => Rev::Current,
            1 => Rev::Stale,
            2 => Rev::Future,
            _ => Rev::None,
        }
    }
    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        actor: usize,
        transport: Transport,
        kind: &str,
        payload: Value,
        connection: Option<String>,
        operation: Option<String>,
        revision: Rev,
    ) {
        let with_next = self.rng.chance(12);
        self.steps.push(Step {
            actor,
            transport,
            kind: kind.into(),
            payload,
            connection,
            operation,
            revision,
            with_next,
        });
    }
    fn connect(&mut self, actor: usize) {
        self.open(actor, CONNECT);
    }
    fn driver(&mut self, actor: usize, kind: &str, payload: Value, operation: Option<String>) {
        self.steps.push(Step {
            actor,
            transport: Transport::Signed,
            kind: kind.into(),
            payload,
            connection: None,
            operation,
            revision: Rev::None,
            with_next: false,
        });
    }
    /// Audible audio from these actors while everybody listens.
    fn talk(&mut self, speakers: &[usize], ms: u64) {
        self.driver(0, TALK, json!({"speakers": speakers, "ms": ms}), None);
    }
    /// One speaker alone: who hears it?
    fn probe(&mut self) {
        let speaker = self.rng.below(self.actors);
        self.talk(&[speaker], 700);
    }
    /// Hear every other ordinary member, on the actor's first connection.
    fn subscribe_to_all(&mut self, actor: usize) {
        let Some(own) = self.connections[actor].last().cloned() else {
            return;
        };
        let heard: Vec<Value> = (0..self.ordinary)
            .filter(|other| *other != actor)
            .filter_map(|other| self.connections[other].last())
            .map(|name| json!({"strm_id": stream_name(name)}))
            .collect();
        if heard.is_empty() {
            return;
        }
        let operation = self.operation(actor);
        self.steps.push(Step {
            actor,
            transport: Transport::Signed,
            kind: "stream.subscribe".into(),
            payload: json!({"subscriptions": heard}),
            connection: Some(own),
            operation: Some(operation),
            revision: Rev::Current,
            with_next: false,
        });
    }
    /// The call as the product means it: everybody connected, hearing each
    /// other, and audio flowing from every device.
    fn start_call(&mut self, talk: bool) {
        for actor in 0..self.ordinary {
            self.connect(actor);
        }
        for actor in 0..self.ordinary {
            self.subscribe_to_all(actor);
        }
        if talk {
            let everybody: Vec<usize> = (0..self.ordinary).collect();
            self.talk(&everybody, 2500);
        }
    }
    /// The actor moves its newest connection to its second device, keeping
    /// the newest connection of somebody else it hears.
    fn relocate(&mut self, actor: usize) {
        let other = (actor + 1 + self.rng.below(self.ordinary - 1)) % self.ordinary;
        let (Some(own), Some(retained)) = (
            self.connections[actor].last().cloned(),
            self.connections[other].last().cloned(),
        ) else {
            return self.connect(actor);
        };
        if self.moved.contains(&actor) {
            return self.probe();
        }
        self.moved.push(actor);
        let taken = self.connections[actor].len()
            + self
                .prepared
                .iter()
                .filter(|entry| entry.0 == actor)
                .count();
        let name = connection_name(actor, taken);
        let operation = self.operation(actor);
        self.connections[actor].push(name.clone());
        self.steps.push(Step {
            actor,
            transport: Transport::Http,
            kind: MOVE.into(),
            payload: json!({"retained_connid": retained, "as": name}),
            connection: Some(own),
            operation: Some(operation),
            revision: Rev::Current,
            with_next: false,
        });
    }
    /// Hear every other ordinary member's data stream.
    fn subscribe_to_data(&mut self, actor: usize) {
        let Some(own) = self.connections[actor].last().cloned() else {
            return;
        };
        let read: Vec<Value> = (0..self.ordinary)
            .filter(|other| *other != actor)
            .filter_map(|other| self.connections[other].last())
            .map(|name| json!({"strm_id": crate::case::data_stream_name(name)}))
            .collect();
        let operation = self.operation(actor);
        self.steps.push(Step {
            actor,
            transport: Transport::Signed,
            kind: "stream.subscribe".into(),
            payload: json!({"subscriptions": read}),
            connection: Some(own),
            operation: Some(operation),
            revision: Rev::Current,
            with_next: false,
        });
    }
    /// One message from `from` to `to`, then `to` reads what arrived.
    fn message(&mut self, from: usize, to: usize) {
        let Some(own) = self.connections[from].last().cloned() else {
            return;
        };
        self.messages += 1;
        let name = format!("m-{}", self.messages);
        let operation = self.operation(from);
        self.steps.push(Step {
            actor: from,
            transport: Transport::Signed,
            kind: "message.send".into(),
            payload: json!({"msg_id": name, "label": crate::case::data_stream_name(&own), "to": [format!("$p{to}")],
                "content_type": "application/json", "body": format!("{{\"n\":{}}}", self.messages),
                "reliability": {"mode": "reliable_ordered"}}),
            connection: Some(own),
            operation: Some(operation),
            revision: Rev::None,
            with_next: false,
        });
        self.driver(to, INBOX, json!({"await": [name], "ms": 4000}), None);
    }
    /// A started call with data: messages both ways, a device move, messages
    /// both ways again, and who hears whom.
    fn data_in_a_call(&mut self) {
        for actor in 0..self.ordinary {
            self.subscribe_to_data(actor);
        }
        let one = self.rng.below(self.ordinary);
        let other = (one + 1 + self.rng.below(self.ordinary - 1)) % self.ordinary;
        self.message(one, other);
        self.message(other, one);
        if self.rng.chance(75) {
            self.talk(&[one], 700);
            self.talk(&[other], 700);
            let mover = if self.rng.chance(50) { one } else { other };
            self.relocate(mover);
            // A move carries the voice programme. Data needs independently
            // authorized controls on the successor and the other reader.
            let peer = if mover == one { other } else { one };
            let Some(own) = self.connections[mover].last().cloned() else {
                return;
            };
            let stream = crate::case::data_stream_name(&own);
            let operation = self.operation(mover);
            self.steps.push(Step {
                actor: mover,
                transport: Transport::Signed,
                kind: "connection.update".into(),
                payload: json!({"action":"unmute", "streams":[stream]}),
                connection: Some(own),
                operation: Some(operation),
                revision: Rev::Current,
                with_next: false,
            });
            self.subscribe_to_data(mover);
            let operation = self.operation(peer);
            self.steps.push(Step {
                actor: peer,
                transport: Transport::Signed,
                kind: "stream.subscribe".into(),
                payload: json!({"subscriptions":[{"strm_id":stream}]}),
                connection: self.connections[peer].last().cloned(),
                operation: Some(operation),
                revision: Rev::Current,
                with_next: false,
            });
            self.talk(&[one], 700);
            self.talk(&[other], 700);
            self.message(one, other);
            self.message(other, one);
        }
    }
    /// A started call, a move, and who hears whom before and after.
    fn move_in_a_call(&mut self) {
        for actor in 0..self.ordinary {
            self.talk(&[actor], 700);
        }
        let mover = self.rng.below(self.ordinary);
        self.relocate(mover);
        for actor in 0..self.ordinary {
            self.talk(&[actor], 700);
        }
    }
    /// A consultant joins, prepares a device, and `source` hands it the call
    /// with everything a handoff needs.
    fn hand_over(&mut self, source: usize, consultant: usize, talked: bool) {
        // Who hears whom before anything moves (not in a case that keeps
        // the call from starting: any talk starts it).
        if talked {
            for actor in 0..self.ordinary {
                self.talk(&[actor], 700);
            }
        }
        let operation = self.operation(0);
        self.driver(consultant, ADMIT, Value::Null, Some(operation));
        self.prepare(consultant);
        let Some((_, candidate, preparation)) = self
            .prepared
            .iter()
            .rev()
            .find(|entry| entry.0 == consultant)
            .cloned()
        else {
            return;
        };
        let caller = (source + 1 + self.rng.below(self.ordinary - 1)) % self.ordinary;
        let (Some(own), Some(retained)) = (
            self.connections[source].first().cloned(),
            self.connections[caller].first().cloned(),
        ) else {
            return;
        };
        let outgoing = if self.rng.chance(50) {
            "observe"
        } else {
            "leave"
        };
        let operation = self.operation(source);
        self.steps.push(Step {
            actor: source,
            transport: Transport::Http,
            kind: "session.handoff".into(),
            payload: json!({"source_participant": format!("$p{source}"), "target_participant": format!("$p{consultant}"), "retained_connid": retained, "candidate_connid": candidate, "outgoing": outgoing, "role_scope": "session", "policy_ref": format!("$record:{preparation}")}),
            connection: Some(own),
            operation: Some(operation),
            revision: Rev::Current,
            with_next: false,
        });
        // The consultant's device proves its audio; then who hears whom.
        let mut everybody: Vec<usize> = (0..self.ordinary).collect();
        everybody.push(consultant);
        self.talk(&everybody, 2500);
        self.talk(&[caller], 700);
        self.talk(&[consultant], 700);
        self.talk(&[source], 700);
    }
    /// A prepared connection is not in the call: only a handoff names it.
    fn prepare(&mut self, actor: usize) {
        self.open(actor, PREPARE);
    }
    fn open(&mut self, actor: usize, kind: &str) {
        let taken = self.connections[actor].len()
            + self
                .prepared
                .iter()
                .filter(|entry| entry.0 == actor)
                .count();
        let name = connection_name(actor, taken);
        let operation = self.operation(actor);
        if kind == PREPARE {
            self.prepared.push((actor, name.clone(), operation.clone()));
        } else {
            self.connections[actor].push(name.clone());
        }
        self.steps.push(Step {
            actor,
            transport: Transport::Signed,
            kind: kind.into(),
            payload: Value::Null,
            connection: Some(name),
            operation: Some(operation),
            revision: Rev::None,
            with_next: false,
        });
    }
    /// A connection name that differs from every name in `taken`.
    fn distinct(&mut self, actor: usize, taken: &[&str]) -> String {
        let known: Vec<String> = self.connections[actor]
            .iter()
            .filter(|name| !taken.contains(&name.as_str()))
            .cloned()
            .collect();
        match self.rng.pick(&known).cloned() {
            Some(name) if !self.rng.chance(5) => name,
            _ => connection_name(actor, 8),
        }
    }
    fn movement(&mut self, actor: usize) {
        let own = self.connection_of(actor);
        // As in a transfer: the caller stays (retained), the actor moves the
        // call to a target. With two people the target is the caller.
        let target = self.present_other(actor);
        let present = self.present.min(self.actors);
        let others: Vec<usize> = (0..present)
            .filter(|other| *other != actor && *other != target)
            .collect();
        let caller = self.rng.pick(&others).copied().unwrap_or(target);
        let retained = self.distinct(caller, &[own.as_str()]);
        let operation = self.operation(actor);
        let revision = self.revision();
        match self.rng.weighted(&[5, 3, 5, 3]) {
            0 => {
                self.consults.push(operation.clone());
                let payload = json!({"retained_connid": retained, "private_participants": [format!("$p{actor}"), format!("$p{target}")], "hold_treatment": "silence"});
                self.push(
                    actor,
                    Transport::Http,
                    "session.consult",
                    payload,
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
            1 => {
                let consult = self
                    .rng
                    .pick(&self.consults)
                    .cloned()
                    .unwrap_or_else(|| "op-0".into());
                let payload = json!({"consultation_record_id": format!("$record:{consult}"), "retained_connid": retained});
                self.push(
                    actor,
                    Transport::Http,
                    "session.consult.return",
                    payload,
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
            2 => {
                let outgoing = if self.rng.chance(50) {
                    "observe"
                } else {
                    "leave"
                };
                let mut payload = json!({"source_participant": format!("$p{actor}"), "target_participant": format!("$p{target}"), "retained_connid": retained, "outgoing": outgoing, "role_scope": "session"});
                let ready: Vec<(String, String)> = self
                    .prepared
                    .iter()
                    .filter(|entry| entry.0 == target)
                    .map(|entry| (entry.1.clone(), entry.2.clone()))
                    .collect();
                if let Some((candidate, preparation)) = self.rng.pick(&ready).cloned() {
                    payload["candidate_connid"] = json!(candidate);
                    payload["policy_ref"] = json!(format!("$record:{preparation}"));
                } else if caller != target {
                    payload["candidate_connid"] =
                        json!(self.distinct(target, &[own.as_str(), retained.as_str()]));
                }
                self.push(
                    actor,
                    Transport::Http,
                    "session.handoff",
                    payload,
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
            _ => {
                let candidate = self.distinct(actor, &[own.as_str(), retained.as_str()]);
                let payload = json!({"candidate_connid": candidate, "retained_connid": retained});
                self.push(
                    actor,
                    Transport::Http,
                    "connection.replace",
                    payload,
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
        }
    }
    fn control(&mut self, actor: usize) {
        let own = self.connection_of(actor);
        let stream = stream_name(&own);
        let operation = self.operation(actor);
        let revision = self.revision();
        let transport = if self.rng.chance(80) {
            Transport::Signed
        } else {
            Transport::Http
        };
        match self.rng.weighted(&[6, 2, 3, 3, 2, 2, 3, 2]) {
            0 => {
                let speaker = self.other(actor);
                let heard = stream_name(&self.connection_of(speaker));
                self.push(
                    actor,
                    transport,
                    "stream.subscribe",
                    json!({"subscriptions": [{"strm_id": heard}]}),
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
            1 => {
                let speaker = self.other(actor);
                let heard = stream_name(&self.connection_of(speaker));
                self.push(
                    actor,
                    transport,
                    "stream.unsubscribe",
                    json!({"strm_ids": [heard]}),
                    Some(own),
                    Some(operation),
                    revision,
                );
            }
            2 => self.push(
                actor,
                transport,
                "connection.update",
                json!({"action": "mute", "streams": [stream]}),
                Some(own),
                Some(operation),
                revision,
            ),
            3 => self.push(
                actor,
                transport,
                "connection.update",
                json!({"action": "unmute", "streams": [stream]}),
                Some(own),
                Some(operation),
                revision,
            ),
            4 => self.push(
                actor,
                transport,
                "connection.update",
                json!({"action": "hold", "details": {"direction": "inactive"}}),
                Some(own),
                Some(operation),
                revision,
            ),
            5 => self.push(
                actor,
                transport,
                "connection.update",
                json!({"action": "resume"}),
                Some(own),
                Some(operation),
                revision,
            ),
            6 => self.push(
                actor,
                transport,
                "connection.end",
                json!({"reason_code": 1000, "reason": "finished"}),
                Some(own),
                Some(operation),
                Rev::None,
            ),
            _ => self.push(
                actor,
                transport,
                "dtmf.send",
                json!({"digits": "5", "duration_ms": 100, "method": "rfc4733"}),
                Some(own),
                Some(operation),
                Rev::None,
            ),
        }
    }
    fn session(&mut self, actor: usize) {
        let operation = self.operation(actor);
        let revision = self.revision();
        let transport = if self.rng.chance(50) {
            Transport::Signed
        } else {
            Transport::Http
        };
        // Ending the Session makes the rest of a case dull: rare and late.
        if self.rng.chance(20) && self.steps.len() * 3 > self.planned * 2 {
            self.push(
                actor,
                transport,
                "session.end",
                json!({"reason_code": 1000, "reason": "done"}),
                None,
                Some(operation),
                revision,
            );
        } else {
            let payload = json!({"kind": "participant-leave", "details": {"participant_id": format!("$p{actor}")}});
            self.push(
                actor,
                transport,
                "session.update",
                payload,
                None,
                Some(operation),
                revision,
            );
        }
    }
    fn about_an_operation(&mut self, actor: usize) {
        let Some((owner, name, _)) = self.rng.pick(&self.operations).cloned() else {
            return self.connect(actor);
        };
        // Mostly the owner asks; sometimes a stranger to the operation.
        let asker = if self.rng.chance(80) { owner } else { actor };
        if self.rng.chance(50) {
            self.push(
                asker,
                Transport::Http,
                "operation.get",
                json!({"operation_id": name}),
                None,
                None,
                Rev::None,
            );
        } else {
            let operation = self.operation(asker);
            self.push(
                asker,
                Transport::Http,
                "operation.cancel",
                json!({"operation_id": name}),
                None,
                Some(operation),
                Rev::None,
            );
        }
    }
    /// The kill, half the time while the next command is in flight, and what
    /// the task asks of the successor: every used ID read again, some sent
    /// again exactly as before, and everybody connecting anew.
    fn kill(&mut self) {
        let racing = self.rng.chance(50);
        let after_ms = if racing { self.rng.below(250) } else { 0 };
        if let Some(prior) = self.steps.last_mut() {
            prior.with_next = false;
        }
        self.steps.push(Step {
            actor: 0,
            transport: Transport::Http,
            kind: KILL.into(),
            payload: json!({"after_ms": after_ms}),
            connection: None,
            operation: None,
            revision: Rev::None,
            with_next: racing,
        });
        if racing {
            let actor = self.rng.below(self.actors);
            if self.rng.chance(70) {
                self.movement(actor);
            } else {
                self.control(actor);
            }
            if let Some(raced) = self.steps.last_mut() {
                raced.with_next = false;
            }
        }
        let used = self.operations.clone();
        for (owner, name, first) in used {
            let Some(original) = self.steps.get(first).cloned() else {
                continue;
            };
            if !original.is_wire() {
                continue;
            }
            match self.rng.below(3) {
                0 => self.steps.push(Step {
                    with_next: false,
                    ..original
                }),
                1 => self.push(
                    owner,
                    Transport::Http,
                    "operation.get",
                    json!({"operation_id": name}),
                    None,
                    None,
                    Rev::None,
                ),
                _ => {}
            }
        }
        // The call again from nothing, as the people would redial it.
        self.start_call(true);
        self.probe();
    }
    /// A used operation ID again: the very same step, or another command.
    fn reuse(&mut self, actor: usize) {
        let Some((owner, name, first)) = self.rng.pick(&self.operations).cloned() else {
            return self.connect(actor);
        };
        let Some(original) = self.steps.get(first).cloned() else {
            return;
        };
        if original.is_wire() && self.rng.chance(40) {
            self.steps.push(Step {
                with_next: false,
                ..original
            });
            return;
        }
        let before = self.steps.len();
        match self.rng.below(3) {
            0 => self.movement(owner),
            1 => self.control(owner),
            _ => self.session(owner),
        }
        // Take back the fresh ID the builder made and put the used one.
        self.operations.pop();
        if let Some(step) = self.steps.get_mut(before) {
            if step.kind == original.kind && step.payload == original.payload {
                step.payload = json!({"reason_code": 1001, "reason": "another intent"});
                step.kind = "session.end".into();
                step.connection = None;
            }
            step.operation = Some(name);
        }
    }
}

pub fn generate(seed: u64, profile: &Profile) -> Case {
    let mut rng = Rng::new(seed);
    // An early case keeps one of four people outside the call for a while:
    // the Session is admitted but not yet active when the others move it.
    let early = profile.max_extras >= 2 && rng.chance(profile.early_movements);
    let extras = if early {
        2
    } else {
        rng.below(profile.max_extras + 1)
    };
    let floor = !early && rng.chance(profile.floor);
    let live = !early && (floor || rng.chance(profile.live_call));
    let consultants = usize::from(floor);
    let data = live && !floor && rng.chance(profile.data);
    let ordinary = 2 + extras;
    let actors = ordinary + consultants;
    let unscoped = if ordinary > 2 && !early && !floor && rng.chance(25) {
        vec![ordinary - 1]
    } else {
        vec![]
    };
    let mut picture = Picture {
        rng,
        actors,
        present: actors,
        planned: profile.steps,
        ordinary,
        connections: vec![Vec::new(); actors],
        operations: Vec::new(),
        consults: Vec::new(),
        prepared: Vec::new(),
        moved: Vec::new(),
        messages: 0,
        revoked: Vec::new(),
        next_operation: 0,
        steps: Vec::new(),
    };
    if early {
        picture.present = actors - 1;
        for actor in 0..picture.present {
            picture.connect(actor);
        }
        let waiting = picture.rng.below(picture.present);
        picture.prepare(waiting);
        for _ in 0..2 + picture.rng.below(3) {
            let actor = picture.rng.below(picture.present);
            picture.movement(actor);
            if let Some(step) = picture.steps.last_mut() {
                step.revision = Rev::Current;
                step.with_next = false;
            }
        }
        picture.present = actors;
        picture.connect(actors - 1);
    } else if live {
        // In one floor case out of four nobody talks before the handoff:
        // everybody is connected, yet the Session has not started.
        let talk = !(floor && picture.rng.chance(25));
        if data {
            let operation = picture.operation(0);
            picture.driver(0, DATA, json!({}), Some(operation));
        }
        picture.start_call(talk);
        if floor {
            let source = picture.rng.below(ordinary);
            picture.hand_over(source, ordinary, talk);
        } else if data {
            picture.data_in_a_call();
        } else if picture.rng.chance(profile.moves) {
            picture.move_in_a_call();
        }
    } else {
        for actor in 0..actors {
            if picture.rng.chance(85) {
                picture.connect(actor);
            }
        }
    }
    for actor in 0..actors {
        if !live && picture.rng.chance(70) && !picture.connections[actor].is_empty() {
            let own = picture.connections[actor][0].clone();
            let speaker = picture.other(actor);
            if let Some(heard) = picture.connections[speaker].first().cloned() {
                let operation = picture.operation(actor);
                picture.steps.push(Step {
                    actor,
                    transport: Transport::Signed,
                    kind: "stream.subscribe".into(),
                    payload: json!({"subscriptions": [{"strm_id": stream_name(&heard)}]}),
                    connection: Some(own),
                    operation: Some(operation),
                    revision: Rev::Current,
                    with_next: false,
                });
            }
        }
    }
    // The kill falls in the middle third, so there is a call to lose and
    // room to look at what the successor makes of it.
    let kill_at = profile.kill.then(|| {
        picture.steps.len().max(profile.steps / 3) + picture.rng.below(profile.steps / 3 + 1)
    });
    let mut killed = false;
    // A full journal: filled before anybody connects, or in the started call.
    let journal =
        (profile.full > 0 && !profile.kill && picture.rng.chance(profile.full)).then_some(600);
    if journal.is_some() {
        let at = if picture.rng.chance(50) {
            0
        } else {
            picture.steps.len()
        };
        let fill = Step {
            actor: 0,
            transport: Transport::Http,
            kind: FILL.into(),
            payload: Value::Null,
            connection: None,
            operation: None,
            revision: Rev::None,
            with_next: false,
        };
        picture.steps.insert(at, fill);
    }
    while picture.steps.len() < profile.steps {
        if kill_at.is_some_and(|at| picture.steps.len() >= at) && !killed {
            killed = true;
            picture.kill();
            continue;
        }
        let actor = picture.actor();
        let revoke = if profile.revocation && !profile.kill && picture.revoked.len() + 1 < actors {
            2
        } else {
            0
        };
        let relocate = if actor < ordinary && live { 4 } else { 0 };
        match picture
            .rng
            .weighted(&[10, 26, 22, 5, 10, 16, revoke, 8, 8, relocate])
        {
            9 => picture.relocate(actor),
            8 => picture.probe(),
            7 => picture.prepare(actor),
            0 => picture.connect(actor),
            1 => picture.movement(actor),
            2 => picture.control(actor),
            3 => picture.session(actor),
            4 => picture.about_an_operation(actor),
            5 => picture.reuse(actor),
            _ => {
                // The host stays, so the driver always has a reader.
                let actor = 1 + picture.rng.below(actors - 1);
                if !picture.revoked.contains(&actor) {
                    picture.revoked.push(actor);
                    picture.steps.push(Step {
                        actor,
                        transport: Transport::Http,
                        kind: REVOKE.into(),
                        payload: Value::Null,
                        connection: None,
                        operation: None,
                        revision: Rev::None,
                        with_next: false,
                    });
                    // Does the revoked person still hear the others?
                    let speaker = (actor + 1) % actors;
                    picture.talk(&[speaker], 700);
                }
            }
        }
    }
    if profile.kill && !killed {
        picture.kill();
    }
    if let Some(last) = picture.steps.last_mut() {
        last.with_next = false;
    }
    Case {
        format: FORMAT,
        seed,
        extras,
        consultants,
        unscoped,
        data,
        journal,
        steps: picture.steps,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_kill_case_kills_once_and_then_asks_again() {
        let profile = Profile {
            kill: true,
            ..Profile::default()
        };
        let (mut raced, mut replayed) = (0, 0);
        for seed in 0..50 {
            let case = generate(seed, &profile);
            let kills: Vec<usize> = case
                .steps
                .iter()
                .enumerate()
                .filter_map(|(at, step)| (step.kind == KILL).then_some(at))
                .collect();
            assert_eq!(kills.len(), 1, "seed {seed}");
            assert!(case.steps.iter().all(|step| step.kind != REVOKE));
            let after = &case.steps[kills[0] + 1..];
            assert!(after.iter().filter(|step| step.kind == CONNECT).count() >= 2 + case.extras);
            raced += usize::from(case.steps[kills[0]].with_next);
            replayed += usize::from(after.iter().any(|step| {
                step.is_wire()
                    && step.kind != "operation.get"
                    && case.steps[..kills[0]]
                        .iter()
                        .any(|prior| prior.operation == step.operation && prior.same_intent(step))
            }));
        }
        assert!(raced > 10 && raced < 40, "{raced}");
        assert!(replayed > 25, "{replayed}");
    }
    #[test]
    fn one_seed_gives_one_case_and_seeds_differ() {
        let profile = Profile::default();
        assert_eq!(generate(42, &profile), generate(42, &profile));
        assert_ne!(generate(42, &profile), generate(43, &profile));
    }
    #[test]
    fn a_hundred_seeds_reach_every_kind_of_step_and_mistake() {
        let profile = Profile::default();
        let mut kinds = std::collections::BTreeSet::new();
        let (mut reused, mut replayed, mut together, mut early) = (0, 0, 0, 0);
        for seed in 0..100 {
            let case = generate(seed, &profile);
            assert!(case.steps.len() >= profile.steps);
            assert!(case.steps.iter().all(|step| step.actor < case.actors()));
            assert!(!case.steps.last().expect("steps").with_next);
            if case.steps[..5]
                .iter()
                .any(|step| crate::oracle_movement(&step.kind))
            {
                early += 1;
            }
            for (index, step) in case.steps.iter().enumerate() {
                kinds.insert(step.kind.clone());
                together += usize::from(step.with_next);
                if let Some(first) = case.steps[..index].iter().find(|prior| {
                    prior.actor == step.actor
                        && prior.operation.is_some()
                        && prior.operation == step.operation
                }) {
                    if first.same_intent(step) {
                        replayed += 1
                    } else {
                        reused += 1
                    }
                }
            }
        }
        for kind in [
            PREPARE,
            CONNECT,
            REVOKE,
            "session.consult",
            "session.consult.return",
            "session.handoff",
            "connection.replace",
            "stream.subscribe",
            "stream.unsubscribe",
            "connection.update",
            "connection.end",
            "dtmf.send",
            "session.end",
            "session.update",
            "operation.get",
            "operation.cancel",
        ] {
            assert!(kinds.contains(kind), "no {kind} in a hundred seeds");
        }
        assert!(
            reused > 50 && replayed > 30 && together > 60 && early > 15,
            "{reused} {replayed} {together} {early}"
        );
    }
}
