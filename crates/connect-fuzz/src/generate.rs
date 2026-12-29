//! Seed to case. The generator keeps a loose picture of what it has asked for
//! (connections, operation IDs, who was revoked) so that most steps are
//! plausible, and spends a fixed share on deliberate mistakes: a used
//! operation ID with another command, an exact replay, wrong revisions,
//! movements before anybody is connected, other people's connections, and
//! two commands sent together.
use crate::case::{
    connection_name, stream_name, Case, Rev, Step, Transport, CONNECT, FORMAT, PREPARE, REVOKE,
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
}

impl Default for Profile {
    fn default() -> Self {
        Self {
            steps: 24,
            max_extras: 2,
            early_movements: 35,
            revocation: true,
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
    /// Connections each actor has asked for.
    connections: Vec<Vec<String>>,
    /// (actor, operation ID, index of the step that first used it).
    operations: Vec<(usize, String, usize)>,
    consults: Vec<String>,
    /// (actor, connection, operation) of handoff preparations asked for.
    prepared: Vec<(usize, String, String)>,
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
    let actors = 2 + extras;
    let unscoped = if actors > 2 && !early && rng.chance(25) {
        vec![actors - 1]
    } else {
        vec![]
    };
    let mut picture = Picture {
        rng,
        actors,
        present: actors,
        planned: profile.steps,
        connections: vec![Vec::new(); actors],
        operations: Vec::new(),
        consults: Vec::new(),
        prepared: Vec::new(),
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
    } else {
        // Most cases bring a call up first, so later steps meet a live call.
        for actor in 0..actors {
            if picture.rng.chance(85) {
                picture.connect(actor);
            }
        }
    }
    for actor in 0..actors {
        if picture.rng.chance(70) && !picture.connections[actor].is_empty() {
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
    while picture.steps.len() < profile.steps {
        let actor = picture.actor();
        let revoke = if profile.revocation && picture.revoked.len() + 1 < actors {
            2
        } else {
            0
        };
        match picture.rng.weighted(&[10, 26, 22, 5, 10, 16, revoke, 8]) {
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
                }
            }
        }
    }
    if let Some(last) = picture.steps.last_mut() {
        last.with_next = false;
    }
    Case {
        format: FORMAT,
        seed,
        extras,
        unscoped,
        steps: picture.steps,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            reused > 50 && replayed > 30 && together > 100 && early > 15,
            "{reused} {replayed} {together} {early}"
        );
    }
}
