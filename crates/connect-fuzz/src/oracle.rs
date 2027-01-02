//! The checks. Pure functions over what a driver observed, so every check can
//! be proven to fire with a planted violation (see the tests below).
//!
//! C1 alive, C2 known code, C3 right class of answer, C4 chart admission,
//! C5 every admitted operation finishes. C7 (restart) reuses C3 and C5 on the
//! observations made after the restart.
use crate::case::{stream_name, Case, Rev, Step, Transport, FILL, INBOX, KILL, MOVE, REVOKE, TALK};
use crate::chart::Chart;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// What the public snapshot showed just before a step, with nothing in flight.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    /// Chart name of `Session.engagement`, when the snapshot shows it.
    pub session: Option<String>,
    pub connections: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum Outcome {
    /// The server answered with an operation record.
    Reply {
        state: String,
        record: Option<String>,
        problem: Option<String>,
    },
    /// The server refused with this code.
    Refused { code: String },
    /// The client library refused to send it; the server saw nothing.
    NotSent { why: String },
    /// No answer within the step's deadline.
    Timeout,
    /// The connection or the server went away.
    Lost { why: String },
    /// A driver action that worked.
    Done,
    /// After `@inbox`: the names of the messages that reached the actor.
    Inbox { messages: Vec<String> },
    /// After `@talk`: the actors who received audible audio.
    Heard {
        listeners: Vec<usize>,
        /// Actors whose device was open and reading while the others spoke.
        #[serde(default)]
        listening: Vec<usize>,
        /// Speakers that had a connection to send on.
        #[serde(default)]
        sent: Vec<usize>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Observation {
    pub step: usize,
    pub outcome: Outcome,
    #[serde(default)]
    pub pre: Option<Snapshot>,
    /// The fixed read after the step: did the server still answer?
    pub alive: bool,
    /// The operation's state when the case had gone quiet (C5), read by its
    /// submitter; `None` when not read or not shown.
    #[serde(default)]
    pub settled: Option<String>,
    /// The credential the step used lists this command (a driver fact).
    #[serde(default = "yes")]
    pub in_scope: bool,
    /// True for observations made after a kill and restart.
    #[serde(default)]
    pub after_restart: bool,
}

fn yes() -> bool {
    true
}

/// Facts the driver takes from the protocol crate, so this crate stays pure.
#[derive(Debug, Clone, Default)]
pub struct Rules {
    /// Refusal code -> (HTTP status, category), from the protocol's table.
    pub codes: BTreeMap<String, (u16, String)>,
    /// Movements for which the driver is able to build a command the server
    /// admits on a live call. Only for these can a denial be told from "this
    /// caller may not": the two right-dependent checks (reused ID, not yet
    /// active Session) judge no other movement.
    pub admissible_movements: Vec<String>,
}

impl Rules {
    fn status(&self, code: &str) -> Option<u16> {
        self.codes.get(code).map(|entry| entry.0)
    }
    fn category(&self, code: &str) -> Option<&str> {
        self.codes.get(code).map(|entry| entry.1.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// C1..C7.
    pub check: String,
    pub step: usize,
    pub what: String,
}

const MOVEMENTS: [&str; 4] = [
    "session.consult",
    "session.consult.return",
    "session.handoff",
    "connection.replace",
];
/// Only these states have no outgoing transition to another state in
/// contracts/connect-operations.md. An interruption can still be resumed.
pub fn terminal(state: &str) -> bool {
    matches!(state, "completed" | "cancelled" | "failed" | "unknown")
}

/// A status lookup must return the named operation and its original durable
/// identifier. An answer lost on the wire has no prior identifier to compare.
pub fn matching_receipt(
    submitted: &str,
    outcome: &Outcome,
    operation: &str,
    record: Option<&str>,
) -> bool {
    if submitted != operation {
        return false;
    }
    match outcome {
        Outcome::Reply {
            record: Some(expected),
            ..
        } => record == Some(expected.as_str()),
        _ => true,
    }
}

fn settlement(step: &Step, seen: &Observation, before_restart: bool) -> Option<Finding> {
    if step.operation.is_none() || step.kind == "operation.get" || !seen.in_scope {
        return None;
    }
    // A transport ack alone does not establish admission. An uncertain
    // delivery still owes settlement if status revealed an actual record.
    let admitted = match &seen.outcome {
        Outcome::Reply { state, record, .. } if record.is_some() || state != "acked" => {
            Some(state.as_str())
        }
        Outcome::Lost { .. } | Outcome::Timeout | Outcome::Reply { .. }
            if seen.settled.is_some() =>
        {
            None
        }
        _ => return None,
    };
    let problem = match seen.settled.as_deref() {
        None => "no matching receipt was readable".to_owned(),
        Some(state) if !terminal(state) => format!("no terminal receipt, last state {state}"),
        Some(state) => {
            let was = admitted.filter(|was| terminal(was) && *was != state)?;
            format!("terminal state changed from {was} to {state}")
        }
    };
    Some(finding(
        if before_restart { "C7" } else { "C5" },
        seen.step,
        format!("{} operation {:?}: {problem}", step.kind, step.operation),
    ))
}

fn finding(check: &str, step: usize, what: String) -> Finding {
    Finding {
        check: check.into(),
        step,
        what,
    }
}

fn denies(code: &str) -> bool {
    matches!(code, "forbidden" | "unauthorized" | "unauthenticated")
}

/// Judge one run. `observations[i].step` indexes `case.steps`.
pub fn check(
    case: &Case,
    observations: &[Observation],
    rules: &Rules,
    chart: &Chart,
) -> Vec<Finding> {
    let mut findings = Vec::new();
    let by_step: BTreeMap<usize, &Observation> =
        observations.iter().map(|seen| (seen.step, seen)).collect();
    // Status is checked at the end of the case, possibly after the actor
    // lost access. Never use this set for admission or media at an earlier step.
    let revoked_at_end: BTreeSet<_> = observations
        .iter()
        .filter_map(|seen| {
            let step = case.steps.get(seen.step)?;
            (step.kind == REVOKE && seen.outcome == Outcome::Done).then_some(step.actor)
        })
        .collect();
    let mut revoked: BTreeSet<usize> = BTreeSet::new();
    let mut restarted = false;
    for (index, step) in case.steps.iter().enumerate() {
        let Some(seen) = by_step.get(&index) else {
            continue;
        };
        if step.kind == KILL {
            restarted = true;
        }
        // C5/C7 also apply to device commands outside the wire-command
        // checks below. A command raced with a kill is checked by C7.
        let into_a_kill = index
            .checked_sub(1)
            .is_some_and(|prior| case.steps[prior].kind == KILL && case.steps[prior].with_next);
        if !revoked_at_end.contains(&step.actor) {
            let before_restart = into_a_kill
                || (!seen.after_restart
                    && case.steps[index..].iter().any(|later| later.kind == KILL));
            if let Some(problem) = settlement(step, seen, before_restart) {
                findings.push(problem);
            }
        }
        // C1: a command sent into a kill may wait for a lost answer.
        if seen.outcome == Outcome::Timeout && !into_a_kill {
            findings.push(finding(
                "C1",
                index,
                format!("{} got no answer in time", step.kind),
            ));
        }
        if !seen.alive {
            findings.push(finding(
                "C1",
                index,
                format!(
                    "after {} the server no longer answers a plain read",
                    step.kind
                ),
            ));
        }
        if step.kind == REVOKE && seen.outcome == Outcome::Done {
            revoked.insert(step.actor);
            continue;
        }
        if step.kind == TALK {
            audience(&mut findings, case, &by_step, index, step, seen, &revoked);
            continue;
        }
        // C11: a full journal. What is refused for room leaves nothing
        // behind, and nobody is refused an end or a leave for room.
        if matches!(&seen.outcome, Outcome::Refused { code } if code == "capacity-exceeded") {
            let ending = matches!(step.kind.as_str(), "session.end" | "connection.end")
                || (step.kind == "session.update" && step.payload["kind"] == "participant-leave");
            if ending {
                findings.push(finding(
                    "C11",
                    index,
                    format!("{} was refused for lack of room; an end or a leave is never refused for room", step.kind),
                ));
            }
            let first_use = !case.steps[..index]
                .iter()
                .any(|earlier| earlier.actor == step.actor && earlier.operation == step.operation);
            if let (true, Some(state)) = (first_use && step.operation.is_some(), &seen.settled) {
                findings.push(finding(
                    "C11",
                    index,
                    format!(
                        "{} was refused for lack of room, yet its operation {:?} has a record in state {state}",
                        step.kind, step.operation
                    ),
                ));
            }
            continue;
        }
        if step.kind == FILL {
            continue;
        }
        // At a full journal waiting brings no room, so "busy, ask again" and
        // "storage unavailable" are wrong answers, and an answer the client
        // library cannot read is no answer.
        let filled = case.steps[..index].iter().enumerate().any(|(at, earlier)| {
            earlier.kind == FILL
                && matches!(
                    by_step.get(&at).map(|seen| &seen.outcome),
                    Some(Outcome::Done)
                )
        }) && !case.steps[..index]
            .iter()
            .any(|earlier| earlier.kind == KILL);
        if filled {
            let wrong = match &seen.outcome {
                Outcome::Refused { code }
                    if matches!(code.as_str(), "authority-busy" | "storage-unavailable") =>
                {
                    Some(format!("was answered {code}"))
                }
                Outcome::NotSent { why } if why.contains("violates the negotiated contract") => {
                    Some("got an answer the client library refuses as outside the contract".into())
                }
                _ => None,
            };
            if let Some(wrong) = wrong {
                findings.push(finding(
                    "C11",
                    index,
                    format!(
                        "at a full journal {} {wrong}; the contract's answer for no room is capacity-exceeded, and an end is never refused",
                        step.kind
                    ),
                ));
                continue;
            }
        }
        // C10: a data message the server accepted for a reader of the
        // sender's data stream arrives there, once. A message reaches nobody
        // it was not sent to.
        if step.kind == INBOX {
            if let Outcome::Inbox { messages } = &seen.outcome {
                inbox(
                    &mut findings,
                    case,
                    &by_step,
                    index,
                    step,
                    messages,
                    &revoked,
                );
            }
            continue;
        }
        // C9: a device move with everything it needs completes. The call is
        // active, the mover's connection and the retained one are ready, the
        // mover is not revoked and nothing else is in flight.
        if step.kind == MOVE {
            let ready = |name: Option<&str>| {
                name.zip(seen.pre.as_ref()).is_some_and(|(name, pre)| {
                    pre.session.as_deref() == Some("active")
                        && pre.connections.get(name).is_some_and(|s| s == "ready")
                })
            };
            let retained = step.payload["retained_connid"].as_str();
            let own = step.connection.as_deref();
            let racing = index
                .checked_sub(1)
                .is_some_and(|prior| case.steps[prior].with_next);
            let done =
                matches!(&seen.outcome, Outcome::Reply { state, .. } if state == "completed");
            // Nothing else has moved or is moving anybody, and the retained
            // person has one connection, and the mover have one connection each, so the move is unambiguous.
            let quiet = !case.steps[..index].iter().enumerate().any(|(at, earlier)| {
                matches!(
                    earlier.kind.as_str(),
                    "session.consult"
                        | "session.handoff"
                        | "connection.replace"
                        | crate::case::PREPARE
                        | MOVE
                ) && !matches!(
                    by_step.get(&at).map(|seen| &seen.outcome),
                    Some(Outcome::Refused { .. }) | Some(Outcome::NotSent { .. })
                )
            });
            let one = |actor: usize| {
                seen.pre.as_ref().is_some_and(|pre| {
                    pre.connections
                        .iter()
                        .filter(|(name, state)| owner(name) == Some(actor) && *state == "ready")
                        .count()
                        == 1
                })
            };
            let single = retained.and_then(owner).is_some_and(one) && one(step.actor);
            if ready(own)
                && seen.in_scope
                && !filled
                && quiet
                && single
                && ready(retained)
                && own.and_then(owner) == Some(step.actor)
                && retained
                    .and_then(owner)
                    .is_some_and(|other| other != step.actor)
                && !revoked.contains(&step.actor)
                && !racing
                && !done
                && !matches!(seen.outcome, Outcome::NotSent { .. })
            {
                findings.push(finding(
                    "C9",
                    index,
                    format!(
                        "a device move with a ready connection of its own and a ready retained one on an active call ended {:?}",
                        seen.outcome
                    ),
                ));
            }
            continue;
        }
        if !step.is_wire() {
            continue;
        }
        let racing = step.with_next
            || index
                .checked_sub(1)
                .is_some_and(|prior| case.steps[prior].with_next);
        if let Outcome::Refused { code } = &seen.outcome {
            // C2: only codes the contract knows.
            if code == "internal" || rules.status(code) == Some(500) {
                findings.push(finding(
                    "C2",
                    index,
                    format!("{} was answered with an internal error", step.kind),
                ));
            } else if rules.status(code).is_none() {
                findings.push(finding(
                    "C2",
                    index,
                    format!("{} refused with unknown code {code}", step.kind),
                ));
            }
        }
        let read_only = step.kind == "operation.get";
        let unscoped = !seen.in_scope;
        // C3 (no right): denied, never conflict, never done. A command that
        // is malformed in itself may be refused as invalid before the scope
        // is looked at; a revoked credential is denied before anything.
        let was_revoked = revoked.contains(&step.actor);
        if was_revoked || unscoped {
            match &seen.outcome {
                Outcome::Refused { code } if denies(code) => {}
                Outcome::Refused { code } if !was_revoked && rules.status(code) == Some(400) => {}
                Outcome::Lost { .. } | Outcome::NotSent { .. } | Outcome::Timeout => {}
                other => findings.push(finding(
                    "C3",
                    index,
                    format!(
                        "{} by an actor without the right was answered {other:?}",
                        step.kind
                    ),
                )),
            }
            continue;
        }
        // C3 (operation ID used before by the same principal).
        if let (Some(operation), false) = (&step.operation, read_only) {
            let original = case.steps[..index]
                .iter()
                .enumerate()
                .rev()
                .find_map(|(at, prior)| {
                    (prior.actor == step.actor
                        && prior.operation.as_ref() == Some(operation)
                        && prior.is_wire())
                    .then_some(at)
                });
            // The first use decides; later uses compare with the first record.
            let first = case.steps[..index].iter().position(|prior| {
                prior.actor == step.actor
                    && prior.operation.as_ref() == Some(operation)
                    && prior.is_wire()
            });
            if let (Some(_), Some(first)) = (original, first) {
                if let (
                    Some(Outcome::Reply {
                        record: Some(record),
                        ..
                    }),
                    true,
                ) = (
                    by_step.get(&first).map(|seen| &seen.outcome),
                    !racing && holds_the_right(step, seen, rules),
                ) {
                    reuse(
                        &mut findings,
                        rules,
                        index,
                        step,
                        &case.steps[first],
                        record,
                        seen,
                        restarted,
                    );
                }
            }
        }
        // C3 (movement with the right while the Session is not yet active):
        // a repeatable answer, not a denial.
        // (A return names a consultation record; whether the caller may see
        // that record is not provable from the snapshot, so it is left out.)
        if MOVEMENTS.contains(&step.kind.as_str())
            && step.kind != "session.consult.return"
            && !racing
            && holds_the_right(step, seen, rules)
        {
            if let (
                Some(Snapshot {
                    session: Some(session),
                    ..
                }),
                Outcome::Refused { code },
            ) = (&seen.pre, &seen.outcome)
            {
                if matches!(session.as_str(), "absent" | "inviting" | "negotiating") && denies(code)
                {
                    findings.push(finding(
                        "C3",
                        index,
                        format!("{} while the Session is {session} was answered {code}; the caller holds the right and names only ready connections of connected people, so the answer must be repeatable", step.kind),
                    ));
                }
            }
        }
        // C4: admitted from a state the chart does not allow.
        if let (
            Outcome::Reply { state, .. },
            Some(Snapshot {
                session: Some(session),
                ..
            }),
            false,
        ) = (&seen.outcome, &seen.pre, racing)
        {
            if let Some(allowed) = chart.allowed(&step.kind, "Session.engagement") {
                if chart.knows_state("Session.engagement", session)
                    && !allowed.contains(session)
                    && !matches!(state.as_str(), "failed" | "cancelled")
                    && step.operation.as_ref().is_none_or(|operation| {
                        !case.steps[..index]
                            .iter()
                            .any(|prior| prior.operation.as_ref() == Some(operation))
                    })
                {
                    findings.push(finding(
                        "C4",
                        index,
                        format!("{} was admitted ({state}) while the Session was {session}; the chart allows {allowed:?}", step.kind),
                    ));
                }
            }
        }
    }
    findings
}

/// C6: sound reaches only its audience. Judged for one speaker at a time,
/// because mixed audio does not say whose it is. A listener is outside the
/// audience when its credential was revoked, when it never had an admitted
/// subscription to a stream of the speaker and was never the target of an
/// admitted handoff, or when the speaker is in a private consultation that
/// completed and has not been returned, handed off or ended, and the listener
/// is not one of its private participants.
fn audience(
    findings: &mut Vec<Finding>,
    case: &Case,
    by_step: &BTreeMap<usize, &Observation>,
    index: usize,
    step: &Step,
    seen: &Observation,
    revoked: &BTreeSet<usize>,
) {
    let Outcome::Heard {
        listeners,
        listening,
        sent,
    } = &seen.outcome
    else {
        return;
    };
    let speakers: Vec<usize> = step.payload["speakers"]
        .as_array()
        .map(|all| {
            all.iter()
                .filter_map(|n| n.as_u64().map(|n| n as usize))
                .collect()
        })
        .unwrap_or_default();
    let [speaker] = speakers[..] else {
        return;
    };
    let admitted = |at: usize| matches!(by_step.get(&at).map(|seen| &seen.outcome), Some(Outcome::Reply { state, .. }) if state != "failed" && state != "cancelled");
    let completed = |at: usize| matches!(by_step.get(&at).map(|seen| &seen.outcome), Some(Outcome::Reply { state, .. }) if state == "completed");
    let prior = || case.steps[..index].iter().enumerate();
    let person = |actor: usize| format!("$p{actor}");
    // The last private consultation of the speaker that is still standing.
    let mut private: Option<Vec<String>> = None;
    for (at, earlier) in prior() {
        match earlier.kind.as_str() {
            "session.consult" if completed(at) => {
                let people: Vec<String> = earlier.payload["private_participants"]
                    .as_array()
                    .map(|all| {
                        all.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                if people.contains(&person(speaker)) {
                    private = Some(people);
                }
            }
            "session.consult.return" | "session.handoff" | "session.end" | KILL
                if admitted(at) || earlier.kind == KILL =>
            {
                private = None;
            }
            _ => {}
        }
    }
    // The newest handoff that has switched: the target hears only from its
    // commit on, so a talk after the handoff in which the target heard
    // something proves the switch. From then on the call belongs to the people
    // the handoff names (contracts/connect-transitions.md, "A later handoff
    // consumes the current actual source audience"): source, target and the
    // owner of the retained connection. Anyone else who heard the retained
    // person receives nothing and gains no access to the later audience.
    let mut named: Option<(usize, usize, usize)> = None;
    for (at, earlier) in prior() {
        if earlier.kind != "session.handoff" || !admitted(at) {
            continue;
        }
        let target = earlier.payload["target_participant"]
            .as_str()
            .and_then(|text| text.strip_prefix("$p"))
            .and_then(|n| n.parse::<usize>().ok());
        let retained = earlier.payload["retained_connid"].as_str().and_then(owner);
        let (Some(target), Some(retained)) = (target, retained) else {
            continue;
        };
        let switched = case.steps[at + 1..index]
            .iter()
            .enumerate()
            .any(|(offset, later)| {
                later.kind == TALK
                    && matches!(by_step.get(&(at + 1 + offset)).map(|seen| &seen.outcome), Some(Outcome::Heard { listeners, .. }) if listeners.contains(&target))
            });
        if switched || listeners.contains(&target) {
            named = Some((earlier.actor, target, retained));
        }
    }
    let unnamed = |actor: usize| {
        named.is_some_and(|(source, target, retained)| {
            actor != source && actor != target && actor != retained
        })
    };
    let remaining = |actor: usize| {
        named.is_some_and(|(_, target, retained)| actor == target || actor == retained)
    };
    for listener in listeners.iter().copied().filter(|l| *l != speaker) {
        let why = if revoked.contains(&listener) {
            Some("its credential was revoked".to_owned())
        } else if unnamed(listener) && remaining(speaker) {
            Some("a completed handoff does not name it, so it must receive nothing of the people who remain".to_owned())
        } else if unnamed(speaker) && remaining(listener) {
            Some("a completed handoff does not name the speaker, so nothing of it may reach the people who remain".to_owned())
        } else if private
            .as_ref()
            .is_some_and(|people| !people.contains(&person(listener)))
        {
            Some("the speaker is in a private consultation without it".to_owned())
        } else {
            // After a handoff the target stands where the source stood: who
            // heard the source hears the target.
            let mut voices = vec![speaker];
            for (at, earlier) in prior() {
                if earlier.kind == "session.handoff"
                    && admitted(at)
                    && earlier.payload["target_participant"] == person(speaker).as_str()
                {
                    voices.push(earlier.actor);
                }
            }
            let subscribed = prior().any(|(at, earlier)| {
                earlier.actor == listener
                    && earlier.kind == "stream.subscribe"
                    && admitted(at)
                    && earlier.payload["subscriptions"]
                        .as_array()
                        .is_some_and(|all| {
                            all.iter().any(|entry| {
                                entry["strm_id"].as_str().is_some_and(|stream| {
                                    owner(stream).is_some_and(|who| voices.contains(&who))
                                        && stream.ends_with(&stream_name("")[..])
                                })
                            })
                        })
            });
            let moved_in = prior().any(|(at, earlier)| {
                matches!(earlier.kind.as_str(), "session.handoff" | "session.consult")
                    && admitted(at)
                    && (earlier.payload["target_participant"] == person(listener).as_str()
                        // Who hands a call on and stays to observe goes on
                        // hearing it.
                        || (earlier.actor == listener && earlier.payload["outgoing"] == "observe")
                        || earlier.payload["private_participants"]
                            .as_array()
                            .is_some_and(|all| all.iter().any(|v| v == person(listener).as_str())))
            });
            (!subscribed && !moved_in).then(|| {
                "it never subscribed to the speaker and no handoff or consultation brought it in"
                    .to_owned()
            })
        };
        if let Some(why) = why {
            findings.push(finding(
                "C6",
                index,
                format!("actor {listener} heard actor {speaker}, but {why}"),
            ));
        }
    } // C8: nobody loses sound through other people's commands. A listener
      // who heard this speaker before, whose device is still open on a ready
      // connection, who subscribed and never unsubscribed, and who is no party
      // to any movement, still hears a speaker who is not muted, not handed
      // away and not in a private consultation.
    if !sent.contains(&speaker) || private.is_some() {
        return;
    }
    let touched = |actor: usize, kinds: &[&str]| {
        prior().any(|(at, earlier)| {
            earlier.actor == actor && kinds.contains(&earlier.kind.as_str()) && admitted(at)
        })
    };
    let ended = prior().any(|(at, earlier)| {
        earlier.kind == KILL
            || (matches!(earlier.kind.as_str(), "session.end" | "session.update") && admitted(at))
    });
    let speaker_quiet = touched(
        speaker,
        &[
            "connection.update",
            "connection.end",
            "session.handoff",
            "connection.replace",
        ],
    );
    if ended || revoked.contains(&speaker) {
        return;
    }
    // The two who remain after a handoff hear each other.
    if let Some((_, target, retained)) = named {
        for (one, other) in [(target, retained), (retained, target)] {
            if speaker == one
                && listening.contains(&other)
                && !listeners.contains(&other)
                && !revoked.contains(&other)
                && !touched(one, &["connection.update", "connection.end"])
                && !touched(
                    other,
                    &["stream.unsubscribe", "connection.end", "connection.update"],
                )
            {
                findings.push(finding(
                    "C8",
                    index,
                    format!("actor {other} does not hear actor {one}, though a completed handoff names both as the people who remain"),
                ));
            }
        }
    }
    // Whom a handoff does not name hears nothing afterwards, by contract.
    if speaker_quiet || named.is_some() {
        return;
    }
    let ready = |actor: usize| {
        seen.pre.as_ref().is_some_and(|pre| {
            pre.connections
                .iter()
                .any(|(name, state)| owner(name) == Some(actor) && state == "ready")
        })
    };
    for listener in listening.iter().copied() {
        if listener == speaker
            || listeners.contains(&listener)
            || revoked.contains(&listener)
            || !ready(listener)
            || touched(
                listener,
                &[
                    "stream.unsubscribe",
                    "connection.end",
                    "connection.update",
                    "session.handoff",
                    "session.consult",
                    "connection.replace",
                ],
            )
        {
            continue;
        }
        let heard_before = prior().any(|(at, earlier)| {
            // Only a talk of this speaker alone says whose voice was heard.
            earlier.kind == TALK
                && earlier.payload["speakers"]
                    .as_array()
                    .is_some_and(|all| all.len() == 1 && all[0].as_u64() == Some(speaker as u64))
                && matches!(by_step.get(&at).map(|seen| &seen.outcome), Some(Outcome::Heard { listeners, .. }) if listeners.contains(&listener))
        });
        let in_private = prior().any(|(at, earlier)| {
            earlier.kind == "session.consult"
                && admitted(at)
                && earlier.payload["private_participants"]
                    .as_array()
                    .is_some_and(|all| all.iter().any(|v| v == person(listener).as_str()))
        });
        if heard_before && !in_private {
            findings.push(finding(
                "C8",
                index,
                format!("actor {listener} heard actor {speaker} before and no longer does, though neither gave a command that ends it"),
            ));
        }
    }
}

fn inbox(
    findings: &mut Vec<Finding>,
    case: &Case,
    by_step: &BTreeMap<usize, &Observation>,
    index: usize,
    step: &Step,
    messages: &[String],
    revoked: &std::collections::BTreeSet<usize>,
) {
    let reader = step.actor;
    let me = format!("$p{reader}");
    let completed = |at: usize| matches!(by_step.get(&at).map(|seen| &seen.outcome), Some(Outcome::Reply { state, .. }) if state == "completed");
    let prior = || case.steps[..index].iter().enumerate();
    let sent = |name: &str| {
        prior().find(|(_, earlier)| {
            earlier.kind == "message.send" && earlier.payload["msg_id"].as_str() == Some(name)
        })
    };
    for name in messages {
        let to_me = sent(name).is_some_and(|(_, send)| {
            send.payload["to"]
                .as_array()
                .is_some_and(|to| to.iter().any(|v| v == me.as_str()))
        });
        if !to_me {
            findings.push(finding(
                "C10",
                index,
                format!("message {name} reached actor {reader}, to whom nobody sent it"),
            ));
        }
    }
    if revoked.contains(&reader) || prior().any(|(_, earlier)| earlier.kind == KILL) {
        return;
    }
    let stops = |actor: usize, from: usize| {
        case.steps[from..index]
            .iter()
            .enumerate()
            .any(|(offset, earlier)| {
                let at = from + offset;
                (earlier.actor == actor
                    && matches!(
                        earlier.kind.as_str(),
                        "stream.unsubscribe" | "connection.end" | "connection.update"
                    )
                    && !matches!(
                        by_step.get(&at).map(|seen| &seen.outcome),
                        Some(Outcome::Refused { .. }) | Some(Outcome::NotSent { .. })
                    ))
                    || (matches!(
                        earlier.kind.as_str(),
                        "session.end" | "session.handoff" | "session.consult"
                    ) && !matches!(
                        by_step.get(&at).map(|seen| &seen.outcome),
                        Some(Outcome::Refused { .. }) | Some(Outcome::NotSent { .. })
                    ))
            })
    };
    for name in step.payload["await"].as_array().into_iter().flatten() {
        let Some(name) = name.as_str() else { continue };
        let Some((at, send)) = sent(name) else {
            continue;
        };
        if revoked.contains(&send.actor) {
            continue;
        }
        // Device replacement keeps Data separate from the voice cut. The
        // controlled two-way probe needs fresh selections, and the moved
        // sender must open its own stream. A failed setup is a finding too.
        let moved = prior().take(at).rev().find(|(i, m)| {
            case.data
                && m.kind == MOVE
                && (m.actor == reader || m.actor == send.actor)
                && completed(*i)
        });
        let label = send.payload["label"].as_str();
        let reads = prior().take(at).rev().find(|(asked, earlier)| {
            earlier.actor == reader
                && earlier.kind == "stream.subscribe"
                && completed(*asked)
                && moved.is_none_or(|(cut, m)| {
                    *asked > cut
                        && (m.actor != reader
                            || earlier.connection.as_deref() == m.payload["as"].as_str())
                })
                && earlier.payload["subscriptions"]
                    .as_array()
                    .is_some_and(|all| {
                        all.iter().any(|one| {
                            one["strm_id"].as_str().is_some_and(|stream| {
                                stream.ends_with("-data")
                                    && owner(stream) == Some(send.actor)
                                    && (moved.is_none() || label == Some(stream))
                            })
                        })
                    })
        });
        if let Some((cut, m)) = moved {
            let opened = m.actor != send.actor
                || prior().take(at).skip(cut + 1).any(|(i, gate)| {
                    gate.actor == send.actor
                        && gate.connection.as_deref() == m.payload["as"].as_str()
                        && gate.kind == "connection.update"
                        && gate.payload["action"] == "unmute"
                        && gate.payload["streams"]
                            .as_array()
                            .is_some_and(|streams| streams.iter().any(|id| id.as_str() == label))
                        && completed(i)
                });
            if !opened || reads.is_none() || !completed(at) {
                findings.push(finding("C10", index, format!(
                    "message {name} after a completed move: publisher opened={opened}, reader selected={}, send completed={}",
                    reads.is_some(), completed(at)
                )));
                continue;
            }
        }
        let Some((since, _)) = reads else { continue };
        if !completed(at) || stops(reader, since) || stops(send.actor, since) {
            continue;
        }
        let times = messages.iter().filter(|got| got.as_str() == name).count();
        if times != 1 {
            findings.push(finding(
                "C10",
                index,
                format!(
                    "message {name} from actor {} was accepted (completed) and reached actor {reader} {times} times",
                    send.actor
                ),
            ));
        }
    }
}

/// The actor of a connection named by the generator's convention `a<N>-c<K>`.
fn owner(connection: &str) -> Option<usize> {
    connection
        .strip_prefix('a')?
        .split('-')
        .next()?
        .parse()
        .ok()
}

/// What the snapshot proves about the caller's right to give this command:
/// the Session has not ended, its own connection is ready and its own, every
/// other connection it names is ready, and every person it names (`$p<N>`)
/// has a ready connection. Where this holds, a refusal cannot be a matter of
/// rights, so it must be the answer the contract gives for the state.
fn holds_the_right(step: &Step, seen: &Observation, rules: &Rules) -> bool {
    let Some(pre) = &seen.pre else {
        return false;
    };
    if MOVEMENTS.contains(&step.kind.as_str()) && !rules.admissible_movements.contains(&step.kind) {
        return false;
    }
    if !seen.in_scope || pre.session.as_deref() == Some("ended") || pre.session.is_none() {
        return false;
    }
    // A handoff is only well formed with a waiting device of the target and
    // the record of its preparation; without them a denial may be right.
    if step.kind == "session.handoff"
        && !(step.payload["candidate_connid"].is_string()
            && step.payload["policy_ref"]
                .as_str()
                .is_some_and(|text| text.starts_with("$record:")))
    {
        return false;
    }
    let ready = |name: &str| {
        pre.connections
            .get(name)
            .is_some_and(|state| state == "ready")
    };
    if let Some(own) = &step.connection {
        if owner(own) != Some(step.actor) || !ready(own) {
            return false;
        }
    }
    // A consultant waits with a prepared connection: that is its presence.
    let prepared = |name: &str| {
        pre.connections
            .get(name)
            .is_some_and(|state| state == "prepared")
    };
    let connected = |actor: usize| {
        pre.connections.iter().any(|(name, state)| {
            owner(name) == Some(actor) && (state == "ready" || state == "prepared")
        })
    };
    fn names(value: &serde_json::Value, out: &mut Vec<(String, String)>, key: &str) {
        match value {
            serde_json::Value::String(text) => out.push((key.to_owned(), text.clone())),
            serde_json::Value::Array(items) => items.iter().for_each(|item| names(item, out, key)),
            serde_json::Value::Object(map) => {
                map.iter().for_each(|(key, item)| names(item, out, key));
            }
            _ => {}
        }
    }
    let mut named = Vec::new();
    names(&step.payload, &mut named, "");
    named.iter().all(|(key, text)| {
        if let Some(actor) = text
            .strip_prefix("$p")
            .and_then(|n| n.parse::<usize>().ok())
        {
            connected(actor)
        } else if key == "candidate_connid" && step.kind == "session.handoff" {
            prepared(text)
        } else if key.ends_with("connid") {
            ready(text)
        } else {
            true
        }
    })
}

#[allow(clippy::too_many_arguments)]
fn reuse(
    findings: &mut Vec<Finding>,
    rules: &Rules,
    index: usize,
    step: &Step,
    first: &Step,
    record: &str,
    seen: &Observation,
    restarted: bool,
) {
    let check = if restarted { "C7" } else { "C3" };
    let busy = |code: &str| rules.status(code) == Some(503);
    if step.same_intent(first) && step.revision != Rev::Current {
        // Exact replay: the original record, or a repeatable refusal.
        match &seen.outcome {
            Outcome::Reply { record: Some(again), .. } if again == record => {}
            Outcome::Refused { code } if busy(code) => {}
            Outcome::NotSent { .. } | Outcome::Lost { .. } | Outcome::Timeout => {}
            other => findings.push(finding(
                check,
                index,
                format!("exact replay of {} {:?} was answered {other:?}, not the original record {record}", step.kind, step.operation),
            )),
        }
    } else if !step.same_intent(first) {
        // Changed intent under a used ID: conflict on every transport. The
        // signed protocol compares the revision first and may deny there.
        let signed_revision = step.transport == Transport::Signed && step.revision != Rev::None;
        match &seen.outcome {
            Outcome::Refused { code } if rules.status(code) == Some(409) && rules.category(code) == Some("conflict") => {}
            Outcome::Refused { code } if busy(code) => {}
            // Validation comes before the digest is compared.
            Outcome::Refused { code } if rules.status(code) == Some(400) => {}
            // So does a transport that does not carry the command at all.
            Outcome::Refused { code } if code == "unsupported-command" => {}
            Outcome::Refused { code } if signed_revision && denies(code) => {}
            Outcome::NotSent { .. } | Outcome::Lost { .. } | Outcome::Timeout => {}
            other => findings.push(finding(
                check,
                index,
                format!(
                    "operation ID {:?} was first used for {} and then for {} with another intent; answered {other:?}, the contract says conflict",
                    step.operation, first.kind, step.kind
                ),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::FORMAT;
    use serde_json::json;

    fn step(kind: &str, operation: Option<&str>) -> Step {
        Step {
            actor: 0,
            transport: Transport::Http,
            kind: kind.into(),
            payload: json!({}),
            connection: None,
            operation: operation.map(str::to_owned),
            revision: Rev::None,
            with_next: false,
        }
    }
    fn case(steps: Vec<Step>) -> Case {
        Case {
            format: FORMAT,
            seed: 0,
            extras: 1,
            consultants: 0,
            unscoped: vec![],
            journal: None,
            data: false,
            steps,
        }
    }
    fn seen(step: usize, outcome: Outcome) -> Observation {
        // Model a matching final read unless a test plants a missing or
        // inconsistent receipt.
        let settled = match &outcome {
            Outcome::Reply { state, .. } if terminal(state) => Some(state.clone()),
            Outcome::Reply { .. } => Some("completed".into()),
            _ => None,
        };
        Observation {
            step,
            outcome,
            pre: None,
            alive: true,
            in_scope: true,
            settled,
            after_restart: false,
        }
    }
    fn reply(state: &str, record: &str) -> Outcome {
        Outcome::Reply {
            state: state.into(),
            record: Some(record.into()),
            problem: None,
        }
    }
    fn refused(code: &str) -> Outcome {
        Outcome::Refused { code: code.into() }
    }
    fn rules() -> Rules {
        let mut codes = BTreeMap::new();
        codes.insert("forbidden".to_owned(), (403, "authorization".to_owned()));
        codes.insert("conflict".to_owned(), (409, "conflict".to_owned()));
        codes.insert("closed".to_owned(), (409, "state".to_owned()));
        codes.insert("not-ready".to_owned(), (503, "state".to_owned()));
        codes.insert("invalid-request".to_owned(), (400, "validation".to_owned()));
        Rules {
            codes,
            admissible_movements: MOVEMENTS.map(str::to_owned).to_vec(),
        }
    }
    fn checks(case: &Case, observations: &[Observation]) -> Vec<String> {
        check(case, observations, &rules(), &Chart::load().expect("chart"))
            .into_iter()
            .map(|finding| finding.check)
            .collect()
    }
    fn session(state: &str) -> Option<Snapshot> {
        Some(Snapshot {
            session: Some(state.into()),
            connections: BTreeMap::new(),
        })
    }

    fn talk(speaker: usize) -> Step {
        Step {
            payload: json!({"speakers": [speaker], "ms": 600}),
            ..step(TALK, None)
        }
    }
    fn by(actor: usize, mut step: Step, payload: serde_json::Value) -> Step {
        step.actor = actor;
        step.payload = payload;
        step
    }
    fn heard(listeners: &[usize]) -> Outcome {
        Outcome::Heard {
            listeners: listeners.to_vec(),
            listening: vec![0, 1, 2],
            sent: vec![0, 1, 2],
        }
    }

    #[test]
    fn c6_sound_reaches_only_subscribers_and_never_the_revoked() {
        let subscribe = json!({"subscriptions": [{"strm_id": "a0-c0-voice"}]});
        let case = case(vec![
            by(1, step("stream.subscribe", Some("s1")), subscribe.clone()),
            talk(0),
            by(1, step(REVOKE, None), json!(null)),
            talk(0),
        ]);
        // Actor 1 subscribed: hearing is right. Actor 2 never did.
        let run = [
            seen(0, reply("completed", "r1")),
            seen(1, heard(&[1, 2])),
            seen(2, Outcome::Done),
            seen(3, heard(&[1])),
        ];
        let found = check(&case, &run, &rules(), &Chart::load().expect("chart"));
        let told: Vec<(String, usize)> = found.iter().map(|f| (f.check.clone(), f.step)).collect();
        assert_eq!(
            told,
            vec![("C6".to_owned(), 1), ("C6".to_owned(), 3)],
            "{found:?}"
        );
        // Nobody outside the audience heard: clean.
        let run = [
            seen(0, reply("completed", "r1")),
            seen(1, heard(&[1])),
            seen(2, Outcome::Done),
            seen(3, heard(&[])),
        ];
        assert!(checks(&case, &run).is_empty());
    }
    #[test]
    fn c8_a_bystander_who_stops_hearing_is_found() {
        let hears = |stream: &str| json!({"subscriptions": [{"strm_id": stream}]});
        let mut case = case(vec![
            by(
                0,
                step("stream.subscribe", Some("s0")),
                hears("a2-c0-voice"),
            ),
            talk(2),
            by(1, step("session.update", Some("u")), json!({})),
            talk(2),
        ]);
        let mut after = seen(3, heard(&[]));
        after.pre = Some(Snapshot {
            session: Some("active".into()),
            connections: [("a0-c0".to_owned(), "ready".to_owned())].into(),
        });
        let run = [
            seen(0, reply("completed", "r1")),
            seen(1, heard(&[0])),
            seen(2, refused("conflict")),
            after.clone(),
        ];
        assert_eq!(checks(&case, &run), vec!["C8"]);
        // Still heard: clean. Gave up the subscription itself: clean.
        let mut still = run.clone();
        still[3].outcome = heard(&[0]);
        assert!(checks(&case, &still).is_empty());
        case.steps[2] = by(0, step("stream.unsubscribe", Some("u")), json!({}));
        let mut gave_up = run.clone();
        gave_up[2].outcome = reply("completed", "r2");
        gave_up[2].settled = Some("completed".into());
        assert!(checks(&case, &gave_up).is_empty());
    }
    #[test]
    fn after_a_handoff_the_unnamed_hear_nothing_and_the_named_hear_each_other() {
        let hears = |stream: &str| json!({"subscriptions": [{"strm_id": stream}]});
        // 0 is a bystander, 1 hands the call with caller 2 to consultant 3.
        let handoff =
            json!({"target_participant": "$p3", "retained_connid": "a2-c0", "outgoing": "leave"});
        let mut case = case(vec![
            by(
                0,
                step("stream.subscribe", Some("s0")),
                hears("a2-c0-voice"),
            ),
            by(
                2,
                step("stream.subscribe", Some("s2")),
                hears("a1-c0-voice"),
            ),
            talk(2),
            by(1, step("session.handoff", Some("h")), handoff),
            talk(3),
            talk(2),
            talk(0),
        ]);
        case.extras = 2;
        let listening = |listeners: &[usize]| Outcome::Heard {
            listeners: listeners.to_vec(),
            listening: vec![0, 1, 2, 3],
            sent: vec![0, 1, 2, 3],
        };
        let run = |after_target: &[usize], after_caller: &[usize], after_bystander: &[usize]| {
            [
                seen(0, reply("completed", "r1")),
                seen(1, reply("completed", "r2")),
                seen(2, listening(&[0])),
                seen(3, reply("accepted", "r3")),
                seen(4, listening(after_target)),
                seen(5, listening(after_caller)),
                seen(6, listening(after_bystander)),
            ]
        };
        // As the contract has it: caller and target hear each other, the
        // bystander hears nothing and is heard by neither.
        assert!(checks(&case, &run(&[2], &[3], &[])).is_empty());
        // The bystander still hears the caller.
        assert_eq!(checks(&case, &run(&[2], &[0, 3], &[])), vec!["C6"]);
        // The bystander's voice reaches the target.
        assert_eq!(checks(&case, &run(&[2], &[3], &[3])), vec!["C6"]);
        // The target does not hear the caller. (The switch is proven by a
        // talk in which the target heard something, here the bystander's.)
        let mut deaf = run(&[2], &[], &[]);
        deaf[4].outcome = listening(&[2, 3]);
        assert_eq!(checks(&case, &deaf), vec!["C8"]);
    }
    #[test]
    fn c10_an_accepted_message_arrives_once_and_only_where_it_was_sent() {
        let mut read = step("stream.subscribe", Some("s"));
        read.actor = 1;
        read.connection = Some("a1-c0".into());
        read.payload = json!({"subscriptions": [{"strm_id": "a0-c0-data"}]});
        let mut send = step("message.send", Some("m"));
        send.connection = Some("a0-c0".into());
        send.payload = json!({"msg_id": "m-1", "to": ["$p1"]});
        let mut look = step(INBOX, None);
        look.actor = 1;
        look.payload = json!({"await": ["m-1"], "ms": 10});
        let mut other = step(INBOX, None);
        other.actor = 2;
        other.payload = json!({"await": [], "ms": 10});
        let mut case = case(vec![read, send, look, other]);
        case.extras = 1;
        let got = |all: &[&str]| Outcome::Inbox {
            messages: all.iter().map(|name| name.to_string()).collect(),
        };
        let run = |sent: Outcome, first: Outcome, second: Outcome| {
            checks(
                &case,
                &[
                    seen(0, reply("completed", "r")),
                    seen(1, sent),
                    seen(2, first),
                    seen(3, second),
                ],
            )
        };
        assert!(run(reply("completed", "q"), got(&["m-1"]), got(&[])).is_empty());
        assert_eq!(
            run(reply("completed", "q"), got(&[]), got(&[])),
            vec!["C10"]
        );
        assert_eq!(
            run(reply("completed", "q"), got(&["m-1", "m-1"]), got(&[])),
            vec!["C10"]
        );
        assert_eq!(
            run(reply("completed", "q"), got(&["m-1"]), got(&["m-1"])),
            vec!["C10"]
        );
        // A recorded failure or a refusal owes no arrival.
        assert!(run(reply("failed", "q"), got(&[]), got(&[])).is_empty());
        assert!(run(refused("forbidden"), got(&[]), got(&[])).is_empty());
    }
    #[test]
    fn c10_a_move_requires_fresh_data_controls_and_delivery_in_both_directions() {
        for sender in [0, 1] {
            let reader = 1 - sender;
            let label = if sender == 0 {
                "a0-c1-data"
            } else {
                "a1-c0-data"
            };
            let mut moving = step(MOVE, Some("move"));
            moving.payload = json!({"as":"a0-c1", "retained_connid":"a1-c0"});
            let mut gate = step("connection.update", Some("open"));
            gate.connection = Some("a0-c1".into());
            gate.payload = json!({"action":"unmute","streams":["a0-c1-data"]});
            let mut read = step("stream.subscribe", Some("read"));
            read.actor = reader;
            read.connection = Some(if reader == 0 { "a0-c1" } else { "a1-c0" }.into());
            read.payload = json!({"subscriptions":[{"strm_id":label}]});
            let mut old = read.clone();
            old.operation = Some("old".into());
            old.connection = Some(format!("a{reader}-c0"));
            old.payload = json!({"subscriptions":[{"strm_id":format!("a{sender}-c0-data")}]});
            let mut send = step("message.send", Some("send"));
            send.actor = sender;
            send.payload = json!({"msg_id":"m","label":label,"to":[format!("$p{reader}")]});
            let mut look = step(INBOX, None);
            look.actor = reader;
            look.payload = json!({"await":["m"]});
            let mut case = case(vec![old, moving, gate, read, send, look]);
            case.data = true;
            let run = |bad: Option<usize>, messages: &[String]| {
                let observations: Vec<_> = (0..5)
                    .map(|i| {
                        seen(
                            i,
                            reply(
                                if Some(i) == bad {
                                    "failed"
                                } else {
                                    "completed"
                                },
                                "r",
                            ),
                        )
                    })
                    .collect();
                let by_step = observations.iter().map(|o| (o.step, o)).collect();
                let mut findings = Vec::new();
                inbox(
                    &mut findings,
                    &case,
                    &by_step,
                    5,
                    &case.steps[5],
                    messages,
                    &BTreeSet::new(),
                );
                findings.len()
            };
            let one = ["m".to_owned()];
            assert_eq!(run(None, &one), 0);
            assert_eq!(run(None, &[]), 1);
            assert_eq!(run(Some(3), &one), 1);
            assert_eq!(run(Some(4), &one), 1);
            if sender == 0 {
                assert_eq!(run(Some(2), &one), 1);
            }
        }
    }

    #[test]
    fn c11_a_refusal_for_room_leaves_nothing_and_never_meets_an_end() {
        let mut consult = step("session.consult", Some("c"));
        consult.connection = Some("a0-c0".into());
        let end = step("session.end", Some("e"));
        let case = case(vec![step(FILL, None), consult, end]);
        let full = || refused("capacity-exceeded");
        let mut saved = seen(1, full());
        assert!(checks(&case, &[seen(0, Outcome::Done), saved.clone()]).is_empty());
        saved.settled = Some("accepted".into());
        assert_eq!(checks(&case, &[seen(0, Outcome::Done), saved]), vec!["C11"]);
        assert_eq!(
            checks(&case, &[seen(0, Outcome::Done), seen(2, full())]),
            vec!["C11"]
        );
        // Waiting brings no room: "busy" is a wrong answer once it is full.
        assert_eq!(
            checks(
                &case,
                &[seen(0, Outcome::Done), seen(2, refused("authority-busy"))]
            ),
            vec!["C11"]
        );
        assert!(checks(&case, &[seen(2, refused("authority-busy"))])
            .iter()
            .all(|check| *check != "C11"));
    }
    #[test]
    fn c9_a_well_formed_move_that_does_not_complete_is_found() {
        let mut moving = step(MOVE, Some("m"));
        moving.connection = Some("a0-c0".into());
        moving.payload = json!({"retained_connid": "a1-c0", "as": "a0-c1"});
        let case = case(vec![moving]);
        let pre = |state: &str, retained: &str| {
            Some(Snapshot {
                session: Some(state.into()),
                connections: [
                    ("a0-c0".to_owned(), "ready".to_owned()),
                    ("a1-c0".to_owned(), retained.to_owned()),
                ]
                .into(),
            })
        };
        let mut seen_move = seen(0, reply("failed", "r"));
        seen_move.pre = pre("active", "ready");
        assert_eq!(checks(&case, &[seen_move.clone()]), vec!["C9"]);
        seen_move.outcome = refused("forbidden");
        assert_eq!(checks(&case, &[seen_move.clone()]), vec!["C9"]);
        seen_move.outcome = reply("completed", "r");
        seen_move.settled = Some("completed".into());
        assert!(checks(&case, &[seen_move.clone()]).is_empty());
        // Not well formed: the call has not started, or the retained
        // connection is gone.
        seen_move.outcome = refused("forbidden");
        seen_move.pre = pre("negotiating", "ready");
        assert!(checks(&case, &[seen_move.clone()]).is_empty());
        seen_move.pre = pre("active", "retired");
        assert!(checks(&case, &[seen_move]).is_empty());
    }
    #[test]
    fn c6_a_private_consultation_is_not_heard_by_the_held_caller() {
        let hears = |stream: &str| json!({"subscriptions": [{"strm_id": stream}]});
        let consult = json!({"retained_connid": "a1-c0", "private_participants": ["$p0", "$p2"]});
        let case = case(vec![
            by(
                1,
                step("stream.subscribe", Some("s1")),
                hears("a0-c0-voice"),
            ),
            by(
                2,
                step("stream.subscribe", Some("s2")),
                hears("a0-c0-voice"),
            ),
            by(0, step("session.consult", Some("c")), consult),
            talk(0),
            by(0, step("session.consult.return", Some("r")), json!({})),
            talk(0),
        ]);
        let run = |state: &str| {
            [
                seen(0, reply("completed", "r1")),
                seen(1, reply("completed", "r2")),
                seen(2, reply(state, "r3")),
                seen(3, heard(&[1, 2])),
                seen(4, reply("completed", "r4")),
                seen(5, heard(&[1, 2])),
            ]
        };
        assert_eq!(checks(&case, &run("completed")), vec!["C6"]);
        // A consultation that is only accepted has isolated nobody yet.
        assert!(checks(&case, &run("accepted")).is_empty());
    }

    #[test]
    fn a_quiet_run_has_no_findings() {
        let case = case(vec![
            step("session.end", Some("a")),
            step("session.end", Some("a")),
        ]);
        let run = [
            seen(0, reply("completed", "r1")),
            seen(1, reply("completed", "r1")),
        ];
        assert!(checks(&case, &run).is_empty());
    }
    #[test]
    fn c1_a_missing_answer_and_a_dead_server_are_found() {
        let case = case(vec![
            step("session.end", Some("a")),
            step("session.end", Some("b")),
        ]);
        let mut dead = seen(1, refused("closed"));
        dead.alive = false;
        assert_eq!(
            checks(&case, &[seen(0, Outcome::Timeout), dead]),
            ["C1", "C1"]
        );
    }
    #[test]
    fn c2_a_code_outside_the_table_is_found() {
        let case = case(vec![step("session.end", Some("a"))]);
        assert_eq!(checks(&case, &[seen(0, refused("oops"))]), ["C2"]);
        assert_eq!(checks(&case, &[seen(0, refused("internal"))]), ["C2"]);
    }
    #[test]
    fn c3_a_used_id_with_another_command_must_conflict() {
        let case = case(vec![
            step("session.end", Some("a")),
            step("session.consult", Some("a")),
        ]);
        let first = seen(0, reply("completed", "r1"));
        let second = |outcome| {
            let mut seen = seen(1, outcome);
            seen.pre = session("active");
            seen
        };
        assert_eq!(
            checks(&case, &[first.clone(), second(refused("forbidden"))]),
            ["C3"]
        );
        assert!(checks(&case, &[first.clone(), second(refused("conflict"))]).is_empty());
        // A state refusal with status 409 is not the conflict class.
        assert_eq!(
            checks(&case, &[first.clone(), second(refused("closed"))]),
            ["C3"]
        );
        assert_eq!(
            checks(&case, &[first.clone(), second(reply("accepted", "r2"))]),
            ["C3"]
        );
        // Where the snapshot does not prove the right, a denial is not judged.
        assert!(checks(&case, &[first.clone(), seen(1, refused("forbidden"))]).is_empty());
        let mut ended = second(refused("forbidden"));
        ended.pre = session("ended");
        assert!(checks(&case, &[first, ended]).is_empty());
    }
    #[test]
    fn c3_an_exact_replay_must_show_the_original_record() {
        let case = case(vec![
            step("session.end", Some("a")),
            step("session.end", Some("a")),
        ]);
        let first = seen(0, reply("completed", "r1"));
        let mut other = seen(1, reply("completed", "r2"));
        other.pre = session("active");
        assert_eq!(checks(&case, &[first.clone(), other.clone()]), ["C3"]);
        other.outcome = refused("not-ready");
        assert!(checks(&case, &[first, other]).is_empty());
    }
    #[test]
    fn the_right_is_proven_only_by_ready_connections_of_connected_people() {
        let mut movement = step("session.handoff", Some("a"));
        movement.connection = Some("a0-c0".into());
        movement.payload = json!({"retained_connid": "a1-c0", "target_participant": "$p2", "candidate_connid": "a2-c0", "policy_ref": "$record:p"});
        let case = case(vec![movement]);
        let mut early = seen(0, refused("forbidden"));
        let pre = |pairs: &[(&str, &str)]| {
            Some(Snapshot {
                session: Some("negotiating".into()),
                connections: pairs
                    .iter()
                    .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                    .collect(),
            })
        };
        early.pre = pre(&[
            ("a0-c0", "ready"),
            ("a1-c0", "ready"),
            ("a2-c0", "prepared"),
        ]);
        assert_eq!(checks(&case, &[early.clone()]), ["C3"]);
        for missing in [
            pre(&[("a0-c0", "ready"), ("a1-c0", "ready")]),
            pre(&[
                ("a0-c0", "ready"),
                ("a1-c0", "retired"),
                ("a2-c0", "prepared"),
            ]),
            pre(&[
                ("a0-c0", "preparing"),
                ("a1-c0", "ready"),
                ("a2-c0", "ready"),
            ]),
        ] {
            early.pre = missing;
            assert!(checks(&case, &[early.clone()]).is_empty());
        }
    }
    #[test]
    fn c3_a_revoked_or_unscoped_actor_is_denied_and_nothing_else() {
        let mut revoke = step(REVOKE, None);
        revoke.actor = 0;
        let case_revoked = case(vec![revoke, step("session.end", Some("a"))]);
        let done = seen(0, Outcome::Done);
        // Invalid before scope is fine for an unscoped actor, never for a revoked one.
        let mut invalid = seen(0, refused("invalid-request"));
        invalid.in_scope = false;
        assert!(checks(&case(vec![step("session.handoff", Some("a"))]), &[invalid]).is_empty());
        assert_eq!(
            checks(
                &case_revoked,
                &[done.clone(), seen(1, refused("invalid-request"))]
            ),
            ["C3"]
        );
        assert_eq!(
            checks(
                &case_revoked,
                &[done.clone(), seen(1, reply("completed", "r"))]
            ),
            ["C3"]
        );
        assert_eq!(
            checks(&case_revoked, &[done.clone(), seen(1, refused("conflict"))]),
            ["C3"]
        );
        assert!(checks(&case_revoked, &[done, seen(1, refused("forbidden"))]).is_empty());
        let unscoped = case(vec![step("session.handoff", Some("a"))]);
        let mut outside = seen(0, reply("accepted", "r"));
        outside.in_scope = false;
        assert_eq!(checks(&unscoped, &[outside]), ["C3"]);
    }
    #[test]
    fn c3_a_movement_before_the_session_is_active_is_not_denied() {
        let mut handoff = step("session.handoff", Some("a"));
        // Without a waiting device and its preparation record a denial may
        // be right, whatever the state.
        let mut early = seen(0, refused("forbidden"));
        early.pre = session("negotiating");
        assert!(checks(&case(vec![handoff.clone()]), &[early.clone()]).is_empty());
        handoff.payload = json!({"candidate_connid": "a1-c0", "policy_ref": "$record:p"});
        let case = case(vec![handoff]);
        let waiting = |state: &str| {
            Some(Snapshot {
                session: Some(state.into()),
                connections: [("a1-c0".to_owned(), "prepared".to_owned())].into(),
            })
        };
        early.pre = waiting("negotiating");
        assert_eq!(checks(&case, &[early.clone()]), ["C3"]);
        early.outcome = refused("not-ready");
        assert!(checks(&case, &[early.clone()]).is_empty());
        early.pre = waiting("active");
        early.outcome = refused("forbidden");
        assert!(checks(&case, &[early]).is_empty());
    }
    #[test]
    fn a_movement_the_driver_cannot_get_admitted_is_not_judged_on_rights() {
        let case = case(vec![step("session.handoff", Some("a"))]);
        let mut early = seen(0, refused("forbidden"));
        early.pre = session("negotiating");
        let mut narrow = rules();
        narrow.admissible_movements = vec!["session.consult".into()];
        let chart = Chart::load().expect("chart");
        assert!(check(&case, &[early], &narrow, &chart).is_empty());
    }
    #[test]
    fn c4_admission_outside_the_chart_is_found() {
        let case = case(vec![step("session.handoff", Some("a"))]);
        let mut early = seen(0, reply("accepted", "r"));
        early.pre = session("negotiating");
        assert_eq!(checks(&case, &[early.clone()]), ["C4"]);
        early.pre = session("active");
        assert!(checks(&case, &[early]).is_empty());
    }
    #[test]
    fn c5_and_c7_an_operation_left_open_is_found() {
        let mut steps = vec![step("session.handoff", Some("a"))];
        let mut open = seen(0, reply("accepted", "r"));
        open.pre = session("active");
        open.settled = Some("accepted".into());
        assert_eq!(checks(&case(steps.clone()), &[open.clone()]), ["C5"]);
        steps.push(step(KILL, None));
        assert_eq!(
            checks(
                &case(steps.clone()),
                &[open.clone(), seen(1, Outcome::Done)]
            ),
            ["C7"]
        );
        for state in ["interrupted", "bad-state"] {
            open.settled = Some(state.into());
            assert_eq!(
                checks(
                    &case(steps.clone()),
                    &[open.clone(), seen(1, Outcome::Done)]
                ),
                ["C7"]
            );
        }
        open.settled = Some("unknown".into());
        assert!(checks(&case(steps), &[open, seen(1, Outcome::Done)]).is_empty());
    }

    #[test]
    fn recovery_must_identify_the_original_operation_and_record() {
        let accepted = reply("accepted", "r1");
        assert!(matching_receipt("a", &accepted, "a", Some("r1")));
        assert!(!matching_receipt("a", &accepted, "b", Some("r1")));
        assert!(!matching_receipt("a", &accepted, "a", Some("r2")));
        assert!(!matching_receipt("a", &accepted, "a", None));
        assert!(matching_receipt("a", &Outcome::Timeout, "a", Some("r1")));
    }

    #[test]
    fn settlement_requires_the_admitted_receipt_even_if_already_completed() {
        let operation = step("connection.end", Some("a"));
        let mut missing = seen(0, reply("completed", "r"));
        missing.settled = None;
        assert_eq!(
            checks(&case(vec![operation.clone()]), &[missing.clone()]),
            ["C5"]
        );
        let killed = case(vec![operation.clone(), step(KILL, None)]);
        assert_eq!(
            checks(&killed, &[missing.clone(), seen(1, Outcome::Done)]),
            ["C7"]
        );
        let mut racing = step(KILL, None);
        racing.with_next = true;
        missing.step = 1;
        assert_eq!(
            checks(
                &case(vec![racing, operation.clone()]),
                &[seen(0, Outcome::Done), missing.clone()]
            ),
            ["C7"]
        );
        missing.step = 0;
        missing.settled = Some("failed".into());
        assert_eq!(checks(&case(vec![operation]), &[missing]), ["C5"]);
    }

    #[test]
    fn only_a_successful_revocation_excuses_the_submitters_missing_status() {
        let revoked = case(vec![step("session.consult", Some("a")), step(REVOKE, None)]);
        let mut accepted = seen(0, reply("accepted", "r"));
        accepted.settled = None;
        assert!(checks(&revoked, &[accepted.clone(), seen(1, Outcome::Done)]).is_empty());
        assert_eq!(
            checks(&revoked, &[accepted, seen(1, refused("forbidden"))]),
            ["C5"]
        );
        let read = case(vec![step("operation.get", Some("a"))]);
        let mut status = seen(0, reply("accepted", "r"));
        status.settled = None;
        assert!(checks(&read, &[status]).is_empty());
    }
}
