//! The checks. Pure functions over what a driver observed, so every check can
//! be proven to fire with a planted violation (see the tests below).
//!
//! C1 alive, C2 known code, C3 right class of answer, C4 chart admission,
//! C5 every admitted operation finishes. C7 (restart) reuses C3 and C5 on the
//! observations made after the restart.
use crate::case::{Case, Rev, Step, Transport, KILL, REVOKE};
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
const OPEN_STATES: [&str; 4] = ["accepted", "preparing", "ready", "committing"];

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
    let mut revoked: BTreeSet<usize> = BTreeSet::new();
    let mut restarted = false;
    for (index, step) in case.steps.iter().enumerate() {
        let Some(seen) = by_step.get(&index) else {
            continue;
        };
        if step.kind == KILL {
            restarted = true;
        }
        // C1: the server answers, and goes on answering.
        if seen.outcome == Outcome::Timeout {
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
        // C5: nothing admitted stays open.
        if let Some(settled) = &seen.settled {
            if OPEN_STATES.contains(&settled.as_str()) {
                let killed_later = case.steps[index..].iter().any(|later| later.kind == KILL);
                let check = if killed_later && !seen.after_restart {
                    "C7"
                } else {
                    "C5"
                };
                findings.push(finding(
                    check,
                    index,
                    format!(
                        "{} operation {:?} is still {settled} after the Session ended and the case went quiet",
                        step.kind, step.operation
                    ),
                ));
            }
        }
    }
    findings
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
    let connected = |actor: usize| {
        pre.connections
            .iter()
            .any(|(name, state)| owner(name) == Some(actor) && state == "ready")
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
            extras: 0,
            unscoped: vec![],
            steps,
        }
    }
    fn seen(step: usize, outcome: Outcome) -> Observation {
        Observation {
            step,
            outcome,
            pre: None,
            alive: true,
            in_scope: true,
            settled: None,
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
            step("session.handoff", Some("a")),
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
        movement.payload = json!({"retained_connid": "a1-c0", "target_participant": "$p2"});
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
        early.pre = pre(&[("a0-c0", "ready"), ("a1-c0", "ready"), ("a2-c0", "ready")]);
        assert_eq!(checks(&case, &[early.clone()]), ["C3"]);
        for missing in [
            pre(&[("a0-c0", "ready"), ("a1-c0", "ready")]),
            pre(&[("a0-c0", "ready"), ("a1-c0", "retired"), ("a2-c0", "ready")]),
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
        let case = case(vec![step("session.handoff", Some("a"))]);
        let mut early = seen(0, refused("forbidden"));
        early.pre = session("negotiating");
        assert_eq!(checks(&case, &[early.clone()]), ["C3"]);
        early.outcome = refused("not-ready");
        assert!(checks(&case, &[early.clone()]).is_empty());
        early.pre = session("active");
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
        open.settled = Some("interrupted".into());
        assert!(checks(&case(steps), &[open, seen(1, Outcome::Done)]).is_empty());
    }
}
