//! The typed steps decide exactly as the string interpreter and its compiled
//! tables do.
use crate::{production_model, Model, Outcome, Value, ValueType, Values, RUNTIME_EXCLUDED_ROWS};
use std::collections::BTreeMap;

/// A valid payload for the event: one well-typed value per declared field.
fn arguments(event: crate::EventId) -> Values {
    event
        .definition()
        .fields
        .iter()
        .map(|f| {
            let value = match f.ty {
                ValueType::Bool => Value::Bool(false),
                ValueType::U64 => Value::U64(0),
                ValueType::Token => Value::Token("t".into()),
                ValueType::TokenSet => Value::TokenSet(vec!["t".into()]),
            };
            (f.name.to_owned(), value)
        })
        .collect()
}

fn interpreter_state(model: &Model, names: &[(&str, &str)]) -> crate::State {
    model
        .state_with(
            names
                .iter()
                .map(|(r, s)| ((*r).to_owned(), (*s).to_owned()))
                .collect::<BTreeMap<_, _>>(),
        )
        .expect("generated names are chart names")
}

/// Small typed domains, enough to make every finite-grammar guard both true
/// and false: equality needs two values, `<` and `>=` need three.
fn domain(ty: ValueType) -> Vec<Value> {
    let t = |s: &str| s.to_owned();
    match ty {
        ValueType::Bool => vec![Value::Bool(false), Value::Bool(true)],
        ValueType::U64 => vec![Value::U64(0), Value::U64(1), Value::U64(2)],
        ValueType::Token => vec![Value::Token(t("a")), Value::Token(t("b"))],
        ValueType::TokenSet => vec![
            Value::TokenSet(vec![t("a")]),
            Value::TokenSet(vec![t("b")]),
            Value::TokenSet(vec![t("a"), t("b")]),
        ],
    }
}

/// Event arguments and facts for one row, with the guards they make false.
pub(super) struct Binding {
    args: Values,
    facts: Values,
    falses: Vec<&'static str>,
}

/// Every assignment of `fields` over their domains (a guard has at most two
/// operands, so at most nine), applied on top of `args` and `facts`.
fn variants(
    fields: &[(bool, &'static str, ValueType)],
    args: &Values,
    facts: &Values,
) -> Vec<(Values, Values)> {
    let domains: Vec<Vec<Value>> = fields.iter().map(|f| domain(f.2)).collect();
    let total: usize = domains.iter().map(Vec::len).product();
    (0..total)
        .map(|mut n| {
            let (mut a, mut f) = (args.clone(), facts.clone());
            for (field, values) in fields.iter().zip(&domains) {
                let target = if field.0 { &mut f } else { &mut a };
                target.insert(field.1.to_owned(), values[n % values.len()].clone());
                n /= values.len();
            }
            (a, f)
        })
        .collect()
}

/// For a row: one binding where every guard passes, and for each guard `i`
/// one where guards before `i` pass and `i` fails. Built directly rather than
/// by enumerating every combination: first an all-pass witness, choosing each
/// guard's still-free operands from small typed domains so that it passes
/// with the earlier choices fixed; then, for each guard, the witness with only
/// that guard's operands varied until it fails while every earlier guard still
/// passes. Each guard is evaluated with the interpreter's own `evaluate`, and
/// a slot without a witness fails the test.
pub(super) fn bindings(event: crate::EventId, row: &crate::compiler::Transition) -> Vec<Binding> {
    use crate::compiler::Operand;
    let definition = event.definition();
    // (is_fact, name, type) of a guard's operands.
    let operands = |guard: &crate::compiler::Guard| -> Vec<(bool, &'static str, ValueType)> {
        std::iter::once(&guard.left)
            .chain(guard.right.as_ref())
            .map(|operand| match operand {
                Operand::Event(f) => (false, f.name, f.ty),
                Operand::Fact(f) => (true, f.name, f.ty),
            })
            .collect()
    };
    let evaluate = |g: &crate::compiler::Guard, args: &Values, facts: &Values| {
        crate::evaluate(g, definition.name, args, facts).expect(row.id)
    };
    // All-pass witness.
    let (mut args, mut facts) = (arguments(event), Values::new());
    let mut assigned: Vec<(bool, &'static str)> = Vec::new();
    for guard in row.guards {
        let free: Vec<_> = operands(guard)
            .into_iter()
            .filter(|f| !assigned.contains(&(f.0, f.1)))
            .collect();
        let (a, f) = variants(&free, &args, &facts)
            .into_iter()
            .find(|(a, f)| evaluate(guard, a, f))
            .unwrap_or_else(|| panic!("{}: guard {} cannot pass", row.id, guard.name));
        (args, facts) = (a, f);
        assigned.extend(free.iter().map(|f| (f.0, f.1)));
    }
    let binding = |args: Values, facts: Values| {
        let falses = row
            .guards
            .iter()
            .filter(|g| !evaluate(g, &args, &facts))
            .map(|g| g.name)
            .collect();
        Binding {
            args,
            facts,
            falses,
        }
    };
    let pass = binding(args.clone(), facts.clone());
    assert!(pass.falses.is_empty(), "{}: no all-pass witness", row.id);
    // Slot 0 = all guards pass, slot i + 1 = guard i is the first to fail.
    let mut found = vec![pass];
    for (i, guard) in row.guards.iter().enumerate() {
        let (a, f) = variants(&operands(guard), &args, &facts)
            .into_iter()
            .find(|(a, f)| {
                !evaluate(guard, a, f) && row.guards[..i].iter().all(|g| evaluate(g, a, f))
            })
            .unwrap_or_else(|| panic!("{}: no binding for outcome slot {}", row.id, i + 1));
        found.push(binding(a, f));
    }
    found
}

macro_rules! check_group {
    ($group:ident) => {
        check_group!($group, super::$group::step)
    };
    // `$step` is the group's step function, or a deliberately broken one in
    // the mutant tests below.
    ($group:ident, $step:expr) => {{
        use super::$group::{Event, Script, State};
        use super::Refusal;
        let model = production_model();
        let mut cases = 0u64;
        let mut fact_transitions = 0u64;
        let mut covered = std::collections::BTreeSet::new();
        // Every event in every combination of the regions its rows read or
        // write. The group's other regions take no part in row selection and
        // are copied unchanged. Rather than their product, each is stepped
        // through every one of its states in turn while the rest stay at a
        // background (every region initial, or every region at its last
        // state), so a step that depends on any single value of an untouched
        // region is caught; the next-state check below proves they pass
        // through.
        // Where a row matches, run it under a binding that passes every guard
        // and one that fails each guard in turn, and require the interpreter
        // and the typed step to agree on the row, its effects, the next state
        // and the rejected guard, from every source state of the row.
        let states_of = |region: &str| -> &'static [&'static str] {
            model
                .regions
                .iter()
                .find(|r| r.name == region)
                .expect("group region")
                .states
        };
        let last = super::$group::REGIONS
            .iter()
            .fold(State::default(), |state, region| {
                let states = states_of(region);
                state
                    .with(region, states[states.len() - 1])
                    .expect("chart state")
            });
        for &event in Event::ALL {
            let definition = event.id().definition();
            let rows: Vec<Vec<Binding>> = definition
                .rows
                .iter()
                .map(|row| bindings(event.id(), row))
                .collect();
            let args = arguments(event.id());
            let mut touched: Vec<&'static str> = Vec::new();
            for row in definition.rows {
                for region in row
                    .from
                    .iter()
                    .map(|s| s.region)
                    .chain(row.assign.iter().map(|a| a.region))
                {
                    if !touched.contains(&region) {
                        touched.push(region);
                    }
                }
            }
            let mut seen = std::collections::HashSet::new();
            let mut states = Vec::new();
            let untouched: Vec<&'static str> = super::$group::REGIONS
                .iter()
                .copied()
                .filter(|region| !touched.contains(region))
                .collect();
            let mut backgrounds = Vec::new();
            for base in [State::default(), last] {
                backgrounds.push(base);
                for region in &untouched {
                    for value in states_of(region) {
                        backgrounds.push(base.with(region, value).expect("chart state"));
                    }
                }
            }
            for background in backgrounds {
                let mut partial = vec![background];
                for region in &touched {
                    partial = partial
                        .iter()
                        .flat_map(|state| {
                            states_of(region)
                                .iter()
                                .map(move |value| state.with(region, value).expect("chart state"))
                        })
                        .collect();
                }
                states.extend(partial.into_iter().filter(|state| seen.insert(*state)));
            }
            for state in states {
                let names = state.names();
                let reference = interpreter_state(model, &names);
                // The typed steps are runtime groups: superseded or history-only rows are
                // never selected, as in `Model::decide_runtime`.
                let matched = definition.rows.iter().position(|row| {
                    !RUNTIME_EXCLUDED_ROWS.contains(&row.id)
                        && row.from.iter().all(|source| {
                            reference
                                .get(source.region)
                                .is_some_and(|s| source.states.contains(&s))
                        })
                });
                let Some(index) = matched else {
                    let interpreted = model
                        .decide_runtime(&reference, event.id(), &args, &Values::new())
                        .expect("no guard runs out of state");
                    assert_eq!(
                        interpreted.outcome,
                        Outcome::OutOfState,
                        "{event:?} {names:?}"
                    );
                    assert_eq!($step(state, event, &Script(&[])), Err(Refusal::OutOfState));
                    cases += 1;
                    continue;
                };
                let row = &definition.rows[index];
                covered.insert(row.id);
                for binding in &rows[index] {
                    let interpreted = model
                        .decide_runtime(&reference, event.id(), &binding.args, &binding.facts)
                        .unwrap_or_else(|e| panic!("{}: {e}", row.id));
                    let typed = $step(state, event, &Script(&binding.falses));
                    cases += 1;
                    match (interpreted.outcome, typed) {
                        (Outcome::Transition(id), Ok((next, step))) => {
                            fact_transitions += u64::from(!binding.facts.is_empty());
                            assert_eq!(id, row.id, "{names:?}");
                            assert_eq!(step.id, row.id, "{names:?}");
                            assert_eq!(step.effects, row.emit, "{}", row.id);
                            assert_eq!(interpreted.effects, step.effects.to_vec());
                            for (region, value) in next.names() {
                                assert_eq!(
                                    interpreted.state.get(region),
                                    Some(value),
                                    "{}",
                                    row.id
                                );
                            }
                            for a in row.assign {
                                assert!(next.names().contains(&(a.region, a.state)), "{}", row.id);
                            }
                        }
                        (Outcome::GuardRejected(a), Err(Refusal::GuardRejected(b))) => {
                            assert_eq!(a, b, "{} {names:?}", row.id)
                        }
                        other => panic!("{} {names:?}: {other:?}", row.id),
                    }
                }
                // Guard i and every later one fail: the step must stop at i,
                // so both the set and the order of guards are the table's.
                let guards: Vec<&'static str> = row.guards.iter().map(|g| g.name).collect();
                for (i, guard) in guards.iter().enumerate() {
                    assert_eq!(
                        $step(state, event, &Script(&guards[i..])),
                        Err(Refusal::GuardRejected(guard)),
                        "{} {names:?}",
                        row.id
                    );
                }
            }
            // Every runtime row of the event is reached from some state of the group.
            for row in definition
                .rows
                .iter()
                .filter(|row| !RUNTIME_EXCLUDED_ROWS.contains(&row.id))
            {
                assert!(covered.contains(row.id), "row {} never matched", row.id);
            }
        }
        (cases, fact_transitions, covered)
    }};
}

#[test]
fn typed_steps_decide_as_the_interpreter_and_the_compiled_tables() {
    let (mut total, mut with_facts) = (0u64, 0u64);
    let mut groups = 0;
    let mut covered = std::collections::BTreeSet::new();
    macro_rules! run {
        ($group:ident) => {
            let (cases, facts, rows) = check_group!($group);
            total += cases;
            with_facts += facts;
            covered.extend(rows);
            groups += 1;
        };
    }
    for_each_group!(run);
    assert!(groups >= 10, "groups: {groups}");
    // Every runtime row of the chart was taken under passing guards and
    // refused under each failing guard, and every row whose guards read a
    // fact was taken at least once because supplied facts passed.
    let model = production_model();
    let runtime: std::collections::BTreeSet<&str> = crate::EventId::ALL
        .iter()
        .flat_map(|&event| model.runtime_group(event))
        .collect();
    assert_eq!(covered, runtime);
    let fact_rows = crate::EventId::ALL
        .iter()
        .flat_map(|event| event.definition().rows)
        .filter(|row| !RUNTIME_EXCLUDED_ROWS.contains(&row.id))
        .filter(|row| {
            row.guards.iter().any(|g| {
                std::iter::once(&g.left)
                    .chain(g.right.as_ref())
                    .any(|o| matches!(o, crate::compiler::Operand::Fact(_)))
            })
        })
        .count() as u64;
    assert!(
        with_facts >= fact_rows,
        "fact-gated transitions: {with_facts} < {fact_rows}"
    );
    eprintln!(
        "typed conformance: {groups} groups, {total} cases, {with_facts} fact-gated transitions"
    );
}

#[test]
fn every_region_and_row_belongs_to_exactly_one_group() {
    let model = production_model();
    let mut regions: Vec<&str> = Vec::new();
    macro_rules! collect {
        ($group:ident) => {
            regions.extend(super::$group::REGIONS);
        };
    }
    for_each_group!(collect);
    regions.sort();
    let mut chart: Vec<&str> = model.regions.iter().map(|r| r.name).collect();
    chart.sort();
    assert_eq!(regions, chart);
}

#[test]
fn typed_steps_leave_out_every_excluded_row() {
    let mut events = std::collections::BTreeSet::new();
    let mut steps = 0u64;
    macro_rules! check {
        ($group:ident) => {{
            use super::$group::{step, Event, Script, State};
            for &event in Event::ALL {
                events.insert(event.id().id());
                for state in State::all() {
                    // Every guard passes: any row the step can select, it does.
                    if let Ok((_, taken)) = step(state, event, &Script(&[])) {
                        steps += 1;
                        assert!(
                            !RUNTIME_EXCLUDED_ROWS.contains(&taken.id),
                            "typed step selects {}",
                            taken.id
                        );
                    }
                }
            }
        }};
    }
    for_each_group!(check);
    assert!(steps > 0);
    // An event whose rows are all superseded has no typed input at all.
    for &event in crate::EventId::ALL {
        let rows = event.definition().rows;
        let runtime = rows
            .iter()
            .any(|row| !RUNTIME_EXCLUDED_ROWS.contains(&row.id));
        assert_eq!(events.contains(event.id()), runtime, "{}", event.id());
    }
    for gone in ["operation.reconcile", "effect-deadline", "move.not-applied"] {
        let id = crate::EventId::parse(gone).expect("a v2 event the chart defines");
        if id
            .definition()
            .rows
            .iter()
            .all(|r| RUNTIME_EXCLUDED_ROWS.contains(&r.id))
        {
            assert!(!events.contains(gone), "{gone}");
        }
    }
}

/// Run one group's conformance check against `step`; true if it failed.
macro_rules! check_fails {
    ($group:ident, $step:expr) => {{
        let hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let failed = std::panic::catch_unwind(|| {
            check_group!($group, $step);
        })
        .is_err();
        std::panic::set_hook(hook);
        failed
    }};
}

/// The adversarial validator's mutant: ORCH-RENEGOTIATE/ad refuses while
/// Capacity.hold (a region capability.advertise never names) is held, a
/// middle state that neither background holds.
#[test]
fn mutant_renegotiate_ad_refusing_while_capacity_is_held_is_caught() {
    use super::connection_selection::{step, CapacityHold, Event, Guards, State};
    fn mutant(
        state: State,
        event: Event,
        guards: &impl Guards,
    ) -> Result<(State, super::Step), super::Refusal> {
        if event == Event::CapabilityAdvertise && state.capacity_hold == CapacityHold::Held {
            return Err(super::Refusal::OutOfState);
        }
        step(state, event, guards)
    }
    assert!(!check_fails!(connection_selection, step));
    assert!(check_fails!(connection_selection, mutant));
}

/// The adversarial validator's mutant: ORCH-MEMBER/add refuses while
/// Participant.invitation (which conversation.participant.add never names)
/// is pending.
#[test]
fn mutant_member_add_refusing_while_an_invitation_is_pending_is_caught() {
    use super::participant_membership::{step, Event, Guards, ParticipantInvitation, State};
    fn mutant(
        state: State,
        event: Event,
        guards: &impl Guards,
    ) -> Result<(State, super::Step), super::Refusal> {
        if event == Event::ConversationParticipantAdd
            && state.participant_invitation == ParticipantInvitation::Pending
        {
            return Err(super::Refusal::OutOfState);
        }
        step(state, event, guards)
    }
    assert!(!check_fails!(participant_membership, step));
    assert!(check_fails!(participant_membership, mutant));
}
