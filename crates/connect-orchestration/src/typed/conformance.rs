//! The typed steps decide exactly as the string interpreter and its compiled
//! tables do.
use crate::{production_model, Model, Outcome, Value, ValueType, Values, SUPERSEDED_V2_ROWS};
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

/// For a row: one binding where every guard passes, and for each guard `i`
/// one where guards before `i` pass and `i` fails. Found by enumerating the
/// row's referenced event fields and facts over small domains and evaluating
/// each guard with the interpreter's own `evaluate`.
pub(super) fn bindings(event: crate::EventId, row: &crate::compiler::Transition) -> Vec<Binding> {
    use crate::compiler::Operand;
    let definition = event.definition();
    // (is_fact, name, type) for every operand the row's guards read.
    let mut fields: Vec<(bool, &'static str, ValueType)> = Vec::new();
    for guard in row.guards {
        for operand in std::iter::once(&guard.left).chain(guard.right.as_ref()) {
            let key = match operand {
                Operand::Event(f) => (false, f.name, f.ty),
                Operand::Fact(f) => (true, f.name, f.ty),
            };
            if !fields.iter().any(|k| k.0 == key.0 && k.1 == key.1) {
                fields.push(key);
            }
        }
    }
    let domains: Vec<Vec<Value>> = fields.iter().map(|f| domain(f.2)).collect();
    let total: usize = domains.iter().map(Vec::len).product();
    assert!(total <= 1 << 20, "{}: {total} combinations", row.id);
    // Slot 0 = all guards pass, slot i + 1 = guard i is the first to fail.
    let mut found: Vec<Option<Binding>> = (0..=row.guards.len()).map(|_| None).collect();
    for mut n in 0..total {
        let mut args = arguments(event);
        let mut facts = Values::new();
        for (field, values) in fields.iter().zip(&domains) {
            let value = values[n % values.len()].clone();
            n /= values.len();
            if field.0 {
                facts.insert(field.1.to_owned(), value);
            } else {
                args.insert(field.1.to_owned(), value);
            }
        }
        let results: Vec<bool> = row
            .guards
            .iter()
            .map(|g| crate::evaluate(g, definition.name, &args, &facts).expect(row.id))
            .collect();
        let slot = results.iter().position(|ok| !ok).map_or(0, |i| i + 1);
        if found[slot].is_none() {
            let falses = row
                .guards
                .iter()
                .zip(&results)
                .filter(|(_, ok)| !**ok)
                .map(|(g, _)| g.name)
                .collect();
            found[slot] = Some(Binding {
                args,
                facts,
                falses,
            });
        }
    }
    found
        .into_iter()
        .enumerate()
        .map(|(slot, b)| {
            b.unwrap_or_else(|| panic!("{}: no binding for outcome slot {slot}", row.id))
        })
        .collect()
}

macro_rules! check_group {
    ($group:ident) => {{
        use super::$group::{step, Event, Script, State};
        use super::Refusal;
        let model = production_model();
        let mut cases = 0u64;
        let mut fact_transitions = 0u64;
        let mut covered = std::collections::BTreeSet::new();
        // Every event in every state. Where a row matches, run it under a
        // binding that passes every guard and one that fails each guard in
        // turn, and require the interpreter and the typed step to agree on
        // the row, its effects, the next state and the rejected guard, from
        // every source state of the row.
        for &event in Event::ALL {
            let definition = event.id().definition();
            let rows: Vec<Vec<Binding>> = definition
                .rows
                .iter()
                .map(|row| bindings(event.id(), row))
                .collect();
            let args = arguments(event.id());
            for state in State::all() {
                let names = state.names();
                let reference = interpreter_state(model, &names);
                // The typed steps are runtime groups: superseded V2 rows are
                // never selected, as in `Model::decide_runtime`.
                let matched = definition.rows.iter().position(|row| {
                    !SUPERSEDED_V2_ROWS.contains(&row.id)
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
                    assert_eq!(step(state, event, &Script(&[])), Err(Refusal::OutOfState));
                    cases += 1;
                    continue;
                };
                let row = &definition.rows[index];
                covered.insert(row.id);
                for binding in &rows[index] {
                    let interpreted = model
                        .decide_runtime(&reference, event.id(), &binding.args, &binding.facts)
                        .unwrap_or_else(|e| panic!("{}: {e}", row.id));
                    let typed = step(state, event, &Script(&binding.falses));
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
                        step(state, event, &Script(&guards[i..])),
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
                .filter(|row| !SUPERSEDED_V2_ROWS.contains(&row.id))
            {
                assert!(covered.contains(row.id), "row {} never matched", row.id);
            }
        }
        (cases, fact_transitions)
    }};
}

#[test]
fn typed_steps_decide_as_the_interpreter_and_the_compiled_tables() {
    let (mut total, mut with_facts) = (0u64, 0u64);
    let mut groups = 0;
    macro_rules! run {
        ($group:ident) => {
            let (cases, facts) = check_group!($group);
            total += cases;
            with_facts += facts;
            groups += 1;
        };
    }
    for_each_group!(run);
    assert!(groups >= 10, "groups: {groups}");
    assert!(total > 10_000, "cases: {total}");
    // Transitions taken only because supplied facts passed their guards.
    assert!(with_facts > 1_000, "fact-gated transitions: {with_facts}");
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
fn typed_steps_leave_out_every_superseded_v2_row() {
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
                            !SUPERSEDED_V2_ROWS.contains(&taken.id),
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
        let runtime = rows.iter().any(|row| !SUPERSEDED_V2_ROWS.contains(&row.id));
        assert_eq!(events.contains(event.id()), runtime, "{}", event.id());
    }
    for gone in ["operation.reconcile", "effect-deadline", "move.not-applied"] {
        let id = crate::EventId::parse(gone).unwrap();
        if id
            .definition()
            .rows
            .iter()
            .all(|r| SUPERSEDED_V2_ROWS.contains(&r.id))
        {
            assert!(!events.contains(gone), "{gone}");
        }
    }
}
