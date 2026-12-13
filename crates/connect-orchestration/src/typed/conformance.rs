//! The typed steps decide exactly as the string interpreter and its compiled
//! tables do.
use crate::{production_model, Model, Outcome, Value, ValueType, Values};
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

macro_rules! check_group {
    ($group:ident) => {{
        use super::$group::{step, Event, Script, State};
        use super::Refusal;
        let model = production_model();
        let mut cases = 0u64;
        // 1. Exhaustively against the interpreter: same out-of-state
        //    decisions, and the same transition wherever no fact is needed.
        for &event in Event::ALL {
            let args = arguments(event.id());
            for state in State::all() {
                let names = state.names();
                let reference = interpreter_state(model, &names);
                let interpreted = model.decide_typed(&reference, event.id(), &args, &Values::new());
                let typed = step(state, event, &Script(&[]));
                cases += 1;
                match (&interpreted, &typed) {
                    (Ok(d), Err(Refusal::OutOfState)) => {
                        assert_eq!(d.outcome, Outcome::OutOfState, "{event:?} {names:?}")
                    }
                    (Ok(d), Ok((next, step))) if matches!(d.outcome, Outcome::Transition(_)) => {
                        assert_eq!(d.outcome, Outcome::Transition(step.id));
                        assert_eq!(d.effects, step.effects.to_vec());
                        for (region, value) in next.names() {
                            assert_eq!(d.state.get(region), Some(value), "{}", step.id);
                        }
                    }
                    // A guard needed a fact or rejected an event field: the
                    // interpreter matched a row, so must the typed step.
                    (Ok(d), Ok(_)) => assert!(matches!(d.outcome, Outcome::GuardRejected(_))),
                    (Err(crate::ReduceError::MissingFact { .. }), Ok(_)) => {}
                    other => panic!("{event:?} {names:?}: {other:?}"),
                }
            }
        }
        // 2. Every compiled row: the typed step picks it, assigns and emits
        //    as the table says, and refuses at each guard in declared order.
        for &event in Event::ALL {
            for row in event.id().definition().rows {
                let mut state = State::default();
                let mut names: Vec<(&str, &str)> = state.names().to_vec();
                for source in row.from {
                    let slot = names.iter_mut().find(|(r, _)| *r == source.region).unwrap();
                    slot.1 = source.states[0];
                }
                for candidate in State::all() {
                    if candidate.names().to_vec() == names {
                        state = candidate;
                    }
                }
                let (next, step) = step(state, event, &Script(&[])).expect(row.id);
                assert_eq!(step.id, row.id);
                assert_eq!(step.effects, row.emit);
                for a in row.assign {
                    assert!(next.names().contains(&(a.region, a.state)), "{}", row.id);
                }
                // Guard i and every later one fail: the step must stop at i,
                // so both the set and the order of guards are the table's.
                let names: Vec<&'static str> = row.guards.iter().map(|g| g.name).collect();
                for (i, guard) in row.guards.iter().enumerate() {
                    assert_eq!(
                        super::$group::step(state, event, &Script(&names[i..])),
                        Err(Refusal::GuardRejected(guard.name)),
                        "{}",
                        row.id
                    );
                }
                cases += 1;
            }
        }
        cases
    }};
}

#[test]
fn typed_steps_decide_as_the_interpreter_and_the_compiled_tables() {
    let mut total = 0u64;
    let mut groups = 0;
    macro_rules! run {
        ($group:ident) => {
            total += check_group!($group);
            groups += 1;
        };
    }
    for_each_group!(run);
    assert!(groups >= 10, "groups: {groups}");
    assert!(total > 10_000, "cases: {total}");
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
