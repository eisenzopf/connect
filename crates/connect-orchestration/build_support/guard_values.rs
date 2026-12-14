//! Generate operand-based input fields and expressions for the typed runtime.
//! Scalar values are read once per turn. Composite token and track comparisons
//! stay in their owner's generation-aware index, without converting to strings.
use super::{operand, snake, Chart, Kind, Row};
use crate::model::Op;
use std::collections::BTreeMap;
use std::fmt::Write;

pub(super) fn generate(
    rust: &mut String,
    model: &Chart,
    rows: &[&Row],
    guards: &[&String],
) -> Result<(), String> {
    let mut fields = BTreeMap::new();
    let mut methods = String::new();
    for &name in guards {
        let guard = &model.guards[name];
        let row = rows.iter().find(|r| r.guards.contains(name)).unwrap();
        let (_, _, kind) = operand(model, &model.events[&row.on], &guard.left)?;
        let left = snake(&guard.left);
        let right = guard.right.as_deref().map(snake).unwrap_or_default();
        let body = match (kind, guard.operator) {
            (Kind::Bool, Op::True) => {
                fields.insert(left.clone(), "bool");
                format!("self.{left}")
            }
            (Kind::U64, Op::Eq | Op::Lt | Op::Ge) => {
                let op = match guard.operator {
                    Op::Eq => "==",
                    Op::Lt => "<",
                    Op::Ge => ">=",
                    _ => unreachable!(),
                };
                let mut value = |field: &str| {
                    // An operation may have no deadline. No finite tick,
                    // including u64::MAX, can stand for positive infinity.
                    if field == "fact_effect_deadline" {
                        fields.insert(field.to_owned(), "Option<crate::typed::Deadline>");
                        format!("self.{field}")
                    } else {
                        fields.insert(field.to_owned(), "Option<u64>");
                        format!("self.{field}.map(crate::typed::Deadline::At)")
                    }
                };
                let a = value(&left);
                let b = value(&right);
                format!("matches!(({a}, {b}), (Some(a), Some(b)) if a {op} b)")
            }
            (Kind::Token, Op::Eq) | (Kind::TrackSet, Op::SetEq) => {
                let proof = format!("{left}_matches_{right}");
                fields.insert(proof.clone(), "bool");
                format!("self.{proof}")
            }
            _ => return Err(format!("unbound typed expression for {name}")),
        };
        writeln!(
            methods,
            "fn {}(&self, _: Event) -> bool {{ {body} }}",
            snake(name)
        )
        .unwrap();
    }
    writeln!(rust, "/// Inputs resolved by one owner turn. Missing operands refuse.\n#[derive(Default)]\npub struct GuardValues {{").unwrap();
    for (field, ty) in fields {
        writeln!(rust, "pub {field}: {ty},").unwrap();
    }
    writeln!(rust, "}}\nimpl Guards for GuardValues {{\n{methods}}}").unwrap();
    Ok(())
}
