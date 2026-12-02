use super::model::{operand, Chart, Event, Kind, Row};
use std::collections::BTreeSet;
use std::fmt::Write;

pub struct Generated {
    pub dispatch: String,
    pub registry: String,
    pub table: String,
    pub diagram: String,
}

fn field(name: &str, kind: Kind) -> String {
    format!("Field {{ name: {name:?}, ty: ValueType::{} }}", kind.rust())
}

fn bound_operand(m: &Chart, event: &Event, input: &str) -> Result<String, String> {
    let (namespace, name, kind) = operand(m, event, input)?;
    Ok(format!("Operand::{namespace}({})", field(name, kind)))
}

fn effect_variant(id: &str) -> Result<String, String> {
    let mut variant = String::new();
    for component in id.split('.') {
        let mut chars = component.chars();
        let Some(first) = chars.next() else { return Err(format!("empty effect component in {id}")); };
        if !first.is_ascii_alphabetic() || !chars.clone().all(|c| c.is_ascii_alphanumeric()) {
            return Err(format!("invalid effect symbol {id}"));
        }
        variant.push(first.to_ascii_uppercase());
        variant.extend(chars);
    }
    Ok(variant)
}

fn write_effect_registry(rust: &mut String, m: &Chart) -> Result<(), String> {
    writeln!(rust, "#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\npub enum Effect {{").unwrap();
    let mut variants = BTreeSet::new();
    for id in m.effects.keys() {
        let variant = effect_variant(id)?;
        if !variants.insert(variant.clone()) {
            return Err(format!("duplicate Rust effect symbol {variant}"));
        }
        writeln!(rust, "{variant},").unwrap();
    }
    writeln!(rust, "}}\nimpl Effect {{\npub const ALL: &'static [Effect] = &[").unwrap();
    for variant in &variants { writeln!(rust, "Self::{variant},").unwrap(); }
    writeln!(rust, "];").unwrap();
    for method in ["id", "owner", "args_type", "symbol", "completion"] {
        writeln!(rust, "pub const fn {method}(self) -> &'static str {{ match self {{").unwrap();
        for (id, effect) in &m.effects {
            let value = match method {
                "id" => id, "owner" => &effect.owner, "args_type" => &effect.args_type,
                "symbol" => &effect.symbol, "completion" => &effect.completion, _ => unreachable!(),
            };
            writeln!(rust, "Self::{} => {value:?},", effect_variant(id)?).unwrap();
        }
        writeln!(rust, "}} }}").unwrap();
    }
    writeln!(rust, "}}").unwrap();
    Ok(())
}

fn write_row(rust: &mut String, m: &Chart, event: &Event, row: &Row) -> Result<(), String> {
    writeln!(rust, "Transition {{ id: {:?}, from: &[", row.id).unwrap();
    for (region, states) in &row.from {
        writeln!(rust, "Source {{ region: {region:?}, states: &{states:?} }},").unwrap();
    }
    writeln!(rust, "], assign: &[").unwrap();
    for (region, state) in &row.assign {
        writeln!(rust, "Assignment {{ region: {region:?}, state: {state:?} }},").unwrap();
    }
    writeln!(rust, "], guards: &[").unwrap();
    for name in &row.guards {
        let guard = &m.guards[name];
        let left = bound_operand(m, event, &guard.left)?;
        let right = match &guard.right {
            Some(input) => format!("Some({})", bound_operand(m, event, input)?),
            None => String::from("None"),
        };
        writeln!(rust, "Guard {{ name: {name:?}, op: Operator::{:?}, left: {left}, right: {right} }},", guard.operator).unwrap();
    }
    writeln!(rust, "], emit: &[").unwrap();
    for id in &row.emit { writeln!(rust, "Effect::{},", effect_variant(id)?).unwrap(); }
    writeln!(rust, "] }},").unwrap();
    Ok(())
}

fn dispatch(m: &Chart, digest: &str) -> Result<String, String> {
    let mut rust = format!("pub const MODEL_HASH: &str = {digest:?};\n");
    write_effect_registry(&mut rust, m)?;
    writeln!(rust, "static MODEL: Model = Model {{ regions: &[").unwrap();
    for (name, region) in &m.regions {
        writeln!(rust, "Region {{ name: {name:?}, initial: {:?}, states: &{:?} }},", region.initial, region.states).unwrap();
    }
    writeln!(rust, "], events: &[").unwrap();
    for (name, event) in &m.events {
        writeln!(rust, "EventDef {{ name: {name:?}, fields: &[").unwrap();
        for (field_name, ty) in &event.fields { writeln!(rust, "{},", field(field_name, *ty)).unwrap(); }
        writeln!(rust, "], rows: &[").unwrap();
        for row in m.transitions.iter().filter(|r| &r.on == name) { write_row(&mut rust, m, event, row)?; }
        writeln!(rust, "] }},").unwrap();
    }
    writeln!(rust, "] }};").unwrap();
    Ok(rust)
}

fn cell(value: &str) -> String {
    value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('|', "&#124;").replace(['\n', '\r'], " ")
}

fn table(m: &Chart, digest: &str) -> String {
    let mut text = format!("# Connect orchestration transitions\n\nModel SHA-256 `{digest}`\n\n");
    text.push_str("| Transition | Input | Required states | Guards in evaluation order | Atomic assignments | Effects in declaration order | Contracts | Proof |\n| --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for r in &m.transitions {
        let from = r.from.iter().map(|(k, v)| format!("{k} ∈ {{{}}}", v.join(", "))).collect::<Vec<_>>().join("; ");
        let assign = r.assign.iter().map(|(k,v)| format!("{k} = {v}")).collect::<Vec<_>>().join("; ");
        writeln!(text, "| {} | {} | {} | {} | {} | {} | {} | {} |", cell(&r.id), cell(&r.on),
            cell(&from), cell(&r.guards.join(", ")), cell(&assign), cell(&r.emit.join(", ")),
            cell(&r.contract_paths.join(", ")), cell(&r.proof)).unwrap();
    }
    text
}

fn mermaid_label(s: &str) -> String {
    s.replace('&', "&amp;").replace('"', "&quot;").replace('<', "&lt;").replace('>', "&gt;").replace(['\n', '\r'], " ")
}

fn diagram(m: &Chart, digest: &str) -> String {
    let mut text = format!("%% Model SHA-256 {digest}\n%% Region projections. The transition table lists all guards and atomic writes.\nflowchart TD\n");
    for (i, (region, def)) in m.regions.iter().enumerate() {
        writeln!(text, "  subgraph r{i}[\"{}\"]", mermaid_label(region)).unwrap();
        writeln!(text, "    start{i}((Start))").unwrap();
        for (j, state) in def.states.iter().enumerate() {
            writeln!(text, "    r{i}s{j}[\"{}\"]", mermaid_label(state)).unwrap();
            if state == &def.initial { writeln!(text, "    start{i} --> r{i}s{j}").unwrap(); }
        }
        for row in &m.transitions {
            if let Some(target) = row.assign.get(region) {
                let end = def.states.iter().position(|s| s == target).unwrap();
                for source in &row.from[region] {
                    let start = def.states.iter().position(|s| s == source).unwrap();
                    writeln!(text, "    r{i}s{start} -->|\"{}\"| r{i}s{end}", mermaid_label(&row.id)).unwrap();
                }
            }
        }
        writeln!(text, "  end").unwrap();
    }
    text
}

pub fn generate(m: &Chart, digest: &str) -> Result<Generated, String> {
    let registry = serde_json::json!({
        "model_sha256": digest, "format": m.format, "regions": m.regions, "events": m.events,
        "facts": m.facts, "guards": m.guards, "effects": m.effects, "transitions": m.transitions,
        "wire_bindings": m.wire_bindings,
    });
    Ok(Generated {
        dispatch: dispatch(m, digest)?,
        registry: serde_json::to_string_pretty(&registry).map_err(|e| e.to_string())? + "\n",
        table: table(m, digest),
        diagram: diagram(m, digest),
    })
}
