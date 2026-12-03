use super::model::{operand, Chart, Event, Kind, Row};
use std::collections::BTreeSet;
use std::fmt::Write;

pub struct Generated {
    pub dispatch: String,
    pub registry: String,
    pub table: String,
    pub diagram: String,
    pub html: String,
}

fn field(name: &str, kind: Kind) -> String {
    format!("Field {{ name: {name:?}, ty: ValueType::{} }}", kind.rust())
}

fn bound_operand(m: &Chart, event: &Event, input: &str) -> Result<String, String> {
    let (namespace, name, kind) = operand(m, event, input)?;
    Ok(format!("Operand::{namespace}({})", field(name, kind)))
}

fn rust_variant(id: &str) -> Result<String, String> {
    let mut variant = String::new();
    for component in id.split(['.', '-', '_', ':']) {
        let mut chars = component.chars();
        let Some(first) = chars.next() else {
            return Err(format!("empty symbol component in {id}"));
        };
        if !first.is_ascii_alphabetic() || !chars.clone().all(|c| c.is_ascii_alphanumeric()) {
            return Err(format!("invalid Rust symbol {id}"));
        }
        variant.push(first.to_ascii_uppercase());
        variant.extend(chars);
    }
    Ok(variant)
}

fn write_event_registry(rust: &mut String, m: &Chart) -> Result<(), String> {
    let mut variants = BTreeSet::new();
    writeln!(
        rust,
        "#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\n#[repr(usize)]\npub enum EventId {{"
    )
    .unwrap();
    for name in m.events.keys() {
        let v = rust_variant(name)?;
        if !variants.insert(v.clone()) {
            return Err(format!("duplicate Rust event symbol {v}"));
        }
        writeln!(rust, "{v},").unwrap();
    }
    writeln!(
        rust,
        "}}\nimpl EventId {{\npub const ALL: &'static [Self] = &["
    )
    .unwrap();
    for name in m.events.keys() {
        writeln!(rust, "Self::{},", rust_variant(name)?).unwrap();
    }
    writeln!(rust, "];\npub(crate) const fn definition(self) -> &'static EventDef {{ &MODEL.events[self as usize] }}").unwrap();
    writeln!(
        rust,
        "pub const fn id(self) -> &'static str {{ self.definition().name }}"
    )
    .unwrap();
    writeln!(
        rust,
        "pub fn parse(name: &str) -> Option<Self> {{ match name {{"
    )
    .unwrap();
    for name in m.events.keys() {
        writeln!(rust, "{name:?} => Some(Self::{}),", rust_variant(name)?).unwrap();
    }
    writeln!(rust, "_ => None, }} }} }}").unwrap();
    // These are distinct correlated outcome types in the common effect contract.
    writeln!(rust, "#[derive(Clone, Copy, Debug, Eq, PartialEq)]\npub enum EffectOutcomeKind {{ Applied, NotApplied, Unknown }}").unwrap();
    writeln!(
        rust,
        "impl EffectOutcomeKind {{ pub const fn event(self) -> EventId {{ match self {{"
    )
    .unwrap();
    for (case, id) in [
        ("Applied", "effect-completion:applied"),
        ("NotApplied", "effect-completion:not-applied"),
        ("Unknown", "effect-completion:unknown"),
    ] {
        if !m.events.contains_key(id) {
            return Err(format!("missing outcome event {id}"));
        }
        writeln!(rust, "Self::{case} => EventId::{},", rust_variant(id)?).unwrap();
    }
    writeln!(rust, "}} }} }}").unwrap();
    Ok(())
}

fn write_effect_registry(rust: &mut String, m: &Chart) -> Result<(), String> {
    writeln!(
        rust,
        "#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\npub enum Effect {{"
    )
    .unwrap();
    let mut variants = BTreeSet::new();
    for id in m.effects.keys() {
        let variant = rust_variant(id)?;
        if !variants.insert(variant.clone()) {
            return Err(format!("duplicate Rust effect symbol {variant}"));
        }
        writeln!(rust, "{variant},").unwrap();
    }
    writeln!(
        rust,
        "}}\nimpl Effect {{\npub const ALL: &'static [Effect] = &["
    )
    .unwrap();
    for variant in &variants {
        writeln!(rust, "Self::{variant},").unwrap();
    }
    writeln!(rust, "];").unwrap();
    for method in ["id", "owner", "args_type", "symbol", "completion"] {
        writeln!(
            rust,
            "pub const fn {method}(self) -> &'static str {{ match self {{"
        )
        .unwrap();
        for (id, effect) in &m.effects {
            let value = match method {
                "id" => id,
                "owner" => &effect.owner,
                "args_type" => &effect.args_type,
                "symbol" => &effect.symbol,
                "completion" => &effect.completion,
                _ => unreachable!(),
            };
            writeln!(rust, "Self::{} => {value:?},", rust_variant(id)?).unwrap();
        }
        writeln!(rust, "}} }}").unwrap();
    }
    writeln!(rust, "}}").unwrap();
    Ok(())
}

fn write_row(rust: &mut String, m: &Chart, event: &Event, row: &Row) -> Result<(), String> {
    writeln!(rust, "Transition {{ id: {:?}, from: &[", row.id).unwrap();
    for (region, states) in &row.from {
        writeln!(
            rust,
            "Source {{ region: {region:?}, states: &{states:?} }},"
        )
        .unwrap();
    }
    writeln!(rust, "], assign: &[").unwrap();
    for (region, state) in &row.assign {
        writeln!(
            rust,
            "Assignment {{ region: {region:?}, state: {state:?} }},"
        )
        .unwrap();
    }
    writeln!(rust, "], guards: &[").unwrap();
    for name in &row.guards {
        let guard = &m.guards[name];
        let left = bound_operand(m, event, &guard.left)?;
        let right = match &guard.right {
            Some(input) => format!("Some({})", bound_operand(m, event, input)?),
            None => String::from("None"),
        };
        writeln!(
            rust,
            "Guard {{ name: {name:?}, op: Operator::{:?}, left: {left}, right: {right} }},",
            guard.operator
        )
        .unwrap();
    }
    writeln!(rust, "], emit: &[").unwrap();
    for id in &row.emit {
        writeln!(rust, "Effect::{},", rust_variant(id)?).unwrap();
    }
    writeln!(rust, "] }},").unwrap();
    Ok(())
}

fn dispatch(m: &Chart, digest: &str) -> Result<String, String> {
    let mut rust = format!("pub const MODEL_HASH: &str = {digest:?};\n");
    write_event_registry(&mut rust, m)?;
    write_effect_registry(&mut rust, m)?;
    writeln!(rust, "static MODEL: Model = Model {{ regions: &[").unwrap();
    for (name, region) in &m.regions {
        writeln!(
            rust,
            "Region {{ name: {name:?}, initial: {:?}, states: &{:?} }},",
            region.initial, region.states
        )
        .unwrap();
    }
    writeln!(rust, "], events: &[").unwrap();
    for (name, event) in &m.events {
        writeln!(rust, "EventDef {{ name: {name:?}, fields: &[").unwrap();
        for (field_name, ty) in &event.fields {
            writeln!(rust, "{},", field(field_name, *ty)).unwrap();
        }
        writeln!(rust, "], rows: &[").unwrap();
        for row in m.transitions.iter().filter(|r| &r.on == name) {
            write_row(&mut rust, m, event, row)?;
        }
        writeln!(rust, "] }},").unwrap();
    }
    writeln!(rust, "] }};").unwrap();
    Ok(rust)
}

fn cell(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('|', "&#124;")
        .replace(['\n', '\r'], " ")
}

fn table(m: &Chart, digest: &str) -> String {
    let mut text = format!("# Connect orchestration transitions\n\nModel SHA-256 `{digest}`\n\n");
    text.push_str("| Transition | Input | Required states | Guards in evaluation order | Atomic assignments | Effects in declaration order | Contracts | Proof |\n| --- | --- | --- | --- | --- | --- | --- | --- |\n");
    for r in &m.transitions {
        let from = r
            .from
            .iter()
            .map(|(k, v)| format!("{k} ∈ {{{}}}", v.join(", ")))
            .collect::<Vec<_>>()
            .join("; ");
        let assign = r
            .assign
            .iter()
            .map(|(k, v)| format!("{k} = {v}"))
            .collect::<Vec<_>>()
            .join("; ");
        writeln!(
            text,
            "| {} | {} | {} | {} | {} | {} | {} | {} |",
            cell(&r.id),
            cell(&r.on),
            cell(&from),
            cell(&r.guards.join(", ")),
            cell(&assign),
            cell(&r.emit.join(", ")),
            cell(&r.contract_paths.join(", ")),
            cell(&r.proof)
        )
        .unwrap();
    }
    text
}

fn mermaid_label(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('"', "&quot;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace(['\n', '\r'], " ")
}

fn diagram(m: &Chart, digest: &str) -> String {
    let mut text = format!(
        "%% Model SHA-256 {digest}\n%% Region projections. The transition table lists all guards and atomic writes.\nflowchart TD\n"
    );
    for (i, (region, def)) in m.regions.iter().enumerate() {
        writeln!(text, "  subgraph r{i}[\"{}\"]", mermaid_label(region)).unwrap();
        writeln!(text, "    start{i}((Start))").unwrap();
        for (j, state) in def.states.iter().enumerate() {
            writeln!(text, "    r{i}s{j}[\"{}\"]", mermaid_label(state)).unwrap();
            if state == &def.initial {
                writeln!(text, "    start{i} --> r{i}s{j}").unwrap();
            }
        }
        for row in &m.transitions {
            if let Some(target) = row.assign.get(region) {
                let end = def.states.iter().position(|s| s == target).unwrap();
                for source in &row.from[region] {
                    let start = def.states.iter().position(|s| s == source).unwrap();
                    writeln!(
                        text,
                        "    r{i}s{start} -->|\"{}\"| r{i}s{end}",
                        mermaid_label(&row.id)
                    )
                    .unwrap();
                }
            }
        }
        writeln!(text, "  end").unwrap();
    }
    text
}

fn html(m: &Chart, digest: &str) -> String {
    let mut html = String::from(
        r#"<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connect orchestration transitions</title>"#,
    );
    html.push_str("<style>body{font:1rem/1.5 system-ui,sans-serif;max-width:70rem;margin:auto;padding:1rem;color:#17222c}code{overflow-wrap:anywhere}details{margin:1rem 0;border:1px solid #bccbd5;padding:.65rem}summary{cursor:pointer;font-weight:650}dt{font-weight:650}dd{margin-inline-start:1rem}article{border-top:1px solid #ccd4d8}a{color:#164c86}</style>\n");
    writeln!(
        html,
        "<main><h1>Connect orchestration transitions</h1><p>Model SHA-256 <code>{digest}</code></p>"
    )
    .unwrap();
    writeln!(
        html,
        "<p>{} regions, {} input events, {} transitions and {} effects.</p>",
        m.regions.len(),
        m.events.len(),
        m.transitions.len(),
        m.effects.len()
    )
    .unwrap();
    html.push_str(r#"<nav><a href="registry.json">Registry manifest</a> · <a href="transitions.md">Transition table</a> · <a href="regions.mmd">Mermaid diagram</a></nav><h2>Semantic families</h2>"#);
    let families = m
        .transitions
        .iter()
        .map(|r| &r.family)
        .collect::<BTreeSet<_>>();
    for family in families {
        writeln!(html, "<details><summary>{}</summary>", cell(family)).unwrap();
        for r in m.transitions.iter().filter(|r| &r.family == family) {
            writeln!(html, "<article><h3>{}</h3><dl>", cell(&r.id)).unwrap();
            let from = r
                .from
                .iter()
                .map(|(k, v)| format!("{k} ∈ {{{}}}", v.join(", ")))
                .collect::<Vec<_>>()
                .join("; ");
            let assign = r
                .assign
                .iter()
                .map(|(k, v)| format!("{k} = {v}"))
                .collect::<Vec<_>>()
                .join("; ");
            for (name, value) in [
                ("Input", r.on.clone()),
                ("Required states", from),
                ("Guards in evaluation order", r.guards.join(", ")),
                ("Atomic assignments", assign),
                ("Effects in declaration order", r.emit.join(", ")),
                ("Contracts", r.contract_paths.join(", ")),
                ("Proof", r.proof.clone()),
            ] {
                writeln!(
                    html,
                    "<dt>{name}</dt><dd>{}</dd>",
                    if value.is_empty() {
                        "None".to_string()
                    } else {
                        cell(&value)
                    }
                )
                .unwrap();
            }
            html.push_str("</dl></article>\n");
        }
        html.push_str("</details>\n");
    }
    html.push_str("</main></html>\n");
    html
}

pub fn generate(m: &Chart, digest: &str) -> Result<Generated, String> {
    let registry = serde_json::json!({
        "model_version": m.model_version, "model_sha256": digest, "format": m.format, "regions": m.regions, "events": m.events,
        "facts": m.facts, "guards": m.guards, "effects": m.effects, "transitions": m.transitions,
        "wire_bindings": m.wire_bindings,
    });
    Ok(Generated {
        dispatch: dispatch(m, digest)?,
        registry: serde_json::to_string_pretty(&registry).map_err(|e| e.to_string())? + "\n",
        table: table(m, digest),
        diagram: diagram(m, digest),
        html: html(m, digest),
    })
}
