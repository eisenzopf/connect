use super::model::{operand, Chart, Event, Kind, Row};
use std::collections::BTreeSet;
use std::fmt::Write;

pub struct Generated {
    pub dispatch: String,
    #[allow(dead_code)] // Read by build.rs; tests that include this file may not.
    pub typed: String,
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

#[allow(dead_code)] // Used by tests that include this file.
pub fn generate(m: &Chart, digest: &str) -> Result<Generated, String> {
    generate_with(m, digest, &[])
}

/// As `generate`, with the typed step functions leaving out `superseded`
/// rows (the V2 rows an approved rule replaced; see superseded.rs).
pub fn generate_with(m: &Chart, digest: &str, superseded: &[String]) -> Result<Generated, String> {
    let registry = serde_json::json!({
        "model_version": m.model_version, "model_sha256": digest, "format": m.format, "regions": m.regions, "events": m.events,
        "facts": m.facts, "guards": m.guards, "effects": m.effects, "transitions": m.transitions,
        "wire_bindings": m.wire_bindings,
    });
    Ok(Generated {
        dispatch: dispatch(m, digest)?,
        typed: typed(m, superseded)?,
        registry: serde_json::to_string_pretty(&registry).map_err(|e| e.to_string())? + "\n",
        table: table(m, digest),
        diagram: diagram(m, digest),
        html: html(m, digest),
    })
}

// ---- typed per-region step functions --------------------------------------

fn snake(id: &str) -> String {
    let mut out = String::new();
    for (i, c) in id.chars().enumerate() {
        if c == '.' || c == '-' || c == ':' {
            out.push('_');
        } else if c.is_ascii_uppercase() {
            if i > 0 && !out.ends_with('_') {
                out.push('_');
            }
            out.push(c.to_ascii_lowercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// Regions that move together: connected by any row naming both (in `from`
/// or `assign`). Every row of an event lies in one group, because the chart
/// compiler requires sibling rows to share a region with disjoint states.
pub(crate) fn region_groups(m: &Chart) -> Vec<Vec<String>> {
    let names: Vec<&String> = m.regions.keys().collect();
    let mut parent: Vec<usize> = (0..names.len()).collect();
    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            parent[x] = parent[parent[x]];
            x = parent[x];
        }
        x
    }
    let index = |name: &String| names.iter().position(|n| *n == name).unwrap();
    for row in &m.transitions {
        let regions: Vec<usize> = row
            .from
            .keys()
            .chain(row.assign.keys())
            .map(index)
            .collect();
        for pair in regions.windows(2) {
            let (a, b) = (find(&mut parent, pair[0]), find(&mut parent, pair[1]));
            parent[a] = b;
        }
    }
    let mut groups: std::collections::BTreeMap<usize, Vec<String>> = Default::default();
    for (i, name) in names.iter().enumerate() {
        let root = find(&mut parent, i);
        groups.entry(root).or_default().push((*name).clone());
    }
    groups.into_values().collect()
}

/// A group's module name: its region named by the most rows (ties by name).
fn group_name(m: &Chart, regions: &[String]) -> String {
    let rows = |r: &String| {
        m.transitions
            .iter()
            .filter(|row| row.from.contains_key(r) || row.assign.contains_key(r))
            .count()
    };
    let best = regions
        .iter()
        .max_by(|a, b| rows(a).cmp(&rows(b)).then(b.cmp(a)))
        .expect("non-empty group");
    snake(best)
}

fn typed_group(
    rust: &mut String,
    m: &Chart,
    regions: &[String],
    superseded: &[String],
) -> Result<(), String> {
    let name = group_name(m, regions);
    // Runtime rows only: superseded V2 rows stay in the interpreter's tables
    // for the existing service path but never in a typed step.
    let rows: Vec<&Row> = m
        .transitions
        .iter()
        .filter(|row| row.from.keys().any(|r| regions.contains(r)))
        .filter(|row| !superseded.contains(&row.id))
        .collect();
    let events: BTreeSet<&String> = rows.iter().map(|row| &row.on).collect();
    let mut guards: Vec<&String> = Vec::new();
    for row in &rows {
        for g in &row.guards {
            if !guards.contains(&g) {
                guards.push(g);
            }
        }
    }
    guards.sort();
    writeln!(
        rust,
        "/// Typed step for the regions {regions:?}.\npub mod {name} {{\nuse super::{{Effect, EventId, Refusal, Step}};"
    )
    .unwrap();
    writeln!(rust, "pub const REGIONS: &[&str] = &{regions:?};").unwrap();
    for region in regions {
        let def = &m.regions[region];
        let ty = rust_variant(region)?;
        writeln!(
            rust,
            "#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\npub enum {ty} {{"
        )
        .unwrap();
        for state in &def.states {
            writeln!(rust, "{},", rust_variant(state)?).unwrap();
        }
        writeln!(rust, "}}\nimpl {ty} {{").unwrap();
        writeln!(
            rust,
            "pub const INITIAL: Self = Self::{};",
            rust_variant(&def.initial)?
        )
        .unwrap();
        write!(rust, "pub const ALL: &'static [Self] = &[").unwrap();
        for state in &def.states {
            write!(rust, "Self::{}, ", rust_variant(state)?).unwrap();
        }
        writeln!(rust, "];").unwrap();
        writeln!(
            rust,
            "pub const fn name(self) -> &'static str {{ match self {{"
        )
        .unwrap();
        for state in &def.states {
            writeln!(rust, "Self::{} => {state:?},", rust_variant(state)?).unwrap();
        }
        writeln!(rust, "}} }}").unwrap();
        writeln!(
            rust,
            "pub fn parse(name: &str) -> Option<Self> {{ match name {{"
        )
        .unwrap();
        for state in &def.states {
            writeln!(rust, "{state:?} => Some(Self::{}),", rust_variant(state)?).unwrap();
        }
        writeln!(rust, "_ => None, }} }} }}").unwrap();
    }
    writeln!(
        rust,
        "/// The group's region values. The caller keeps all other data.\n#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\npub struct State {{"
    )
    .unwrap();
    for region in regions {
        writeln!(rust, "pub {}: {},", snake(region), rust_variant(region)?).unwrap();
    }
    writeln!(
        rust,
        "}}\nimpl Default for State {{ fn default() -> Self {{ Self {{"
    )
    .unwrap();
    for region in regions {
        writeln!(
            rust,
            "{}: {}::INITIAL,",
            snake(region),
            rust_variant(region)?
        )
        .unwrap();
    }
    writeln!(rust, "}} }} }}\nimpl State {{").unwrap();
    writeln!(
        rust,
        "/// (region, state) names, in `REGIONS` order.\npub const fn names(&self) -> [(&'static str, &'static str); {}] {{ [",
        regions.len()
    )
    .unwrap();
    for region in regions {
        writeln!(rust, "({region:?}, self.{}.name()),", snake(region)).unwrap();
    }
    writeln!(rust, "] }}").unwrap();
    writeln!(
        rust,
        "/// This state with one region set by name; `None` for an unknown region or state.\npub fn with(self, region: &str, state: &str) -> Option<Self> {{\nlet mut next = self;\nmatch region {{"
    )
    .unwrap();
    for region in regions {
        writeln!(
            rust,
            "{region:?} => next.{} = {}::parse(state)?,",
            snake(region),
            rust_variant(region)?
        )
        .unwrap();
    }
    writeln!(rust, "_ => return None,\n}}\nSome(next)\n}}").unwrap();
    writeln!(
        rust,
        "/// Every combination of region values (for exhaustive checks).\npub fn all() -> impl Iterator<Item = Self> {{\nlet mut out = Vec::new();"
    )
    .unwrap();
    for region in regions {
        writeln!(
            rust,
            "for {} in {}::ALL {{",
            snake(region),
            rust_variant(region)?
        )
        .unwrap();
    }
    let fields = regions
        .iter()
        .map(|r| format!("{0}: *{0}", snake(r)))
        .collect::<Vec<_>>()
        .join(", ");
    writeln!(rust, "out.push(Self {{ {fields} }});").unwrap();
    for _ in regions {
        rust.push('}');
    }
    writeln!(rust, "\nout.into_iter()\n}} }}").unwrap();
    writeln!(
        rust,
        "/// Events with a row in this group.\n#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]\npub enum Event {{"
    )
    .unwrap();
    for event in &events {
        writeln!(rust, "{},", rust_variant(event)?).unwrap();
    }
    writeln!(rust, "}}\nimpl Event {{").unwrap();
    write!(rust, "pub const ALL: &'static [Self] = &[").unwrap();
    for event in &events {
        write!(rust, "Self::{}, ", rust_variant(event)?).unwrap();
    }
    writeln!(rust, "];").unwrap();
    writeln!(
        rust,
        "/// The chart's event identity (the string interpreter's `EventId`).\npub const fn id(self) -> EventId {{ match self {{"
    )
    .unwrap();
    for event in &events {
        let v = rust_variant(event)?;
        writeln!(rust, "Self::{v} => EventId::{v},").unwrap();
    }
    writeln!(rust, "}} }}").unwrap();
    writeln!(
        rust,
        "pub fn from_id(id: EventId) -> Option<Self> {{ match id {{"
    )
    .unwrap();
    for event in &events {
        let v = rust_variant(event)?;
        writeln!(rust, "EventId::{v} => Some(Self::{v}),").unwrap();
    }
    writeln!(rust, "_ => None, }} }} }}").unwrap();
    writeln!(
        rust,
        "/// One method per chart guard this group's rows use. The caller answers\n/// each from its own owner state; the step asks in the row's declared order\n/// and stops at the first `false`.\npub trait Guards {{"
    )
    .unwrap();
    for g in &guards {
        let meaning = &m.guards[*g].meaning;
        writeln!(
            rust,
            "/// `{g}`: {}\nfn {}(&self, event: Event) -> bool;",
            meaning.replace('\n', " "),
            snake(g)
        )
        .unwrap();
    }
    writeln!(rust, "}}").unwrap();
    // A caller can provide a typed, fail-closed snapshot instead of
    // implementing unrelated guard methods for every event in a group.
    writeln!(rust, "/// Guard answers from one owner turn. Omitted observations refuse.\n#[derive(Default)]\npub struct GuardValues {{").unwrap();
    for guard in &guards {
        writeln!(rust, "pub {}: bool,", snake(guard)).unwrap();
    }
    writeln!(rust, "}}\nimpl Guards for GuardValues {{").unwrap();
    for guard in &guards {
        let field = snake(guard);
        writeln!(
            rust,
            "fn {field}(&self, _: Event) -> bool {{ self.{field} }}"
        )
        .unwrap();
    }
    writeln!(rust, "}}").unwrap();
    writeln!(
        rust,
        "/// Same decision as `Model::decide_typed` for this group, with typed\n/// state and caller-supplied guard results. No allocation.\npub fn step(state: State, event: Event, guards: &impl Guards) -> Result<(State, Step), Refusal> {{\nmatch event {{"
    )
    .unwrap();
    for event in &events {
        writeln!(rust, "Event::{} => {{", rust_variant(event)?).unwrap();
        for row in rows.iter().filter(|r| &r.on == *event) {
            let mut cond = Vec::new();
            for (region, states) in &row.from {
                let ty = rust_variant(region)?;
                let alts = states
                    .iter()
                    .map(|s| rust_variant(s).map(|v| format!("{ty}::{v}")))
                    .collect::<Result<Vec<_>, _>>()?;
                cond.push(format!(
                    "matches!(state.{}, {})",
                    snake(region),
                    alts.join(" | ")
                ));
            }
            writeln!(rust, "if {} {{", cond.join(" && ")).unwrap();
            for g in &row.guards {
                writeln!(
                    rust,
                    "if !guards.{}(event) {{ return Err(Refusal::GuardRejected({g:?})); }}",
                    snake(g)
                )
                .unwrap();
            }
            let assigns = row
                .assign
                .iter()
                .map(|(region, value)| {
                    Ok(format!(
                        "{}: {}::{}",
                        snake(region),
                        rust_variant(region)?,
                        rust_variant(value)?
                    ))
                })
                .collect::<Result<Vec<_>, String>>()?;
            let next = if assigns.is_empty() {
                "state".to_string()
            } else if assigns.len() == regions.len() {
                format!("State {{ {} }}", assigns.join(", "))
            } else {
                format!("State {{ {}, ..state }}", assigns.join(", "))
            };
            let effects = row
                .emit
                .iter()
                .map(|e| rust_variant(e).map(|v| format!("Effect::{v}")))
                .collect::<Result<Vec<_>, _>>()?;
            writeln!(
                rust,
                "return Ok(({next}, Step {{ id: {:?}, effects: &[{}] }}));\n}}",
                row.id,
                effects.join(", ")
            )
            .unwrap();
        }
        writeln!(rust, "Err(Refusal::OutOfState)\n}}").unwrap();
    }
    writeln!(rust, "}} }}").unwrap();
    // Test double: every guard answers true except those named.
    writeln!(
        rust,
        "#[cfg(test)]\npub(crate) struct Script<'a>(pub &'a [&'a str]);\n#[cfg(test)]\nimpl Guards for Script<'_> {{"
    )
    .unwrap();
    for g in &guards {
        writeln!(
            rust,
            "fn {}(&self, _: Event) -> bool {{ !self.0.contains(&{g:?}) }}",
            snake(g)
        )
        .unwrap();
    }
    writeln!(rust, "}}").unwrap();
    writeln!(rust, "}}").unwrap();
    Ok(())
}

/// Typed per-region-group step functions, beside the string interpreter.
pub fn typed(m: &Chart, superseded: &[String]) -> Result<String, String> {
    let mut rust = String::from(
        "// Generated from orchestration/connect.yaml by build_support/generate.rs.\n",
    );
    let mut names = BTreeSet::new();
    for regions in region_groups(m) {
        if !names.insert(group_name(m, &regions)) {
            return Err(format!("duplicate group module for {regions:?}"));
        }
        typed_group(&mut rust, m, &regions, superseded)?;
    }
    rust.push_str("/// Invoke `$mac!(group_module)` for every group.\n#[cfg(test)]\nmacro_rules! for_each_group { ($mac:ident) => {\n");
    for name in &names {
        writeln!(rust, "$mac!({name});").unwrap();
    }
    rust.push_str("}; }\n");
    Ok(rust)
}
