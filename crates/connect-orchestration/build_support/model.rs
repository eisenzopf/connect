use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;

type Table<T> = BTreeMap<String, T>;
type Names = BTreeSet<String>;

// serde's default map deserializer silently keeps the last duplicate key.
fn unique<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Table<T>, D::Error> {
    struct Unique<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> Visitor<'de> for Unique<T> {
        type Value = Table<T>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("an object with unique keys")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut result = Table::new();
            while let Some((key, value)) = map.next_entry::<String, T>()? {
                if result.contains_key(&key) {
                    return Err(A::Error::custom(format!("duplicate key {key}")));
                }
                result.insert(key, value);
            }
            Ok(result)
        }
    }
    d.deserialize_map(Unique(PhantomData))
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Kind {
    Token,
    Bool,
    U64,
    TrackSet,
}

impl Kind {
    pub fn rust(self) -> &'static str {
        match self {
            Self::Token => "Token",
            Self::Bool => "Bool",
            Self::U64 => "U64",
            Self::TrackSet => "TokenSet",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Op {
    True,
    Eq,
    SetEq,
    Lt,
    Ge,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Region {
    pub initial: String,
    pub states: Vec<String>,
    pub scope: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Event {
    pub origin: String,
    pub source: String,
    #[serde(deserialize_with = "unique")]
    pub fields: Table<Kind>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Guard {
    pub operator: Op,
    pub left: String,
    // Required by the grammar even when null.
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub right: Option<String>,
    pub meaning: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Effect {
    pub owner: String,
    pub args_type: String,
    pub symbol: String,
    pub completion: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub id: String,
    pub family: String,
    pub on: String,
    #[serde(deserialize_with = "unique")]
    pub from: Table<Vec<String>>,
    pub guards: Vec<String>,
    #[serde(deserialize_with = "unique")]
    pub assign: Table<String>,
    pub emit: Vec<String>,
    pub contract_paths: Vec<String>,
    pub proof: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Chart {
    // The initial frozen chart predates the explicit release number. Its byte
    // digest must still match the reviewed release catalog at compile time.
    #[serde(default = "initial_version")]
    pub model_version: u32,
    pub format: String,
    pub encoding: String,
    #[serde(deserialize_with = "unique")]
    pub regions: Table<Region>,
    #[serde(deserialize_with = "unique")]
    pub types: Table<String>,
    #[serde(deserialize_with = "unique")]
    pub events: Table<Event>,
    #[serde(deserialize_with = "unique")]
    pub guards: Table<Guard>,
    #[serde(deserialize_with = "unique")]
    pub effects: Table<Effect>,
    pub transitions: Vec<Row>,
    #[serde(deserialize_with = "unique")]
    pub facts: Table<Kind>,
    #[serde(deserialize_with = "unique")]
    pub wire_bindings: Table<String>,
}

fn initial_version() -> u32 {
    1
}

#[derive(Deserialize)]
struct Artifact {
    path: String,
}

#[derive(Deserialize)]
struct Family {
    id: String,
    events: Names,
}

#[derive(Deserialize)]
struct Audit {
    artifacts: Vec<Artifact>,
    proposed_transition_rows: Vec<Family>,
}

#[derive(Deserialize)]
struct Proof {
    id: String,
}

#[derive(Deserialize)]
struct Ledger {
    proof_specs: Vec<Proof>,
    vision_proofs: Vec<Proof>,
}

pub struct References {
    contracts: Names,
    proofs: Names,
    families: Table<Names>,
}

impl References {
    pub fn parse(audit: &[u8], ledger: &[u8]) -> Result<Self, serde_json::Error> {
        let audit: Audit = serde_json::from_slice(audit)?;
        let ledger: Ledger = serde_json::from_slice(ledger)?;
        Ok(Self {
            contracts: audit.artifacts.into_iter().map(|a| a.path).collect(),
            proofs: ledger
                .proof_specs
                .into_iter()
                .chain(ledger.vision_proofs)
                .map(|p| p.id)
                .collect(),
            families: audit
                .proposed_transition_rows
                .into_iter()
                .map(|f| (f.id, f.events))
                .collect(),
        })
    }
}

fn check(ok: bool, where_: &str, message: &str) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(format!("{where_}: {message}"))
    }
}

fn distinct(items: &[String], min: usize, where_: &str) -> Result<(), String> {
    check(
        items.len() >= min && items.iter().all(|s| !s.is_empty()),
        where_,
        "missing item",
    )?;
    check(
        items.iter().collect::<BTreeSet<_>>().len() == items.len(),
        where_,
        "duplicate items",
    )
}

const EFFECT_OWNERS: &[(&str, &str)] = &[
    ("adapter", "BoundNativeRequest"),
    ("authority", "BoundFenceChange"),
    ("bulk", "BoundBulkRequest"),
    ("core", "BoundGraphChange"),
    ("executor", "OriginalEffectRequest"),
    ("journal", "BoundJournalMutation"),
    ("notify", "BoundDelivery"),
    ("worker", "BoundWorkerRequest"),
];

fn check_regions_and_effects(m: &Chart) -> Result<(), String> {
    for (name, r) in &m.regions {
        distinct(&r.states, 1, name)?;
        check(
            !name.is_empty() && !r.scope.is_empty() && r.states.contains(&r.initial),
            name,
            "invalid scope or initial state",
        )?;
    }
    for (name, e) in &m.effects {
        check(
            EFFECT_OWNERS.contains(&(e.owner.as_str(), e.args_type.as_str())),
            name,
            "unknown owner or mismatched argument type",
        )?;
        check(
            !e.completion.is_empty()
                && !e.symbol.is_empty()
                && *name == format!("{}.{}", e.owner, e.symbol),
            name,
            "invalid effect descriptor",
        )?;
    }
    for (name, e) in &m.events {
        check(
            !name.is_empty() && !e.origin.is_empty() && !e.source.is_empty(),
            name,
            "empty event identity",
        )?;
        check(
            e.fields.keys().all(|f| !f.is_empty()),
            name,
            "empty event field name",
        )?;
    }
    Ok(())
}

pub fn operand<'a>(
    m: &Chart,
    event: &Event,
    input: &'a str,
) -> Result<(&'static str, &'a str, Kind), String> {
    let Some((namespace, key)) = input.split_once('.') else {
        return Err(format!("invalid operand {input}"));
    };
    let (namespace, map) = match namespace {
        "fact" => ("Fact", &m.facts),
        "event" => ("Event", &event.fields),
        _ => return Err(format!("invalid operand namespace {input}")),
    };
    let kind = *map
        .get(key)
        .ok_or_else(|| format!("unregistered operand {input}"))?;
    Ok((namespace, key, kind))
}

fn check_guard(m: &Chart, event: &Event, name: &str, fields: &mut Names) -> Result<(), String> {
    let guard = m
        .guards
        .get(name)
        .ok_or_else(|| format!("unknown guard {name}"))?;
    check(
        !name.is_empty() && !guard.meaning.is_empty(),
        name,
        "invalid guard declaration",
    )?;
    let mut types = Vec::new();
    for input in std::iter::once(&guard.left).chain(&guard.right) {
        let (namespace, key, kind) = operand(m, event, input)?;
        if namespace == "Event" {
            fields.insert(key.to_owned());
        }
        types.push(kind);
    }
    let valid = match guard.operator {
        Op::True => types == [Kind::Bool],
        Op::Eq => matches!(types.as_slice(), [left, right] if left == right),
        Op::SetEq => types == [Kind::TrackSet, Kind::TrackSet],
        Op::Lt | Op::Ge => types == [Kind::U64, Kind::U64],
    };
    check(valid, name, "incompatible guard operands")
}

fn check_footprint(m: &Chart, row: &Row) -> Result<(), String> {
    check(!row.from.is_empty(), &row.id, "unconditional state match")?;
    for (region, states) in &row.from {
        distinct(states, 1, &row.id)?;
        let def = m
            .regions
            .get(region)
            .ok_or_else(|| format!("{}: unknown region {region}", row.id))?;
        check(
            states.iter().all(|v| def.states.contains(v)),
            &row.id,
            "invalid source state",
        )?;
    }
    for (region, state) in &row.assign {
        check(
            row.from.contains_key(region) && m.regions[region].states.contains(state),
            &row.id,
            "assignment outside guarded region or invalid state",
        )?;
    }
    Ok(())
}

/// Full validation: the chart's own structure plus its references into the
/// documentation (contract audit families, proof ledger, contract paths).
pub fn validate(m: &Chart, refs: &References, root: &Path) -> Result<(), String> {
    validate_with(m, Some(refs), root)
}

/// The chart's own structure only: no documentation file is read, so a
/// documentation edit cannot break a build that does not ask for it.
#[allow(dead_code)] // Used by build.rs when feature `docs-validation` is off.
pub fn validate_structure(m: &Chart) -> Result<(), String> {
    validate_with(m, None, Path::new(""))
}

fn validate_with(m: &Chart, refs: Option<&References>, root: &Path) -> Result<(), String> {
    check(
        m.format == "connect-orchestration-design/1" && !m.encoding.is_empty(),
        "model",
        "unsupported format",
    )?;
    let primitives: Names = ["token", "u64", "bool", "trackSet"]
        .map(str::to_owned)
        .into();
    check(
        m.types.keys().cloned().collect::<Names>() == primitives
            && m.types.values().all(|v| !v.is_empty()),
        "types",
        "unsupported primitive types",
    )?;
    check(
        m.wire_bindings.values().all(|v| !v.is_empty()),
        "wire_bindings",
        "empty binding",
    )?;
    check_regions_and_effects(m)?;
    let mut ids = BTreeSet::new();
    let mut used_guards = Names::new();
    let mut used_effects = Names::new();
    let mut families: Table<Names> = Table::new();
    let mut event_fields: Table<Names> = Table::new();
    let mut index: Table<Vec<&Row>> = Table::new();
    for row in &m.transitions {
        check(
            !row.id.is_empty() && ids.insert(&row.id),
            &row.id,
            "duplicate or empty transition ID",
        )?;
        let event = m
            .events
            .get(&row.on)
            .ok_or_else(|| format!("{}: unknown event {}", row.id, row.on))?;
        if let Some(refs) = refs {
            check(
                refs.families.contains_key(&row.family),
                &row.id,
                "unknown ORCH family",
            )?;
            check(refs.proofs.contains(&row.proof), &row.id, "unknown proof")?;
        }
        distinct(&row.contract_paths, 1, &row.id)?;
        // Contract paths resolve against the documentation (or a clean
        // docs/decisions record) only when references are checked.
        if let Some(refs) = refs {
            for path in &row.contract_paths {
                let clean_decision = path.starts_with("docs/decisions/")
                    && Path::new(path)
                        .components()
                        .all(|p| matches!(p, std::path::Component::Normal(_)));
                check(
                    refs.contracts.contains(path) || clean_decision && root.join(path).is_file(),
                    &row.id,
                    &format!("unresolved contract {path}"),
                )?;
            }
        }
        check_footprint(m, row)?;
        distinct(&row.guards, 1, &row.id)?;
        for name in &row.guards {
            check_guard(
                m,
                event,
                name,
                event_fields.entry(row.on.clone()).or_default(),
            )
            .map_err(|cause| format!("{}: {cause}", row.id))?;
            used_guards.insert(name.clone());
        }
        distinct(&row.emit, 0, &row.id)?;
        for name in &row.emit {
            check(
                m.effects.contains_key(name),
                &row.id,
                &format!("unknown effect {name}"),
            )?;
            used_effects.insert(name.clone());
        }
        let siblings = index.entry(row.on.clone()).or_default();
        for other in siblings.iter() {
            let disjoint = row.from.iter().any(|(region, states)| {
                other
                    .from
                    .get(region)
                    .is_some_and(|allowed| states.iter().all(|v| !allowed.contains(v)))
            });
            check(
                disjoint,
                &row.id,
                &format!("ambiguous state match with {}", other.id),
            )?;
        }
        siblings.push(row);
        families
            .entry(row.family.clone())
            .or_default()
            .insert(event.source.clone());
    }
    for (name, inputs) in refs.iter().flat_map(|refs| &refs.families) {
        check(
            families
                .get(name)
                .is_some_and(|seen| inputs.is_subset(seen)),
            name,
            "missing semantic family input",
        )?;
    }
    for (name, event) in &m.events {
        check(index.contains_key(name), name, "unconsumed event")?;
        check(
            event_fields
                .get(name)
                .is_some_and(|fields| fields.iter().eq(event.fields.keys())),
            name,
            "unconsumed event field",
        )?;
    }
    check(
        used_guards.iter().eq(m.guards.keys()),
        "guards",
        "unreferenced guard",
    )?;
    check(
        used_effects.iter().eq(m.effects.keys()),
        "effects",
        "unreferenced effect",
    )?;
    check_reachability(m)
}

fn check_reachability(m: &Chart) -> Result<(), String> {
    // Structural reachability across region slices, as in the reference compiler.
    let mut reached: Table<Names> = m
        .regions
        .iter()
        .map(|(k, r)| (k.clone(), [r.initial.clone()].into()))
        .collect();
    loop {
        let mut changed = false;
        for row in &m.transitions {
            if row
                .from
                .iter()
                .all(|(k, states)| states.iter().any(|v| reached[k].contains(v)))
            {
                for (k, v) in &row.assign {
                    changed |= reached.get_mut(k).unwrap().insert(v.clone());
                }
            }
        }
        if !changed {
            break;
        }
    }
    for (name, r) in &m.regions {
        check(
            reached[name].len() == r.states.len(),
            name,
            "unreachable state",
        )?;
    }
    Ok(())
}
