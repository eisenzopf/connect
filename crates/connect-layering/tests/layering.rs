//! Fails when a workspace crate gains a dependency that
//! `allowed-dependencies.toml` does not list.
//!
//! Checked: every dependency of every workspace member (normal, dev and build,
//! any target, optional or not) whose package is another workspace member or a
//! restricted external crate. Unknown members fail too, so a new crate has to
//! declare its allowed dependencies on day one. Entries the manifests no longer
//! use are reported as warnings, so deleting an ordinary edge during the
//! migration never breaks this test; a stale SQLite allowance or "exception"
//! entry fails, so the list stays exact where it matters.
//!
//! On top of the list, `CLOSURE_RULES` are hard-coded design rules over the
//! whole linked dependency closure, which the list cannot override: the
//! runtime never links the Store, durable storage or SQLite, and durable
//! storage never links the runtime or the Store.

use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::Command;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rules {
    /// External crates that need an explicit allowance, like workspace crates.
    restricted: Vec<String>,
    #[serde(rename = "crate")]
    crates: BTreeMap<String, CrateRule>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CrateRule {
    #[serde(default)]
    normal: Vec<String>,
    #[serde(default)]
    dev: Vec<String>,
    #[serde(default)]
    build: Vec<String>,
    /// "kind:dependency" -> reason. Required for every restricted dependency.
    #[serde(default)]
    why: BTreeMap<String, String>,
}

impl CrateRule {
    fn allowed(&self, kind: &str) -> &[String] {
        match kind {
            "dev" => &self.dev,
            "build" => &self.build,
            _ => &self.normal,
        }
    }
}

#[derive(Deserialize)]
struct Metadata {
    packages: Vec<Package>,
    workspace_members: Vec<String>,
    resolve: Resolve,
}

#[derive(Deserialize)]
struct Resolve {
    nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    deps: Vec<NodeDep>,
}

#[derive(Deserialize)]
struct NodeDep {
    pkg: String,
    dep_kinds: Vec<DepKind>,
}

#[derive(Deserialize)]
struct DepKind {
    kind: Option<String>,
}

#[derive(Deserialize)]
struct Package {
    id: String,
    name: String,
    dependencies: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    kind: Option<String>,
}

fn crate_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn rules_at(path: &Path) -> Rules {
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
    toml::from_str(&text).unwrap_or_else(|e| panic!("{} is invalid: {e}", path.display()))
}

fn metadata(manifest: &Path) -> Metadata {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let out = Command::new(cargo)
        .args([
            "metadata",
            "--format-version",
            "1",
            "--all-features",
            "--locked",
            
        ])
        .arg("--manifest-path")
        .arg(manifest)
        .output()
        .expect("cargo metadata runs");
    assert!(
        out.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("cargo metadata JSON")
}

/// Every rule violation, as readable lines, plus warnings for stale entries.
fn check(meta: &Metadata, rules: &Rules) -> (Vec<String>, Vec<String>) {
    let members: BTreeSet<&str> = meta.workspace_members.iter().map(String::as_str).collect();
    let packages: Vec<&Package> = meta
        .packages
        .iter()
        .filter(|p| members.contains(p.id.as_str()))
        .collect();
    let names: BTreeSet<&str> = packages.iter().map(|p| p.name.as_str()).collect();
    let restricted: BTreeSet<&str> = rules.restricted.iter().map(String::as_str).collect();
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    for listed in rules.crates.keys() {
        if !names.contains(listed.as_str()) {
            warnings.push(format!(
                "[crate.{listed}] is not a workspace member any more"
            ));
        }
    }
    for package in &packages {
        let empty = CrateRule::default();
        let rule = match rules.crates.get(&package.name) {
            Some(rule) => rule,
            None => {
                errors.push(format!(
                    "{} is not listed: add [crate.{}] with its allowed dependencies",
                    package.name, package.name
                ));
                &empty
            }
        };
        let mut used = BTreeSet::new();
        for dep in &package.dependencies {
            let guarded =
                names.contains(dep.name.as_str()) || restricted.contains(dep.name.as_str());
            if !guarded {
                continue;
            }
            let kind = dep.kind.as_deref().unwrap_or("normal");
            used.insert((kind.to_string(), dep.name.clone()));
            if !rule.allowed(kind).contains(&dep.name) {
                errors.push(format!(
                    "{} has a {kind} dependency on {} that allowed-dependencies.toml does not allow",
                    package.name, dep.name
                ));
            }
        }
        for kind in ["normal", "dev", "build"] {
            for dep in rule.allowed(kind) {
                if restricted.contains(dep.as_str())
                    && !rule.why.contains_key(&format!("{kind}:{dep}"))
                {
                    errors.push(format!(
                        "{}: allowing restricted {dep} ({kind}) needs a reason under [crate.{}.why]",
                        package.name, package.name
                    ));
                }
                if !used.contains(&(kind.to_string(), dep.clone())) {
                    let message = format!(
                        "{}: allowed {kind} dependency on {dep} is no longer used; remove it from the list",
                        package.name
                    );
                    // A stale SQLite allowance or exception would let the edge
                    // come back unreviewed, so those fail; other stale entries warn.
                    let exception = rule
                        .why
                        .get(&format!("{kind}:{dep}"))
                        .is_some_and(|why| why.starts_with("exception"));
                    if restricted.contains(dep.as_str()) || exception {
                        errors.push(message);
                    } else {
                        warnings.push(message);
                    }
                }
            }
        }
    }
    (errors, warnings)
}

/// Design rules that the allowed list cannot override: for each crate, packages
/// that must not appear anywhere in its normal (linked) dependency closure,
/// however they are reached.
const CLOSURE_RULES: &[(&str, &[&str])] = &[
    (
        "connect-session-runtime",
        &[
            "connect-store",
            "connect-durable",
            "rusqlite",
            "libsqlite3-sys",
            "sqlite",
            "sqlite3-sys",
            "libsql",
        ],
    ),
    (
        "connect-durable",
        &["connect-session-runtime", "connect-store"],
    ),
];

/// Violations of [`CLOSURE_RULES`], each with the path that reaches the package.
fn check_closures(meta: &Metadata) -> Vec<String> {
    let names: BTreeMap<&str, &str> = meta
        .packages
        .iter()
        .map(|p| (p.id.as_str(), p.name.as_str()))
        .collect();
    let normal: BTreeMap<&str, Vec<&str>> = meta
        .resolve
        .nodes
        .iter()
        .map(|node| {
            let deps = node
                .deps
                .iter()
                .filter(|d| d.dep_kinds.iter().any(|k| k.kind.is_none()))
                .map(|d| d.pkg.as_str())
                .collect();
            (node.id.as_str(), deps)
        })
        .collect();
    let members: BTreeSet<&str> = meta.workspace_members.iter().map(String::as_str).collect();
    let mut errors = Vec::new();
    for (root_name, forbidden) in CLOSURE_RULES {
        let root = meta
            .packages
            .iter()
            .find(|p| p.name == *root_name && members.contains(p.id.as_str()))
            .unwrap_or_else(|| panic!("{root_name} is not a workspace member"));
        // Breadth-first walk keeping the first path to each package.
        let mut parent: BTreeMap<&str, &str> = BTreeMap::new();
        let mut queue = std::collections::VecDeque::from([root.id.as_str()]);
        let mut seen = BTreeSet::from([root.id.as_str()]);
        while let Some(id) = queue.pop_front() {
            for dep in normal.get(id).into_iter().flatten() {
                if seen.insert(dep) {
                    parent.insert(dep, id);
                    queue.push_back(dep);
                }
            }
        }
        for id in &seen {
            let name = names.get(id).copied().unwrap_or(id);
            if !forbidden.contains(&name) {
                continue;
            }
            let mut path = vec![name];
            let mut at = *id;
            while let Some(up) = parent.get(at) {
                path.push(names.get(up).copied().unwrap_or(up));
                at = up;
            }
            path.reverse();
            errors.push(format!(
                "{root_name} must not link {name}, reached through {}",
                path.join(" -> ")
            ));
        }
    }
    errors
}

/// The workspace manifest and rules file to check. The scratch-copy overrides
/// are compiled in only with the `demo-overrides` feature, so a stray
/// environment variable cannot point the real check somewhere else.
fn inputs() -> (PathBuf, PathBuf) {
    let manifest = crate_dir().join("../../Cargo.toml");
    let rules = crate_dir().join("allowed-dependencies.toml");
    #[cfg(feature = "demo-overrides")]
    let (manifest, rules) = (
        std::env::var_os("CONNECT_LAYERING_MANIFEST").map_or(manifest, PathBuf::from),
        std::env::var_os("CONNECT_LAYERING_RULES").map_or(rules, PathBuf::from),
    );
    (manifest, rules)
}

#[test]
fn workspace_dependencies_follow_the_layering_rule() {
    let (manifest, rules_path) = inputs();
    let meta = metadata(&manifest);
    let (mut errors, warnings) = check(&meta, &rules_at(&rules_path));
    errors.extend(check_closures(&meta));
    for warning in &warnings {
        eprintln!("warning: {warning}");
    }
    assert!(
        errors.is_empty(),
        "crate layering violations ({}):\n  {}\nSee crates/connect-layering/allowed-dependencies.toml.",
        errors.len(),
        errors.join("\n  ")
    );
}
