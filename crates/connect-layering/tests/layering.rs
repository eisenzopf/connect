//! Fails when a workspace crate gains a dependency that
//! `allowed-dependencies.toml` does not list.
//!
//! Checked: every dependency of every workspace member (normal, dev and build,
//! any target, optional or not) whose package is another workspace member or a
//! restricted external crate. Unknown members fail too, so a new crate has to
//! declare its allowed dependencies on day one. Entries the manifests no longer
//! use are reported as warnings, not failures, so deleting an edge during the
//! migration never breaks this test.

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
            "--no-deps",
            "--offline",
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
                    warnings.push(format!(
                        "{}: allowed {kind} dependency on {dep} is no longer used; remove it from the list",
                        package.name
                    ));
                }
            }
        }
    }
    (errors, warnings)
}

#[test]
fn workspace_dependencies_follow_the_layering_rule() {
    // Overrides exist so the failure cases can be demonstrated on a scratch copy.
    let manifest = std::env::var_os("CONNECT_LAYERING_MANIFEST")
        .map(PathBuf::from)
        .unwrap_or_else(|| crate_dir().join("../../Cargo.toml"));
    let rules_path = std::env::var_os("CONNECT_LAYERING_RULES")
        .map(PathBuf::from)
        .unwrap_or_else(|| crate_dir().join("allowed-dependencies.toml"));
    let (errors, warnings) = check(&metadata(&manifest), &rules_at(&rules_path));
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
