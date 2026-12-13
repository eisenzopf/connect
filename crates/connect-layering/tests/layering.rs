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
//! On top of the list, `CLOSURE_RULES` are hard-coded design rules over each
//! crate's whole normal and build dependency closure, which the list cannot
//! override: everything the runtime builds or links must be on a short
//! allow-list (so no storage crate of any kind gets in), and durable storage
//! never links the runtime or the Store.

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
    version: String,
    manifest_path: String,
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

/// What a closure rule permits in a crate's dependency closure.
enum Closure {
    /// Every package in the closure must be one of these workspace members or
    /// one of these crates.io packages at exactly this version.
    Only {
        members: &'static [&'static str],
        registry: &'static [(&'static str, &'static str)],
    },
    /// None of these packages may appear in the closure.
    Never(&'static [&'static str]),
}

/// Source prefix of every package that comes from crates.io. A path, git or
/// other-registry package with the same name does not match.
const CRATES_IO: &str = "registry+https://github.com/rust-lang/crates.io-index#";

/// Design rules that the allowed list cannot override, over each crate's
/// normal and build dependency closure (build scripts and proc macros
/// included), however a package is reached.
///
/// The runtime is an allow-list keyed on source and version, not just name: a
/// deny-list of storage crates cannot keep up with pure-Rust databases
/// (limbo_core, turso_core, redb, sled, ...), and a name alone can be reused
/// by a local path or renamed git crate. Today it links arc-swap and
/// rustversion (arc-swap's build-time helper); it may gain the workspace's
/// connect-orchestration with its serde closure. A version bump in Cargo.lock
/// fails here, so it is seen in review. Wiring connect-orchestration in as a
/// build-dependency will also pull in its build script's crates (serde_json,
/// sha2 and theirs); add them here in that change.
const CLOSURE_RULES: &[(&str, Closure)] = &[
    (
        "connect-session-runtime",
        Closure::Only {
            members: &["connect-orchestration"],
            registry: &[
                ("arc-swap", "1.9.2"),
                ("rustversion", "1.0.23"),
                ("serde", "1.0.229"),
                ("serde_core", "1.0.229"),
                ("serde_derive", "1.0.229"),
                ("proc-macro2", "1.0.107"),
                ("quote", "1.0.47"),
                ("syn", "3.0.6"),
                ("unicode-ident", "1.0.26"),
            ],
        },
    ),
    (
        "connect-durable",
        Closure::Never(&["connect-session-runtime", "connect-store"]),
    ),
];

/// Violations of [`CLOSURE_RULES`], each with the path that reaches the package.
fn check_closures(meta: &Metadata) -> Vec<String> {
    let names: BTreeMap<&str, &str> = meta
        .packages
        .iter()
        .map(|p| (p.id.as_str(), p.name.as_str()))
        .collect();
    let versions: BTreeMap<&str, &str> = meta
        .packages
        .iter()
        .map(|p| (p.id.as_str(), p.version.as_str()))
        .collect();
    // Normal and build edges: everything compiled for or linked into the crate.
    let linked: BTreeMap<&str, Vec<&str>> = meta
        .resolve
        .nodes
        .iter()
        .map(|node| {
            let deps = node
                .deps
                .iter()
                .filter(|d| {
                    d.dep_kinds
                        .iter()
                        .any(|k| matches!(k.kind.as_deref(), None | Some("build")))
                })
                .map(|d| d.pkg.as_str())
                .collect();
            (node.id.as_str(), deps)
        })
        .collect();
    let members: BTreeSet<&str> = meta.workspace_members.iter().map(String::as_str).collect();
    let mut errors = Vec::new();
    for (root_name, rule) in CLOSURE_RULES {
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
            for dep in linked.get(id).into_iter().flatten() {
                if seen.insert(dep) {
                    parent.insert(dep, id);
                    queue.push_back(dep);
                }
            }
        }
        for id in &seen {
            if *id == root.id.as_str() {
                continue;
            }
            let name = names.get(id).copied().unwrap_or(id);
            let refused = match rule {
                Closure::Only {
                    members: allowed_members,
                    registry,
                } => {
                    let is_member = members.contains(id);
                    if is_member {
                        !allowed_members.contains(&name)
                    } else {
                        let version = versions.get(id).copied().unwrap_or("");
                        !(id.starts_with(CRATES_IO) && registry.contains(&(name, version)))
                    }
                }
                Closure::Never(forbidden) => forbidden.contains(&name),
            };
            if !refused {
                continue;
            }
            let mut path = vec![name];
            let mut at = *id;
            while let Some(up) = parent.get(at) {
                path.push(names.get(up).copied().unwrap_or(up));
                at = up;
            }
            path.reverse();
            let why = match rule {
                Closure::Only { .. } => "is not on its hard-coded allow-list of source and version",
                Closure::Never(_) => "is forbidden",
            };
            errors.push(format!(
                "{root_name} must not build or link {name} [{id}] ({why}), reached through {}",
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

/// `std` modules the runtime's library code must not name: it holds live
/// state in memory and does no file, network or process I/O.
const RUNTIME_FORBIDDEN_STD: &[&str] = &["fs", "net", "process", "os"];

/// Rust files of the runtime's library and build script (not its tests).
fn runtime_sources() -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir)
            .expect("runtime source dir")
            .flatten()
        {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs") {
                out.push(path);
            }
        }
    }
    let root = crate_dir().join("../connect-session-runtime");
    let mut out = Vec::new();
    walk(&root.join("src"), &mut out);
    let build = root.join("build.rs");
    if build.exists() {
        out.push(build);
    }
    out
}

/// Offending uses of forbidden `std` modules in one source text, with line
/// comments removed and whitespace collapsed so `std :: fs`, `::std::fs`,
/// `use std::{io, fs}` and `extern crate std as s` are all caught.
fn forbidden_std_uses(text: &str) -> Vec<String> {
    let code: String = text
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join(" ");
    // Collapse whitespace to single spaces, then drop spaces around path and
    // group punctuation, keeping word boundaries elsewhere.
    let mut squashed = code.split_whitespace().collect::<Vec<_>>().join(" ");
    for punct in ["::", "{", "}", ",", "#", "[", "!", "("] {
        squashed = squashed
            .replace(&format!(" {punct}"), punct)
            .replace(&format!("{punct} "), punct);
    }
    let mut found = Vec::new();
    // `std` renamed as a whole: `extern crate std as s`, `use std as s`,
    // `use ::std as s`.
    let renamed = squashed.match_indices("std as ").any(|(at, _)| {
        !squashed[..at]
            .chars()
            .last()
            .is_some_and(|c| c.is_alphanumeric() || c == '_')
    });
    if renamed {
        found.push("renames std".to_string());
    }
    let mut rest = squashed.as_str();
    while let Some(at) = rest.find("std::") {
        let after = &rest[at + 5..];
        let before = rest[..at].chars().last();
        rest = after;
        // `std::` must start a path segment (not e.g. `my_std::`).
        if before.is_some_and(|c| c.is_alphanumeric() || c == '_') {
            continue;
        }
        let entries = match after.strip_prefix('{') {
            Some(group) => top_level_entries(group),
            None => vec![after.to_string()],
        };
        for entry in entries {
            let first: String = entry
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_' || *c == '$' || *c == '*')
                .collect();
            if first == "self" {
                found.push("renames std (`self` in a std group)".to_string());
            } else if first.starts_with('$') {
                found.push(format!("std::{first} (module chosen by a macro)"));
            } else if first.starts_with('*') {
                found.push("glob import of std".to_string());
            } else if RUNTIME_FORBIDDEN_STD.contains(&first.as_str()) {
                found.push(format!("std::{first}"));
            }
        }
    }
    found
}

/// Top-level comma-separated entries of a `{ ... }` group whose opening brace
/// has been stripped, stopping at its matching closing brace.
fn top_level_entries(group: &str) -> Vec<String> {
    let mut entries = vec![String::new()];
    let mut depth = 0usize;
    for c in group.chars() {
        match c {
            '{' => depth += 1,
            '}' if depth == 0 => break,
            '}' => depth -= 1,
            ',' if depth == 0 => {
                entries.push(String::new());
                continue;
            }
            _ => {}
        }
        if let Some(last) = entries.last_mut() {
            last.push(c);
        }
    }
    entries
}

/// Ways to reach native code or the linker without naming std: FFI blocks,
/// link attributes, inline assembly, exported symbols and build-script link
/// directives (system SQLite could come in through any of them).
const RUNTIME_FORBIDDEN_NATIVE: &[&str] = &[
    "extern \"",
    "extern\"",
    "extern{",
    "#[link",
    "#![link",
    "asm!",
    "#[no_mangle",
    "#[export_name",
    "#[unsafe(",
    "rustc-link-lib",
    "rustc-link-search",
    "rustc-link-arg",
];

/// Offending native-code constructs in one source text (same normalization as
/// [`forbidden_std_uses`]; `global_asm!` and `naked_asm!` match `asm!`).
fn forbidden_native_uses(text: &str) -> Vec<String> {
    let code: String = text
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join(" ");
    let mut squashed = code.split_whitespace().collect::<Vec<_>>().join(" ");
    for punct in ["{", "#", "[", "!", "("] {
        squashed = squashed
            .replace(&format!(" {punct}"), punct)
            .replace(&format!("{punct} "), punct);
    }
    RUNTIME_FORBIDDEN_NATIVE
        .iter()
        .filter(|needle| squashed.contains(*needle))
        .map(|needle| format!("native code: `{needle}`"))
        .collect()
}

#[test]
fn runtime_library_code_does_no_io() {
    let mut errors = Vec::new();
    for path in runtime_sources() {
        let text = std::fs::read_to_string(&path).expect("read runtime source");
        for found in forbidden_std_uses(&text)
            .into_iter()
            .chain(forbidden_native_uses(&text))
        {
            errors.push(format!("{}: {found}", path.display()));
        }
    }
    assert!(
        errors.is_empty(),
        "connect-session-runtime library code must not do I/O:\n  {}",
        errors.join("\n  ")
    );
}

#[test]
fn forbidden_std_scan_catches_spellings() {
    for bad in [
        "use std::fs;",
        "let f = ::std::fs::read(p);",
        "use std :: net :: TcpStream;",
        "use std::{io, process::Command};",
        "std::os::unix::net::UnixStream::connect(p)",
        "extern crate std as s;",
        "use std::{fs as f};",
        "use std::{self as s};",
        "use std::{io::{self, Read}, net::TcpStream};",
        "use std::{io, fs as f, fmt};",
        "use std::*;",
        "use ::std as s;",
        "macro_rules! m { ($m:ident) => { std::$m::read(p) } }",
        "use std::os::unix::net::UnixStream;",
    ] {
        assert!(!forbidden_std_uses(bad).is_empty(), "missed: {bad}");
    }
    for fine in [
        "use std::sync::Arc;",
        "use std::{collections::BTreeMap, fmt};",
        "// std::fs is mentioned in a comment",
        "use my_std::fs;",
        "use std::{io::{self, Read}, fmt};",
        "use std::net_ok_name_is_not_net;",
    ] {
        assert!(
            forbidden_std_uses(fine).is_empty(),
            "false positive: {fine}"
        );
    }
}

/// Builds `fixtures/runtime_io_bypasses.rs` as a scratch crate with the
/// runtime's clippy.toml and checks clippy refuses every line marked BYPASS.
#[test]
fn forbidden_native_scan_catches_spellings() {
    for bad in [
        "extern \"C\" { fn open(p: *const u8, f: i32) -> i32; }",
        "extern { fn write(); }",
        "#[link(name = \"sqlite3\")] extern \"C\" {}",
        "# [ link ( name = \"sqlite3\" ) ]",
        "core::arch::asm!(\"syscall\");",
        "global_asm!(\"\");",
        "#[no_mangle] pub fn f() {}",
        "#[unsafe(no_mangle)] pub fn f() {}",
        "println!(\"cargo:rustc-link-lib=sqlite3\");",
    ] {
        assert!(!forbidden_native_uses(bad).is_empty(), "missed: {bad}");
    }
    for fine in [
        "extern crate alloc;",
        "// extern \"C\" in a comment",
        "let external = 1;",
    ] {
        assert!(
            forbidden_native_uses(fine).is_empty(),
            "false positive: {fine}"
        );
    }
}

/// Crates whose `[lints] workspace = true` is landing from the builder's
/// branch (2026-12-13). A listed crate that already opts in only warns, so
/// either merge order passes; delete the entry once it does.
const LINTS_PENDING: &[&str] = &["connect-orchestration", "connect-session-runtime"];

/// Every workspace crate opts into the workspace lints, and those forbid
/// unsafe code, so no crate can declare FFI or raw syscalls unnoticed.
#[test]
fn every_crate_uses_the_workspace_lints() {
    let root = crate_dir().join("../..");
    let workspace: toml::Value =
        toml::from_str(&std::fs::read_to_string(root.join("Cargo.toml")).expect("root manifest"))
            .expect("root manifest TOML");
    assert_eq!(
        workspace["workspace"]["lints"]["rust"]["unsafe_code"].as_str(),
        Some("forbid"),
        "the workspace lints must set unsafe_code = \"forbid\""
    );
    let meta = metadata(&root.join("Cargo.toml"));
    let members: BTreeSet<&str> = meta.workspace_members.iter().map(String::as_str).collect();
    let mut errors = Vec::new();
    for package in meta
        .packages
        .iter()
        .filter(|p| members.contains(p.id.as_str()))
    {
        let text = std::fs::read_to_string(&package.manifest_path).expect("member manifest");
        let manifest: toml::Value = toml::from_str(&text).expect("member manifest TOML");
        let opted_in = manifest
            .get("lints")
            .and_then(|l| l.get("workspace"))
            .and_then(toml::Value::as_bool)
            == Some(true);
        let pending = LINTS_PENDING.contains(&package.name.as_str());
        match (opted_in, pending) {
            (true, true) => eprintln!(
                "warning: {} now uses the workspace lints; remove it from LINTS_PENDING",
                package.name
            ),
            (false, false) => errors.push(format!(
                "{} lacks `[lints] workspace = true` in {}",
                package.name, package.manifest_path
            )),
            _ => {}
        }
    }
    assert!(
        errors.is_empty(),
        "crates outside the workspace lints (unsafe_code = forbid):\n  {}",
        errors.join("\n  ")
    );
}

#[test]
fn runtime_clippy_config_catches_bypasses() {
    let fixture = crate_dir().join("fixtures/runtime_io_bypasses.rs");
    let source = std::fs::read_to_string(&fixture).expect("fixture");
    let marked: BTreeSet<usize> = source
        .lines()
        .enumerate()
        .filter(|(_, line)| line.trim_end().ends_with("// BYPASS"))
        .map(|(i, _)| i + 1)
        .collect();
    assert!(!marked.is_empty());

    let scratch =
        std::env::temp_dir().join(format!("connect-layering-clippy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    std::fs::create_dir_all(scratch.join("src")).expect("scratch dir");
    std::fs::write(
        scratch.join("Cargo.toml"),
        "[package]\nname = \"runtime-io-bypasses\"\nversion = \"0.0.0\"\nedition = \"2021\"\npublish = false\n[workspace]\n",
    )
    .expect("scratch manifest");
    std::fs::copy(&fixture, scratch.join("src/lib.rs")).expect("fixture copy");
    std::fs::copy(
        crate_dir().join("../connect-session-runtime/clippy.toml"),
        scratch.join("clippy.toml"),
    )
    .expect("runtime clippy.toml");
    std::fs::copy(
        crate_dir().join("../../rust-toolchain.toml"),
        scratch.join("rust-toolchain.toml"),
    )
    .expect("toolchain file");

    // `cargo` from PATH so rustup honours the copied rust-toolchain.toml.
    let out = Command::new("cargo")
        .current_dir(&scratch)
        .env_remove("RUSTUP_TOOLCHAIN")
        .env_remove("CARGO_TARGET_DIR")
        .args(["clippy", "--quiet", "--message-format=json"])
        .output()
        .expect("cargo clippy runs");
    let mut reported = BTreeSet::new();
    let mut lints = BTreeSet::new();
    for line in String::from_utf8_lossy(&out.stdout).lines() {
        let Ok(msg) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        let code = msg["message"]["code"]["code"].as_str().unwrap_or("");
        if !code.starts_with("clippy::disallowed_") {
            continue;
        }
        lints.insert(code.to_string());
        for span in msg["message"]["spans"].as_array().into_iter().flatten() {
            // Spans inside a macro point at its definition; follow the
            // expansion back to the invocation.
            let mut at = span;
            while let Some(parent) = at.get("expansion").and_then(|e| e.get("span")) {
                if parent.is_null() {
                    break;
                }
                at = parent;
            }
            for s in [span, at] {
                if let Some(n) = s["line_start"].as_u64() {
                    reported.insert(n as usize);
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(&scratch);
    let missed: Vec<String> = marked
        .difference(&reported)
        .map(|n| {
            format!(
                "line {n}: {}",
                source.lines().nth(n - 1).unwrap_or("").trim()
            )
        })
        .collect();
    assert!(
        !lints.is_empty(),
        "clippy reported no disallowed_* lints; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        missed.is_empty(),
        "connect-session-runtime/clippy.toml lets these I/O bypasses through:\n  {}",
        missed.join("\n  ")
    );
}
