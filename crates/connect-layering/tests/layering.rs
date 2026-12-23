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

#[path = "layering/chart_build.rs"]
mod chart_build;

use proc_macro2::{Delimiter, TokenTree};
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
/// by a local path or renamed git crate. Only the orchestration compiler may
/// use its separate serde_json and sha2 build closure. The live runtime graph
/// keeps its original, narrower allow-list even if a package has both roles.
const CLOSURE_RULES: &[(&str, Closure)] = &[
    (
        "connect-session-runtime",
        Closure::Only {
            members: &["connect-call-settlement", "connect-orchestration"],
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
    let linked: BTreeMap<&str, Vec<(&str, bool)>> = meta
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
                .map(|d| {
                    let compiler = names[node.id.as_str()] == "connect-orchestration"
                        && matches!(names[d.pkg.as_str()], "serde_json" | "sha2")
                        && !d.dep_kinds.iter().any(|k| k.kind.is_none());
                    (d.pkg.as_str(), compiler)
                })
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
        // Walk normal and compiler paths separately. A second edge to a
        // compiler package must not make it available to live Session code.
        let start = (root.id.as_str(), false);
        let mut parent = BTreeMap::new();
        let mut queue = std::collections::VecDeque::from([start]);
        let mut seen = BTreeSet::from([start]);
        while let Some((id, compiler)) = queue.pop_front() {
            for &(dep, build) in linked.get(id).into_iter().flatten() {
                let next = (dep, compiler || build);
                if seen.insert(next) {
                    parent.insert(next, (id, compiler));
                    queue.push_back(next);
                }
            }
        }
        for (id, compiler) in &seen {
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
                        let package = (name, version);
                        !(id.starts_with(CRATES_IO)
                            && (registry.contains(&package)
                                || (*compiler && chart_build::REGISTRY.contains(&package))))
                    }
                }
                Closure::Never(forbidden) => forbidden.contains(&name),
            };
            if !refused {
                continue;
            }
            let mut path = vec![name];
            let mut at = (*id, *compiler);
            while let Some(&up) = parent.get(&at) {
                path.push(names.get(up.0).copied().unwrap_or(up.0));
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

/// Macros that reach native code or pull in source the scan cannot see.
const RUNTIME_FORBIDDEN_MACROS: &[&str] = &[
    "asm",
    "global_asm",
    "naked_asm",
    "include",
    "include_str",
    "include_bytes",
];

/// Attributes that link native code, export symbols or load a module from
/// another path. Also refused anywhere inside `cfg_attr(...)`.
const RUNTIME_FORBIDDEN_ATTRS: &[&str] = &[
    "link",
    "link_name",
    "link_section",
    "no_mangle",
    "export_name",
    "path",
    "unsafe",
];

/// Rust files of the runtime's library (not its integration tests).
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
    let mut out = Vec::new();
    walk(
        &crate_dir().join("../connect-session-runtime/src"),
        &mut out,
    );
    out
}

/// Every forbidden construct in one Rust source text. The text is lexed with
/// proc-macro2, so comments, string contents and spacing cannot hide or fake
/// a match; a file that does not lex is itself refused.
fn forbidden_runtime_uses(text: &str) -> Vec<String> {
    match text.parse::<proc_macro2::TokenStream>() {
        Ok(tokens) => {
            let tokens: Vec<TokenTree> = tokens.into_iter().collect();
            let mut found = Vec::new();
            scan_tokens(&tokens, &mut found);
            found
        }
        Err(e) => vec![format!("does not lex: {e}")],
    }
}

fn is_ident(t: Option<&TokenTree>, name: &str) -> bool {
    matches!(t, Some(TokenTree::Ident(i)) if i == name)
}

fn is_punct(t: Option<&TokenTree>, ch: char) -> bool {
    matches!(t, Some(TokenTree::Punct(p)) if p.as_char() == ch)
}

/// Every identifier anywhere inside `tokens`, groups included.
fn idents_in(tokens: &[TokenTree], out: &mut Vec<String>) {
    for t in tokens {
        match t {
            TokenTree::Ident(i) => out.push(i.to_string()),
            TokenTree::Group(g) => {
                idents_in(&g.stream().into_iter().collect::<Vec<_>>(), out);
            }
            _ => {}
        }
    }
}

fn scan_tokens(tokens: &[TokenTree], found: &mut Vec<String>) {
    for (i, t) in tokens.iter().enumerate() {
        let next = tokens.get(i + 1);
        match t {
            TokenTree::Group(g) => {
                let inner: Vec<TokenTree> = g.stream().into_iter().collect();
                // Attribute body: `#[...]` or `#![...]`.
                let is_attr = g.delimiter() == Delimiter::Bracket
                    && (is_punct(i.checked_sub(1).and_then(|j| tokens.get(j)), '#')
                        || (is_punct(i.checked_sub(1).and_then(|j| tokens.get(j)), '!')
                            && is_punct(i.checked_sub(2).and_then(|j| tokens.get(j)), '#')));
                if is_attr {
                    check_attribute(&inner, found);
                }
                scan_tokens(&inner, found);
            }
            TokenTree::Ident(id) => {
                let name = id.to_string();
                // FFI: `extern "C" {`, `extern {`, `extern $abi`, `extern fn`,
                // and `extern` handed to a macro as a token. Only
                // `extern crate` is allowed.
                if name == "extern" && !is_ident(next, "crate") {
                    let what = match next {
                        Some(TokenTree::Literal(_)) => "extern \"...\"",
                        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => {
                            "extern { ... }"
                        }
                        Some(TokenTree::Punct(p)) if p.as_char() == '$' => {
                            "extern $abi (ABI from a macro)"
                        }
                        _ => "extern outside `extern crate` (e.g. passed to a macro)",
                    };
                    found.push(format!("FFI: {what}"));
                }
                // Macro calls: `name!`.
                if is_punct(next, '!') && RUNTIME_FORBIDDEN_MACROS.contains(&name.as_str()) {
                    found.push(format!("macro {name}!"));
                }
                // `std as x` (extern crate std as x, use std as x).
                if name == "std" && is_ident(next, "as") {
                    found.push("renames std".into());
                }
                // `std::<segment>` and `std::{...}`.
                if name == "std" && is_punct(next, ':') && is_punct(tokens.get(i + 2), ':') {
                    check_std_path(tokens.get(i + 3), found);
                }
            }
            _ => {}
        }
    }
}

fn check_attribute(inner: &[TokenTree], found: &mut Vec<String>) {
    let Some(TokenTree::Ident(first)) = inner.first() else {
        return;
    };
    let first = first.to_string();
    if RUNTIME_FORBIDDEN_ATTRS.contains(&first.as_str()) {
        found.push(format!("attribute #[{first}]"));
    }
    if first == "cfg_attr" {
        let mut names = Vec::new();
        idents_in(&inner[1..], &mut names);
        for name in names {
            if RUNTIME_FORBIDDEN_ATTRS.contains(&name.as_str()) {
                found.push(format!("attribute #[cfg_attr(.., {name})]"));
            }
        }
    }
}

/// `after` is the token following `std::`.
fn check_std_path(after: Option<&TokenTree>, found: &mut Vec<String>) {
    match after {
        Some(TokenTree::Ident(seg)) => {
            let seg = seg.to_string();
            if RUNTIME_FORBIDDEN_STD.contains(&seg.as_str()) {
                found.push(format!("std::{seg}"));
            }
        }
        Some(TokenTree::Punct(p)) if p.as_char() == '*' => found.push("glob import of std".into()),
        Some(TokenTree::Punct(p)) if p.as_char() == '$' => {
            found.push("std::$ (module chosen by a macro)".into())
        }
        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => {
            let inner: Vec<TokenTree> = g.stream().into_iter().collect();
            // First token of each top-level entry (tokens inside nested
            // groups are single Group tokens, so commas split correctly).
            let mut start = true;
            for t in &inner {
                if start {
                    match t {
                        TokenTree::Ident(i) if i == "self" => {
                            found.push("renames std (`self` in a std group)".into())
                        }
                        TokenTree::Ident(i)
                            if RUNTIME_FORBIDDEN_STD.contains(&i.to_string().as_str()) =>
                        {
                            found.push(format!("std::{i}"))
                        }
                        TokenTree::Punct(p) if p.as_char() == '*' => {
                            found.push("glob import of std".into())
                        }
                        TokenTree::Punct(p) if p.as_char() == '$' => {
                            found.push("std::$ (module chosen by a macro)".into())
                        }
                        _ => {}
                    }
                }
                start = is_punct(Some(t), ',');
            }
        }
        _ => {}
    }
}

#[test]
fn runtime_library_code_does_no_io() {
    let mut errors = Vec::new();
    let build = crate_dir().join("../connect-session-runtime/build.rs");
    if build.exists() {
        // No build script today. The change that generates the runtime's
        // transitions from connect.yaml must extend this check to scan the
        // build script and the files it generates before removing this line.
        errors.push(format!(
            "{}: the runtime has no build script yet",
            build.display()
        ));
    }
    for path in runtime_sources() {
        let text = std::fs::read_to_string(&path).expect("read runtime source");
        for found in forbidden_runtime_uses(&text) {
            errors.push(format!("{}: {found}", path.display()));
        }
    }
    assert!(
        errors.is_empty(),
        "connect-session-runtime library code must not do I/O or reach native code:\n  {}",
        errors.join("\n  ")
    );
}

#[test]
fn runtime_scan_catches_spellings() {
    for bad in [
        // std modules, any spelling
        "use std::fs;",
        "fn f() { let x = ::std::fs::read(p); }",
        "use std :: net :: TcpStream;",
        "use std::{io, process::Command};",
        "fn f() { std::os::unix::net::UnixStream::connect(p); }",
        "extern crate std as s;",
        "use std::{fs as f};",
        "use std::{self as s};",
        "use std::{io::{self, Read}, net::TcpStream};",
        "use std::{io, fs as f, fmt};",
        "use std::*;",
        "use ::std as s;",
        "macro_rules! m { ($m:ident) => { std::$m::read(p) } }",
        // native code
        "extern \"C\" { fn open(p: *const u8, f: i32) -> i32; }",
        "extern { fn write(); }",
        "macro_rules! ffi { ($abi:literal) => { extern $abi { fn open(); } } } ffi!(\"C\");",
        "#[link(name = \"sqlite3\")] extern \"C\" {}",
        "macro_rules! e { ($kw:ident) => { $kw \"C\" { fn write(fd: i32); } } } e!(extern);",
        "pub extern fn f() {}",
        "#[cfg_attr(all(), link(name = \"sqlite3\"))] mod m {}",
        "#[cfg_attr(all(), no_mangle)] pub fn f() {}",
        "#[cfg_attr(unix, export_name = \"x\")] pub fn f() {}",
        "fn f() { core::arch::asm!(\"syscall\"); }",
        "global_asm!(\"\");",
        "#[no_mangle] pub fn f() {}",
        "#[unsafe(no_mangle)] pub fn f() {}",
        // code from outside src/
        "#[path = \"/elsewhere.rs\"] mod x;",
        "include!(\"../probe/outside.rs\");",
        "const S: &str = include_str!(\"x\");",
        "include!(concat!(env!(\"OUT_DIR\"), \"/gen.rs\"));",
        // `//` inside a string does not hide the rest of the line
        "const _U: &str = \"//\"; extern \"C\" { fn write(); }",
        // unterminated input is refused
        "fn f() { \"",
    ] {
        assert!(!forbidden_runtime_uses(bad).is_empty(), "missed: {bad}");
    }
    for fine in [
        "use std::sync::Arc;",
        "use std::{collections::BTreeMap, fmt};",
        "use std::{io::{self, Read}, fmt};",
        "// std::fs and extern \"C\" in a comment",
        "/* extern \"C\" { } */",
        "/// Doc: include!(x) and #[link] are only words here.\nfn f() {}",
        "const S: &str = \"extern \\\"C\\\" std::fs include!()\";",
        "use my_std::fs;",
        "extern crate alloc;",
        "#[derive(Debug)] struct S;",
        "#[cfg_attr(test, derive(Debug))] struct S;",
    ] {
        let found = forbidden_runtime_uses(fine);
        assert!(found.is_empty(), "false positive {found:?}: {fine}");
    }
}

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
        if !opted_in {
            errors.push(format!(
                "{} lacks `[lints] workspace = true` in {}",
                package.name, package.manifest_path
            ));
        }
    }
    assert!(
        errors.is_empty(),
        "crates outside the workspace lints (unsafe_code = forbid):\n  {}",
        errors.join("\n  ")
    );
}

/// Builds `fixtures/runtime_io_bypasses.rs` as a scratch crate with the
/// runtime's clippy.toml and checks clippy refuses every line marked BYPASS.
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
