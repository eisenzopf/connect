//! Build-only registry closure of the chart compiler. Workspace metadata
//! includes optional features and target-specific edges even when the local
//! host never compiles them. Pin those edges too.
use super::{check_closures, inputs, metadata, DepKind, NodeDep};

pub(super) const REGISTRY: &[(&str, &str)] = &[
    ("block-buffer", "0.10.4"),
    ("bumpalo", "3.20.3"),
    ("cfg-if", "1.0.5"),
    ("const-oid", "0.9.6"),
    ("cpufeatures", "0.2.17"),
    ("critical-section", "1.2.0"),
    ("crypto-common", "0.1.7"),
    ("digest", "0.10.7"),
    ("futures-channel", "0.3.34"),
    ("futures-core", "0.3.34"),
    ("futures-io", "0.3.34"),
    ("futures-macro", "0.3.34"),
    ("futures-sink", "0.3.34"),
    ("futures-task", "0.3.34"),
    ("futures-util", "0.3.34"),
    ("generic-array", "0.14.7"),
    ("getrandom", "0.2.17"),
    ("itoa", "1.0.18"),
    ("js-sys", "0.3.106"),
    ("libc", "0.2.190"),
    ("memchr", "2.8.3"),
    ("once_cell", "1.21.4"),
    ("pin-project-lite", "0.2.17"),
    ("portable-atomic", "1.15.0"),
    ("rand_core", "0.6.4"),
    ("serde_json", "1.0.151"),
    ("sha2", "0.10.9"),
    ("slab", "0.4.12"),
    ("subtle", "2.6.1"),
    ("syn", "2.0.119"),
    ("typenum", "1.20.1"),
    ("version_check", "0.9.5"),
    ("wasi", "0.11.1+wasi-snapshot-preview1"),
    ("wasm-bindgen", "0.2.129"),
    ("wasm-bindgen-macro", "0.2.129"),
    ("wasm-bindgen-macro-support", "0.2.129"),
    ("wasm-bindgen-shared", "0.2.129"),
    ("zeroize", "1.9.1"),
    ("zeroize_derive", "1.5.0"),
    ("zmij", "1.0.23"),
];

#[test]
fn a_chart_build_dependency_cannot_leak_onto_the_live_path() {
    let mut meta = metadata(&inputs().0);
    let id = |name: &str| {
        meta.packages
            .iter()
            .find(|p| p.name == name)
            .expect("package")
            .id
            .clone()
    };
    let runtime = id("connect-session-runtime");
    let json = id("serde_json");
    let node = meta
        .resolve
        .nodes
        .iter_mut()
        .find(|n| n.id == runtime)
        .expect("runtime");
    node.deps.push(NodeDep {
        pkg: json,
        dep_kinds: vec![DepKind { kind: None }],
    });
    let errors = check_closures(&meta);
    assert!(
        errors
            .iter()
            .any(|e| e.ends_with("connect-session-runtime -> serde_json")),
        "{errors:?}"
    );
}
