#![allow(clippy::unwrap_used)] // Panics are deliberate assertions in these tests.
//! Boundary checks over the workspace sources.

use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if path.is_dir() {
            if name != "target" && !name.starts_with('.') {
                rust_files(&path, out);
            }
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
}

/// `Session::project_permit` (feature `store-projection`) is a listed
/// boundary exception for connect-service's Store-path projection. Feature
/// unification makes it callable from any crate in the build, so this fails
/// if anything but connect-service's registry projection
/// (`session_runtime.rs`, and its unit tests), or this crate's definition
/// and tests, names it.
/// Every workspace member directory, read from the root `Cargo.toml`.
fn workspace_members(root: &Path) -> Vec<PathBuf> {
    let manifest = std::fs::read_to_string(root.join("Cargo.toml")).expect("root manifest");
    let start = manifest.find("members").expect("workspace members");
    let list = &manifest[start..];
    let list = &list[list.find('[').expect("members list") + 1..];
    let list = &list[..list.find(']').expect("members list end")];
    list.split(',')
        .map(|entry| entry.trim().trim_matches('"'))
        .filter(|entry| !entry.is_empty())
        .map(|entry| root.join(entry))
        .collect()
}

#[test]
fn only_the_service_projection_calls_project_permit() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let members = workspace_members(&root);
    assert!(members.len() >= 10, "too few members: {members:?}");
    let mut files = Vec::new();
    for member in &members {
        assert!(
            member.is_dir(),
            "missing workspace member {}",
            member.display()
        );
        rust_files(member, &mut files);
    }
    assert!(
        members.iter().any(|m| m.ends_with("examples/review-loop")),
        "examples are workspace members and must be scanned"
    );
    assert!(files.len() > 50, "walked too few files: {}", files.len());
    let allowed = |path: &Path| {
        let p = path.to_string_lossy().replace('\\', "/");
        p.contains("/connect-service/src/session_runtime.rs")
            || p.ends_with("/connect-service/src/session_runtime/tests.rs")
            || p.contains("/connect-session-runtime/src/session.rs")
            || p.contains("/connect-session-runtime/tests/")
    };
    let offenders: Vec<String> = files
        .iter()
        .filter(|f| !allowed(f))
        .filter(|f| std::fs::read_to_string(f).is_ok_and(|text| text.contains("project_permit")))
        .map(|f| f.display().to_string())
        .collect();
    assert!(
        offenders.is_empty(),
        "project_permit called outside the service projection: {offenders:?}"
    );
}
