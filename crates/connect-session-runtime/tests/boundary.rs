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
#[test]
fn only_the_service_projection_calls_project_permit() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    rust_files(&crates, &mut files);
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
