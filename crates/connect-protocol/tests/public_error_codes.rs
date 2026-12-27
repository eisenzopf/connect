//! Every server error code either has its own public problem or is listed as
//! never reaching the public canonical path. An unlisted code would answer
//! 500 internal, so a new code must be placed deliberately.
use connect_protocol::canonical_http::{NEVER_PUBLIC, PROBLEMS};
use std::path::Path;

fn sources(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_dir() {
            if name != "tests" {
                sources(&path, out);
            }
        } else if name.ends_with(".rs") && !name.ends_with("tests.rs") && !name.contains("_tests") {
            out.push(path);
        }
    }
}

fn codes(text: &str) -> Vec<String> {
    let text = text.split("#[cfg(test)]\nmod").next().unwrap();
    let mut found = Vec::new();
    for (at, _) in text.match_indices("Error::new(") {
        let rest = text[at + "Error::new(".len()..].trim_start();
        if let Some(rest) = rest.strip_prefix('"') {
            let code: String = rest.chars().take_while(|c| *c != '"').collect();
            if !code.is_empty()
                && code
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
            {
                found.push(code);
            }
        }
    }
    found
}

#[test]
fn every_server_error_code_is_mapped_or_listed_as_never_public() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for krate in [
        "connect-protocol",
        "connect-durable",
        "connect-store",
        "connect-session-runtime",
        "connect-service",
        "connect-server",
    ] {
        sources(&root.join(krate).join("src"), &mut files);
    }
    assert!(files.len() > 100, "scanned {} files", files.len());
    let mut unplaced = std::collections::BTreeSet::new();
    let mut total = 0;
    for file in files {
        for code in codes(&std::fs::read_to_string(&file).unwrap()) {
            total += 1;
            if !PROBLEMS.iter().any(|(name, ..)| *name == code)
                && !NEVER_PUBLIC.contains(&code.as_str())
            {
                unplaced.insert(format!(
                    "{code} ({})",
                    file.strip_prefix(root).unwrap().display()
                ));
            }
        }
    }
    assert!(total > 500, "found {total} producers");
    assert!(
        unplaced.is_empty(),
        "codes with no public problem: {unplaced:#?}"
    );
}
