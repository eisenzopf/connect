//! Read production sources for tests that forbid a statement outside its owner.
use std::path::{Path, PathBuf};

/// Every production Rust source below `root`, without its inline tests.
pub(crate) fn production(root: &Path) -> Vec<(PathBuf, String)> {
    let mut folders = vec![root.to_owned()];
    let mut sources = Vec::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "tests" && name != "target" {
                    folders.push(path);
                }
            } else if name.ends_with(".rs") && !name.contains("test") {
                let source = std::fs::read_to_string(&path).unwrap();
                sources.push((path, without_tests(&source)));
            }
        }
    }
    sources
}

/// The source without its `mod tests` blocks and single test functions. Code
/// after them is kept. A block ends at the brace that closes its indentation.
fn without_tests(source: &str) -> String {
    let mut kept = String::with_capacity(source.len());
    let mut close: Option<String> = None;
    for line in source.lines() {
        if let Some(end) = &close {
            if line == end {
                close = None;
            }
            continue;
        }
        let code = line.trim_start();
        if code == "mod tests {" || code == "#[test]" {
            close = Some(format!("{}}}", &line[..line.len() - code.len()]));
            continue;
        }
        kept.push_str(line);
        kept.push('\n');
    }
    assert!(close.is_none(), "a test block never ends");
    kept
}

#[test]
fn code_after_a_test_block_is_still_read() {
    let source = "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn b() {\n    }\n}\nfn c() {}\n#[test]\nfn d() {\n}\nfn e() {}\n";
    assert_eq!(
        without_tests(source),
        "fn a() {}\n#[cfg(test)]\nfn c() {}\nfn e() {}\n"
    );
}
