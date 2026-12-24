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
                let end = ["mod tests {", "\n#[test]\n"]
                    .iter()
                    .filter_map(|start| source.find(start))
                    .min()
                    .unwrap_or(source.len());
                sources.push((path, source[..end].to_owned()));
            }
        }
    }
    sources
}
