#[path = "build_support/generate.rs"]
mod generate;
#[path = "build_support/model.rs"]
mod model;

use sha2::{Digest, Sha256};
use std::env;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

fn read_input(root: &Path, path: &str) -> std::io::Result<Vec<u8>> {
    let path = root.join(path);
    println!("cargo:rerun-if-changed={}", path.display());
    fs::read(&path).map_err(|e| std::io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=build_support");
    let root = Path::new("../..");
    let source = read_input(root, "orchestration/connect.yaml")?;
    let audit = read_input(
        root,
        "docs/developer/connect-orchestration-contract-audit.json",
    )?;
    let ledger = read_input(
        root,
        "docs/developer/connect-orchestration-state-machine-plan.json",
    )?;
    let refs = model::References::parse(&audit, &ledger)?;
    let chart: model::Chart = serde_json::from_slice(&source)?;
    model::validate(&chart, &refs, root)?;
    for path in chart
        .transitions
        .iter()
        .flat_map(|row| &row.contract_paths)
        .filter(|p| p.starts_with("docs/decisions/"))
        .collect::<std::collections::BTreeSet<_>>()
    {
        println!("cargo:rerun-if-changed={}", root.join(path).display());
    }

    let digest = format!("{:x}", Sha256::digest(&source));
    let output = generate::generate(&chart, &digest)?;
    let dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing Cargo OUT_DIR")?);
    fs::write(dir.join("model.rs"), output.dispatch)?;
    fs::write(dir.join("registry.json"), output.registry)?;
    fs::write(dir.join("transitions.md"), output.table)?;
    fs::write(dir.join("regions.mmd"), output.diagram)?;
    fs::write(dir.join("index.html"), output.html)?;
    Ok(())
}
