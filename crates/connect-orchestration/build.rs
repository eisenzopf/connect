#[path = "build_support/generate.rs"]
mod generate;
#[path = "build_support/model.rs"]
mod model;
#[path = "build_support/recovery.rs"]
mod recovery;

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
    let chart: model::Chart = serde_json::from_slice(&source)?;
    // The chart's references into the documentation (contract audit, proof
    // ledger, decision records) are checked only with feature
    // `docs-validation`, which this crate's own tests turn on. Dependents
    // such as the runtime get the compiled chart without reading docs, so a
    // documentation edit cannot break their build.
    if env::var_os("CARGO_FEATURE_DOCS_VALIDATION").is_some() {
        let audit = read_input(
            root,
            "docs/developer/connect-orchestration-contract-audit.json",
        )?;
        let ledger = read_input(
            root,
            "docs/developer/connect-orchestration-state-machine-plan.json",
        )?;
        let refs = model::References::parse(&audit, &ledger)?;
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
    } else {
        model::validate_structure(&chart)?;
    }

    let digest = format!("{:x}", Sha256::digest(&source));
    let catalog: recovery::Catalog = serde_json::from_slice(&read_input(
        root,
        "orchestration/native-handoff-recovery.json",
    )?)?;
    let version = chart.model_version;
    let predecessors = catalog.predecessors(version, &digest)?;
    let policy = format!(
        "pub const MODEL_VERSION: u32 = {version};\nconst NATIVE_HANDOFF_PREDECESSORS: &[(u32, &str)] = &{predecessors:?};\n"
    );
    let output = generate::generate(&chart, &digest)?;
    let dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing Cargo OUT_DIR")?);
    fs::write(dir.join("model.rs"), output.dispatch)?;
    fs::write(dir.join("typed.rs"), output.typed)?;
    fs::write(dir.join("native_handoff_recovery.rs"), policy)?;
    fs::write(dir.join("registry.json"), output.registry)?;
    fs::write(dir.join("transitions.md"), output.table)?;
    fs::write(dir.join("regions.mmd"), output.diagram)?;
    fs::write(dir.join("index.html"), output.html)?;
    Ok(())
}
