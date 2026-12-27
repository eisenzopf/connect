#![allow(clippy::unwrap_used)] // Build-time generator: writing into a String cannot fail, and a malformed chart must abort the build.
#[path = "build_support/generate.rs"]
mod generate;
#[path = "build_support/model.rs"]
mod model;
#[path = "build_support/recovery.rs"]
mod recovery;
#[path = "build_support/superseded.rs"]
mod superseded;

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

/// V2 row IDs, for the superseded-row list.
fn v2_row_ids(v2: &[u8]) -> Result<std::collections::BTreeSet<String>, Box<dyn Error>> {
    let v2: serde_json::Value = serde_json::from_slice(v2)?;
    Ok(v2["transitions"]
        .as_array()
        .ok_or("orchestration/history/v2.yaml: no transitions")?
        .iter()
        .filter_map(|row| row["id"].as_str().map(str::to_owned))
        .collect())
}

fn main() -> Result<(), Box<dyn Error>> {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=build_support");
    // An offline SDK crate carries its normalized manifest and the exact
    // compiler inputs together. Never search outside that standalone crate.
    let root = if Path::new("Cargo.toml.connect-source").is_file() {
        Path::new(".")
    } else {
        Path::new("../..")
    };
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
    let active: std::collections::BTreeSet<String> =
        chart.transitions.iter().map(|row| row.id.clone()).collect();
    let manifest = read_input(root, "orchestration/superseded-v2-rows.json")?;
    let superseded = superseded::validate(
        &manifest,
        &v2_row_ids(&read_input(root, "orchestration/history/v2.yaml")?)?,
        &active,
        predecessors.iter().any(|(v, _)| matches!(v, 1 | 2)),
    )?;
    let historical = superseded::history_only(&manifest, &active)?;
    let mut excluded = superseded.clone();
    excluded.extend(
        historical
            .iter()
            .filter(|id| !superseded.contains(id))
            .cloned(),
    );
    let output = generate::generate_with(&chart, &digest, &excluded)?;
    let dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing Cargo OUT_DIR")?);
    fs::write(dir.join("connect.yaml"), source)?;
    fs::write(dir.join("model.rs"), output.dispatch)?;
    fs::write(dir.join("typed.rs"), output.typed)?;
    fs::write(dir.join("native_handoff_recovery.rs"), policy)?;
    fs::write(
        dir.join("runtime_groups.rs"),
        format!(
            "pub const SUPERSEDED_V2_ROWS: &[&str] = &{superseded:?};\n\
             pub const HISTORY_ONLY_ROWS: &[&str] = &{historical:?};\n\
             pub const RUNTIME_EXCLUDED_ROWS: &[&str] = &{excluded:?};\n"
        ),
    )?;
    fs::write(dir.join("registry.json"), output.registry)?;
    fs::write(dir.join("transitions.md"), output.table)?;
    fs::write(dir.join("regions.mmd"), output.diagram)?;
    fs::write(dir.join("index.html"), output.html)?;
    Ok(())
}
