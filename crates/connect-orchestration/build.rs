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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Superseded {
    #[allow(dead_code)]
    description: String,
    rows: Vec<SupersededRow>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SupersededRow {
    id: String,
    rule: String,
    replaced_by: Vec<String>,
}

/// V2 rows replaced by an approved rule. Each must be a frozen V2 row and
/// each replacement a V3 row of the active chart. A listed row may already be
/// absent from the active chart; runtime groups exclude it either way.
fn superseded_rows(
    chart: &model::Chart,
    v2: &[u8],
    list: &[u8],
) -> Result<Vec<String>, Box<dyn Error>> {
    let v2: serde_json::Value = serde_json::from_slice(v2)?;
    let v2_ids: std::collections::BTreeSet<&str> = v2["transitions"]
        .as_array()
        .ok_or("orchestration/history/v2.yaml: no transitions")?
        .iter()
        .filter_map(|row| row["id"].as_str())
        .collect();
    let active: std::collections::BTreeSet<&str> = chart
        .transitions
        .iter()
        .map(|row| row.id.as_str())
        .collect();
    let list: Superseded = serde_json::from_slice(list)?;
    let mut seen = std::collections::BTreeSet::new();
    for row in &list.rows {
        let id = row.id.as_str();
        if !seen.insert(id) || !v2_ids.contains(id) || row.rule.is_empty() {
            return Err(format!("superseded-v2-rows.json: {id} is not a distinct V2 row").into());
        }
        for next in &row.replaced_by {
            if v2_ids.contains(next.as_str()) || !active.contains(next.as_str()) {
                return Err(format!("superseded-v2-rows.json: {id} replacement {next}").into());
            }
        }
    }
    Ok(list.rows.into_iter().map(|row| row.id).collect())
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
    let superseded = superseded_rows(
        &chart,
        &read_input(root, "orchestration/history/v2.yaml")?,
        &read_input(root, "orchestration/superseded-v2-rows.json")?,
    )?;
    let output = generate::generate(&chart, &digest)?;
    let dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing Cargo OUT_DIR")?);
    fs::write(dir.join("model.rs"), output.dispatch)?;
    fs::write(dir.join("typed.rs"), output.typed)?;
    fs::write(dir.join("native_handoff_recovery.rs"), policy)?;
    fs::write(
        dir.join("runtime_groups.rs"),
        format!("pub const SUPERSEDED_V2_ROWS: &[&str] = &{superseded:?};\n"),
    )?;
    fs::write(dir.join("registry.json"), output.registry)?;
    fs::write(dir.join("transitions.md"), output.table)?;
    fs::write(dir.join("regions.mmd"), output.diagram)?;
    fs::write(dir.join("index.html"), output.html)?;
    Ok(())
}
