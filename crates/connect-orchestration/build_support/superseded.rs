//! The V2 rows an approved rule replaced (`orchestration/superseded-v2-rows.json`).
use serde::Deserialize;
use std::collections::BTreeSet;

/// Rule IDs the owner approved into the chart.
pub const APPROVED_RULES: &[&str] = &[
    "D1", "D2", "D3", "D4", "D5", "D6", "D7", "D8", "D9", "D10", "D11", "D12", "D13", "D14", "C2",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    #[allow(dead_code)]
    description: String,
    rows: Vec<Row>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    id: String,
    rule: String,
    #[serde(default)]
    replaced_by: Vec<String>,
    #[serde(default)]
    refused: Option<String>,
}

/// Check the list and return its row IDs in order. Each row is a distinct
/// frozen V2 row under an approved rule, with either a non-empty
/// `replaced_by` naming active non-V2 rows or a `refused` reason, never both.
/// A listed row may be absent from the active chart only when the active
/// release reads no V1 or V2 original (`reads_predecessor_rules` false).
pub fn validate(
    list: &[u8],
    v2_ids: &BTreeSet<String>,
    active_ids: &BTreeSet<String>,
    reads_predecessor_rules: bool,
) -> Result<Vec<String>, String> {
    let list: List = serde_json::from_slice(list).map_err(|e| e.to_string())?;
    let mut seen = BTreeSet::new();
    for row in &list.rows {
        let id = row.id.as_str();
        let fail = |why: &str| Err(format!("superseded-v2-rows.json: {id}: {why}"));
        if !seen.insert(id) || !v2_ids.contains(id) {
            return fail("not a distinct V2 row");
        }
        if !APPROVED_RULES.contains(&row.rule.as_str()) {
            return fail(&format!("rule {} is not an approved rule", row.rule));
        }
        match (&row.refused, row.replaced_by.is_empty()) {
            (None, false) => {}
            (Some(reason), true) if !reason.trim().is_empty() => {}
            _ => return fail("needs a non-empty replaced_by or a refused reason, not both"),
        }
        for next in &row.replaced_by {
            if v2_ids.contains(next) || !active_ids.contains(next) {
                return fail(&format!("replacement {next} is not an active V3 row"));
            }
        }
        if reads_predecessor_rules && !active_ids.contains(id) {
            return fail("removed while the release still reads V1 or V2 originals");
        }
    }
    Ok(list.rows.into_iter().map(|row| row.id).collect())
}
