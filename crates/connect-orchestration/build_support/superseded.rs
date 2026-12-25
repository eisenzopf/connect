//! The V2 rows an approved rule replaced (`orchestration/superseded-v2-rows.json`).
use serde::Deserialize;
use std::collections::BTreeSet;

/// Rule IDs the owner approved into the chart.
pub const APPROVED_RULES: &[&str] = &[
    "D1",
    "D2",
    "D3",
    "D4",
    "D5",
    "D6",
    "D7",
    "D8",
    "D9",
    "D10",
    "D11",
    "D12",
    "D13",
    "D14",
    "C2",
    "ALIGN-004",
    "ALIGN-018",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    #[allow(dead_code)]
    description: String,
    rows: Vec<Row>,
    history_only: Vec<String>,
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

/// The December 14 correction also retires one V3 selector. The rules for a
/// person who is gone from a private consultation retire ten V3 rows and two
/// V2 rows, the rule that private audio was heard before a handoff retires
/// two more, and the lost call rules (ALIGN-029) retire two that let an unknown
/// hold end unguarded. These exact reviewed inputs may remain in the historical
/// tables but no caller of the service interpreter or typed steps may dispatch
/// them.
pub fn history_only(list: &[u8], active: &BTreeSet<String>) -> Result<Vec<String>, String> {
    let list: List = serde_json::from_slice(list).map_err(|e| e.to_string())?;
    let reviewed = [
        "ORCH-CLOSE/conversation.close",
        "ORCH-CLOSE/idle-expiry",
        "ORCH-INVITE/first",
        "ORCH-INVITE/additional",
        "ORCH-SESSION-START/open-solo",
        "ORCH-CONSULT/connection-ended-reserving",
        "ORCH-CONSULT/party-fenced-reserving",
        "ORCH-CONSULT/connection-ended-preparing",
        "ORCH-CONSULT/party-fenced-preparing",
        "ORCH-CONSULT/handoff-unpublished",
        "ORCH-CONSULT/handoff-unpublished-consultant-fenced",
        "ORCH-CONSULT/handoff-unpublished-agent-fenced",
        "ORCH-CONSULT/consultant-fenced",
        "ORCH-CONSULT/agent-fenced",
        "ORCH-RETURN/refused",
        "ORCH-CONSULT/consult.applied",
        "ORCH-RETURN/restored",
        "ORCH-HANDOFF/begin-linked",
        "ORCH-HANDOFF/begin-linked-ephemeral",
        "ORCH-OPERATION/capacity-release",
        "ORCH-OPERATION/capacity-live",
    ];
    let replacements = [
        "ORCH-INVITE/solo",
        "ORCH-CONSULT/anyone-gone-preparing",
        "ORCH-CONSULT/anyone-gone-reserving",
        "ORCH-CONSULT/applied-parties-present",
        "ORCH-CONSULT/applied-party-gone",
        "ORCH-CONSULT/handoff-unpublished-parties-present",
        "ORCH-CONSULT/handoff-unpublished-party-gone",
        "ORCH-CONSULT/party-gone",
        "ORCH-HANDOFF/begin-linked-ephemeral-heard",
        "ORCH-HANDOFF/begin-linked-heard",
        "ORCH-RETURN/refused-parties-present",
        "ORCH-RETURN/refused-party-gone",
        "ORCH-RETURN/restored-remote-alone",
        "ORCH-RETURN/restored-remote-alone-consultant-gone",
        "ORCH-RETURN/restored-with-agent",
        "ORCH-RETURN/restored-with-agent-consultant-gone",
        "ORCH-OPERATION/capacity-release-known",
        "ORCH-OPERATION/capacity-live-started",
    ];
    if list.history_only != reviewed
        || !reviewed.iter().all(|id| active.contains(*id))
        || !replacements.iter().all(|id| active.contains(*id))
    {
        return Err("unreviewed historical selectors".into());
    }
    Ok(list.history_only)
}
