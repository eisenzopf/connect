//! Replace step E-e: the strict replace restatement helpers, one copy
//! shared by the consultation groups, WebTransport and sdk_handles suites.
//! They read a runtime replace's owner phases (Debug strings) and its
//! connect-durable begins, and restate the dropped Store replace effect
//! checks exactly (validator rounds 2 and 3, assertion-map.md).
#![allow(dead_code)]

/// The variant name of an owner phase (its `Debug` form's first word).
pub(crate) fn phase_name(phase: &str) -> &str {
    phase
        .split(|c: char| c == ' ' || c == '{' || c == '(')
        .next()
        .unwrap_or_default()
}
/// Times the owner took the owner-only media effect `phase`: by variant
/// name, or by the whole effect when `phase` names its fields too.
pub(crate) fn phase_count(view: &connect_service::ReplaceInspection, phase: &str) -> usize {
    view.owner.as_ref().map_or(0, |o| {
        o.phases
            .iter()
            .filter(|p| p.as_str() == phase || phase_name(p) == phase)
            .count()
    })
}
/// E-e (validator fix 1): the stage each lifecycle phase belongs to, with
/// the exact sequence a stage that succeeded once at its first attempt
/// takes. Any other sequence in that stage (a repeated begin, an abort or
/// stop, an uncertainty) is what the old "exactly one effect, confirmed,
/// attempt 1" refused.
pub(crate) const STAGES: &[(&str, &[&str], &[&str])] = &[
    (
        "CandidateRetired",
        &[
            "CandidateRetirementBegun",
            "CandidateRetirementUncertain",
            "CandidateRetired",
        ],
        &["CandidateRetirementBegun", "CandidateRetired"],
    ),
    (
        "Prepared",
        &[
            "PreparationBegun",
            "PreparationUncertain",
            "PreparationAborted",
            "Prepared",
            "PreparationStopped",
        ],
        &["PreparationBegun", "Prepared"],
    ),
    (
        "Allocated",
        &[
            "AllocationBegun",
            "AllocationUncertain",
            "Allocated",
            "AllocationStopped",
        ],
        &["AllocationBegun", "Allocated"],
    ),
    (
        "Started",
        &[
            "StartBegun",
            "StartUncertain",
            "Started",
            "StartedCandidateStopped",
            "UncertainStartStopped",
        ],
        &["StartBegun", "Started"],
    ),
    (
        "Committed",
        &[
            "CommitPrepared",
            "Committed",
            "CommitUncertain",
            "CommitNotSubmitted",
        ],
        &["CommitPrepared", "Committed"],
    ),
];
/// E-e (validator fix 1): phase names that record a failed, abandoned,
/// stopped or uncertain step. A replace whose listed steps all succeeded
/// once takes none of them.
pub(crate) fn failure_phase(phase: &str) -> bool {
    let name = phase_name(phase);
    name.contains("Uncertain")
        || name.ends_with("Aborted")
        || name.ends_with("Stopped")
        || name.ends_with("Failed")
        || name.ends_with("NotSubmitted")
        || name.ends_with("Abandoned")
        || phase.contains("ok: false")
}
/// E-e (validator fix 2): the outcome a success phase must carry. A phase
/// with an `ok` field counts only when it is `ok: true`.
pub(crate) fn outcome_ok(phase: &str) -> bool {
    !phase.contains("ok: false")
}
/// E-e (validator fixes 1 and 2): the owner's phases of every listed stage
/// are exactly that stage's success sequence, each success phase carries a
/// successful outcome, the listed successes come in the listed order, and no
/// phase anywhere records a failure, stop, abort or uncertainty.
pub(crate) fn assert_lifecycle(view: &connect_service::ReplaceInspection, phases: &[&str]) {
    let owner = view
        .owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"));
    for phase in phases {
        match STAGES.iter().find(|(outcome, _, _)| outcome == phase) {
            Some((_, family, exact)) => {
                let taken: Vec<&str> = owner
                    .phases
                    .iter()
                    .map(|p| phase_name(p))
                    .filter(|n| family.contains(n))
                    .collect();
                assert_eq!(
                    &taken, exact,
                    "{phase} stage not taken exactly once: {view:?}"
                );
            }
            None => {
                let taken: Vec<&String> = owner
                    .phases
                    .iter()
                    .filter(|p| phase_name(p) == *phase)
                    .collect();
                assert_eq!(taken.len(), 1, "{phase} not taken once: {view:?}");
                assert!(outcome_ok(taken[0]), "{phase} did not succeed: {view:?}");
            }
        }
    }
    let order: Vec<&str> = owner
        .phases
        .iter()
        .map(|p| phase_name(p))
        .filter(|n| phases.contains(n))
        .collect();
    assert_eq!(&order, phases, "listed phases out of order: {view:?}");
    let failed: Vec<&String> = owner.phases.iter().filter(|p| failure_phase(p)).collect();
    assert!(failed.is_empty(), "failure phases {failed:?}: {view:?}");
    if let Err(repeated) = unrepeated_outside_stages(view) {
        panic!("{repeated}");
    }
}
/// E-e (round 3 item 3): the key of an owner phase outside the STAGES
/// families: its variant name plus its `phase:` field when it has one
/// (MediaPhaseBegun/Recorded and TelephonePhase name a phase).
pub(crate) fn phase_key(phase: &str) -> String {
    let name = phase_name(phase);
    match phase.find("phase: ") {
        Some(at) => {
            let field = &phase[at..];
            let end = field.find([',', '}']).unwrap_or(field.len());
            format!("{name} {}", field[..end].trim())
        }
        None => name.to_owned(),
    }
}
/// E-e (round 3 item 3): every owner phase outside the STAGES families
/// (CandidateClaimed, MediaPhaseBegun/Recorded per phase, TelephonePhase per
/// step, the telephone and preflight variants) was taken exactly once. The
/// stage families have exact sequences of their own.
pub(crate) fn unrepeated_outside_stages(
    view: &connect_service::ReplaceInspection,
) -> Result<(), String> {
    let owner = view
        .owner
        .as_ref()
        .ok_or_else(|| format!("owner holds no live replace: {view:?}"))?;
    let mut counts = std::collections::BTreeMap::<String, usize>::new();
    for phase in &owner.phases {
        let name = phase_name(phase);
        if STAGES.iter().any(|(_, family, _)| family.contains(&name)) {
            continue;
        }
        *counts.entry(phase_key(phase)).or_default() += 1;
    }
    let repeated: Vec<_> = counts.into_iter().filter(|(_, n)| *n != 1).collect();
    if repeated.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "phases taken more than once {repeated:?}: {view:?}"
        ))
    }
}
/// E-e (round 3 item 2): "every effect at attempt 1": the owner holds the
/// replace (none fails); no stage begun twice; no stage or phase left
/// uncertain; every phase outside the stages taken once; connect-durable
/// holds at most one dial then at most one cut, each on its explicit
/// provider.
pub(crate) fn single_attempts(view: &connect_service::ReplaceInspection) -> Result<(), String> {
    let owner = view
        .owner
        .as_ref()
        .ok_or_else(|| format!("owner holds no live replace: {view:?}"))?;
    for (outcome, family, exact) in STAGES {
        let begun = exact[0];
        let taken = owner
            .phases
            .iter()
            .filter(|p| phase_name(p) == begun)
            .count();
        if taken > 1 {
            return Err(format!("{outcome} stage begun {taken} times: {view:?}"));
        }
        if owner
            .phases
            .iter()
            .any(|p| family.contains(&phase_name(p)) && phase_name(p).contains("Uncertain"))
        {
            return Err(format!("{outcome} stage uncertain: {view:?}"));
        }
    }
    if owner
        .phases
        .iter()
        .any(|p| phase_name(p).contains("Uncertain"))
    {
        return Err(format!("uncertain phase: {view:?}"));
    }
    unrepeated_outside_stages(view)?;
    let kinds = std::panic::catch_unwind(|| begins(view))
        .map_err(|_| format!("unknown durable provider: {view:?}"))?;
    if !matches!(
        kinds.as_slice(),
        [] | [Begin::Dial] | [Begin::Cut] | [Begin::Dial, Begin::Cut]
    ) {
        return Err(format!("durable begins {kinds:?}: {view:?}"));
    }
    Ok(())
}
pub(crate) fn assert_single_attempts(view: &connect_service::ReplaceInspection) {
    if let Err(problem) = single_attempts(view) {
        panic!("{problem}");
    }
}
/// E-e (round 3 item 2): stage `outcome` took exactly its success sequence.
/// The owner is required.
pub(crate) fn stage_once(view: &connect_service::ReplaceInspection, outcome: &str) -> bool {
    let (_, _, exact) = STAGES
        .iter()
        .find(|(o, _, _)| *o == outcome)
        .unwrap_or_else(|| panic!("no stage {outcome}"));
    stage_sequence(view, outcome) == *exact
}
/// E-e: the media phase `phase` was begun once and recorded once with
/// `ok: true` (bool form of assert_media_phase). The owner is required.
pub(crate) fn media_phase_ok(view: &connect_service::ReplaceInspection, phase: &str) -> bool {
    std::panic::catch_unwind(|| assert_media_phase(view, phase, true)).is_ok()
}
/// E-e (round 3 item 2): the old Store effect providers restated against
/// D6, strictly. Prepare, allocate, start and candidate retirement: that
/// stage took exactly its success sequence. Attach, activate, readiness:
/// the media phase begun once and recorded once `ok: true`. Commit: the
/// commit stage took exactly its success sequence and connect-durable holds
/// exactly one begin, the cut on its explicit provider, confirmed. Was
/// "one `operation_effects` row of that provider, confirmed".
pub(crate) fn replace_confirmed(view: &connect_service::ReplaceInspection, provider: &str) -> bool {
    match provider {
        "native-replacement-prepare" => stage_once(view, "Prepared"),
        "native-replacement-retire" => stage_once(view, "CandidateRetired"),
        "native-replacement-allocate" => stage_once(view, "Allocated"),
        "native-replacement-start" => stage_once(view, "Started"),
        "native-replacement-attach" => media_phase_ok(view, "attach"),
        "native-replacement-activate" => media_phase_ok(view, "activate"),
        "native-replacement-readiness" => media_phase_ok(view, "readiness"),
        "native-replacement-commit" => {
            stage_once(view, "Committed")
                && std::panic::catch_unwind(|| begins(view)).is_ok_and(|b| b == [Begin::Cut])
                && view.durable_effects[0].state == "confirmed"
        }
        other => panic!("no D6 restatement for effect provider {other}"),
    }
}
/// E-e: how many of the old confirmed replace effects hold, strictly (see
/// replace_confirmed): prepare, retire, allocate, start, attach, activate,
/// readiness and commit.
pub(crate) fn replace_confirmed_count(view: &connect_service::ReplaceInspection) -> usize {
    [
        "native-replacement-prepare",
        "native-replacement-retire",
        "native-replacement-allocate",
        "native-replacement-start",
        "native-replacement-attach",
        "native-replacement-activate",
        "native-replacement-readiness",
        "native-replacement-commit",
    ]
    .iter()
    .filter(|p| view.owner.is_some() && replace_confirmed(view, p))
    .count()
}
/// E-e (validator fix 4; round 3 item 4): which durable begin an attempt
/// is, by explicit provider. The dial is a SIP provider; the cut is
/// `CUT_PROVIDERS`. Any other provider is not a replace begin and fails.
/// DEPENDS ON E-b/E-d assigning those providers (assertion-map.md).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Begin {
    Dial,
    Cut,
}
pub(crate) fn begin_kind(effect: &connect_service::ReplaceDurableEffect) -> Begin {
    let provider = effect.provider.as_str();
    if DIAL_PROVIDERS.contains(&provider) {
        Begin::Dial
    } else if CUT_PROVIDERS.contains(&provider) {
        Begin::Cut
    } else {
        panic!("{provider} is not a replace dial or cut provider: {effect:?}")
    }
}
/// connect-durable providers a replace dial is recorded on.
pub(crate) const DIAL_PROVIDERS: &[&str] = &["SipInitial", "SipConsult"];
/// connect-durable providers a replace cut is recorded on (the only
/// replace provider durable_binding maps today; E-b may rename it).
pub(crate) const CUT_PROVIDERS: &[&str] = &["DeviceSignal"];
pub(crate) fn begins(view: &connect_service::ReplaceInspection) -> Vec<Begin> {
    view.durable_effects.iter().map(begin_kind).collect()
}
/// Restates "N Store effects, all confirmed at attempt 1" before the cut:
/// each listed stage took its exact success sequence (assert_lifecycle) and
/// nothing reached connect-durable beyond the accept (D6: effect begins are
/// the cut and the dial only).
pub(crate) fn assert_phases_once(view: &connect_service::ReplaceInspection, phases: &[&str]) {
    assert_lifecycle(view, phases);
    assert!(view.durable_effects.is_empty(), "{view:?}");
}
/// Restates "N Store effects, all confirmed at attempt 1" after the cut:
/// the owner still holds the replace (validator fix 3: it never forgets;
/// a missing owner fails), each listed stage took its exact success
/// sequence, and connect-durable holds exactly one begin, the cut, settled
/// confirmed.
pub(crate) fn assert_cut_once(
    view: &connect_service::ReplaceInspection,
    phases: &[&str],
    state: &str,
) {
    assert_lifecycle(view, phases);
    assert_eq!(view.durable_state.as_deref(), Some(state), "{view:?}");
    assert_eq!(begins(view), [Begin::Cut], "{view:?}");
    assert_eq!(view.durable_effects[0].state, "confirmed", "{view:?}");
}
/// Restates "N telephone-replace Store effects, all confirmed at attempt 1"
/// (C4): each listed owner phase taken once with a successful outcome, in
/// order, nothing failed or uncertain, and connect-durable holds the dial
/// and then (when `cut`) the cut, each begun once and confirmed.
pub(crate) fn assert_telephone_once(
    view: &connect_service::ReplaceInspection,
    phases: &[&str],
    cut: bool,
) {
    assert_lifecycle(view, phases);
    let wanted: &[Begin] = if cut {
        &[Begin::Dial, Begin::Cut]
    } else {
        &[Begin::Dial]
    };
    assert_eq!(begins(view), wanted, "{view:?}");
    assert!(
        view.durable_effects.iter().all(|e| e.state == "confirmed"),
        "{view:?}"
    );
}
/// Owner phases of a telephone replace once it was committed (C4).
pub(crate) const TELEPHONE_COMMITTED: &[&str] = &[
    "TelephoneAllocated",
    "TelephoneSubmitted",
    "TelephoneResources",
    "TelephoneProgrammeCommitted",
];
/// Whether the owner took a telephone phase step named `step`.
pub(crate) fn telephone_step(view: &connect_service::ReplaceInspection, step: &str) -> bool {
    view.owner.as_ref().is_some_and(|o| {
        o.phases
            .iter()
            .any(|p| phase_name(p) == "TelephonePhase" && p.contains(&format!("phase: {step:?}")))
    })
}
/// Owner phases (none durable) of a native replace up to activation, plus
/// the candidate retirement for a signed-candidate target.
pub(crate) fn native_phases(candidate_target: bool, upto: &'static str) -> Vec<&'static str> {
    let mut phases = vec!["Prepared"];
    if candidate_target {
        phases.push("CandidateRetired");
    }
    for next in ["Allocated", "Started", "Committed"] {
        if phases.contains(&upto) {
            break;
        }
        phases.push(next);
    }
    phases
}
/// E-e (validator fix 4): before the cut, a telephone replace holds at most
/// its dial in connect-durable, never a cut.
pub(crate) fn assert_at_most_dial(view: &connect_service::ReplaceInspection) {
    let b = begins(view);
    assert!(b.is_empty() || b == [Begin::Dial], "{view:?}");
}
/// E-e (validator fix 4): a native replace holds at most its cut, never a
/// dial.
pub(crate) fn assert_at_most_cut(view: &connect_service::ReplaceInspection) {
    let b = begins(view);
    assert!(b.is_empty() || b == [Begin::Cut], "{view:?}");
}

/// E-e (validator fix 1): the owner's phases in the stage of `outcome`
/// (see STAGES), in order, by name.
pub(crate) fn stage_sequence<'v>(
    view: &'v connect_service::ReplaceInspection,
    outcome: &str,
) -> Vec<&'v str> {
    let (_, family, _) = STAGES
        .iter()
        .find(|(o, _, _)| *o == outcome)
        .unwrap_or_else(|| panic!("no stage {outcome}"));
    view.owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"))
        .phases
        .iter()
        .map(|p| phase_name(p))
        .filter(|n| family.contains(n))
        .collect()
}
/// E-e: the media phase `phase` was begun once and recorded once with
/// outcome `ok` (was one Store media step and its effect).
pub(crate) fn assert_media_phase(view: &connect_service::ReplaceInspection, phase: &str, ok: bool) {
    let owner = view
        .owner
        .as_ref()
        .unwrap_or_else(|| panic!("owner holds no live replace: {view:?}"));
    let named = format!("phase: {phase:?}");
    let of = |name: &str| {
        owner
            .phases
            .iter()
            .filter(|p| phase_name(p) == name && p.contains(&named))
            .cloned()
            .collect::<Vec<_>>()
    };
    assert_eq!(of("MediaPhaseBegun").len(), 1, "{phase} begun: {view:?}");
    let recorded = of("MediaPhaseRecorded");
    assert_eq!(recorded.len(), 1, "{phase} recorded: {view:?}");
    assert!(
        recorded[0].contains(&format!("ok: {ok}")),
        "{phase}: {view:?}"
    );
}

/// E-e mutant checks (validator): each counterexample the validator gave
/// must fail the restated helper; the honest sequence must pass.
#[cfg(test)]
mod e_e_mutants {
    use super::*;
    use connect_service::{ReplaceDurableEffect, ReplaceInspection, ReplaceOwnerView};
    fn view(phases: &[&str], begins: &[(&str, &str)], state: &str) -> ReplaceInspection {
        ReplaceInspection {
            durable_state: Some(state.into()),
            durable_effects: begins
                .iter()
                .map(|(provider, state)| ReplaceDurableEffect {
                    provider: (*provider).into(),
                    state: (*state).into(),
                    owner_epoch: 1,
                })
                .collect(),
            owner: Some(ReplaceOwnerView {
                phases: phases
                    .iter()
                    .map(|p| format!("{p} {{ original: \"op\" }}"))
                    .collect(),
                ..Default::default()
            }),
        }
    }
    fn fails(check: impl FnOnce() + std::panic::UnwindSafe) -> bool {
        std::panic::catch_unwind(check).is_err()
    }
    const HONEST: &[&str] = &[
        "PreparationBegun",
        "Prepared",
        "AllocationBegun",
        "Allocated",
        "StartBegun",
        "Started",
        "CommitPrepared",
        "Committed",
    ];
    #[test]
    fn honest_sequences_pass() {
        assert_phases_once(
            &view(&HONEST[..6], &[], "accepted"),
            &["Prepared", "Allocated", "Started"],
        );
        assert_cut_once(
            &view(HONEST, &[("DeviceSignal", "confirmed")], "completed"),
            &native_phases(false, "Committed"),
            "completed",
        );
    }
    #[test]
    fn begin_abort_begin_fails() {
        let v = view(
            &[
                "PreparationBegun",
                "PreparationAborted",
                "PreparationBegun",
                "Prepared",
            ],
            &[],
            "accepted",
        );
        assert!(fails(|| assert_phases_once(&v, &["Prepared"])));
    }
    #[test]
    fn repeated_begin_fails() {
        let v = view(
            &["PreparationBegun", "PreparationBegun", "Prepared"],
            &[],
            "accepted",
        );
        assert!(fails(|| assert_phases_once(&v, &["Prepared"])));
    }
    #[test]
    fn extra_failure_phases_fail() {
        for extra in [
            "AllocationStopped",
            "CommitNotSubmitted",
            "TelephoneAbandoned",
            "PreflightFailed",
            "StartUncertain",
        ] {
            let mut phases = HONEST[..6].to_vec();
            phases.push(extra);
            let v = view(&phases, &[], "accepted");
            assert!(
                fails(|| assert_phases_once(&v, &["Prepared", "Allocated", "Started"])),
                "{extra}"
            );
        }
    }
    #[test]
    fn unsuccessful_outcome_payload_fails() {
        let phases = [
            "TelephoneAllocated",
            "TelephoneSubmitted",
            "TelephoneResources",
            "TelephoneProgrammeCommitted",
        ];
        let mut v = view(
            &phases,
            &[("SipInitial", "confirmed"), ("DeviceSignal", "confirmed")],
            "completed",
        );
        v.owner.as_mut().unwrap().phases[2] =
            "TelephoneResources { original: \"op\", ok: false }".into();
        assert!(fails(|| assert_telephone_once(
            &v,
            TELEPHONE_COMMITTED,
            true
        )));
        v.owner.as_mut().unwrap().phases[2] =
            "TelephoneResources { original: \"op\", ok: true }".into();
        assert_telephone_once(&v, TELEPHONE_COMMITTED, true);
    }
    #[test]
    fn forgotten_owner_fails_cut_check() {
        let mut v = view(HONEST, &[("DeviceSignal", "confirmed")], "completed");
        v.owner = None;
        assert!(fails(|| assert_cut_once(
            &v,
            &native_phases(false, "Committed"),
            "completed"
        )));
    }
    #[test]
    fn dial_is_not_a_cut() {
        let v = view(HONEST, &[("SipInitial", "confirmed")], "completed");
        assert!(fails(|| assert_cut_once(
            &v,
            &native_phases(false, "Committed"),
            "completed"
        )));
        let phases = [
            "TelephoneAllocated",
            "TelephoneSubmitted",
            "TelephoneResources",
            "TelephoneProgrammeCommitted",
        ];
        let cut_only = view(&phases, &[("DeviceSignal", "confirmed")], "accepted");
        assert!(fails(|| assert_telephone_once(
            &cut_only,
            TELEPHONE_COMMITTED,
            false
        )));
        assert!(fails(|| assert_at_most_dial(&cut_only)));
        let dial_only = view(&phases, &[("SipInitial", "submitting")], "accepted");
        assert_at_most_dial(&dial_only);
        assert!(fails(|| assert_at_most_cut(&dial_only)));
    }
    #[test]
    fn unknown_provider_is_neither_dial_nor_cut() {
        let v = view(HONEST, &[("Assistant", "confirmed")], "completed");
        assert!(fails(|| assert_cut_once(
            &v,
            &native_phases(false, "Committed"),
            "completed"
        )));
        assert!(!replace_confirmed(&v, "native-replacement-commit"));
        assert!(single_attempts(&v).is_err());
    }
    #[test]
    fn repeated_phases_outside_stages_fail() {
        let honest_media = [
            "MediaPhaseBegun { original: \"op\", phase: \"attach\" }",
            "MediaPhaseRecorded { original: \"op\", phase: \"attach\", ok: true }",
            "MediaPhaseBegun { original: \"op\", phase: \"activate\" }",
            "MediaPhaseRecorded { original: \"op\", phase: \"activate\", ok: true }",
        ];
        let with = |extra: &[&str]| {
            let mut v = view(&HONEST[..6], &[], "accepted");
            let phases = &mut v.owner.as_mut().unwrap().phases;
            phases.extend(honest_media.iter().map(|p| p.to_string()));
            phases.extend(extra.iter().map(|p| p.to_string()));
            v
        };
        let honest = with(&["CandidateClaimed { original: \"op\" }"]);
        assert_phases_once(&honest, &["Prepared", "Allocated", "Started"]);
        assert!(single_attempts(&honest).is_ok());
        assert!(replace_confirmed(&honest, "native-replacement-attach"));
        for extra in [
            "CandidateClaimed { original: \"op\" }",
            honest_media[0],
            "TelephonePhase { original: \"op\", phase: \"x\" }",
        ] {
            let mut repeated = vec!["CandidateClaimed { original: \"op\" }", extra];
            if extra.starts_with("TelephonePhase") {
                repeated.push(extra);
            }
            let v = with(&repeated);
            assert!(
                fails(|| assert_phases_once(&v, &["Prepared", "Allocated", "Started"])),
                "{extra}"
            );
            assert!(single_attempts(&v).is_err(), "{extra}");
        }
        let v = with(&[honest_media[0]]);
        assert!(!replace_confirmed(&v, "native-replacement-attach"));
    }
    /// The seven validator cases against the WebTransport/sdk_handles
    /// helpers (replace_confirmed, single_attempts, replace_confirmed_count).
    #[test]
    fn inspection_helpers_fail_the_seven_cases() {
        let honest = view(HONEST, &[("DeviceSignal", "confirmed")], "completed");
        for p in [
            "native-replacement-prepare",
            "native-replacement-allocate",
            "native-replacement-start",
            "native-replacement-commit",
        ] {
            assert!(replace_confirmed(&honest, p), "{p}");
        }
        assert!(single_attempts(&honest).is_ok());
        assert_eq!(replace_confirmed_count(&honest), 4);
        // 1 begin/abort/begin
        let v = view(
            &[
                "PreparationBegun",
                "PreparationAborted",
                "PreparationBegun",
                "Prepared",
            ],
            &[],
            "accepted",
        );
        assert!(!replace_confirmed(&v, "native-replacement-prepare"));
        assert!(single_attempts(&v).is_err());
        // 2 repeated begin
        let v = view(
            &["PreparationBegun", "PreparationBegun", "Prepared"],
            &[],
            "accepted",
        );
        assert!(!replace_confirmed(&v, "native-replacement-prepare"));
        assert!(single_attempts(&v).is_err());
        // 3 extra failure phases in the stage
        for (extra, stage) in [
            ("AllocationStopped", "native-replacement-allocate"),
            ("CommitNotSubmitted", "native-replacement-commit"),
            ("StartUncertain", "native-replacement-start"),
        ] {
            let mut phases = HONEST.to_vec();
            phases.push(extra);
            let v = view(&phases, &[("DeviceSignal", "confirmed")], "completed");
            assert!(!replace_confirmed(&v, stage), "{extra}");
        }
        let mut phases = HONEST.to_vec();
        phases.push("StartUncertain");
        assert!(single_attempts(&view(&phases, &[], "accepted")).is_err());
        // 4 unsuccessful outcome payload
        let mut v = view(&HONEST[..6], &[], "accepted");
        v.owner.as_mut().unwrap().phases.extend([
            "MediaPhaseBegun { original: \"op\", phase: \"readiness\" }".to_string(),
            "MediaPhaseRecorded { original: \"op\", phase: \"readiness\", ok: false }".to_string(),
        ]);
        assert!(!replace_confirmed(&v, "native-replacement-readiness"));
        // 5 forgotten owner
        let mut v = honest.clone();
        v.owner = None;
        assert!(single_attempts(&v).is_err());
        assert_eq!(replace_confirmed_count(&v), 0);
        assert!(fails(|| {
            replace_confirmed(&v, "native-replacement-commit");
        }));
        // 6 dial is not a cut
        let v = view(HONEST, &[("SipInitial", "confirmed")], "completed");
        assert!(!replace_confirmed(&v, "native-replacement-commit"));
        // 7 cut begin not confirmed / a second begin
        let v = view(HONEST, &[("DeviceSignal", "unknown")], "completed");
        assert!(!replace_confirmed(&v, "native-replacement-commit"));
        let v = view(
            HONEST,
            &[("DeviceSignal", "confirmed"), ("DeviceSignal", "confirmed")],
            "completed",
        );
        assert!(!replace_confirmed(&v, "native-replacement-commit"));
        assert!(single_attempts(&v).is_err());
    }
}
