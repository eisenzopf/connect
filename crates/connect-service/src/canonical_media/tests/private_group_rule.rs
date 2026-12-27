//! The rule that keeps the members of a private consultation apart from
//! everybody else is asked by every question of the media policy that can
//! deliver one connection's media to another, before anything else is read.
//!
//! No Session with a picture or a data stream takes a private consultation
//! today, so no server test can bring such a packet to the rule. This test
//! reads the policy's own text instead: it fails when a question loses the
//! rule, asks it late, or when a new question is added without a decision.

const POLICY: &str = include_str!("../../canonical_media.rs");
/// The ways the rule is asked.
const RULE: [&str; 3] = [
    "self.inside_or_outside(scope)?",
    "self.outside_private_group(scope)",
    "self.apart(scope.connection, &source.connection)",
];
/// Questions that deliver media of one connection to another.
const DELIVER: [&str; 8] = [
    "current_established_rtp_packet",
    "current_public_video_warm",
    "current_pre_cut_public_video_bridge",
    "current_data",
    "current",
    "current_queued",
    "current_packet",
    "current_participant_receive",
];
/// Questions that deliver nothing from another connection: publication, sound
/// the server makes itself, and control leases bound to a held invocation.
const OTHER: [&str; 8] = [
    "current_original_ingress",
    "current_audio_preparation",
    "current_local_audio",
    "current_original_old_video_restore",
    "current_public_video_reservation",
    "current_transport_update",
    "current_device_replacement_signal",
    "current_control",
];

/// Name and body of every question of `impl MediaPolicy for Policy`.
fn questions() -> Vec<(&'static str, &'static str)> {
    let start = POLICY.find("\nimpl MediaPolicy for Policy {").unwrap();
    let block = &POLICY[start..];
    let block = &block[..block.find("\n}\n").unwrap()];
    let mut all = Vec::new();
    for body in block.split("\n    fn ").skip(1) {
        let name = &body[..body.find(['(', '<']).unwrap()];
        if name.starts_with("current") {
            all.push((name, body));
        }
    }
    all
}

#[test]
fn every_question_that_delivers_media_asks_the_private_group_rule_first() {
    let all = questions();
    let mut names: Vec<_> = all.iter().map(|question| question.0).collect();
    let mut known: Vec<_> = DELIVER.iter().chain(&OTHER).copied().collect();
    names.sort_unstable();
    known.sort_unstable();
    assert_eq!(
        names, known,
        "a question was added or removed: decide whether it delivers"
    );
    for (name, body) in all {
        let asked = RULE.iter().filter_map(|rule| body.find(rule)).min();
        if !DELIVER.contains(&name) {
            continue;
        }
        let asked = asked.unwrap_or_else(|| panic!("{name} does not ask the rule"));
        // Nothing of the policy is read before the rule. The probe that
        // counts policy questions in tests reads nothing of it.
        const PROBE: &str = "self.store.observe_packet_policy_for_test()";
        let reads = body.match_indices("self.").map(|found| found.0);
        let first = reads
            .filter(|at| !body[*at..].starts_with(PROBE))
            .min()
            .unwrap();
        assert_eq!(first, asked, "{name} reads something before the rule");
    }
}
