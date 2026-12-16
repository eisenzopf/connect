use super::*;
use connect_protocol::session_decisions::{Decision, Request};

// A public decision carries the original revision, correlation and numeric reason
// into the same Rust Session turn used by peer and HTTP commands.
#[test]
fn session_decision_keeps_the_exact_claim_when_routed_to_the_session_owner() {
    use connect_protocol::session_control::Action;
    for decision in [Decision::Reject, Decision::Cancel] {
        let mut r = Request {
            operation_id: "decision".into(),
            conversation_id: "conversation".into(),
            session_id: "session".into(),
            decision,
            by_participant: Some("participant".into()),
            expected_revision: Some(17),
            reason_code: 42,
            reason: "declined".into(),
        };
        let routed = Store::session_decision_request(&r).unwrap();
        assert_eq!(routed.operation_id, r.operation_id);
        assert_eq!(routed.conversation_id, r.conversation_id);
        assert_eq!(routed.session_id, r.session_id);
        assert_eq!(routed.expected_revision, r.expected_revision);
        assert_eq!(routed.by_participant, r.by_participant);
        match (&r.decision, routed.action) {
            (
                Decision::Reject,
                Action::Reject {
                    reason_code,
                    reason,
                },
            )
            | (
                Decision::Cancel,
                Action::Cancel {
                    reason_code,
                    reason,
                },
            ) => {
                assert_eq!(reason_code, r.reason_code);
                assert_eq!(reason, r.reason)
            }
            _ => panic!("decision kind changed"),
        }
        r.operation_id.clear();
        assert!(Store::session_decision_request(&r).is_err());
    }
}
