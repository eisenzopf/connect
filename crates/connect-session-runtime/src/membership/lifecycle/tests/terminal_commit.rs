use super::*;
use crate::{Runtime, RuntimeError, SessionKey, TenantId};

#[test]
fn a_completed_join_cannot_be_reused_or_removed_before_its_exact_terminal_commit() {
    let directory = Runtime::new(1, 16);
    let key = |id: &str| SessionKey {
        tenant: TenantId::new("install").unwrap(),
        session: crate::SessionId::new(id).unwrap(),
    };
    let fence = |name: &str| {
        let slot = directory.open(key(name)).unwrap();
        let hold = directory
            .turn(slot, 0, |session| {
                session.project_topology("room", 1).unwrap();
                let turn = session
                    .model()
                    .session_end(EndFrom::Negotiating, true, Some(1), 1)
                    .unwrap();
                let (fence, effects) = turn.fence(session).unwrap();
                assert!(!effects.is_empty());
                assert!(session.awaiting_terminal_commit());
                assert!(!session.can_release());
                assert!(session.project_topology("room", 2).is_err());
                assert!(turn.fence(session).is_err());
                fence
            })
            .unwrap();
        assert!(matches!(directory.close(slot), Err(RuntimeError::Stale)));
        assert_eq!(directory.open(key(name)), Err(RuntimeError::AlreadyOpen));
        (slot, hold)
    };
    let (first, receipt) = fence("first");
    let (second, foreign) = fence("second");
    directory
        .turn(first, 1, |session| {
            assert!(foreign.committed(session).is_err());
            assert!(session.awaiting_terminal_commit());
            receipt.committed(session).unwrap();
            assert!(session.can_release());
        })
        .unwrap();
    directory.close(first).unwrap();
    assert_ne!(first, directory.open(key("first")).unwrap());
    assert_eq!(directory.resolve(&key("second")), Ok(second));
    assert!(matches!(directory.close(second), Err(RuntimeError::Stale)));
    directory
        .turn(second, 2, |session| {
            foreign.committed(session).unwrap();
            assert!(foreign.committed(session).is_err());
            assert!(session.can_release());
        })
        .unwrap();
    directory.close(second).unwrap();
}
