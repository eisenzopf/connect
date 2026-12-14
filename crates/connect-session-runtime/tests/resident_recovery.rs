#![allow(clippy::unwrap_used)]
use connect_session_runtime::{ResidentCursor, Runtime, SessionId, SessionKey, TenantId};
use std::collections::HashSet;

#[test]
fn sparse_overflow_recovery_is_bounded_and_never_mutates_a_session() {
    let rt = Runtime::new(1, 16);
    let mut live = HashSet::new();
    let mut retire = Vec::new();
    for index in 0..190 {
        let key = SessionKey {
            tenant: TenantId::new("t").unwrap(),
            session: SessionId::new(format!("s{index}")).unwrap(),
        };
        let slot = rt.open(key.clone()).unwrap();
        if index % 3 == 1 {
            live.insert(key);
        } else {
            retire.push(slot);
        }
    }
    for slot in retire {
        rt.close(slot).unwrap();
    }
    let before = rt.stats();
    let mut next = Some(ResidentCursor::default());
    let mut pages = 0;
    let mut seen = HashSet::new();
    while let Some(cursor) = next {
        let (items, more) = rt.recovery_page(cursor).unwrap();
        assert!(items.len() <= 64);
        for key in items {
            assert!(seen.insert(key));
        }
        pages += 1;
        next = more;
    }
    assert_eq!(pages, 3);
    assert_eq!(seen, live);
    assert_eq!(rt.stats(), before);
}
