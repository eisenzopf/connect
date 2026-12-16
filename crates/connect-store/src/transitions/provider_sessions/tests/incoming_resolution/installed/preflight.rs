use super::*;
use connect_durable::session_journal::MAX_FACTS;

#[test]
fn oversized_import_group_refuses_before_custody_cursor_or_invitation() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    let ordinary = f.ordinary();
    let before = f.counts();
    let cursor = f.scan(0).query().unwrap().scanned_until;
    // Both scans fit the connector's raw batch limit. The first needs 258
    // facts. The second fits the fact limit but encoded controls, envelopes
    // and members overflow the byte budget of the follow-up append.
    for (count, large) in [(MAX_FACTS / 2 + 1, false), (MAX_FACTS / 2 - 8, true)] {
        let scan = f.scan(0);
        let since = scan.query().unwrap().since;
        let receipts = (0..count)
            .map(|i| {
                let mut receipt = incoming_receipt(since, &format!("resource-{i}"), "in-progress");
                if large {
                    receipt.call.control_url = Some("\\".repeat(4096));
                }
                receipt
            })
            .collect();
        let captured = scan.capture(receipts).unwrap();
        let error = f.store.record_provider_voice_scan(&captured).unwrap_err();
        assert_eq!(error.code, "capacity-exceeded");
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
        assert_eq!(f.counts(), before);
        assert_eq!(f.ordinary(), ordinary);
        assert_eq!(f.scan(0).query().unwrap().scanned_until, cursor);
        assert!(f.contacts().is_empty());
    }
}

#[test]
fn repeated_observations_reserve_only_one_import_and_private_decision() {
    let dir = tempfile::tempdir().unwrap();
    let f = Mounted::new(&dir.path().join("state.sqlite3"), 1);
    let attempts = f.host();
    let scan = f.capture_scan(&[RESOURCE; MAX_FACTS / 2 + 1]);
    let result = f.store.record_provider_voice_scan(&scan).unwrap();
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(result.imported, 1);
    assert_eq!(result.calls.len(), 1);
    assert_eq!(f.contacts().len(), 1);
    assert_eq!(f.contacts()[0].state, IncomingContactState::Resolved);
}
