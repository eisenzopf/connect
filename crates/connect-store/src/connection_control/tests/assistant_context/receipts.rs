//! Owner-path receipt rows (D6 C1, C2): written once per logical operation,
//! with a provider reference bound once and only when fresh in every lane.
//! These are the Rust forms of the dropped native assistant trigger rules.
use super::*;

pub(super) fn receipt(
    f: &Fixture,
    target: &crate::NativeMediaOrigin,
    endpoint: &str,
    operation: &str,
) -> crate::AssistantReceiptIndex {
    let read = f
        .store
        .try_native_assistant_context_read(target, &f.keys[0], endpoint)
        .unwrap();
    f.store
        .record_assistant_receipt(operation, &format!("actx_{operation}"), read)
        .unwrap()
}

fn selection(f: &Fixture, delivery: &str) -> (String, Option<String>) {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT selection_json,provider_ref FROM context_deliveries WHERE id=?1",
            [delivery],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

#[test]
fn a_receipt_is_written_once_per_operation_and_keeps_its_delivery() {
    let (f, target, endpoint, _) = setup(true);
    let first = receipt(&f, &target, &endpoint, "op-1");
    assert!(first.created);
    let before = selection(&f, &first.delivery);
    // Counter: the same operation again finds its row; a new delivery ID is
    // not used and nothing is rewritten.
    let read = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    let again = f
        .store
        .record_assistant_receipt("op-1", "actx_other", read)
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.delivery, first.delivery);
    assert_eq!(selection(&f, &first.delivery), before);
    let rows: i64 = f
        .store
        .connection()
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM context_deliveries WHERE operation_id='op-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(
        f.store
            .assistant_receipt_operation(&first.delivery)
            .unwrap(),
        Some((first.owner.clone(), "op-1".into(), None))
    );
    // Counter: an invalid operation or delivery ID is refused.
    let read = f
        .store
        .try_native_assistant_context_read(&target, &f.keys[0], &endpoint)
        .unwrap();
    assert_eq!(
        f.store
            .record_assistant_receipt("bad id", "actx_x", read)
            .unwrap_err()
            .code,
        "invalid-request"
    );
}

#[test]
fn a_provider_reference_is_bound_once_and_must_be_fresh_in_every_lane() {
    let (f, target, endpoint, _) = setup(true);
    let one = receipt(&f, &target, &endpoint, "op-1");
    let two = receipt(&f, &target, &endpoint, "op-2");
    let before = selection(&f, &one.delivery).0;
    f.store
        .record_assistant_reference(&one.delivery, "call-a")
        .unwrap();
    assert_eq!(
        selection(&f, &one.delivery),
        (before, Some("call-a".into())),
        "only the reference changes"
    );
    // The overlay's lookup carries the bound reference.
    assert_eq!(
        f.store
            .assistant_receipt_operation(&one.delivery)
            .unwrap()
            .and_then(|(_, _, reference)| reference),
        Some("call-a".into())
    );
    // Counter: a second reference for the same receipt is refused.
    assert_eq!(
        f.store
            .record_assistant_reference(&one.delivery, "call-b")
            .unwrap_err()
            .code,
        "conflict"
    );
    // Counter: another receipt cannot adopt a held reference.
    assert_eq!(
        f.store
            .record_assistant_reference(&two.delivery, "call-a")
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(selection(&f, &two.delivery).1, None);
    f.store
        .record_assistant_reference(&two.delivery, "call-c")
        .unwrap();
    // Every other lane's freshness check sees an owner-path reference.
    let c = f.store.connection().unwrap();
    assert_eq!(
        crate::context::require_fresh_provider_reference(&c, "call-a", "private-delivery")
            .unwrap_err()
            .code,
        "conflict"
    );
    assert!(crate::context::require_fresh_provider_reference(&c, "call-z", "x").is_ok());
    drop(c);
    // Counter: a delivery that is not an owner-path receipt is refused.
    assert_eq!(
        f.store
            .record_assistant_reference("actx_missing", "call-d")
            .unwrap_err()
            .code,
        "forbidden"
    );
}
