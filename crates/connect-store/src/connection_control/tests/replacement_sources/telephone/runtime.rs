//! Controlled Store captures only. These tests perform no SIP or Core IO.
use super::*;
use crate::{NativeReplacementPrepared, TelephoneReplacementAllocated};
use connect_protocol::transitions::{EffectState, OperationState};
use std::sync::Arc;

fn prepared(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
) -> Arc<NativeReplacementPrepared> {
    let lease = prepare(f, origin, sources, &policy()).unwrap().unwrap();
    let expected = lease.plan().unwrap()["expected_preparation"].clone();
    let read = f
        .store
        .native_replacement_preparation_attempt_read(&lease)
        .unwrap();
    let (attempt, read) = f
        .store
        .begin_native_replacement_preparation(&lease, read)
        .unwrap();
    drop(read);
    let captured = Arc::new(attempt.prepared(expected).unwrap());
    f.store
        .record_native_replacement_prepared(&captured)
        .unwrap();
    captured
}
fn allocated(
    f: &Fixture,
    prepared: &NativeReplacementPrepared,
    key: &str,
) -> Arc<TelephoneReplacementAllocated> {
    let read = f
        .store
        .telephone_replacement_allocation_read(prepared, key, &policy())
        .unwrap();
    let original_cutoff = read.expires_at();
    drop(read);
    // Same pre-reservation contract as the real owner: a retryable admission
    // miss has no returned attempt. Never renew the original cutoff or retry
    // after custody exists, and never swallow a permanent refusal.
    let attempt = loop {
        let admitted = f
            .store
            .telephone_replacement_allocation_read(prepared, key, &policy())
            .and_then(|mut read| {
                read.limit(original_cutoff)?;
                f.store.begin_telephone_replacement_allocation(read)
            });
        match admitted {
            Err(error)
                if matches!(
                    error.code.as_str(),
                    "authority-busy" | "storage-unavailable"
                ) && crate::now() < original_cutoff =>
            {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            other => break other.unwrap(),
        }
    };
    let captured = Arc::new(allocation_capture(&attempt, "controlled-call@loopback").unwrap());
    f.store
        .record_telephone_replacement_allocated(&captured)
        .unwrap();
    captured
}
// Controlled snapshots only; production must populate these fields from the
// actual Core allocation and SIP context, never from this expected-value helper.
fn allocation_capture(
    attempt: &Arc<crate::TelephoneReplacementAttempt>,
    call_id: &str,
) -> Result<TelephoneReplacementAllocated> {
    let mut observation = attempt.expected_observation().clone();
    observation["call_reference"] = json!({"kind":"sip.call-id","value":call_id});
    attempt.allocated(observation)
}
fn caller(f: &Fixture, origin: &NativeReplacementOrigin) -> String {
    f.store
        .connection()
        .unwrap()
        .query_row(
            "SELECT credential_id FROM native_replacements WHERE operation_record_id=?1",
            [origin.record_id()],
            |r| r.get(0),
        )
        .unwrap()
}

fn submission_attempt(
    f: &Fixture,
    origin: &NativeReplacementOrigin,
    sources: &[Arc<crate::NativeMediaOrigin>],
    key: &str,
) -> Arc<crate::TelephoneReplacementAttempt> {
    let p = prepared(f, origin, sources);
    let captured = allocated(f, &p, key);
    let read = f
        .store
        .telephone_replacement_submission_read(captured)
        .unwrap();
    let attempt = f
        .store
        .begin_telephone_replacement_submission(read)
        .unwrap();
    attempt
}

mod media;

mod control_read;

mod control_chain;
