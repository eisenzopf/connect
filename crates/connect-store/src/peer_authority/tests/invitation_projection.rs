//! Only count statement shapes. Never retain signed request values or credentials.
use super::*;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

thread_local! {
    static COUNTS: std::cell::Cell<[usize;7]> = const { std::cell::Cell::new([0;7]) };
}
fn trace(statement: &str) {
    let text = statement.trim_start().to_ascii_uppercase();
    let mut seen = COUNTS.get();
    if text.starts_with("SELECT ") || text.starts_with("WITH ") {
        seen[0] += 1;
    }
    for (i, shape) in [
        "SELECT DECISION_JSON,OUTCOME_JSON FROM SESSION_INVITATION_DECISIONS",
        "SELECT S.ID,S.CONVERSATION_ID,S.SESSION_ID,S.OWNER_ID,S.FROM_PARTICIPANT_ID",
        "SELECT OWNER_ID,OPERATION_ID,CONVERSATION_ID,SESSION_ID FROM SESSION_INVITATION_SOURCES",
        "SELECT OUTCOME_JSON FROM SESSION_INVITATION_DECISIONS",
        "SELECT S.CONVERSATION_ID,S.SESSION_ID,C.BY_PARTICIPANT_ID,C.BY_MEMBERSHIP_EPOCH",
    ]
    .iter()
    .enumerate()
    {
        if text.starts_with(shape) {
            seen[i + 1] += 1;
        }
    }
    if ["UPDATE ", "DELETE ", "INSERT "]
        .iter()
        .any(|p| text.starts_with(p))
    {
        seen[6] += 1;
    }
    COUNTS.set(seen);
}

fn measure<T>(f: &Fixture, label: &str, work: impl FnOnce() -> T) -> (T, [usize; 7]) {
    let steps = Arc::new(AtomicUsize::new(0));
    let observed = steps.clone();
    let mut connection = f.store.connection().unwrap();
    connection.trace(Some(trace));
    connection.progress_handler(
        1,
        Some(move || {
            observed.fetch_add(1, Ordering::Relaxed);
            false
        }),
    );
    drop(connection);
    COUNTS.set([0; 7]);
    steps.store(0, Ordering::Relaxed);
    let result = work();
    let before = COUNTS.get();
    let vm = steps.load(Ordering::Relaxed);
    let mut connection = f.store.connection().unwrap();
    connection.trace(None);
    connection.progress_handler(0, None::<fn() -> bool>);
    crate::native_handoff_pilot_for_test::watch(&mut connection);
    eprintln!("invitation exact {label} [reads,decision,metadata,original,outcome,cancellation,writes]={before:?} VM={vm}");
    (result, before)
}

#[test]
fn invitation_commit_and_authorized_delivery_each_consume_one_exact_projection() {
    let f = Fixture::new(600);
    f.store.load_runtime_memberships().unwrap();
    let (host, invite, claim) = owned_invitation(&f);
    let caller = relay_caller_request(&f, &host, claim.source.clone());
    let mut receiver = f.request.clone();
    receiver.command = PeerCommand::SessionInvitationDecision(claim.clone());
    let proof = f.admit(&receiver).unwrap();
    let commit = || {
        f.store
            .apply_session_invitation_decision(&f.user, claim.clone(), &proof, &|| true)
            .unwrap()
    };
    let (decided, writer) = measure(&f, "commit", commit);
    let (replayed, replay) = measure(&f, "replay", commit);
    assert_eq!(replayed, decided);
    drop(proof);
    let proof = f.admit(&caller).unwrap();
    let ((operation, received), relay) = measure(&f, "relay", || {
        f.store
            .session_invitation_relay_with_peer(&claim.source, &host, &proof)
            .unwrap()
    });
    assert_eq!(operation, invite.operation_id);
    assert_eq!(received, decided);
    drop(proof);

    let f = Fixture::new(600);
    f.store.load_runtime_memberships().unwrap();
    let (host, invite, claim) = owned_invitation(&f);
    f.store
        .execute(
            &host,
            &Operation::SessionControl {
                request: Request {
                    operation_id: "cancel".into(),
                    expected_revision: Some(0),
                    action: Action::Cancel {
                        reason_code: 487,
                        reason: "owner cancellation".into(),
                    },
                    ..invite
                },
            },
        )
        .unwrap();
    let mut observer = f.request.clone();
    observer.command = PeerCommand::SessionInvitationCancellationRead(claim.source.clone());
    let (proof, admission) = measure(&f, "cancel admission", || f.admit(&observer).unwrap());
    assert_eq!(
        admission[5], 1,
        "read the receipt only under the final guard"
    );
    assert_eq!(
        f.store
            .session_invitation_cancellation_with_peer(&claim.source, &host, &proof)
            .unwrap_err()
            .code,
        "forbidden"
    );
    let (cancelled, cancel) = measure(&f, "cancel", || {
        f.store
            .session_invitation_cancellation_with_peer(&claim.source, &f.user, &proof)
            .unwrap()
    });
    assert_eq!(cancelled.reason_code, 487);
    assert_eq!(cancelled.reason, "owner cancellation");
    assert_eq!(&writer[1..6], &[1, 1, 0, 0, 0]);
    assert!(writer[6] > 0);
    assert_eq!(&replay[1..], &[1, 1, 0, 0, 0, 0]);
    assert_eq!(&relay[1..], &[0, 0, 1, 1, 0, 0]);
    // Peer admission already loaded the exact cancellation fact. The physical
    // delivery still checks current metadata and issues no new cancellation read.
    assert_eq!(&cancel[1..], &[0, 1, 0, 0, 0, 0]);
}
