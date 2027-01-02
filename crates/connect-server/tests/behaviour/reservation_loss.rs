//! A remote who loses their physical connection cannot be put on hold
//! by a reservation whose journal answer has not yet reached the Session.
use super::{private_support::Desk, replace_support, Duration};
use tokio::sync::mpsc::Receiver;

const SOON: Duration = Duration::from_secs(5);

async fn next_row(events: &mut Receiver<(String, &'static str)>, record: &str, expected: &str) {
    let (original, row) = tokio::time::timeout(SOON, events.recv())
        .await
        .unwrap_or_else(|_| panic!("missing {expected} for {record}"))
        .expect("consultation events closed");
    assert_eq!(original, record);
    assert_eq!(row, expected, "unexpected decision for {record}");
}

async fn lose_remote(rollback: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, candidate) = Desk::new(&mut call).await;
    let service = &call.f.server.service;
    let mut events = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    let name = "consult-during-loss";
    let request = desk
        .request(&call, name)
        .await
        .with_expiry(chrono::Utc::now().timestamp() + 30);
    let store = call.f.server.store.clone();
    let key = desk.key.clone();
    let (staged, receiver) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let admission = tokio::task::spawn_blocking(move || {
        store.admit_consultation_with_reservation_for_test(&key, request, move |record| {
            // Losing the harness must roll back the uncommitted append.
            staged.send(record.to_owned()).is_err()
                || wait.recv_timeout(Duration::from_secs(20)).unwrap_or(true)
        })
    });
    let record = tokio::time::timeout(SOON, receiver).await.unwrap().unwrap();
    let phase = || {
        service
            .live_consultation_for_test(replace_support::SESSION, &record)
            .unwrap()
            .map(|(state, _)| state)
    };
    next_row(&mut events, &record, "ORCH-CONSULT/session.consult-durable").await;
    assert_eq!(phase(), Some("reserving"));
    // Only the device closes. The test never issues an End or a cancel
    // and the reservation writer still cannot finish.
    call.retained.close();
    next_row(&mut events, &record, "ORCH-CONSULT/anyone-gone-reserving").await;
    assert_eq!(phase(), Some("abandoned"));
    release.send(rollback).unwrap();
    let answer = tokio::time::timeout(SOON, admission)
        .await
        .unwrap()
        .unwrap();
    if rollback {
        assert_eq!(answer.err().unwrap().code, "storage-unavailable");
        next_row(&mut events, &record, "ORCH-CONSULT/reservation-absent").await;
    } else {
        assert_eq!(answer.unwrap().record_id, record);
        next_row(&mut events, &record, "ORCH-CONSULT/late-reservation").await;
        let ended = desk.ended(&call, name, "failed").await;
        assert_eq!(ended["record_id"], record);
        assert_eq!(ended["problem"]["code"], "private-leg-ended");
        assert_eq!(ended["problem"]["source"], "native-consultation");
    }
    assert_eq!(phase(), None);
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    candidate.shutdown().await.unwrap();
    call.old.shutdown().await.unwrap();
    call.retained.shutdown().await.unwrap();
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_loss_abandons_a_reservation_before_commit() {
    lose_remote(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_loss_abandons_a_reservation_before_rollback() {
    lose_remote(true).await;
}
