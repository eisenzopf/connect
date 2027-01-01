//! The admission holds the database from the Session's decision to the end of
//! the save. A cancel or a removal that a person sends meanwhile takes its turn
//! after that. If the consultation was saved, it ends while it prepares. If it
//! was not, there is nothing left to end.
use super::{
    private_support::Desk,
    replace_support::{self, Call},
    Duration,
};
use connect_client::canonical::{CanonicalHttpClient, CommandScope};
use serde_json::json;
use tokio::sync::mpsc::{error::TryRecvError, Receiver};

const SOON: Duration = Duration::from_secs(5);
/// Far longer than either command takes when nobody holds the writer.
const HELD: Duration = Duration::from_millis(750);
const NAME: &str = "consult-being-saved";

#[derive(Clone, Copy, PartialEq)]
enum Late {
    Cancel,
    Removal,
}

async fn next_row(events: &mut Receiver<(String, &'static str)>, record: &str, expected: &str) {
    let (original, row) = tokio::time::timeout(SOON, events.recv())
        .await
        .unwrap_or_else(|_| panic!("missing {expected} for {record}"))
        .expect("consultation events closed");
    assert_eq!((original.as_str(), row), (record, expected));
}

/// The agent's own cancel over the public interface.
pub(super) async fn cancel(
    client: &mut CanonicalHttpClient,
    name: &str,
    id: &str,
) -> Result<(), String> {
    let batch = client
        .request_value(
            "operation.cancel",
            json!({"operation_id":name,"reason":"changed my mind"}),
            CommandScope {
                operation_id: Some(id.into()),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| format!("{e:?}"))?;
    batch.ack().map(drop).map_err(|e| format!("{e:?}"))
}

async fn remove(
    client: &mut CanonicalHttpClient,
    cid: &str,
    revision: u64,
    who: &str,
) -> Result<(), String> {
    let payload = serde_json::from_value(json!({"type":"conversation.participant.remove",
        "payload":{"participant_id":who,"reason":"removed while being asked"}}))
    .unwrap();
    client
        .participant_change(cid, "remove-the-consulted", Some(revision), payload)
        .await
        .map(drop)
        .map_err(|e| format!("{e:?}"))
}

async fn waits_for_the_save(late: Late, saved: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call: Call = replace_support::call().await;
    let (mut desk, candidate) = Desk::new(&mut call).await;
    let mut other = replace_support::http_as(&call.f, &Desk::own_key(&call).token).await;
    let room = other
        .conversation_snapshot(&call.cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    let service = &call.f.server.service;
    let mut events = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    let request = desk
        .request(&call, NAME)
        .await
        .with_expiry(chrono::Utc::now().timestamp() + 30);
    let (store, key) = (call.f.server.store.clone(), desk.key.clone());
    let (staged, receiver) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let admission = tokio::task::spawn_blocking(move || {
        store.admit_consultation_with_reservation_for_test(&key, request, move |record| {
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

    let (cid, target) = (call.cid.clone(), desk.target.clone());
    let mut command = tokio::spawn(async move {
        match late {
            Late::Cancel => cancel(&mut other, NAME, "cancel-while-saving").await,
            Late::Removal => remove(&mut other, &cid, room.revision, &target).await,
        }
    });
    if let Ok(early) = tokio::time::timeout(HELD, &mut command).await {
        panic!("answered while the save was open: {early:?}");
    }
    assert_eq!(phase(), Some("reserving"));
    assert_eq!(events.try_recv(), Err(TryRecvError::Empty));

    // `true` makes the real append fail.
    release.send(!saved).unwrap();
    let admitted = tokio::time::timeout(SOON, admission)
        .await
        .unwrap()
        .unwrap();
    let answer = tokio::time::timeout(SOON, command).await.unwrap().unwrap();
    if saved {
        assert_eq!(admitted.unwrap().record_id, record);
        answer.unwrap();
        next_row(&mut events, &record, "ORCH-CONSULT/consult.reserved").await;
        let (row, state) = match late {
            Late::Cancel => ("ORCH-CONSULT/cancel-preparing", "cancelled"),
            Late::Removal => ("ORCH-CONSULT/withdrawn-preparing", "failed"),
        };
        next_row(&mut events, &record, row).await;
        assert_eq!(desk.ended(&call, NAME, state).await["record_id"], record);
    } else {
        assert_eq!(admitted.err().unwrap().code, "storage-unavailable");
        next_row(&mut events, &record, "ORCH-CONSULT/reservation-refused").await;
        // Nothing was saved, so there is nothing to cancel. The removal is a
        // change of its own.
        assert_eq!(answer.is_ok(), late == Late::Removal, "{answer:?}");
    }
    assert_eq!(phase(), None);
    assert_eq!(events.try_recv(), Err(TryRecvError::Empty));
    candidate.shutdown().await.unwrap();
    call.old.shutdown().await.unwrap();
    call.retained.shutdown().await.unwrap();
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_sent_while_a_consultation_is_saved_ends_it_after_the_save() {
    waits_for_the_save(Late::Cancel, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_sent_while_a_consultation_is_saved_finds_nothing_when_the_save_fails() {
    waits_for_the_save(Late::Cancel, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_sent_while_a_consultation_is_saved_ends_it_after_the_save() {
    waits_for_the_save(Late::Removal, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_sent_while_a_consultation_is_saved_stands_when_the_save_fails() {
    waits_for_the_save(Late::Removal, false).await;
}
