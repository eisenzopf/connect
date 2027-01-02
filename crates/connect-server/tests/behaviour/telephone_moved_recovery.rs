//! TX-019 / JRN-049. Exercise the mounted DTMF writer with a real signed
//! sender and a loopback SIP phone, including a receiver on another device.
use super::*;
use connect_service::{ToneGate, ToneStop};
use connect_store::{session_signal::SignalReservation, NativeRecoveryWait, Store};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

// Never leave the delivery parked if a prerequisite assertion fails.
struct HeldGateway(Arc<ToneGate>);
impl Drop for HeldGateway {
    fn drop(&mut self) {
        self.0.release();
    }
}

fn command(call: &Call, operation: &str) -> CommandScope {
    CommandScope {
        conversation_id: Some(call.cid.clone()),
        session_id: Some(SESSION.into()),
        connection_id: Some(REMOTE.into()),
        operation_id: Some(operation.into()),
        expected_revision: None,
    }
}

// A commit can wake this before the desired sibling has finished. Arm the
// generation before inspecting, then wait only for another actual commit.
pub(super) async fn settled_sibling(store: &Store, operation: &str) -> Vec<Value> {
    let progress = store.signal_progress_for_test();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let before = progress.generation();
            let facts = store.signal_facts_for_test(store.path(), operation);
            if facts.iter().any(|f| f.get("Outcome").is_some()) {
                return facts;
            }
            progress.after(before).await;
        }
    })
    .await
    .expect("no committed recipient disposition")
}

fn reserved<'a>(facts: &'a [Value], channel: &str, connection: &str) -> &'a Value {
    let mut starts = facts
        .iter()
        .filter_map(|f| f.get("Start"))
        .filter(|s| s["channel"] == channel);
    let start = starts.next().expect("no reservation");
    assert!(starts.next().is_none(), "another reservation for {channel}");
    let key = start["target"].as_str().unwrap();
    assert_eq!(
        facts[0]["Open"]["targets"][key]["connection_id"],
        connection
    );
    assert!(!start["frame"].as_str().unwrap().is_empty());
    start
}

async fn no_more_frames(client: &mut CanonicalClient) {
    // Last use of this listener. A dead reader fails in received_tone.
    assert!(
        tokio::time::timeout(Duration::from_millis(500), received_tone(client))
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reserved_phone_and_confirmed_device_replay_after_restart_without_a_second_send() {
    const OP: &str = "tone-lost-phone-outcome";
    let mut m = two_receivers::device_and_phone().await;
    let gate = HeldGateway(
        m.host
            .server()
            .service
            .stop_tones_for_test(ToneStop::GatewaySettling)
            .unwrap(),
    );
    let scope = command(&m.call, OP);
    let accepted = m
        .call
        .remote
        .client
        .send_native_dtmf(scope.clone(), "5", 100, "info")
        .await
        .unwrap();
    assert_eq!(state_of(&accepted), "preparing");
    tokio::time::timeout(Duration::from_secs(5), gate.0.met(1))
        .await
        .expect("no confirmed SIP submission");
    let frame = tokio::time::timeout(Duration::from_secs(5), received_tone(&mut m.person.client))
        .await
        .unwrap();
    assert_eq!(frame.original()["connid"], THIRD);
    assert_eq!(frame.original()["payload"]["digits"], "5");
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(3))
            .await
    );
    let facts = settled_sibling(&m.host.server().store, OP).await;
    assert_eq!(facts.len(), 4, "admission, two attempts, one outcome");
    assert_eq!(
        facts[0]["Open"]["record"],
        accepted.record_id.unwrap().as_str()
    );
    assert_eq!(facts[0]["Open"]["targets"].as_object().unwrap().len(), 2);
    let native = reserved(&facts, "native", THIRD);
    let phone = reserved(&facts, "sip-info", &m.phone);
    assert_eq!(native["frame"], frame.id());
    assert_ne!(phone["frame"], native["frame"]);
    let outcome = facts.iter().find_map(|f| f.get("Outcome")).unwrap();
    assert_eq!(outcome["target"], native["target"]);
    assert_eq!(outcome["disposition"], "local_submitted");
    no_more_frames(&mut m.person.client).await;
    assert_eq!(m.route.phone.count(Method::Info), 1);

    // Lose the worker after physical submission. No disposition is injected
    // and restart must infer only what the original sealed facts establish.
    gate.0.interrupt();
    drop(gate);
    let path = m.host.server().store.path().to_owned();
    m.host.restart().await;
    let store = &m.host.server().store;
    assert_eq!(store.path(), path.as_path());
    assert_eq!(store.signal_facts_for_test(&path, OP), facts);
    let mut listener = CanonicalClient::open(m.person.config.clone())
        .await
        .unwrap();
    let mut sender = CanonicalClient::open(m.call.remote_config.clone())
        .await
        .unwrap();
    let mut http = CanonicalHttpClient::open(m.host.http_config(&m.call.remote_config.credential))
        .await
        .unwrap();
    let get = CommandScope {
        operation_id: None,
        ..scope.clone()
    };
    let recovered = serde_json::to_value(http.operation_get(OP, get).await.unwrap()).unwrap();
    assert_eq!(recovered["state"], "unknown");
    assert_eq!(recovered["record_id"], facts[0]["Open"]["record"]);
    assert_eq!(recovered["problem"]["code"], "signal-outcome-unknown");
    let summary = &recovered["problem"]["signal"];
    assert_eq!(summary["local_work_complete"], true);
    let recipients = summary["recipients"].as_array().unwrap();
    assert_eq!(recipients.len(), 2);
    for (id, start, disposition) in [
        (THIRD, native, "local_submitted"),
        (m.phone.as_str(), phone, "outcome_unknown"),
    ] {
        let row = recipients
            .iter()
            .find(|r| r["connection_id"] == id)
            .unwrap();
        assert_eq!(row["frame_id"], start["frame"]);
        assert_eq!(row["disposition"], disposition);
    }
    let replay = sender
        .send_native_dtmf(scope, "5", 100, "info")
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(replay).unwrap(), recovered);
    no_more_frames(&mut listener).await;
    assert_eq!(m.route.phone.count(Method::Info), 1);
    assert_eq!(m.route.phone.calls(), 1);
    assert_eq!(store.signal_facts_for_test(&path, OP), facts);
    let _ = listener.shutdown().await;
    let _ = sender.shutdown().await;
    m.finish().await;
}

/// How many facts one operation has saved. The writer allows the attempt and
/// the first packet together 200 ms, so a check inside that time must not read
/// and verify the whole journal, which took up to 170 ms on a loaded machine.
fn saved_facts(store: &Store, operation: &str) -> i64 {
    store
        .with_committed_sql_reader_for_test(|sql| {
            sql.query_row(
                "SELECT count(*) FROM durable_journal_facts WHERE original_seq=
                 (SELECT seq FROM durable_journal_facts WHERE mutation_id=?1)",
                [operation],
                |row| row.get(0),
            )
            .unwrap()
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rolled_back_phone_attempt_retries_only_the_original_frame_before_io() {
    const OP: &str = "tone-rollback-attempt";
    let mut m = Moved::new().await;
    let methods = m.route.phone.methods.clone();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let store = &m.host.server().store;
    store
        .before_gateway_reservation_for_test(OP, move |store, read, frame, ticket| {
            let reserve = |frame: &str, reservation| {
                store.try_start_native_dtmf_gateway_write_waiting(
                    read,
                    frame,
                    &mut NativeRecoveryWait::default(),
                    reservation,
                )
            };
            // The guard is evaluated after the actual Attempt insert, before
            // COMMIT. An admission failure, elapsed deadline or ambiguous result
            // cannot stand in for a writer-reported, definitely rolled-back job.
            let at_commit = Arc::new(AtomicBool::new(false));
            let seen = at_commit.clone();
            let veto = SignalReservation::new(ticket.deadline_for_test(), move || {
                seen.store(true, Ordering::Release);
                false
            });
            let refusal = reserve(frame, veto).unwrap_err();
            assert!(at_commit.load(Ordering::Acquire));
            assert_eq!(refusal.code, "forbidden");
            assert_eq!(saved_facts(store, OP), 1, "only the opening is saved");
            assert!(!methods.lock().unwrap().contains(&Method::Info));

            // Try the original live schedule, with its original deadline. An
            // exact reacquisition must not append a second Attempt. A different
            // schedule cannot be substituted even before the first SIP write.
            reserve(frame, ticket.clone()).unwrap();
            reserve(frame, ticket.clone()).unwrap();
            assert_ne!(frame, "other-frame");
            assert_eq!(reserve("other-frame", ticket).unwrap_err().code, "conflict");
            assert_eq!(saved_facts(store, OP), 2, "one attempt is saved, once");
            assert!(!methods.lock().unwrap().contains(&Method::Info));
            tx.send(frame.to_owned()).unwrap();
        })
        .unwrap();

    let scope = command(&m.call, OP);
    m.call
        .remote
        .client
        .send_native_dtmf(scope.clone(), "5", 100, "info")
        .await
        .unwrap();
    let frame = tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .unwrap()
        .unwrap();
    let facts = settled_sibling(store, OP).await;
    assert_eq!(facts.len(), 3);
    assert_eq!(facts[0]["Open"]["operation"], OP);
    let start = reserved(&facts, "sip-info", &m.phone);
    assert_eq!(start["frame"], frame);
    assert_eq!(facts[2]["Outcome"]["target"], start["target"]);
    assert_eq!(facts[2]["Outcome"]["disposition"], "local_submitted");
    let replay = m
        .call
        .remote
        .client
        .send_native_dtmf(scope, "5", 100, "info")
        .await
        .unwrap();
    assert_eq!(state_of(&replay), "completed");
    assert_eq!(replay.result.unwrap()["recipients"][0]["frame_id"], frame);
    assert!(
        m.route
            .phone
            .wait_for(Method::Info, Duration::from_secs(3))
            .await
    );
    assert_eq!(m.route.phone.count(Method::Info), 1);
    assert_eq!(store.signal_facts_for_test(store.path(), OP), facts);
    m.finish().await;
}
