//! A call is being switched to a phone: the server's core has moved the
//! sound and the result is not recorded yet. A cancel, status reads and a
//! restart at that moment, all through the public interface.
use super::*;
use connect_service::canonical_media_projection_fixture::ReplacementProjectionPause;

struct Switching {
    host: Host,
    route: PhoneRoute,
    call: Call,
    transfer: Transfer,
    pause: ReplacementProjectionPause,
    before: OperationUpdated,
}

/// Move a call to an answering phone that keys the right digits, and stop
/// the move right after the sound was switched.
async fn switching(id: &str) -> Switching {
    let mut host = Host::start("EdDSA").await;
    let route = configure_phone(&mut host, Phone::new(true).await).await;
    let call = establish_call(&host).await;
    let pause = host
        .server()
        .service
        .pause_canonical_sip_cut_for_test(id)
        .unwrap();
    let mut transfer = start_transfer(&host, &call, &route, id).await;
    tokio::time::timeout(Duration::from_secs(20), async {
        route.phone.answered.notified().await;
        let mut media = tokio::time::interval(Duration::from_millis(20));
        let mut frame = 0;
        loop {
            tokio::select! {
                biased;
                _ = pause.entered() => break,
                _ = media.tick() => {
                    route.phone.speak().await;
                    frame += 1;
                    let slot = frame % 50;
                    if frame >= 50 && matches!(slot, 0 | 5 | 10) {
                        route.phone.digit(CONFIRMATION[slot / 5]).await;
                    }
                }
            }
        }
    })
    .await
    .expect("the call was never switched to the phone");
    let before = transfer.controller.status(&transfer.command).await.unwrap();
    assert_eq!(state_of(&before), "committing");
    assert!(before.result.is_none());
    assert_eq!(pause.sip_readers(REMOTE), Some((true, true)));
    Switching {
        host,
        route,
        call,
        transfer,
        pause,
        before,
    }
}

impl Switching {
    /// Let the switch be recorded. The move completes with the record it
    /// began with, the phone talks both ways and was called once.
    async fn completes(mut self, what: &str) {
        self.pause.release();
        let done = wait_terminal(&mut self.transfer.controller, &self.transfer.command).await;
        assert_eq!(state_of(&done), "completed", "{what}");
        assert_eq!(done.record_id, self.before.record_id, "{what}");
        assert_eq!(done.revision, self.before.revision + 1, "{what}");
        assert!(
            done.result.as_ref().unwrap()["connection_id"].is_string(),
            "{what}"
        );
        assert_eq!(
            topology_revision(&self.transfer.reader, &self.call.cid).await,
            self.transfer.command.expected_revision + 1,
            "{what}"
        );
        assert!(
            phone_hears(&mut self.call.remote, &self.route.phone).await > 30,
            "{what}: the phone hears the other person"
        );
        assert!(
            hears_phone(&self.route.phone, &mut self.call.remote).await > 30,
            "{what}: the other person hears the phone"
        );
        assert!(!self.route.phone.received(Method::Bye), "{what}");
        assert_eq!(self.route.phone.calls(), 1, "{what}");
        close(self.call).await;
        self.host.finish().await;
    }
}

/// A cancel that arrives after the sound was switched neither stops the move
/// nor takes the phone out again. The cancel's own reply says what it found,
/// the move stays `committing`, and it completes when the switch is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_during_the_switch_to_a_phone_neither_stops_nor_undoes_it() {
    let mut s = switching("cancel-in-switch").await;
    let reply = s
        .transfer
        .controller
        .http
        .request_value(
            "operation.cancel",
            json!({"operation_id":s.transfer.command.operation_id}),
            CommandScope {
                operation_id: Some("cancel-in-switch-cancel".into()),
                ..source_scope(&s.transfer.command.conversation_id)
            },
        )
        .await;
    // The cancel is its own operation. It is answered, and its answer says
    // that it found the move in its switch and decided nothing about it.
    let batch = reply.expect("the cancel was not answered");
    let mut answered = false;
    for frame in &batch.frames {
        observe(
            &format!("cancel-in-switch kind={}", frame.kind()),
            &frame.original()["payload"],
        );
        let Payload::OperationUpdated(record) = frame.payload() else {
            continue;
        };
        assert_eq!(record.operation_id.as_str(), "cancel-in-switch-cancel");
        let result = record.result.as_ref().expect("the cancel's decision");
        assert_eq!(result["target_operation_id"], "cancel-in-switch");
        assert_eq!(result["state_at_decision"], "committing");
        assert_eq!(result["disposition"], "reconciliation_required");
        answered = true;
    }
    assert!(answered, "the cancel's reply carried no decision");
    let during = s
        .transfer
        .controller
        .status(&s.transfer.command)
        .await
        .unwrap();
    assert_eq!(state_of(&during), "committing");
    assert_eq!(during.record_id, s.before.record_id);
    assert_eq!(during.revision, s.before.revision);
    assert!(during.result.is_none());
    // Both directions of the switched pair stay as they were.
    assert_eq!(s.pause.sip_readers(REMOTE), Some((true, true)));
    assert!(!s.route.phone.received(Method::Bye));
    assert!(!s.route.phone.received(Method::Cancel));
    s.completes("after a cancel during the switch").await;
}

/// Status reads during the switch settle nothing. Whoever reads (the
/// credential that asked, or another one of the same person) and however
/// the read names the move (by conversation, or by its session and
/// connection too), every read gives the same record, still `committing`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_reads_during_the_switch_to_a_phone_settle_nothing() {
    let mut s = switching("reads-in-switch").await;
    let mut other = Controller::open(&s.host, REPLACE_OPS).await;
    let id = s.transfer.command.operation_id.clone();
    let cid = s.call.cid.clone();
    for round in 0..8 {
        let reads = [
            s.transfer.controller.status(&s.transfer.command).await,
            s.transfer
                .controller
                .http
                .operation_get(&id, conversation_scope(&cid))
                .await,
            other.status(&s.transfer.command).await,
            other
                .http
                .operation_get(&id, conversation_scope(&cid))
                .await,
        ];
        for (reader, read) in reads.into_iter().enumerate() {
            let read = read.unwrap_or_else(|e| panic!("read {round}/{reader} failed: {e:?}"));
            assert_eq!(state_of(&read), "committing", "read {round}/{reader}");
            assert_eq!(read.record_id, s.before.record_id, "read {round}/{reader}");
            assert_eq!(read.revision, s.before.revision, "read {round}/{reader}");
            assert!(read.result.is_none(), "read {round}/{reader}");
        }
    }
    assert_eq!(s.pause.sip_readers(REMOTE), Some((true, true)));
    assert!(!s.route.phone.received(Method::Bye));
    s.completes("after reads during the switch").await;
}

/// The server stops during the switch and starts again. Nobody can say then
/// whether the phone took the call: the move is closed as `unknown` without
/// a result and without a change of who is in the call, the same record
/// answers a repeat of the command, the phone is hung up, hears nothing and
/// is not called a second time, and the two devices join again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_during_the_switch_to_a_phone_never_calls_the_phone_again() {
    let mut s = switching("restart-in-switch").await;
    // The stop cannot wait for the switch. It reports the one result it could
    // not save, as a server that lost its process would leave it.
    let unsaved = s.host.restart_unsettled().await;
    let mut controller = Controller::open(&s.host, REPLACE_OPS).await;
    let after = controller.status(&s.transfer.command).await.unwrap();
    let revision = topology_revision(&s.transfer.reader, &s.call.cid).await;
    observe(
        "restart-in-switch",
        format!(
            "unsaved={unsaved} state={} topology_revision={revision} expected_revision={} bye={} methods={:?}",
            state_of(&after),
            s.transfer.command.expected_revision,
            s.route.phone.received(Method::Bye),
            s.route.phone.methods.lock().unwrap()
        ),
    );
    assert_eq!(after.record_id, s.before.record_id);
    assert_eq!(state_of(&after), "unknown");
    assert!(after.result.is_none());
    // A switch nobody proved does not change who is in the call.
    assert_eq!(revision, s.transfer.command.expected_revision);
    let replay = controller
        .http
        .transition(s.transfer.command.clone())
        .await
        .unwrap();
    assert_eq!(replay.record_id, after.record_id);
    assert_eq!(replay.revision, after.revision);
    assert_eq!(state_of(&replay), "unknown");
    assert_eq!(
        s.route.phone.listen(Duration::from_millis(1500)).await,
        0,
        "no sound for the phone after the restart"
    );
    assert_eq!(s.route.phone.calls(), 1, "a restart never dials again");
    assert!(
        s.route.phone.received(Method::Bye),
        "the phone was left in a call nobody answers for"
    );
    let settled = controller.status(&s.transfer.command).await.unwrap();
    assert_eq!(state_of(&settled), "unknown");
    assert_eq!(settled.revision, after.revision);
    rejoin(&s.host, s.call, "switch-rejoin").await;
    s.host.finish().await;
}
