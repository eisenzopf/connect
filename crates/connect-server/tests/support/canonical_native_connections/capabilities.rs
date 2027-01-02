//! Actual signed receipt of peer descriptors; listener fanout is separate.
use super::*;
use connect_protocol::events::{ConnectionState, SnapshotItem, StreamState};
use rvoip_uctp::v2::payloads::{OperationState, OperationUpdated};
pub(super) fn scope(cid: &str, operation: &str, revision: u64) -> CommandScope {
    CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("codec-target".into()),
        operation_id: Some(operation.into()),
        expected_revision: Some(revision),
    }
}
pub(super) fn participant(f: &Fixture, connection: &str) -> String {
    f.server
        .store
        .held_origin_for_test("native-session", connection)
        .unwrap()
        .participant_id()
        .to_owned()
}

// Read the installed connection and stream set as the original participant.
// This actor is also authorized to see the private consultant.
pub(super) fn readiness(
    f: &Fixture,
    cid: &str,
    connection: &str,
) -> (ConnectionState, Vec<StreamState>) {
    unless_busy(|| try_readiness(f, cid, connection)).unwrap()
}

/// The same, with the Store's refusal of the read left to the caller.
pub(super) fn try_readiness(
    f: &Fixture,
    cid: &str,
    connection: &str,
) -> connect_protocol::Result<(ConnectionState, Vec<StreamState>)> {
    let store = &f.server.store;
    let credential = store
        .authenticate(&f.client.credential)
        .unwrap()
        .credential_id;
    let page = store.conversation_snapshot(&credential, cid, Default::default())?;
    assert!(!page.has_more);
    let mut current = None;
    let mut streams = Vec::new();
    for item in page.items {
        match item {
            SnapshotItem::Connection(c)
                if c.session_id == "native-session" && c.connection_id == connection =>
            {
                assert!(current.replace(c).is_none());
            }
            SnapshotItem::Stream(stream)
                if stream.session_id == "native-session"
                    && stream.connection_id.as_deref() == Some(connection) =>
            {
                streams.push(stream);
            }
            _ => {}
        }
    }
    streams.sort_by(|a, b| a.stream_id.cmp(&b.stream_id));
    let current = current.expect("installed connection");
    assert!(current.stream_revision.is_some());
    Ok((current, streams))
}

// The signed SDK receipt binds the exact participant, descriptor and trigger.
// Verify that the same record is still installed after a replay or refusal.
fn assert_current(f: &Fixture, receipt: &OperationUpdated) {
    let result = receipt.result.as_ref().unwrap();
    let origin = f
        .server
        .store
        .held_origin_for_test("native-session", "codec-target")
        .unwrap();
    assert_eq!(result["connection_generation"], origin.generation());
    assert_eq!(result["by_participant"], origin.participant_id());
    assert_eq!(
        origin.session_advertisement_current(receipt.record_id.as_ref().unwrap().as_str(), result),
        Some(true)
    );
}

pub(super) async fn next_advertisement(client: &mut CanonicalClient, algorithm: &str) -> Envelope {
    for _ in 0..128 {
        let frame = client.receive().await.unwrap();
        if frame.kind() == "capability.advertise" {
            lifecycle::observe(algorithm, &frame);
            return frame;
        }
        assert!(
            matches!(
                frame.kind(),
                "connection.ready" | "stream.opened" | "stream.closed" | "connection.quality"
            ),
            "unexpected frame: {:?}",
            frame.original()
        );
    }
    panic!("advertisement missing behind bounded lifecycle hints");
}
pub(super) async fn barrier_without_advertisement(client: &mut CanonicalClient) {
    let id = client.keepalive().await.unwrap();
    loop {
        let frame = client.receive().await.unwrap();
        if frame.kind() == "ack" {
            assert_eq!(frame.original()["in_reply_to"], id);
            return;
        }
        assert!(
            matches!(
                frame.kind(),
                "connection.ready"
                    | "stream.opened"
                    | "stream.closed"
                    | "connection.quality"
                    // The consultant joined the public call before the talk.
                    | "session.participant.joined"
            ),
            "unexpected publication: {:?}",
            frame.original()
        );
    }
}
#[tokio::test]
async fn production_native_capability_delivery_uses_the_recipient_physical_writer_and_latest_source_descriptor_without_republishing_replay(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let mut f = Fixture::with_native_end_scope(algorithm, 12).await;
        f.client.timeout_ms = 8000;
        let (mut scene, ()) =
            codecs::setup_started(f, (), "delivery-target-offer", "delivery-source-offer").await;
        let pid = participant(&scene.f, "codec-target");
        let first = json!({"audio_codecs":[{"name":"pcmu","params":{}}],"future":{"version":1,"exact":[true,17]}});
        let latest = json!({"audio_codecs":[],"future":{"version":2,"exact":[false,29]}});
        let original = scope(&scene.cid, "delivery-first", 2);
        let receipt = scene.clients[1]
            .advertise_native_capabilities(original.clone(), &pid, first.clone(), "endpoint-change")
            .await
            .unwrap();
        assert_eq!(receipt.state, OperationState::Completed);
        let newest = scene.clients[1]
            .advertise_native_capabilities(
                scope(&scene.cid, "delivery-latest", 2),
                &pid,
                latest.clone(),
                "network-adapt",
            )
            .await
            .unwrap();
        assert_eq!(newest.state, OperationState::Completed);
        let own_operation = scene.clients[0]
            .operation_get(
                "delivery-source-offer",
                CommandScope {
                    conversation_id: Some(scene.cid.clone()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(own_operation.state, OperationState::Completed);
        let mut previous = 0;
        loop {
            // This peer owns codec-source. The signed fact names codec-target;
            // source wire scope must not be mistaken for recipient routing.
            let frame = next_advertisement(&mut scene.clients[0], algorithm).await;
            assert_eq!(frame.original()["cid"], scene.cid);
            assert_eq!(frame.original()["sid"], "native-session");
            assert_eq!(frame.original()["connid"], "codec-target");
            assert!(frame.original().get("in_reply_to").is_none());
            assert!(frame.original().get("operation_id").is_none());
            assert_eq!(frame.original()["payload"]["by_participant"], pid);
            let version = frame.original()["payload"]["capabilities"]["future"]["version"]
                .as_u64()
                .unwrap();
            assert!(version >= previous);
            previous = version;
            if version == 2 {
                assert_eq!(frame.original()["payload"]["capabilities"], latest);
                break;
            }
            assert_eq!(version, 1);
            assert_eq!(frame.original()["payload"]["capabilities"], first);
        }
        assert_eq!(
            scene.clients[1]
                .advertise_native_capabilities(original, &pid, first, "endpoint-change")
                .await
                .unwrap()
                .result,
            receipt.result
        );
        // Drain both edges of the original replay exclusion window.
        barrier_without_advertisement(&mut scene.clients[0]).await;
        tokio::time::sleep(Duration::from_millis(240)).await;
        barrier_without_advertisement(&mut scene.clients[0]).await;
        assert_current(&scene.f, &newest);
        assert_audio_reaches_other_participant(&mut scene.clients, scene.sh, &[scene.th], 91000)
            .await;
        scene.clients.swap(0, 1);
        assert_audio_reaches_other_participant(&mut scene.clients, scene.th, &[scene.sh], 92000)
            .await;
        for client in scene.clients {
            client.shutdown().await.unwrap();
        }
        scene.f.server.shutdown().await.unwrap();
    }
}
#[tokio::test]
async fn production_native_capability_gain_negotiates_new_codec_and_withdrawal_preserves_existing_audio_and_selectors(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let mut f = Fixture::with_native_end_scope(algorithm, 12).await;
        f.client.timeout_ms = 8000;
        let pcmu = json!({"audio_codecs":[{"name":"pcmu","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
        let pcma = json!({"audio_codecs":[{"name":"pcma","params":{"sample_rate":8000,"channels":1}}],"max_streams_per_connection":8,"identity_assurance_offered":"identified"});
        let (mut s, ()) = codecs::setup_started_capabilities(
            f,
            (),
            "caps-gain-target-offer",
            "caps-gain-source-offer",
            pcmu.clone(),
        )
        .await;
        let pid = participant(&s.f, "codec-target");
        let change = json!({"action":"codec-renegotiate","streams":["codec-monitor"],"codec_preferences":["pcma"]});
        let unavailable = s.clients[1]
            .request_value(
                "connection.update",
                change.clone(),
                scope(&s.cid, "caps-before-gain", 2),
            )
            .await
            .unwrap();
        unavailable.ack().unwrap();
        assert_eq!(
            unavailable
                .frames
                .iter()
                .find(|e| e.kind() == "operation.updated")
                .unwrap()
                .original()["payload"]["state"],
            "failed"
        );
        let first_scope = scope(&s.cid, "caps-declared-pcmu", 2);
        let first = s.clients[1]
            .advertise_native_capabilities(
                first_scope.clone(),
                &pid,
                pcmu.clone(),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(first.state, OperationState::Completed, "{first:?}");
        let gained_scope = scope(&s.cid, "caps-declared-pcma", 2);
        let gained = s.clients[1]
            .advertise_native_capabilities(
                gained_scope.clone(),
                &pid,
                pcma.clone(),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(gained.state, OperationState::Completed);
        assert_eq!(
            s.clients[1]
                .advertise_native_capabilities(first_scope, &pid, pcmu, "endpoint-change")
                .await
                .unwrap()
                .result,
            first.result
        );
        assert_current(&s.f, &gained);
        // Declaration and historical replay do not alter the original RTP path.
        assert_audio_reaches_other_participant(&mut s.clients, s.sh, &[s.th], 86000).await;
        let changed_scope = scope(&s.cid, "caps-gained-pcma", 2);
        s.clients[1]
            .send_value("connection.update", change.clone(), changed_scope.clone())
            .await
            .unwrap();
        let callback = s.clients[1].receive_control().await.unwrap();
        assert_eq!(callback.kind(), "connection.offer");
        let selected = &callback.original()["payload"]["substrate_setup"]["streams"][0];
        assert_eq!(selected["codec"]["name"], "pcma");
        let changed = selected["stream_local_id"].as_u64().unwrap() as u16;
        assert_ne!(changed, s.th);
        codecs::answer(&mut s.clients[1], &callback, &changed_scope, false).await;
        let done = codecs::completed(&mut s.clients[1], "completed").await;
        assert_eq!(done.original()["payload"]["result"]["stream_revision"], 3);
        codecs::decoded_pcma(&mut s.clients, s.sh, changed, 87000).await;
        codecs::decoded_return(&mut s.clients, s.sh, changed, 88000).await;
        let withdrawn = s.clients[1]
            .advertise_native_capabilities(
                scope(&s.cid, "caps-withdraw", 3),
                &pid,
                json!({}),
                "network-adapt",
            )
            .await
            .unwrap();
        assert_eq!(withdrawn.state, OperationState::Completed);
        // A late replay must not restore the old future-negotiation snapshot.
        assert_eq!(
            s.clients[1]
                .advertise_native_capabilities(gained_scope, &pid, pcma, "endpoint-change")
                .await
                .unwrap()
                .state,
            OperationState::Completed
        );
        assert_current(&s.f, &withdrawn);
        let refused = s.clients[1]
            .request_value(
                "connection.update",
                change,
                scope(&s.cid, "caps-after-withdraw", 3),
            )
            .await
            .unwrap();
        refused.ack().unwrap();
        assert_eq!(
            refused
                .frames
                .iter()
                .find(|e| e.kind() == "operation.updated")
                .unwrap()
                .original()["payload"]["state"],
            "failed"
        );
        // Existing port selectors remain usable without new parameter exchange.
        let retained = s.clients[1]
            .request_value(
                "stream.subscribe",
                json!({"subscriptions":[{"strm_id":"codec-voice"}]}),
                scope(&s.cid, "caps-retain-selector", 3),
            )
            .await
            .unwrap();
        retained.ack().unwrap();
        assert_eq!(
            retained
                .frames
                .iter()
                .find(|e| e.kind() == "operation.updated")
                .unwrap()
                .original()["payload"]["state"],
            "completed"
        );
        codecs::decoded_pcma(&mut s.clients, s.sh, changed, 89000).await;
        codecs::decoded_return(&mut s.clients, s.sh, changed, 90000).await;
        for client in s.clients {
            client.shutdown().await.unwrap();
        }
        s.f.server.shutdown().await.unwrap();
    }
}
#[tokio::test]
async fn production_native_capability_receipt_replay_preserves_newer_descriptor_without_changing_actual_audio(
) {
    for algorithm in ["EdDSA", "ES256"] {
        let mut f = Fixture::with_native_end_scope(algorithm, 12).await;
        f.client.timeout_ms = 8000;
        let (mut s, ()) =
            codecs::setup_started(f, (), "capability-target-offer", "capability-source-offer")
                .await;
        let pid = participant(&s.f, "codec-target");
        let before = readiness(&s.f, &s.cid, "codec-target");
        let first_scope = scope(&s.cid, "capability-first", 2);
        let descriptor = json!({"audio_codecs":[{"name":"g.711-mu","params":{"sample_rate":8000}}],"identity_assurance_offered":"identified","future":{"exact":[1,true]}});
        let first = s.clients[1]
            .advertise_native_capabilities(
                first_scope.clone(),
                &pid,
                descriptor.clone(),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(first.state, OperationState::Completed);
        assert_eq!(first.result.as_ref().unwrap()["connection_generation"], 1);
        let latest = json!({"audio_codecs":[],"data_protocols":["future-protocol"],"future":{"latest":"exact"}});
        let newest = s.clients[1]
            .advertise_native_capabilities(
                scope(&s.cid, "capability-latest", 2),
                &pid,
                latest.clone(),
                "network-adapt",
            )
            .await
            .unwrap();
        assert_eq!(newest.state, OperationState::Completed);
        let replay = s.clients[1]
            .advertise_native_capabilities(
                first_scope.clone(),
                &pid,
                descriptor.clone(),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(first.result, replay.result);
        assert_current(&s.f, &newest);
        let stored = newest.result.as_ref().unwrap();
        assert_eq!(stored["capabilities"], latest);
        assert_eq!(stored["by_participant"], pid);
        assert_eq!(readiness(&s.f, &s.cid, "codec-target"), before);
        let changed = s.clients[1]
            .advertise_native_capabilities(first_scope, &pid, descriptor, "operator-policy")
            .await;
        assert!(matches!(changed,Err(ClientError::Application(e)) if e.code=="conflict"));
        let false_assurance = s.clients[1]
            .advertise_native_capabilities(
                scope(&s.cid, "capability-false-assurance", 2),
                &pid,
                json!({"identity_assurance_offered":"user-authorized"}),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(false_assurance.state, OperationState::Failed);
        assert_current(&s.f, &newest);
        let wrong = s.clients[1]
            .advertise_native_capabilities(
                scope(&s.cid, "capability-wrong-member", 2),
                "foreign-participant",
                json!({}),
                "endpoint-change",
            )
            .await;
        assert!(matches!(wrong,Err(ClientError::Application(e)) if e.code=="forbidden"));
        let mut foreign = CanonicalClient::open(s.f.client.clone()).await.unwrap();
        let denied = foreign
            .advertise_native_capabilities(
                scope(&s.cid, "capability-foreign", 2),
                &pid,
                json!({}),
                "endpoint-change",
            )
            .await;
        assert!(matches!(denied,Err(ClientError::Application(e)) if e.code=="forbidden"));
        foreign.shutdown().await.unwrap();
        let stale = s.clients[1]
            .advertise_native_capabilities(
                scope(&s.cid, "capability-stale", 1),
                &pid,
                json!({}),
                "endpoint-change",
            )
            .await
            .unwrap();
        assert_eq!(stale.state, OperationState::Failed);
        let mut http = CanonicalHttpClient::open(canonical_http_config(&s.f))
            .await
            .unwrap();
        let response = http
            .request_value(
                "capability.advertise",
                json!({"by_participant":pid,"capabilities":{},"trigger":"endpoint-change"}),
                scope(&s.cid, "capability-http", 2),
            )
            .await;
        let error = match response {
            Ok(batch) => batch.ack().unwrap_err(),
            Err(e) => e,
        };
        assert!(
            matches!(error,ClientError::Application(e) if matches!(e.code.as_str(),"unsupported-media-profile"|"unsupported-command"))
        );
        assert_current(&s.f, &newest);
        assert_audio_reaches_other_participant(&mut s.clients, s.sh, &[s.th], 83000).await;
        s.clients.swap(0, 1);
        assert_audio_reaches_other_participant(&mut s.clients, s.th, &[s.sh], 84000).await;
        for client in s.clients {
            client.shutdown().await.unwrap();
        }
        s.f.server.shutdown().await.unwrap();
    }
}
#[test]
fn production_native_capability_journal_failure_keeps_metadata_atomic_and_recovery_releases_source_readers(
) {
    use tracing_subscriber::prelude::*;

    // Recovery emits one warning after the first unsuccessful writer reply.
    // Observe only this fixture's runtime, including native control's blocking
    // workers. A Committing notice alone precedes the attempted SQLite write.
    struct Refusal(std::sync::Arc<tokio::sync::Notify>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Refusal {
        fn on_event(&self, _: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
            self.0.notify_one();
        }
    }
    thread_local! {
        static PROBE: std::cell::RefCell<Option<tracing::dispatcher::DefaultGuard>> =
            const { std::cell::RefCell::new(None) };
    }
    let refused = std::sync::Arc::new(tokio::sync::Notify::new());
    let probe =
        Refusal(refused.clone()).with_filter(tracing_subscriber::filter::filter_fn(|meta| {
            meta.target() == "connect_service::canonical_native::running::settlement"
                && *meta.level() == tracing::Level::WARN
        }));
    let dispatch = tracing::Dispatch::new(tracing_subscriber::registry().with(probe));
    let _guard = tracing::dispatcher::set_default(&dispatch);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            PROBE.with(|slot| {
                slot.replace(Some(tracing::dispatcher::set_default(&dispatch)));
            });
        })
        .on_thread_stop(|| PROBE.with(|slot| drop(slot.take())))
        .build()
        .unwrap()
        .block_on(capability_writer_recovery(refused));
}

async fn capability_writer_recovery(refused: std::sync::Arc<tokio::sync::Notify>) {
    let mut s = codecs::setup().await;
    let pid = participant(&s.f, "codec-target");
    let c = rusqlite::Connection::open(&s.f.config.database).unwrap();
    c.execute_batch(
        "CREATE TRIGGER controlled_capability_record_failure BEFORE INSERT ON durable_journal_facts
         WHEN NEW.subject_kind=13 AND NEW.kind=5
           AND json_extract(CAST(NEW.body AS TEXT),'$.change.Device.Result.state')='Succeeded'
           AND EXISTS(SELECT 1 FROM durable_journal_facts AS original
                      WHERE original.seq=NEW.original_seq AND original.mutation_id='capability-recover')
         BEGIN SELECT RAISE(ABORT,'controlled capability recording failure'); END;",
    )
    .unwrap();
    let journal = || -> (u64, u64) {
        c.query_row(
            "SELECT count(*) FILTER (WHERE fact.kind=4 AND fact.attempt_seq=fact.seq),
                    count(*) FILTER (WHERE fact.kind=5 AND
                      json_extract(CAST(fact.body AS TEXT),'$.change.Device.Result.state')='Succeeded')
             FROM durable_journal_facts AS fact
             JOIN durable_journal_facts AS original ON original.seq=fact.original_seq
             WHERE original.mutation_id='capability-recover' AND fact.subject_kind=13",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
    };
    let command = scope(&s.cid, "capability-recover", 2);
    let descriptor = json!({"audio_codecs":[{"name":"pcmu","params":{}}]});
    let payload =
        json!({"by_participant":pid,"capabilities":descriptor,"trigger":"endpoint-change"});
    // The signed request is answered although its result is not saved.
    let request = s.clients[1]
        .send_value("capability.advertise", payload.clone(), command.clone())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), refused.notified())
        .await
        .expect("writer rejected the catalog result");
    let status_scope = CommandScope {
        conversation_id: command.conversation_id.clone(),
        session_id: command.session_id.clone(),
        connection_id: command.connection_id.clone(),
        ..Default::default()
    };
    let mut http = CanonicalHttpClient::open(canonical_http_config(&s.f))
        .await
        .unwrap();
    let pending = http
        .operation_get("capability-recover", status_scope.clone())
        .await
        .unwrap();
    assert_eq!(pending.state, OperationState::Committing);
    assert!(pending.result.is_none());
    assert_eq!(journal(), (1, 0));
    let record = pending.record_id.as_ref().unwrap().as_str();
    let origin =
        s.f.server
            .store
            .held_origin_for_test("native-session", "codec-target")
            .unwrap();
    assert_eq!(
        origin.session_advertisement_current(record, &payload),
        Some(false)
    );
    assert_audio_reaches_other_participant(&mut s.clients, s.sh, &[s.th], 85000).await;
    barrier_without_advertisement(&mut s.clients[0]).await;
    let told = tokio::time::timeout(Duration::from_secs(5), async {
        let update = s.clients[1].receive_control().await.unwrap();
        let rvoip_uctp::v2::Payload::OperationUpdated(told) = update.payload() else {
            panic!("expected the open catalog command, got {}", update.kind())
        };
        let ack = s.clients[1].receive_control().await.unwrap();
        assert_eq!(ack.kind(), "ack");
        for frame in [&update, &ack] {
            let wire = frame.original();
            assert_eq!(wire["in_reply_to"], request);
            assert_eq!(wire["operation_id"], "capability-recover");
            assert_eq!(wire["cid"], s.cid);
            assert_eq!(wire["sid"], "native-session");
            assert_eq!(wire["connid"], "codec-target");
        }
        told.clone()
    })
    .await
    .expect("an unsaved result left its command without an answer");
    assert_eq!(told.state, OperationState::Committing);
    assert!(told.result.is_none());
    assert_eq!(told.record_id, pending.record_id);
    // The answered command holds no right of its person while it waits.
    let store = s.f.server.store.clone();
    let scope = connect_store::AuthorityScope::identity(
        &s.f.client.identity_id,
        connect_store::AuthorityMode::Write,
    )
    .unwrap();
    let writer = move || {
        let wait = connect_store::AuthorityWait::new(Duration::from_secs(2));
        store.acquire_authority(&[scope.clone()], &wait).map(drop)
    };
    tokio::task::spawn_blocking(writer.clone())
        .await
        .unwrap()
        .unwrap();
    // Its connection goes on, and others still learn nothing.
    let id = s.clients[1].keepalive().await.unwrap();
    reply(&mut s.clients[1], &id, "ack").await;
    barrier_without_advertisement(&mut s.clients[0]).await;
    assert_eq!(journal(), (1, 0));
    c.execute_batch("DROP TRIGGER controlled_capability_record_failure")
        .unwrap();
    save_something(&s.f, &s.cid, "capability-recover", "saved-after-capability").await;
    wait_native_operation(&s.f, &s.f.client.credential, &s.cid, "capability-recover").await;
    let done = operation_status(&s.f, &s.cid, "capability-recover").await;
    assert_eq!(done.state, OperationState::Completed);
    assert_eq!(done.operation_id.as_str(), "capability-recover");
    assert_eq!(done.expected_revision, Some(2));
    assert_eq!(done.record_id, pending.record_id);
    assert!(done.revision > pending.revision);
    assert_current(&s.f, &done);
    assert_eq!(journal(), (1, 1));
    let status = s.clients[1]
        .operation_get("capability-recover", status_scope)
        .await
        .unwrap();
    assert_eq!(status.state, done.state);
    assert_eq!(status.record_id, done.record_id);
    assert_eq!(status.revision, done.revision);
    assert_eq!(status.result, done.result);
    let recovered = s.clients[1]
        .advertise_native_capabilities(command, &pid, descriptor.clone(), "endpoint-change")
        .await
        .unwrap();
    assert_eq!(recovered.state, done.state);
    assert_eq!(recovered.record_id, done.record_id);
    assert_eq!(recovered.revision, done.revision);
    assert_eq!(recovered.result, done.result);
    assert_current(&s.f, &recovered);
    let delivered = next_advertisement(&mut s.clients[0], "EdDSA").await;
    assert_eq!(delivered.original()["payload"]["capabilities"], descriptor);
    barrier_without_advertisement(&mut s.clients[0]).await;
    assert_eq!(journal(), (1, 1));
    // The original reply and the one disclosure have now crossed their
    // actual writers. No source reader may survive recovery or replay.
    tokio::task::spawn_blocking(writer).await.unwrap().unwrap();
    drop(c);
    for client in s.clients {
        client.shutdown().await.unwrap();
    }
    s.f.server.shutdown().await.unwrap();
}
#[tokio::test]
async fn production_native_capability_advertisement_requires_its_named_permission_beyond_connection_creation(
) {
    let f = Fixture::with_native_end_scope("EdDSA", 8).await;
    ready_endpoint(&f).await;
    let mut limited = Scope::collaboration(vec!["*".into()]);
    limited.operations.retain(|p| p != "capability.advertise");
    let config = party_with_scope(
        &f,
        &f.client.identity_id,
        108,
        vec!["audio".into()],
        limited,
    );
    let mut owner = CanonicalClient::open(f.client.clone()).await.unwrap();
    let cid = session(&f, &mut owner).await;
    let mut peer = CanonicalClient::open(config.clone()).await.unwrap();
    negotiate(
        &mut peer,
        &cid,
        "capability-limited-offer",
        "capability-limited-slot",
    )
    .await;
    wait_native_operation(&f, &config.credential, &cid, "capability-limited-offer").await;
    let pid = participant(&f, "capability-limited-slot");
    let scope = CommandScope {
        conversation_id: Some(cid),
        session_id: Some("native-session".into()),
        connection_id: Some("capability-limited-slot".into()),
        operation_id: Some("capability-limited".into()),
        expected_revision: Some(1),
    };
    let denied = peer
        .advertise_native_capabilities(scope, &pid, json!({}), "endpoint-change")
        .await;
    assert!(matches!(denied,Err(ClientError::Application(e)) if e.code=="forbidden"));
    let count: u64 = rusqlite::Connection::open(&f.config.database)
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM durable_journal_facts WHERE mutation_id='capability-limited'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
    assert!(f.server.store.authenticate(&config.credential).is_ok());
    let id = peer.keepalive().await.unwrap();
    reply(&mut peer, &id, "ack").await;
    peer.shutdown().await.unwrap();
    owner.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
}
