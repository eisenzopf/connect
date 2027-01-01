//! Production signed data, real physical writers and durable message custody.
use super::*;
use crate::sdk_handles::journal;
use connect_protocol::{
    events::JournalData,
    native_data::{WriteDisposition, WriteProvenance},
};
fn capabilities_for(protocol: &str) -> Value {
    json!({"data_protocols":[protocol],"max_streams_per_connection":8,"identity_assurance_offered":"identified"})
}
async fn select_protocol(
    target: &mut CanonicalClient,
    cid: &str,
    protocol: &str,
    selection: Value,
) {
    // This target uses Fixture.client's existing five-second SDK budget.
    // Polling the same original record never renews that initial deadline.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("data-target".into()),
        operation_id: Some("data-subscribe".into()),
        expected_revision: Some(1),
    };
    let input = json!({"subscriptions":[selection]});
    let request = tokio::time::timeout_at(
        until,
        target.send_value("stream.subscribe", input.clone(), scope.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    finish_original_control(
        target,
        scope,
        request,
        "stream.subscribe",
        input,
        "completed",
        Some(capabilities_for(protocol)),
        until,
    )
    .await;
}

async fn publish(
    source: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    message: &str,
    to: &str,
    body: &str,
) -> Envelope {
    publish_state(source, cid, operation, message, to, body, "completed").await
}
async fn publish_state(
    source: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    message: &str,
    to: &str,
    body: &str,
    state: &str,
) -> Envelope {
    send_data_state(
        source,
        cid,
        operation,
        json!({"msg_id":message,"label":"application","to":[to],"content_type":"application/json","body":body,"reliability":{"mode":"reliable_ordered"}}),
        state,
    ).await
}
async fn send_data_state(
    source: &mut CanonicalClient,
    cid: &str,
    operation: &str,
    input: Value,
    state: &str,
) -> Envelope {
    // The source is the original party client (timeout_ms=10_000). Acceptance,
    // read-only observations and the final ACK share that one original budget.
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("data-source".into()),
        operation_id: Some(operation.into()),
        expected_revision: None,
    };
    let request = tokio::time::timeout_at(
        until,
        source.send_value("message.send", input.clone(), scope.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    let (offer, reply) = finish_original_control(
        source,
        scope,
        request,
        "message.send",
        input,
        state,
        None,
        until,
    )
    .await;
    assert!(
        offer.is_none(),
        "data submission must not allocate another media route"
    );
    if state == "completed" {
        assert_eq!(
            reply.original()["payload"]["result"]["core_queue_admission"],
            true
        );
    }
    reply
}

/// What the sender is told about each local write of its data messages: the
/// events of the Conversation, read by that member from a point before them.
struct Outcomes {
    reader: String,
    cid: String,
    after: String,
}
impl Outcomes {
    fn open(f: &Fixture, cid: &str) -> Self {
        let store = &f.server.store;
        let permission = Scope::collaboration(vec![f.client.identity_id.clone()]);
        let expires = chrono::Utc::now().timestamp() + 600;
        let reader = store
            .issue(&f.peer.identity_id, permission, expires)
            .unwrap()
            .id;
        let first = store
            .conversation_events(&reader, cid, Default::default())
            .unwrap();
        Self {
            reader,
            cid: cid.into(),
            after: first.cursor,
        }
    }
    fn events(&self, f: &Fixture) -> Vec<connect_protocol::events::JournalEvent> {
        let page = f
            .server
            .store
            .conversation_events(
                &self.reader,
                &self.cid,
                connect_protocol::events::EventQuery {
                    after: Some(self.after.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(!page.has_more);
        page.events
    }
    /// (operation, message, disposition), each by the writer itself and
    /// between the two data connections of this test.
    fn read(&self, f: &Fixture) -> Vec<(String, String, WriteDisposition)> {
        self.events(f)
            .into_iter()
            .filter_map(|event| {
                let JournalData::NativeDataWrite(write) = event.data else {
                    return None;
                };
                assert_eq!(write.provenance, WriteProvenance::LocalWriter);
                assert_eq!(write.source_connection_id, "data-source");
                assert_eq!(write.target_connection_id, "data-target");
                Some((
                    event.operation_id.unwrap(),
                    write.message_id,
                    write.disposition,
                ))
            })
            .collect()
    }
    /// Exactly these outcomes, in this order, within three seconds.
    async fn expect(&self, f: &Fixture, wanted: &[(&str, &str, WriteDisposition)]) {
        let wanted: Vec<_> = wanted
            .iter()
            .map(|(operation, message, how)| ((*operation).into(), (*message).into(), *how))
            .collect();
        let end = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let told = self.read(f);
            if told == wanted {
                return;
            }
            assert!(
                tokio::time::Instant::now() < end,
                "local writer outcomes not told: {told:?}, expected {wanted:?}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

/// Local writes that the journal knows were started and does not know ended.
fn unsettled_writes(c: &rusqlite::Connection) -> u64 {
    let count = |phase: &str| {
        c.query_row(
            "SELECT count(*) FROM durable_journal_facts WHERE mutation_id GLOB ?1",
            [format!("native_write_*_{phase}")],
            |r| r.get::<_, u64>(0),
        )
        .unwrap()
    };
    count("reservation") - count("result")
}

/// The save of a write's outcome fails until the trigger is dropped.
fn refuse_outcomes(c: &rusqlite::Connection, trigger: &str) {
    c.execute_batch(&format!(
        "CREATE TRIGGER {trigger} BEFORE INSERT ON durable_journal_facts
         WHEN NEW.mutation_id GLOB 'native_write_*_result'
         BEGIN SELECT RAISE(ABORT,'controlled writer recording failure'); END;"
    ))
    .unwrap();
}

/// Saved steps (`admit`, `begin`, `finish`, `cancel`) of one data command.
fn saved_steps(c: &rusqlite::Connection, operation: &str, step: &str) -> u64 {
    c.query_row(
        "SELECT count(*) FROM durable_journal_facts AS fact
         WHERE json_extract(CAST(fact.body AS TEXT),'$.data.change.'||?2) IS NOT NULL
           AND json_extract(CAST(fact.body AS TEXT),'$.data.record')=(
               SELECT json_extract(CAST(admitted.body AS TEXT),'$.data.record')
               FROM durable_journal_facts AS admitted WHERE admitted.mutation_id=?1)",
        [operation, step],
        |r| r.get(0),
    )
    .unwrap()
}
/// The save of one step of one data command fails until the trigger is dropped.
fn refuse_step(c: &rusqlite::Connection, trigger: &str, operation: &str, step: &str) {
    c.execute_batch(&format!(
        "CREATE TRIGGER {trigger} BEFORE INSERT ON durable_journal_facts
         WHEN json_extract(CAST(NEW.body AS TEXT),'$.data.change.{step}') IS NOT NULL
           AND json_extract(CAST(NEW.body AS TEXT),'$.data.record')=(
               SELECT json_extract(CAST(admitted.body AS TEXT),'$.data.record')
               FROM durable_journal_facts AS admitted WHERE admitted.mutation_id='{operation}')
         BEGIN SELECT RAISE(ABORT,'controlled command recording failure'); END;"
    ))
    .unwrap();
}
/// Data messages kept in the Conversation.
fn saved_messages(c: &rusqlite::Connection) -> u64 {
    c.query_row(
        "SELECT count(*) FROM durable_journal_facts
         WHERE json_extract(CAST(body AS TEXT),'$.change.operation.op')='send'
           AND json_extract(CAST(body AS TEXT),'$.change.native_record') IS NOT NULL",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

struct Running {
    f: Fixture,
    source: CanonicalClient,
    target: CanonicalClient,
    cid: String,
    pid: String,
    config: CanonicalClientConfig,
    audio: Option<(u16, u16)>,
}
async fn setup(audio: bool) -> Running {
    setup_protocol(audio, "json").await
}
async fn setup_protocol(audio: bool, protocol: &str) -> Running {
    setup_protocol_selection(audio, protocol, false).await
}
async fn setup_protocol_selection(
    audio: bool,
    protocol: &str,
    participant_selector: bool,
) -> Running {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let endpoint_caps = if audio {
        vec!["audio".into(), "data".into()]
    } else {
        vec!["data".into()]
    };
    ready_endpoint_with_capabilities(&f, endpoint_caps.clone()).await;
    let config = party_with_capabilities(&f, &f.peer.identity_id, 91, false, endpoint_caps);
    let mut target = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut source = CanonicalClient::open(config.clone()).await.unwrap();
    let cid = session_with_media(
        &f,
        &mut target,
        if audio { "voice" } else { "text-chat" },
        if audio {
            json!({"audio":["g.711-mu"],"data":["reliable-ordered"]})
        } else {
            json!({"data":["reliable-ordered"]})
        },
    )
    .await;
    let audio = if audio {
        let t=negotiate_av(&mut target,&cid,"audio-target-offer","audio-target",json!([{"id":"monitor-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
        let s=negotiate_av(&mut source,&cid,"audio-source-offer","audio-source",json!([{"id":"publisher-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}])).await;
        wait_native_operation(&f, &f.client.credential, &cid, "audio-target-offer").await;
        wait_native_operation(&f, &config.credential, &cid, "audio-source-offer").await;
        stream_control(
            &mut target,
            &cid,
            "audio-target",
            "audio-subscribe",
            1,
            "stream.subscribe",
            json!({"subscriptions":[{"strm_id":"publisher-audio"}]}),
        )
        .await;
        target
            .session_command(Request {
                operation_id: "data-upgrade".into(),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(1),
                action: Action::Upgrade {
                    media: vec!["data".into()],
                },
            })
            .await
            .unwrap();
        Some((
            s.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap() as u16,
            t.original()["payload"]["substrate_setup"]["streams"][0]["stream_local_id"]
                .as_u64()
                .unwrap() as u16,
        ))
    } else {
        None
    };
    let target_answer=negotiate_media(&mut target,&cid,"data-target-offer","data-target",json!([{"id":"receiver-application","kind":"data","direction":"recvonly","codec_preferences":[protocol]}]),capabilities_for(protocol)).await;
    // Operation IDs are scoped to each actor. Core admission must not collide
    // when independent participants choose the same logical operation ID.
    let source_answer=negotiate_media(&mut source,&cid,"data-target-offer","data-source",json!([{"id":"application","kind":"data","direction":"sendonly","codec_preferences":[protocol]}]),capabilities_for(protocol)).await;
    wait_native_operation(&f, &f.client.credential, &cid, "data-target-offer").await;
    wait_native_operation(&f, &config.credential, &cid, "data-target-offer").await;
    let pid = target_answer.original()["payload"]["by_participant"]
        .as_str()
        .unwrap()
        .to_owned();
    select_protocol(&mut target, &cid, protocol, if participant_selector {
        json!({"from_participant":source_answer.original()["payload"]["by_participant"],"kinds":["data"]})
    } else { json!({"strm_id":"application"}) }).await;
    Running {
        f,
        source,
        target,
        cid,
        pid,
        config,
        audio,
    }
}
#[tokio::test]
async fn production_native_participant_data_selection_routes_real_json() {
    let Running {
        f,
        mut source,
        mut target,
        cid,
        pid,
        ..
    } = setup_protocol_selection(false, "json", true).await;
    publish(
        &mut source,
        &cid,
        "participant-data",
        "participant-message",
        &pid,
        "{\"selected\":true}",
    )
    .await;
    let delivered = target.receive_control().await.unwrap();
    assert_eq!(
        delivered.original()["payload"]["msg_id"],
        "participant-message"
    );
    assert_eq!(
        delivered.original()["payload"]["body"],
        "{\"selected\":true}"
    );
    source.close();
    target.close();
    f.server.shutdown().await.unwrap();
}
/// The role that the conversation's own answer gives this Session member.
async fn told_role(f: &Fixture, cid: &str, participant: &str) -> String {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more);
    page.items
        .iter()
        .find(|item| {
            item["kind"] == "session_participant" && item["data"]["participant_id"] == participant
        })
        .unwrap_or_else(|| panic!("{participant} is not listed: {:?}", page.items))["data"]["role"]
        .as_str()
        .unwrap()
        .to_owned()
}
#[tokio::test]
async fn production_native_role_projection_preserves_mixed_connections_and_custom_role_permissions()
{
    let Running {
        f,
        source,
        target,
        cid,
        pid,
        audio,
        ..
    } = setup(true).await;
    let (sh, th) = audio.unwrap();
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 27000).await;
    for (index, role) in ["observer", "speaker", "observer"].iter().enumerate() {
        let before = f
            .server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .role_projections;
        let revision = identities::session_beside(&f).await.topology_revision;
        clients[1]
            .session_command(Request {
                operation_id: format!("mixed-role-{index}"),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Role {
                    participant_id: pid.clone(),
                    role: (*role).into(),
                },
            })
            .await
            .unwrap();
        let end = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if f.server
                .service
                .canonical_runtime_snapshot()
                .unwrap()
                .role_projections
                > before
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < end,
                "durable role did not reach native coordinator: {role}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(told_role(&f, &cid, &pid).await, *role);
        // Canonical role labels are custom values, independent of permissions.
        assert_audio_reaches_other_participant(&mut clients, sh, &[th], 27200 + index as u32 * 200)
            .await;
        publish(
            &mut clients[0],
            &cid,
            &format!("mixed-role-data-{index}"),
            &format!("mixed-role-message-{index}"),
            &pid,
            "{\"role\":true}",
        )
        .await;
        assert_eq!(
            clients[1].receive_control().await.unwrap().original()["payload"]["body"],
            "{\"role\":true}"
        );
    }
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .connections,
        4
    );
    for client in &mut clients {
        client.close();
    }
    f.server.shutdown().await.unwrap();
}
#[tokio::test]
async fn production_native_data_routes_original_messages_and_records_local_writes_without_republishing_replay(
) {
    let Running {
        f,
        mut source,
        mut target,
        cid,
        pid,
        config,
        ..
    } = setup(false).await;
    let pid = pid.as_str();
    let outcomes = Outcomes::open(&f, &cid);
    let first = publish(
        &mut source,
        &cid,
        "data-operation-1",
        "data-message-1",
        pid,
        "{\"sequence\":1}",
    )
    .await;
    let delivered = target.receive_control().await.unwrap();
    assert_eq!(
        delivered.kind(),
        "message.send",
        "{:?}",
        delivered.original()
    );
    assert_eq!(
        delivered.scope(rvoip_uctp::v2::Scope::Operation),
        Some("data-operation-1")
    );
    assert_eq!(delivered.original()["payload"]["msg_id"], "data-message-1");
    assert_eq!(delivered.original()["payload"]["body"], "{\"sequence\":1}");
    assert_eq!(
        delivered.scope(rvoip_uctp::v2::Scope::Connection),
        Some("data-target")
    );
    let replay = publish(
        &mut source,
        &cid,
        "data-operation-1",
        "data-message-1",
        pid,
        "{\"sequence\":1}",
    )
    .await;
    assert_eq!(first.original()["payload"], replay.original()["payload"]);
    stored(
        &f,
        &config,
        &cid,
        "data-operation-1",
        "data-message-1",
        b"{\"sequence\":1}",
    );
    publish(
        &mut source,
        &cid,
        "data-operation-2",
        "data-message-2",
        pid,
        "{\"sequence\":2}",
    )
    .await;
    let next = target.receive_control().await.unwrap();
    assert_eq!(next.original()["payload"]["msg_id"], "data-message-2");
    let written = WriteDisposition::LocalWritten;
    let two = [
        ("data-operation-1", "data-message-1", written),
        ("data-operation-2", "data-message-2", written),
    ];
    outcomes.expect(&f, &two).await;
    stored(
        &f,
        &config,
        &cid,
        "data-operation-2",
        "data-message-2",
        b"{\"sequence\":2}",
    );
    // A local write is not a delivery and not a reading by the recipient.
    let receipts = outcomes
        .events(&f)
        .into_iter()
        .filter(|event| matches!(event.data, JournalData::Receipt(_)))
        .count();
    assert_eq!(receipts, 0);
    let sender = member_of(&f, &cid, "data-source").await;
    publish(
        &mut source,
        &cid,
        "data-self-only",
        "data-self-message",
        &sender,
        "{}",
    )
    .await;
    // A statically excluded target must not block the next addressed message.
    publish(
        &mut source,
        &cid,
        "data-operation-4",
        "data-message-4",
        pid,
        "{}",
    )
    .await;
    let next = target.receive_control().await.unwrap();
    assert_eq!(next.original()["payload"]["msg_id"], "data-message-4");
    // The message to its own sender has no recipient, so no outcome either.
    let [first, second] = two;
    let fourth = ("data-operation-4", "data-message-4", written);
    outcomes.expect(&f, &[first, second, fourth]).await;
    drop(source);
    drop(target);
    f.server.shutdown().await.unwrap();
}

/// One completed command and one stored message, whatever was repeated.
fn stored(
    f: &Fixture,
    sender: &CanonicalClientConfig,
    cid: &str,
    operation: &str,
    message: &str,
    body: &[u8],
) {
    let command = (operation, "data-source", message);
    journal::native_data(f, &sender.credential, cid, command, body);
}

/// The participant that the conversation's own answer gives a connection.
async fn member_of(f: &Fixture, cid: &str, connection: &str) -> String {
    let mut http = CanonicalHttpClient::open(canonical_http_config(f))
        .await
        .unwrap();
    let page = http
        .conversation_snapshot(cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap();
    assert!(!page.has_more);
    page.items
        .iter()
        .find(|item| item["kind"] == "connection" && item["data"]["connection_id"] == connection)
        .unwrap_or_else(|| panic!("{connection} is not listed: {:?}", page.items))["data"]
        ["participant_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

async fn rejected(
    source: &mut CanonicalClient,
    cid: &str,
    pid: &str,
    operation: &str,
    message: &str,
    body: &str,
) -> u64 {
    source.send_value("message.send",json!({"msg_id":message,"label":"application","to":[pid],"content_type":"application/json","body":body}),CommandScope{conversation_id:Some(cid.into()),session_id:Some("native-session".into()),connection_id:Some("data-source".into()),operation_id:Some(operation.into()),expected_revision:None}).await.unwrap();
    let e = source.receive_control().await.unwrap();
    assert_eq!(e.kind(), "error", "{:?}", e.original());
    e.original()["payload"]["code"].as_u64().unwrap()
}
/// The pending command as its sender reads it: accepted, nothing submitted.
async fn accepted_without_effect(f: &Fixture, sender: &CanonicalClientConfig, cid: &str) {
    let mut config = canonical_http_config(f);
    config.credential = sender.credential.clone();
    let mut http = CanonicalHttpClient::open(config).await.unwrap();
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        ..Default::default()
    };
    let current = http.operation_get("pending-data", scope).await.unwrap();
    assert_eq!(
        current.state,
        rvoip_uctp::v2::payloads::OperationState::Accepted
    );
    let store = &f.server.store;
    let actor = store.authenticate(&sender.credential).unwrap();
    let get = connect_protocol::transitions::OperationAction::Get {
        operation_id: "pending-data".into(),
    };
    let record = store
        .execute_operation_action(&actor.credential_id, get)
        .unwrap();
    assert!(record.effects.is_empty(), "{:?}", record.effects);
}
#[tokio::test]
async fn production_native_data_preflight_and_pending_replay_cannot_borrow_another_physical_peer() {
    let Running {
        f,
        mut source,
        mut target,
        cid,
        pid,
        config,
        ..
    } = setup(false).await;
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    refuse_step(&c, "data_begin_fault", "pending-data", "begin");
    rejected(
        &mut source,
        &cid,
        &pid,
        "pending-data",
        "pending-message",
        "{}",
    )
    .await;
    accepted_without_effect(&f, &config, &cid).await;
    let mut foreign = CanonicalClient::open(config.clone()).await.unwrap();
    let refused = rejected(
        &mut foreign,
        &cid,
        &pid,
        "pending-data",
        "pending-message",
        "{}",
    )
    .await;
    assert_eq!(refused, 403);
    accepted_without_effect(&f, &config, &cid).await;
    let refused = rejected(
        &mut foreign,
        &cid,
        &pid,
        "foreign-new-data",
        "foreign-new-message",
        "{}",
    )
    .await;
    assert_eq!(refused, 403);
    rejected(
        &mut source,
        &cid,
        &pid,
        "bad-json-data",
        "bad-json-message",
        "invalid JSON",
    )
    .await;
    assert_eq!(saved_messages(&c), 1);
    assert_eq!(saved_steps(&c, "pending-data", "admit"), 1);
    assert_eq!(saved_steps(&c, "pending-data", "begin"), 0);
    c.execute_batch("DROP TRIGGER data_begin_fault").unwrap();
    // Replay the exact intent, including omission of the optional reliability.
    send_data_state(
        &mut source,
        &cid,
        "pending-data",
        json!({"msg_id":"pending-message","label":"application","to":[pid],"content_type":"application/json","body":"{}"}),
        "completed",
    ).await;
    assert_eq!(
        target.receive_control().await.unwrap().original()["payload"]["msg_id"],
        "pending-message"
    );
    drop(c);
    drop(foreign);
    drop(source);
    drop(target);
    f.server.shutdown().await.unwrap();
}
#[cfg(feature = "test-support")]
#[tokio::test]
async fn production_native_data_uses_original_signed_send_during_conversation_reader_saturation() {
    use futures_util::FutureExt;
    let Running {
        f,
        source,
        target,
        cid,
        pid,
        audio,
        ..
    } = setup(true).await;
    let (source_audio, target_audio) = audio.unwrap();
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, source_audio, &[target_audio], 24000)
        .await;

    let store = f.server.store.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let holder = tokio::task::spawn_blocking(move || {
        store.with_conversation_readers_held_for_test(|| {
            entered.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(15)).is_ok()
        })
    });
    let observed = std::panic::AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(2), ready)
            .await
            .expect("all original Conversation readers were acquired")
            .unwrap();
        publish(
            &mut clients[0],
            &cid,
            "data-with-conversation-readers-held",
            "isolated-reader-message",
            &pid,
            "{\"isolated\":true}",
        )
        .await;
        let packet = clients[1].receive_control().await.unwrap();
        assert_eq!(
            packet.original()["payload"]["msg_id"],
            "isolated-reader-message"
        );
        assert_eq!(packet.original()["payload"]["body"], "{\"isolated\":true}");
        assert_audio_reaches_other_participant(&mut clients, source_audio, &[target_audio], 24200)
            .await;
        let c = rusqlite::Connection::open_with_flags(
            &f.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        assert_eq!(saved_messages(&c), 1);
        let operation = "data-with-conversation-readers-held";
        assert_eq!(saved_steps(&c, operation, "finish"), 1);
    })
    .catch_unwind()
    .await;
    let _ = release.send(());
    let readers_joined = holder.await.unwrap().unwrap();
    drop(clients);
    f.server.shutdown().await.unwrap();
    assert!(readers_joined, "the retained readers did not expire early");
    if let Err(error) = observed {
        std::panic::resume_unwind(error);
    }
}

#[tokio::test]
async fn production_native_data_writer_storage_recovery_preserves_audio_and_other_connections() {
    let Running {
        f,
        source,
        target,
        cid,
        pid,
        audio,
        ..
    } = setup(true).await;
    let (sh, th) = audio.unwrap();
    let mut clients = vec![source, target];
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 24000).await;
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    let outcomes = Outcomes::open(&f, &cid);
    refuse_outcomes(&c, "data_writer_fault");
    publish(
        &mut clients[0],
        &cid,
        "recover-data",
        "recover-message",
        &pid,
        "{\"recover\":true}",
    )
    .await;
    assert_eq!(
        clients[1].receive_control().await.unwrap().original()["payload"]["msg_id"],
        "recover-message"
    );
    let end = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        if unsettled_writes(&c) == 1 {
            break;
        }
        assert!(tokio::time::Instant::now() < end);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 24200).await;
    // Nobody is told an outcome that is not saved.
    assert_eq!(unsettled_writes(&c), 1);
    assert_eq!(outcomes.read(&f), []);
    c.execute_batch("DROP TRIGGER data_writer_fault").unwrap();
    let written = WriteDisposition::LocalWritten;
    outcomes
        .expect(&f, &[("recover-data", "recover-message", written)])
        .await;
    assert_eq!(unsettled_writes(&c), 0);
    drop(c);
    end_native_connection(
        &mut clients[1],
        &cid,
        "data-target",
        "close-data-target",
        None,
        "completed",
    )
    .await;
    wait_slots(&f, 3).await;
    assert_audio_reaches_other_participant(&mut clients, sh, &[th], 24400).await;
    drop(clients);
    f.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn production_native_text_and_binary_data_preserve_exact_encodings_and_local_write_identity()
{
    for (protocol, body, encoding, mime, bytes) in [
        (
            "text",
            "hello 🦀",
            "utf8",
            "text/plain",
            "hello 🦀".as_bytes(),
        ),
        (
            "binary",
            "AP8=",
            "base64",
            "application/octet-stream",
            &[0, 0xff][..],
        ),
    ] {
        let Running {
            f,
            mut source,
            mut target,
            cid,
            pid,
            config,
            ..
        } = setup_protocol(false, protocol).await;
        let outcomes = Outcomes::open(&f, &cid);
        send_data_state(
            &mut source,
            &cid,
            "format-operation",
            json!({"msg_id":"format-message","label":"application","to":[pid],"content_type":mime,"body":body,"body_encoding":encoding}),
            "completed",
        ).await;
        let e = target.receive_control().await.unwrap();
        assert_eq!(e.kind(), "message.send");
        assert_eq!(e.original()["payload"]["msg_id"], "format-message");
        assert_eq!(e.original()["payload"]["body"], body);
        assert_eq!(e.original()["payload"]["body_encoding"], encoding);
        assert_eq!(e.original()["payload"]["content_type"], mime);
        let written = WriteDisposition::LocalWritten;
        outcomes
            .expect(&f, &[("format-operation", "format-message", written)])
            .await;
        let saved = ("format-operation", "format-message");
        stored(&f, &config, &cid, saved.0, saved.1, bytes);
        drop(source);
        drop(target);
        f.server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn production_native_data_cancelled_queued_message_records_refusal_and_unblocks_following_data(
) {
    let Running {
        f,
        mut source,
        mut target,
        cid,
        pid,
        config,
        ..
    } = setup(false).await;
    let mut permission = Scope::collaboration(vec!["*".into()]);
    permission.operations.push("operation.cancel".into());
    let cancellation = f
        .server
        .store
        .issue(
            &f.peer.identity_id,
            permission,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut http_config = canonical_http_config(&f);
    http_config.credential = cancellation.token;
    let mut canceller = CanonicalHttpClient::open(http_config).await.unwrap();
    let c = rusqlite::Connection::open(&f.config.database).unwrap();
    let outcomes = Outcomes::open(&f, &cid);
    // Neither the outcome of the first write nor the end of the command that
    // waits behind it can be saved.
    refuse_outcomes(&c, "hold_first_writer");
    refuse_step(
        &c,
        "hold_cancelled_queue_receipt",
        "cancel-queued-data",
        "finish",
    );
    publish(
        &mut source,
        &cid,
        "first-queued-data",
        "first-queued-message",
        &pid,
        "{}",
    )
    .await;
    assert_eq!(
        target.receive_control().await.unwrap().original()["payload"]["msg_id"],
        "first-queued-message"
    );
    publish_state(
        &mut source,
        &cid,
        "cancel-queued-data",
        "cancel-queued-message",
        &pid,
        "{}",
        "preparing",
    )
    .await;
    let end = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if unsettled_writes(&c) == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < end,
            "second message did not reach its native writer queue"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    canceller
        .request(
            payload(
                "operation.cancel",
                json!({"operation_id":"cancel-queued-data"}),
            ),
            CommandScope {
                conversation_id: Some(cid.clone()),
                operation_id: Some("cancel-data-decision".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(saved_steps(&c, "cancel-queued-data", "cancel"), 1);
    assert_eq!(saved_steps(&c, "cancel-queued-data", "finish"), 0);
    c.execute_batch("DROP TRIGGER hold_cancelled_queue_receipt; DROP TRIGGER hold_first_writer;")
        .unwrap();
    wait_native_operation(&f, &config.credential, &cid, "cancel-queued-data").await;
    // The first write's outcome was held, the cancelled one never started.
    let first = (
        "first-queued-data",
        "first-queued-message",
        WriteDisposition::LocalWritten,
    );
    let cancelled = (
        "cancel-queued-data",
        "cancel-queued-message",
        WriteDisposition::NotStarted,
    );
    outcomes.expect(&f, &[first, cancelled]).await;
    publish(
        &mut source,
        &cid,
        "after-cancel-data",
        "after-cancel-message",
        &pid,
        "{}",
    )
    .await;
    assert_eq!(
        target.receive_control().await.unwrap().original()["payload"]["msg_id"],
        "after-cancel-message"
    );
    assert_eq!(saved_messages(&c), 3);
    drop(c);
    drop(source);
    drop(target);
    drop(canceller);
    f.server.shutdown().await.unwrap();
}
