//! Public replacement now owns a real Core ticket, with original media intact.
use super::*;
#[path = "replacement/activation.rs"]
mod activation;
#[path = "replacement/av.rs"]
mod av;
#[path = "replacement/beside_listener.rs"]
mod beside_listener;
#[path = "replacement/decoded_readiness.rs"]
pub(super) mod decoded_readiness;
#[cfg(feature = "test-support")]
#[path = "replacement/final_control.rs"]
mod final_control;
#[path = "replacement/rejoin.rs"]
mod rejoin;
#[path = "replacement/start_replay.rs"]
mod start_replay;
#[cfg(feature = "test-support")]
#[path = "replacement/successor_first.rs"]
mod successor_first;
async fn wait_prepared(f: &Fixture, key: &str, operation: &str) -> OperationRecord {
    operation_watch::observe(
        f,
        key,
        operation,
        operation_watch::Need::ReplacementPrepared,
        Duration::from_secs(10),
    )
    .await
}
async fn stopped(f: &Fixture, key: &str, op: &str, state: OperationState) {
    let record = operation_watch::observe(
        f,
        key,
        op,
        operation_watch::Need::State(state),
        Duration::from_secs(10),
    )
    .await;
    assert!(record.result.is_none());
    assert_eq!(
        f.server
            .service
            .canonical_runtime_snapshot()
            .unwrap()
            .replacement_preparations,
        0
    );
}

// Fixture evidence only. Correlate every setup attempt and observation with
// the original signed command, including physical work invisible to operation.get.
#[derive(Debug, PartialEq, Eq)]
struct Checkpoint {
    seq: i64,
    revision: u64,
    kind: i64,
    attempt: Option<i64>,
    terminal: bool,
    change: Value,
}

fn ledger(f: &Fixture, operation: &str, subject: i64) -> Vec<Checkpoint> {
    let db = rusqlite::Connection::open_with_flags(
        &f.config.database,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut q = db
        .prepare(
            "SELECT x.seq,x.revision,x.kind,x.attempt_seq,x.terminal,x.body,
            x.original_seq=a.seq AND
            (x.tenant_k,x.actor_k,x.conversation_k,x.session_k,x.subject_kind,x.subject_k)
            IS (a.tenant_k,a.actor_k,a.conversation_k,a.session_k,a.subject_kind,a.subject_k)
         FROM durable_journal_facts a JOIN durable_journal_facts x
         ON x.original_seq=a.seq OR
            (x.tenant_k,x.subject_kind,x.subject_k)=(a.tenant_k,a.subject_kind,a.subject_k)
         WHERE a.mutation_id=?1 AND a.subject_kind=?2 AND a.kind=2 AND a.seq=a.original_seq
         ORDER BY x.seq",
        )
        .unwrap();
    let mut rows = q.query(rusqlite::params![operation, subject]).unwrap();
    let mut facts = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        assert!(row.get::<_, bool>(6).unwrap(), "crossed journal original");
        let mut envelope: Value =
            serde_json::from_slice(&row.get::<_, Vec<u8>>(5).unwrap()).unwrap();
        assert_eq!(envelope["proof"].as_array().unwrap().len(), 32);
        facts.push(Checkpoint {
            seq: row.get(0).unwrap(),
            revision: row.get(1).unwrap(),
            kind: row.get(2).unwrap(),
            attempt: row.get(3).unwrap(),
            terminal: row.get(4).unwrap(),
            change: envelope["change"].take(),
        });
    }
    assert!(!facts.is_empty(), "missing admission for {operation}");
    assert_eq!(facts[0].kind, 2);
    assert_eq!(facts.iter().filter(|r| r.kind == 2).count(), 1);
    facts
}

/// The retained person asks for the voice of the moved person who only listens.
async fn refused_selection(client: &mut CanonicalClient, cid: &str, revision: u64) {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some("native-session".into()),
        connection_id: Some("codec-source".into()),
        operation_id: Some("select-a-listener".into()),
        expected_revision: Some(revision),
    };
    let input = json!({"subscriptions":[{"strm_id":"replacement-voice"}]});
    let request = client
        .send_value("stream.subscribe", input, scope)
        .await
        .unwrap();
    let mut failed = false;
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(8), client.receive_control())
            .await
            .unwrap()
            .unwrap();
        let payload = &frame.original()["payload"];
        match frame.kind() {
            "operation.updated" if payload["state"] == "failed" => {
                assert_eq!(payload["problem"]["code"], "forbidden");
                failed = true;
            }
            "operation.updated" => assert!(!failed, "{:?}", frame.original()),
            "ack" => {
                assert_eq!(frame.original()["in_reply_to"], request);
                assert!(failed, "{:?}", frame.original());
                return;
            }
            other => panic!("refused selection answered {other}: {:?}", frame.original()),
        }
    }
}

/// Gives a person another role in the call that goes on.
async fn change_role(
    f: &Fixture,
    client: &mut CanonicalClient,
    cid: &str,
    person: &str,
    (role, operation): (&str, &str),
) {
    let revision = session_beside(f).await.topology_revision;
    client
        .session_command(Request {
            operation_id: operation.into(),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Role {
                participant_id: person.into(),
                role: role.into(),
            },
        })
        .await
        .unwrap();
}

fn movement_steps(f: &Fixture, op: &str) -> Vec<Checkpoint> {
    ledger(f, op, 12)
}

fn confirmed_setup(steps: &[Checkpoint], phases: usize) {
    assert!((1..=3).contains(&phases));
    assert_eq!(steps.len(), 1 + 2 * phases);
    let first = &steps[1].change["Setup"];
    for (name, pair) in ["Prepare", "Allocate", "Start"]
        .into_iter()
        .zip(steps[1..].chunks_exact(2))
    {
        let setup = &pair[0].change["Setup"];
        assert_eq!(setup["step"], name);
        for field in ["endpoint", "device", "target", "generation"] {
            assert_eq!(setup[field], first[field]);
        }
        let request: [u8; 32] = serde_json::from_value(setup["request"].clone()).unwrap();
        assert_ne!(request, [0; 32]);
        if name == "Prepare" {
            assert!(setup["binding"].is_null());
        } else {
            assert!(setup["binding"].is_u64());
            assert_eq!(setup["binding"], steps[3].change["Setup"]["binding"]);
        }
        assert_eq!((pair[0].kind, pair[0].attempt), (4, Some(pair[0].seq)));
        assert_eq!((pair[1].kind, pair[1].attempt), (5, Some(pair[0].seq)));
        assert!(pair
            .iter()
            .all(|s| !s.terminal && s.revision == steps[0].revision));
        assert_eq!(pair[1].change, "Prepared");
    }
}

fn preparation(
    f: &Fixture,
    command: &TransitionCommand,
    root: &OperationRecord,
    key: &str,
    endpoint: &str,
    device: &str,
    attachment_generation: u64,
) -> (Vec<Checkpoint>, String) {
    use sha2::{Digest, Sha256};
    assert_eq!(root.command_type, "connection.replace");
    assert_eq!(root.connection_id, command.connection_id);
    assert_eq!(root.expected_revision, Some(command.expected_revision));
    assert_eq!(root.operation_id, command.operation_id);
    assert!(root.effects.is_empty());
    let steps = movement_steps(f, &command.operation_id);
    confirmed_setup(&steps, 1);
    let admit = &steps[0].change["Admit"];
    assert_eq!(admit["conversation"], command.conversation_id);
    assert_eq!(admit["session"], command.session_id);
    assert_eq!(admit["expected_revision"], command.expected_revision);
    let grant = &admit["authority"];
    assert_eq!(
        grant["source_connection_id"],
        command.connection_id.as_deref().unwrap()
    );
    let TransitionIntent::Replace {
        retained_connid,
        candidate_connid,
        ..
    } = &command.intent
    else {
        unreachable!()
    };
    assert_eq!(grant["retained_connection_id"], *retained_connid);
    assert_eq!(grant["candidate_connection_id"], json!(candidate_connid));
    let setup = &steps[1].change["Setup"];
    assert_eq!(setup["generation"], attachment_generation);
    assert_eq!(steps[0].revision, 1);
    assert_eq!(setup["endpoint"], endpoint);
    assert_eq!(setup["device"], device);
    let target = setup["target"].as_str().unwrap();
    assert!(!target.is_empty());
    let mut hash = Sha256::new();
    hash.update(b"connect:connection.replace:v1\0");
    let (tenant, principal) = f
        .server
        .store
        .credential_metadata(key)
        .unwrap()
        .durable_keys
        .unwrap();
    hash.update(tenant.to_be_bytes());
    hash.update(principal.to_be_bytes());
    hash.update(command.operation_id.as_bytes());
    let runtime = format!("replace-target-{}", hex::encode(hash.finalize()));
    assert_eq!(
        target,
        candidate_connid.as_deref().unwrap_or(runtime.as_str())
    );
    let descriptor = json!([
        "connect/native-setup/v2",
        "Prepare",
        root.record_id,
        steps[0].revision,
        command.operation_id,
        runtime,
        target,
        attachment_generation,
        endpoint,
        device,
        null
    ]);
    let expected = Sha256::digest(serde_json::to_vec(&descriptor).unwrap()).to_vec();
    assert_eq!(setup["request"], json!(expected));
    (steps, runtime)
}

fn current_connections(
    f: &Fixture,
    key: &str,
    cid: &str,
    owner: &str,
) -> (String, Vec<connect_protocol::events::ConnectionState>) {
    try_current_connections(f, key, cid, owner).unwrap()
}

/// The same read after a change that is still being published. Such a read is
/// refused as busy on purpose and has to be asked again.
async fn settled_connections(
    f: &Fixture,
    key: &str,
    cid: &str,
    owner: &str,
) -> (String, Vec<connect_protocol::events::ConnectionState>) {
    let until = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        match try_current_connections(f, key, cid, owner) {
            Err(e) if e.code == "authority-busy" && tokio::time::Instant::now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            read => return read.unwrap(),
        }
    }
}

fn try_current_connections(
    f: &Fixture,
    key: &str,
    cid: &str,
    owner: &str,
) -> connect_protocol::Result<(String, Vec<connect_protocol::events::ConnectionState>)> {
    use connect_protocol::events::SnapshotItem;
    let page = f
        .server
        .store
        .conversation_snapshot(key, cid, Default::default())?;
    assert!(!page.has_more);
    let mut role = None;
    let mut current = Vec::new();
    for item in page.items {
        match item {
            SnapshotItem::SessionParticipant(m)
                if m.session_id == "native-session" && m.participant_id == owner =>
            {
                assert!(role.replace(m.role).is_none());
            }
            SnapshotItem::Connection(c)
                if c.session_id == "native-session" && c.state == "ready" =>
            {
                current.push(c)
            }
            _ => {}
        }
    }
    Ok((role.expect("original Session member"), current))
}

fn completed_movement(
    f: &Fixture,
    credential: &str,
    prepared: &OperationRecord,
    done: &OperationRecord,
) {
    assert_eq!(done.record_id, prepared.record_id);
    assert_eq!(done.state, OperationState::Completed);
    // One attempt outside the server: the switch, shown with its answer.
    let [switch] = done.effects.as_slice() else {
        panic!("one switch: {:?}", done.effects)
    };
    assert_eq!(switch.provider, "native-replacement-commit");
    assert_eq!(
        switch.state,
        connect_protocol::transitions::EffectState::Confirmed
    );
    assert_eq!(switch.attempt, 1);
    let steps = movement_steps(f, &done.operation_id);
    assert_eq!(steps.len(), 9);
    confirmed_setup(&steps[..7], 3);
    let issue = &steps[7];
    assert_eq!(
        (issue.kind, issue.attempt, issue.terminal),
        (4, Some(issue.seq), false)
    );
    assert!(issue.change["Issue"]["effect"]
        .as_i64()
        .is_some_and(|n| n > 0));
    let finish = &steps[8];
    assert_eq!(
        (finish.kind, finish.attempt, finish.terminal),
        (5, Some(issue.seq), true)
    );
    let result = &finish.change["Finish"];
    assert_eq!(result["state"], "Succeeded");
    let bytes: Vec<u8> = serde_json::from_value(result["payload"].clone()).unwrap();
    let mut receipt: Value = serde_json::from_slice(&bytes).unwrap();
    // The owner seals physical identities and receiver revisions in the
    // journal only. Validate them against the original grant before comparing
    // the exact remaining fields with the signed operation result.
    let grant = &steps[0].change["Admit"]["authority"];
    let fields = receipt.as_object_mut().unwrap();
    let capture = fields.remove("private_successor");
    let revisions = fields.remove("private_receiver_revisions");
    let retained = fields.remove("retained_receiver_revision");
    if let Some(parent) = grant["private_consultation"].as_str() {
        assert!(retained.is_none());
        let capture = capture.expect("sealed private successor");
        assert_eq!(capture["consultation_record_id"], parent);
        assert_eq!(
            capture["predecessor"]["connection_id"],
            grant["source_connection_id"]
        );
        assert_eq!(capture["target"]["connection_id"], receipt["connection_id"]);
        assert_eq!(capture["target"]["generation"], receipt["generation"]);
        let revisions = revisions.expect("sealed receiver revisions");
        let receivers = revisions.as_object().unwrap();
        assert!(!receivers.is_empty());
        for pair in receivers.values() {
            let pair = pair.as_array().unwrap();
            assert_eq!(pair.len(), 2);
            let before = pair[0].as_u64().unwrap();
            let after = pair[1].as_u64().unwrap();
            assert!(before > 0 && (after == before || before.checked_add(1) == Some(after)));
        }
    } else {
        assert!(capture.is_none() && revisions.is_none());
        let retained = retained.expect("sealed public receiver revision");
        assert_eq!(retained["connection_id"], grant["retained_connection_id"]);
        assert_eq!(
            retained["connection_id"],
            receipt["retained_connection_ids"][0]
        );
        assert!(retained["runtime_connection_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty()));
        assert!(retained["generation"]
            .as_u64()
            .is_some_and(|generation| generation > 0));
        let before = retained["before"].as_u64().unwrap();
        let after = retained["after"].as_u64().unwrap();
        assert!(before > 0 && (before == after || before.checked_add(1) == Some(after)));
        if receipt["activation_state"] == "ready" {
            // The generation-three controller has already revoked the first
            // device. Observe the same receiver through the current caller.
            let (_, ready) = current_connections(
                f,
                credential,
                prepared.conversation_id.as_deref().unwrap(),
                grant["actor_participant_id"].as_str().unwrap(),
            );
            let id = retained["connection_id"].as_str().unwrap();
            assert_eq!(
                ready
                    .iter()
                    .find(|c| c.connection_id == id)
                    .and_then(|c| c.stream_revision),
                Some(after),
                "the confirmed receiver must expose its own physical revision"
            );
        }
    }
    let public = done.result.as_ref().unwrap();
    assert!(public.get("private_successor").is_none());
    assert!(public.get("private_receiver_revisions").is_none());
    assert!(public.get("retained_receiver_revision").is_none());
    assert_eq!(public, &receipt);
    let proof = &receipt["native_activation"];
    assert_eq!(proof["operation_record_id"], done.record_id);
    assert_eq!(proof["operation_id"], done.operation_id);
    // Activation binds the physical successor. Its generation advances
    // from the replaced device's generation, checked at each call site.
    assert_eq!(proof["source_connection_id"], grant["source_connection_id"]);
    assert_eq!(proof["source_connection_id"], receipt["replaces"]);
    assert_eq!(proof["target_generation"], receipt["generation"]);
    assert_eq!(
        proof["stream_revision"],
        receipt["physical_readiness"]["stream_revision"]
    );
    assert_eq!(proof["target_connection_id"], receipt["connection_id"]);
    assert_eq!(receipt["endpoint_id"], steps[1].change["Setup"]["endpoint"]);
    assert_eq!(receipt["device_id"], steps[1].change["Setup"]["device"]);
    let projected: Value =
        serde_json::from_str(result["projection"]["data_json"].as_str().unwrap()).unwrap();
    assert_eq!(projected["record_id"], done.record_id);
    assert_eq!(projected["operation_id"], done.operation_id);
    assert_eq!(projected["state"], "completed");
    for key in [
        "private_successor",
        "private_receiver_revisions",
        "retained_receiver_revision",
    ] {
        assert!(projected.get(key).is_none());
        assert!(projected["result"].get(key).is_none());
    }
}

// Independent check of the durable FailureCode and the public problem.
// Only a more specific problem than the stored code requires a payload.
fn stopped_finish(finish: &Value, terminal: &OperationRecord) {
    assert!(terminal.result.is_none());
    if terminal.state == OperationState::Cancelled {
        assert_eq!(finish["state"], "Cancelled");
        assert!(terminal.problem.is_none());
        assert!(finish["code"].is_null() && finish["payload"].is_null());
        return;
    }
    assert_eq!(terminal.state, OperationState::Failed);
    assert_eq!(finish["state"], "Failed");
    let problem = terminal.problem.as_ref().unwrap()["code"].as_str().unwrap();
    let (stored, detail) = match problem {
        "expired" => ("Expired", false),
        "refused" => ("Refused", false),
        "forbidden" => ("Forbidden", false),
        "conflict" => ("Conflict", false),
        "invalid" => ("Invalid", false),
        "unavailable" => ("Unavailable", false),
        "provider-failed" => ("ProviderFailed", false),
        "timeout" => ("Timeout", false),
        "credential-revoked" => ("Forbidden", true),
        "uncertain" => ("Unavailable", true),
        "target-lost" => ("Refused", true),
        "not-published" => ("ProviderFailed", true),
        other => panic!("unexpected terminal replacement failure {other}"),
    };
    assert_eq!(finish["code"], stored);
    if detail {
        let bytes: Vec<u8> = serde_json::from_value(finish["payload"].clone()).unwrap();
        let decoded: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(decoded, json!({"problem": problem}));
    } else {
        assert!(finish["payload"].is_null());
    }
}

async fn wait_for_start(
    f: &Fixture,
    command: &TransitionCommand,
    allocated: &[Checkpoint],
    until: tokio::time::Instant,
) -> Vec<Checkpoint> {
    operation_watch::checkpoint(f, &command.operation_id, until, || {
        let steps = movement_steps(f, &command.operation_id);
        assert!(steps.starts_with(allocated));
        assert!(steps.len() <= 7);
        if steps.len() < 7 {
            return None;
        }
        confirmed_setup(&steps, 3);
        Some(steps)
    })
    .await
}

#[tokio::test]
async fn production_replacement_prepares_actual_core_once_preserves_audio_and_cancels_without_allocating(
) {
    exercise_replacement(false).await;
}
#[tokio::test]
async fn production_replacement_allocates_exact_core_reservation_from_signed_target_without_media_or_duplicate_io(
) {
    exercise_replacement(true).await;
}
#[tokio::test]
async fn production_replacement_negotiates_generation_two_resources_with_signed_target_confirmation_and_initial_mute(
) {
    exercise_replacement_stage(true, true).await;
}
async fn exercise_replacement(allocate: bool) {
    exercise_replacement_stage(allocate, false).await;
}
#[tokio::test]
async fn production_replacement_bad_signed_parameters_retire_uncertain_native_start_without_retry()
{
    exercise_replacement_phase(true, true, true).await;
}
async fn exercise_replacement_stage(allocate: bool, start_media: bool) {
    exercise_replacement_phase(allocate, start_media, false).await;
}
#[tokio::test]
async fn production_replacement_actual_movement_keeps_generation_two_audio_after_old_authority_retires(
) {
    exercise_replacement_mode(true, true, false, true, false).await;
}
tokio::task_local! {
    /// The moved device renews its sign-in, and the earlier one is revoked.
    static THEN_RENEWS: Renewed;
}
#[derive(Clone, Copy, PartialEq)]
enum Renewed {
    /// Then the person who stayed does the same.
    AndGoesOn,
    /// Then the renewed sign-in is taken away as well.
    AndIsRevoked,
    /// The same, and each sees the other's camera throughout.
    WithCameras,
    /// No renewal: with both cameras on, each may only listen for a while.
    OnlyListens,
    /// The same, while the other person goes on speaking.
    WhileTheOtherSpeaks,
}

#[tokio::test]
async fn production_replacement_sound_goes_on_when_the_moved_device_renews_its_sign_in() {
    moves_and_renews(Renewed::AndGoesOn).await;
}
#[tokio::test]
async fn production_replacement_moved_device_is_unheard_once_its_renewed_sign_in_is_revoked() {
    moves_and_renews(Renewed::AndIsRevoked).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_replacement_sound_has_no_long_gap_while_a_sign_in_is_renewed() {
    moves_and_renews(Renewed::WhileTheOtherSpeaks).await;
}
async fn moves_and_renews(then: Renewed) {
    let case = Some((false, false, false));
    let moves =
        exercise_replacement_with_control(true, true, false, true, false, None, false, case, false);
    THEN_RENEWS.scope(then, moves).await;
}

/// The same person and device go on with a new credential, and the old one ends.
async fn renews_the_sign_in(
    f: &Fixture,
    client: &mut CanonicalClient,
    config: &mut CanonicalClientConfig,
) -> Result<(), String> {
    renews_with_a_busy_store(f, client, config, Duration::ZERO).await
}
/// Somebody else holds the database for the first part of the renewal.
async fn renews_with_a_busy_store(
    f: &Fixture,
    client: &mut CanonicalClient,
    config: &mut CanonicalClientConfig,
    held: Duration,
) -> Result<(), String> {
    let store = &f.server.store;
    let old = store.authenticate(&config.credential).unwrap();
    let until = chrono::Utc::now().timestamp() + 600;
    let next = store
        .issue(&old.identity_id, old.scope.clone(), until)
        .unwrap();
    crate::canonical_native_connections::dtmf::bind_fixture_successor(
        f,
        config,
        &next.id,
        &format!("renews-the-sign-in-{}", next.id),
    );
    if !held.is_zero() {
        let writer = rusqlite::Connection::open(&f.config.database).unwrap();
        writer.busy_timeout(Duration::from_secs(5)).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        std::thread::spawn(move || {
            std::thread::sleep(held);
            writer.execute_batch("ROLLBACK").unwrap();
        });
    }
    if let Err(error) = client.refresh_credential(next.token.clone()).await {
        return Err(format!("{error:?}"));
    }
    let admin = store.authenticate(&f.admin).unwrap();
    store.revoke(&admin, &old.credential_id).unwrap();
    config.credential = next.token;
    Ok(())
}
/// The longest silence that one person hears while they renew their sign-in
/// and the other one speaks, from a second before it to a second after it.
async fn gap_while_renewing(
    f: &Fixture,
    renews: &mut Peer,
    config: &mut CanonicalClientConfig,
    speaks: &mut Peer,
    ssrc: u32,
    reader: &mut connect_client::canonical::NativeDatagrams,
    held: Duration,
) -> Duration {
    use rvoip_uctp::substrate::{pack_rtp_datagram, RtpDatagram, RtpMediaPayload};
    let heard = std::sync::Mutex::new(Vec::new());
    let second = Duration::from_secs(1);
    let listens = async {
        loop {
            match reader.receive().await {
                Ok(_) => heard.lock().unwrap().push(tokio::time::Instant::now()),
                Err(connect_client::ClientError::Timeout) => {}
                Err(_) => return,
            }
        }
    };
    let speaking = async {
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        loop {
            tick.tick().await;
            speaks.sequence += 1;
            let packet = pack_rtp_datagram(&RtpDatagram {
                flags: 0,
                stream_local_id: speaks.handle,
                seq: speaks.sequence,
                rtp: RtpMediaPayload {
                    payload: vec![0x80; 160].into(),
                    payload_type: 0,
                    sequence_number: speaks.sequence as u16,
                    timestamp: (speaks.clock.elapsed().as_micros() * 8 / 1000) as u32,
                    ssrc,
                },
            })
            .unwrap();
            speaks.client.send_native_media_datagram(&packet).unwrap();
        }
    };
    let story = async {
        tokio::time::sleep(second).await;
        let from = tokio::time::Instant::now();
        renews_with_a_busy_store(f, &mut renews.client, config, held)
            .await
            .expect("the sign-in is renewed");
        tokio::time::sleep(second).await;
        from - second / 2
    };
    let from = tokio::select! {
        from = story => from,
        () = listens => panic!("the person who renews hears nothing more"),
        () = speaking => unreachable!(),
    };
    let heard = heard.into_inner().unwrap();
    let times: Vec<_> = heard.into_iter().filter(|at| *at > from).collect();
    let end = tokio::time::Instant::now();
    let edges = [from].into_iter().chain(times).chain([end]);
    let edges: Vec<_> = edges.collect();
    edges.windows(2).map(|w| w[1] - w[0]).max().unwrap()
}
/// One person goes on speaking for a second, if their line still takes it.
async fn unheard(peers: &mut [Peer], speaks: usize, hears: usize) {
    use rvoip_uctp::substrate::{
        pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload,
    };
    let old = Duration::from_millis(200);
    while tokio::time::timeout(old, peers[hears].client.receive_native_media_datagram())
        .await
        .is_ok_and(|packet| packet.is_ok())
    {}
    for _ in 0..50 {
        let peer = &mut peers[speaks];
        peer.sequence += 1;
        let packet = pack_rtp_datagram(&RtpDatagram {
            flags: 0,
            stream_local_id: peer.handle,
            seq: peer.sequence,
            rtp: RtpMediaPayload {
                payload: vec![0x80; 160].into(),
                payload_type: 0,
                sequence_number: peer.sequence as u16,
                timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
                ssrc: audio_probe_ssrc(speaks),
            },
        })
        .unwrap();
        let _ = peer.client.send_native_media_datagram(&packet);
        let wait = Duration::from_millis(20);
        let heard = peers[hears].client.receive_native_media_datagram();
        if let Ok(Ok(packet)) = tokio::time::timeout(wait, heard).await {
            let packet = unpack_rtp_datagram(&packet).unwrap();
            assert!(
                packet.rtp.payload.iter().all(|b| matches!(*b, 0xff | 0x7f)),
                "a revoked person is heard"
            );
        }
    }
}
async fn exercise_replacement_phase(allocate: bool, start_media: bool, reject_answer: bool) {
    exercise_replacement_mode(allocate, start_media, reject_answer, false, false).await;
}
async fn exercise_replacement_mode(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
) {
    exercise_replacement_with_sdk(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        None,
    )
    .await
}
pub(super) async fn exercise_replacement_with_sdk(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
) {
    exercise_replacement_with_control(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        false,
        None,
        false,
    )
    .await
}
pub(super) async fn exercise_node_replacement_case(
    algorithm: &'static str,
    movement: bool,
    deferred_projection: bool,
    case: (bool, bool, bool),
) {
    assert!(super::super::sdk_controls::NodeMovementProbe::enabled());
    exercise_replacement_with_control(
        movement,
        movement,
        false,
        movement,
        deferred_projection,
        Some(algorithm),
        false,
        Some(case),
        false,
    )
    .await;
}
pub(super) async fn exercise_node_candidate_replacement_case(algorithm: &'static str) {
    assert!(super::super::sdk_controls::NodeMovementProbe::enabled());
    exercise_replacement_with_control(
        true,
        true,
        false,
        true,
        false,
        Some(algorithm),
        false,
        Some((false, false, false)),
        true,
    )
    .await;
}
async fn exercise_replacement_with_control(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
) {
    exercise_replacement_with_av_control(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        false,
        ActivationAudit::None,
    )
    .await;
}
#[derive(Clone, Copy)]
enum ActivationAudit {
    None,
    #[cfg(feature = "test-support")]
    FinalControl(final_control::Case),
    #[cfg(feature = "test-support")]
    SuccessorOriginal,
    #[cfg(feature = "test-support")]
    SuccessorNegative(successor_first::negatives::Case),
    #[cfg(feature = "test-support")]
    RouteEnrollment(activation::route_enrollment::Boundary),
    #[cfg(feature = "test-support")]
    Continuation(activation::continuation::Case),
    RevokeBeforeReady,
    #[cfg(feature = "test-support")]
    PreparationCadence(decoded_readiness::cadence::Case),
    #[cfg(feature = "test-support")]
    RefuseBeforeCore,
    #[cfg(feature = "test-support")]
    RetireAtPublication,
    #[cfg(feature = "test-support")]
    RetireBeforeAppend,
    #[cfg(feature = "test-support")]
    RetireDuringPublication,
    #[cfg(feature = "test-support")]
    RefuseDataObserver,
    #[cfg(feature = "test-support")]
    /// What the new device tries before it opens its data stream.
    DataAfterMove(activation::data_observer::Early),
    #[cfg(feature = "test-support")]
    LifecycleRegistryBusy,
    #[cfg(feature = "test-support")]
    RetainedWriter,
    #[cfg(feature = "test-support")]
    CameraWaitsRevoked,
    #[cfg(feature = "test-support")]
    CameraOfListener,
    #[cfg(feature = "test-support")]
    CameraReturns,
    #[cfg(feature = "test-support")]
    CameraRenews,
    /// Then the other person moves too, with the voice alone. The named one of
    /// the two may only listen meanwhile.
    #[cfg(feature = "test-support")]
    BothMove(Option<usize>),
}
impl ActivationAudit {
    fn data_observer(self) -> bool {
        #[cfg(feature = "test-support")]
        {
            matches!(self, Self::RefuseDataObserver | Self::DataAfterMove(_))
        }
        #[cfg(not(feature = "test-support"))]
        {
            false
        }
    }
}
async fn exercise_replacement_with_av_control(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
) {
    exercise_replacement_with_av_transfer(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        av,
        activation_audit,
        false,
    )
    .await;
}
// The body below is one large state machine: about 120 KiB in a debug build,
// with a poll frame of about 770 KiB. Held by value, each async caller above it
// copied that state onto its own poll frame again, which overflowed the
// default 2 MiB test thread (no recursion is involved). One heap allocation
// here keeps every caller's share to a pointer.
async fn exercise_replacement_with_av_transfer(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
    transfer_video: bool,
) {
    Box::pin(replacement_with_av_transfer_body(
        allocate,
        start_media,
        reject_answer,
        movement,
        deferred_projection,
        sdk_algorithm,
        mcp,
        selected_case,
        candidate_target,
        av,
        activation_audit,
        transfer_video,
    ))
    .await;
}
async fn replacement_with_av_transfer_body(
    allocate: bool,
    start_media: bool,
    reject_answer: bool,
    movement: bool,
    deferred_projection: bool,
    sdk_algorithm: Option<&'static str>,
    mcp: bool,
    selected_case: Option<(bool, bool, bool)>,
    candidate_target: bool,
    av: bool,
    activation_audit: ActivationAudit,
    transfer_video: bool,
) {
    let activation_barrier_audit = matches!(activation_audit, ActivationAudit::RevokeBeforeReady);
    if candidate_target {
        assert!(
            allocate
                && start_media
                && movement
                && !deferred_projection
                && selected_case == Some((false, false, false))
        );
    }
    let cases = if deferred_projection {
        vec![(false, false, false)]
    } else if movement {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ]
    } else if reject_answer {
        vec![(false, false, false)]
    } else if allocate {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
            (false, false, true),
        ]
    } else {
        vec![
            (false, false, false),
            (true, false, false),
            (false, true, false),
        ]
    };
    if let Some(case) = selected_case {
        assert!(cases.contains(&case));
    }
    for (observer, revoke_endpoint, revoke_target_key) in cases
        .into_iter()
        .filter(|case| selected_case.is_none_or(|selected| *case == selected))
    {
        #[cfg(feature = "test-support")]
        let mut continuation_owners = Vec::new();
        #[cfg(feature = "test-support")]
        let data_running = if activation_audit.data_observer() {
            Some(activation::data_observer::setup().await)
        } else {
            None
        };
        #[cfg(not(feature = "test-support"))]
        let data_running: Option<codecs::Running> = None;
        #[cfg(feature = "test-support")]
        let cadence_running = if matches!(
            activation_audit,
            ActivationAudit::PreparationCadence(
                decoded_readiness::cadence::Case::OpusEmission
                    | decoded_readiness::cadence::Case::OpusContiguous
            )
        ) {
            Some(codecs::setup_with_opus_session_for_preparation().await)
        } else {
            None
        };
        #[cfg(not(feature = "test-support"))]
        let cadence_running: Option<codecs::Running> = None;
        let then_renews = THEN_RENEWS.try_with(|then| *then).ok();
        let mut stayed = None;
        let (running, source_video_handle) = if matches!(
            then_renews,
            Some(Renewed::WithCameras | Renewed::OnlyListens)
        ) {
            let (running, camera, config) = av::setup_with_source().await;
            stayed = Some(config);
            (running, Some(camera))
        } else if then_renews.is_some() {
            let f = Fixture::with_native_end_scope("EdDSA", 16).await;
            let (running, (), config) = codecs::setup_handoff_with_source(f).await;
            stayed = Some(config);
            (running, None)
        } else if let Some(running) = data_running {
            (running, None)
        } else if let Some(running) = cadence_running {
            (running, None)
        } else if av {
            let (running, handle) = av::setup().await;
            (running, Some(handle))
        } else {
            (
                if let Some(algorithm) = sdk_algorithm {
                    codecs::setup_started(
                        if mcp {
                            Fixture::with_native_mcp(algorithm, 16).await
                        } else {
                            super::super::sdk_controls::movement_contacts(
                                Fixture::with_native_end_scope(algorithm, 16).await,
                            )
                            .await
                        },
                        (),
                        "codec-target-offer",
                        "codec-source-offer",
                    )
                    .await
                    .0
                } else {
                    codecs::setup().await
                },
                None,
            )
        };
        let codecs::Running {
            mut f,
            mut clients,
            cid,
            sh,
            th,
        } = running;
        let retained_video = if transfer_video {
            assert!(av && movement && !candidate_target && !observer);
            Some(
                av::transfer::select_original(&f, &mut clients, &cid, source_video_handle.unwrap())
                    .await,
            )
        } else {
            None
        };
        let room = clients[1]
            .list_conversations(Default::default())
            .await
            .unwrap()
            .conversations
            .into_iter()
            .find(|r| r.id == cid)
            .unwrap();
        let owner = room
            .participants
            .iter()
            .find(|p| p.identity_id == f.client.identity_id)
            .unwrap()
            .participant_id
            .clone();
        let remote = room
            .participants
            .iter()
            .find(|p| p.identity_id == f.peer.identity_id)
            .unwrap()
            .participant_id
            .clone();
        let mut target_scope = Scope::collaboration(vec!["*".into()]);
        // A device that takes over a call must itself be allowed to listen.
        target_scope.operations.push("stream.subscribe".into());
        #[cfg(feature = "test-support")]
        let target_expiry = if matches!(
            activation_audit,
            ActivationAudit::Continuation(activation::continuation::Case::Expire)
        ) {
            // The actual original grant must expire while the unchanged
            // thirty-second preparation reservation still holds projection.
            chrono::Utc::now().timestamp() + 30
        } else {
            chrono::Utc::now().timestamp() + 600
        };
        #[cfg(not(feature = "test-support"))]
        let target_expiry = chrono::Utc::now().timestamp() + 600;
        let mut target = crate::canonical_native_connections::identities::party_with_scope_until(
            &f,
            &f.client.identity_id,
            281,
            if activation_audit.data_observer() {
                vec!["audio".into(), "data".into()]
            } else if av {
                vec!["audio".into(), "video".into()]
            } else {
                vec!["audio".into()]
            },
            target_scope,
            target_expiry,
        );
        let endpoint = endpoint_of(&f, &target.device_id);
        let primary = clients.pop().unwrap();
        let other = clients.pop().unwrap();
        let make = |client, identity, participant, id: &str, handle| Peer {
            client,
            config: None,
            identity,
            participant,
            id: id.into(),
            handle,
            clock: tokio::time::Instant::now(),
            sequence: 1,
            live: true,
        };
        let mut peers = vec![
            make(
                other,
                f.peer.identity_id.clone(),
                remote.clone(),
                "codec-source",
                sh,
            ),
            make(
                primary,
                f.client.identity_id.clone(),
                owner.clone(),
                "codec-target",
                th,
            ),
        ];
        if let Some((_, old_receiver)) = retained_video {
            // The positive VP8 prerequisite sends a finite 29-frame burst but
            // returns after assembling its first frame. Drain only its known
            // old video handle before the shared strict audio-only probe.
            av::drain_exercised_video(&mut peers[1], old_receiver).await;
        }
        // Confirm the original duplex Session before demoting a speaker.
        // After the role change the observer must still receive, but cannot
        // supply the second flow required to establish active engagement.
        if observer {
            probe(&mut peers, 0, &[1], "replace-before-demotion-remote").await;
            probe(&mut peers, 1, &[0], "replace-before-demotion-source").await;
        } else {
            probe(&mut peers, 0, &[1], "replace-before-prepare-remote").await;
            probe(&mut peers, 1, &[0], "replace-before-prepare-source").await;
        }
        let active_revision =
            session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active")
                .await;
        if observer {
            peers[1]
                .client
                .session_command(Request {
                    operation_id: "replacement-source-observer".into(),
                    conversation_id: cid.clone(),
                    session_id: "native-session".into(),
                    by_participant: None,
                    expected_revision: Some(active_revision),
                    action: Action::Role {
                        participant_id: owner.clone(),
                        role: "observer".into(),
                    },
                })
                .await
                .unwrap();
            probe(&mut peers, 0, &[1], "replace-before-prepare-remote").await;
            probe(&mut peers, 1, &[], "replace-before-prepare-source").await;
        }
        // Provision the controller before the unanswered native invocation holds
        // its current identity/conversation readers.
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope
            .operations
            .extend(["connection.replace".into(), "operation.cancel".into()]);
        let mut key = f
            .server
            .store
            .issue(
                &f.client.identity_id,
                scope.clone(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let mut cfg = canonical_http_config(&f);
        cfg.credential = key.token.clone();
        let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
        let sdk_config = (sdk_algorithm.is_some() && !mcp)
            .then(|| super::super::sdk_controls::controller_config(&f, &key.token, 921));
        // Only the real signed target's pending offer supplies candidate metadata.
        // Keep its parameter callback unanswered: it proves neither media nor an
        // owned replacement ticket. The new operation must acquire both itself.
        let candidate_id = "node-explicit-preparing-candidate";
        let mut original_candidate = None;
        let mut preparing_target = if candidate_target {
            let mut client = CanonicalClient::open(target.clone()).await.unwrap();
            let request_id = client.send_value("connection.offer",json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"candidate-provisional-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}]}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:Some(candidate_id.into()),operation_id:Some("node-candidate-initial-offer".into()),expected_revision:Some(0)}).await.unwrap();
            let answer = client.receive_control().await.unwrap();
            assert_eq!(answer.kind(), "connection.answer");
            assert_eq!(answer.original()["in_reply_to"], request_id);
            let parameters = client.receive_control().await.unwrap();
            assert_eq!(parameters.kind(), "connection.offer");
            assert_eq!(
                parameters.scope(connect_client::canonical::Scope::Connection),
                Some(candidate_id)
            );
            let pending = ledger(&f, "node-candidate-initial-offer", 13);
            assert_eq!(pending.len(), 2);
            let accept = &pending[0].change["Device"]["Accept"];
            let seed = &accept["seed"];
            assert_eq!(seed["connection"], candidate_id);
            assert_eq!(seed["participant"], owner);
            assert_eq!(seed["session"], "native-session");
            assert_eq!(seed["conversation"], cid);
            assert_eq!(pending[1].kind, 4);
            assert_eq!(pending[1].attempt, Some(pending[1].seq));
            assert!(pending[1].change["Issue"]["effect"].is_i64());
            original_candidate = Some((pending, request_id));
            Some(client)
        } else {
            None
        };
        let baseline = f.server.service.canonical_runtime_snapshot().unwrap();
        let command = TransitionCommand {
            operation_id: "actual-managed-replacement".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            connection_id: Some("codec-target".into()),
            expected_revision: revision(&f),
            intent: TransitionIntent::Replace {
                endpoint_id: (!candidate_target).then(|| endpoint.clone()),
                candidate_connid: candidate_target.then(|| candidate_id.to_owned()),
                retained_connid: "codec-source".into(),
                video: transfer_video.then(av::transfer::intent),
            },
            payload_extensions: Default::default(),
        };
        #[cfg(feature = "test-support")]
        let final_control_probe = if matches!(
            activation_audit,
            ActivationAudit::FinalControl(_)
                | ActivationAudit::SuccessorOriginal
                | ActivationAudit::SuccessorNegative(_)
        ) {
            Some(f.server.service.arm_canonical_preparation_custody_probe_for_test(
                &command.operation_id,if matches!(activation_audit,ActivationAudit::FinalControl(final_control::Case::PostPanic)) {connect_service::canonical_media_projection_fixture::PreparationCustodyPhase::ManagedPostPanic}else{connect_service::canonical_media_projection_fixture::PreparationCustodyPhase::ManagedFinalPrepared}).unwrap())
        } else {
            None
        };
        // The stop observer is restricted to cases that never request a cut.
        // It correlates the Session's exact prepare and discard effects with
        // the committed finish, including a cancellation that has no Issue.
        let stop_probe = (!movement).then(|| {
            f.server
                .service
                .watch_native_stop_for_test(&command.operation_id, &cid)
        });
        let mcp_probe = if mcp {
            Some(crate::canonical_mcp::TransitionProbe::submit(&f, &command, &key.token).await)
        } else {
            None
        };
        let sdk_probe = if let Some(config) = sdk_config {
            Some(super::sdk_movements::replacement(&f, &command, config).await)
        } else {
            None
        };
        let public_root = if sdk_probe.is_some() || mcp_probe.is_some() {
            controller
                .operation_get(
                    &command.operation_id,
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some(command.session_id.clone()),
                        connection_id: command.connection_id.clone(),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
        } else {
            controller.transition(command.clone()).await.unwrap()
        };
        let prepared = wait_prepared(&f, &key.id, &command.operation_id).await;
        let original_cutoff = decoded_readiness::original_cutoff(&prepared);
        assert_eq!(prepared.state, OperationState::Preparing);
        assert!(prepared.result.is_none());
        assert_eq!(
            public_root.record_id.as_ref().unwrap().as_str(),
            prepared.record_id
        );
        // Setup records the Session-wide attachment generation. The two
        // active connections and any ordinary provisional offer attach
        // before admission creates the private replacement attachment.
        // Demoting the source fences its sender with a fresh generation.
        let attachment_generation = 3 + u64::from(candidate_target) + u64::from(observer);
        let (reservation, candidate_runtime_id) = preparation(
            &f,
            &command,
            &prepared,
            &key.id,
            &endpoint,
            &target.device_id,
            attachment_generation,
        );
        let public_candidate = if candidate_target {
            candidate_id.to_owned()
        } else {
            format!("replacement_{}", prepared.record_id)
        };
        let candidate = public_candidate.as_str();
        if let Some(probe) = &stop_probe {
            assert_eq!(probe.effects(), ["prepare"]);
            let _ = probe.pending(&prepared.record_id, false).await;
        }
        let (source_role, connections) = current_connections(&f, &key.id, &cid, &owner);
        assert_eq!(source_role == "observer", observer);
        assert_eq!(connections.len(), 2);
        assert!(connections.iter().all(|c| c.generation == 1));
        assert!(connections.iter().all(|c| c.connection_id != candidate));
        // Exactly this reservation still holds the original source and
        // retained peer. Reading it must release all grants before replay.
        drop(f.server.service.replacement_sibling_for_test(
            &prepared.record_id,
            "codec-target",
            "codec-source",
        ));
        if let Some(probe) = &mcp_probe {
            probe.replay().await;
        } else {
            controller.transition(command.clone()).await.unwrap();
        }
        assert_eq!(status(&f, &key.id, &command.operation_id).await, prepared);
        assert_eq!(movement_steps(&f, &command.operation_id), reservation);
        let current = f.server.service.canonical_runtime_snapshot().unwrap();
        let before = sdk_probe.as_ref().map(|p| p.baseline).unwrap_or((
            baseline.connections,
            baseline.physical_peers,
            baseline.live_sessions,
        ));
        assert_eq!(
            current.connections,
            before.0 - usize::from(candidate_target)
        );
        assert_eq!(current.physical_peers, before.1);
        assert_eq!(current.live_sessions, before.2);
        if let Some((pending, original_request)) = &original_candidate {
            assert_eq!(candidate, candidate_id);
            assert_ne!(candidate_runtime_id, candidate);
            let complete = ledger(&f, "node-candidate-initial-offer", 13);
            assert!(complete.starts_with(pending));
            assert_eq!(complete.len(), 4, "{complete:#?}");
            assert_eq!(complete[2].kind, 5);
            assert_eq!(complete[2].attempt, Some(pending[1].seq));
            let result = &complete[2].change["Device"]["Result"];
            assert_eq!(result["state"], "Cancelled");
            assert!(result["payload"].is_null());
            // The members had been told of the device, so its end is told too.
            assert!(complete[3].terminal);
            let public = &complete[3].change["Device"]["Public"];
            let told = public["events"].as_array().unwrap();
            assert_eq!(told.len(), 2);
            for notice in told {
                assert_eq!(notice[1]["kind"], "connection_retired");
            }
            let event = |value: &Value| {
                serde_json::from_str::<Value>(value["event"]["data_json"].as_str().unwrap())
                    .unwrap()
            };
            let original = event(&pending[0].change["Device"]["Accept"]);
            assert_eq!(original["operation_id"], "node-candidate-initial-offer");
            assert_eq!(event(result)["record_id"], original["record_id"]);
            // Retirement ends the still-unanswered original exchange. Consume
            // and verify its own terminal reply before expecting the fresh
            // replacement exchange on this same authenticated physical peer.
            let ended = tokio::time::timeout(
                Duration::from_secs(4),
                preparing_target.as_mut().unwrap().receive_control(),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(ended.kind(), "error");
            for (field, expected) in [
                ("in_reply_to", original_request.as_str()),
                ("operation_id", "node-candidate-initial-offer"),
                ("cid", cid.as_str()),
                ("sid", "native-session"),
                ("connid", candidate_id),
            ] {
                assert_eq!(ended.original()[field], expected);
            }
            // The retired provisional offer ("offer-replaced") is superseded.
            assert_eq!(ended.original()["payload"]["code"], 409);
            assert_eq!(ended.original()["payload"]["reason"], "revision_conflict");
        }
        // Keep the real control writer for the original contention interval.
        // Its acquisition waits on the refused holder's release.
        let store = f.server.store.clone();
        let identity = connect_store::AuthorityScope::identity(
            &f.client.identity_id,
            connect_store::AuthorityMode::Write,
        )
        .unwrap();
        let wait = connect_store::AuthorityWait::new(Duration::from_secs(2));
        let writer =
            tokio::task::spawn_blocking(move || store.acquire_authority(&[identity], &wait))
                .await
                .unwrap()
                .unwrap();
        tokio::time::sleep(Duration::from_millis(250)).await;
        drop(writer);
        assert_eq!(status(&f, &key.id, &command.operation_id).await, prepared);
        assert_eq!(movement_steps(&f, &command.operation_id), reservation);
        let mut replacement_handle = None;
        let mut decoded_preparation = None;
        let mut original_video_sequence = 40u16;
        let mut replacement_video_handle = None;
        let mut replacement_incoming_video_handle = None;
        let mut allocated_target = if allocate {
            let mut client = if let Some(client) = preparing_target.take() {
                client
            } else {
                CanonicalClient::open(target.clone()).await.unwrap()
            };
            let mut offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"replacement-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
            #[cfg(feature = "test-support")]
            if let ActivationAudit::PreparationCadence(case) = activation_audit {
                case.configure_offer(&mut offer);
            }
            if av {
                offer["capabilities"] = av_capabilities();
                offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-camera","kind":"video","direction":if transfer_video {"sendonly"} else {"sendrecv"},"codec_preferences":["vp8"]}));
                if transfer_video {
                    offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-incoming-camera","kind":"video","direction":"recvonly","codec_preferences":["vp8"]}));
                }
            }
            #[cfg(feature = "test-support")]
            if activation_audit.data_observer() {
                offer["capabilities"] = activation::data_observer::capabilities();
                offer["streams_offered"].as_array_mut().unwrap().push(json!({"id":"replacement-data","kind":"data","direction":"sendrecv","codec_preferences":["json"]}));
            }
            let offer_scope = CommandScope {
                conversation_id: Some(cid.clone()),
                session_id: Some("native-session".into()),
                connection_id: Some(candidate.into()),
                operation_id: Some(command.operation_id.clone()),
                expected_revision: Some(0),
            };
            client
                .allocate_native_replacement_target(
                    &command,
                    &public_root,
                    serde_json::from_value(offer.clone()).unwrap(),
                )
                .await
                .unwrap();
            let allocated = status(&f, &key.id, &command.operation_id).await;
            assert_eq!(allocated.state, OperationState::Preparing);
            assert_eq!(allocated, prepared);
            let allocation = movement_steps(&f, &command.operation_id);
            assert!(allocation.starts_with(&reservation));
            confirmed_setup(&allocation, 2);
            client
                .request_value("connection.offer", offer.clone(), offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .unwrap();
            assert_eq!(status(&f, &key.id, &command.operation_id).await, allocated);
            assert_eq!(movement_steps(&f, &command.operation_id), allocation);
            let mut wrong = offer.clone();
            wrong["streams_offered"][0]["direction"] = json!("sendonly");
            assert!(client
                .request_value("connection.offer", wrong, offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .is_err());
            let mut other = CanonicalClient::open(target.clone()).await.unwrap();
            assert!(other
                .request_value("connection.offer", offer.clone(), offer_scope.clone())
                .await
                .unwrap()
                .ack()
                .is_err());
            other.shutdown().await.unwrap();
            let snapshot = f.server.service.canonical_runtime_snapshot().unwrap();
            assert_eq!(
                snapshot.connections,
                baseline.connections + 1 - usize::from(candidate_target)
            );
            assert_eq!(snapshot.live_sessions, baseline.live_sessions);
            assert_eq!(movement_steps(&f, &command.operation_id), allocation);
            let (role, before_cut) = current_connections(&f, &key.id, &cid, &owner);
            assert_eq!(role, source_role);
            assert_eq!(before_cut.len(), 2);
            assert!(before_cut.iter().all(|c| c.connection_id != candidate));
            if start_media {
                let (request_id, scope) = if reject_answer {
                    // Deliberately malformed parameters are a signed server
                    // negative. Do not bypass/relax the safe typed answer API.
                    let mut media = offer.clone();
                    media["replacement_preparation"]["profile"] =
                        json!("connect-replacement-media-v1");
                    let id = client
                        .send_value("connection.offer", media, offer_scope.clone())
                        .await
                        .unwrap();
                    (id, offer_scope.clone())
                } else {
                    client
                        .begin_native_replacement_media(
                            &command,
                            &public_root,
                            serde_json::from_value(offer.clone()).unwrap(),
                        )
                        .await
                        .unwrap()
                };
                let answer = client.receive_control().await.unwrap();
                assert_eq!(
                    answer.kind(),
                    "connection.answer",
                    "{:?}",
                    answer.original()
                );
                assert_eq!(answer.original()["in_reply_to"], request_id);
                if !reject_answer {
                    replacement_handle = Some(if av || activation_audit.data_observer() {
                        av::stream_handle(&answer, "replacement-voice")
                    } else {
                        handle(&answer)
                    });
                    if av {
                        replacement_video_handle =
                            Some(av::stream_handle(&answer, "replacement-camera"));
                        if transfer_video {
                            replacement_incoming_video_handle =
                                Some(av::stream_handle(&answer, "replacement-incoming-camera"));
                        }
                    }
                }
                if activation_audit.data_observer() {
                    assert!(av::stream_handle(&answer, "replacement-data") > 0);
                }
                let callback = client.receive_control().await.unwrap();
                assert_eq!(
                    callback.kind(),
                    "connection.offer",
                    "{:?}",
                    callback.original()
                );
                #[cfg(feature = "test-support")]
                {
                    // This actual signed target has received its native offer
                    // and deliberately has not answered it. Waiting for that
                    // peer must not retain the global role coordinator needed
                    // by an unrelated Session's preparation or projection.
                    let roles = tokio::time::timeout(
                        Duration::from_secs(1),
                        f.server
                            .service
                            .hold_canonical_roles_for_test(&command.session_id),
                    )
                    .await
                    .expect("pending native negotiation held the global role coordinator")
                    .unwrap();
                    drop(roles);
                    assert_eq!(
                        status(&f, &key.id, &command.operation_id).await.state,
                        OperationState::Preparing,
                    );
                }
                if reject_answer {
                    let payload = &callback.original()["payload"];
                    let streams = payload["substrate_setup"]["streams"].as_array().unwrap().iter()
                        .map(|v| json!({"id":v["strm_id"],"kind":v["kind"],"direction":match v["direction"].as_str().unwrap(){"sendonly"=>"recvonly","recvonly"=>"sendonly",_=>"sendrecv"},"codec":v["codec"]})).collect::<Vec<_>>();
                    let mut response = json!({"by_participant":payload["by_participant"],"substrate":"quic","capabilities":offer["capabilities"],"streams_answered":streams,"substrate_setup":payload["substrate_setup"]});
                    // A signed but unrelated answer cannot dispose of
                    // this Start. The same peer's exact, correlated refusal
                    // below must end it without a second negotiation.
                    let mut unrelated = response.clone();
                    unrelated["by_participant"] = json!("other-participant");
                    let foreign = client
                        .answer_connection_offer(
                            &callback,
                            serde_json::from_value(unrelated).unwrap(),
                            &scope,
                        )
                        .await
                        .unwrap();
                    let refusal = tokio::time::timeout_at(
                        original_cutoff.min(tokio::time::Instant::now() + Duration::from_secs(10)),
                        client.receive_control(),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert_eq!(refusal.kind(), "error");
                    assert_eq!(refusal.original()["in_reply_to"], foreign);
                    assert_eq!(refusal.original()["payload"]["code"], 403);
                    assert_eq!(status(&f, &key.id, &command.operation_id).await, prepared);
                    let in_flight = movement_steps(&f, &command.operation_id);
                    assert_eq!(in_flight.len(), 6);
                    assert!(in_flight.starts_with(&allocation));
                    assert_eq!(in_flight[5].change["Setup"]["step"], "Start");
                    response["substrate_setup"]["revision"] = json!(999);
                    client
                        .answer_connection_offer(
                            &callback,
                            serde_json::from_value(response).unwrap(),
                            &scope,
                        )
                        .await
                        .unwrap();
                } else {
                    decoded_preparation = Some(
                        decoded_readiness::answer(&mut client, &callback, &scope, original_cutoff)
                            .await,
                    );
                }
                if reject_answer {
                    stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
                } else {
                    // The offer was answered during negotiation; it has no invented
                    // final ACK/connection.ready. Resource capture remains preparing
                    // and is observed through the original operation status.
                    let started = wait_for_start(
                        &f,
                        &command,
                        &allocation,
                        original_cutoff.min(tokio::time::Instant::now() + Duration::from_secs(3)),
                    )
                    .await;
                    assert_eq!(status(&f, &key.id, &command.operation_id).await, prepared);
                    let (role, before_ready) = current_connections(&f, &key.id, &cid, &owner);
                    assert_eq!(role, source_role);
                    assert_eq!(before_ready.len(), 2);
                    assert!(before_ready.iter().all(|c| c.connection_id != candidate));
                    let mut replay = offer.clone();
                    replay["replacement_preparation"]["profile"] =
                        json!("connect-replacement-media-v1");
                    // Replay the confirmed Start once on the same signed peer.
                    tokio::time::timeout_at(
                        original_cutoff,
                        client.request_value("connection.offer", replay, scope),
                    )
                    .await
                    .unwrap()
                    .unwrap()
                    .ack()
                    .unwrap();
                    assert_eq!(status(&f, &key.id, &command.operation_id).await, prepared);
                    assert_eq!(movement_steps(&f, &command.operation_id), started);
                }
            }
            Some(client)
        } else {
            None
        };
        probe(
            &mut peers,
            0,
            &[1],
            "replace-real-preparation-retains-remote-audio",
        )
        .await;
        probe(
            &mut peers,
            1,
            if observer { &[] } else { &[0] },
            "replace-real-preparation-retains-source-role",
        )
        .await;
        #[cfg(feature = "test-support")]
        if let ActivationAudit::PreparationCadence(case) = activation_audit {
            assert!(allocate && start_media && !reject_answer && !movement);
            assert!(!observer && !revoke_endpoint && !revoke_target_key && !av);
            // Both marked original routes above remain live. This audit decodes
            // the separately owned private source, never an echoed old call.
            decoded_readiness::cadence::observe_and_join(
                f,
                allocated_target.take().unwrap(),
                decoded_preparation.take().unwrap(),
                peers,
                controller,
                command,
                key,
                case,
            )
            .await;
            continue;
        }
        if movement {
            let handle = replacement_handle.unwrap();
            let client = allocated_target.take().unwrap();
            peers.push(Peer {
                client,
                config: None,
                identity: f.client.identity_id.clone(),
                participant: owner.clone(),
                id: "provisional-replacement".into(),
                handle,
                clock: tokio::time::Instant::now(),
                sequence: 1,
                live: true,
            });
            if deferred_projection {
                rusqlite::Connection::open(&f.config.database).unwrap().execute_batch("CREATE TRIGGER fixture_projection_block BEFORE INSERT ON durable_journal_facts WHEN NEW.subject_kind=12 AND NEW.kind=5 AND NEW.terminal=1 BEGIN SELECT RAISE(ABORT,'isolated projection failure'); END;").unwrap();
            }
            #[cfg(feature = "test-support")]
            let lifecycle_registry_probe =
                if matches!(activation_audit, ActivationAudit::LifecycleRegistryBusy) {
                    assert!(!deferred_projection && !candidate_target && !observer);
                    Some(
                        f.server
                            .service
                            .arm_canonical_held_registry_probe_for_test(&format!(
                                "lifecycle:{}",
                                command.operation_id
                            ))
                            .unwrap(),
                    )
                } else {
                    None
                };
            #[cfg(feature = "test-support")]
            let route_enrollment_audit =
                if let ActivationAudit::RouteEnrollment(boundary) = activation_audit {
                    let record = status(&f, &key.id, &command.operation_id).await;
                    Some((
                        boundary,
                        f.server
                            .service
                            .pause_canonical_route_enrollment_for_test(&record.record_id, boundary)
                            .unwrap(),
                    ))
                } else {
                    None
                };
            #[cfg(feature = "test-support")]
            let continuation_audit = if let ActivationAudit::Continuation(case) = activation_audit {
                assert!(!deferred_projection && !candidate_target && !observer);
                let record = status(&f, &key.id, &command.operation_id).await;
                let service = &f.server.service;
                let pause = if matches!(
                    case,
                    activation::continuation::Case::OrdinaryAlias
                        | activation::continuation::Case::Writer
                        | activation::continuation::Case::Revoke
                ) {
                    service
                        .pause_canonical_replacement_ordinary_promotion_for_test(&record.record_id)
                } else {
                    service.pause_canonical_replacement_projection_for_test(&record.record_id)
                };
                let before = activation::pre_core::original_bindings(&f, &candidate_runtime_id);
                Some((case, pause.unwrap(), before))
            } else {
                None
            };
            #[cfg(feature = "test-support")]
            let fault_audit = if matches!(
                activation_audit,
                ActivationAudit::RefuseBeforeCore
                    | ActivationAudit::RetireAtPublication
                    | ActivationAudit::RetireBeforeAppend
                    | ActivationAudit::RetireDuringPublication
                    | ActivationAudit::RefuseDataObserver
            ) {
                assert!(!deferred_projection && !candidate_target && !observer);
                let record = status(&f, &key.id, &command.operation_id).await;
                let armed = if matches!(activation_audit, ActivationAudit::RefuseBeforeCore) {
                    f.server
                        .service
                        .refuse_canonical_replacement_adoption_once_for_test(&record.record_id)
                        .unwrap()
                } else if matches!(activation_audit, ActivationAudit::RefuseDataObserver) {
                    f.server
                        .service
                        .refuse_canonical_replacement_data_observer_once_for_test(&record.record_id)
                        .unwrap()
                } else {
                    activation::publication::arm(
                        &f,
                        &record.record_id,
                        &candidate_runtime_id,
                        activation_audit,
                    )
                };
                Some((
                    armed,
                    activation::pre_core::original_bindings(&f, &candidate_runtime_id),
                ))
            } else {
                None
            };
            #[cfg(feature = "test-support")]
            let retained_pause =
                matches!(activation_audit, ActivationAudit::RetainedWriter).then(|| {
                    let pause = f
                        .server
                        .service
                        .pause_canonical_replacement_ordinary_promotion_for_test(
                            &prepared.record_id,
                        )
                        .unwrap();
                    let receiver = f
                        .server
                        .store
                        .held_origin_for_test("native-session", "codec-source")
                        .unwrap();
                    let before = receiver.retained_stream_revision_for_test().unwrap();
                    assert_eq!(before, stream_revision(&f, "codec-source"));
                    (pause, receiver, before)
                });
            let (_frozen_decoded_ready, mut preparation_video_tail) = {
                let (retained, rest) = peers.split_at_mut(1);
                let retained = &mut retained[0];
                let publisher = transfer_video.then(|| decoded_readiness::VideoSource {
                    client: &retained.client,
                    handle: source_video_handle.unwrap(),
                    next_sequence: &mut original_video_sequence,
                });
                let decoding = decoded_preparation.take().unwrap();
                decoded_readiness::while_retained_audio(
                    &retained.client,
                    retained.handle,
                    &mut retained.sequence,
                    retained.clock,
                    original_cutoff,
                    decoded_readiness::confirm_with_video_tail(
                        &mut rest[1],
                        decoding,
                        publisher,
                        &mut controller,
                        &command,
                        &prepared,
                    ),
                )
                .await
            };
            #[cfg(feature = "test-support")]
            if let Some((pause, receiver, before)) = retained_pause {
                activation::pre_core::held_writer(
                    &f,
                    &key.id,
                    &command,
                    &prepared,
                    &mut controller,
                    candidate,
                    pause,
                    receiver,
                    before,
                )
                .await;
            }
            #[cfg(feature = "test-support")]
            if let ActivationAudit::SuccessorNegative(case) = activation_audit {
                let evidence = successor_first::negatives::verify(
                    &f,
                    &key.id,
                    &command,
                    &candidate_runtime_id,
                    &mut peers,
                    &mut controller,
                    final_control_probe.as_ref().unwrap(),
                    case,
                )
                .await;
                // SAME all-original-owner cleanup as the positive packet audit.
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                evidence
                    .expect("negative successor evidence only qualifies after original joins")
                    .validate();
                continue;
            }
            #[cfg(feature = "test-support")]
            if matches!(activation_audit, ActivationAudit::SuccessorOriginal) {
                let evidence = successor_first::verify(
                    &f,
                    &key.id,
                    &command,
                    &candidate_runtime_id,
                    &mut peers,
                    final_control_probe.as_ref().unwrap(),
                )
                .await;
                // Release is unconditional inside verify, including Result errors.
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                evidence.expect("actual signed/native reserved successor must qualify only after all original joins").validate();
                continue;
            }
            #[cfg(feature = "test-support")]
            let mut final_control_observation = None;
            #[cfg(feature = "test-support")]
            if let ActivationAudit::FinalControl(case) = activation_audit {
                let probe = final_control_probe.as_ref().unwrap();
                let observed = final_control::verify(
                    &f,
                    &key.id,
                    &command,
                    &candidate_runtime_id,
                    &mut peers,
                    probe,
                    case,
                )
                .await;
                if observed.negative {
                    for peer in peers {
                        let _ = peer.client.shutdown().await;
                    }
                    wait_slots(&f, 0).await;
                    let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                    let shutdown = f.server.shutdown().await;
                    if matches!(
                        case,
                        final_control::Case::PostPanic | final_control::Case::BeginFault
                    ) {
                        assert_eq!(shutdown.unwrap_err().to_string(),"Canonical shutdown failed: canonical runtime retirement; public Session failure: None","actual Service panic/unsettled publication or begin uncertainty must remain a failed drain");
                    } else {
                        shutdown.unwrap();
                    }
                    super::sdk_movements::shutdown_joined(movement_controller);
                    continue;
                }
                final_control_observation = Some(observed);
            }
            #[cfg(feature = "test-support")]
            if let Some((armed, original_bindings)) = fault_audit {
                if matches!(activation_audit, ActivationAudit::RefuseBeforeCore) {
                    activation::pre_core::verify(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &prepared,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                } else if matches!(activation_audit, ActivationAudit::RetireDuringPublication) {
                    activation::publication::verify_during(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &prepared,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                } else {
                    activation::publication::verify(
                        &f,
                        &key.id,
                        &command,
                        candidate,
                        &prepared,
                        &mut controller,
                        &mut peers,
                        armed,
                        original_bindings,
                    )
                    .await;
                }
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                continue;
            }

            #[cfg(feature = "test-support")]
            if let Some((boundary, pause)) = route_enrollment_audit {
                let (first, misses, roles_available, prepared_dormant_descriptor, owners) =
                    activation::route_enrollment::paused(
                        &f, &key.id, &command, &mut peers, boundary, pause,
                    )
                    .await;
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                activation::continuation::owners_joined(&owners);
                // Desired continuity assertion follows all original joins.
                eprintln!(
                    "G6_ROUTE_ENROLLMENT_JOINED {:?}",
                    (boundary, &first, misses, roles_available)
                );
                if boundary == activation::route_enrollment::Boundary::PreparedPending {
                    assert!(prepared_dormant_descriptor,
                        "actual prepared pending unary descriptor must originate in dormant registration and admit before generic prepare");
                }
                assert!(
                    first == "admitted" || misses > 0,
                    "unqualified OLD refusal without actual lazy miss"
                );
                assert_eq!(
                    first, "admitted",
                    "first fresh {boundary:?} packet: {first}"
                );
                assert_eq!(misses, 0, "first fresh packet performed lazy registration");
                assert!(
                    roles_available,
                    "route preparation retained role coordinator"
                );
                continue;
            }
            #[cfg(feature = "test-support")]
            if let Some((case, pause, before)) = continuation_audit {
                let (stopped, owners) = activation::continuation::paused(
                    &f,
                    &cid,
                    candidate,
                    &key.id,
                    &mut controller,
                    &target.credential,
                    &command,
                    &mut peers,
                    case,
                    transfer_video.then(|| {
                        (
                            source_video_handle.unwrap(),
                            replacement_video_handle.unwrap(),
                            retained_video.unwrap().0,
                            replacement_incoming_video_handle.unwrap(),
                        )
                    }),
                    &mut original_video_sequence,
                    pause,
                    before,
                    preparation_video_tail.as_mut(),
                )
                .await;
                continuation_owners = owners;
                if stopped {
                    for peer in peers {
                        let _ = peer.client.shutdown().await;
                    }
                    wait_slots(&f, 0).await;
                    let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                    f.server.shutdown().await.unwrap();
                    super::sdk_movements::shutdown_joined(movement_controller);
                    activation::continuation::owners_joined(&continuation_owners);
                    continue;
                }
            }

            if deferred_projection {
                // This fault case requires evidence of an actual switch. An
                // issued attempt is not one, but audio at the new device is.
                let captured = operation_watch::observe(
                    &f,
                    &key.id,
                    &command.operation_id,
                    operation_watch::Need::State(OperationState::Committing),
                    Duration::from_secs(5),
                )
                .await;
                assert_eq!(captured.record_id, prepared.record_id);
                assert!(captured.result.is_none());
                // The switch may still be on its way during the first words.
                observe_audio(
                    &mut peers,
                    0,
                    &[1, 2],
                    "replace-switches-while-its-result-cannot-be-saved",
                    false,
                    None,
                    0,
                )
                .await;
                probe(
                    &mut peers,
                    0,
                    &[2],
                    "replace-switched-before-its-result-is-saved",
                )
                .await;
                let unsaved = status(&f, &key.id, &command.operation_id).await;
                assert_eq!(unsaved.state, OperationState::Committing);
                assert!(unsaved.result.is_none());
                if activation_barrier_audit {
                    activation::unpublished(&f, candidate, &captured.record_id);
                }
                let captured_effects = captured.effects;
                if activation_barrier_audit {
                    activation::crash::pause_after_capture(&f, candidate, &command, &key.token)
                        .await;
                }
                let admin = f.server.store.authenticate(&f.admin).unwrap();
                let credential = f
                    .server
                    .store
                    .authenticate(&target.credential)
                    .unwrap()
                    .credential_id;
                // This synchronous authority wait must not park the Tokio
                // thread whose pending native IO owns the reader being drained.
                let store = f.server.store.clone();
                tokio::task::spawn_blocking(move || store.revoke(&admin, &credential))
                    .await
                    .unwrap()
                    .unwrap();
                rusqlite::Connection::open(&f.config.database)
                    .unwrap()
                    .execute_batch("DROP TRIGGER fixture_projection_block")
                    .unwrap();
                // A read cannot retry a failed save. The same signed command
                // wakes the original's pending one and moves nothing again.
                controller.transition(command.clone()).await.unwrap();
                let r = operation_watch::observe(
                    &f,
                    &key.id,
                    &command.operation_id,
                    operation_watch::Need::Completed,
                    Duration::from_secs(10),
                )
                .await;
                assert_eq!(r.record_id, prepared.record_id);
                let [switch] = r.effects.as_slice() else {
                    panic!("one switch: {:?}", r.effects)
                };
                assert_eq!(switch.provider, "native-replacement-commit");
                assert_eq!((switch.state, switch.attempt), (EffectState::Confirmed, 1));
                if activation_barrier_audit {
                    // Nothing of a move is saved before its result. The read
                    // taken while the save was held back shows no effect, and
                    // the saved result shows the one switch, tried once: the
                    // repeated command moved nothing again.
                    assert!(captured_effects.is_empty(), "{captured_effects:?}");
                    activation::stopped_without_ready(&f, candidate, &r);
                }
                if let Some(probe) = sdk_probe {
                    let value = status(&f, &key.id, &command.operation_id)
                        .await
                        .result
                        .unwrap();
                    super::sdk_movements::replacement_completed(&f, probe, &command, &value).await;
                }
                wait_slots(&f, 1).await;
                assert_eq!(r.result.as_ref().unwrap()["activation_state"], "stopped");
                assert!(r.result.as_ref().unwrap()["retired_connection_ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|id| id == candidate));
                assert!(settled_connections(&f, &key.id, &cid, &owner)
                    .await
                    .1
                    .iter()
                    .all(|c| c.connection_id != candidate));
                assert!(f
                    .server
                    .store
                    .held_origin_for_test("native-session", candidate)
                    .is_err_and(|e| e.code == "forbidden"));
                peers[1].live = false;
                peers[2].live = false;
                probe(
                    &mut peers,
                    0,
                    &[],
                    "replace-known-commit-key-loss-during-projection-preserves-retained",
                )
                .await;
                controller.transition(command.clone()).await.unwrap();
                assert_eq!(
                    status(&f, &key.id, &command.operation_id).await.effects,
                    r.effects
                );
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                wait_slots(&f, 0).await;
                let movement_controller = super::sdk_movements::before_shutdown(&f).await;
                f.server.shutdown().await.unwrap();
                super::sdk_movements::shutdown_joined(movement_controller);
                eprintln!(
                    "actual captured movement projection failure recovered: known commit, revoked target before adoption, exact retirement, retained peer, no second attempt"
                );
                continue;
            }

            let done = operation_watch::observe(
                &f,
                &key.id,
                &command.operation_id,
                operation_watch::Need::Completed,
                Duration::from_secs(10),
            )
            .await;
            #[cfg(feature = "test-support")]
            if let Some(observed) = &final_control_observation {
                observed.validate_completed(&done);
            }
            if let Some(probe) = sdk_probe {
                super::sdk_movements::replacement_completed(
                    &f,
                    probe,
                    &command,
                    done.result.as_ref().unwrap(),
                )
                .await;
            }
            if let Some(probe) = &mcp_probe {
                probe.completed(&done).await;
                probe.replay().await;
            }
            #[cfg(feature = "test-support")]
            if let Some(state) = &lifecycle_registry_probe {
                // Completion may precede the original registry callback.
                let until = tokio::time::Instant::now() + Duration::from_secs(5);
                let observed =
                    operation_watch::checkpoint(&f, &command.operation_id, until, || {
                        let observed = state.load(std::sync::atomic::Ordering::Acquire);
                        (observed >= 2).then_some(observed)
                    })
                    .await;
                assert_eq!(
                    observed, 2,
                    "post-publication lifecycle attachment failed under actual registry contention"
                );
            }
            completed_movement(&f, &key.id, &prepared, &done);
            assert_eq!(done.result.as_ref().unwrap()["connection_id"], candidate);
            assert_eq!(done.result.as_ref().unwrap()["generation"], 2);
            peers[1].live = false;
            wait_slots(&f, 2).await;
            #[cfg(feature = "test-support")]
            if let Some(observed) = &final_control_observation {
                let packets = probe_sequences(
                    &mut peers,
                    0,
                    &[2],
                    "replace-moved-remote-reaches-only-target",
                    true,
                )
                .await;
                observed.validate_public(&done, &packets);
            } else {
                probe(
                    &mut peers,
                    0,
                    &[2],
                    "replace-moved-remote-reaches-only-target",
                )
                .await;
            }
            #[cfg(not(feature = "test-support"))]
            probe(
                &mut peers,
                0,
                &[2],
                "replace-moved-remote-reaches-only-target",
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-moved-target-preserves-original-role",
            )
            .await;
            if observer || !av {
                // The device was moved, not the right to speak: each change of
                // the role counts on it at once, as on one that never moved.
                let roles = if observer {
                    ["agent", "observer", "agent", "observer"]
                } else {
                    [
                        "observer",
                        source_role.as_str(),
                        "observer",
                        source_role.as_str(),
                    ]
                };
                #[cfg(feature = "test-support")]
                let decides =
                    |from: &str, to: &str| f.server.service.switch_decides_voice_for_test(from, to);
                #[cfg(feature = "test-support")]
                let (moved, kept) = (candidate, "codec-source");
                #[cfg(feature = "test-support")]
                {
                    assert_eq!(decides(kept, moved), [true, true]);
                    if !observer {
                        assert_eq!(decides(moved, kept), [true, true]);
                    }
                }
                for (step, role) in roles.into_iter().enumerate() {
                    let operation = format!("moved-role-{step}");
                    change_role(&f, &mut peers[2].client, &cid, &owner, (role, &operation)).await;
                    let heard: &[usize] = if role == "observer" { &[] } else { &[0] };
                    probe(&mut peers, 2, heard, &format!("replace-{operation}-{role}")).await;
                    probe(&mut peers, 0, &[2], &format!("replace-{operation}-hears")).await;
                }
                #[cfg(feature = "test-support")]
                {
                    // The lost direction is the ordinary route's from here on.
                    // The other one still belongs to the switch.
                    if !observer {
                        assert_eq!(decides(moved, kept), [false, false]);
                    }
                    assert_eq!(decides(kept, moved), [true, true]);
                }
                // The same two changes for the person who stayed on one device.
                let (kept_role, _) = current_connections(&f, &key.id, &cid, &remote);
                let heard: &[usize] = if observer { &[] } else { &[0] };
                for (role, reached) in [("observer", &[][..]), (kept_role.as_str(), &[2][..])] {
                    let operation = format!("kept-role-{role}");
                    let change = (role, operation.as_str());
                    change_role(&f, &mut peers[2].client, &cid, &remote, change).await;
                    probe(&mut peers, 0, reached, &format!("replace-{operation}")).await;
                    probe(&mut peers, 2, heard, &format!("replace-{operation}-hears")).await;
                }
            }
            if transfer_video {
                av::transfer::after_commit(
                    &f,
                    &mut peers,
                    &cid,
                    candidate,
                    done.result.as_ref().unwrap(),
                    source_video_handle.unwrap(),
                    replacement_video_handle.unwrap(),
                    retained_video.unwrap().0,
                    replacement_incoming_video_handle.unwrap(),
                    &mut original_video_sequence,
                )
                .await;
            } else if av {
                #[cfg(feature = "test-support")]
                if matches!(
                    activation_audit,
                    ActivationAudit::CameraWaitsRevoked
                        | ActivationAudit::CameraOfListener
                        | ActivationAudit::CameraReturns
                        | ActivationAudit::CameraRenews
                        | ActivationAudit::BothMove(_)
                ) {
                    let receipt = done.result.as_ref().unwrap();
                    if matches!(activation_audit, ActivationAudit::CameraWaitsRevoked) {
                        let key = &target.credential;
                        av::revoked_while_the_camera_waits(
                            &f, &mut peers, &cid, candidate, key, receipt,
                        )
                        .await;
                    } else if let ActivationAudit::BothMove(listens) = activation_audit {
                        let camera = replacement_video_handle.unwrap();
                        av::the_other_moves_too(&f, &mut peers, &cid, candidate, camera, listens)
                            .await;
                    } else {
                        let camera = replacement_video_handle.unwrap();
                        let people = (owner.as_str(), remote.as_str());
                        if !matches!(activation_audit, ActivationAudit::CameraOfListener) {
                            let cameras = [camera, source_video_handle.unwrap()];
                            let pictures =
                                av::both_open(&f, &mut peers, &cid, candidate, receipt, cameras)
                                    .await;
                            if matches!(activation_audit, ActivationAudit::CameraReturns) {
                                av::each_listens_for_a_while(
                                    &f, &mut peers, &cid, people, cameras, pictures,
                                )
                                .await;
                                av::a_camera_switched_off_stays_off(
                                    &f,
                                    &mut peers,
                                    &cid,
                                    candidate,
                                    people.0,
                                    (camera, pictures[0]),
                                )
                                .await;
                            } else {
                                renews_the_sign_in(&f, &mut peers[2].client, &mut target)
                                    .await
                                    .expect("the moved device renews its sign-in");
                                let (stayed, rest) = peers.split_at_mut(1);
                                let moved = &rest[1].client;
                                let stayed = &mut stayed[0].client;
                                av::camera_shows(moved, stayed, camera, pictures[0], 200).await;
                            }
                        } else {
                            av::a_listener_opens_no_camera(
                                &f, &mut peers, &cid, candidate, people, receipt, camera,
                            )
                            .await;
                        }
                    }
                    for peer in peers {
                        let _ = peer.client.shutdown().await;
                    }
                    f.server.shutdown().await.unwrap();
                    return;
                }
                av::after_commit(
                    &f,
                    &mut peers,
                    &cid,
                    candidate,
                    done.result.as_ref().unwrap(),
                    source_video_handle.unwrap(),
                    replacement_video_handle.unwrap(),
                )
                .await;
            }
            #[cfg(feature = "test-support")]
            if let ActivationAudit::DataAfterMove(early) = activation_audit {
                activation::data_observer::after_move(&f, &mut peers, &cid, candidate, early).await;
                for peer in peers {
                    let _ = peer.client.shutdown().await;
                }
                f.server.shutdown().await.unwrap();
                return;
            }
            let remote_revision = stream_revision(&f, "codec-source");
            // Somebody who only listens offers nothing to select, on a new
            // device as before. Leaving that voice out stays possible.
            let (verb, selection) = if observer {
                refused_selection(&mut peers[0].client, &cid, remote_revision).await;
                (
                    "stream.unsubscribe",
                    json!({"strm_ids":["replacement-voice"]}),
                )
            } else {
                let selection = json!({"subscriptions":[{"strm_id":"replacement-voice"}]});
                ("stream.subscribe", selection)
            };
            stream_control(
                &mut peers[0].client,
                &cid,
                "codec-source",
                "control-retained-after-move",
                remote_revision,
                verb,
                selection,
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-retained-control-uses-current-durable-revision",
            )
            .await;
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            let old = f
                .server
                .store
                .authenticate(&f.client.credential)
                .unwrap()
                .credential_id;
            f.server.store.revoke(&admin, &old).unwrap();
            f.server.store.revoke(&admin, &key.id).unwrap();
            if let Some(probe) = mcp_probe {
                probe.revoked_and_close().await;
            }
            key = f
                .server
                .store
                .issue(
                    &f.client.identity_id,
                    scope.clone(),
                    chrono::Utc::now().timestamp() + 600,
                )
                .unwrap();
            let mut cfg = canonical_http_config(&f);
            cfg.credential = key.token.clone();
            controller = CanonicalHttpClient::open(cfg).await.unwrap();
            controller
                .request_value(
                    "operation.cancel",
                    json!({"operation_id":command.operation_id}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: command.connection_id.clone(),
                        operation_id: Some("late-cancel-moved-endpoint".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .ack()
                .unwrap();
            probe(
                &mut peers,
                0,
                &[2],
                "replace-moved-survives-old-source-and-controller-revoke",
            )
            .await;
            probe(
                &mut peers,
                2,
                if observer { &[] } else { &[0] },
                "replace-moved-target-still-current",
            )
            .await;
            if then_renews == Some(Renewed::WhileTheOtherSpeaks) {
                let stayed = stayed.as_mut().unwrap();
                let (first, rest) = peers.split_at_mut(1);
                let (one, other) = (&mut first[0], &mut rest[1]);
                let mut readers = [&one.client, &other.client]
                    .map(|client| client.claim_native_datagrams().unwrap());
                for (moved, held) in [
                    (true, 0),
                    (false, 0),
                    (true, 250),
                    (false, 250),
                    (true, 2000),
                    (false, 2000),
                ] {
                    let reader = &mut readers[usize::from(moved)];
                    let (renews, config, speaks, who) = if moved {
                        (&mut *other, &mut target, &mut *one, 0)
                    } else {
                        (&mut *one, &mut *stayed, &mut *other, 2)
                    };
                    let (ssrc, busy) = (audio_probe_ssrc(who), Duration::from_millis(held));
                    let gap =
                        gap_while_renewing(&f, renews, config, speaks, ssrc, reader, busy).await;
                    eprintln!("longest silence, moved={moved} database held {held} ms: {gap:?}");
                    // Known gap: the sound waits for the save of the renewal.
                    let most = busy + Duration::from_millis(500);
                    assert!(gap < most, "{moved} {held}: {gap:?}");
                }
                for peer in &mut peers {
                    peer.client.close();
                }
                f.server.shutdown().await.unwrap();
                continue;
            }
            if matches!(
                then_renews,
                Some(Renewed::WithCameras | Renewed::OnlyListens)
            ) {
                let cameras = av::transfer::Cameras {
                    stayed: (
                        source_video_handle.unwrap(),
                        replacement_incoming_video_handle.unwrap(),
                    ),
                    moved: (replacement_video_handle.unwrap(), retained_video.unwrap().0),
                };
                av::transfer::both_see(&mut peers, cameras, 200).await;
                if then_renews == Some(Renewed::OnlyListens) {
                    let ((kept, seen), (moved, back)) = (cameras.stayed, cameras.moved);
                    let people = (owner.as_str(), remote.as_str());
                    // The old device's sign-in was revoked above.
                    f.client.credential = target.credential.clone();
                    av::each_listens_for_a_while(
                        &f,
                        &mut peers,
                        &cid,
                        people,
                        [moved, kept],
                        [back, seen],
                    )
                    .await;
                    for peer in &mut peers {
                        peer.client.close();
                    }
                    f.server.shutdown().await.unwrap();
                    continue;
                }
                renews_the_sign_in(&f, &mut peers[2].client, &mut target)
                    .await
                    .expect("the moved device renews its sign-in");
                av::transfer::both_see(&mut peers, cameras, 300).await;
                renews_the_sign_in(&f, &mut peers[0].client, stayed.as_mut().unwrap())
                    .await
                    .expect("the person who stayed renews their sign-in");
                av::transfer::both_see(&mut peers, cameras, 400).await;
                for peer in &mut peers {
                    peer.client.close();
                }
                f.server.shutdown().await.unwrap();
                continue;
            }
            if let Some(then) = then_renews {
                renews_the_sign_in(&f, &mut peers[2].client, &mut target)
                    .await
                    .expect("the moved device renews its sign-in");
                probe(&mut peers, 0, &[2], "replace-moved-hears-after-renewal").await;
                probe(&mut peers, 2, &[0], "replace-moved-is-heard-after-renewal").await;
                if then == Renewed::AndIsRevoked {
                    let renewed = f.server.store.authenticate(&target.credential).unwrap();
                    f.server
                        .store
                        .revoke(&admin, &renewed.credential_id)
                        .unwrap();
                    unheard(&mut peers, 2, 0).await;
                    for peer in &mut peers {
                        peer.client.close();
                    }
                    f.server.shutdown().await.unwrap();
                    continue;
                }
                let stayed = stayed.as_mut().unwrap();
                renews_the_sign_in(&f, &mut peers[0].client, stayed)
                    .await
                    .expect("the person who stayed renews their sign-in");
                probe(
                    &mut peers,
                    0,
                    &[2],
                    "replace-retained-is-heard-after-renewal",
                )
                .await;
                probe(&mut peers, 2, &[0], "replace-retained-hears-after-renewal").await;
            }
            assert_eq!(
                status(&f, &key.id, &command.operation_id).await.state,
                OperationState::Completed
            );
            let (role, ready) = current_connections(&f, &key.id, &cid, &owner);
            let selected = ready
                .iter()
                .find(|item| item.connection_id == candidate)
                .expect("the new native connection is ready");
            assert_eq!(selected.generation, 2);
            assert_eq!(selected.participant_id, owner);
            assert_eq!(selected.endpoint_id, endpoint);
            assert_eq!(selected.device_id, target.device_id);
            assert_eq!(
                role,
                if observer {
                    "observer"
                } else {
                    source_role.as_str()
                }
            );
            let active = f
                .server
                .store
                .held_origin_for_test("native-session", candidate)
                .unwrap();
            assert_eq!(active.runtime_connection_id(), candidate_runtime_id);
            assert_eq!(active.runtime_claimed_candidate(), candidate_target);
            assert!(active.runtime_successor_endpoint(
                &f.client.identity_id,
                &endpoint,
                &target.device_id
            ));
            drop(active);
            let active = if !av && !observer && !revoke_endpoint && !revoke_target_key {
                // Retiring a provisional offer consumes one generation.
                // Publication stamps both attachments before the next admit,
                // and each of the six role changes since took one more.
                let next_attachment =
                    attachment_generation + u64::from(candidate_target) + 2 + 6 + 1;
                subsequent_move(
                    &f,
                    &mut controller,
                    &key,
                    &cid,
                    &owner,
                    candidate,
                    &target.credential,
                    &mut peers,
                    next_attachment,
                )
                .await
            } else {
                candidate.to_owned()
            };
            if revoke_target_key {
                let credential = f
                    .server
                    .store
                    .authenticate(&target.credential)
                    .unwrap()
                    .credential_id;
                f.server.store.revoke(&admin, &credential).unwrap();
            } else if revoke_endpoint {
                let revision = f
                    .server
                    .store
                    .endpoint_directory()
                    .unwrap()
                    .verified(&endpoint)
                    .unwrap()
                    .revision;
                f.server
                    .store
                    .execute_provisioning(
                        &admin.credential_id,
                        connect_protocol::provisioning::ProvisioningCommand::RevokeEndpoint {
                            operation_id: "revoke-established-replacement-endpoint".into(),
                            endpoint_id: endpoint.clone(),
                            expected_revision: revision,
                        },
                    )
                    .unwrap();
            } else {
                let target_peer = peers.pop().unwrap();
                let _ = target_peer.client.shutdown().await;
            }
            wait_slots(&f, 1).await;
            operation_watch::checkpoint(
                &f,
                &command.operation_id,
                tokio::time::Instant::now() + Duration::from_secs(5),
                || {
                    // Core may release its slot before the membership writer
                    // finishes withdrawing the same receiver. A busy snapshot
                    // supplies no evidence. Wait for the registered hint or the
                    // original deadline before reacquiring the same view.
                    let (_, remaining) = match try_current_connections(&f, &key.id, &cid, &owner) {
                        Ok(view) => view,
                        Err(error) if error.code == "authority-busy" => return None,
                        Err(error) => panic!("replacement retirement snapshot refused: {error:?}"),
                    };
                    (remaining.iter().all(|c| c.connection_id != active)
                        && f.server
                            .store
                            .held_origin_for_test("native-session", &active)
                            .is_err_and(|e| e.code == "forbidden"))
                    .then_some(())
                },
            )
            .await;
            for p in peers.iter_mut().skip(1) {
                p.live = false;
            }
            probe(
                &mut peers,
                0,
                &[],
                "replace-target-end-preserves-only-retained-peer",
            )
            .await;
            if !observer && !av {
                // The person comes back on another device, and the pair is
                // decided like any other: roles, sign-in and further moves.
                f.client.credential = key.token.clone();
                let person = rejoin::person(&peers[1]);
                let returned = rejoin::joins(&f, &cid, &mut peers, person, 0, 291).await;
                rejoin::both_ways(&mut peers, returned, 0, "replace-rejoin").await;
                rejoin::keeps_its_role(&f, &cid, &mut peers, returned, &source_role).await;
                let config = peers[returned].config.clone().unwrap();
                rejoin::renews_sign_in(&f, &mut peers[returned], &config).await;
                rejoin::both_ways(&mut peers, returned, 0, "replace-rejoin-renewed").await;
                let moved = rejoin::moves_on(
                    &f,
                    &cid,
                    &mut peers,
                    returned,
                    292,
                    &mut controller,
                    &key.id,
                )
                .await;
                rejoin::both_ways(&mut peers, moved, 0, "replace-rejoin-moved").await;
                // Now the one who never moved leaves and comes back.
                let left = peers.remove(0);
                let moved = moved - 1;
                let person = rejoin::person(&left);
                let _ = left.client.shutdown().await;
                wait_slots(&f, 1).await;
                let other = rejoin::joins(&f, &cid, &mut peers, person, moved, 293).await;
                rejoin::both_ways(&mut peers, other, moved, "replace-rejoin-stayed").await;
            }
            for peer in peers {
                let _ = peer.client.shutdown().await;
            }
            wait_slots(&f, 0).await;
            let movement_controller = super::sdk_movements::before_shutdown(&f).await;
            f.server.shutdown().await.unwrap();
            super::sdk_movements::shutdown_joined(movement_controller);
            #[cfg(feature = "test-support")]
            activation::continuation::owners_joined(&continuation_owners);
            eprintln!(
                "actual managed movement passed: observer={observer}; generation2, original-only retirement, current independent audio, latecancel and original authority revocation"
            );
            continue;
        }
        if let Some(client) = allocated_target.as_mut() {
            // A refused Start has already torn down its transport. For a
            // live preparation permit only the signed, muted local probe.
            // Allocation alone has no media authority.
            let until = tokio::time::Instant::now() + Duration::from_millis(300);
            while tokio::time::Instant::now() < until {
                let Ok(packet) =
                    tokio::time::timeout_at(until, client.receive_native_media_datagram()).await
                else {
                    break;
                };
                let bytes = match packet {
                    Ok(bytes) => bytes,
                    Err(connect_client::ClientError::Transport) if reject_answer => break,
                    Err(error) => panic!("provisional media observation failed: {error}"),
                };
                let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
                assert!(
                    start_media && !reject_answer,
                    "unconfirmed candidate received media"
                );
                assert_eq!(Some(packet.stream_local_id), replacement_handle);
                assert_eq!(packet.rtp.payload_type, 0);
                assert_eq!(packet.rtp.payload.len(), 160);
                assert!(
                    packet.rtp.payload.iter().all(|b| matches!(*b, 0xff | 0x7f)),
                    "Provisional candidate received call audio"
                );
            }
        }
        if reject_answer {
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if revoke_target_key {
            let target_key = f
                .server
                .store
                .authenticate(&target.credential)
                .unwrap()
                .credential_id;
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            let store = f.server.store.clone();
            let began = tokio::time::Instant::now();
            tokio::task::spawn_blocking(move || store.revoke(&admin, &target_key))
                .await
                .unwrap()
                .unwrap();
            assert!(
                began.elapsed() < Duration::from_secs(2),
                "Allocated candidate retained an idle target authority reader"
            );
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if revoke_endpoint {
            let endpoint_revision = f
                .server
                .store
                .endpoint_directory()
                .unwrap()
                .verified(&endpoint)
                .unwrap()
                .revision;
            let store = f.server.store.clone();
            let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
            let endpoint = endpoint.clone();
            tokio::task::spawn_blocking(move || {
                store.execute_provisioning(
                    &admin,
                    connect_protocol::provisioning::ProvisioningCommand::RevokeEndpoint {
                        operation_id: "revoke-managed-replacement-target".into(),
                        endpoint_id: endpoint,
                        expected_revision: endpoint_revision,
                    },
                )
            })
            .await
            .unwrap()
            .unwrap();
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else if observer {
            let admin = f.server.store.authenticate(&f.admin).unwrap();
            f.server.store.revoke(&admin, &key.id).unwrap();
            key = f
                .server
                .store
                .issue(
                    &f.client.identity_id,
                    scope,
                    chrono::Utc::now().timestamp() + 600,
                )
                .unwrap();
            let mut cfg = canonical_http_config(&f);
            cfg.credential = key.token.clone();
            controller = CanonicalHttpClient::open(cfg).await.unwrap();
            stopped(&f, &key.id, &command.operation_id, OperationState::Failed).await;
        } else {
            controller.request_value("operation.cancel",json!({"operation_id":command.operation_id,"reason":"cancel actual Core preparation before allocation"}),CommandScope {conversation_id:Some(cid.clone()),session_id:Some("native-session".into()),connection_id:command.connection_id.clone(),operation_id:Some("cancel-actual-managed-preparation".into()),..Default::default()}).await.unwrap().ack().unwrap();
            stopped(
                &f,
                &key.id,
                &command.operation_id,
                OperationState::Cancelled,
            )
            .await;
        }
        let terminal = status(&f, &key.id, &command.operation_id).await;
        if let Some(probe) = sdk_probe {
            super::sdk_movements::replacement_stopped(
                &f,
                probe,
                terminal.state,
                &key.token,
                observer && !reject_answer && !revoke_endpoint && !revoke_target_key,
            )
            .await;
        }
        let stop_probe = stop_probe.expect("preparation must have an original discard observer");
        tokio::time::timeout(
            Duration::from_secs(10),
            stop_probe.committed_without_fault(),
        )
        .await
        .expect("a terminal record without physical discard cannot release the slot");
        assert_eq!(stop_probe.effects(), ["prepare", "discard"]);
        assert_eq!(terminal.record_id, prepared.record_id);
        assert!(terminal.effects.is_empty());
        let stopped_steps = movement_steps(&f, &command.operation_id);
        let phases = 1 + usize::from(allocate) + usize::from(start_media);
        assert_eq!(stopped_steps.len(), 2 + 2 * phases);
        let setup = &stopped_steps[..1 + 2 * phases];
        assert!(setup.starts_with(&reservation));
        if reject_answer {
            confirmed_setup(&setup[..5], 2);
            // Only the issued Start can be cancelled by exact Core discard.
            assert_eq!(setup[5].change["Setup"]["step"], "Start");
            for field in ["target", "endpoint", "device", "generation", "binding"] {
                assert_eq!(
                    setup[5].change["Setup"][field],
                    setup[3].change["Setup"][field]
                );
            }
            assert_eq!(setup[5].attempt, Some(setup[5].seq));
            assert_eq!(setup[6].attempt, Some(setup[5].seq));
            assert_eq!(setup[6].change, "CancelledStart");
        } else {
            confirmed_setup(setup, phases);
        }
        let last = stopped_steps.last().unwrap();
        assert!(last.terminal);
        stopped_finish(&last.change["Finish"], &terminal);
        controller.transition(command.clone()).await.unwrap();
        let replay = status(&f, &key.id, &command.operation_id).await;
        assert_eq!(replay.state, terminal.state);
        assert_eq!(replay.record_id, terminal.record_id);
        assert_eq!(replay.problem, terminal.problem);
        assert_eq!(movement_steps(&f, &command.operation_id), stopped_steps);
        assert_eq!(stop_probe.effects(), ["prepare", "discard"]);
        drop(stop_probe);
        probe(&mut peers, 0, &[1], "replace-after-stop-remote-audio").await;
        probe(
            &mut peers,
            1,
            if observer { &[] } else { &[0] },
            "replace-after-stop-source-role",
        )
        .await;
        if !revoke_endpoint {
            // A distinct later root can reserve the engine's one preparation slot.
            let mut next = command.clone();
            next.operation_id = "second-actual-managed-preparation".into();
            controller.transition(next.clone()).await.unwrap();
            wait_prepared(&f, &key.id, &next.operation_id).await;
            controller
                .request_value(
                    "operation.cancel",
                    json!({"operation_id":next.operation_id}),
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        session_id: Some("native-session".into()),
                        connection_id: next.connection_id.clone(),
                        operation_id: Some("cancel-second-managed-preparation".into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap()
                .ack()
                .unwrap();
            stopped(&f, &key.id, &next.operation_id, OperationState::Cancelled).await;
        }
        let (role, originals) = current_connections(&f, &key.id, &cid, &owner);
        assert_eq!(originals.len(), 2);
        for original in &connections {
            assert!(originals
                .iter()
                .any(|c| c.connection_id == original.connection_id
                    && c.generation == original.generation));
        }
        assert_eq!(
            role,
            if observer {
                "observer"
            } else {
                source_role.as_str()
            }
        );
        if let Some(client) = allocated_target {
            let _ = client.shutdown().await;
        }
        for peer in peers {
            let _ = peer.client.shutdown().await;
        }
        wait_slots(&f, 0).await;
        let movement_controller = super::sdk_movements::before_shutdown(&f).await;
        f.server.shutdown().await.unwrap();
        super::sdk_movements::shutdown_joined(movement_controller);
        #[cfg(feature = "test-support")]
        activation::continuation::owners_joined(&continuation_owners);
        eprintln!(
            "actual Core replacement phase passed: observer={observer}, endpoint_revoked={revoke_endpoint}, target_key_revoked={revoke_target_key}, allocated={allocate}, resources_started={start_media}, rejected_answer={reject_answer}; one attempt per phase, provisional target media closed, original audio/role retained, actual cancellation/retirement and capacity reuse"
        );
    }
}

async fn subsequent_move(
    f: &Fixture,
    controller: &mut CanonicalHttpClient,
    key: &connect_store::IssuedCredential,
    cid: &str,
    owner: &str,
    source: &str,
    old_credential: &str,
    peers: &mut Vec<Peer>,
    attachment_generation: u64,
) -> String {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(f, &f.client.identity_id, 282, vec!["audio".into()], scope);
    let endpoint = endpoint_of(f, &target.device_id);
    let command = TransitionCommand {
        operation_id: "actual-managed-replacement-generation-three".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(source.into()),
        expected_revision: f
            .server
            .store
            .session_view(&key.id, cid, "native-session")
            .unwrap()
            .topology_revision,
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.clone()),
            candidate_connid: None,
            retained_connid: "codec-source".into(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let public = controller.transition(command.clone()).await.unwrap();
    let prepared = wait_prepared(f, &key.id, &command.operation_id).await;
    let original_cutoff = decoded_readiness::original_cutoff(&prepared);
    assert_eq!(
        public.record_id.as_ref().unwrap().as_str(),
        prepared.record_id
    );
    let (reservation, _) = preparation(
        f,
        &command,
        &prepared,
        &key.id,
        &endpoint,
        &target.device_id,
        attachment_generation,
    );
    let candidate = format!("replacement_{}", prepared.record_id);
    let mut client = CanonicalClient::open(target).await.unwrap();
    let offer = json!({"substrate":"quic","capabilities":capabilities(),"streams_offered":[{"id":"replacement-third-voice","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],"replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id}});
    client
        .allocate_native_replacement_target(
            &command,
            &public,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let allocation = movement_steps(f, &command.operation_id);
    assert!(allocation.starts_with(&reservation));
    confirmed_setup(&allocation, 2);
    let (_, scope) = client
        .begin_native_replacement_media(&command, &public, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    let answer = client.receive_control().await.unwrap();
    assert_eq!(answer.kind(), "connection.answer");
    let handle = handle(&answer);
    let callback = client.receive_control().await.unwrap();
    assert_eq!(callback.kind(), "connection.offer");
    let decoded_preparation =
        decoded_readiness::answer(&mut client, &callback, &scope, original_cutoff).await;
    wait_for_start(
        f,
        &command,
        &allocation,
        original_cutoff.min(tokio::time::Instant::now() + Duration::from_secs(5)),
    )
    .await;
    assert_eq!(status(f, &key.id, &command.operation_id).await, prepared);
    peers.push(Peer {
        client,
        config: None,
        identity: f.client.identity_id.clone(),
        participant: owner.into(),
        id: candidate.clone(),
        handle,
        clock: tokio::time::Instant::now(),
        sequence: 1,
        live: true,
    });
    let _frozen_decoded_ready = decoded_readiness::confirm(
        &mut peers[3],
        decoded_preparation,
        None,
        controller,
        &command,
        &prepared,
    )
    .await;
    let done = operation_watch::observe(
        f,
        &key.id,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    completed_movement(f, &key.id, &prepared, &done);
    assert_eq!(done.result.as_ref().unwrap()["generation"], 3);
    assert_eq!(done.result.as_ref().unwrap()["connection_id"], candidate);
    peers[2].live = false;
    wait_slots(f, 2).await;
    probe(
        peers,
        0,
        &[3],
        "replace-generation-three-retains-main-remote-audio",
    )
    .await;
    probe(peers, 3, &[0], "replace-generation-three-target-publishes").await;
    let remote_revision = current_connections(f, &key.id, cid, owner)
        .1
        .into_iter()
        .find(|c| c.connection_id == "codec-source")
        .unwrap()
        .stream_revision
        .unwrap();
    stream_control(
        &mut peers[0].client,
        cid,
        "codec-source",
        "control-retained-after-generation-three",
        remote_revision,
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"replacement-third-voice"}]}),
    )
    .await;
    probe(
        peers,
        3,
        &[0],
        "replace-generation-three-retained-control-stays-current",
    )
    .await;
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let old = f
        .server
        .store
        .authenticate(old_credential)
        .unwrap()
        .credential_id;
    f.server.store.revoke(&admin, &old).unwrap();
    probe(
        peers,
        0,
        &[3],
        "replace-generation-three-survives-generation-two-key-loss",
    )
    .await;
    probe(
        peers,
        3,
        &[0],
        "replace-generation-three-keeps-current-target-key",
    )
    .await;
    eprintln!(
        "actual generation-three movement passed: retained native remote, new logical stream, generation-two key loss, no replacement rollback"
    );
    candidate
}

#[tokio::test]
async fn production_replacement_known_commit_metadata_failure_and_target_loss_retire_without_replay(
) {
    exercise_replacement_mode(true, true, false, true, true).await;
}

#[path = "replacement/telephone.rs"]
mod telephone;

#[tokio::test]
async fn production_mcp_device_movement_keeps_decoded_generation_two_audio_original_recovery_and_current_authority(
) {
    for algorithm in ["EdDSA", "ES256"] {
        exercise_replacement_with_control(
            true,
            true,
            false,
            true,
            false,
            Some(algorithm),
            true,
            None,
            false,
        )
        .await;
        eprintln!(
            "MCP device movement {algorithm}: speaker/observer, current endpoint/target revocation, retained remote, decoded generation-two media, original replay/recovery, one effect per phase and joined owners"
        );
    }
}
