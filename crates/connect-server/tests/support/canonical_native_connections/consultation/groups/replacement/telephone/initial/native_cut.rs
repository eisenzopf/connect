//! Actual TLS/QUIC device move with one unchanged physical loopback SIP leg.
use super::*;

// A failed original replacement can never produce another negotiation callback.
// Retain its actual failure instead of hiding it behind the outer test timeout.
async fn original_callback(
    client: &mut CanonicalClient,
    db: &rusqlite::Connection,
    record: &str,
    cutoff: tokio::time::Instant,
    expected: &str,
) -> Envelope {
    let observed = tokio::time::timeout_at(cutoff, client.receive_control()).await;
    let receive = match observed {
        Ok(Ok(frame)) if frame.kind() == expected => return frame,
        Ok(Ok(frame)) => format!("unexpected signed kind {}", frame.kind()),
        Ok(Err(_)) => "control receive failed".into(),
        Err(_) => "original cutoff elapsed".into(),
    };
    let original = movement(db, "sip-cut-native-g2");
    panic!(
        "original SIP/native replacement did not deliver {expected} within its existing cutoff: record={record}, original_checkpoints={original:?}, receive={receive}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_native_device_cut_preserves_unchanged_sip_duplex_before_ready_receipt() {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("native-cut-held-ready"),
    )
    .await;
}

/// The target device allocates, negotiates and answers the server's probe.
async fn prepare_device(
    db: &rusqlite::Connection,
    old: &Peer,
    target: CanonicalClientConfig,
    command: &TransitionCommand,
    root: &connect_client::canonical::payloads::OperationUpdated,
    prepared: &OperationRecord,
) -> (Peer, decoded_readiness::Prepared) {
    let root_record = prepared.record_id.as_str();
    let candidate = format!("replacement_{root_record}");
    let cutoff = decoded_readiness::original_cutoff(prepared);
    let offer = json!({
        "substrate":"quic", "capabilities":capabilities(),
        "streams_offered":[{"id":"sip-cut-candidate-audio","kind":"audio","direction":"sendrecv","codec_preferences":["g.711-mu"]}],
        "replacement_preparation":{"profile":"connect-replacement-preparation-v1","operation_record_id":prepared.record_id},
    });
    let mut client = CanonicalClient::open(target.clone()).await.unwrap();
    client
        .allocate_native_replacement_target(
            command,
            root,
            serde_json::from_value(offer.clone()).unwrap(),
        )
        .await
        .unwrap();
    let (request, scope) = client
        .begin_native_replacement_media(command, root, serde_json::from_value(offer).unwrap())
        .await
        .unwrap();
    assert_eq!(scope.connection_id.as_deref(), Some(candidate.as_str()));
    let answer = original_callback(&mut client, db, root_record, cutoff, "connection.answer").await;
    assert_eq!(answer.original()["in_reply_to"], request);
    let callback =
        original_callback(&mut client, db, root_record, cutoff, "connection.offer").await;
    let readiness = decoded_readiness::answer(&mut client, &callback, &scope, cutoff).await;
    // The candidate starts its own RTP source during decoded preparation.
    // Keep that SSRC, sequence and clock through the cut and later revocation.
    let selected = Peer {
        client,
        config: Some(target),
        identity: old.identity.clone(),
        participant: old.participant.clone(),
        id: candidate.clone(),
        handle: handle(&answer),
        clock: tokio::time::Instant::now(),
        sequence: 0,
        live: true,
    };
    (selected, readiness)
}

pub(super) async fn exercise(
    f: &Fixture,
    phone: &PeerSip,
    old: &mut Peer,
    mut retained: Peer,
    cid: &str,
) {
    stream_control(
        &mut old.client,
        cid,
        &old.id,
        "sip-cut-select-old",
        stream_revision(f, &old.id),
        "stream.subscribe",
        json!({
            "subscriptions":[
                {"strm_id":"telephone-audio"},
                {"strm_id":"sip-cut-retained-voice"}
            ]
        }),
    )
    .await;
    stream_control(
        &mut retained.client,
        cid,
        &retained.id,
        "sip-cut-select-retained",
        stream_revision(f, &retained.id),
        "stream.subscribe",
        json!({"subscriptions":[{"strm_id":"initial-native-audio"}]}),
    )
    .await;
    // Each sendrecv binding must carry traffic in both directions. The
    // initial SIP duplex probe ended before the retained selector existed.
    // Continue each peer's own RTP timeline until the owner has published
    // all three first flows, before signing against the active topology.
    let cutoff = tokio::time::Instant::now() + Duration::from_secs(5);
    let activation = f
        .server
        .service
        .session_activation_for_test(cid, "native-session", 3);
    let retained_audio = decoded_readiness::while_retained_audio_from(
        &retained.client,
        retained.handle,
        &mut retained.sequence,
        retained.clock,
        audio_probe_ssrc(1),
        cutoff,
        activation,
    );
    let (session, flows, started) = decoded_readiness::while_retained_audio(
        &old.client,
        old.handle,
        &mut old.sequence,
        old.clock,
        cutoff,
        retained_audio,
    )
    .await
    .expect("installed Session owner");
    assert_eq!(session.state, "active");
    assert!(started.is_some());
    assert_eq!(flows.len(), 3);
    for leg in [&*old, &retained] {
        assert!(flows
            .iter()
            .any(|flow| flow.connid == leg.id && flow.participant_id == leg.participant));
    }
    let db = rusqlite::Connection::open(&f.config.database).unwrap();
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("connection.replace".into());
    let key = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut config = canonical_http_config(f);
    config.credential = key.token;
    let mut controller = CanonicalHttpClient::open(config).await.unwrap();
    let mut target_scope = Scope::collaboration(vec!["*".into()]);
    target_scope.operations.push("stream.subscribe".into());
    let target = party_with_scope(f, &old.identity, 461, vec!["audio".into()], target_scope);
    let endpoint = endpoint_of(f, &target.device_id);
    let command = TransitionCommand {
        operation_id: "sip-cut-native-g2".into(),
        conversation_id: cid.into(),
        session_id: "native-session".into(),
        connection_id: Some(old.id.clone()),
        expected_revision: revision(f),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint),
            candidate_connid: None,
            retained_connid: retained.id.clone(),
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let root = controller.transition(command.clone()).await.unwrap();
    let root_record = root
        .record_id
        .as_ref()
        .expect("the accepted SIP/native replacement must carry its original record ID")
        .as_str();
    let prepared = operation_watch::observe(
        f,
        &key.id,
        &command.operation_id,
        operation_watch::Need::State(OperationState::Preparing),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(prepared.record_id.as_str(), root_record);
    let cutoff = decoded_readiness::original_cutoff(&prepared);
    let steps = movement(&db, &command.operation_id);
    assert_eq!(
        steps.len(),
        3,
        "one accepted, prepared and confirmed target"
    );
    assert_eq!(steps[1]["Setup"]["step"], "Prepare");
    assert_eq!(
        steps[1]["Setup"]["endpoint"],
        endpoint_of(f, &target.device_id)
    );
    // Setup binds the Session attachment after the two native originals
    // and the SIP leg. The moved participant's physical generation is
    // independently reported by the confirmed Core result below.
    assert_eq!(steps[1]["Setup"]["generation"], 4);
    assert_eq!(steps[2], "Prepared");
    // The journal pins Core's private target. The signed SDK, projection
    // and receipt all name the separate public replacement Connection.
    let physical = steps[1]["Setup"]["target"].as_str().unwrap();
    let candidate = format!("replacement_{root_record}");
    assert!(physical.starts_with("replace-target-"));
    assert_ne!(candidate, physical);
    let (mut selected, readiness) =
        prepare_device(&db, old, target, &command, &root, &prepared).await;
    let selected_ssrc = readiness.input_ssrc;
    let pause = f
        .server
        .service
        .pause_canonical_replacement_projection_for_test(root_record)
        .unwrap();
    first_sip_markers(phone, old, 8, 32).await;
    decoded_readiness::confirm(
        &mut selected,
        readiness,
        None,
        &mut controller,
        &command,
        &prepared,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .unwrap();
    let candidate_missing = || {
        let steps = movement(&db, &command.operation_id);
        assert_eq!(steps.iter().filter(|s| s.get("Issue").is_some()).count(), 1);
        !steps.iter().any(|s| s.get("Finish").is_some())
    };
    assert_eq!(
        pause.pending_public_target_current(root_record, &candidate, false),
        Some(true)
    );
    assert!(
        candidate_missing(),
        "Core candidate is selected before durable Ready proof"
    );
    let sql = rusqlite::Connection::open(&f.config.database).unwrap();
    sql.execute_batch("BEGIN IMMEDIATE").unwrap();
    pause.release();
    use futures_util::FutureExt;
    let observed = std::panic::AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        first_sip_markers_from(phone, &mut selected, selected_ssrc, 4, 20).await;
        assert!(
            candidate_missing(),
            "held SQLite writer still excludes the original Ready write"
        );
    })
    .catch_unwind()
    .await;
    if observed.is_err() {
        eprintln!(
            "retained SIP before Ready: {:?}",
            pause.retained_sip_evidence(root_record)
        );
    }
    sql.execute_batch("ROLLBACK").unwrap();
    drop(sql);
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
    let completed = operation_watch::observe(
        f,
        &key.id,
        &command.operation_id,
        operation_watch::Need::Completed,
        Duration::from_secs(10),
    )
    .await;
    let steps = movement(&db, &command.operation_id);
    assert_eq!(
        steps.iter().filter(|s| s.get("Finish").is_some()).count(),
        1
    );
    assert_eq!(completed.record_id.as_str(), root_record);
    let result = completed.result.as_ref().unwrap();
    assert_eq!(result["connection_id"], candidate);
    assert_eq!(result["generation"], 2);
    let sibling_runtime = f
        .server
        .store
        .held_origin_for_test("native-session", &retained.id)
        .unwrap()
        .runtime_connection_id()
        .to_owned();
    let sibling = f
        .server
        .store
        .authenticate(&retained.config.as_ref().unwrap().credential)
        .unwrap();
    f.server
        .store
        .revoke(&admin, &sibling.credential_id)
        .unwrap();
    let session = f
        .server
        .service
        .canonical_session_metadata_for_test("native-session")
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        let sibling = rvoip_core::ids::ConnectionId::from_string(sibling_runtime.clone());
        loop {
            let changed = f.server.service.journal_change_for_test();
            if !session.read().unwrap().connections.contains_key(&sibling) {
                break;
            }
            changed.await;
        }
    })
    .await
    .expect("exact revoked sibling must leave the Core");
    first_sip_markers_from(phone, &mut selected, selected_ssrc, 10, 40).await;
    let denied = pause.check_independent_sip_publisher(root_record, &sibling_runtime);
    let signer = f
        .server
        .store
        .authenticate(&selected.config.as_ref().unwrap().credential)
        .unwrap();
    f.server
        .store
        .revoke(&admin, &signer.credential_id)
        .unwrap();
    assert!(
        denied(),
        "a revoked candidate must fence both a queued packet and fresh SIP ingress"
    );
    selected.client.shutdown().await.unwrap();
    retained.client.close();
    assert_eq!(
        phone.unique(),
        1,
        "the selected SIP dialog must remain the original call"
    );
}

/// The other person is on a phone the server called, and nobody else is in
/// the call. Their phone is called once and never hears of the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_changes_device_while_the_other_one_is_on_a_phone() {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some("native-cut-other-on-a-phone"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_person_renews_their_sign_in_after_changing_device_beside_a_phone() {
    then("native-cut-then-renews").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_lost_route_account_silences_the_phone_after_a_change_of_device() {
    then("native-cut-then-loses-the-route-account").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_a_lost_endpoint_account_silences_the_phone_after_a_change_of_device() {
    then("native-cut-then-loses-the-endpoint-account").await;
}

async fn then(signal: &str) {
    initial_selected_signal_case(
        false,
        "ES256",
        EndpointTransport::Telephone,
        "participant",
        false,
        Some(signal),
    )
    .await;
}

/// What happens once the new device carries the call.
#[derive(Clone, Copy)]
pub(super) enum Then {
    Ends,
    /// The new device signs in anew, and the credential it began with ends.
    Renews,
    /// The phone may no longer be used.
    Loses(handoff::stopped::What),
}

impl Then {
    pub(super) fn case(signal: Option<&str>) -> Option<Self> {
        use handoff::stopped::What;
        Some(match signal? {
            "native-cut-other-on-a-phone" => Self::Ends,
            "native-cut-then-renews" => Self::Renews,
            "native-cut-then-loses-the-route-account" => Self::Loses(What::RouteCredential),
            "native-cut-then-loses-the-endpoint-account" => Self::Loses(What::EndpointCredential),
            _ => return None,
        })
    }
}

pub(super) async fn beside_a_phone(
    f: &Fixture,
    phone: &PeerSip,
    old: &mut Peer,
    cid: &str,
    then: Then,
) {
    let on_the_phone: String = live_row(
        f,
        "SELECT o.connection_id FROM issued_initial_telephone_answers a JOIN private_execution_operations o ON o.record_id=a.operation_record_id",
        [],
        |r| r.get(0),
    );
    let name = "change-device-beside-a-phone";
    let mut change = ChangeOfDevice::new(f, old, &on_the_phone, cid, name, 461).await;
    change
        .ask()
        .await
        .expect("the change of device is accepted");
    let ssrc = audio_probe_ssrc(1);
    let (mut selected, readiness) = change.prepare(f, old, ssrc).await;
    first_sip_markers(phone, old, 8, 32).await;
    // The switch and the sound after it wait for no save.
    let root = change.root.as_ref().unwrap().record_id.clone().unwrap();
    let pause = f
        .server
        .service
        .pause_canonical_replacement_projection_for_test(root.as_str())
        .unwrap();
    change.confirm(&mut selected, readiness).await;
    tokio::time::timeout(Duration::from_secs(5), pause.entered())
        .await
        .unwrap();
    let writer = rusqlite::Connection::open(&f.config.database).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    pause.release();
    use futures_util::FutureExt;
    let observed = std::panic::AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(2), pause.left())
            .await
            .unwrap();
        first_sip_markers_from(phone, &mut selected, ssrc, 4, 20).await;
        handoff::the_phone_does_not_hear(phone, 0, old).await;
    })
    .catch_unwind()
    .await;
    writer.execute_batch("ROLLBACK").unwrap();
    drop(writer);
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
    let completed = change.completed(f).await;
    assert_eq!(
        completed.result.as_ref().unwrap()["connection_id"],
        selected.id
    );
    first_sip_markers_from(phone, &mut selected, ssrc, 10, 40).await;
    handoff::the_phone_does_not_hear(phone, 0, old).await;
    let loses = matches!(then, Then::Loses(_));
    match then {
        Then::Ends => {}
        Then::Renews => {
            let mut config = selected.config.take().unwrap();
            renews_the_sign_in(f, &mut selected.client, &mut config)
                .await
                .expect("the moved person renews their sign-in");
            first_sip_markers_from(phone, &mut selected, ssrc, 10, 40).await;
            handoff::the_phone_does_not_hear(phone, 0, old).await;
        }
        Then::Loses(what) => {
            handoff::stopped::happens(f, phone, &[], what).await;
            let mut now = [selected];
            handoff::stopped::forget_what_arrived(phone, &mut now).await;
            assert_eq!(handoff::phone_speaks(phone, &mut now).await, [0]);
            assert_eq!(
                handoff::person_speaks(phone, &mut now, 0, &[], "account-lost").await,
                0
            );
            [selected] = now;
        }
    }
    assert_eq!(phone.unique(), 1, "the other person's phone is called once");
    let ended = phone.methods.lock().unwrap().contains(&Method::Bye);
    assert_eq!(ended, loses, "only a lost account ends the phone's call");
    selected.client.shutdown().await.unwrap();
}

/// One person's wish to go on with another device of their own.
pub(super) struct ChangeOfDevice {
    key: String,
    controller: CanonicalHttpClient,
    command: TransitionCommand,
    /// Unless the new line is a phone.
    target: Option<CanonicalClientConfig>,
    pub(super) root: Option<connect_client::canonical::payloads::OperationUpdated>,
    prepared: Option<OperationRecord>,
}

impl ChangeOfDevice {
    pub(super) async fn new(
        f: &Fixture,
        old: &Peer,
        kept: &str,
        cid: &str,
        operation: &str,
        device: usize,
    ) -> Self {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        let target = party_with_scope(f, &old.identity, device, vec!["audio".into()], scope);
        let endpoint = endpoint_of(f, &target.device_id);
        Self::to(f, old, kept, cid, operation, endpoint, Some(target)).await
    }

    /// The new line is a phone of their own, which the server calls.
    pub(super) async fn to_phone(
        f: &Fixture,
        old: &Peer,
        kept: &str,
        cid: &str,
        operation: &str,
        endpoint: &str,
    ) -> Self {
        Self::to(f, old, kept, cid, operation, endpoint.into(), None).await
    }

    async fn to(
        f: &Fixture,
        old: &Peer,
        kept: &str,
        cid: &str,
        operation: &str,
        endpoint: String,
        target: Option<CanonicalClientConfig>,
    ) -> Self {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("connection.replace".into());
        if target.is_none() {
            scope.operations.push("sip_dial".into());
        }
        scope.operations.push("operation.cancel".into());
        let until = chrono::Utc::now().timestamp() + 600;
        let key = f.server.store.issue(&old.identity, scope, until).unwrap();
        let mut config = canonical_http_config(f);
        config.credential = key.token;
        Self {
            key: key.id,
            controller: CanonicalHttpClient::open(config).await.unwrap(),
            command: TransitionCommand {
                operation_id: operation.into(),
                conversation_id: cid.into(),
                session_id: "native-session".into(),
                connection_id: Some(old.id.clone()),
                expected_revision: revision(f),
                intent: TransitionIntent::Replace {
                    endpoint_id: Some(endpoint),
                    candidate_connid: None,
                    retained_connid: kept.into(),
                    video: None,
                },
                payload_extensions: Default::default(),
            },
            target,
            root: None,
            prepared: None,
        }
    }

    pub(super) async fn ask(&mut self) -> Result<(), String> {
        let root = self.controller.transition(self.command.clone()).await;
        self.root = Some(root.map_err(|error| format!("{error:?}"))?);
        Ok(())
    }

    /// The person gives the move up.
    pub(super) async fn cancel(&mut self) {
        let of = &self.command;
        let scope = connect_client::canonical::CommandScope {
            conversation_id: Some(of.conversation_id.clone()),
            session_id: Some(of.session_id.clone()),
            connection_id: of.connection_id.clone(),
            operation_id: Some(format!("cancel-{}", of.operation_id)),
            expected_revision: None,
        };
        let cancel = json!({"operation_id": of.operation_id});
        self.controller
            .request_value("operation.cancel", cancel, scope)
            .await
            .unwrap()
            .ack()
            .unwrap();
    }

    pub(super) async fn ends_as(&self, f: &Fixture, state: OperationState) -> OperationRecord {
        self.reaches(f, operation_watch::Need::State(state)).await
    }

    pub(super) async fn reaches(&self, f: &Fixture, need: operation_watch::Need) -> OperationRecord {
        let operation = &self.command.operation_id;
        operation_watch::observe(f, &self.key, operation, need, Duration::from_secs(15)).await
    }

    /// Why it may not be done, whether told at once or in the record.
    pub(super) async fn refusal(&mut self, f: &Fixture) -> String {
        match self.ask().await {
            Err(error) if error.contains("forbidden") => "forbidden".into(),
            Err(error) => error,
            Ok(()) => {
                let failed = operation_watch::Need::State(OperationState::Failed);
                let record = self.reaches(f, failed).await;
                record.problem.expect("a refusal says why")["code"]
                    .as_str()
                    .unwrap()
                    .into()
            }
        }
    }

    /// The new device is ready, and will speak as `ssrc`.
    pub(super) async fn prepare(
        &mut self,
        f: &Fixture,
        old: &Peer,
        ssrc: u32,
    ) -> (Peer, decoded_readiness::Prepared) {
        let preparing = operation_watch::Need::State(OperationState::Preparing);
        let prepared = self.reaches(f, preparing).await;
        let db = rusqlite::Connection::open(&f.config.database).unwrap();
        let (peer, mut readiness) = prepare_device(
            &db,
            old,
            self.target.clone().expect("a device"),
            &self.command,
            self.root.as_ref().unwrap(),
            &prepared,
        )
        .await;
        readiness.input_ssrc = ssrc;
        self.prepared = Some(prepared);
        (peer, readiness)
    }

    pub(super) async fn confirm(
        &mut self,
        next: &mut Peer,
        readiness: decoded_readiness::Prepared,
    ) {
        decoded_readiness::confirm(
            next,
            readiness,
            None,
            &mut self.controller,
            &self.command,
            self.prepared.as_ref().unwrap(),
        )
        .await;
    }

    pub(super) async fn completed(&self, f: &Fixture) -> OperationRecord {
        self.reaches(f, operation_watch::Need::Completed).await
    }

    /// The move is over, and the call is not on the new device.
    pub(super) async fn ends_unfinished(&self, f: &Fixture) -> OperationRecord {
        let failed = operation_watch::Need::State(OperationState::Failed);
        self.reaches(f, failed).await
    }

    /// The new device says that it is ready, and the call stays where it is.
    pub(super) async fn does_not_switch(
        &mut self,
        f: &Fixture,
        next: &mut Peer,
        readiness: decoded_readiness::Prepared,
        peers: &mut [Peer],
    ) -> OperationRecord {
        use futures_util::FutureExt;
        with_live_media(peers, None, async {
            let (operation, key) = (self.command.operation_id.clone(), self.key.clone());
            let failed = operation_watch::Need::State(OperationState::Failed);
            let refused =
                operation_watch::observe(f, &key, &operation, failed, Duration::from_secs(15));
            // The device may be refused at once, wait in vain for its answer,
            // or hear that its word arrived. Only the operation says whether
            // the call moved.
            let confirmed = async {
                let _ = std::panic::AssertUnwindSafe(self.confirm(next, readiness))
                    .catch_unwind()
                    .await;
                std::future::pending::<()>().await
            };
            tokio::select! {
                record = refused => record,
                () = confirmed => unreachable!(),
            }
        })
        .await
    }
}
