//! CO-R038. A single persistent Conversation spans signed messaging, a live
//! three-party consultation, handoff, replacement, End and follow-up history.
//! Uses the existing local Native participants and trusted inbound connector.
//! SIP, provider and browser interoperability require separate profiles.
use super::*;
use connect_client::{MessageAudience, MessageDraft};

fn mutation(id: &str) -> MutationOptions {
    MutationOptions {
        operation_id: id.parse().unwrap(),
        request: options(),
        extensions: None,
    }
}

async fn journey(initial_message: bool) -> Vec<(String, String)> {
    let planners = planner::observe();
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut call = setup::open_journey(&f, initial_message).await;
    let cid = &call.conversation;
    let handoff = handoff::Handoff::new(setup::FIRST, &call);
    let audio = &mut call.programme;
    let input = audio.during(handoff.input()).await;
    // The incoming speaker moves devices. That participant's own credential
    // drives the SDK request and the independent HTTP status subscription.
    let mut grants = setup::media_grant();
    grants
        .operations
        .extend(["connection.replace".into(), "operation.cancel".into()]);
    let controller = identities::party_with_scope(
        &f,
        &call.candidate.identity_id,
        714,
        vec!["audio".into()],
        grants,
    );
    let (destination, endpoint) = identities::provision_native_party(
        &f,
        &call.candidate.identity_id,
        715,
        vec!["audio".into()],
        setup::media_grant(),
        chrono::Utc::now().timestamp() + 600,
    );
    let mut http = listener::canonical_http_config(&f);
    http.credential = controller.credential.clone();
    let mut reader =
        replacement::Controller::from_config(http, &f.server.store, controller.identity_id.clone())
            .await;
    let client = audio
        .during(Client::connect(controller, "tnt_default".parse().unwrap()))
        .await
        .unwrap();
    let session = client
        .conversation_by_id(cid.parse().unwrap())
        .session_by_id(SID.parse().unwrap());
    let source = session.connection_by_id(CONNECTIONS[2].parse().unwrap());
    let move_to_device = |revision| sdk::MoveInput {
        retain: CONNECTIONS[0].parse().unwrap(),
        target: sdk::MoveTarget::Endpoint(endpoint.parse().unwrap()),
        expected_topology_revision: revision,
        video: None,
    };
    // The same authorized device pair cannot use a private consultation
    // leg to take over the public route before the handoff publishes.
    let Err(refusal) = audio
        .during(source.replace_device(
            move_to_device(input.expected_topology_revision),
            mutation("journey-before-handoff"),
        ))
        .await
    else {
        panic!("a private consultant moved onto the held caller's route");
    };
    assert_eq!(refusal.certainty, sdk::Certainty::Refused);
    assert_eq!(refusal.kind, sdk::ErrorKind::Authentication);
    let private = audio.range(Duration::from_millis(600)).await;
    audio.require_routes("private consultation", &private, &[(1, 2), (2, 1)]);
    let installed = f.server.store.native_session_owner(SID).unwrap();
    let reference = audio.during(handoff.submit(input)).await;
    let original = audio.during(handoff.recover(reference)).await;
    assert_ne!(
        original, call.original,
        "handoff reused consultation receipt"
    );
    planners.counts(&original).verify_rust();
    assert!(installed.published());
    assert_eq!(installed.presence_role(CONNECTIONS[1]), Some("observer"));
    let public = audio.range(Duration::from_millis(600)).await;
    audio.require_routes("handoff", &public, &[(0, 1), (0, 2), (2, 0), (2, 1)]);
    audio.retire_first_observer().await;
    assert_eq!(
        audio.connection_ids(),
        [Some("retained"), Some("candidate"), None]
    );

    let incumbent = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "promoted speaker after observer departure",
        &incumbent,
        &[(0, 1), (1, 0)],
    );
    let current = audio.during(session.refresh(options())).await.unwrap();
    assert_eq!(current.state, "active");
    let revision = current.topology_revision;
    let command = TransitionCommand {
        operation_id: "journey-device-move".into(),
        conversation_id: cid.clone(),
        session_id: SID.into(),
        connection_id: Some(CONNECTIONS[2].into()),
        expected_revision: revision.get(),
        intent: TransitionIntent::Replace {
            endpoint_id: Some(endpoint.clone()),
            retained_connid: CONNECTIONS[0].into(),
            candidate_connid: None,
            video: None,
        },
        payload_extensions: Default::default(),
    };
    let mut target = audio.during(replacement::Target::open(&destination)).await;
    let operation = audio
        .during(source.replace_device(move_to_device(revision), mutation(&command.operation_id)))
        .await
        .unwrap_or_else(|error| {
            panic!(
                "promoted speaker move failed at {current:?}, code={:?}, {error:?}",
                error.problem.as_ref().map(|problem| problem.code)
            )
        });
    let prepared = audio
        .during(replacement::wait_preparing(&mut reader, &command))
        .await;
    audio
        .during(target.allocate_when_prepared(&mut reader, &command, &prepared))
        .await;
    audio.during(target.begin_media(&command, &prepared)).await;
    audio.during(target.decode_private_audio()).await;
    // Private target IO cannot displace the current public speaker.
    let overlap = audio.range(Duration::from_millis(500)).await;
    audio.require_routes("incumbent during preparation", &overlap, &[(0, 1), (1, 0)]);
    assert_eq!(
        audio.during(reader.status(&command)).await.unwrap().state,
        rvoip_uctp::v2::OperationState::Preparing
    );
    // Keep sending from the incumbent through the target's signed readiness.
    let confirmed = audio.during(target.confirm_ready()).await.unwrap();
    assert_eq!(confirmed.record_id, prepared.record_id);
    // A readiness acknowledgement is not a published route. Exercise both
    // directions until the public SDK returns the actual selection.
    let selected = audio.during(operation.wait(options())).await.unwrap().value;
    assert_eq!(selected.binding.participant_id.as_str(), call.incoming_pid);
    assert_eq!(selected.connection.id().as_str(), target.connection_id());
    assert_eq!(selected.binding.endpoint_id.as_str(), endpoint);
    assert_eq!(selected.topology.retained[0].id().as_str(), CONNECTIONS[0]);
    assert_eq!(selected.topology.retired[0].as_str(), CONNECTIONS[2]);
    assert_eq!(
        selected.activation_state,
        Some(sdk::MoveActivationState::Ready)
    );
    audio.withdraw_observer();
    let ended = session
        .end(
            1000,
            "review finished".into(),
            selected.topology.topology_revision,
            mutation("journey-end"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(ended.value.id().as_str(), SID);
    client.close(options()).await.unwrap();
    target.client.shutdown().await.unwrap();
    call.programme.shutdown().await;
    call.incoming_control.shutdown().await.unwrap();

    let mut sender = CanonicalClient::open(call.control_config.clone())
        .await
        .unwrap();
    let follow_up = sender
        .send_message(
            "journey-follow-up",
            cid,
            "journey-m2",
            MessageDraft::text(
                MessageAudience::Participants(vec![call.retained_pid.clone()]),
                "Review complete",
            ),
        )
        .await
        .unwrap();
    assert_eq!(&follow_up.conversation_id, cid);
    let mut receiver = CanonicalClient::open(call.retained).await.unwrap();
    // A history ACK can carry a resume cursor even on the last nonempty
    // page. Read one Message per page to exercise continuation in wire order.
    let mut cursor: Option<String> = None;
    let mut observed = Vec::new();
    for _ in 0..=expected().len() {
        let query = serde_json::from_value(json!({"limit": 1, "cursor": cursor})).unwrap();
        let page = receiver.history(cid, query).await.unwrap();
        assert!(page.messages.len() <= 1, "history exceeded the page limit");
        if page.messages.is_empty() {
            assert!(page.next_cursor.is_none(), "empty history must terminate");
            break;
        }
        observed.extend(
            page.messages
                .into_iter()
                .map(|message| (message.msg_id.as_str().to_owned(), message.body)),
        );
        let Some(next) = page.next_cursor else {
            break;
        };
        assert_ne!(
            cursor.as_ref(),
            Some(&next),
            "history cursor did not advance"
        );
        cursor = Some(next);
    }
    assert!(observed.contains(&("journey-m2".into(), "Review complete".into())));
    receiver.shutdown().await.unwrap();
    sender.shutdown().await.unwrap();
    call.owner.shutdown().await.unwrap();
    f.server.shutdown().await.unwrap();
    observed
}

fn expected() -> Vec<(String, String)> {
    vec![
        ("journey-m1".into(), "Review requested".into()),
        ("journey-m2".into(), "Review complete".into()),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r038_original_and_follow_up_survive_private_handoff_move_and_end() {
    assert_eq!(
        journey(true).await,
        expected(),
        "the original recipient must retain both Messages after End"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "CO-R038 deliberate omission of the initial Message on the otherwise identical signed journey"]
async fn co_r038_skipped_message_cannot_qualify_the_public_journey() {
    assert_eq!(
        journey(false).await,
        expected(),
        "the initial Message stage was skipped"
    );
}
