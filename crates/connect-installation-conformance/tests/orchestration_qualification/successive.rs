//! Recover two original operations across a change of speaker in the same live Session.
use super::handoff::{Handoff, installed, original};
use super::*;

const PUBLIC: &[(usize, usize)] = &[(0, 1), (0, 2), (2, 0), (2, 1)];

async fn topology(config: &CanonicalClientConfig, room: &str) -> u64 {
    let client = Client::connect(config.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let revision = client
        .conversation_by_id(room.parse().unwrap())
        .session_by_id(SID.parse().unwrap())
        .refresh(options())
        .await
        .unwrap()
        .topology_revision
        .get();
    client.close(options()).await.unwrap();
    revision
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_successive_signed_handoffs_keep_the_retained_physical_connection() {
    let counters = planner::observe();
    let f = Fixture::with_native_handoff_profile(true).await;
    let mut fixture = setup::open(&f, Instant::now()).await;
    let first = Handoff::new(setup::FIRST, &fixture);
    let audio = &mut fixture.programme;
    assert_eq!(audio.connection_ids(), setup::FIRST.connections.map(Some));
    let first_input = audio.during(first.input()).await;
    let first_owner = audio.during(installed(&f, setup::FIRST)).await;
    let first_ref = audio.during(first.submit(first_input.clone())).await;
    let first_original = audio.during(first.recover(first_ref.clone())).await;
    counters.counts(&first_original).verify_rust();
    assert!(first_owner.published());
    assert_eq!(first_owner.presence_role(CONNECTIONS[1]), Some("observer"));
    let first_public = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "first handoff, outgoing is observe-only",
        &first_public,
        PUBLIC,
    );

    println!(
        "successive-first-public {}",
        json!({
        "original": first_original, "owner":first_owner.incarnation(),
        "runtime_outgoing_incoming_retained":first_owner.runtime_connection_ids(),
        "first_public":audio.receipt("first_public", &first_public)})
    );

    // A leaves its physical attachment explicitly. B, previously the private
    // candidate, is now the speaker; R retains the original caller's stream.
    audio.retire_first_observer().await;
    assert_eq!(
        audio.connection_ids(),
        [Some(CONNECTIONS[0]), Some(CONNECTIONS[2]), None]
    );
    let incumbent = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "first speaker and retained caller after Observer disconnect",
        &incumbent,
        &[(0, 1), (1, 0)],
    );

    let room = &fixture.conversation;
    let (candidate, endpoint, incoming_pid) = audio
        .during(setup::consultant(
            &f,
            &fixture.admin,
            &mut fixture.owner,
            room,
            "successor",
            222,
        ))
        .await;
    let mut grant = setup::media_grant();
    grant.operations.push("session.consult".into());
    let controller = identities::party_with_scope(
        &f,
        &fixture.candidate.identity_id,
        912,
        vec!["audio".into()],
        grant,
    );
    let mut caller = CanonicalClient::open(controller.clone()).await.unwrap();
    let mut recipient = CanonicalClient::open(candidate.clone()).await.unwrap();
    let current = audio.during(topology(&fixture.control_config, room)).await;
    let admitted = audio
        .during(setup::invite(
            setup::SUCCESSOR,
            &mut fixture.owner,
            &mut recipient,
            room,
            &incoming_pid,
            Some(current),
        ))
        .await;
    let up_to_consult = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "incumbent pair after successor joins",
        &up_to_consult,
        &[(0, 1), (1, 0)],
    );

    println!(
        "successive-incumbent {}",
        json!({
        "after_observer_shutdown":audio.receipt("incumbent", &incumbent),
        "after_successor_join":audio.receipt("before_consultation", &up_to_consult)})
    );

    // Holding back D's physical offer leaves this submitted consultation
    // pending. R and B keep sending on the preceding handoff during that hold.
    let command = audio
        .during(setup::start_consultation(
            setup::SUCCESSOR,
            room,
            &mut caller,
            &fixture.incoming_pid,
            &incoming_pid,
            admitted,
        ))
        .await;
    let second_signer = f
        .server
        .store
        .authenticate(&controller.credential)
        .unwrap()
        .credential_id;
    let waiting = original(&f, &second_signer, setup::SUCCESSOR.consult);
    assert_eq!(waiting.state, OperationState::Accepted);
    assert!(waiting.effects.is_empty());
    let preparing = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "both incumbents while signed consultation waits for its candidate",
        &preparing,
        &[(0, 1), (1, 0)],
    );
    let still_waiting = original(&f, &second_signer, setup::SUCCESSOR.consult);
    assert_eq!(still_waiting.record_id, waiting.record_id);
    assert_eq!(still_waiting.state, OperationState::Accepted);
    assert!(still_waiting.effects.is_empty());
    println!(
        "successive-incumbent-while-consultation-pending {}",
        json!({
        "consultation":waiting.record_id, "active_routes":audio.receipt("pending_consultation",&preparing)})
    );

    // After C2 explicitly puts R on hold, D may send private audio to B.
    // D cannot receive a single packet from B until the H2 proof releases it.
    audio.set_outgoing_silent(true);
    let (leg, consult_record, offer, credential) = audio
        .during(setup::attach_consultant(
            &f,
            setup::SUCCESSOR,
            &controller,
            &mut caller,
            &candidate,
            &mut recipient,
            &endpoint,
            command,
        ))
        .await;
    assert_eq!(consult_record, waiting.record_id);
    assert_ne!(consult_record, first.consult_record);
    assert_ne!(offer, first.offer);
    audio.attach_successor(leg);
    assert_eq!(
        audio.connection_ids(),
        setup::SUCCESSOR.connections.map(Some)
    );
    let next = Handoff {
        scene: setup::SUCCESSOR,
        room: room.clone(),
        config: controller,
        from: fixture.incoming_pid.clone(),
        to: incoming_pid,
        consult_record,
        offer,
    };
    println!(
        "successive-consultation-submitted {}",
        json!({
        "previous_handoff":first_original,"consultation":next.consult_record,"candidate_offer":next.offer})
    );
    let input = audio.during(next.input()).await;
    let successor = audio
        .during(tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(owner) = f.server.store.native_session_owner(SID) {
                    if owner.incarnation() != first_owner.incarnation() {
                        return owner;
                    }
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }))
        .await
        .expect("the second consultation must enroll a new Rust owner");
    assert!(!successor.published());
    let predecessors = counters.counts(&next.consult_record).predecessors;
    assert_eq!(
        predecessors,
        std::collections::BTreeSet::from([first_original.clone()]),
        "the new consultation must consume exactly the physically published first handoff"
    );

    let old_connections = first_owner.runtime_connection_ids();
    let new_connections = successor.runtime_connection_ids();
    assert_eq!(
        old_connections[2], new_connections[2],
        "retained caller's physical connection changed"
    );
    assert_eq!(
        old_connections[1], new_connections[0],
        "first incoming speaker did not originate the second cut"
    );
    assert!(
        !old_connections.contains(&new_connections[1]),
        "successor reused an old physical leg"
    );

    let second_ref = audio.during(next.submit(input)).await;
    let pending = original(&f, &credential, next.scene.handoff);
    assert_eq!(pending.state, OperationState::Accepted);
    assert!(pending.effects.is_empty());
    audio
        .during(tokio::time::timeout(Duration::from_secs(5), async {
            while counters.counts(&pending.record_id).missing_candidate_audio == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }))
        .await
        .expect("Core must withhold the second original before candidate duplex is ready");
    let private = audio.range(Duration::from_millis(400)).await;
    audio.require_routes(
        "new private speaker audible only to current primary; retained on intentional hold",
        &private,
        &[(2, 1)],
    );
    let held = original(&f, &credential, next.scene.handoff);
    assert_eq!(held.record_id, pending.record_id);
    assert_eq!(held.state, OperationState::Accepted);
    assert!(held.effects.is_empty() && !successor.published());

    audio.set_outgoing_silent(false);
    let second_original = audio.during(next.recover(second_ref.clone())).await;
    assert_eq!(second_original, pending.record_id);
    assert_ne!(first_original, second_original);
    assert!(successor.published());
    assert_eq!(
        successor.presence_role(next.scene.connections[1]),
        Some("observer")
    );
    counters.counts(&second_original).verify_rust();

    // An exact SDK resubmission and fresh-client recovery of both originals
    // must leave the newer physical audience, generation and effect intact.
    let replay_ref = audio.during(first.submit(first_input)).await;
    assert_eq!(replay_ref, first_ref);
    assert_eq!(
        audio.during(first.recover(replay_ref)).await,
        first_original
    );
    assert_eq!(
        audio.during(next.recover(second_ref)).await,
        second_original
    );
    assert!(std::sync::Arc::ptr_eq(
        &successor,
        &f.server.store.native_session_owner(SID).unwrap()
    ));
    let after_replay = audio.range(Duration::from_millis(500)).await;
    audio.require_routes(
        "only latest public generation after old original replay",
        &after_replay,
        PUBLIC,
    );
    for (actor, op, expected) in [
        (&fixture.credential, first.scene.handoff, &first_original),
        (&credential, next.scene.handoff, &second_original),
    ] {
        let recovered = original(&f, actor, op);
        assert_eq!(&recovered.record_id, expected);
        assert_eq!(recovered.state, OperationState::Completed);
        assert_eq!(recovered.effects.len(), 1);
        assert_eq!(recovered.effects[0].attempt, 1);
    }
    println!(
        "successive-session-receipt {}",
        json!({
            "session":SID,"room":room,"first_original":first_original,"second_original":second_original,
            "first_consultation":first.consult_record,"second_consultation":next.consult_record,
            "consultation_predecessors":predecessors,
        "first_owner":first_owner.incarnation(),"second_owner":successor.incarnation(),
            "incumbent_while_consultation_waits":audio.receipt("pending_consultation",&preparing),
        "first_runtime_connections":old_connections,"second_runtime_connections":new_connections,
            "missing_candidate_audio":counters.counts(&second_original).missing_candidate_audio,
            "first_public":audio.receipt("first_public",&first_public),
            "incumbent":audio.receipt("incumbent", &incumbent),
            "before_consultation":audio.receipt("before_consultation",&up_to_consult),
            "second_private_held":audio.receipt("second_private_held",&private),
            "new_public_after_replay":audio.receipt("new_public_after_replay",&after_replay)
        })
    );
    caller.shutdown().await.unwrap();
    recipient.shutdown().await.unwrap();
    fixture.owner.shutdown().await.unwrap();
    fixture.incoming_control.shutdown().await.unwrap();
    fixture.programme.shutdown().await;
    f.server.shutdown().await.unwrap();
}
