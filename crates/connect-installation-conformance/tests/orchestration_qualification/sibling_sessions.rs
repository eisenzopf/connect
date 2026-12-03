use super::*;

struct Handoff {
    scene: setup::Scene,
    room: String,
    config: CanonicalClientConfig,
    consult_record: String,
    offer: String,
    from: String,
    to: String,
}

impl Handoff {
    fn new(scene: setup::Scene, consultation: &setup::Consultation) -> Self {
        Self {
            scene,
            room: consultation.conversation.clone(),
            config: consultation.control_config.clone(),
            consult_record: consultation.original.clone(),
            offer: consultation.offer_record.clone(),
            from: consultation.outgoing_pid.clone(),
            to: consultation.incoming_pid.clone(),
        }
    }

    async fn input(&self) -> HandoffInput {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let [retained, outgoing, candidate] = self.scene.connections;
        let saved = json!({"schema":"connect-operation-reference/1","operation_id":self.scene.consult,
            "command":"session.consult","scope":{"conversation_id":self.room,"session_id":self.scene.session,
            "connection_id":outgoing},"continuation":{"kind":"consultation","retained_connection_id":retained,
            "record_id":self.consult_record}});
        let parent = client
            .restore(saved, client.operation_kinds().session_consult)
            .unwrap();
        let ready = parent
            .wait(options())
            .await
            .expect("signed private consultation must complete");
        assert_eq!(
            ready.snapshot.record_id.unwrap().as_str(),
            self.consult_record
        );
        let input = HandoffInput {
            via: outgoing.parse().unwrap(),
            from_participant: self.from.parse().unwrap(),
            to: self.to.parse().unwrap(),
            retain: retained.parse().unwrap(),
            outgoing: Outgoing::Observe,
            role: HandoffRole::Session,
            expected_topology_revision: ready.value.topology.topology_revision,
            candidate: Some(candidate.parse().unwrap()),
            consultation: Some(parent.reference()),
        };
        client.close(options()).await.unwrap();
        input
    }

    async fn submit(&self, input: HandoffInput) -> Value {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let session = client
            .conversation_by_id(self.room.parse().unwrap())
            .session_by_id(self.scene.session.parse().unwrap());
        let op = session
            .handoff(
                input,
                MutationOptions {
                    operation_id: self.scene.handoff.parse().unwrap(),
                    request: options(),
                    extensions: Some(BTreeMap::from([("policy_ref".into(), json!(self.offer))])),
                },
            )
            .await
            .expect("signed handoff must be admitted");
        let reference = op.reference_json();
        client.close(options()).await.unwrap();
        reference
    }

    async fn recover(&self, reference: Value) -> String {
        let client = Client::connect(self.config.clone(), "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let original = client
            .restore(reference, client.operation_kinds().session_handoff)
            .unwrap();
        let first = original
            .wait(options())
            .await
            .expect("fresh signed client recovers original");
        let second = original
            .wait(options())
            .await
            .expect("repeated recovery on same original");
        assert_eq!(first.snapshot.record_id, second.snapshot.record_id);
        assert_eq!(
            first.value.topology.topology_revision,
            second.value.topology.topology_revision
        );
        assert_eq!(
            first.value.topology.retained[0].id().as_str(),
            self.scene.connections[0]
        );
        assert_eq!(
            first.value.topology.admitted[0].id().as_str(),
            self.scene.connections[2]
        );
        client.close(options()).await.unwrap();
        first.snapshot.record_id.unwrap().as_str().to_owned()
    }
}

fn original(
    f: &Fixture,
    credential: &str,
    id: &str,
) -> connect_protocol::transitions::OperationRecord {
    f.server
        .store
        .execute_operation_action(
            credential,
            OperationAction::Get {
                operation_id: id.into(),
            },
        )
        .unwrap()
}

async fn installed(
    f: &Fixture,
    scene: setup::Scene,
) -> std::sync::Arc<connect_store::NativeSessionOwner> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(owner) = f.server.store.native_session_owner(scene.session) {
                return owner;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("same-Conversation Session must enroll after its own consultation")
}

async fn both<T>(
    a: &mut Programme,
    b: &mut Programme,
    step: impl std::future::Future<Output = T>,
) -> T {
    a.during(b.during(step)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_r025_sibling_session_handoff_progresses_while_candidate_lacks_duplex() {
    let counts = planner::observe();
    let f = Fixture::with_native_handoff_profile(true).await;
    let stamp = Instant::now();
    let mut first = setup::open(&f, stamp).await;
    let mut second = setup::open_second(&f, stamp, &first).await;
    let a = Handoff::new(setup::FIRST, &first);
    let b = Handoff::new(setup::SECOND, &second);
    assert_eq!(a.room, b.room);
    assert_eq!((&a.from, &a.to), (&b.from, &b.to));
    assert_ne!(a.consult_record, b.consult_record);
    let (audio_a, audio_b) = (&mut first.programme, &mut second.programme);
    audio_a.mark_session(0);
    audio_b.mark_session(1);
    // The consultant sends real audio into A so consultation readiness can complete.
    // Its outgoing peer withholds all audio, preventing a candidate duplex stamp.
    audio_a.set_outgoing_silent(true);
    let (input_a, input_b) = both(audio_a, audio_b, async {
        tokio::join!(a.input(), b.input())
    })
    .await;
    let (owner_a, owner_b) = both(audio_a, audio_b, async {
        tokio::join!(installed(&f, a.scene), installed(&f, b.scene))
    })
    .await;
    assert_ne!(owner_a.incarnation(), owner_b.incarnation());
    assert!(!std::sync::Arc::ptr_eq(&owner_a, &owner_b));
    assert!(!owner_a.published() && !owner_b.published());
    let saved_a = both(audio_a, audio_b, a.submit(input_a)).await;
    let accepted = original(&f, &first.credential, a.scene.handoff);
    assert_eq!(accepted.state, OperationState::Accepted);
    assert!(accepted.effects.is_empty());
    both(
        audio_a,
        audio_b,
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if counts.counts(&accepted.record_id).missing_candidate_audio > 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }),
    )
    .await
    .expect("A's original must reach Core and refuse a missing duplex stamp");

    let start_a = audio_a.mark();
    let saved_b = both(audio_a, audio_b, b.submit(input_b)).await;
    let record_b = both(audio_a, audio_b, b.recover(saved_b)).await;
    assert!(owner_b.published());
    let start_b = audio_b.mark();
    both(
        audio_a,
        audio_b,
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    let pending_window = audio_a.since(start_a);
    let completed_window = audio_b.since(start_b);
    audio_a.require_routes(
        "A still private during B's handoff",
        &pending_window,
        &[(2, 1)],
    );
    let public = [(0, 1), (0, 2), (2, 0), (2, 1)];
    audio_b.require_routes("B public while A waits", &completed_window, &public);
    let pending = original(&f, &first.credential, a.scene.handoff);
    assert_eq!(pending.record_id, accepted.record_id);
    assert_eq!(pending.state, OperationState::Accepted);
    assert!(pending.effects.is_empty() && !owner_a.published());
    let progress_b = audio_b.mark();
    audio_a.set_outgoing_silent(false);
    let record_a = both(audio_a, audio_b, a.recover(saved_a)).await;
    assert_ne!(record_a, record_b);
    assert_eq!(record_a, accepted.record_id);
    let start_a = audio_a.mark();
    both(
        audio_a,
        audio_b,
        tokio::time::sleep(Duration::from_millis(500)),
    )
    .await;
    let resumed_window = audio_a.since(start_a);
    let continuous_window = audio_b.since(progress_b);
    audio_a.require_routes(
        "A public after local candidate readiness",
        &resumed_window,
        &public,
    );
    audio_b.require_routes(
        "B stays public during A's handoff",
        &continuous_window,
        &public,
    );
    for (case, owner, record, credential) in [
        (&a, &owner_a, &record_a, &first.credential),
        (&b, &owner_b, &record_b, &second.credential),
    ] {
        let current = installed(&f, case.scene).await;
        assert!(std::sync::Arc::ptr_eq(owner, &current) && current.published());
        assert_eq!(
            current.presence_role(case.scene.connections[1]),
            Some("observer")
        );
        counts.counts(record).verify_rust();
        let journal = original(&f, credential, case.scene.handoff);
        assert_eq!(&journal.record_id, record);
        assert_eq!(journal.state, OperationState::Completed);
        assert_eq!(journal.effects.len(), 1);
        assert_eq!(journal.effects[0].attempt, 1);
    }
    println!(
        "sibling-session-receipt {}",
        json!({
        "conversation":a.room, "session_a":a.scene.session,"session_b":b.scene.session,
        "owner_a":owner_a.incarnation(),"owner_b":owner_b.incarnation(),"record_a":record_a,
        "record_b":record_b,"pending_candidate_audio_refusals":counts.counts(&record_a).missing_candidate_audio,
        "a_private_during_b":audio_a.receipt("waiting", &pending_window),
        "b_public_while_a_waits":audio_b.receipt("independent", &completed_window),
        "a_public_after_resume":audio_a.receipt("resumed", &resumed_window),
        "b_public_during_a":audio_b.receipt("continuous", &continuous_window)})
    );
    first.owner.shutdown().await.unwrap();
    second.owner.shutdown().await.unwrap();
    first.incoming_control.shutdown().await.unwrap();
    second.incoming_control.shutdown().await.unwrap();
    first.programme.shutdown().await;
    second.programme.shutdown().await;
    f.server.shutdown().await.unwrap();
}
