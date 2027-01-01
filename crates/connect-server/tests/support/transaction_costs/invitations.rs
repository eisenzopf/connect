//! TX-001 and TX-002: invite, reinvite, answer.
use super::*;

/// An invitation costs one append of two rows for any number of people. The
/// same request again costs nothing, before and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_invitation_is_one_append_and_its_replay_is_none() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let (second, third) = (person(&f, "second"), person(&f, "third"));
    let config = device(&f, &f.client.identity_id, 11);
    let host = connect(&config).await;
    let room = host
        .create_conversation(
            [&f.peer.identity_id, &second, &third]
                .iter()
                .map(|id| id.parse().unwrap())
                .collect(),
            ConversationPolicy::Persistent,
            mutation("room"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let mut guests = Vec::new();
    for identity in [&f.peer.identity_id, &second, &third] {
        guests.push(participant(&room, identity).await);
    }
    meter.calibrate(&f.server.store);
    let invite = async |room: &Conversation,
                        session: &str,
                        to: Vec<sdk::ParticipantId>,
                        intent: &str,
                        id: &str| {
        room.invite(
            session.parse().unwrap(),
            to,
            SessionMedium::Voice,
            intent.into(),
            capabilities(),
            mutation(id),
        )
        .await
    };
    let solo = meter
        .step(
            "TX-001/JRN-002 solo invitation",
            &[2],
            invite(&room, "alone", vec![], "note", "solo"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let first = vec![guests[0].clone()];
    let session = meter
        .step(
            "TX-001/JRN-001 invitation of one person",
            &[2],
            invite(&room, "call", first.clone(), "sales", "first"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    // Only an accepted call takes more people.
    let topology = solo.refresh(options()).await.unwrap().topology_revision;
    let more = async |session: &sdk::Session| {
        session
            .invite_participants(
                NonEmpty {
                    first: guests[1].clone(),
                    rest: vec![guests[2].clone()],
                },
                SessionMedium::Voice,
                "note".into(),
                capabilities(),
                topology,
                mutation("more"),
            )
            .await
    };
    meter
        .step(
            "TX-001/JRN-001 later invitation of two people",
            &[2],
            async { ok(more(&solo).await) },
        )
        .await;
    let before = session.refresh(options()).await.unwrap();

    meter
        .step(
            "TX-001 replay",
            &[],
            invite(&room, "call", first.clone(), "sales", "first"),
        )
        .await
        .unwrap();
    meter
        .step("TX-001 replay of the later invitation", &[], more(&solo))
        .await
        .unwrap();
    refused(
        meter
            .step(
                "TX-001 same operation, other intent",
                &[],
                invite(&room, "call", first.clone(), "support", "first"),
            )
            .await,
    );

    host.close(options()).await.unwrap();
    let f = restart(f).await;
    let host = connect(&config).await;
    let room = host.conversation_by_id(room.id().clone());
    let session = room.session_by_id(session.id().clone());
    // The first read may load the Conversation.
    let after = session.refresh(options()).await.unwrap();
    assert_eq!(after.intent, before.intent);
    meter
        .step(
            "TX-001 replay after a restart",
            &[],
            invite(&room, "call", first.clone(), "sales", "first"),
        )
        .await
        .unwrap();

    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let issuer = f.server.store.authenticate(&config.credential).unwrap();
    f.server
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::RevokeCredential {
                operation_id: "revoke-issuer".into(),
                credential_id: issuer.credential_id,
            },
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let again = meter
        .step(
            "TX-001 replay by a revoked person",
            &[],
            invite(&room, "call", first, "sales", "first"),
        )
        .await;
    assert!(
        again.is_err(),
        "a revoked credential replayed its invitation"
    );
    f.server.shutdown().await.unwrap();
}

async fn accept(
    session: &sdk::Session,
    topology: sdk::TopologyRevision,
    id: &str,
) -> sdk::Result<()> {
    session
        .accept(capabilities(), topology, mutation(id))
        .await?
        .wait(options())
        .await
        .map(drop)
}

/// One answer wins. The other device of the same person, a late cancel and a
/// late accept change nothing and write nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_answer_to_an_invitation_is_one_append_and_the_loser_writes_nothing() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let missing = person(&f, "missing");
    let host_config = device(&f, &f.client.identity_id, 21);
    let phone_config = device(&f, &f.peer.identity_id, 22);
    let laptop = device(&f, &f.peer.identity_id, 23);
    let (host, phone, laptop) = (
        connect(&host_config).await,
        connect(&phone_config).await,
        connect(&laptop).await,
    );
    let room = host
        .create_conversation(
            vec![
                f.peer.identity_id.parse().unwrap(),
                missing.parse().unwrap(),
            ],
            ConversationPolicy::Persistent,
            mutation("answers"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let guest = participant(&room, &f.peer.identity_id).await;
    let absent = participant(&room, &missing).await;
    let invite = async |name: &str, to: Vec<sdk::ParticipantId>| {
        let session = room
            .invite(
                name.parse().unwrap(),
                to,
                SessionMedium::Voice,
                "conference".into(),
                capabilities(),
                mutation(&format!("{name}-invite")),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        let now = session.refresh(options()).await.unwrap();
        (session, now.topology_revision)
    };
    let seen_by = |client: &Client, session: &sdk::Session| {
        client
            .conversation_by_id(room.id().clone())
            .session_by_id(session.id().clone())
    };
    meter.calibrate(&f.server.store);

    // Both devices of the guest answer at once while another person is missing.
    let (session, topology) = invite("both-devices", vec![guest.clone(), absent]).await;
    let (on_phone, on_laptop) = (seen_by(&phone, &session), seen_by(&laptop, &session));
    let (a, b) = meter
        .step("TX-002/JRN-003 two devices accept at once", &[2], async {
            tokio::join!(
                accept(&on_phone, topology, "phone-accept"),
                accept(&on_laptop, topology, "laptop-accept")
            )
        })
        .await;
    assert!(
        a.is_ok() != b.is_ok(),
        "exactly one answer wins: {a:?} {b:?}"
    );
    let answered = session.refresh(options()).await.unwrap();
    eprintln!("after both devices {answered:?}");
    assert_ne!(answered.state, "active", "a person is still missing");
    let (winner, id) = if a.is_ok() {
        (&on_phone, "phone-accept")
    } else {
        (&on_laptop, "laptop-accept")
    };
    meter
        .step(
            "TX-002 replay of an accept",
            &[],
            accept(winner, topology, id),
        )
        .await
        .unwrap();
    let after = session.refresh(options()).await.unwrap();
    assert_eq!(
        (after.state, after.revision),
        (answered.state, answered.revision)
    );

    // Accept first: the cancel comes too late.
    let (session, topology) = invite("accept-first", vec![guest.clone()]).await;
    let receiving = seen_by(&phone, &session);
    let uninvited = meter
        .step(
            "TX-002 refusal of an answer by somebody who was not asked",
            &[],
            accept(&session, topology, "host-accept"),
        )
        .await;
    assert!(uninvited.is_err(), "the caller answered for the guest");
    meter
        .step(
            "TX-002/JRN-003 accept",
            &[2],
            accept(&receiving, topology, "early-accept"),
        )
        .await
        .unwrap();
    let cancel = async |session: &sdk::Session, id: &str| {
        session
            .cancel_invitation(487, "changed my mind".into(), topology, mutation(id))
            .await?
            .wait(options())
            .await
            .map(drop)
    };
    refused(
        meter
            .step(
                "TX-002 cancel after the accept",
                &[],
                cancel(&session, "late-cancel"),
            )
            .await,
    );
    assert_eq!(session.refresh(options()).await.unwrap().state, "accepted");

    // Cancel first: the accept comes too late.
    let (session, topology_2) = invite("cancel-first", vec![guest.clone()]).await;
    assert_eq!(topology_2, topology);
    let receiving = seen_by(&phone, &session);
    meter
        .step(
            // An ended call publishes its record.
            "TX-002/JRN-003+JRN-062 cancel",
            &[2, 2],
            cancel(&session, "early-cancel"),
        )
        .await
        .unwrap();
    refused(
        meter
            .step(
                "TX-002 accept after the cancel",
                &[],
                accept(&receiving, topology, "late-accept"),
            )
            .await,
    );
    assert_eq!(session.refresh(options()).await.unwrap().state, "cancelled");

    let (session, topology) = invite("rejected", vec![guest]).await;
    let receiving = seen_by(&phone, &session);
    let reject = async || {
        receiving
            .reject(486, "busy".into(), topology, mutation("reject"))
            .await?
            .wait(options())
            .await
            .map(drop)
    };
    meter
        .step("TX-002/JRN-003+JRN-062 reject", &[2, 2], reject())
        .await
        .unwrap();
    meter
        .step(
            "TX-002 idle after a reject",
            &[],
            tokio::time::sleep(Duration::from_secs(2)),
        )
        .await;
    // The ended call has left the memory. Its answer is looked up.
    meter
        .step_reading("TX-002 replay of a reject", &[], 3, reject())
        .await
        .unwrap();
    assert_eq!(session.refresh(options()).await.unwrap().state, "rejected");

    phone.close(options()).await.unwrap();
    let f = restart(f).await;
    let phone = connect(&phone_config).await;
    let receiving = phone
        .conversation_by_id(room.id().clone())
        .session_by_id(session.id().clone());
    let again = async {
        receiving
            .reject(486, "busy".into(), topology, mutation("reject"))
            .await?
            .wait(options())
            .await
            .map(drop)
    };
    meter
        .step_reading("TX-002 replay of a reject after a restart", &[], 3, again)
        .await
        .unwrap();
    f.server.shutdown().await.unwrap();
}
