//! One person of a call renews with a credential for signals only. They lose
//! the sound in both directions and keep their connection and its signals.
//! Nobody else may notice, and whoever joins afterwards is heard as usual.
use super::*;
use connect_client::canonical::PublicNativeAudio;

const TICK: Duration = Duration::from_millis(20);

struct Person {
    config: CanonicalClientConfig,
    participant: String,
    name: &'static str,
}

fn frame_of(frame: &[u8], tone: u8) -> bool {
    // The first samples of a new sound may be a ramp.
    frame.len() == 160 && frame[20..].iter().all(|sample| *sample == tone)
}

/// `from` speaks for a second. Which of `to` hear it?
async fn heard(
    from: &mut PublicNativeAudio,
    tone: u8,
    to: &mut [&mut PublicNativeAudio],
) -> Vec<bool> {
    let mut heard = vec![false; to.len()];
    for _ in 0..50 {
        from.send_pcmu(&[tone; 160]).unwrap();
        let tick = tokio::time::Instant::now() + TICK;
        for (index, listener) in to.iter_mut().enumerate() {
            while let Ok(frame) =
                tokio::time::timeout(Duration::from_millis(1), listener.receive_pcmu()).await
            {
                heard[index] |= frame_of(&frame.unwrap(), tone);
            }
        }
        tokio::time::sleep_until(tick).await;
    }
    heard
}

async fn select(audio: &mut PublicNativeAudio, operation: &str, names: &[&str]) {
    let revision = audio.stream_revision();
    let sources = names
        .iter()
        .map(|name| serde_json::from_value(json!({"strm_id":format!("{name}-voice")})).unwrap())
        .collect();
    audio
        .subscribe_audio(operation, revision, sources)
        .await
        .unwrap_or_else(|error| panic!("{operation}: {error:?}"));
}

async fn accept(f: &Fixture, cid: &str, person: &Person) {
    let revision = session_beside(f).await.topology_revision;
    let mut client = CanonicalClient::open(person.config.clone()).await.unwrap();
    client
        .session_command(Request {
            operation_id: format!("{}-accepts", person.name),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision),
            action: Action::Accept {
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    client.close();
}

/// Wait until the call knows these pairs in both directions, and nothing of
/// Alice with any of the others.
async fn wait_pairs(f: &Fixture, known: &[(&str, &str)], others: &[&str]) {
    let pair = |a: &str, b: &str| {
        let (there, back) = f.server.service.native_audio_pair_for_test(a, b).unwrap();
        (there.is_some(), back.is_some())
    };
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let now: Vec<_> = known.iter().map(|(a, b)| (*a, *b, pair(a, b))).collect();
        let alice: Vec<_> = others.iter().map(|o| (*o, pair("alice", o))).collect();
        if now.iter().all(|(_, _, both)| *both == (true, true))
            && alice.iter().all(|(_, both)| *both == (false, false))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "the call does not know who hears whom: {now:?}, with alice {alice:?}"
        );
        tokio::time::sleep(TICK).await;
    }
}

async fn connect(cid: &str, person: &Person) -> PublicNativeAudio {
    dtmf::owned(
        person.config.clone(),
        cid,
        person.name,
        &format!("{}-offers", person.name),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_member_left_with_signals_only_changes_nothing_for_the_others() {
    let f = Fixture::with_native_dtmf_scope("EdDSA", 12).await;
    ready_endpoint(&f).await;
    let admin = f.server.store.authenticate(&f.admin).unwrap().credential_id;
    let mut identities = vec![f.client.identity_id.clone(), f.peer.identity_id.clone()];
    for name in ["carol", "dave"] {
        let ProvisioningOutcome::Identity { identity_id, .. } = f
            .server
            .store
            .execute_provisioning(
                &admin,
                ProvisioningCommand::Identity {
                    operation_id: format!("signals-only-{name}"),
                    alias: format!("signals-only-{name}"),
                    kind: IdentityKind::Human,
                    display_name: Some(name.into()),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        identities.push(identity_id);
    }
    let mut manager = CanonicalClient::open(f.client.clone()).await.unwrap();
    let mut input =
        connect_client::conversations::CreateRequest::persistent(identities[1..].to_vec());
    input.tenant_id = Some("tnt_default".into());
    let room = manager
        .create_conversation("signals-only-room", input)
        .await
        .unwrap();
    let cid = room.id.clone();
    let mut scope = dtmf::signal_scope();
    scope
        .operations
        .extend(["stream.subscribe".into(), "stream.unsubscribe".into()]);
    // Bob starts the call. Alice is the one who keeps only signals.
    let people: Vec<Person> = ["bob", "alice", "carol", "dave"]
        .into_iter()
        .zip(&identities)
        .enumerate()
        .map(|(index, (name, identity))| Person {
            config: if index == 0 {
                f.client.clone()
            } else {
                party_with_scope(
                    &f,
                    identity,
                    700 + index,
                    vec!["audio".into()],
                    scope.clone(),
                )
            },
            participant: room
                .participants
                .iter()
                .find(|p| &p.identity_id == identity)
                .unwrap()
                .participant_id
                .clone(),
            name,
        })
        .collect();
    manager
        .session_command(Request {
            operation_id: "signals-only-invite".into(),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: people[1..].iter().map(|p| p.participant.clone()).collect(),
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        })
        .await
        .unwrap();
    accept(&f, &cid, &people[1]).await;
    accept(&f, &cid, &people[2]).await;
    let mut bob = connect(&cid, &people[0]).await;
    let mut alice = connect(&cid, &people[1]).await;
    let mut carol = connect(&cid, &people[2]).await;
    select(&mut bob, "bob-hears", &["alice"]).await;
    select(&mut alice, "alice-hears", &["bob", "carol"]).await;
    select(&mut carol, "carol-hears", &["bob", "alice"]).await;
    assert_eq!(
        heard(&mut bob, 0x41, &mut [&mut alice, &mut carol]).await,
        [true, true]
    );
    assert_eq!(
        heard(&mut alice, 0x42, &mut [&mut bob, &mut carol]).await,
        [true, true]
    );
    assert_eq!(
        heard(&mut carol, 0x43, &mut [&mut bob, &mut alice]).await,
        [false, true]
    );

    let signals = f
        .server
        .store
        .issue(
            &people[1].config.identity_id,
            Scope {
                operations: vec!["dtmf.send".into(), "dtmf.receive".into()],
                recipients: vec!["*".into()],
            },
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    dtmf::bind_fixture_successor(&f, &people[1].config, &signals.id, "alice-signals-only");
    // Bob speaks on while Alice renews. Carol hears him without a gap.
    let speaking = async {
        let mut last = tokio::time::Instant::now();
        let mut longest = Duration::ZERO;
        let mut frames = 0;
        for _ in 0..100 {
            bob.send_pcmu(&[0x44; 160]).unwrap();
            let tick = tokio::time::Instant::now() + TICK;
            while let Ok(frame) = tokio::time::timeout_at(tick, carol.receive_pcmu()).await {
                if frame_of(&frame.unwrap(), 0x44) {
                    longest = longest.max(last.elapsed());
                    last = tokio::time::Instant::now();
                    frames += 1;
                }
            }
        }
        (frames, longest.max(last.elapsed()))
    };
    let (renewed, (frames, longest)) =
        tokio::join!(alice.refresh_credential(signals.token.clone()), speaking);
    renewed.unwrap();
    assert!(
        frames >= 80 && longest < Duration::from_millis(400),
        "carol heard {frames} of 100 frames, longest gap {longest:?}"
    );

    // Alice is silent and hears nobody. Her connection stays, with its signals.
    // What the server sent her before the renewal may still wait in her queue.
    while tokio::time::timeout(Duration::from_millis(50), alice.receive_pcmu())
        .await
        .is_ok()
    {}
    assert_eq!(
        heard(&mut alice, 0x45, &mut [&mut bob, &mut carol]).await,
        [false, false]
    );
    assert_eq!(
        heard(&mut bob, 0x46, &mut [&mut alice, &mut carol]).await,
        [false, true]
    );
    assert_eq!(
        heard(&mut carol, 0x47, &mut [&mut bob, &mut alice]).await,
        [false, false]
    );
    wait_slots(&f, 3).await;
    let revision = alice.stream_revision();
    alice
        .send_dtmf("alice-still-signals", Some(revision), "5#", 100, "info")
        .await
        .unwrap();
    let tone = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = bob.receive_signaling().await.unwrap();
            if frame.kind() == "dtmf.received" {
                break frame;
            }
        }
    })
    .await
    .expect("alice's tone did not arrive");
    assert_eq!(tone.original()["operation_id"], "alice-still-signals");
    assert_eq!(tone.original()["payload"]["digits"], "5#");

    // Bob chooses Carol only now. Both of them still name Alice in what they
    // chose, and that must not keep the call from knowing their new route.
    select(&mut bob, "bob-hears-carol", &["carol"]).await;
    assert_eq!(
        heard(&mut carol, 0x4d, &mut [&mut bob, &mut alice]).await,
        [true, false]
    );
    wait_pairs(&f, &[("bob", "carol")], &["bob", "carol"]).await;

    // Dave joins after that. Everybody with the right to sound hears him.
    accept(&f, &cid, &people[3]).await;
    let mut dave = connect(&cid, &people[3]).await;
    select(&mut dave, "dave-hears", &["bob", "carol"]).await;
    select(&mut bob, "bob-hears-dave", &["dave"]).await;
    select(&mut carol, "carol-hears-dave", &["dave"]).await;
    assert_eq!(
        heard(&mut dave, 0x48, &mut [&mut bob, &mut carol, &mut alice]).await,
        [true, true, false]
    );
    assert_eq!(
        heard(&mut bob, 0x49, &mut [&mut carol, &mut dave, &mut alice]).await,
        [true, true, false]
    );
    assert_eq!(
        heard(&mut carol, 0x4a, &mut [&mut bob, &mut dave, &mut alice]).await,
        [true, true, false]
    );
    // The call itself knows who hears whom, which later moves and handoffs
    // start from: the others in both directions, and nothing of Alice.
    wait_pairs(
        &f,
        &[("bob", "carol"), ("bob", "dave"), ("carol", "dave")],
        &["bob", "carol", "dave"],
    )
    .await;

    // A role change of Alice reaches the call, and gives her no sound.
    // The engine has no role of its own for a speaker and keeps it as custom.
    for (role, kept) in [("observer", "observer"), ("speaker", "custom")] {
        let revision = session_beside(&f).await.topology_revision;
        manager
            .session_command(Request {
                operation_id: format!("alice-becomes-{role}"),
                conversation_id: cid.clone(),
                session_id: "native-session".into(),
                by_participant: None,
                expected_revision: Some(revision),
                action: Action::Role {
                    participant_id: people[1].participant.clone(),
                    role: role.into(),
                },
            })
            .await
            .unwrap();
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let observed = f
                .server
                .service
                .canonical_session_role_for_test("native-session", &people[1].participant)
                .unwrap();
            let observed = observed.map(|role| format!("{role:?}").to_lowercase());
            if observed.as_deref().is_some_and(|now| now.contains(kept)) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "{role} not applied: {observed:?}"
            );
            tokio::time::sleep(TICK).await;
        }
    }
    assert_eq!(
        heard(&mut alice, 0x4b, &mut [&mut bob, &mut dave]).await,
        [false, false]
    );
    assert_eq!(
        heard(&mut bob, 0x4c, &mut [&mut alice, &mut carol]).await,
        [false, true]
    );

    // Alice renews with all her rights again.
    let full = f
        .server
        .store
        .issue(
            &people[1].config.identity_id,
            scope.clone(),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    dtmf::bind_fixture_successor(&f, &people[1].config, &full.id, "alice-full-again");
    alice.refresh_credential(full.token.clone()).await.unwrap();
    // Her sound comes back by itself. Nobody has to choose again.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let from_alice = heard(&mut alice, 0x4e, &mut [&mut bob, &mut carol]).await;
        let to_alice = heard(&mut bob, 0x4f, &mut [&mut alice, &mut carol]).await;
        if from_alice == [true, true] && to_alice == [true, true] {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "alice is heard by {from_alice:?}, bob by {to_alice:?}"
        );
    }
    for audio in [&alice, &bob, &carol, &dave] {
        audio.close();
    }
    manager.close();
    f.server.shutdown().await.unwrap();
}
