//! A handoff, a private talk and its return are saved, but the roster that
//! shows the change never reaches the Store. Whoever the change took out must
//! not hear or be heard, whatever became of the others.
use super::preparation::chain::prepare;
use super::*;
use connect_client::canonical::PreparedHandoffNativeAudio;
use connect_protocol::transitions::{OutgoingDisposition, RoleScope};
use rvoip_uctp::substrate::{pack_rtp_datagram, unpack_rtp_datagram, RtpDatagram, RtpMediaPayload};

enum Voice {
    Device(Peer),
    Prepared(PreparedHandoffNativeAudio),
}

impl Voice {
    /// A device whose connection was ended cannot speak, and that is allowed.
    fn speak(&mut self, index: usize, pcmu: &[u8]) {
        match self {
            Self::Prepared(audio) => drop(audio.send_pcmu(pcmu)),
            Self::Device(peer) => {
                peer.sequence += 1;
                let packet = pack_rtp_datagram(&RtpDatagram {
                    flags: 0,
                    stream_local_id: peer.handle,
                    seq: peer.sequence,
                    rtp: RtpMediaPayload {
                        payload: pcmu.to_vec().into(),
                        payload_type: 0,
                        sequence_number: peer.sequence as u16,
                        timestamp: (peer.clock.elapsed().as_micros() * 8 / 1000) as u32,
                        ssrc: audio_probe_ssrc(index),
                    },
                })
                .unwrap();
                let _ = peer.client.send_native_media_datagram(&packet);
            }
        }
    }

    /// `None` once the connection is gone.
    async fn hear(&mut self) -> Option<Vec<u8>> {
        match self {
            Self::Prepared(audio) => audio.receive_pcmu().await.ok(),
            Self::Device(peer) => {
                let bytes = peer.client.receive_native_media_datagram().await.ok()?;
                Some(unpack_rtp_datagram(&bytes).unwrap().rtp.payload.to_vec())
            }
        }
    }

    async fn close(self) {
        match self {
            Self::Prepared(audio) => drop(audio.shutdown().await),
            Self::Device(peer) => drop(peer.client.shutdown().await),
        }
    }
}

/// One source speaks for two seconds. How many of its packets reached whom?
async fn heard(voices: &mut [Voice], source: usize) -> Vec<usize> {
    use futures_util::FutureExt;
    let pcmu = (0..160)
        .map(|i| if i % 16 < 8 { 0x80 } else { 0x00 })
        .collect::<Vec<u8>>();
    let mut counts = vec![0; voices.len()];
    let mut gone = vec![false; voices.len()];
    let start = tokio::time::Instant::now();
    let speaking = start + Duration::from_secs(2);
    // Its last packets must not be counted for the next source.
    let until = speaking + Duration::from_millis(500);
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let event = {
            let mut receives = voices
                .iter_mut()
                .enumerate()
                .filter(|(i, _)| !gone[*i])
                .map(|(i, voice)| async move { (i, voice.hear().await) }.boxed_local())
                .collect::<Vec<_>>();
            receives.push(std::future::pending().boxed_local());
            tokio::select! {
                _ = tokio::time::sleep_until(until) => break,
                _ = tick.tick() => None,
                (packet, _, _) = select_all(receives) => Some(packet),
            }
        };
        match event {
            None if tokio::time::Instant::now() < speaking => voices[source].speak(source, &pcmu),
            None => (),
            Some((receiver, None)) => gone[receiver] = true,
            Some((receiver, Some(bytes))) => {
                if bytes.iter().any(|b| !matches!(*b, 0xff | 0x7f)) {
                    counts[receiver] += 1;
                }
            }
        }
    }
    eprintln!("lost roster: source={source} heard={counts:?} gone={gone:?}");
    counts
}

/// The call before the fault: these routes sound and no others do.
async fn sounds(voices: &mut [Voice], routes: &[&[usize]]) {
    for (source, allowed) in routes.iter().enumerate() {
        for (receiver, count) in heard(voices, source).await.into_iter().enumerate() {
            assert_eq!(
                count > 10,
                allowed.contains(&receiver),
                "source {source} to {receiver}: {count} packets"
            );
        }
    }
}

/// The physical cut comes shortly after the command. Wait for it, then hold
/// every forbidden route to strict silence, twice.
async fn silent(voices: &mut [Voice], first: (usize, usize), forbidden: &[(usize, usize)]) {
    let mut left = 8;
    while heard(voices, first.0).await[first.1] != 0 {
        left -= 1;
        assert!(left > 0, "{} is still heard by {}", first.0, first.1);
    }
    for _ in 0..2 {
        for source in 0..voices.len() {
            let counts = heard(voices, source).await;
            for (_, receiver) in forbidden.iter().filter(|(from, _)| *from == source) {
                assert_eq!(counts[*receiver], 0, "source {source} to {receiver}");
            }
        }
    }
}

/// Arming twice is refused, so this fails if the roster was never lost.
fn assert_lost(f: &Fixture) {
    f.server.store.lose_next_runtime_roster_for_test();
}

async fn close(f: Fixture, voices: Vec<Voice>) -> anyhow::Result<()> {
    for voice in voices {
        voice.close().await;
    }
    f.server.shutdown().await
}

/// The first handoff leaves an observer behind. The second one makes another.
/// Its roster is lost: neither observer hears anything, and the new agent is
/// not let in on a change that nobody can show.
#[tokio::test]
async fn a_lost_second_handoff_silences_both_observers() {
    const REMOTE: usize = 0;
    const OWNER: usize = 1;
    const AI: usize = 2;
    const HUMAN: usize = 3;
    let codecs::Running {
        f,
        clients,
        cid,
        sh,
        th,
    } = codecs::setup().await;
    let mut peers = original_pair(&f, clients, &cid, sh, th).await;
    probe(&mut peers, RA, &[PA], "lost-handoff-original").await;
    probe(&mut peers, PA, &[RA], "lost-handoff-original-reverse").await;
    session_activation::observed(&f, &cid, &["codec-source", "codec-target"], "active").await;
    let mut targets = Vec::new();
    for (index, name, kind) in [
        (261, "lost-ai", IdentityKind::Ai),
        (262, "lost-human", IdentityKind::Human),
    ] {
        let peer = enroll_kind(
            &f,
            &mut peers[PA].client,
            &cid,
            name,
            index,
            false,
            true,
            kind,
        )
        .await;
        targets.push(peer);
    }
    // Who hands over, in order: identity, participant, connection.
    let mut line = vec![(
        peers[PA].identity.clone(),
        peers[PA].participant.clone(),
        peers[PA].id.clone(),
    )];
    line.extend(
        targets
            .iter()
            .map(|p| (p.identity.clone(), p.participant.clone(), p.id.clone())),
    );
    let mut voices = peers.into_iter().map(Voice::Device).collect::<Vec<_>>();
    let mut policies = Vec::new();
    for (peer, operation) in targets
        .into_iter()
        .zip(["prepare-lost-ai", "prepare-lost-human"])
    {
        let audio = prepare(peer, &cid, operation).await;
        policies.push(audio.policy_record_id().to_string());
        voices.push(Voice::Prepared(audio));
    }
    // A handoff waits until its target was heard, and that reaches nobody.
    sounds(&mut voices, &[&[OWNER], &[REMOTE], &[], &[]]).await;
    for (index, policy) in policies.into_iter().enumerate() {
        let (identity, source, connection) = line[index].clone();
        let (_, target, candidate) = line[index + 1].clone();
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.handoff".into());
        let expires = chrono::Utc::now().timestamp() + 600;
        let key = f.server.store.issue(&identity, scope, expires).unwrap();
        let mut cfg = canonical_http_config(&f);
        cfg.credential = key.token.clone();
        let mut controller = CanonicalHttpClient::open(cfg).await.unwrap();
        let command = TransitionCommand {
            operation_id: format!("lost-handoff-{index}"),
            conversation_id: cid.clone(),
            session_id: "native-session".into(),
            connection_id: Some(connection),
            expected_revision: revision(&f),
            intent: TransitionIntent::Handoff {
                source_participant: source,
                target_participant: target,
                retained_connid: "codec-source".into(),
                candidate_connid: Some(candidate),
                outgoing: OutgoingDisposition::Observe,
                role_scope: RoleScope::Session,
                expected_conversation_revision: None,
            },
            payload_extensions: [("policy_ref".into(), json!(policy))].into(),
        };
        if index == 0 {
            controller.transition(command.clone()).await.unwrap();
            wait_state(&f, &key.id, &command.operation_id, true).await;
            sounds(&mut voices, &[&[OWNER, AI], &[], &[REMOTE, OWNER], &[]]).await;
        } else {
            f.server.store.lose_next_runtime_roster_for_test();
            let answer = controller.transition(command).await;
            eprintln!("lost handoff answer: {answer:?}");
        }
    }
    let everybody = [REMOTE, OWNER, AI, HUMAN];
    let forbidden = everybody
        .into_iter()
        .flat_map(|source| everybody.map(|receiver| (source, receiver)))
        .collect::<Vec<_>>();
    silent(&mut voices, (REMOTE, AI), &forbidden).await;
    assert_lost(&f);
    // The switch happened, but its result was never settled. Shutdown has to
    // say so, as it does for every other handoff that ends like this.
    assert_eq!(
        close(f, voices).await.unwrap_err().to_string(),
        "Canonical shutdown failed: canonical runtime retirement; public Session failure: None"
    );
}

struct Talk {
    f: Fixture,
    cid: String,
    peers: Vec<Peer>,
    ready: Ready,
}

async fn talk(name: &str) -> Talk {
    let codecs::Running {
        f,
        clients,
        cid,
        sh,
        th,
    } = codecs::setup().await;
    let mut peers = original_pair(&f, clients, &cid, sh, th).await;
    let candidate = enroll(&f, &mut peers[PA].client, &cid, name, 263, false).await;
    peers.push(candidate);
    probe(&mut peers, RA, &[PA], "lost-talk-original").await;
    probe(&mut peers, PA, &[RA], "lost-talk-original-reverse").await;
    let (identity, participant, connection) = (
        peers[PA].identity.clone(),
        peers[PA].participant.clone(),
        peers[PA].id.clone(),
    );
    let retained = peers[RA].id.clone();
    let ready = prepare_connection_request(
        &f,
        &mut peers,
        &cid,
        name,
        &identity,
        &participant,
        &connection,
        &retained,
        CA,
    )
    .await;
    Talk {
        f,
        cid,
        peers,
        ready,
    }
}

/// The customer waits outside. Losing the roster must not let them back in.
#[tokio::test]
async fn a_lost_private_talk_keeps_the_customer_out() {
    let Talk {
        f,
        peers,
        mut ready,
        ..
    } = talk("lost-talk-start").await;
    let mut voices = peers.into_iter().map(Voice::Device).collect::<Vec<_>>();
    f.server.store.lose_next_runtime_roster_for_test();
    let answer = ready.controller.transition(ready.command).await;
    eprintln!("lost private talk answer: {answer:?}");
    silent(
        &mut voices,
        (PA, RA),
        &[(PA, RA), (CA, RA), (RA, PA), (RA, CA)],
    )
    .await;
    assert_lost(&f);
    close(f, voices).await.unwrap();
}

/// The consultant leaves when the customer comes back. Losing the roster must
/// not keep the consultant in the call.
#[tokio::test]
async fn a_lost_return_keeps_the_consultant_out() {
    let Talk {
        f,
        cid,
        peers,
        mut ready,
    } = talk("lost-talk-return").await;
    ready
        .controller
        .transition(ready.command.clone())
        .await
        .unwrap();
    let mut voices = peers.into_iter().map(Voice::Device).collect::<Vec<_>>();
    // The talk completes only when both of them were really heard.
    sounds(&mut voices, &[&[], &[CA], &[PA]]).await;
    wait_state(&f, &ready.key.id, &ready.command.operation_id, true).await;
    let command = TransitionCommand {
        operation_id: "return-lost-talk".into(),
        conversation_id: cid,
        expected_revision: revision(&f),
        intent: TransitionIntent::ConsultReturn {
            consultation_record_id: ready.record,
            retained_connid: "codec-source".into(),
        },
        ..ready.command
    };
    f.server.store.lose_next_runtime_roster_for_test();
    let answer = ready.controller.transition(command).await;
    eprintln!("lost return answer: {answer:?}");
    silent(
        &mut voices,
        (PA, CA),
        &[(PA, CA), (RA, CA), (CA, PA), (CA, RA)],
    )
    .await;
    assert_lost(&f);
    close(f, voices).await.unwrap();
}
