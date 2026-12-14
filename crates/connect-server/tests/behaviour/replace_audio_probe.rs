//! Diagnostic only. Capture the ordinary switch at its natural pace while
//! an established, independently decoded PCMU stream is already live.
use super::*;
use connect_client::canonical::{NativeDatagrams, NativeReplacementReadiness};
use connect_protocol::replacement_activation::{NativeActivationAudience, NativeSequenceCut};
use tokio::{
    sync::oneshot,
    time::{timeout, Instant},
};

#[path = "replace_audio_probe/track.rs"]
mod track;
use track::Track;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local signed audio timing diagnostic"]
async fn observe_a_continuous_endpoint_move() {
    timeout(Duration::from_secs(35), observe(false))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "explicit local signed audio timing diagnostic"]
async fn observe_a_continuous_candidate_move() {
    timeout(Duration::from_secs(35), observe(true))
        .await
        .unwrap();
}

async fn observe(candidate: bool) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let (reader, _) = host.device(&host.owner.identity_id, "span-reader", &[]);
    let (new, endpoint) = host.device(
        &host.owner.identity_id,
        "span-device",
        &["stream.subscribe"],
    );
    let (operator, _) = host.device(&host.owner.identity_id, "span-controller", REPLACE_OPS);
    let client = sdk::Client::connect(operator, TENANT.parse().unwrap())
        .await
        .unwrap();
    let mut status = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let pending_id = if candidate {
        Some(pending(&mut target, &call.cid).await)
    } else {
        None
    };
    let revision = topology_revision(&reader, &call.cid).await;
    let step = if candidate {
        command(&call.cid, "span-move", revision)
    } else {
        replace_command("span-move", &call.cid, revision, &endpoint)
    };
    let destination = if candidate {
        MoveTarget::Candidate(CANDIDATE.parse().unwrap())
    } else {
        MoveTarget::Endpoint(endpoint.parse().unwrap())
    };
    let start = Instant::now();
    let (stable, warmed) = oneshot::channel();
    let (stop, finished) = oneshot::channel();
    let stream = established(&mut call.remote, &mut call.old, stable, finished);
    let control = async {
        warmed.await.unwrap();
        let submit = Instant::now();
        let operation = client
            .conversation_by_id(call.cid.parse().unwrap())
            .session_by_id(SESSION.parse().unwrap())
            .connection_by_id(OLD.parse().unwrap())
            .replace_device(
                MoveInput {
                    video: None,
                    retain: REMOTE.parse().unwrap(),
                    target: destination,
                    expected_topology_revision: sdk::TopologyRevision::try_from(revision).unwrap(),
                },
                mutation(&step.operation_id),
            )
            .await
            .unwrap();
        let prepared = wait_preparing(&mut status, &step).await;
        if let Some(id) = pending_id {
            assert_retired(&mut target, &id, &call.cid).await;
            target.allocate(&step, &prepared).await.unwrap();
        } else {
            target
                .allocate_when_prepared(&mut status, &step, &prepared)
                .await;
        }
        target.begin_media(&step, &prepared).await;
        let proof = target.client.native_replacement_readiness().unwrap();
        let media = target.client.claim_native_datagrams().unwrap();
        let (decoded, reached) = oneshot::channel();
        let (done, tail) = oneshot::channel();
        let listen = successor(media, &proof, decoded, tail);
        let ready = async {
            let samples = reached.await.unwrap();
            assert_eq!(state_of(&status.status(&step).await.unwrap()), "preparing");
            let at = Instant::now();
            let ready = proof.with_decoded(samples, None).unwrap();
            target
                .client
                .confirm_native_replacement_ready(&ready)
                .await
                .unwrap();
            let ack = Instant::now();
            let result = operation.wait(request_options()).await.unwrap().value;
            let terminal = Instant::now();
            assert_eq!(result.binding.generation, 2);
            assert_eq!(result.connection.id().as_str(), target.connection_id());
            let original = status.status(&step).await.unwrap();
            assert_eq!(prepared.record_id, original.record_id);
            assert_eq!(state_of(&original), "completed");
            let b = proof
                .activation_from_completed(&serde_json::to_value(&original).unwrap())
                .unwrap();
            let NativeActivationAudience::Public { mut streams } = b.audience else {
                panic!("missing sequence cut")
            };
            assert_eq!(streams.len(), 1);
            eprintln!(
                "audio span candidate={candidate} submit={:?} ready={:?} ack={:?} terminal={:?}",
                submit - start,
                at - start,
                ack - start,
                terminal - start
            );
            eprintln!(
                "activation candidate_grants={:?} original_grants={:?}",
                host.server()
                    .service
                    .native_audio_pair_for_test(&target.connection_id(), REMOTE),
                host.server()
                    .service
                    .native_audio_pair_for_test(OLD, REMOTE)
            );
            done.send(()).unwrap();
            (streams.pop().unwrap(), at, terminal)
        };
        let ((cut, ready, terminal), after) = tokio::join!(ready, listen);
        stop.send(()).unwrap();
        (submit, ready, terminal, cut, after)
    };
    let ((old, reverse), (submit, ready, terminal, cut, after)) = tokio::join!(stream, control);
    let finish = Instant::now();
    eprintln!(
        "after tail candidate_grants={:?} original_grants={:?}",
        host.server()
            .service
            .native_audio_pair_for_test(&target.connection_id(), REMOTE),
        host.server()
            .service
            .native_audio_pair_for_test(OLD, REMOTE)
    );
    track::report(start, submit, ready, terminal, finish, &old, &after, &cut);
    reverse.require_return(ready, terminal, finish);
    client.close(request_options()).await.unwrap();
    let _ = target.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

async fn established(
    remote: &mut Party,
    old: &mut Party,
    stable: oneshot::Sender<()>,
    mut done: oneshot::Receiver<()>,
) -> (Track, Track) {
    let mut media = old.client.claim_native_datagrams().unwrap();
    let mut incoming = remote.client.claim_native_datagrams().unwrap();
    let mut tick = track::tick();
    let mut stable = Some(stable);
    let mut observed = Track::default();
    let mut reverse = Track::default();
    let mut sent = 0;
    loop {
        tokio::select! {
            _ = &mut done => break,
            _ = tick.tick() => {
                track::send_remote(remote);
                sent+=1;
            },
            bytes = media.receive() => {
                if observed.record(&bytes.unwrap(),old.handle,32) && observed.len()==10 {
                    stable.take().unwrap().send(()).unwrap();
                }
            },
            bytes = incoming.receive() => {
                reverse.record(&bytes.unwrap(),remote.handle,8);
            }
        }
    }
    eprintln!(
        "retained sent={sent} return decoded={} last_to_end={:?}",
        reverse.len(),
        reverse.age()
    );
    (observed, reverse)
}

async fn successor(
    mut media: NativeDatagrams,
    proof: &NativeReplacementReadiness,
    decoded: oneshot::Sender<u64>,
    mut terminal: oneshot::Receiver<()>,
) -> Track {
    let mut tick = track::tick();
    let mut sequence = 1;
    let mut decoded = Some(decoded);
    let mut observed = Track::default();
    let mut complete = false;
    let tail = tokio::time::sleep(Duration::from_secs(35));
    tokio::pin!(tail);
    loop {
        tokio::select! {
            _ = &mut terminal, if !complete => {
                // Observe a full tail even after ten good frames. A short
                // burst must not hide a subsequent stopped receiver.
                complete=true;
                tail.as_mut().reset(Instant::now()+Duration::from_millis(1200));
            },
            _ = &mut tail => break,
            _ = tick.tick() => {
                sequence+=1;
                track::send_target(&media,proof,sequence);
            },
            bytes = media.receive() => {
                if observed.record(&bytes.unwrap(),proof.audio().stream_local_id,32) && observed.len()==3 {
                    decoded.take().unwrap().send(3*160).unwrap();
                }
            }
        }
    }
    observed
}
