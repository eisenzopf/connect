//! Follow one authenticated PCMU waveform across the signed activation
//! boundary. The old listener retires at the cut, before the terminal reply.
use super::*;
use connect_client::canonical::NativeDatagrams;
use connect_protocol::replacement_activation::{NativeActivationAudience, NativeSequenceCut};
use tokio::sync::oneshot;
#[path = "track.rs"]
mod track;
pub(super) use track::Successor;
use track::Track;

pub struct Continuity {
    /// Public frames since submission spanning both sides of the cut.
    /// Excludes warm-up, private preparation and the independent tail.
    pub heard: usize,
    pub max_gap: Duration,
}

pub struct Span {
    start: Option<oneshot::Sender<(NativeDatagrams, NativeReplacementReadiness, u32)>>,
    decoded: oneshot::Receiver<u64>,
    ready: Option<Instant>,
    acknowledged: Option<Instant>,
    ending: Option<oneshot::Sender<()>>,
    terminal: Option<Instant>,
}

impl Span {
    pub async fn decode_private_audio(&mut self, target: &mut Target) {
        let proof = target.readiness.clone().expect("media phase begun");
        let reader = target.client.claim_native_datagrams().unwrap();
        assert!(self
            .start
            .take()
            .unwrap()
            .send((reader, proof.clone(), target.sequence))
            .is_ok());
        let samples = tokio::time::timeout(Duration::from_secs(8), &mut self.decoded)
            .await
            .expect("private preparation audio never decoded")
            .unwrap();
        target.ready = Some(proof.with_decoded(samples, None).unwrap());
    }

    pub async fn confirm_ready(&mut self, target: &mut Target) {
        self.ready = Some(Instant::now());
        target.confirm_ready().await.unwrap();
        self.acknowledged = Some(Instant::now());
    }

    /// Mark the observed terminal reply before later status or replay work.
    pub fn terminal(&mut self) -> Instant {
        let now = Instant::now();
        self.terminal = Some(now);
        self.ending.take().unwrap().send(()).unwrap();
        now
    }
}

/// Begin the measurement only once the old stream has reached steady state.
/// Control still drives its own real client and never waits for a minimum
/// number of old frames after submission.
pub async fn while_moving<T>(
    remote: &mut Party,
    old: &mut Party,
    target: &mut Target,
    operation: impl AsyncFnOnce(&mut Target, &mut Span) -> (T, OperationUpdated),
) -> (T, OperationUpdated, Continuity) {
    let start = Instant::now();
    let (stable, warmed) = oneshot::channel();
    let (stop, finished) = oneshot::channel();
    let (admit, started) = oneshot::channel();
    let (decoded, reached) = oneshot::channel();
    let (done, tail) = oneshot::channel();
    let mut span = Span {
        start: Some(admit),
        decoded: reached,
        ready: None,
        acknowledged: None,
        ending: Some(done),
        terminal: None,
    };
    // The independent callers keep sending and decoding while the control
    // client signs, serializes, and traces a move. Delays on the server and
    // network still count towards the real 100 ms playout limit.
    let sender = track::Sender {
        handle: remote.handle,
        sequence: remote.sequence,
        ssrc: remote.ssrc,
        clock: remote.clock,
    };
    let incoming = remote.client.claim_native_datagrams().unwrap();
    let media = old.client.claim_native_datagrams().unwrap();
    let old_handle = old.handle;
    let mut callers = tokio::task::JoinSet::new();
    callers.spawn(async move {
        let established = established(sender, incoming, old_handle, media, stable, finished);
        let receiving = async move {
            let (media, proof, sequence) = started.await.unwrap();
            let (after, sequence) = successor(media, &proof, decoded, tail, sequence).await;
            let finish = Instant::now();
            stop.send(()).unwrap();
            (after, proof, finish, sequence)
        };
        tokio::join!(established, receiving)
    });
    let control = async {
        tokio::time::timeout(Duration::from_secs(8), warmed)
            .await
            .expect("old listener did not receive the marked waveform")
            .unwrap();
        let submit = Instant::now();
        let (value, original) = operation(target, &mut span).await;
        (value, original, submit)
    };
    let ((value, original, submit), measured) =
        tokio::time::timeout(Duration::from_secs(35), async {
            tokio::join!(control, callers.join_next())
        })
        .await
        .expect("signed device move exceeded its observation deadline");
    let ((old, reverse, sent), (after, proof, finish, sequence)) = measured
        .expect("missing media observer")
        .expect("media observer failed");
    remote.sequence = sent;
    target.sequence = sequence;
    let ready = span.ready.unwrap();
    let terminal = span.terminal.unwrap();
    let activation = proof
        .activation_from_completed(&serde_json::to_value(&original).unwrap())
        .unwrap();
    let NativeActivationAudience::Public { streams } = activation.audience else {
        panic!("move missing a public sequence cut")
    };
    assert_eq!(streams.len(), 1);
    eprintln!(
        "audio span submit={:?} ready={:?} ack={:?} terminal={:?}",
        submit - start,
        ready - start,
        span.acknowledged.unwrap() - start,
        terminal - start
    );
    let continuity = track::report(
        start,
        submit,
        ready,
        terminal,
        finish,
        &old,
        &after,
        &streams[0],
    );
    reverse.require_return(ready, terminal, finish);
    (value, original, continuity)
}

async fn established(
    mut remote: track::Sender,
    mut incoming: NativeDatagrams,
    old_handle: u16,
    mut media: NativeDatagrams,
    stable: oneshot::Sender<()>,
    mut done: oneshot::Receiver<()>,
) -> (Track, Track, u32) {
    let mut tick = track::tick();
    let mut stable = Some(stable);
    let mut observed = Track::default();
    let mut reverse = Track::default();
    let mut sent = 0;
    loop {
        tokio::select! {
            _ = &mut done => break,
            _ = tick.tick() => {
                track::send_remote(&mut remote,&incoming);
                sent+=1;
            },
            bytes = media.receive() => {
                if observed.record(&bytes.unwrap(),old_handle,32) && observed.len()==10 {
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
    (observed, reverse, remote.sequence)
}

async fn successor(
    mut media: NativeDatagrams,
    proof: &NativeReplacementReadiness,
    decoded: oneshot::Sender<u64>,
    mut terminal: oneshot::Receiver<()>,
    mut sequence: u32,
) -> (Successor, u32) {
    let mut tick = track::tick();
    let mut decoded = Some(decoded);
    let mut observed = Successor::default();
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
                let audio = proof.audio();
                if let Some(samples) = observed.receive(&bytes.unwrap(), audio.stream_local_id, audio.payload_type) {
                    decoded.take().unwrap().send(samples).unwrap();
                }
            }
        }
    }
    (observed, sequence)
}
