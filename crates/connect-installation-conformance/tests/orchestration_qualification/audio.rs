//! Independent public SDK receivers sample actual PCMU, including while control is held.
use super::{decode_ulaw, sequence, Duration, Instant, Value};
use connect_client::canonical::{PrivateNativeAudio, PublicNativeAudio};
use serde_json::json;
use std::{collections::BTreeSet, future::Future};

pub(super) enum Audio {
    Public(PublicNativeAudio),
    Private(PrivateNativeAudio),
    External(super::successive_interruption::ExternalAudio),
}
impl Audio {
    fn connection_id(&self) -> &str {
        match self {
            Self::Public(peer) => peer.connection_id(),
            Self::Private(peer) => peer.connection_id(),
            Self::External(peer) => peer.connection_id(),
        }
    }
    fn send(&mut self, bytes: &[u8]) {
        match self {
            Self::Public(peer) => peer.send_pcmu(bytes),
            Self::Private(peer) => peer.send_pcmu(bytes),
            Self::External(peer) => peer.send(bytes),
        }
        .unwrap();
    }
    async fn receive(&mut self) -> connect_client::Result<Vec<u8>> {
        match self {
            Self::Public(peer) => peer.receive_pcmu().await,
            Self::Private(peer) => peer.receive_pcmu().await,
            Self::External(peer) => peer.receive().await,
        }
    }
    /// Start this endpoint's own QUIC close without waiting for its drain.
    pub(super) fn close(&self) {
        match self {
            Self::Private(peer) => peer.close(),
            Self::Public(peer) => peer.close(),
            Self::External(_) => panic!("only a local QUIC endpoint can close itself"),
        }
    }
    pub(super) async fn shutdown(self) {
        match self {
            Self::Public(peer) => peer.shutdown().await,
            Self::Private(peer) => peer.shutdown().await,
            Self::External(_) => Ok(()),
        }
        .unwrap();
    }
}

struct Decoded {
    source: usize,
    receiver: usize,
    ordinal: usize,
    time: Instant,
}
pub(super) struct Programme {
    peers: [Option<Audio>; 3],
    submitted: Vec<[Option<Instant>; 3]>,
    cadence: tokio::time::Interval,
    decoded: Vec<Decoded>,
    started: Instant,
    observer_revoked: bool,
    observer_closed: bool,
    successor_revoked: bool,
    successor_ended: Option<Instant>,
    /// Whether the server still holds the withdrawn device's route, asked at
    /// the first restored sound.
    successor_live: Option<Box<dyn Fn() -> Option<bool> + Send>>,
    live_at_restore: Option<Option<bool>>,
    marker_lane: Option<usize>,
    outgoing_silent: bool,
    candidate_silent: bool,
}
pub(super) struct Window {
    first: usize,
    end: usize,
    observed: std::ops::Range<usize>,
    open: Instant,
    close: Instant,
}
impl Programme {
    pub(super) fn new(peers: [Audio; 3], started: Instant) -> Self {
        sequence::calibrate();
        let mut cadence = tokio::time::interval(Duration::from_millis(20));
        cadence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Self {
            peers: peers.map(Some),
            submitted: Vec::new(),
            cadence,
            decoded: Vec::new(),
            started,
            observer_revoked: false,
            observer_closed: false,
            successor_revoked: false,
            successor_ended: None,
            successor_live: None,
            live_at_restore: None,
            marker_lane: None,
            outgoing_silent: false,
            candidate_silent: false,
        }
    }
    pub(super) fn connection_ids(&self) -> [Option<&str>; 3] {
        self.peers
            .each_ref()
            .map(|peer| peer.as_ref().map(Audio::connection_id))
    }
    // The first outgoing Observer ends only its QUIC connection. The retained
    // caller and first incoming speaker keep their physical clients and RTP
    // clocks; the latter becomes the primary for the second consultation.
    pub(super) async fn retire_first_observer(&mut self) {
        let observer = self.peers[1].take().expect("first outgoing Observer");
        self.peers.swap(1, 2);
        self.during(observer.shutdown()).await;
    }

    /// Initiate QUIC close immediately. Drain the endpoint after the test
    /// releases the server's EOF checkpoint and verifies its retirement.
    pub(super) fn close_successor(&mut self) -> Audio {
        let peer = self.take(2);
        peer.close();
        peer
    }

    /// Stop driving one endpoint and leave its connection as it is.
    pub(super) fn take(&mut self, index: usize) -> Audio {
        self.peers[index].take().expect("a connected endpoint")
    }

    pub(super) fn attach_successor(&mut self, endpoint: Audio) {
        assert!(self.peers[2].replace(endpoint).is_none());
    }
    pub(super) fn withdraw_observer(&mut self) {
        self.observer_revoked = true;
    }
    /// The new device keeps its connection open and keeps listening. Only the
    /// server may end it. When the caller and the current agent first hear
    /// each other again, `live` is asked once, at that arrival: whether the
    /// server itself still holds this device's route at that moment.
    pub(super) fn withdraw_successor(&mut self, live: impl Fn() -> Option<bool> + Send + 'static) {
        self.successor_revoked = true;
        self.successor_live = Some(Box::new(live));
    }
    /// The server's own answer at the first restored sound.
    pub(super) fn live_at_restore(&self) -> Option<Option<bool>> {
        self.live_at_restore
    }
    pub(super) fn successor_ended(&self) -> Option<Instant> {
        self.successor_ended
    }
    /// When the caller and the current agent first heard each other again.
    pub(super) fn restored(&self, since: Instant) -> Option<Instant> {
        self.decoded
            .iter()
            .filter(|d| d.time > since && matches!((d.source, d.receiver), (0, 1) | (1, 0)))
            .map(|d| d.time)
            .min()
    }
    /// Audio sent after `since` that the new device still decoded.
    pub(super) fn successor_heard(&self, since: Instant) -> usize {
        self.decoded
            .iter()
            .filter(|d| {
                d.receiver == 2
                    && self.submitted[d.ordinal][d.source].is_some_and(|sent| sent > since)
            })
            .count()
    }
    pub(super) fn mark_session(&mut self, lane: usize) {
        assert!(lane < 2 && self.submitted.is_empty());
        self.marker_lane = Some(lane);
    }
    pub(super) fn set_outgoing_silent(&mut self, silent: bool) {
        self.outgoing_silent = silent;
    }
    pub(super) fn set_candidate_silent(&mut self, silent: bool) {
        self.candidate_silent = silent;
    }
    pub(super) fn mark(&self) -> (usize, usize, Instant) {
        (self.submitted.len(), self.decoded.len(), Instant::now())
    }
    pub(super) fn since(&self, (first, start, open): (usize, usize, Instant)) -> Window {
        Window {
            first,
            end: self.submitted.len(),
            observed: start..self.decoded.len(),
            open,
            close: Instant::now(),
        }
    }
    pub(super) fn private_pair_decoded(&self, window: &Window) -> bool {
        let counts = self.routes(window);
        counts[1][2] > 0 && counts[2][1] > 0
    }
    pub(super) fn check_private_audience(&self, window: &Window) {
        let counts = self.routes(window);
        for (source, row) in counts.iter().enumerate() {
            for (receiver, count) in row.iter().enumerate() {
                if !matches!((source, receiver), (1, 2) | (2, 1)) {
                    assert_eq!(*count, 0, "a private packet crossed its audience");
                }
            }
        }
    }
    async fn receive(peer: &mut Option<Audio>) -> connect_client::Result<Vec<u8>> {
        match peer {
            Some(audio) => audio.receive().await,
            None => std::future::pending().await,
        }
    }
    pub(super) async fn during<F: Future>(&mut self, control: F) -> F::Output {
        tokio::pin!(control);
        loop {
            let [retained, outgoing, candidate] = &mut self.peers;
            let (receiver, data) = tokio::select! {
                result=&mut control=>return result,
                _=self.cadence.tick()=>{
                    let mut submitted=[None;3];
                    for (source,peer) in self.peers.iter_mut().enumerate(){
                        let Some(peer) = peer else { continue };
                        let silent = match source {
                            1 => self.observer_revoked || self.outgoing_silent,
                            2 => self.successor_revoked || self.candidate_silent,
                            _ => false,
                        };
                        if !silent {
                            let local = self.submitted.len();
                            let wire = self.marker_lane.map_or(local, |lane| local * 2 + lane);
                            let bytes=sequence::payload(source, wire);
                            submitted[source]=Some(Instant::now());
                            peer.send(&bytes);
                        }
                    }
                    self.submitted.push(submitted);
                    continue;
                }
                bytes=Self::receive(retained)=>(0,bytes),
                bytes=Self::receive(outgoing), if !self.observer_closed=>(1,bytes),
                bytes=Self::receive(candidate), if self.successor_ended.is_none()=>(2,bytes),
            };
            let time = Instant::now();
            let data = match data {
                Err(
                    connect_client::ClientError::Transport
                    | connect_client::ClientError::MediaEnded
                    | connect_client::ClientError::Authentication,
                ) if receiver == 1 && self.observer_revoked => {
                    self.observer_closed = true;
                    continue;
                }
                Err(
                    connect_client::ClientError::Transport
                    | connect_client::ClientError::MediaEnded
                    | connect_client::ClientError::Authentication,
                ) if receiver == 2 && self.successor_revoked => {
                    self.successor_ended = Some(time);
                    continue;
                }
                other => other.unwrap(),
            };
            let frame: [u8; sequence::SAMPLES] = data.try_into().expect("one native PCMU quantum");
            let pcm = frame.map(|sample| decode_ulaw(sample) as f32);
            for source in 0..3 {
                if let Some(wire) = sequence::ordinal(&pcm, source) {
                    let ordinal = self.marker_lane.map_or(wire, |lane| {
                        assert_eq!(wire % 2, lane, "decoded a different Session’s audio: source={source} receiver={receiver} wire={wire}");
                        wire / 2
                    });
                    assert!(
                        ordinal < self.submitted.len(),
                        "received an unsubmitted sequence {source}/{ordinal}"
                    );
                    assert!(
                        self.submitted[ordinal][source].is_some(),
                        "decoded an unsent source"
                    );
                    if self.live_at_restore.is_none()
                        && matches!((source, receiver), (0, 1) | (1, 0))
                    {
                        if let Some(live) = &self.successor_live {
                            self.live_at_restore = Some(live());
                        }
                    }
                    self.decoded.push(Decoded {
                        source,
                        receiver,
                        ordinal,
                        time,
                    });
                }
            }
        }
    }
    pub(super) async fn range(&mut self, duration: Duration) -> Window {
        let first = self.submitted.len();
        let start = self.decoded.len();
        let open = Instant::now();
        self.during(tokio::time::sleep(duration)).await;
        Window {
            first,
            end: self.submitted.len(),
            observed: start..self.decoded.len(),
            open,
            close: Instant::now(),
        }
    }
    pub(super) fn routes(&self, window: &Window) -> [[usize; 3]; 3] {
        let mut distinct: [[BTreeSet<usize>; 3]; 3] = Default::default();
        for decoded in &self.decoded[window.observed.clone()] {
            if (window.first..window.end).contains(&decoded.ordinal) {
                distinct[decoded.source][decoded.receiver].insert(decoded.ordinal);
            }
        }
        distinct.map(|row| row.map(|s| s.len()))
    }
    pub(super) fn require_routes(&self, stage: &str, window: &Window, expected: &[(usize, usize)]) {
        let counts = self.routes(window);
        for (source, row) in counts.iter().enumerate() {
            for (receiver, count) in row.iter().enumerate() {
                if expected.contains(&(source, receiver)) {
                    assert!(
                        *count > 10,
                        "{stage}: expected decoded fresh route {source}→{receiver}, observed {counts:?}, submitted by source {:?}", self.sent_by_source(window)
                    );
                } else {
                    assert_eq!(
                        *count, 0,
                        "{stage}: forbidden decoded route {source}→{receiver}, observed {counts:?}, submitted by source {:?}", self.sent_by_source(window)
                    );
                }
            }
        }
    }
    pub(super) fn sent_by_source(&self, window: &Window) -> [usize; 3] {
        std::array::from_fn(|source| {
            self.submitted[window.first..window.end]
                .iter()
                .filter(|quantum| quantum[source].is_some())
                .count()
        })
    }

    pub(super) fn receipt(&self, name: &str, window: &Window) -> Value {
        json!({"stage":name,"begin_us":window.open.duration_since(self.started).as_micros(),
            "end_us":window.close.duration_since(self.started).as_micros(),"first_source_quantum":window.first,
            "end_source_quantum_exclusive":window.end,"distinct_decoded_by_source_and_receiver":self.routes(window)})
    }
    pub(super) fn observer_gap(&self, at: Instant) -> Value {
        let mut last_before = None;
        let mut first_after = None;
        let mut distinct = BTreeSet::new();
        for observation in self
            .decoded
            .iter()
            .filter(|o| o.source == 2 && o.receiver == 1)
        {
            if !distinct.insert(observation.ordinal) {
                continue;
            }
            if observation.time < at {
                last_before = Some(observation);
            }
            let sent = self.submitted[observation.ordinal][2].unwrap();
            if sent > at {
                first_after.get_or_insert(observation);
            }
        }
        let pre = last_before.expect("Observer decoded incoming before publication");
        let post =
            first_after.expect("Observer decoded a fresh incoming sample sent after publication");
        let micros = |when: Instant| when.duration_since(self.started).as_micros();
        json!({"last_ordinal_before":pre.ordinal,"last_receive_before_us":micros(pre.time),
            "first_fresh_ordinal_after":post.ordinal,"first_fresh_send_after_us":micros(self.submitted[post.ordinal][2].unwrap()),
            "first_fresh_receive_after_us":micros(post.time),"decoded_gap_us":post.time.duration_since(pre.time).as_micros()})
    }
    pub(super) async fn shutdown(self) {
        for peer in self.peers.into_iter().flatten() {
            peer.shutdown().await;
        }
    }
}
