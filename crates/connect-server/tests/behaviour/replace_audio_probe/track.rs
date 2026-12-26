use super::*;
use connect_protocol::replacement_activation::SequenceMembership;
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};

// Preserve connection_replace's ten public frames and its original 100 ms
// maximum silence. The post-cut check must use another ten frames.
const MIN_PUBLIC_FRAMES: usize = 10;

pub(super) fn tick() -> tokio::time::Interval {
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick
}

pub(super) struct Sender {
    pub handle: u16,
    pub sequence: u32,
    pub ssrc: u32,
    pub clock: Instant,
}

pub(super) fn send_remote(remote: &mut Sender, media: &NativeDatagrams) {
    // A new frequency prevents a queued baseline packet from meeting this check.
    let payload = (0..160)
        .map(|i| if i % 32 < 16 { 0x80 } else { 0x00 })
        .collect::<Vec<_>>();
    remote.sequence = remote.sequence.wrapping_add(1);
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: remote.handle,
        seq: remote.sequence,
        rtp: RtpMediaPayload {
            payload: payload.into(),
            payload_type: 0,
            sequence_number: remote.sequence as u16,
            timestamp: (remote.clock.elapsed().as_micros() * 8 / 1000) as u32,
            ssrc: remote.ssrc,
        },
    })
    .unwrap();
    media.send(&packet).unwrap();
}

pub(super) fn send_target(
    media: &NativeDatagrams,
    proof: &NativeReplacementReadiness,
    sequence: u32,
) {
    let packet = pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: proof.audio().stream_local_id,
        seq: sequence,
        rtp: RtpMediaPayload {
            payload: (0..160)
                .map(|i| if i % 8 < 4 { 0x80 } else { 0x00 })
                .collect::<Vec<_>>()
                .into(),
            payload_type: proof.audio().payload_type,
            sequence_number: sequence as u16,
            timestamp: sequence * 160,
            ssrc: 0x6e65_7701,
        },
    })
    .unwrap();
    media.send(&packet).unwrap();
}

#[derive(Clone, Copy)]
struct Frame {
    time: Instant,
    seq: u32,
}
struct Decoded {
    outer: Frame,
    ssrc: u32,
    timestamp: u32,
    pcm: Vec<i16>,
}

// C022. The new device decodes locally generated silence in isolation.
// Only the retained speaker's distinct waveform can prove public continuity.
#[derive(Default)]
pub(in super::super) struct Successor {
    neutral: Track,
    programme: Track,
    last_probe: Option<(u32, u32)>,
    samples: u64,
    reported: bool,
    signal: Track,
}
impl Successor {
    pub(in super::super) fn receive(
        &mut self,
        bytes: &[u8],
        handle: u16,
        payload_type: u8,
    ) -> Option<u64> {
        let decoded = self.programme.decode(bytes, handle, payload_type)?;
        if decoded.pcm.iter().any(|sample| *sample != 0) {
            assert!(
                self.reported,
                "call audio leaked during isolated preparation"
            );
            // Even non-matching speech must stay on the public side of the cut.
            self.signal.push(decoded.outer);
            self.programme.waveform(decoded, 32);
            return None;
        }
        if !self.neutral.push(decoded.outer) || self.reported {
            return None;
        }
        if let Some((ssrc, timestamp)) = self.last_probe {
            if ssrc != decoded.ssrc || timestamp.wrapping_add(160) != decoded.timestamp {
                self.samples = 0;
            }
        }
        self.last_probe = Some((decoded.ssrc, decoded.timestamp));
        self.samples += decoded.pcm.len() as u64;
        self.reported = self.samples >= 480;
        self.reported.then_some(self.samples)
    }

    fn verify(&self, cut: &NativeSequenceCut, ready: Instant) {
        assert!(self.reported);
        assert!(
            self.neutral
                .frames
                .iter()
                .filter(|f| f.time < ready)
                .count()
                >= 3
        );
        assert!(
            self.neutral
                .frames
                .iter()
                .all(|f| cut.membership(f.seq).unwrap() == SequenceMembership::Private),
            "neutral preparation crossed the signed public floor"
        );
        for frame in &self.signal.frames {
            assert_eq!(
                cut.membership(frame.seq).unwrap(),
                SequenceMembership::Public,
                "call audio crossed the signed private boundary"
            );
            assert!(frame.time >= ready, "call audio preceded signed readiness");
        }
    }
}

#[derive(Default)]
pub(super) struct Track {
    frames: Vec<Frame>,
    rtp: usize,
    matching: usize,
    energetic: usize,
}
impl Track {
    pub(super) fn len(&self) -> usize {
        self.frames.len()
    }
    pub(super) fn record(&mut self, bytes: &[u8], handle: u16, period: usize) -> bool {
        let Some(decoded) = self.decode(bytes, handle, 0) else {
            return false;
        };
        self.waveform(decoded, period)
    }
    fn decode(&mut self, bytes: &[u8], handle: u16, payload_type: u8) -> Option<Decoded> {
        let ObservedNativeMediaDatagram::Rtp(packet) =
            observe_native_media_datagram(bytes).unwrap()
        else {
            return None;
        };
        self.rtp += 1;
        let frame = packet.rtp.into_packet();
        if packet.stream_local_id != handle
            || frame.header.payload_type != payload_type
            || frame.payload.len() != 160
        {
            return None;
        }
        self.matching += 1;
        let pcm: Vec<_> = frame.payload.iter().copied().map(mu_law).collect();
        Some(Decoded {
            outer: Frame {
                time: Instant::now(),
                seq: packet.seq,
            },
            ssrc: frame.header.ssrc,
            timestamp: frame.header.timestamp,
            pcm,
        })
    }
    fn waveform(&mut self, decoded: Decoded, period: usize) -> bool {
        let pcm = decoded.pcm;
        if pcm.iter().any(|v| v.unsigned_abs() > 500) {
            self.energetic += 1;
        }
        let flips = pcm
            .windows(2)
            .filter(|pair| pair[0].is_positive() != pair[1].is_positive())
            .count();
        let expected = 320 / period;
        if flips.abs_diff(expected) > expected / 5
            || pcm.iter().filter(|v| v.unsigned_abs() > 500).count() < 136
        {
            return false;
        }
        self.push(decoded.outer)
    }
    fn push(&mut self, candidate: Frame) -> bool {
        if self.frames.iter().any(|frame| frame.seq == candidate.seq) {
            return false;
        }
        assert!(self.len() < 2048, "bounded duration");
        self.frames.push(candidate);
        true
    }
    pub(super) fn age(&self) -> Option<Duration> {
        self.frames.last().map(|f| f.time.elapsed())
    }
    pub(super) fn require_return(&self, ready: Instant, terminal: Instant, finish: Instant) {
        assert!(
            self.frames.iter().all(|f| f.time >= ready),
            "private target leaked to retained"
        );
        let mut after = self.frames.iter().filter(|f| f.time >= terminal);
        let first = after.next().expect("no return audio after terminal");
        let delay = first.time - terminal;
        assert!(
            delay <= MAX_PRE_CUT_GAP,
            "return audio started too late after terminal: {delay:?}"
        );
        assert!(1 + after.count() >= MIN_PUBLIC_FRAMES);
        assert!(self.gap() <= MAX_PRE_CUT_GAP);
        assert!(finish - self.frames.last().unwrap().time <= MAX_PRE_CUT_GAP);
    }
    fn gap(&self) -> Duration {
        self.frames
            .windows(2)
            .map(|v| v[1].time - v[0].time)
            .max()
            .unwrap_or_default()
    }
}

// A cut faster than ten packet intervals can retire the old receiver
// before ten frames have arrived. Use only the first public frames needed
// to complete the crossing, including at least one at the new receiver.
// Leave the remaining postterminal frames for the independent tail check.
fn public_counts(old: usize, successor_before: usize, successor_after: usize) -> (usize, usize) {
    let before = old + successor_before;
    let needed = MIN_PUBLIC_FRAMES
        .saturating_sub(before)
        .max(usize::from(successor_before == 0));
    let crossing = successor_after.min(needed);
    (before + crossing, successor_after - crossing)
}

pub(super) fn report(
    start: Instant,
    submit: Instant,
    ready: Instant,
    terminal: Instant,
    finish: Instant,
    old: &Track,
    successor: &Successor,
    cut: &NativeSequenceCut,
) -> Continuity {
    successor.verify(cut, ready);
    let new = &successor.programme;
    eprintln!("waveforms old rtp={} matching={} loud={} decoded={} last={:?}, target rtp={} matching={} loud={} decoded={} seq/time={:?} floor={}",old.rtp,old.matching,old.energetic,old.len(),old.frames.last().map(|f|f.time-start),new.rtp,new.matching,new.energetic,new.len(),new.frames.iter().take(40).map(|f|(f.seq,(f.time-start).as_millis())).collect::<Vec<_>>(),cut.public_sequence_floor);
    let old_last = old.frames.last().unwrap();
    let first = successor.neutral.frames.first().unwrap();
    let previous = successor.neutral.frames.last().unwrap();
    let public = new.frames.first().expect("no public audio observed");
    let last = new.frames.last().unwrap();
    let gap = public.time.saturating_duration_since(old_last.time);
    let initial = old.frames.iter().filter(|f| f.time < submit).count();
    let preparing = old
        .frames
        .iter()
        .filter(|f| f.time >= submit && f.time < ready)
        .count();
    assert!(
        old_last.time < terminal,
        "retired owner still receiving after terminal"
    );
    let old_since_submit = old.len() - initial;
    let successor_before = new.frames.iter().filter(|f| f.time < terminal).count();
    let preterminal = old_since_submit + successor_before;
    let successor_after = new.frames.iter().filter(|f| f.time >= terminal).count();
    let (received, tail) = public_counts(old_since_submit, successor_before, successor_after);
    eprintln!("audio span old_initial={initial} old_before_ready={preparing} old_all={} old_last={:?} first_private={:?} last_private={}@{:?} floor={} first_public={}@{:?} public_preterminal={preterminal} across_cut={received} post_terminal={successor_after} independent_tail={tail} old_max_gap={:?} new_max_gap={:?} transition_gap={gap:?}",
        old.len(),old_last.time-start,first.time-start,previous.seq,previous.time-start,cut.public_sequence_floor,public.seq,public.time-start,old.gap(),new.gap());
    assert!(
        received >= MIN_PUBLIC_FRAMES,
        "insufficient public audio across the move"
    );
    assert!(initial >= MIN_PUBLIC_FRAMES);
    assert!(preparing > 0);
    assert!(
        tail >= MIN_PUBLIC_FRAMES,
        "insufficient independent public audio after the move"
    );
    assert!(
        finish - last.time <= MAX_PRE_CUT_GAP,
        "public audio stopped before the end"
    );
    assert!(first.time < ready && previous.time <= public.time && last.time > terminal);
    assert!(successor.neutral.gap() <= MAX_PRE_CUT_GAP);
    assert!(public.time - previous.time <= MAX_PRE_CUT_GAP);
    assert!(old.gap() <= MAX_PRE_CUT_GAP);
    assert!(new.gap() <= MAX_PRE_CUT_GAP);
    assert!(gap <= MAX_PRE_CUT_GAP);
    assert!(public.time >= ready, "public activation before readiness");
    Continuity {
        heard: received,
        max_gap: old.gap().max(new.gap()).max(gap),
    }
}

#[test]
fn public_frames_count_once_across_fast_and_slow_cuts() {
    assert_eq!(public_counts(4, 2, 14), (10, 10));
    assert_eq!(public_counts(4, 2, 10), (10, 6));
    assert_eq!(public_counts(4, 2, 3), (9, 0));
    assert_eq!(public_counts(12, 0, 11), (13, 10));
    assert_eq!(public_counts(12, 2, 10), (14, 10));
}

fn pcmu(seq: u32, byte: u8) -> Vec<u8> {
    pack_rtp_datagram(&RtpDatagram {
        flags: 0,
        stream_local_id: 7,
        seq,
        rtp: RtpMediaPayload {
            payload: vec![byte; 160].into(),
            payload_type: 0,
            sequence_number: seq as u16,
            timestamp: seq * 160,
            ssrc: 5,
        },
    })
    .unwrap()
    .to_vec()
}

fn cut(floor: u32) -> NativeSequenceCut {
    NativeSequenceCut {
        stream_id: "replacement-voice".into(),
        stream_local_id: 7,
        stream_generation: 1,
        physical_incarnation: "00000000000000000000000000000001".into(),
        sequence_space: "native-outer-u32".into(),
        public_sequence_floor: floor,
        cursor_ordinal: floor.into(),
        submission_observed: false,
    }
}

fn prepared() -> Successor {
    let mut receiver = Successor::default();
    assert_eq!(receiver.receive(&pcmu(0, 0xff), 7, 0), None);
    assert_eq!(receiver.receive(&pcmu(1, 0x7f), 7, 0), None);
    assert_eq!(receiver.receive(&pcmu(2, 0xff), 7, 0), Some(480));
    receiver
}

#[test]
fn neutral_probe_requires_matching_distinct_contiguous_pcmu_and_never_counts_as_public() {
    let mut receiver = Successor::default();
    for (seq, handle, pt) in [
        (0, 7, 0),
        (0, 7, 0),
        (1, 8, 0),
        (1, 7, 8),
        (2, 7, 0),
        (3, 7, 0),
    ] {
        assert_eq!(receiver.receive(&pcmu(seq, 0xff), handle, pt), None);
    }
    assert_eq!(receiver.receive(&pcmu(4, 0xff), 7, 0), Some(480));
    assert_eq!(receiver.receive(&pcmu(5, 0xff), 7, 0), None);
    receiver.verify(&cut(6), Instant::now() + Duration::from_millis(1));
    assert_eq!(receiver.programme.len(), 0);
}

#[test]
#[should_panic(expected = "call audio leaked during isolated preparation")]
fn speech_cannot_supply_neutral_decoder_readiness() {
    Successor::default().receive(&pcmu(0, 0x80), 7, 0);
}

#[test]
#[should_panic(expected = "call audio crossed the signed private boundary")]
fn speech_after_decoder_readiness_still_requires_a_public_sequence() {
    let mut receiver = prepared();
    let ready = Instant::now() + Duration::from_millis(1);
    receiver.receive(&pcmu(3, 0x80), 7, 0);
    receiver.verify(&cut(4), ready);
}

#[test]
#[should_panic(expected = "neutral preparation crossed the signed public floor")]
fn readiness_samples_must_precede_the_signed_public_floor() {
    prepared().verify(&cut(2), Instant::now() + Duration::from_millis(1));
}

#[test]
#[should_panic(expected = "return audio started too late after terminal")]
fn a_late_uninterrupted_reverse_burst_cannot_hide_initial_silence() {
    let terminal = Instant::now();
    let track = Track {
        frames: (0..10)
            .map(|seq| Frame {
                time: terminal + Duration::from_millis(900 + 20 * u64::from(seq)),
                seq,
            })
            .collect(),
        ..Track::default()
    };
    track.require_return(terminal, terminal, terminal + Duration::from_millis(1100));
}
