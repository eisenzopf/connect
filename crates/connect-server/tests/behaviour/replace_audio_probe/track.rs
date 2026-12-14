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

pub(super) fn send_remote(remote: &mut Party) {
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
    remote.client.send_native_media_datagram(&packet).unwrap();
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

struct Frame {
    time: Instant,
    seq: u32,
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
        let ObservedNativeMediaDatagram::Rtp(packet) =
            observe_native_media_datagram(bytes).unwrap()
        else {
            return false;
        };
        self.rtp += 1;
        let frame = packet.rtp.into_packet();
        if packet.stream_local_id != handle
            || frame.header.payload_type != 0
            || frame.payload.len() != 160
        {
            return false;
        }
        self.matching += 1;
        let pcm: Vec<_> = frame.payload.iter().copied().map(mu_law).collect();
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
        if self.frames.iter().any(|frame| frame.seq == packet.seq) {
            return false;
        }
        assert!(self.len() < 2048, "bounded duration");
        self.frames.push(Frame {
            time: Instant::now(),
            seq: packet.seq,
        });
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
    new: &Track,
    cut: &NativeSequenceCut,
) -> Continuity {
    eprintln!("waveforms old rtp={} matching={} loud={} decoded={} last={:?}, target rtp={} matching={} loud={} decoded={} seq/time={:?} floor={}",old.rtp,old.matching,old.energetic,old.len(),old.frames.last().map(|f|f.time-start),new.rtp,new.matching,new.energetic,new.len(),new.frames.iter().take(40).map(|f|(f.seq,(f.time-start).as_millis())).collect::<Vec<_>>(),cut.public_sequence_floor);
    let private = |p: &&Frame| cut.membership(p.seq).unwrap() == SequenceMembership::Private;
    let old_last = old.frames.last().unwrap();
    let first = new.frames.first().unwrap();
    let previous = new.frames.iter().filter(private).last().unwrap();
    let public = new
        .frames
        .iter()
        .find(|f| !private(f))
        .expect("no public audio observed");
    let last = new.frames.iter().rfind(|f| !private(f)).unwrap();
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
    let successor_before = new
        .frames
        .iter()
        .filter(|f| f.time < terminal && !private(f))
        .count();
    let preterminal = old_since_submit + successor_before;
    let successor_after = new
        .frames
        .iter()
        .filter(|f| f.time >= terminal && !private(f))
        .count();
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
