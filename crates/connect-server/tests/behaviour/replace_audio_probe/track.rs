use super::*;
use connect_protocol::replacement_activation::SequenceMembership;
use rvoip_uctp::substrate::{
    observe_native_media_datagram, pack_rtp_datagram, ObservedNativeMediaDatagram, RtpDatagram,
    RtpMediaPayload,
};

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
        assert!(self.frames.iter().filter(|f| f.time >= terminal).count() >= 10);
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
pub(super) fn report(
    start: Instant,
    submit: Instant,
    ready: Instant,
    terminal: Instant,
    finish: Instant,
    old: &Track,
    new: &Track,
    cut: &NativeSequenceCut,
) {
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
    let last = new.frames.last().unwrap();
    let gap = public.time.saturating_duration_since(old_last.time);
    let initial = old.frames.iter().filter(|f| f.time < submit).count();
    let preparing = old
        .frames
        .iter()
        .filter(|f| f.time >= submit && f.time < ready)
        .count();
    let live = new
        .frames
        .iter()
        .filter(|f| f.time >= terminal && !private(f))
        .count();
    eprintln!("audio span old_initial={initial} old_before_ready={preparing} old_all={} old_last={:?} first_private={:?} last_private={}@{:?} floor={} first_public={}@{:?} post_terminal={live} old_max_gap={:?} new_max_gap={:?} transition_gap={gap:?}",
        old.len(),old_last.time-start,first.time-start,previous.seq,previous.time-start,cut.public_sequence_floor,public.seq,public.time-start,old.gap(),new.gap());
    assert!(initial >= 10);
    assert!(preparing > 0);
    assert!(live >= 10);
    assert!(
        finish - last.time <= MAX_PRE_CUT_GAP,
        "public audio stopped before the end"
    );
    assert!(
        old_last.time < terminal,
        "retired owner still receiving after terminal"
    );
    assert!(first.time < ready && previous.time <= public.time && last.time > terminal);
    assert!(old.gap() <= MAX_PRE_CUT_GAP);
    assert!(new.gap() <= MAX_PRE_CUT_GAP);
    assert!(gap <= MAX_PRE_CUT_GAP);
}
