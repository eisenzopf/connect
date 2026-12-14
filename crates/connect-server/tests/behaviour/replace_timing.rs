//! Passive observation only. Keep the work window distinct from the
//! 200 ms tail during which an already-retired listener should go quiet.
use super::{mu_law, Instant};

#[derive(Default)]
pub(super) struct Audio {
    pub(super) sent: usize,
    first: Option<Instant>,
    last: Option<Instant>,
    first_rtp: Option<u32>,
    last_rtp: Option<u32>,
    decoded: usize,
    samples: usize,
}

impl Audio {
    pub(super) fn observe(&mut self, at: Instant, rtp: u32, payload: &[u8]) {
        // Independent of the existing byte-level audibility and gap checks.
        // Both polarities of the remote square wave must reach the decoder.
        let (min, max) = payload
            .iter()
            .copied()
            .map(mu_law)
            .fold((0i16, 0i16), |(lo, hi), pcm| (lo.min(pcm), hi.max(pcm)));
        if min < 0 && max > 0 {
            self.first.get_or_insert(at);
            self.last = Some(at);
            self.first_rtp.get_or_insert(rtp);
            self.last_rtp = Some(rtp);
            self.decoded += 1;
            self.samples += payload.len();
        }
    }

    pub(super) fn report(&self, start: Instant, completed: Instant) {
        eprintln!(
            "replace exchange elapsed={:?} sent={} decoded={} samples={} first={:?} last={:?} span={:?} last_to_completion={:?} rtp_first={:?} rtp_last={:?} rtp_ticks_8khz={:?}",
            completed.duration_since(start), self.sent, self.decoded, self.samples,
            self.first.map(|at| at.duration_since(start)),
            self.last.map(|at| at.duration_since(start)),
            self.first.zip(self.last).map(|(a,b)| b.duration_since(a)),
            self.last.map(|at| completed.duration_since(at)),
            self.first_rtp, self.last_rtp,
            self.first_rtp.zip(self.last_rtp).map(|(a,b)| b.wrapping_sub(a))
        );
    }
}
