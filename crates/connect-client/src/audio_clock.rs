//! RTP stamps for 20 ms frames of 8 kHz audio.
//!
//! A receiver joins frames whose stamps are whole frames apart. The time at
//! which an application happens to send is never that exact, so a stamp taken
//! from it makes continuous audio look cut, and the server's mixer then drops
//! a frame that is still waiting.
use std::time::Duration;

const RATE: u128 = 8_000;
const FRAME: u32 = 160;

/// Stamps the frames of one sender, on a clock that starts with the call.
#[derive(Default)]
pub(crate) struct AudioClock {
    last: Option<u32>,
    /// When the last frame was sent, in samples.
    sent: u32,
    /// Whether the last frame was a whole frame or more behind.
    late: bool,
}

impl AudioClock {
    /// Stamp the next frame, sent `elapsed` after the start of the call.
    ///
    /// Frames follow each other without a gap. After a pause the stamps move
    /// on by the whole frames that were not sent, which keeps the voice in
    /// step with the picture. A sender that only stalled still has those
    /// frames and sends them in a burst, so the stamps wait for a second late
    /// frame at normal pace before they move on. Nobody holds back more than a
    /// second of a live call, so after that they move on at once.
    pub(crate) fn stamp(&mut self, elapsed: Duration) -> u32 {
        let now = (elapsed.as_nanos() * RATE / 1_000_000_000) as u32;
        let stamp = match self.last {
            None => now,
            Some(last) => {
                let next = last.wrapping_add(FRAME);
                let behind = match now.wrapping_sub(next) {
                    behind if behind < 1 << 31 => behind / FRAME * FRAME,
                    _ => 0, // Sent early.
                };
                let burst = now.wrapping_sub(self.sent) < FRAME / 4 * 3;
                let paused = behind >= RATE as u32 || self.late && !burst;
                self.late = behind > 0 && !paused;
                next.wrapping_add(if paused { behind } else { 0 })
            }
        };
        self.last = Some(stamp);
        self.sent = now;
        stamp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stamps(sent_ms: impl IntoIterator<Item = u64>) -> Vec<u32> {
        let mut clock = AudioClock::default();
        sent_ms
            .into_iter()
            .map(|ms| clock.stamp(Duration::from_millis(ms)))
            .collect()
    }

    #[test]
    fn frames_sent_a_little_early_or_late_follow_each_other_without_a_gap() {
        // Around a 20 ms border as well, where rounding would repeat a stamp.
        for start in [0, 7, 19, 20] {
            let late = [0, 3, 1, 9, 0, 12, 4, 0, 19, 2];
            let sent = (0..100).map(|n| start + n * 20 + late[n as usize % late.len()]);
            for pair in stamps(sent).windows(2) {
                assert_eq!(pair[1] - pair[0], 160, "started at {start} ms");
            }
        }
        let early = (0..100).map(|n| 20 + n * 20 - n % 3);
        for pair in stamps(early).windows(2) {
            assert_eq!(pair[1] - pair[0], 160);
        }
    }

    #[test]
    fn a_pause_moves_on_by_whole_frames_and_never_backwards() {
        let sent = [0, 20, 40, 1_047, 1_067, 1_068, 1_069, 1_127];
        let stamps = stamps(sent);
        assert_eq!(stamps[3..5], [480, 8_480]);
        let long = self::stamps([0, 20, 5_020, 5_040]);
        assert_eq!(long, [0, 160, 40_160, 40_320]);
        for pair in stamps.windows(2) {
            let step = pair[1] - pair[0];
            assert!(step >= 160 && step % 160 == 0, "{stamps:?}");
        }
    }

    #[test]
    fn a_stalled_sender_that_catches_up_is_back_on_time() {
        // Frames 50 to 64 wait 300 ms and leave together, a millisecond apart.
        for repeat in [1, 2] {
            let sent = (0..3_000u64).map(|n| match n % 1_500 {
                frame @ 50..=64 if n / 1_500 < repeat => (n - frame + 65) * 20 + frame - 50,
                _ => n * 20,
            });
            for (n, stamp) in stamps(sent).into_iter().enumerate() {
                assert_eq!(stamp, n as u32 * 160, "frame {n}");
            }
        }
    }

    #[test]
    fn a_stalled_sender_that_lost_its_frames_is_back_on_time() {
        // It resumes at normal pace, or keeps only the last five frames.
        for kept in [0, 5] {
            let burst = (0..kept).map(|n| 1_300 + n);
            let sent = (0..50).map(|n| n * 20).chain(burst);
            let sent = sent.chain((66..200).map(|n| n * 20)).collect::<Vec<_>>();
            let last = *stamps(sent).last().unwrap();
            assert!((199 * 160 - 160..=199 * 160).contains(&last), "{last}");
        }
    }

    #[test]
    fn stamps_wrap_with_the_rtp_clock() {
        let mut clock = AudioClock {
            last: Some(u32::MAX - 159),
            ..Default::default()
        };
        assert_eq!(clock.stamp(Duration::ZERO), 0);
        assert_eq!(clock.stamp(Duration::ZERO), 160);
    }
}
