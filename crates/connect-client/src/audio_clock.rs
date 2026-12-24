//! RTP stamps for 20 ms frames of 8 kHz audio.
//!
//! A receiver joins frames whose stamps are whole frames apart. The time at
//! which an application happens to send is never that exact, so a stamp taken
//! from it makes continuous audio look cut, and the server's mixer then drops
//! a frame that is still waiting.
use std::time::Duration;

const RATE: u128 = 8_000;
const FRAME: u32 = 160;

/// The stamp of the last frame, on a clock that starts with the call.
#[derive(Default)]
pub(crate) struct AudioClock(Option<u32>);

impl AudioClock {
    /// Stamp the next frame, sent `elapsed` after the start of the call.
    /// Frames follow each other without a gap. After a pause the stamp moves
    /// on by the whole frames that were not sent, so audio stays within one
    /// frame of the call's time, and of its video.
    pub(crate) fn stamp(&mut self, elapsed: Duration) -> u32 {
        let now = (elapsed.as_nanos() * RATE / 1_000_000_000) as u32;
        let stamp = match self.0 {
            None => now,
            Some(last) => {
                let next = last.wrapping_add(FRAME);
                let behind = now.wrapping_sub(next);
                if behind < 1 << 31 {
                    next.wrapping_add(behind / FRAME * FRAME)
                } else {
                    // Sent early, or the rest of a burst.
                    next
                }
            }
        };
        self.0 = Some(stamp);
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
        let sent = [0, 20, 40, 1_047, 1_060, 1_061, 1_062, 1_120];
        let stamps = stamps(sent);
        assert_eq!(stamps[3], 8_320);
        for pair in stamps.windows(2) {
            let step = pair[1] - pair[0];
            assert!(step >= 160 && step % 160 == 0, "{stamps:?}");
        }
    }

    #[test]
    fn stamps_wrap_with_the_rtp_clock() {
        let mut clock = AudioClock(Some(u32::MAX - 159));
        assert_eq!(clock.stamp(Duration::ZERO), 0);
        assert_eq!(clock.stamp(Duration::ZERO), 160);
    }
}
