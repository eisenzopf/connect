//! One monotonic RTP epoch for independently muted native audio/video streams.
use crate::audio_clock::AudioClock;
use connect_protocol::video_profile::VIDEO_CLOCK_HZ;
use std::time::{Duration, Instant};
pub(super) struct MediaTimebase {
    epoch: Instant,
    audio: AudioClock,
    video: Option<u32>,
}
impl Default for MediaTimebase {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            audio: AudioClock::default(),
            video: None,
        }
    }
}
impl MediaTimebase {
    pub fn audio(&mut self) -> u32 {
        self.audio.stamp(self.epoch.elapsed())
    }
    pub fn video(&mut self) -> u32 {
        advance(
            self.epoch.elapsed(),
            VIDEO_CLOCK_HZ,
            VIDEO_CLOCK_HZ / 30,
            &mut self.video,
        )
    }
}
fn advance(elapsed: Duration, rate: u32, step: u32, previous: &mut Option<u32>) -> u32 {
    let measured = (elapsed.as_nanos() * u128::from(rate) / 1_000_000_000) as u32;
    let timestamp = match *previous {
        Some(last) => {
            let minimum = last.wrapping_add(step);
            if measured.wrapping_sub(minimum) < (1u32 << 31) {
                measured
            } else {
                minimum
            }
        }
        None => measured,
    };
    *previous = Some(timestamp);
    timestamp
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn audio_and_video_stay_in_step_through_pauses_and_dropped_frames() {
        let mut audio = AudioClock::default();
        let mut video = None;
        let mut picture = (0, Duration::ZERO);
        let mut sent = 0;
        for tick in 0..3_000u64 {
            let muted = (400..650).contains(&tick);
            let dropped = tick % 37 == 0;
            // The application's timer is up to 19 ms late.
            let now = Duration::from_millis(tick * 20 + tick * 7 % 20);
            // 25 pictures a second beside 50 voice frames.
            if tick % 2 == 0 {
                picture = (advance(now, 90_000, 3_000, &mut video), now);
            }
            if tick == 0 || !muted && !dropped {
                let voice = audio.stamp(now);
                // Both stamps on one time line, less the time between them.
                let between = (now - picture.1).as_secs_f64() * 1_000.0;
                let apart = f64::from(voice) / 8.0 - f64::from(picture.0) / 90.0 - between;
                assert!(apart.abs() <= 25.0, "{apart} ms apart at {now:?}");
                sent += 1;
            }
        }
        assert!(sent > 2_000);
    }
    #[test]
    fn muted_or_stalled_capture_resumes_in_the_same_audio_video_epoch() {
        let mut audio = AudioClock::default();
        let mut video = None;
        assert_eq!(audio.stamp(Duration::ZERO), 0);
        assert_eq!(advance(Duration::ZERO, 90000, 3000, &mut video), 0);
        for i in 1..100 {
            audio.stamp(Duration::from_millis(i * 20));
        }
        let elapsed = Duration::from_secs(2);
        assert_eq!(audio.stamp(elapsed), 16000);
        assert_eq!(advance(elapsed, 90000, 3000, &mut video), 180000);
    }
    #[test]
    fn queued_capture_and_rtp_wrap_never_run_the_clock_backwards() {
        let mut previous = Some(u32::MAX - 2_999);
        assert_eq!(advance(Duration::ZERO, 90_000, 3_000, &mut previous), 0);
        assert_eq!(advance(Duration::ZERO, 90_000, 3_000, &mut previous), 3_000);
    }
}
