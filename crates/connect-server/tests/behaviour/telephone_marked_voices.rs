//! Three people talk at once, each with a tone of their own. Every packet that
//! each of them gets is read, also in the very moment a private talk opens or
//! ends, so that one word in the wrong place is seen.
use super::*;
use std::cell::Cell;

/// Agent, consulted person, phone. Each tone has whole periods in a frame, so
/// one is never taken for another.
const TONES: [f32; 3] = [400.0, 1000.0, 1800.0];
const LOUD: f32 = 8000.0;
/// Two milliseconds of a tone in a frame are stronger than this.
const HEARD: f32 = 600.0;

fn linear(byte: u8) -> f32 {
    let byte = !byte;
    let size = (((i32::from(byte & 0x0f) << 3) + 0x84) << ((byte >> 4) & 7)) - 0x84;
    (if byte & 0x80 == 0 { size } else { -size }) as f32
}
fn angle(hertz: f32, sample: usize) -> f32 {
    std::f32::consts::TAU * hertz * sample as f32 / 8000.0
}
/// Twenty milliseconds of PCMU.
fn frame_of(hertz: f32) -> Vec<u8> {
    let nearest = |want: f32| {
        (0..=255u8)
            .min_by(|a, b| {
                let off = |byte: &u8| (linear(*byte) - want).abs();
                off(a).total_cmp(&off(b))
            })
            .unwrap()
    };
    (0..160)
        .map(|sample| nearest(LOUD * angle(hertz, sample).sin()))
        .collect()
}
fn strength(samples: &[u8], hertz: f32) -> f32 {
    let (mut re, mut im) = (0.0, 0.0);
    for (at, byte) in samples.iter().enumerate() {
        let (sin, cos) = angle(hertz, at).sin_cos();
        re += linear(*byte) * cos;
        im += linear(*byte) * sin;
    }
    2.0 * re.hypot(im) / samples.len().max(1) as f32
}

/// `counts[listener][speaker]`: frames in which the listener heard the speaker.
pub(super) type Heard = [[usize; 3]; 3];
fn note(heard: &mut [usize; 3], samples: &[u8]) {
    for (speaker, hertz) in TONES.into_iter().enumerate() {
        heard[speaker] += usize::from(strength(samples, hertz) > HEARD);
    }
}

/// What was heard from one moment to a later one.
pub(super) fn between(before: Heard, after: Heard) -> Heard {
    let count =
        |listener: usize, speaker: usize| after[listener][speaker] - before[listener][speaker];
    std::array::from_fn(|listener| std::array::from_fn(|speaker| count(listener, speaker)))
}

/// All three talk without a pause while `story` runs, and half a second more.
/// `counts` is kept up to date, so that the story can read it on its way.
pub(super) async fn while_all_talk<T>(
    remote: &mut Party,
    (person, handle): (&mut Consulted, u16),
    phone: &Phone,
    counts: &Cell<Heard>,
    story: impl std::future::Future<Output = T>,
) -> T {
    let voices = TONES.map(frame_of);
    let mut story = std::pin::pin!(story);
    let mut tick = tokio::time::interval(AUDIO_FRAME_PERIOD);
    let mut heard = counts.get();
    let mut bytes = [0; 4096];
    let mut done: Option<(T, Instant)> = None;
    loop {
        tokio::select! {
            result = &mut story, if done.is_none() => done = Some((result, Instant::now())),
            _ = tick.tick() => {
                let _ = remote.say(voices[0].clone());
                person.say(handle, voices[1].clone());
                phone.say(&voices[2]).await;
            }
            Ok(frame) = remote.client.receive_native_media_datagram() => {
                if let Some((_, samples, _)) = pcmu_payload(&frame) {
                    note(&mut heard[0], &samples);
                }
            }
            Ok(frame) = person.client.receive_native_media_datagram() => {
                if let Some((_, samples, _)) = pcmu_payload(&frame) {
                    note(&mut heard[1], &samples);
                }
            }
            Ok((n, _)) = phone.media.recv_from(&mut bytes) => {
                // The fixed RTP header is twelve bytes long.
                if n > 12 && bytes[1] & 0x7f == 0 {
                    note(&mut heard[2], &bytes[12..n]);
                }
            }
        }
        counts.set(heard);
        if done
            .as_ref()
            .is_some_and(|(_, at)| at.elapsed() >= Duration::from_millis(500))
        {
            return done.unwrap().0;
        }
    }
}

#[test]
fn a_tone_is_told_from_the_others_and_a_short_piece_of_it_is_noticed() {
    for (speaker, hertz) in TONES.into_iter().enumerate() {
        let mut heard = [0; 3];
        note(&mut heard, &frame_of(hertz));
        let mut alone = [0; 3];
        alone[speaker] = 1;
        assert_eq!(heard, alone);
        let mut piece = vec![0xff; 160];
        piece[..16].copy_from_slice(&frame_of(hertz)[..16]);
        assert!(strength(&piece, hertz) > HEARD, "{hertz}");
    }
}
