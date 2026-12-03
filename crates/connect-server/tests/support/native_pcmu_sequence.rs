//! Three independent source and sequence markers survive native PCMU mixing.
use super::decode_ulaw;
use std::sync::OnceLock;

// A 20 ms frame has 50 Hz bins. Give each sender disjoint frequency bins so
// simultaneous speakers stay distinguishable even if the observer receives a mix.
// Seven ternary digits identify the actual source quantum, the eighth checks it.
pub(crate) const SAMPLES: usize = 160;
const DIGITS: usize = 7;
pub(crate) const LIMIT: usize = 2187;
const BINS: usize = 75;

struct Tones {
    wave: [[f32; SAMPLES]; BINS],
    coefficient: [f32; BINS],
}

fn tones() -> &'static Tones {
    static TABLE: OnceLock<Tones> = OnceLock::new();
    TABLE.get_or_init(|| {
        let step = std::f32::consts::TAU / SAMPLES as f32;
        Tones {
            wave: std::array::from_fn(|bin| {
                std::array::from_fn(|sample| (step * bin as f32 * sample as f32).cos() * 820.0)
            }),
            coefficient: std::array::from_fn(|bin| 2.0 * (step * bin as f32).cos()),
        }
    })
}

fn bin(digit: usize, source: usize, trit: usize) -> usize {
    3 + digit * 9 + source * 3 + trit
}

fn encode_pcmu(sample: i16) -> u8 {
    let magnitude = sample.unsigned_abs().min(32635) + 132;
    let exponent = magnitude.ilog2() - 7;
    let mantissa = ((magnitude >> (exponent + 3)) & 15) as u8;
    !((u8::from(sample < 0) << 7) | ((exponent as u8) << 4) | mantissa)
}

pub(crate) fn payload(source: usize, mut ordinal: usize) -> [u8; SAMPLES] {
    assert!(ordinal < LIMIT, "pilot source sequence exhausted");
    let mut check = source + 1;
    let mut pcm = [0.0; SAMPLES];
    for digit in 0..=DIGITS {
        let trit = if digit == DIGITS {
            check % 3
        } else {
            ordinal % 3
        };
        check += (digit + 1) * trit;
        ordinal /= 3;
        for (sample, tone) in pcm.iter_mut().zip(&tones().wave[bin(digit, source, trit)]) {
            *sample += tone;
        }
    }
    pcm.map(|sample| encode_pcmu(sample.round() as i16))
}

fn power(pcm: &[f32; SAMPLES], bin: usize) -> f32 {
    let coefficient = tones().coefficient[bin];
    let (mut last, mut previous) = (0.0, 0.0);
    for &sample in pcm {
        let next = sample + coefficient * last - previous;
        previous = last;
        last = next;
    }
    last * last + previous * previous - coefficient * last * previous
}

pub(crate) fn ordinal(pcm: &[f32; SAMPLES], source: usize) -> Option<usize> {
    let mut number = 0;
    let mut place = 1;
    let mut check = source + 1;
    for digit in 0..=DIGITS {
        let mut energies: [(usize, f32); 3] =
            std::array::from_fn(|trit| (trit, power(pcm, bin(digit, source, trit))));
        energies.sort_unstable_by(|a, b| b.1.total_cmp(&a.1));
        let (trit, strongest) = energies[0];
        // Both absolute decoded amplitude and separation from the wrong trits
        // are required. Silence, generic sound and ambiguous bins are unmarked.
        if strongest < (SAMPLES as f32 * 35.0).powi(2) || strongest < 4.0 * energies[1].1 {
            return None;
        }
        if digit == DIGITS {
            return (trit == check % 3).then_some(number);
        }
        number += trit * place;
        place *= 3;
        check += (digit + 1) * trit;
    }
    unreachable!()
}

pub(crate) fn calibrate() {
    let sequences = [37, 420, 1590];
    for mask in [0u8, 1, 2, 4, 3, 5, 6, 7] {
        let sources: [[u8; SAMPLES]; 3] = std::array::from_fn(|i| payload(i, sequences[i]));
        let pcm = std::array::from_fn(|s| {
            let mixed: i32 = (0..3)
                .filter(|i| mask & (1 << i) != 0)
                .map(|i| decode_ulaw(sources[i][s]))
                .sum();
            decode_ulaw(encode_pcmu((mixed / 2) as i16)) as f32
        });
        for (i, seq) in sequences.iter().enumerate() {
            assert_eq!(ordinal(&pcm, i), (mask & (1 << i) != 0).then_some(*seq));
        }
    }
}

#[test]
fn pilot_markers_separate_silence_individual_and_mixed_original_sequences() {
    calibrate();
}
