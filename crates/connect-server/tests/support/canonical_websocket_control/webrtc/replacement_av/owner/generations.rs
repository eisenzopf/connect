//! Read-only Session observations, independent of the actual media checks.
//! A withdrawal and re-grant of the same pair must not pass as continuity.
use super::*;
const OLD: &str = "rtc-connection-0";
const RETAINED: &str = "rtc-connection-1";
type Pair = (u64, u64);
pub(super) struct Original(Pair);

fn directed(f: &Fixture, left: &str) -> Option<Pair> {
    let (outgoing, incoming) = f
        .server
        .service
        .native_audio_pair_for_test(left, RETAINED)?;
    Some((outgoing?, incoming?))
}

fn no_public_audio(f: &Fixture, left: &str) {
    let seen = f.server.service.native_audio_pair_for_test(left, RETAINED);
    assert!(
        matches!(seen, None | Some((None, None))),
        "unexpected directed audio on {left}: {seen:?}"
    );
}

impl Original {
    pub(super) fn capture(f: &Fixture) -> Self {
        let pair = directed(f, OLD).expect("original selected duplex pair");
        assert_ne!(pair.0, pair.1);
        eprintln!("Session OLD audio generations {} and {}", pair.0, pair.1);
        Self(pair)
    }
    pub(super) fn retained(&self, f: &Fixture, candidate: &str) {
        assert_eq!(
            directed(f, OLD),
            Some(self.0),
            "the original audio grants must survive preparation"
        );
        no_public_audio(f, candidate);
    }
    pub(super) fn published(&self, f: &Fixture, candidate: &str) {
        no_public_audio(f, OLD);
        let installed = directed(f, candidate).expect("successor is the only public pair");
        assert_ne!(installed.0, installed.1);
        let (from_old, to_old) = self.0;
        for value in [installed.0, installed.1] {
            assert!(value > from_old.max(to_old), "stale audio generation");
        }
        eprintln!(
            "Session successor audio generations {} and {}, OLD withdrawn",
            installed.0, installed.1
        );
    }
}
