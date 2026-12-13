//! The rvoip facts the C3 target path needs beyond [`ParticipantControl`]
//! (`crate::replace::control`): the WebRTC reservation of a WebSocket
//! target, the resource start, the accepted plan's streams and the live
//! readiness facts (controller revision, confirmed generation, prerolls).
//! connect-service's target handlers ask through this trait; E-a implements
//! it over rvoip Core next to `RvoipParticipantControl`. Nothing here reads
//! the Store or waits: every answer is the adapter's current observation.
//!
//! [`ParticipantControl`]: crate::replace::control::ParticipantControl
use crate::replace::live::LiveRefusal;
use crate::replace::target::{Observed, ReadyFacts, Stream};
use std::sync::Mutex;

/// What the target path asks rvoip (implemented by E-a).
pub trait TargetControl: Send + Sync + 'static {
    /// Reserve the WebRTC binding for a WebSocket target on physical binding
    /// `physical`; the reservation's ID.
    fn reserve_webrtc(&self, original: &str, physical: u64) -> Result<u64, LiveRefusal>;
    /// After Core prepared the device: the replacement connection is live
    /// and held by the credential of `principal`.
    fn observed(&self, original: &str, connection: &str, principal: &str) -> Observed;
    /// Start the target's media resources, bounded by `until` (Unix
    /// seconds). True only when they started.
    fn start(&self, original: &str, connection: &str, until: i64) -> bool;
    /// The accepted plan's negotiated streams, for the readiness gate.
    fn streams(&self, original: &str, connection: &str) -> Vec<Stream>;
    /// The live facts a decoder observation is admitted against.
    fn ready_facts(&self, original: &str, connection: &str) -> ReadyFacts;
    /// Whether the private audio and video prerolls are current.
    fn prerolls(&self, original: &str) -> (bool, bool);
}

/// The test fake: answers what it was told, records nothing else.
pub struct FakeTargetControl {
    pub webrtc: Mutex<Result<u64, LiveRefusal>>,
    pub observed: Mutex<Observed>,
    pub started: Mutex<bool>,
    pub streams: Mutex<Vec<Stream>>,
    pub facts: Mutex<ReadyFacts>,
    pub prerolls: Mutex<(bool, bool)>,
    /// `(method, original, connection)` per call.
    pub calls: Mutex<Vec<(&'static str, String, String)>>,
}

impl Default for FakeTargetControl {
    fn default() -> Self {
        Self {
            webrtc: Mutex::new(Err(LiveRefusal::Missing("webrtc reservation"))),
            observed: Mutex::new(Observed {
                replacement_live: true,
                same_credential: true,
            }),
            started: Mutex::new(true),
            streams: Mutex::new(Vec::new()),
            facts: Mutex::new(ReadyFacts {
                committed: false,
                cancelled: false,
                replacement_live: true,
                controller_revision: 2,
                confirmed_generation: None,
            }),
            prerolls: Mutex::new((true, true)),
            calls: Mutex::new(Vec::new()),
        }
    }
}

impl FakeTargetControl {
    fn call(&self, method: &'static str, original: &str, connection: &str) {
        self.calls.lock().unwrap_or_else(|p| p.into_inner()).push((
            method,
            original.to_owned(),
            connection.to_owned(),
        ));
    }
}

fn get<T: Clone>(m: &Mutex<T>) -> T {
    m.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

impl TargetControl for FakeTargetControl {
    fn reserve_webrtc(&self, original: &str, _physical: u64) -> Result<u64, LiveRefusal> {
        self.call("reserve_webrtc", original, "");
        get(&self.webrtc)
    }
    fn observed(&self, original: &str, connection: &str, _principal: &str) -> Observed {
        self.call("observed", original, connection);
        get(&self.observed)
    }
    fn start(&self, original: &str, connection: &str, _until: i64) -> bool {
        self.call("start", original, connection);
        get(&self.started)
    }
    fn streams(&self, original: &str, connection: &str) -> Vec<Stream> {
        self.call("streams", original, connection);
        get(&self.streams)
    }
    fn ready_facts(&self, original: &str, connection: &str) -> ReadyFacts {
        self.call("ready_facts", original, connection);
        get(&self.facts)
    }
    fn prerolls(&self, original: &str) -> (bool, bool) {
        self.call("prerolls", original, "");
        get(&self.prerolls)
    }
}
