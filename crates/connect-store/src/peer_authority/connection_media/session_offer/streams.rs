//! What each stream of one live physical connection currently is. It lives
//! only with that connection and names no codec, port or grant.
//!
//! The owner of the control revision changes both under the same lock. An
//! observation that cannot be matched to the described streams never fails
//! the control that made it. It makes the description unavailable instead.
use connect_durable::device_ledger::EndedStream;
use connect_protocol::{
    events::{ConnectionState, StreamState},
    native_audience::AudienceStreamState,
    native_gates::GateStream,
    native_streams::{CodecBinding, SelectionObservation},
};
use std::collections::BTreeSet;

const MAX_REVISION: u64 = 9_007_199_254_740_991;
const MAX_CURRENT: usize = 32;
const MAX_RECORDS: usize = 64;
const ENDED: &str = "ended";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Record {
    id: String,
    medium: String,
    generation: u64,
    state: String,
    revision: u64,
}

#[derive(Default)]
pub(super) struct Ledger {
    /// The control revision these records describe. Zero before readiness.
    revision: u64,
    /// Orders stream changes. It is not the control revision, and it never
    /// restarts, so a stream that comes back cannot repeat a revision.
    counter: u64,
    available: bool,
    records: Vec<Record>,
}

/// What a completed control did to the streams of its connection.
pub(super) enum Change {
    Keep,
    Lose,
    Gates(Vec<GateStream>),
    Replace(Vec<CodecBinding>),
}

impl Change {
    /// A selection may move resources that it could not describe.
    pub(super) fn selection(observed: &SelectionObservation) -> Self {
        match &observed.stream_bindings {
            Some(bindings) => Self::Replace(bindings.clone()),
            None if observed.resources_changed
                || observed.stream_revision != observed.expected_revision =>
            {
                Self::Lose
            }
            None => Self::Keep,
        }
    }
}

/// One stream as the physical commit left it.
struct Cut<'a> {
    id: &'a str,
    medium: Option<&'a str>,
    generation: u64,
    state: &'a str,
}

impl Ledger {
    /// The streams of the commit that made the connection ready.
    pub(super) fn start(&mut self, revision: u64, generation: u64, bindings: &[CodecBinding]) {
        if self.revision == 0 && self.records.is_empty() {
            self.available = self.describe(false, generation, bindings).is_some();
        } else {
            self.available = false;
        }
        self.revision = revision;
    }

    /// Whether a description prepared before readiness belongs to it.
    pub(super) fn confirm(&mut self, revision: u64) {
        self.available &= self.revision == revision;
        self.revision = revision;
    }

    pub(super) fn control(&mut self, from: u64, to: u64, generation: u64, change: Change) {
        match change {
            Change::Keep => {}
            Change::Lose => self.lose(to),
            Change::Gates(streams) => self.gates(from, to, generation, &streams),
            Change::Replace(bindings) => self.replace(from, to, generation, &bindings),
        }
    }

    /// A complete new set of bindings.
    fn replace(&mut self, from: u64, to: u64, generation: u64, bindings: &[CodecBinding]) {
        let current = self.available && self.revision == from;
        self.available = self.describe(current, generation, bindings).is_some();
        self.revision = to;
    }

    /// A physical change whose bindings nobody observed.
    fn lose(&mut self, to: u64) {
        self.available = false;
        self.revision = to;
    }

    fn gates(&mut self, from: u64, to: u64, generation: u64, streams: &[GateStream]) {
        let exact = streams
            .iter()
            .all(|s| s.binding.connection_generation == generation && s.state != ENDED);
        self.apply(
            from,
            to,
            exact,
            streams.iter().map(|s| Cut {
                id: &s.binding.stream_id,
                medium: Some(&s.binding.medium),
                generation: s.binding.stream_generation,
                state: &s.state,
            }),
        );
    }

    /// The gates an atomic route change moved. None says that it moved
    /// routes only, so every stream keeps its own revision.
    pub(super) fn audience(&mut self, from: u64, to: u64, streams: &[AudienceStreamState]) {
        self.apply(
            from,
            to,
            true,
            streams.iter().map(|s| Cut {
                id: &s.stream_id,
                medium: None,
                generation: s.stream_generation,
                state: &s.state,
            }),
        );
    }

    fn apply<'a>(
        &mut self,
        from: u64,
        to: u64,
        exact: bool,
        cuts: impl ExactSizeIterator<Item = Cut<'a>>,
    ) {
        self.available &= exact && self.revision == from;
        self.revision = to;
        if self.available && cuts.len() > 0 {
            self.available = self.set(cuts).is_some();
        }
    }

    fn set<'a>(&mut self, cuts: impl Iterator<Item = Cut<'a>>) -> Option<()> {
        let counter = next(self.counter)?;
        let mut records = self.records.clone();
        for cut in cuts {
            let record = records.iter_mut().find(|r| {
                r.id == cut.id
                    && r.generation == cut.generation
                    && cut.medium.is_none_or(|medium| medium == r.medium)
                    && r.state != ENDED
            })?;
            if !matches!(cut.state, "active" | "paused" | ENDED) {
                return None;
            }
            record.state = cut.state.into();
            record.revision = counter;
        }
        self.counter = counter;
        self.records = records;
        Some(())
    }

    /// `keep` says whether the described states are still the current ones.
    fn describe(&mut self, keep: bool, generation: u64, bindings: &[CodecBinding]) -> Option<()> {
        let counter = next(self.counter)?;
        let mut ids = BTreeSet::new();
        if bindings.len() > MAX_CURRENT {
            return None;
        }
        let mut records = Vec::with_capacity(bindings.len());
        for b in bindings {
            let old = self.records.iter().find(|r| r.id == b.stream_id);
            if !ids.insert(b.stream_id.as_str())
                || b.connection_generation != generation
                || !(1..=MAX_REVISION).contains(&b.stream_generation)
                || !matches!(b.medium.as_str(), "audio" | "video" | "screen" | "data")
                || old.is_some_and(|r| r.medium != b.medium)
            {
                return None;
            }
            let state = old
                .filter(|r| keep && r.state != ENDED)
                .map_or("negotiated", |r| &r.state)
                .to_owned();
            let revision = old
                .filter(|r| r.generation == b.stream_generation && r.state == state)
                .map_or(counter, |r| r.revision);
            records.push(Record {
                id: b.stream_id.clone(),
                medium: b.medium.clone(),
                generation: b.stream_generation,
                state,
                revision,
            });
        }
        let mut ended: Vec<_> = self
            .records
            .iter()
            .filter(|r| !ids.contains(r.id.as_str()))
            .cloned()
            .map(|r| end(r, counter))
            .collect();
        // Only an ended stream may be forgotten, the oldest first.
        ended.sort_by(|a, b| b.revision.cmp(&a.revision).then_with(|| a.id.cmp(&b.id)));
        ended.truncate(MAX_RECORDS - records.len());
        records.extend(ended);
        records.sort_by(|a, b| a.id.cmp(&b.id));
        self.counter = counter;
        self.records = records;
        Some(())
    }

    #[cfg(test)]
    pub(super) fn describes(&self, revision: u64) -> bool {
        self.available && self.revision == revision && !self.records.is_empty()
    }

    /// Nothing, unless every record describes exactly this revision.
    pub(super) fn current(&self, revision: u64, parent: &ConnectionState) -> Vec<StreamState> {
        if !self.available || self.revision != revision {
            return Vec::new();
        }
        self.records
            .iter()
            .map(|r| StreamState {
                stream_id: r.id.clone(),
                session_id: parent.session_id.clone(),
                participant_id: parent.participant_id.clone(),
                connection_id: Some(parent.connection_id.clone()),
                medium: r.medium.clone(),
                state: r.state.clone(),
                revision: r.revision,
            })
            .collect()
    }

    /// The end of the connection ends every stream it ever described, even
    /// when the last change left their other details unknown.
    pub(super) fn ended(&self) -> Vec<EndedStream> {
        let Some(counter) = next(self.counter) else {
            return Vec::new();
        };
        self.records
            .iter()
            .cloned()
            .map(|r| end(r, counter))
            .map(|r| EndedStream {
                id: r.id,
                medium: r.medium,
                revision: r.revision,
            })
            .collect()
    }
}

fn end(mut record: Record, counter: u64) -> Record {
    if record.state != ENDED {
        record.state = ENDED.into();
        record.revision = counter;
    }
    record
}

fn next(counter: u64) -> Option<u64> {
    counter.checked_add(1).filter(|v| *v <= MAX_REVISION)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn binding(id: &str, generation: u64) -> CodecBinding {
        CodecBinding {
            stream_id: id.into(),
            medium: "audio".into(),
            direction: "sendrecv".into(),
            codec: json!({"name":"pcmu","params":{}}),
            stream_local_id: 1,
            stream_generation: generation,
            connection_generation: 1,
        }
    }
    fn gate(id: &str, state: &str) -> GateStream {
        GateStream {
            binding: binding(id, 1),
            state: state.into(),
            source_muted: false,
            held_direction: None,
        }
    }
    fn moved(id: &str, generation: u64, state: &str) -> AudienceStreamState {
        AudienceStreamState {
            stream_id: id.into(),
            stream_generation: generation,
            state: state.into(),
        }
    }
    fn started() -> Ledger {
        let mut ledger = Ledger::default();
        ledger.start(5, 1, &[binding("other", 1), binding("voice", 1)]);
        ledger
    }
    fn read(ledger: &Ledger, revision: u64) -> Vec<(String, String, u64)> {
        let parent = ConnectionState {
            connection_id: "connection".into(),
            session_id: "session".into(),
            participant_id: "participant".into(),
            membership_epoch: 1,
            endpoint_id: "endpoint".into(),
            device_id: "device".into(),
            generation: 1,
            revision: 1,
            stream_revision: Some(revision),
            state: "ready".into(),
            replaces: None,
        };
        ledger
            .current(revision, &parent)
            .into_iter()
            .map(|s| (s.stream_id, s.state, s.revision))
            .collect()
    }
    fn row(id: &str, state: &str, revision: u64) -> (String, String, u64) {
        (id.into(), state.into(), revision)
    }

    #[test]
    fn each_control_moves_only_the_streams_it_changed() {
        let mut ledger = started();
        assert_eq!(
            read(&ledger, 5),
            [row("other", "negotiated", 1), row("voice", "negotiated", 1)]
        );
        ledger.gates(5, 6, 1, &[gate("voice", "paused")]);
        assert!(
            read(&ledger, 5).is_empty(),
            "an old revision is not current"
        );
        assert_eq!(
            read(&ledger, 6),
            [row("other", "negotiated", 1), row("voice", "paused", 2)]
        );
        ledger.audience(6, 7, &[]);
        assert_eq!(read(&ledger, 7)[1], row("voice", "paused", 2));
        ledger.audience(7, 8, &[moved("voice", 1, "active")]);
        assert_eq!(read(&ledger, 8)[1], row("voice", "active", 3));
        // A new codec replaces the stream's resources, not its state.
        ledger.replace(8, 9, 1, &[binding("other", 1), binding("voice", 2)]);
        assert_eq!(
            read(&ledger, 9),
            [row("other", "negotiated", 1), row("voice", "active", 4)]
        );
        ledger.replace(9, 10, 1, &[binding("voice", 2)]);
        assert_eq!(read(&ledger, 10)[0], row("other", "ended", 5));
        ledger.replace(10, 11, 1, &[binding("other", 2), binding("voice", 2)]);
        assert_eq!(read(&ledger, 11)[0], row("other", "negotiated", 6));
    }

    #[test]
    fn an_unmatched_observation_hides_the_streams_until_a_complete_one() {
        type Change = fn(&mut Ledger);
        let changes: [Change; 8] = [
            |l| l.lose(6),
            |l| l.gates(4, 6, 1, &[gate("voice", "paused")]),
            |l| l.gates(5, 6, 2, &[gate("voice", "paused")]),
            |l| l.gates(5, 6, 1, &[gate("missing", "paused")]),
            |l| l.gates(5, 6, 1, &[gate("voice", "unknown")]),
            |l| l.audience(5, 6, &[moved("voice", 2, "paused")]),
            |l| l.replace(5, 6, 2, &[binding("voice", 1)]),
            |l| l.replace(5, 6, 1, &[binding("voice", 1), binding("voice", 1)]),
        ];
        for (n, change) in changes.into_iter().enumerate() {
            let mut ledger = started();
            change(&mut ledger);
            assert!(read(&ledger, 6).is_empty(), "{n}");
            // A gate cannot describe the rest of the streams again.
            ledger.gates(6, 7, 1, &[gate("voice", "paused")]);
            assert!(read(&ledger, 7).is_empty(), "{n}");
            assert_eq!(ledger.ended().len(), 2, "{n}");
            ledger.replace(7, 8, 1, &[binding("voice", 2)]);
            let now = read(&ledger, 8);
            assert_eq!(now[0].1, "ended", "{n}");
            assert_eq!(now[1].1, "negotiated", "{n}");
            assert!(now[1].2 > 1, "{n}");
        }
    }

    #[test]
    fn a_prepared_description_needs_its_own_confirmed_revision() {
        let mut ledger = started();
        ledger.confirm(5);
        assert_eq!(read(&ledger, 5).len(), 2);
        let mut ledger = started();
        ledger.confirm(6);
        assert!(read(&ledger, 6).is_empty());
        let mut ledger = Ledger::default();
        ledger.confirm(3);
        assert!(read(&ledger, 3).is_empty());
        assert!(ledger.ended().is_empty());
    }

    #[test]
    fn an_ended_connection_ends_each_stream_once() {
        let mut ledger = started();
        ledger.replace(5, 6, 1, &[binding("voice", 1)]);
        let ended: Vec<_> = ledger
            .ended()
            .into_iter()
            .map(|s| (s.id, s.revision))
            .collect();
        assert_eq!(ended, [("other".to_string(), 2), ("voice".to_string(), 3)]);
        assert_eq!(ledger.ended().len(), 2, "reading the end changes nothing");
        assert_eq!(read(&ledger, 6)[1], row("voice", "negotiated", 1));
    }

    #[test]
    fn only_ended_streams_are_forgotten_and_a_revision_never_repeats() {
        let mut ledger = Ledger::default();
        ledger.start(1, 1, &[binding("first", 1)]);
        for n in 2..100 {
            ledger.replace(n - 1, n, 1, &[binding(&format!("s-{n}"), 1)]);
            assert!(read(&ledger, n).len() <= MAX_RECORDS);
        }
        assert!(!read(&ledger, 99).iter().any(|s| s.0 == "first"));
        ledger.replace(99, 100, 1, &[binding("first", 2)]);
        let now = read(&ledger, 100);
        let first = now.iter().find(|s| s.0 == "first").unwrap();
        assert_eq!((first.1.as_str(), first.2), ("negotiated", 100));
        let many: Vec<_> = (0..=MAX_CURRENT)
            .map(|n| binding(&format!("m-{n}"), 1))
            .collect();
        ledger.replace(100, 101, 1, &many[..MAX_CURRENT]);
        assert_eq!(read(&ledger, 101).len(), MAX_RECORDS);
        ledger.replace(101, 102, 1, &many);
        assert!(read(&ledger, 102).is_empty());
        ledger.counter = MAX_REVISION;
        ledger.replace(102, 103, 1, &many[..1]);
        assert!(read(&ledger, 103).is_empty());
    }
}
