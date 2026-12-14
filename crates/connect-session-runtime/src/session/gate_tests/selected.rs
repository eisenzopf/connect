use super::*;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

impl ProjectionEpoch for AtomicBool {
    fn projection_current(&self) -> bool {
        self.load(Ordering::Acquire)
    }
}

struct Pair(Arc<AtomicBool>, Arc<AtomicBool>);
impl Pair {
    fn fresh() -> Self {
        Self(
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
        )
    }
    fn edge(&self, s: &Session, source: &str, receiver: &str) -> ProjectedEdge {
        self.stamped(s, source, receiver, 0)
    }
    fn stamped(&self, s: &Session, source: &str, receiver: &str, offset: u64) -> ProjectedEdge {
        ProjectedEdge::new(
            e(source, receiver),
            s.attachment(&c(source)).unwrap().generation + offset,
            s.attachment(&c(receiver)).unwrap().generation,
            &self.0,
            &self.1,
        )
    }
}

#[test]
fn exact_direction_and_generation_survive_only_an_unchanged_selection() {
    let mut s = session();
    let anchor = c("a");
    let peer = c("r");
    let generation = s.attachment(&anchor).unwrap().generation;
    let mut pair = Pair::fresh();
    let apply = |s: &mut Session, pair: &Pair| {
        let edge = pair.edge(s, "a", "r");
        s.project_selected(&anchor, generation, vec![edge]).unwrap()
    };
    let current = |s: &Session| s.directed_audio_generation(&anchor, &peer);
    assert_eq!(current(&s), None);
    assert!(!apply(&mut s, &pair).is_empty());
    let initial = current(&s).unwrap();
    assert_eq!(s.directed_audio_generation(&peer, &anchor), None);
    let version = s.route_generation();
    assert!(apply(&mut s, &pair).is_empty());
    assert_eq!(s.route_generation(), version);
    assert_eq!(current(&s), Some(initial));
    pair.1.store(false, Ordering::Release);
    assert_eq!(current(&s), None, "held, revoked receiver cannot grant");
    let old_receiver = std::mem::replace(&mut pair.1, Arc::new(AtomicBool::new(true)));
    apply(&mut s, &pair);
    let new_receiver = current(&s).unwrap();
    assert_ne!(new_receiver, initial);
    drop(old_receiver);
    pair.0 = Arc::new(AtomicBool::new(true));
    assert_eq!(
        current(&s),
        None,
        "dropped publisher cannot still authorize"
    );
    apply(&mut s, &pair);
    let new_sender = current(&s).unwrap();
    assert_ne!(new_receiver, new_sender);
    s.project_selected(&anchor, generation, vec![]).unwrap();
    assert_eq!(current(&s), None);
    apply(&mut s, &pair);
    assert_ne!(current(&s).unwrap(), new_sender);
    s.detach(&peer);
    assert_eq!(current(&s), None);
}

#[test]
fn projection_validates_the_whole_pair_before_editing_any_direction() {
    let mut s = session();
    let anchor = c("a");
    let generation = s.attachment(&anchor).unwrap().generation;
    let pair = Pair::fresh();
    let existing = pair.edge(&s, "r", "a");
    s.project_selected(&anchor, generation, vec![existing])
        .unwrap();
    let old = s.directed_audio_generation(&c("r"), &anchor).unwrap();
    let dropped_port = Pair::fresh().edge(&s, "a", "r");
    for invalid in [
        pair.stamped(&s, "r", "a", 1),
        pair.edge(&s, "x", "b"),
        dropped_port,
    ] {
        let good = pair.edge(&s, "a", "b");
        assert!(s
            .project_selected(&anchor, generation, vec![good, invalid])
            .is_err());
        assert_eq!(s.directed_audio_generation(&c("r"), &anchor), Some(old));
        assert_eq!(s.directed_audio_generation(&anchor, &c("b")), None);
    }
    assert!(s.project_selected(&anchor, generation + 1, vec![]).is_err());
    assert_eq!(s.directed_audio_generation(&c("r"), &anchor), Some(old));
    s.set_floor(&c("r"), Some(Floor::Muted(o("prepare"))));
    assert!(s
        .project_selected(&anchor, generation, vec![pair.edge(&s, "a", "r")])
        .is_err());
    assert_eq!(s.directed_audio_generation(&c("r"), &anchor), None);
}

#[test]
fn demotion_and_empty_selection_leave_other_parties_programmes_alone() {
    let mut s = session();
    let pair = Pair::fresh();
    for (id, toward, back) in [("r", "a", "r"), ("x", "x", "b")] {
        let generation = s.attachment(&c(id)).unwrap().generation;
        let routes = vec![pair.edge(&s, toward, back), pair.edge(&s, back, toward)];
        s.project_selected(&c(id), generation, routes).unwrap();
    }
    let version = s.directed_audio_generation(&c("b"), &c("x")).unwrap();
    s.restrict_observer(&p("agent")).unwrap();
    assert_eq!(s.directed_audio_generation(&c("a"), &c("r")), None);
    assert!(s.directed_audio_generation(&c("r"), &c("a")).is_some());
    s.project_selected(&c("a"), s.attachment(&c("a")).unwrap().generation, vec![])
        .unwrap();
    assert_eq!(s.edges().count(), 2);
    assert_eq!(s.directed_audio_generation(&c("b"), &c("x")), Some(version));
    s.end();
    assert!(s.edges().next().is_none());
    assert_eq!(s.directed_audio_generation(&c("b"), &c("x")), None);
}

#[test]
fn detached_witness_is_negative_only_and_never_revives() {
    let mut s = session();
    let a = c("a");
    let r = c("r");
    let generation = s.attachment(&a).unwrap().generation;
    let first = Pair::fresh();
    let next = Pair::fresh();
    let apply = |s: &mut Session, pair: &Pair| {
        s.project_selected(&a, generation, vec![pair.edge(s, "a", "r")])
            .unwrap();
    };
    let capture = |s: &Session| {
        let witness = s.directed_audio_witness(&a, &r).unwrap();
        assert!(witness.current());
        assert_eq!(
            Some(witness.generation()),
            s.directed_audio_generation(&a, &r)
        );
        witness
    };
    assert!(s.directed_audio_witness(&a, &r).is_none());
    apply(&mut s, &first);
    let old = capture(&s);
    let copy = old.clone();
    assert!(s.directed_audio_witness(&r, &a).is_none());
    apply(&mut s, &next);
    let fresh = capture(&s);
    assert_ne!(old.generation(), fresh.generation());
    assert!(!old.current() && !copy.current());
    s.project_selected(&a, generation, vec![]).unwrap();
    apply(&mut s, &next);
    assert!(!fresh.current());
    let restored = capture(&s);
    s.set_floor(&a, Some(Floor::Muted(o("private"))));
    s.set_floor(&a, None);
    assert!(!restored.current());
    let last = capture(&s);
    drop(s);
    assert!(!last.current());
}

#[test]
fn held_transport_revocation_and_target_loss_fence_the_packet_witness() {
    let mut s = session();
    let pair = Pair::fresh();
    let a = c("a");
    let generation = s.attachment(&a).unwrap().generation;
    let r = c("r");
    s.project_selected(
        &a,
        generation,
        vec![pair.edge(&s, "a", "r"), pair.edge(&s, "r", "a")],
    )
    .unwrap();
    let outward = s.directed_audio_witness(&a, &r).unwrap();
    let inward = s.directed_audio_witness(&r, &a).unwrap();
    s.withdraw(&p("agent"), Withdrawal::Send, 1);
    assert!(!outward.current() && inward.current());
    pair.0.store(false, Ordering::Release);
    assert!(!inward.current());
    assert!(s.directed_audio_witness(&r, &a).is_none());
}

#[test]
fn video_and_audio_witnesses_end_independently_in_each_direction() {
    let mut s = session();
    let old = c("a");
    let peer = c("r");
    let audio = TrackId::new("audio").unwrap();
    let video = TrackId::new("video").unwrap();
    let edge = |source: &str, receiver: &str, track: &TrackId| Edge {
        source: c(source),
        receiver: c(receiver),
        track: track.clone(),
    };
    let inbound = edge("r", "a", &video);
    for item in [
        inbound.clone(),
        edge("r", "a", &audio),
        edge("a", "r", &audio),
        edge("a", "r", &video),
    ] {
        s.subscribe(item).unwrap();
    }
    let retired = s.directed_witness(&peer, &old, &video).unwrap();
    let a = s.directed_audio_witness(&peer, &old).unwrap();
    let b = s.directed_audio_witness(&old, &peer).unwrap();
    let v = s.directed_witness(&old, &peer, &video).unwrap();
    s.set_programme(&old, &[(peer.clone(), audio.clone())])
        .unwrap();
    assert!(!retired.current());
    assert!(a.current() && b.current() && v.current());
    s.subscribe(inbound).unwrap();
    let current = s.directed_witness(&peer, &old, &video).unwrap();
    assert_ne!(current.generation(), retired.generation());
    assert!(!retired.current());
    s.withdraw(&p("customer"), Withdrawal::Receive, 1);
    assert!(!b.current() && !v.current());
    assert!(current.current() && a.current());
    s.detach(&peer);
    assert!(!current.current() && !a.current());
}
