//! The Session owner releases an ordinary worker after Core has already
//! moved the participant. The late callback may retire only its own offer.
use super::*;
use crate::{
    AdmitOutcome, AttachmentState, CutOutcome, Direction, Edge, Effect, MoveRequest, MoveVariant,
    Negotiation, Permit, ReceiptState, Session, TrackKey,
};

fn ready(session: &mut Session, n: &str, generation: u64) -> Negotiation {
    let offer = session
        .accepted_offer(spec(n), request(n), generation, allowed())
        .unwrap();
    session.answer_offer(&offer, answer(1)).unwrap();
    session.ready_offer(&offer, ready_report()).unwrap();
    offer
}

fn attach(session: &mut Session, id: &str) -> u64 {
    session.attach(cid(id), pid("alice")).unwrap()
}

#[test]
fn release_of_a_published_incumbent_cannot_retire_its_live_successor() {
    let (mut s, g) = bound_session();
    let old = ready(&mut s, "1", g);
    let mut from = cid("core-1");
    let peer = cid("remote");
    s.permit(
        &pid("bob"),
        Some(Permit {
            epoch: 1,
            may_send: true,
            may_receive: true,
        }),
    );
    s.attach(peer.clone(), pid("bob")).unwrap();
    let audio = TrackId::new("audio").unwrap();
    for (source, receiver) in [(&from, &peer), (&peer, &from)] {
        s.subscribe(Edge {
            source: source.clone(),
            receiver: receiver.clone(),
            track: audio.clone(),
        })
        .unwrap();
    }
    let mut witnesses = None;
    for (name, revision) in [("core-2", 1), ("core-3", 2)] {
        let to = cid(name);
        let attached = attach(&mut s, name);
        let original = oid(name);
        let required: Vec<_> = [Direction::Receive, Direction::Send]
            .into_iter()
            .map(|direction| TrackKey {
                track: audio.clone(),
                direction,
            })
            .collect();
        let request = MoveRequest {
            engagement: crate::SessionEngagement::Active,
            expected_revision: revision,
            original: original.clone(),
            digest: format!("move-{name}"),
            variant: MoveVariant::ReplaceAttachment {
                participant: pid("alice"),
                old: from.clone(),
                new: to.clone(),
            },
            required: required.clone(),
            deadline: 100,
            drain: None,
            durable: false,
            successor_may_receive: [peer.clone()].into(),
        };
        let AdmitOutcome::Accepted(effects) = s.admit(request).unwrap() else {
            panic!("accepted move expected")
        };
        let generation = effects
            .iter()
            .find_map(|e| match e {
                Effect::Prepare { generation, .. } => Some(*generation),
                _ => None,
            })
            .unwrap();
        for track in &required {
            s.observe_ready(&original, track, generation);
        }
        let plan = s.begin_cut(&original, revision * 2).unwrap();
        s.complete_cut(&plan.attempt, CutOutcome::Published, revision * 2 + 1)
            .unwrap();
        let installed = s.attachment(&to).unwrap().generation;
        assert_ne!(attached, installed);
        assert_eq!(s.attachment(&from).unwrap().state, AttachmentState::Retired);
        let out = s.directed_audio_witness(&to, &peer).unwrap();
        let incoming = s.directed_audio_witness(&peer, &to).unwrap();
        if revision == 1 {
            let effects = applied(s.release_offer(&old));
            assert!(
                matches!(durables(&effects)[..],[Durable::Retired{fact,..}] if fact.connection==cid("c-1"))
            );
        }
        assert_eq!(s.release_offer(&old), Observed::Stale);
        assert!(s.answer_offer(&old, answer(1)).is_err());
        assert!(s.ready_offer(&old, ready_report()).is_err());
        assert!(s.detach(&cid("core-1")).is_empty());
        assert!(out.current() && incoming.current());
        assert_eq!(s.attachment(&to).unwrap().generation, installed);
        assert_eq!(s.attachment(&to).unwrap().state, AttachmentState::Active);
        assert_eq!(
            s.receipt(&original).unwrap().state,
            ReceiptState::Published {
                route_generation: plan.attempt.route_generation
            }
        );
        assert_eq!(s.topology_revision(), revision + 1);
        // Only the successor's own retirement ends what it was granted.
        let retired = witnesses.replace((out, incoming));
        if let Some((out, incoming)) = retired {
            assert!(!out.current() && !incoming.current());
        }
        from = to;
    }
    let (out, incoming) = witnesses.unwrap();
    assert!(out.current() && incoming.current());
    s.detach(&from);
    assert!(!out.current() && !incoming.current());
}

#[test]
fn an_evicted_original_cannot_consume_a_new_ticket_for_the_same_public_name() {
    let (mut s, g) = bound_session();
    let old = ready(&mut s, "1", g);
    applied(s.release_offer(&old));
    s.detach(&cid("core-1"));
    // The Session book retains one terminal. A second release evicts it.
    let other = attach(&mut s, "core-2");
    let second = ready(&mut s, "2", other);
    applied(s.release_offer(&second));
    s.detach(&cid("core-2"));
    let fresh = attach(&mut s, "core-3");
    let mut spec = spec("1");
    spec.generation = 3;
    spec.runtime_connection = rid("core-3");
    let issued = s
        .accepted_offer(spec, request("1"), fresh, allowed())
        .unwrap();
    assert_eq!(s.release_offer(&old), Observed::Stale);
    assert!(s.answer_offer(&old, answer(1)).is_err());
    s.answer_offer(&issued, answer(3)).unwrap();
    let report = ReadyReport {
        streams: answer(3).streams,
        ..ready_report()
    };
    let done = s.ready_offer(&issued, report).unwrap();
    assert!(
        matches!(done,Durable::Finished{fact,outcome:OfferOutcome::Completed,..} if fact.generation==3 && fact.connection==cid("c-1"))
    );
    assert_eq!(s.release_offer(&old), Observed::Stale);
    let effects = applied(s.release_offer(&issued));
    assert!(matches!(durables(&effects)[..],[Durable::Retired{fact,..}] if fact.generation==4));
}

#[test]
fn reopened_session_rejects_an_old_worker_even_if_every_local_counter_matches() {
    let (mut prior, generation) = bound_session();
    let old = ready(&mut prior, "1", generation);
    // The replacement Session intentionally reuses every public name, first
    // runtime connection, first generation, first attempt and participant.
    let (mut current, reopened) = bound_session();
    assert_eq!(generation, reopened);
    let new = ready(&mut current, "1", reopened);
    assert_eq!(current.release_offer(&old), Observed::Stale);
    assert_eq!(prior.release_offer(&new), Observed::Stale);
    for (owner, own) in [(&mut prior, &old), (&mut current, &new)] {
        let effects = applied(owner.release_offer(own));
        let events = durables(&effects);
        let [Durable::Retired { fact, .. }] = events[..] else {
            panic!("one retirement")
        };
        assert_eq!(fact.connection, cid("c-1"));
        assert_eq!(fact.generation, 2);
        assert_eq!(owner.release_offer(own), Observed::Stale);
    }
}
