//! Behaviour tests for one Connection's lifetime. No storage is involved:
//! each test reads the effects a turn returns and the book's own views.
use super::*;
use crate::ids::{ParticipantId, TrackId};
use crate::Lane;

pub(super) fn pid(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
pub(super) fn cid(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
pub(super) fn oid(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
pub(super) fn rid(s: &str) -> RuntimeConnectionId {
    RuntimeConnectionId::new(s).unwrap()
}

pub(super) fn offer() -> Offer {
    Offer {
        streams: vec![
            OfferedStream {
                id: TrackId::new("audio").unwrap(),
                medium: Medium::Audio,
                direction: StreamDirection::SendRecv,
                codecs: vec!["opus".into(), "g.711-mu".into()],
            },
            OfferedStream {
                id: TrackId::new("video").unwrap(),
                medium: Medium::Video,
                direction: StreamDirection::SendOnly,
                codecs: vec!["vp8".into()],
            },
        ],
    }
}

pub(super) fn spec(n: &str) -> PrepareSpec {
    PrepareSpec {
        connection: cid(&format!("c-{n}")),
        participant: pid("alice"),
        membership_epoch: 1,
        endpoint: EndpointId::new("ep-laptop").unwrap(),
        runtime_connection: rid(&format!("core-{n}")),
        generation: 1,
        replaces: None,
        offer_original: oid(&format!("op-{n}")),
        offer: offer(),
        recipients: [pid("alice"), pid("bob")].into(),
    }
}

pub(super) fn request(n: &str) -> OfferRequest {
    OfferRequest {
        original: oid(&format!("op-{n}")),
        connection: cid(&format!("c-{n}")),
        digest: format!("digest-{n}"),
        deadline: 100,
    }
}

pub(super) fn answer(generation: u64) -> Answer {
    Answer {
        streams: vec![NegotiatedStream {
            id: TrackId::new("audio").unwrap(),
            medium: Medium::Audio,
            direction: StreamDirection::SendRecv,
            codec: "opus".into(),
            local_id: 1,
            stream_generation: 1,
            connection_generation: generation,
        }],
    }
}

const READY: ReadyReport = ReadyReport {
    stream_revision: 1,
    participant_revision: 1,
};

fn accepted(admit: OfferAdmit) -> Effects {
    match admit {
        OfferAdmit::Accepted(e) => e,
        other => panic!("expected Accepted, got {other:?}"),
    }
}

fn applied(o: Observed) -> Effects {
    match o {
        Observed::Applied(e) => e,
        other => panic!("expected Applied, got {other:?}"),
    }
}

fn attempt_of(effects: &[ConnectionEffect]) -> AttemptId {
    effects
        .iter()
        .find_map(|e| match e {
            ConnectionEffect::Negotiate { attempt, .. } => Some(*attempt),
            _ => None,
        })
        .expect("negotiate effect")
}

fn durables(effects: &[ConnectionEffect]) -> Vec<&Durable> {
    effects
        .iter()
        .filter_map(|e| match e {
            ConnectionEffect::Durable(d) => Some(d),
            _ => None,
        })
        .collect()
}

/// Offer and let the store commit the acceptance. Returns the attempt.
fn negotiating(book: &mut ConnectionBook, n: &str) -> AttemptId {
    let offered = accepted(book.offer(request(n), 0).unwrap());
    assert!(!offered
        .iter()
        .any(|e| matches!(e, ConnectionEffect::Negotiate { .. })));
    attempt_of(&book.reserved(&oid(&format!("op-{n}")), 1).unwrap())
}

/// Prepare, offer, commit, answer and ready. Returns the attempt.
fn ready_connection(book: &mut ConnectionBook, n: &str) -> AttemptId {
    book.prepare(spec(n)).unwrap();
    let a = negotiating(book, n);
    applied(book.answered(&rid(&format!("core-{n}")), a, answer(1)));
    applied(book.ready(&rid(&format!("core-{n}")), a, READY, 5));
    a
}

#[test]
fn full_lifetime_writes_accepted_finished_retired_and_nothing_else() {
    let mut book = ConnectionBook::new(8);
    let mut all = Vec::new();

    let prepared = book.prepare(spec("1")).unwrap();
    assert!(durables(&prepared).is_empty(), "prepare is not durable");
    assert!(matches!(prepared[..], [ConnectionEffect::Hint { .. }]));
    all.extend(prepared);

    let offered = accepted(book.offer(request("1"), 0).unwrap());
    assert!(matches!(
        durables(&offered)[..],
        [Durable::Accepted { deadline: 100, .. }]
    ));
    let started = book.reserved(&oid("op-1"), 1).unwrap();
    assert!(durables(&started).is_empty());
    let a = attempt_of(&started);
    assert!(offered
        .iter()
        .any(|e| matches!(e, ConnectionEffect::Schedule { at: 100, .. })));
    all.extend(offered);

    let answered = applied(book.answered(&rid("core-1"), a, answer(1)));
    assert!(answered.is_empty(), "an answer writes nothing");
    assert_eq!(
        book.status(&oid("op-1")).unwrap().phase,
        OfferPhase::Answered
    );

    let ready = applied(book.ready(&rid("core-1"), a, READY, 7));
    match durables(&ready)[..] {
        [Durable::Finished {
            outcome: OfferOutcome::Completed,
            fact,
            readiness: Some(r),
            recipients,
            ..
        }] => {
            assert_eq!(fact.state, ConnectionState::Ready);
            assert_eq!(fact.generation, 1);
            assert_eq!(fact.stream_revision, Some(1));
            assert_eq!(r.streams, answer(1).streams);
            assert_eq!(recipients, &book.recipients_of(&cid("c-1")));
        }
        ref other => panic!("{other:?}"),
    }
    all.extend(ready);
    let view = book.get(&cid("c-1")).unwrap();
    assert_eq!(view.fact.state, ConnectionState::Ready);
    assert_eq!(view.observed_at, Some(7));
    assert_eq!(view.attempt, Some(a), "ready keeps its physical binding");

    let retiring = book.retire(&cid("c-1"), RetireCause::Ended).unwrap();
    assert!(matches!(
        retiring[..],
        [ConnectionEffect::Release { generation: 1, .. }]
    ));
    assert_eq!(
        book.get(&cid("c-1")).unwrap().fact.state,
        ConnectionState::Retiring
    );
    assert!(durables(&retiring).is_empty(), "retiring is transient");
    all.extend(retiring);

    let retired = applied(book.released(&rid("core-1"), a));
    match durables(&retired)[..] {
        [Durable::Retired { fact, cause, .. }] => {
            assert_eq!(*cause, RetireCause::Ended);
            assert_eq!(fact.state, ConnectionState::Retired);
            assert_eq!(fact.generation, 2, "retirement advances the generation");
        }
        ref other => panic!("{other:?}"),
    }
    all.extend(retired);

    assert_eq!(durables(&all).len(), 3);
    assert_eq!(
        book.stats(),
        BookStats {
            resident: 1,
            live: 0,
            bound_attempts: 0,
            retained_terminal: 1
        }
    );
}

#[test]
fn negotiation_starts_only_after_the_acceptance_commits() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let offered = accepted(book.offer(request("1"), 0).unwrap());
    assert!(!offered
        .iter()
        .any(|e| matches!(e, ConnectionEffect::Negotiate { .. })));
    assert_eq!(
        book.status(&oid("op-1")).unwrap().phase,
        OfferPhase::Reserving
    );
    assert_eq!(book.get(&cid("c-1")).unwrap().attempt, None);

    let started = book.reserved(&oid("op-1"), 1).unwrap();
    attempt_of(&started);
    assert!(
        book.reserved(&oid("op-1"), 1).unwrap().is_empty(),
        "duplicate confirm"
    );
}

#[test]
fn a_failed_reservation_records_nothing_and_allows_a_new_offer() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    accepted(book.offer(request("1"), 0).unwrap());
    assert!(book.reservation_failed(&oid("op-1")).unwrap().is_empty());
    assert_eq!(book.status(&oid("op-1")), None);
    let again = accepted(book.offer(request("1"), 0).unwrap());
    assert_eq!(durables(&again).len(), 1);
}

#[test]
fn replay_returns_status_and_another_digest_conflicts() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    negotiating(&mut book, "1");
    match book.offer(request("1"), 1).unwrap() {
        OfferAdmit::Replay(s) => assert_eq!(s.phase, OfferPhase::Negotiating),
        other => panic!("{other:?}"),
    }
    let mut other = request("1");
    other.digest = "different".into();
    assert_eq!(book.offer(other, 1), Err(ConnectionError::Conflict));
    let mut foreign = request("1");
    foreign.original = oid("op-someone-else");
    assert_eq!(book.offer(foreign, 1), Err(ConnectionError::Conflict));
}

#[test]
fn stale_and_foreign_reports_change_nothing() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    let wrong = AttemptId(a.0 + 99);
    let before = book.get(&cid("c-1"));
    assert_eq!(
        book.answered(&rid("core-1"), wrong, answer(1)),
        Observed::Stale
    );
    assert_eq!(book.ready(&rid("core-1"), wrong, READY, 1), Observed::Stale);
    assert_eq!(book.released(&rid("core-1"), wrong), Observed::Stale);
    assert_eq!(book.refused(&rid("core-unknown"), a), Observed::Stale);
    assert_eq!(book.get(&cid("c-1")), before);
}

type Mutation = Box<dyn Fn(&mut Answer)>;

#[test]
fn answers_must_narrow_the_offer() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    let r = rid("core-1");
    let bad: Vec<Mutation> = vec![
        Box::new(|x| x.streams[0].connection_generation = 2),
        Box::new(|x| x.streams[0].codec = "h264".into()),
        Box::new(|x| x.streams[0].medium = Medium::Video),
        Box::new(|x| x.streams[0].id = TrackId::new("screen").unwrap()),
        Box::new(|x| x.streams[0].stream_generation = 0),
        Box::new(|x| x.streams.clear()),
        Box::new(|x| {
            let dup = x.streams[0].clone();
            x.streams.push(dup)
        }),
        // Offered send-only; an answer may not widen it to receive.
        Box::new(|x| {
            x.streams[0] = NegotiatedStream {
                id: TrackId::new("video").unwrap(),
                medium: Medium::Video,
                direction: StreamDirection::SendRecv,
                codec: "vp8".into(),
                local_id: 2,
                stream_generation: 1,
                connection_generation: 1,
            }
        }),
    ];
    for mutate in bad {
        let mut x = answer(1);
        mutate(&mut x);
        assert_eq!(book.answered(&r, a, x), Observed::Invalid);
    }
    assert_eq!(
        book.ready(&r, a, READY, 1),
        Observed::Invalid,
        "ready before answer"
    );
    applied(book.answered(&r, a, answer(1)));
    assert_eq!(book.answered(&r, a, answer(1)), Observed::Duplicate);
    let mut changed = answer(1);
    changed.streams[0].codec = "g.711-mu".into();
    assert_eq!(book.answered(&r, a, changed), Observed::Invalid);
    let zero = ReadyReport {
        stream_revision: 0,
        participant_revision: 1,
    };
    assert_eq!(book.ready(&r, a, zero, 1), Observed::Invalid);
    applied(book.ready(&r, a, READY, 1));
    assert_eq!(book.ready(&r, a, READY, 2), Observed::Duplicate);
}

#[test]
fn cancel_while_acceptance_pends_finishes_only_once_committed() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    accepted(book.offer(request("1"), 0).unwrap());
    assert!(
        book.cancel(&oid("op-1")).unwrap().is_empty(),
        "nothing may name an original the store has not accepted"
    );
    assert_eq!(
        book.status(&oid("op-1")).unwrap().phase,
        OfferPhase::Aborting(OfferOutcome::Cancelled)
    );
    assert!(book.cancel(&oid("op-1")).unwrap().is_empty());
    let effects = book.reserved(&oid("op-1"), 1).unwrap();
    assert!(
        !effects
            .iter()
            .any(|e| matches!(e, ConnectionEffect::Negotiate { .. })),
        "a stopped original never negotiates"
    );
    match durables(&effects)[..] {
        [Durable::Finished {
            outcome: OfferOutcome::Cancelled,
            fact,
            readiness: None,
            ..
        }] => {
            assert_eq!(fact.state, ConnectionState::Retired);
            assert_eq!(fact.generation, 2);
        }
        ref other => panic!("{other:?}"),
    }
    assert_eq!(book.cancel(&oid("op-1")), Err(ConnectionError::Finished));
    assert!(
        book.reserved(&oid("op-1"), 1).unwrap().is_empty(),
        "duplicate"
    );
    assert_eq!(
        book.reservation_failed(&oid("op-1")),
        Err(ConnectionError::WrongState),
        "a refusal after the commit contradicts the store"
    );
}

#[test]
fn a_refused_acceptance_after_a_cancel_records_nothing() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    accepted(book.offer(request("1"), 0).unwrap());
    assert!(book.cancel(&oid("op-1")).unwrap().is_empty());
    // ORCH-OPERATION/offer-reserve-refused-cancelling ends the
    // previously visible declaration. Only that local hint can escape.
    let refused = book.reservation_failed(&oid("op-1")).unwrap();
    assert!(durables(&refused).is_empty());
    assert!(
        matches!(refused.as_slice(),[ConnectionEffect::Hint{fact,..}] if fact.state==ConnectionState::Retired && fact.generation==2)
    );
    let view = book.get(&cid("c-1")).unwrap();
    assert_eq!(view.fact.state, ConnectionState::Retired);
    assert_eq!(view.fact.generation, 2);
    assert_eq!(book.stats().live, 0);
    assert!(book.offer(request("1"), 1).is_err());
    assert_eq!(view.offer, None);
    assert!(
        book.reserved(&oid("op-1"), 1).is_err(),
        "nothing left to start"
    );
}

#[test]
fn a_deadline_while_acceptance_pends_waits_for_the_store() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    accepted(book.offer(request("1"), 0).unwrap());
    assert!(book.expire(&oid("op-1"), 100).is_empty());
    let done = book.reserved(&oid("op-1"), 1).unwrap();
    assert!(matches!(
        durables(&done)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Expired,
            ..
        }]
    ));
}

#[test]
fn a_retire_while_acceptance_pends_ends_the_connection_either_way() {
    // Committed: one Finished(Ended) record retires it.
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    accepted(book.offer(request("1"), 0).unwrap());
    assert!(book
        .retire(&cid("c-1"), RetireCause::Revoked)
        .unwrap()
        .is_empty());
    let done = book.reserved(&oid("op-1"), 1).unwrap();
    assert!(matches!(
        durables(&done)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Ended,
            ..
        }]
    ));
    assert_eq!(
        book.get(&cid("c-1")).unwrap().fact.state,
        ConnectionState::Retired
    );

    // Refused: nothing recorded, the Connection still retires, as a hint.
    book.prepare(spec("2")).unwrap();
    accepted(book.offer(request("2"), 0).unwrap());
    book.retire(&cid("c-2"), RetireCause::Revoked).unwrap();
    let refused = book.reservation_failed(&oid("op-2")).unwrap();
    assert!(matches!(refused[..], [ConnectionEffect::Hint { .. }]));
    let view = book.get(&cid("c-2")).unwrap();
    assert_eq!(view.fact.state, ConnectionState::Retired);
    assert_eq!(view.retired, Some(RetireCause::Revoked));

    // A deadline first, then a retire, then a refusal: still retired.
    book.prepare(spec("3")).unwrap();
    accepted(book.offer(request("3"), 0).unwrap());
    assert!(book.expire(&oid("op-3"), 100).is_empty());
    assert!(book
        .retire(&cid("c-3"), RetireCause::Ended)
        .unwrap()
        .is_empty());
    let refused = book.reservation_failed(&oid("op-3")).unwrap();
    assert!(matches!(refused[..], [ConnectionEffect::Hint { .. }]));
    assert_eq!(
        book.get(&cid("c-3")).unwrap().fact.state,
        ConnectionState::Retired
    );
    assert_eq!(book.stats().live, 0);
}

#[test]
fn a_refusal_after_negotiation_started_is_rejected_and_changes_nothing() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    negotiating(&mut book, "1");
    let before = book.get(&cid("c-1"));
    assert_eq!(
        book.reservation_failed(&oid("op-1")),
        Err(ConnectionError::WrongState)
    );
    assert_eq!(book.get(&cid("c-1")), before);
}

#[test]
fn cancel_during_negotiation_aborts_and_finishes_on_release() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    applied(book.answered(&rid("core-1"), a, answer(1)));
    let effects = book.cancel(&oid("op-1")).unwrap();
    assert!(matches!(effects[..], [ConnectionEffect::Abort { attempt, .. }] if attempt == a));
    assert!(book.cancel(&oid("op-1")).unwrap().is_empty());
    // Late readiness from the aborted attempt never completes the original.
    assert_eq!(book.ready(&rid("core-1"), a, READY, 3), Observed::Stale);
    let done = applied(book.released(&rid("core-1"), a));
    assert!(matches!(
        durables(&done)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Cancelled,
            ..
        }]
    ));
    assert_eq!(book.stats().bound_attempts, 0);
    assert_eq!(book.released(&rid("core-1"), a), Observed::Stale);
}

#[test]
fn the_deadline_expires_only_unfinished_originals() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    assert!(book.expire(&oid("op-1"), 99).is_empty(), "early wake");
    let effects = book.expire(&oid("op-1"), 100);
    assert!(matches!(effects[..], [ConnectionEffect::Abort { .. }]));
    assert!(
        book.expire(&oid("op-1"), 101).is_empty(),
        "already aborting"
    );
    let done = applied(book.refused(&rid("core-1"), a));
    assert!(matches!(
        durables(&done)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Expired,
            ..
        }]
    ));

    // A ready Connection ignores its old deadline.
    let b = ready_connection(&mut book, "2");
    assert!(book.expire(&oid("op-2"), 1_000).is_empty());
    assert_eq!(book.get(&cid("c-2")).unwrap().attempt, Some(b));
    assert!(book.expire(&oid("op-unknown"), 1_000).is_empty());
}

#[test]
fn adapter_refusal_and_drop_are_distinct_outcomes() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    let refused = applied(book.refused(&rid("core-1"), a));
    assert!(matches!(
        durables(&refused)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Refused,
            ..
        }]
    ));

    book.prepare(spec("2")).unwrap();
    let b = negotiating(&mut book, "2");
    let dropped = applied(book.released(&rid("core-2"), b));
    assert!(matches!(
        durables(&dropped)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Failed,
            ..
        }]
    ));
}

#[test]
fn uncertain_negotiation_finishes_unknown_and_retires_on_later_release() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    let unknown = applied(book.uncertain(&rid("core-1"), a));
    assert!(matches!(
        durables(&unknown)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Unknown,
            fact: ConnectionFact {
                state: ConnectionState::Unknown,
                ..
            },
            ..
        }]
    ));
    assert_eq!(book.uncertain(&rid("core-1"), a), Observed::Duplicate);
    assert_eq!(
        book.get(&cid("c-1")).unwrap().attempt,
        Some(a),
        "still bound"
    );
    // Cleanup asks once.
    let release = book.retire(&cid("c-1"), RetireCause::Ended).unwrap();
    assert!(matches!(release[..], [ConnectionEffect::Release { .. }]));
    assert!(book
        .retire(&cid("c-1"), RetireCause::Ended)
        .unwrap()
        .is_empty());
    let retired = applied(book.released(&rid("core-1"), a));
    assert!(matches!(
        durables(&retired)[..],
        [Durable::Retired {
            cause: RetireCause::Ended,
            ..
        }]
    ));
    assert_eq!(book.stats().bound_attempts, 0);
}

#[test]
fn an_unrequested_release_of_a_ready_connection_is_lost() {
    let mut book = ConnectionBook::new(8);
    let a = ready_connection(&mut book, "1");
    let retired = applied(book.released(&rid("core-1"), a));
    assert!(matches!(
        durables(&retired)[..],
        [Durable::Retired {
            cause: RetireCause::Lost,
            ..
        }]
    ));
    assert!(book
        .retire(&cid("c-1"), RetireCause::Ended)
        .unwrap()
        .is_empty());
}

#[test]
fn retiring_a_connection_that_was_never_offered_is_only_a_hint() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let effects = book.retire(&cid("c-1"), RetireCause::Revoked).unwrap();
    assert!(matches!(effects[..], [ConnectionEffect::Hint { .. }]));
    assert_eq!(
        book.offer(request("1"), 0),
        Err(ConnectionError::WrongState)
    );
}

#[test]
fn retiring_during_negotiation_ends_the_original() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    let effects = book.retire(&cid("c-1"), RetireCause::Ended).unwrap();
    assert!(matches!(effects[..], [ConnectionEffect::Abort { .. }]));
    let done = applied(book.released(&rid("core-1"), a));
    assert!(matches!(
        durables(&done)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Ended,
            ..
        }]
    ));
}

#[test]
fn prepare_rejects_duplicates_bad_offers_and_bad_lineage() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    assert_eq!(book.prepare(spec("1")), Err(ConnectionError::Exists));
    let mut same_core = spec("2");
    same_core.runtime_connection = rid("core-1");
    assert_eq!(book.prepare(same_core), Err(ConnectionError::Exists));

    let mut empty = spec("3");
    empty.offer.streams.clear();
    assert_eq!(book.prepare(empty), Err(ConnectionError::InvalidRequest));
    let mut dup = spec("3");
    dup.offer.streams.push(dup.offer.streams[0].clone());
    assert_eq!(book.prepare(dup), Err(ConnectionError::InvalidRequest));
    let mut zero = spec("3");
    zero.generation = 0;
    assert_eq!(book.prepare(zero), Err(ConnectionError::InvalidRequest));

    let mut same_gen = spec("4");
    same_gen.replaces = Some(cid("c-1"));
    assert_eq!(book.prepare(same_gen), Err(ConnectionError::InvalidRequest));
    let mut other_person = spec("4");
    other_person.replaces = Some(cid("c-1"));
    other_person.generation = 2;
    other_person.participant = pid("bob");
    assert_eq!(
        book.prepare(other_person),
        Err(ConnectionError::InvalidRequest)
    );
    let mut successor = spec("4");
    successor.replaces = Some(cid("c-1"));
    successor.generation = 2;
    book.prepare(successor).unwrap();
}

#[test]
fn offer_deadline_must_be_in_the_future() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    assert_eq!(book.offer(request("1"), 100), Err(ConnectionError::Expired));
}

#[test]
fn retained_terminal_entries_are_bounded() {
    let mut book = ConnectionBook::new(2);
    for n in 0..5 {
        let n = n.to_string();
        let a = ready_connection(&mut book, &n);
        book.retire(&cid(&format!("c-{n}")), RetireCause::Ended)
            .unwrap();
        applied(book.released(&rid(&format!("core-{n}")), a));
    }
    let s = book.stats();
    assert_eq!((s.resident, s.retained_terminal, s.live), (2, 2, 0));
    assert_eq!(book.status(&oid("op-0")), None, "evicted from memory");
    assert!(book.status(&oid("op-4")).is_some());
    assert_eq!(book.resolve(&rid("core-0")), None);
}

#[test]
fn effects_are_routed_to_the_host_lanes() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let effects = accepted(book.offer(request("1"), 0).unwrap());
    let lanes: Vec<Lane> = effects.iter().map(ConnectionEffect::lane).collect();
    assert_eq!(lanes, vec![Lane::Store, Lane::Timer]);
    let started = book.reserved(&oid("op-1"), 1).unwrap();
    let lanes: Vec<Lane> = started.iter().map(ConnectionEffect::lane).collect();
    assert_eq!(lanes, vec![Lane::Media]);
}

#[test]
fn work_and_effects_do_not_depend_on_resident_connections() {
    fn lifetime(book: &mut ConnectionBook) -> Vec<ConnectionEffect> {
        let mut all = book.prepare(spec("probe")).unwrap();
        all.extend(accepted(book.offer(request("probe"), 0).unwrap()));
        let started = book.reserved(&oid("op-probe"), 1).unwrap();
        let a = attempt_of(&started);
        all.extend(started);
        all.extend(applied(book.answered(&rid("core-probe"), a, answer(1))));
        all.extend(applied(book.ready(&rid("core-probe"), a, READY, 1)));
        all.extend(book.retire(&cid("c-probe"), RetireCause::Ended).unwrap());
        all.extend(applied(book.released(&rid("core-probe"), a)));
        // Attempt IDs differ with history; compare everything else.
        all.into_iter()
            .map(|e| match e {
                ConnectionEffect::Negotiate {
                    attempt: _,
                    original,
                    connection,
                    runtime_connection,
                    generation,
                    offer,
                } => ConnectionEffect::Negotiate {
                    attempt: AttemptId(0),
                    original,
                    connection,
                    runtime_connection,
                    generation,
                    offer,
                },
                ConnectionEffect::Release {
                    attempt: _,
                    connection,
                    runtime_connection,
                    generation,
                } => ConnectionEffect::Release {
                    attempt: AttemptId(0),
                    connection,
                    runtime_connection,
                    generation,
                },
                other => other,
            })
            .collect()
    }
    let mut empty = ConnectionBook::new(16);
    let mut crowded = ConnectionBook::new(16);
    for n in 0..10_000 {
        let n = format!("bg{n}");
        crowded.prepare(spec(&n)).unwrap();
        let a = negotiating(&mut crowded, &n);
        crowded.answered(&rid(&format!("core-{n}")), a, answer(1));
    }
    assert_eq!(lifetime(&mut empty), lifetime(&mut crowded));
    assert_eq!(crowded.stats().live, 10_000);
    assert_eq!(crowded.stats().bound_attempts, 10_000);
}

#[test]
fn the_binding_seam_carries_the_binding_modules_value_until_eviction() {
    // Stands in for the shared binding module's per-Connection value.
    #[derive(Debug, PartialEq)]
    struct Credentialed {
        credential: &'static str,
    }
    let mut book: ConnectionBook<Credentialed> = ConnectionBook::with_bindings(1);
    book.prepare_bound(
        spec("1"),
        Credentialed {
            credential: "cred-a",
        },
    )
    .unwrap();
    assert_eq!(
        book.binding(&cid("c-1")),
        Some(&Credentialed {
            credential: "cred-a"
        })
    );
    // Revocation found through the binding module ends it via retire.
    assert!(matches!(
        book.retire(&cid("c-1"), RetireCause::Revoked).unwrap()[..],
        [ConnectionEffect::Hint { .. }]
    ));
    assert!(book.binding(&cid("c-1")).is_some(), "kept while retained");
    book.prepare_bound(
        spec("2"),
        Credentialed {
            credential: "cred-b",
        },
    )
    .unwrap();
    book.retire(&cid("c-2"), RetireCause::Ended).unwrap();
    assert_eq!(book.binding(&cid("c-1")), None, "dropped with the entry");
}

// ---- gaps found by the 2026-12-13 mutation sweep -------------------------

#[test]
fn directions_narrow_and_never_widen() {
    use StreamDirection::*;
    let all = [SendRecv, SendOnly, RecvOnly, Inactive];
    let allowed = |offered: StreamDirection| -> Vec<StreamDirection> {
        all.into_iter().filter(|a| offered.permits(*a)).collect()
    };
    assert_eq!(
        allowed(SendRecv),
        vec![SendRecv, SendOnly, RecvOnly, Inactive]
    );
    assert_eq!(allowed(SendOnly), vec![SendOnly, Inactive]);
    assert_eq!(allowed(RecvOnly), vec![RecvOnly, Inactive]);
    assert_eq!(allowed(Inactive), vec![Inactive]);
}

#[test]
fn an_answer_cannot_make_an_inactive_stream_send_or_receive() {
    let mut s = spec("1");
    s.offer.streams[0].direction = StreamDirection::Inactive;
    let mut book = ConnectionBook::new(8);
    book.prepare(s).unwrap();
    let a = negotiating(&mut book, "1");
    let r = rid("core-1");
    for widened in [
        StreamDirection::SendRecv,
        StreamDirection::SendOnly,
        StreamDirection::RecvOnly,
    ] {
        let mut x = answer(1);
        x.streams[0].direction = widened;
        assert_eq!(book.answered(&r, a, x), Observed::Invalid, "{widened:?}");
    }
    assert_eq!(book.get(&cid("c-1")).unwrap().answer, None);
    let mut inactive = answer(1);
    inactive.streams[0].direction = StreamDirection::Inactive;
    applied(book.answered(&r, a, inactive));
}

#[test]
fn a_successor_must_be_newer_than_the_retired_predecessor_was_while_live() {
    // The predecessor lived at generation 1 and retired at 2.
    let mut book = ConnectionBook::new(8);
    let a = ready_connection(&mut book, "1");
    book.retire(&cid("c-1"), RetireCause::Replaced).unwrap();
    applied(book.released(&rid("core-1"), a));
    assert_eq!(book.get(&cid("c-1")).unwrap().fact.generation, 2);

    let successor = |generation| {
        let mut s = spec("2");
        s.replaces = Some(cid("c-1"));
        s.generation = generation;
        s
    };
    assert_eq!(
        book.prepare(successor(1)),
        Err(ConnectionError::InvalidRequest),
        "not newer than the live generation"
    );
    // Generation 2 is newer than every generation the predecessor served
    // media at; its retirement bump is not a live generation.
    book.prepare(successor(2)).unwrap();
}

#[test]
fn a_successor_of_a_retired_higher_generation_predecessor() {
    // Predecessor live at 5, retired at 6: 5 is refused, 6 is accepted.
    let mut book = ConnectionBook::new(8);
    let mut s = spec("1");
    s.generation = 5;
    book.prepare(s).unwrap();
    book.retire(&cid("c-1"), RetireCause::Replaced).unwrap();
    assert_eq!(book.get(&cid("c-1")).unwrap().fact.generation, 6);
    let successor = |generation| {
        let mut s = spec("2");
        s.replaces = Some(cid("c-1"));
        s.generation = generation;
        s
    };
    assert_eq!(
        book.prepare(successor(5)),
        Err(ConnectionError::InvalidRequest)
    );
    book.prepare(successor(6)).unwrap();
}

#[test]
fn uncertainty_during_an_abort_finishes_unknown_and_keeps_the_abort_reason() {
    let mut book = ConnectionBook::new(8);
    book.prepare(spec("1")).unwrap();
    let a = negotiating(&mut book, "1");
    assert!(matches!(
        book.cancel(&oid("op-1")).unwrap()[..],
        [ConnectionEffect::Abort { .. }]
    ));
    let unknown = applied(book.uncertain(&rid("core-1"), a));
    assert!(matches!(
        durables(&unknown)[..],
        [Durable::Finished {
            outcome: OfferOutcome::Unknown,
            fact: ConnectionFact {
                state: ConnectionState::Unknown,
                ..
            },
            ..
        }]
    ));
    assert_eq!(
        book.status(&oid("op-1")).unwrap().phase,
        OfferPhase::Finished(OfferOutcome::Unknown)
    );
    assert_eq!(
        book.get(&cid("c-1")).unwrap().attempt,
        Some(a),
        "still bound"
    );
    // The adapter later confirms release: the retirement keeps why it was
    // being aborted.
    let retired = applied(book.released(&rid("core-1"), a));
    assert!(matches!(
        durables(&retired)[..],
        [Durable::Retired {
            cause: RetireCause::Unestablished(OfferOutcome::Cancelled),
            ..
        }]
    ));
}

fn streams(n: usize) -> Offer {
    Offer {
        streams: (0..n)
            .map(|i| OfferedStream {
                id: TrackId::new(format!("s{i}")).unwrap(),
                medium: Medium::Audio,
                direction: StreamDirection::SendRecv,
                codecs: vec!["opus".into()],
            })
            .collect(),
    }
}

#[test]
fn offers_hold_at_most_max_streams() {
    let mut book = ConnectionBook::new(8);
    let mut over = spec("1");
    over.offer = streams(MAX_STREAMS + 1);
    assert_eq!(book.prepare(over), Err(ConnectionError::InvalidRequest));
    let mut full = spec("1");
    full.offer = streams(MAX_STREAMS);
    book.prepare(full).unwrap();
}

#[test]
fn answers_hold_at_most_max_streams() {
    let negotiated = |i: usize| NegotiatedStream {
        id: TrackId::new(format!("s{i}")).unwrap(),
        medium: Medium::Audio,
        direction: StreamDirection::SendRecv,
        codec: "opus".into(),
        local_id: i as u16,
        stream_generation: 1,
        connection_generation: 1,
    };
    let mut book = ConnectionBook::new(8);
    let mut full = spec("1");
    full.offer = streams(MAX_STREAMS);
    book.prepare(full).unwrap();
    let a = negotiating(&mut book, "1");
    let r = rid("core-1");
    // One over the limit (the extra stream repeats an ID, as any 33rd must).
    let mut over: Vec<_> = (0..MAX_STREAMS).map(negotiated).collect();
    over.push(NegotiatedStream {
        local_id: 999,
        ..negotiated(0)
    });
    assert_eq!(
        book.answered(&r, a, Answer { streams: over }),
        Observed::Invalid
    );
    let all = Answer {
        streams: (0..MAX_STREAMS).map(negotiated).collect(),
    };
    applied(book.answered(&r, a, all));
}

#[test]
fn state_names_match_the_public_connection_states() {
    let names: Vec<&str> = [
        ConnectionState::Preparing,
        ConnectionState::Ready,
        ConnectionState::Retiring,
        ConnectionState::Retired,
        ConnectionState::Unknown,
    ]
    .into_iter()
    .map(ConnectionState::as_str)
    .collect();
    assert_eq!(
        names,
        ["preparing", "ready", "retiring", "retired", "unknown"]
    );
}

#[test]
fn errors_display_their_name() {
    assert_eq!(ConnectionError::WrongState.to_string(), "WrongState");
    assert_eq!(ConnectionError::Conflict.to_string(), "Conflict");
}

#[test]
fn readiness_cannot_overtake_the_original_deadline() {
    for now in [100, 101, u64::MAX] {
        let mut book = ConnectionBook::new(4);
        book.prepare(spec("1")).unwrap();
        let a = negotiating(&mut book, "1");
        let core = rid("core-1");
        applied(book.answered(&core, a, answer(1)));
        let effects = applied(book.ready(&core, a, READY, now));
        assert!(
            matches!(effects.as_slice(), [ConnectionEffect::Abort {attempt,..}] if *attempt==a)
        );
        assert!(book.expire(&oid("op-1"), now).is_empty());
        assert_eq!(book.ready(&core, a, READY, now), Observed::Stale);
        let end = applied(book.released(&core, a));
        assert!(matches!(
            durables(&end).as_slice(),
            [Durable::Finished {
                outcome: OfferOutcome::Expired,
                readiness: None,
                ..
            }]
        ));
        assert_eq!(book.released(&core, a), Observed::Stale);
        assert_eq!(book.stats().bound_attempts, 0);
    }
}

#[test]
fn a_delayed_acceptance_cannot_dispatch_a_revoked_or_expired_transport() {
    use std::cell::Cell;
    for revoked in [false, true] {
        let mut book = ConnectionBook::with_model(
            crate::RuntimeModel::compiled(),
            4,
            |current: &Cell<bool>, _, revision| OfferAuthority {
                binding: true,
                current: current.get(),
                capacity: true,
                expected_revision: Some(revision),
            },
        );
        book.prepare_bound(spec("1"), Cell::new(true)).unwrap();
        accepted(book.offer(request("1"), 0).unwrap());
        let original = oid("op-1");
        if revoked {
            book.binding(&cid("c-1")).unwrap().set(false);
            assert!(book.offer(request("1"), 1).is_err());
            assert!(book.cancel(&original).is_err());
        }
        let now = if revoked { 1 } else { 100 };
        let end = book.reserved(&original, now).unwrap();
        let expected = if revoked {
            OfferOutcome::Ended
        } else {
            OfferOutcome::Expired
        };
        assert!(
            matches!(end.as_slice(),[ConnectionEffect::Durable(Durable::Finished{outcome,readiness:None,..})] if *outcome==expected)
        );
        assert!(book.reserved(&original, now).unwrap().is_empty());
        assert!(book.expire(&original, 101).is_empty());
        assert_eq!(book.stats().bound_attempts, 0);
        assert_eq!(book.stats().live, 0);
    }
}

#[test]
fn live_binding_revision_and_quota_are_required_before_any_reservation() {
    use std::cell::Cell;
    let mut book = ConnectionBook::with_model(
        crate::RuntimeModel::compiled(),
        4,
        |facts: &Cell<OfferAuthority>, _, _| facts.get(),
    );
    let mut facts = OfferAuthority {
        current: true,
        binding: true,
        capacity: true,
        expected_revision: Some(0),
    };
    book.prepare_bound(spec("1"), Cell::new(facts)).unwrap();
    let key = cid("c-1");
    facts.expected_revision = Some(1);
    for bad in [
        OfferAuthority {
            binding: false,
            ..facts
        },
        OfferAuthority {
            current: false,
            ..facts
        },
        OfferAuthority {
            expected_revision: Some(2),
            ..facts
        },
        OfferAuthority {
            capacity: false,
            ..facts
        },
    ] {
        book.binding(&key).unwrap().set(bad);
        assert!(book.offer(request("1"), 0).is_err());
        assert!(book.get(&key).unwrap().offer.is_none());
    }
    book.binding(&key).unwrap().set(facts);
    accepted(book.offer(request("1"), 0).unwrap());
    let a = attempt_of(&book.reserved(&oid("op-1"), 1).unwrap());
    let core = rid("core-1");
    applied(book.answered(&core, a, answer(1)));
    book.binding(&key).unwrap().set(OfferAuthority {
        current: false,
        ..facts
    });
    assert_eq!(book.ready(&core, a, READY, 5), Observed::Invalid);
    assert_ne!(book.get(&key).unwrap().fact.state, ConnectionState::Ready);
    assert!(matches!(
        book.retire(&key, RetireCause::Revoked).unwrap().as_slice(),
        [ConnectionEffect::Abort { .. }]
    ));
}
