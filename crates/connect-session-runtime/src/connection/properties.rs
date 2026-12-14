//! Property tests: random interleavings of commands, timer wakes and adapter
//! reports (including stale, duplicate and contradictory ones) against a few
//! Connections, checking the book's invariants after every step.
//!
//! The crate takes no new dependencies, so this uses a small seeded PRNG
//! instead of proptest. Every failure prints its seed and step for replay.
use super::tests::{answer, cid, oid, request, rid, spec};
use super::*;
use std::collections::{BTreeMap, HashSet};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const CONNECTIONS: usize = 4;

#[derive(Default)]
struct Ledger {
    /// `Accepted` emitted and not yet answered by the modelled store.
    pending: BTreeMap<OriginalId, (ConnectionId, Reservation)>,
    /// `Accepted` the modelled store committed (the only durable ones).
    accepted: BTreeMap<OriginalId, usize>,
    finished: BTreeMap<OriginalId, Vec<OfferOutcome>>,
    retired: BTreeMap<ConnectionId, usize>,
    revisions: BTreeMap<ConnectionId, u64>,
    durables: BTreeMap<ConnectionId, usize>,
    attempts: HashSet<AttemptId>,
    /// Every (runtime, attempt) the adapter ever saw, so it can replay old ones.
    seen: Vec<(RuntimeConnectionId, AttemptId)>,
}

impl Ledger {
    fn record(&mut self, ctx: &str, effects: &[ConnectionEffect]) {
        for e in effects {
            match e {
                ConnectionEffect::Negotiate {
                    attempt,
                    runtime_connection,
                    ..
                } => {
                    assert!(self.attempts.insert(*attempt), "{ctx}: attempt reused");
                    self.seen.push((runtime_connection.clone(), *attempt));
                }
                ConnectionEffect::Hint { fact, .. } => self.fact(ctx, fact),
                ConnectionEffect::Durable(d) => self.durable(ctx, d),
                _ => {}
            }
        }
    }

    fn fact(&mut self, ctx: &str, fact: &ConnectionFact) {
        let last = self
            .revisions
            .insert(fact.connection.clone(), fact.revision);
        assert_eq!(
            fact.revision,
            last.unwrap_or(0) + 1,
            "{ctx}: every published fact moves the revision by exactly one"
        );
    }

    /// The modelled store answers a pending `Accepted`.
    fn store_answer(&mut self, original: &OriginalId, commit: bool) -> Reservation {
        let (connection, reservation) = self.pending.remove(original).expect("pending");
        if commit {
            *self.accepted.entry(original.clone()).or_default() += 1;
            *self.durables.entry(connection).or_default() += 1;
        }
        reservation
    }

    fn durable(&mut self, ctx: &str, d: &Durable) {
        match d {
            Durable::Accepted {
                reservation,
                original,
                connection,
                ..
            } => {
                let earlier = self
                    .pending
                    .insert(original.clone(), (connection.clone(), reservation.clone()));
                assert!(
                    earlier.is_none(),
                    "{ctx}: Accepted emitted twice while pending"
                );
            }
            Durable::Finished {
                original,
                outcome,
                fact,
                readiness,
                ..
            } => {
                assert!(
                    self.accepted.get(original).copied().unwrap_or(0)
                        > self.finished.get(original).map_or(0, Vec::len),
                    "{ctx}: Finished without a committed Accepted"
                );
                assert_eq!(readiness.is_some(), *outcome == OfferOutcome::Completed);
                let expect = match outcome {
                    OfferOutcome::Completed => ConnectionState::Ready,
                    OfferOutcome::Unknown => ConnectionState::Unknown,
                    _ => ConnectionState::Retired,
                };
                assert_eq!(fact.state, expect, "{ctx}");
                self.finished
                    .entry(original.clone())
                    .or_default()
                    .push(*outcome);
                self.fact(ctx, fact);
                *self.durables.entry(fact.connection.clone()).or_default() += 1;
            }
            Durable::Retired { fact, .. } => {
                let n = self.retired.entry(fact.connection.clone()).or_default();
                *n += 1;
                assert_eq!(*n, 1, "{ctx}: retired twice");
                assert_eq!(fact.state, ConnectionState::Retired);
                self.fact(ctx, fact);
                *self.durables.entry(fact.connection.clone()).or_default() += 1;
            }
        }
    }
}

fn snapshot(book: &ConnectionBook, ids: &[ConnectionId]) -> Vec<Option<ConnectionView>> {
    ids.iter().map(|c| book.get(c)).collect()
}

fn book_view<'a>(
    snap: &'a [Option<ConnectionView>],
    ids: &[ConnectionId],
    id: &ConnectionId,
) -> Option<&'a ConnectionView> {
    let i = ids.iter().position(|c| c == id)?;
    snap.get(i)?.as_ref()
}

fn check_book(ctx: &str, book: &ConnectionBook, ids: &[ConnectionId], ledger: &Ledger) {
    let views: Vec<_> = ids.iter().filter_map(|c| book.get(c)).collect();
    let bound = views.iter().filter(|v| v.attempt.is_some()).count();
    let live = views
        .iter()
        .filter(|v| v.fact.state != ConnectionState::Retired)
        .count();
    let s = book.stats();
    assert_eq!(s.bound_attempts, bound, "{ctx}: bound count");
    assert_eq!(s.live, live, "{ctx}: live count");
    for v in &views {
        let c = &v.fact.connection;
        assert!(
            ledger.durables.get(c).copied().unwrap_or(0) <= 3,
            "{ctx}: >3 durables"
        );
        match v.fact.state {
            ConnectionState::Ready | ConnectionState::Retiring => {
                assert!(v.attempt.is_some(), "{ctx}: ready without binding");
                assert!(v.readiness.is_some());
            }
            ConnectionState::Retired => {
                assert!(v.attempt.is_none(), "{ctx}: retired but bound");
                assert!(v.readiness.is_none() && v.observed_at.is_none());
                assert!(v.answer.is_none() && v.fact.stream_revision.is_none());
                assert!(v.retired.is_some());
            }
            ConnectionState::Preparing => {
                // An attempt is bound exactly when the store has committed
                // the acceptance and the original has not finished.
                let waiting = v
                    .offer
                    .as_ref()
                    .is_some_and(|o| ledger.pending.contains_key(&o.original));
                let phase = v.offer.as_ref().map(|o| o.phase);
                let negotiating = matches!(
                    phase,
                    Some(OfferPhase::Negotiating | OfferPhase::Answered | OfferPhase::Aborting(_))
                ) && !waiting;
                assert_eq!(v.attempt.is_some(), negotiating, "{ctx}: binding vs phase");
                if waiting {
                    assert!(
                        matches!(phase, Some(OfferPhase::Reserving | OfferPhase::Aborting(_))),
                        "{ctx}: work started before the acceptance committed: {phase:?}"
                    );
                }
            }
            ConnectionState::Unknown => assert!(v.attempt.is_some()),
        }
        // A ready-and-retired lifetime is the only one with a Retired record.
        if ledger.retired.contains_key(c) {
            let outcomes = &ledger.finished[&v.offer.as_ref().unwrap().original];
            assert!(matches!(
                outcomes[..],
                [OfferOutcome::Completed] | [OfferOutcome::Unknown]
            ));
        }
    }
}

/// `harsh` keeps adapter refusals, uncertainty and drops as likely as any
/// other report; otherwise they are rarer, so more lifetimes reach ready and
/// then retire.
fn run(seed: u64, steps: usize, harsh: bool) -> Vec<String> {
    let mut rng = Rng(seed | 1);
    let mut book = ConnectionBook::new(64);
    let mut ledger = Ledger::default();
    // Each slot holds one Connection at a time; once it retires, a prepare
    // starts the slot's next incarnation, so long runs keep exercising
    // fresh lifetimes instead of stalling on retired ones.
    let mut incarnation = [0u32; CONNECTIONS];
    let name = |slot: usize, inc: u32| format!("{slot}i{inc}");
    let mut ids: Vec<ConnectionId> = (0..CONNECTIONS)
        .map(|s| cid(&format!("c-{}", name(s, 0))))
        .collect();
    let mut log = Vec::new();
    let mut now = 0u64;

    for step in 0..steps {
        let ctx = format!("seed {seed} step {step}");
        let slot = rng.below(CONNECTIONS as u64) as usize;
        let mut op = rng.below(16);
        if !harsh && (10..=12).contains(&op) && rng.below(5) != 0 {
            op = 15;
        }
        if op == 0
            && book
                .get(&cid(&format!("c-{}", name(slot, incarnation[slot]))))
                .is_none_or(|v| v.fact.state == ConnectionState::Retired)
        {
            incarnation[slot] += 1;
            ids.push(cid(&format!("c-{}", name(slot, incarnation[slot]))));
        }
        let n = &name(slot, incarnation[slot]);
        let id = cid(&format!("c-{n}"));
        let core = rid(&format!("core-{n}"));
        // The adapter reports either the current attempt, an old one, or junk.
        let attempt = match rng.below(8) {
            0 if !ledger.seen.is_empty() => {
                ledger.seen[rng.below(ledger.seen.len() as u64) as usize].1
            }
            1 => AttemptId(rng.below(1_000) + 10_000),
            _ => book
                .resolve(&core)
                .and_then(|(_, a)| a)
                .unwrap_or(AttemptId(0)),
        };
        let before = snapshot(&book, &ids);
        let (label, effects, unchanged): (&str, Vec<ConnectionEffect>, bool) = match op {
            0 => match book.prepare(spec(n)) {
                Ok(e) => {
                    assert!(e.iter().all(|x| !matches!(x, ConnectionEffect::Durable(_))));
                    ("prepare", e, false)
                }
                Err(_) => ("prepare-refused", Vec::new(), true),
            },
            1 | 2 => {
                let mut r = request(n);
                r.deadline = now + 1 + rng.below(20);
                if rng.below(8) == 0 {
                    r.digest = "other".into();
                }
                match book.offer(r, now) {
                    Ok(OfferAdmit::Accepted(e)) => ("offer", e, false),
                    Ok(OfferAdmit::Replay(_)) => ("offer-replay", Vec::new(), true),
                    Err(_) => ("offer-refused", Vec::new(), true),
                }
            }
            3 => {
                // The store answers this original's Accepted: commit or
                // refuse (duplicate original, quota) if one is pending;
                // otherwise deliver a stray answer, which must change nothing.
                let original = oid(&format!("op-{n}"));
                let commit = rng.below(3) != 0;
                if ledger.pending.contains_key(&original) {
                    let reservation = ledger.store_answer(&original, commit);
                    let r = if commit {
                        book.reserved(&original, &reservation, now)
                    } else {
                        book.reservation_failed(&original, &reservation)
                    };
                    let e = r.unwrap_or_else(|err| panic!("{ctx}: store answer refused: {err}"));
                    (if commit { "committed" } else { "store-refused" }, e, false)
                } else if commit {
                    match book.reserved(&original, &Reservation::issue(), now) {
                        Ok(e) => {
                            assert!(e.is_empty(), "{ctx}: stray commit did work");
                            ("stray-commit", e, true)
                        }
                        Err(_) => ("stray-commit", Vec::new(), true),
                    }
                } else {
                    assert!(
                        book.reservation_failed(&original, &Reservation::issue())
                            .is_err(),
                        "{ctx}: refusal accepted without a pending Accepted"
                    );
                    ("stray-refusal", Vec::new(), true)
                }
            }
            4 => match book.cancel(&oid(&format!("op-{n}"))) {
                Ok(e) => ("cancel", e, false),
                Err(_) => ("cancel-refused", Vec::new(), true),
            },
            5 => {
                now += rng.below(10);
                ("expire", book.expire(&oid(&format!("op-{n}")), now), false)
            }
            6 => {
                let cause = [
                    RetireCause::Ended,
                    RetireCause::Revoked,
                    RetireCause::Replaced,
                ][rng.below(3) as usize];
                match book.retire(&id, cause) {
                    Ok(e) => ("retire", e, false),
                    Err(_) => ("retire-refused", Vec::new(), true),
                }
            }
            7 | 8 | 15 => {
                let mut a = answer(1);
                if rng.below(6) == 0 {
                    a.streams[0].codec = "nope".into();
                }
                observed("answered", book.answered(&core, attempt, a), &ctx)
            }
            9 | 13 | 14 => {
                let r = ReadyReport {
                    streams: answer(1).streams,
                    stream_revision: rng.below(6),
                    participant_revision: 1,
                };
                observed("ready", book.ready(&core, attempt, r, now), &ctx)
            }
            10 => observed("refused", book.refused(&core, attempt), &ctx),
            11 => observed("uncertain", book.uncertain(&core, attempt), &ctx),
            _ => observed("released", book.released(&core, attempt), &ctx),
        };
        if label == "answered" {
            assert!(effects.is_empty(), "{ctx}: an answer writes nothing");
        }
        let adapter = matches!(
            label,
            "answered" | "ready" | "refused" | "uncertain" | "released"
        );
        let prior = book_view(&before, &ids, &id);
        if adapter && !unchanged {
            // Only the attempt bound before the report may change anything.
            assert_eq!(
                prior.and_then(|v| v.attempt),
                Some(attempt),
                "{ctx}: {label} applied from an unbound attempt"
            );
        }
        if label == "ready" && !unchanged {
            assert_eq!(
                prior.and_then(|v| v.offer.as_ref()).map(|o| o.phase),
                Some(OfferPhase::Answered),
                "{ctx}: ready completed an original that was not answered and live"
            );
        }
        if unchanged {
            assert_eq!(
                snapshot(&book, &ids),
                before,
                "{ctx}: {label} changed state"
            );
        }
        ledger.record(&ctx, &effects);
        check_book(&ctx, &book, &ids, &ledger);
        log.push(format!("{label} {n} {effects:?}"));
    }

    // Drain: the store answers every pending acceptance, then retire
    // everything and let the adapter release every binding.
    let pending: Vec<_> = ledger.pending.keys().cloned().collect();
    for original in pending {
        let ctx = format!("seed {seed} drain store {original}");
        let commit = rng.below(2) == 0;
        let reservation = ledger.store_answer(&original, commit);
        let e = if commit {
            book.reserved(&original, &reservation, now)
        } else {
            book.reservation_failed(&original, &reservation)
        }
        .unwrap();
        ledger.record(&ctx, &e);
        check_book(&ctx, &book, &ids, &ledger);
    }
    for id in ids.clone() {
        let n = id.as_str().trim_start_matches("c-").to_string();
        let ctx = format!("seed {seed} drain {n}");
        let core = rid(&format!("core-{n}"));
        if let Ok(e) = book.retire(&id, RetireCause::Ended) {
            ledger.record(&ctx, &e);
        }
        if let Some((_, Some(a))) = book.resolve(&core) {
            if let Observed::Applied(e) = book.released(&core, a) {
                ledger.record(&ctx, &e);
            }
        }
        check_book(&ctx, &book, &ids, &ledger);
    }
    assert_eq!(
        book.stats().bound_attempts,
        0,
        "seed {seed}: attempts left bound"
    );
    assert_eq!(book.stats().live, 0, "seed {seed}: live after drain");
    assert!(ledger.pending.is_empty());
    for (original, count) in &ledger.accepted {
        let finished = ledger.finished.get(original).map_or(0, Vec::len);
        assert_eq!(
            *count, finished,
            "seed {seed}: {original} accepted {count}, finished {finished}"
        );
    }
    log
}

fn observed(
    label: &'static str,
    o: Observed,
    ctx: &str,
) -> (&'static str, Vec<ConnectionEffect>, bool) {
    match o {
        Observed::Applied(e) => (label, e, false),
        Observed::Duplicate | Observed::Stale | Observed::Invalid => {
            let _ = ctx;
            (label, Vec::new(), true)
        }
    }
}

#[test]
fn random_interleavings_keep_every_invariant() {
    for seed in 0..400u64 {
        run(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15), 300, true);
        run(seed.wrapping_mul(0xc2b2_ae3d_27d4_eb4f), 300, false);
    }
}

#[test]
fn the_same_inputs_give_the_same_effects() {
    for seed in [3u64, 77, 1_234_567] {
        assert_eq!(run(seed, 400, true), run(seed, 400, true));
    }
}
