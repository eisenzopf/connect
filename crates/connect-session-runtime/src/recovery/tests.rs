use super::*;

const DEAD: &str = "epoch-dead";
const LIVE: &str = "epoch-live";

fn op(record: &str, phase: OperationPhase) -> OperationRecord {
    OperationRecord {
        record: record.into(),
        original: OriginalId::new(format!("orig-{record}")).unwrap(),
        revision: 7,
        phase,
        epoch: DEAD.into(),
        expires_at: None,
        reservation: None,
        cancel_requested: false,
    }
}

fn held(tenant: &str, kind: Reserved) -> Option<Reservation> {
    Some(Reservation {
        tenant: TenantId::new(tenant).unwrap(),
        kind,
    })
}

fn reserve(tenant: &str, reserve: u16) -> Option<Reservation> {
    held(tenant, Reserved::Native { reserve })
}

fn fx(effect: &str, record: &str, reach: Reach, phase: EffectPhase) -> EffectRecord {
    EffectRecord {
        effect: effect.into(),
        attempt: format!("att-{effect}").into(),
        record: record.into(),
        reach,
        phase,
        epoch: DEAD.into(),
    }
}

fn run(ops: &[OperationRecord], effects: &[EffectRecord]) -> RecoveryPlan {
    run_at(ops, effects, 100)
}

fn run_at(ops: &[OperationRecord], effects: &[EffectRecord], now: u64) -> RecoveryPlan {
    recover(&RecoveryInput {
        current_epoch: LIVE,
        now,
        operations: ops,
        effects,
    })
    .unwrap()
}

fn op_close(plan: &RecoveryPlan, record: &str) -> Option<(OperationClose, CloseReason)> {
    plan.operations
        .iter()
        .find(|d| &*d.record == record)
        .map(|d| (d.to, d.reason))
}

fn fx_close(plan: &RecoveryPlan, effect: &str) -> Option<EffectClose> {
    plan.effects
        .iter()
        .find(|d| &*d.effect == effect)
        .map(|d| d.to)
}

// ---- unit tests, one per rule ----

#[test]
fn in_process_work_closes_interrupted() {
    for phase in [
        OperationPhase::Accepted,
        OperationPhase::Preparing,
        OperationPhase::Ready,
    ] {
        let plan = run(&[op("a", phase)], &[]);
        assert_eq!(
            op_close(&plan, "a"),
            Some((OperationClose::Interrupted, CloseReason::InProcessWorkLost)),
            "{phase:?}"
        );
        assert_eq!(plan.operations[0].from_revision, 7);
        assert_eq!(plan.operations[0].from, phase);
    }
}

#[test]
fn in_process_effects_do_not_make_an_operation_unknown() {
    let ops = [op("a", OperationPhase::Preparing)];
    let effects = [
        fx("e1", "a", Reach::InProcess, EffectPhase::Submitting),
        fx(
            "e2",
            "a",
            Reach::InProcess,
            EffectPhase::Confirmed { undone: false },
        ),
        fx("e3", "a", Reach::InProcess, EffectPhase::Prepared),
    ];
    let plan = run(&ops, &effects);
    assert_eq!(
        op_close(&plan, "a"),
        Some((OperationClose::Interrupted, CloseReason::InProcessWorkLost))
    );
    assert_eq!(fx_close(&plan, "e1"), Some(EffectClose::LostWithProcess));
    assert_eq!(fx_close(&plan, "e2"), None, "a confirmed fact is history");
    assert_eq!(fx_close(&plan, "e3"), Some(EffectClose::NotDispatched));
}

#[test]
fn external_submitting_effect_closes_unknown_with_its_operation() {
    let ops = [op("a", OperationPhase::Preparing)];
    let effects = [
        fx("e1", "a", Reach::External, EffectPhase::Submitting),
        fx("e2", "a", Reach::External, EffectPhase::Prepared),
    ];
    let plan = run(&ops, &effects);
    assert_eq!(
        op_close(&plan, "a"),
        Some((OperationClose::Unknown, CloseReason::EffectOutcomeUnknown))
    );
    assert_eq!(fx_close(&plan, "e1"), Some(EffectClose::Unknown));
    let d = plan.effects.iter().find(|d| &*d.effect == "e1").unwrap();
    assert_eq!(&*d.attempt, "att-e1", "reconcile under the same attempt");
    assert_eq!(
        fx_close(&plan, "e2"),
        Some(EffectClose::NotDispatched),
        "an attempt never sent has nothing to reconcile"
    );
}

#[test]
fn applied_external_effect_makes_the_operation_unknown() {
    let ops = [op("a", OperationPhase::Ready)];
    let plan = run(
        &ops,
        &[fx(
            "e1",
            "a",
            Reach::External,
            EffectPhase::Confirmed { undone: false },
        )],
    );
    assert_eq!(
        op_close(&plan, "a"),
        Some((OperationClose::Unknown, CloseReason::ExternalEffectApplied))
    );
    assert!(plan.effects.is_empty());
}

#[test]
fn undone_external_effect_does_not() {
    let ops = [op("a", OperationPhase::Ready)];
    let plan = run(
        &ops,
        &[
            fx(
                "e1",
                "a",
                Reach::External,
                EffectPhase::Confirmed { undone: true },
            ),
            fx("e2", "a", Reach::External, EffectPhase::Failed),
            fx("e3", "a", Reach::External, EffectPhase::Cancelled),
        ],
    );
    assert_eq!(
        op_close(&plan, "a"),
        Some((OperationClose::Interrupted, CloseReason::InProcessWorkLost))
    );
}

#[test]
fn an_effect_already_unknown_keeps_its_operation_unknown() {
    for reach in [Reach::InProcess, Reach::External] {
        let ops = [op("a", OperationPhase::Interrupted)];
        let plan = run(&ops, &[fx("e1", "a", reach, EffectPhase::Unknown)]);
        assert_eq!(
            op_close(&plan, "a"),
            Some((OperationClose::Unknown, CloseReason::EffectOutcomeUnknown))
        );
        assert!(
            plan.effects.is_empty(),
            "no write for an already unknown effect"
        );
    }
}

#[test]
fn commit_in_flight_closes_unknown() {
    let plan = run(&[op("a", OperationPhase::Committing)], &[]);
    assert_eq!(
        op_close(&plan, "a"),
        Some((OperationClose::Unknown, CloseReason::CommitInFlight))
    );
}

#[test]
fn deadline_passed_closes_expired_only_when_nothing_left_the_process() {
    let mut a = op("a", OperationPhase::Preparing);
    a.expires_at = Some(100);
    let mut b = op("b", OperationPhase::Interrupted);
    b.expires_at = Some(50);
    let mut c = op("c", OperationPhase::Preparing);
    c.expires_at = Some(50);
    let mut d = op("d", OperationPhase::Committing);
    d.expires_at = Some(50);
    let mut e = op("e", OperationPhase::Preparing);
    e.expires_at = Some(101);
    let plan = run_at(
        &[a, b, c, d, e],
        &[
            fx("c1", "c", Reach::External, EffectPhase::Submitting),
            fx("a1", "a", Reach::External, EffectPhase::Prepared),
        ],
        100,
    );
    let expired = Some((OperationClose::Expired, CloseReason::DeadlinePassed));
    assert_eq!(
        op_close(&plan, "a"),
        expired,
        "deadline equal to now has passed"
    );
    assert_eq!(op_close(&plan, "b"), expired);
    assert_eq!(op_close(&plan, "c").unwrap().0, OperationClose::Unknown);
    assert_eq!(op_close(&plan, "d").unwrap().0, OperationClose::Unknown);
    assert_eq!(op_close(&plan, "e").unwrap().0, OperationClose::Interrupted);
    assert_eq!(fx_close(&plan, "a1"), Some(EffectClose::NotDispatched));
}

#[test]
fn already_closed_operations_get_no_write() {
    let plan = run(
        &[
            op("a", OperationPhase::Interrupted),
            op("b", OperationPhase::Unknown),
        ],
        &[],
    );
    assert!(plan.is_empty(), "{plan:?}");
}

#[test]
fn prepared_effects_close_under_any_dead_operation() {
    let mut live = op("c", OperationPhase::Accepted);
    live.epoch = LIVE.into();
    let plan = run(
        &[
            op("a", OperationPhase::Interrupted),
            op("b", OperationPhase::Unknown),
            live,
        ],
        &[
            fx("a1", "a", Reach::External, EffectPhase::Prepared),
            fx("b1", "b", Reach::External, EffectPhase::Prepared),
            // A dead attempt of a live operation: the live owner's business.
            fx("c1", "c", Reach::External, EffectPhase::Prepared),
            fx("c2", "c", Reach::External, EffectPhase::Submitting),
        ],
    );
    assert!(plan.operations.is_empty(), "{plan:?}");
    assert_eq!(fx_close(&plan, "a1"), Some(EffectClose::NotDispatched));
    assert_eq!(fx_close(&plan, "b1"), Some(EffectClose::NotDispatched));
    assert_eq!(fx_close(&plan, "c1"), None);
    assert_eq!(
        fx_close(&plan, "c2"),
        Some(EffectClose::Unknown),
        "a dead attempt that may have been sent is unknown whoever owns the operation now"
    );
}

#[test]
fn a_live_effect_under_a_dead_operation_is_refused() {
    let mut e = fx("e1", "a", Reach::External, EffectPhase::Submitting);
    e.epoch = LIVE.into();
    let err = recover(&RecoveryInput {
        current_epoch: LIVE,
        now: 0,
        operations: &[op("a", OperationPhase::Accepted)],
        effects: &[e],
    })
    .unwrap_err();
    assert_eq!(
        err,
        RecoveryError::EpochMismatch {
            effect: "e1".into(),
            record: "a".into()
        }
    );
}

#[test]
fn unknown_operation_still_gets_its_submitting_effects_closed() {
    let plan = run(
        &[op("a", OperationPhase::Unknown)],
        &[fx("e1", "a", Reach::External, EffectPhase::Submitting)],
    );
    assert!(plan.operations.is_empty());
    assert_eq!(fx_close(&plan, "e1"), Some(EffectClose::Unknown));
}

#[test]
fn effects_of_finished_operations_are_judged_alone() {
    // "z" is not passed in: its operation is finished. A compensation that
    // was submitting is still unknown; a prepared one is left alone.
    let plan = run(
        &[],
        &[
            fx("z1", "z", Reach::External, EffectPhase::Submitting),
            fx("z2", "z", Reach::External, EffectPhase::Prepared),
            fx("z3", "z", Reach::InProcess, EffectPhase::Submitting),
        ],
    );
    assert_eq!(fx_close(&plan, "z1"), Some(EffectClose::Unknown));
    assert_eq!(fx_close(&plan, "z2"), None);
    assert_eq!(fx_close(&plan, "z3"), Some(EffectClose::LostWithProcess));
}

#[test]
fn records_of_the_current_process_are_left_alone() {
    let mut a = op("a", OperationPhase::Preparing);
    a.epoch = LIVE.into();
    let mut e = fx("e1", "a", Reach::External, EffectPhase::Submitting);
    e.epoch = LIVE.into();
    let plan = run(&[a], &[e]);
    assert!(plan.is_empty());
    assert_eq!(
        plan.left,
        vec![
            Left::OperationOfCurrentProcess { record: "a".into() },
            Left::EffectOfCurrentProcess {
                effect: "e1".into()
            },
        ]
    );
}

#[test]
fn duplicates_are_refused() {
    let input = [
        op("a", OperationPhase::Ready),
        op("a", OperationPhase::Ready),
    ];
    let err = recover(&RecoveryInput {
        current_epoch: LIVE,
        now: 0,
        operations: &input,
        effects: &[],
    })
    .unwrap_err();
    assert_eq!(err, RecoveryError::DuplicateOperation("a".into()));
    let effects = [
        fx("e", "a", Reach::External, EffectPhase::Failed),
        fx("e", "b", Reach::External, EffectPhase::Failed),
    ];
    let err = recover(&RecoveryInput {
        current_epoch: LIVE,
        now: 0,
        operations: &[],
        effects: &effects,
    })
    .unwrap_err();
    assert_eq!(err, RecoveryError::DuplicateEffect("e".into()));
}

#[test]
fn rehold_follows_how_each_operation_ends() {
    let mut a = op("a", OperationPhase::Committing); // closes Unknown now
    a.reservation = reserve("t1", 2);
    let mut b = op("b", OperationPhase::Unknown); // already Unknown
    b.reservation = reserve("t1", 1);
    b.cancel_requested = true;
    let mut c = op("c", OperationPhase::Accepted); // closes Interrupted
    c.reservation = reserve("t1", 1);
    let mut h = op("h", OperationPhase::Interrupted); // already Interrupted
    h.reservation = reserve("t2", 4);
    let mut d = op("d", OperationPhase::Accepted); // closes Expired
    d.reservation = reserve("t1", 1);
    d.expires_at = Some(1);
    let mut e = op("e", OperationPhase::Committing); // live: already held
    e.reservation = reserve("t1", 1);
    e.epoch = LIVE.into();
    let g = op("g", OperationPhase::Committing); // never reserved
    let plan = run(&[a, b, c, d, e, g, h], &[]);
    let entry = |record: &str, tenant: &str, reserve: u16, cancel_requested: bool| Rehold {
        record: record.into(),
        original: OriginalId::new(format!("orig-{record}")).unwrap(),
        tenant: TenantId::new(tenant).unwrap(),
        kind: Kind::Native {
            reserve,
            phase: Phase::InFlight {
                unknown: true,
                cancel_requested,
            },
        },
    };
    assert_eq!(
        plan.rehold,
        vec![
            entry("a", "t1", 2, false),
            entry("b", "t1", 1, true),
            entry("c", "t1", 1, false),
            entry("h", "t2", 4, false),
        ]
    );
}

#[test]
fn an_external_effect_makes_its_reservation_rehold() {
    let mut a = op("a", OperationPhase::Accepted);
    a.reservation = reserve("t9", 3);
    let plan = run(
        &[a],
        &[fx("e1", "a", Reach::External, EffectPhase::Submitting)],
    );
    assert_eq!(plan.rehold.len(), 1);
    assert_eq!(plan.rehold[0].tenant, TenantId::new("t9").unwrap());
    assert!(matches!(
        plan.rehold[0].kind,
        Kind::Native {
            reserve: 3,
            phase: Phase::InFlight { unknown: true, .. }
        }
    ));
}

/// A stream operation left open across a restart is re-held as a stream in
/// its later stage, as the store counts an unknown or interrupted stream
/// today: 1 journal unit, plus 2 and one receipt unless a cancel was
/// requested.
#[test]
fn stream_operations_rehold_as_later_stage_streams() {
    let stream = |record: &str, phase: OperationPhase, cancel_requested: bool| {
        let mut o = op(record, phase);
        o.reservation = held("t1", Reserved::Stream);
        o.cancel_requested = cancel_requested;
        o
    };
    let mut expired = stream("x", OperationPhase::Preparing, false);
    expired.expires_at = Some(1);
    let plan = run(
        &[
            stream("a", OperationPhase::Accepted, false), // closes Interrupted
            stream("b", OperationPhase::Committing, false), // closes Unknown
            stream("c", OperationPhase::Unknown, true),   // already Unknown, cancelled
            expired,
        ],
        &[],
    );
    let kinds: Vec<_> = plan
        .rehold
        .iter()
        .map(|h| (&*h.record, h.kind, h.units()))
        .collect();
    let later = |cancel_requested| Kind::Stream {
        stage: StreamStage::Later,
        cancel_requested,
    };
    assert_eq!(
        kinds,
        vec![
            (
                "a",
                later(false),
                Units {
                    journal: 3,
                    receipts: 1
                }
            ),
            (
                "b",
                later(false),
                Units {
                    journal: 3,
                    receipts: 1
                }
            ),
            (
                "c",
                later(true),
                Units {
                    journal: 1,
                    receipts: 0
                }
            ),
        ]
    );
}

#[test]
fn state_independent_kinds_rehold_unchanged() {
    let mut ops = Vec::new();
    for (i, kind) in [
        Reserved::Operation,
        Reserved::DataWrite,
        Reserved::DtmfDelivery,
    ]
    .into_iter()
    .enumerate()
    {
        let mut o = op(&format!("k{i}"), OperationPhase::Committing);
        o.reservation = held("t1", kind);
        ops.push(o);
    }
    let plan = run(&ops, &[]);
    let kinds: Vec<_> = plan.rehold.iter().map(|h| h.kind).collect();
    assert_eq!(
        kinds,
        vec![Kind::Operation, Kind::DataWrite, Kind::DtmfDelivery]
    );
}

/// The quota-full expiry, for a native offer to three recipients and for a
/// stream: an un-retried Interrupted operation must still be able to write
/// its finish as failed `expired` when the store is otherwise full. Native:
/// `r` = 4, the finish writes 4 journal rows (three `connection_retired` plus
/// the operation fact) and one receipt. Stream: the finish is sized as the
/// room the store keeps for it today in a later stage (3 journal rows, one
/// receipt).
#[test]
fn an_unretried_interrupted_operation_can_still_expire_with_the_quota_full() {
    use crate::capacity::{Budget, CapacityLedger, Scope};
    const RECIPIENTS: u16 = 3;
    let r = RECIPIENTS + 1;
    let cases = [
        (
            held("t1", Reserved::Native { reserve: r }),
            Units {
                journal: u64::from(r),
                receipts: 1,
            },
        ),
        (
            held("t1", Reserved::Stream),
            Units {
                journal: 3,
                receipts: 1,
            },
        ),
    ];
    for (reservation, finish) in cases {
        let mut a = op("a", OperationPhase::Accepted);
        a.reservation = reservation;
        a.expires_at = Some(500);
        // First restart, before the deadline: closes Interrupted, re-held.
        let plan = run_at(std::slice::from_ref(&a), &[], 100);
        assert_eq!(op_close(&plan, "a").unwrap().0, OperationClose::Interrupted);
        let entry = &plan.rehold[0];
        let mut ledger: CapacityLedger<Box<str>> = CapacityLedger::new();
        let held = ledger
            .rehold(entry.record.clone(), entry.tenant.clone(), entry.kind)
            .unwrap();
        assert_eq!(held, entry.units());

        // The store is otherwise full: every free unit is the held entry.
        const LIMIT: u64 = 1_000;
        let budgets = |used: Units| {
            (
                Budget {
                    limit: LIMIT,
                    consumed: LIMIT - held.journal + used.journal,
                    other: 0,
                },
                Budget {
                    limit: LIMIT,
                    consumed: LIMIT - held.receipts + used.receipts,
                    other: 0,
                },
            )
        };
        let none = Units::default();
        let one_row = Units {
            journal: 1,
            receipts: 0,
        };
        // While it is held, other work of any size is refused.
        let (journal, receipts) = budgets(none);
        assert!(!ledger.fits(Scope::All, journal, receipts, one_row));

        // The deadline passes: Expired, nothing more held, and the finish
        // fits once the operation's own entry is released for it.
        let mut interrupted = a.clone();
        interrupted.phase = OperationPhase::Interrupted;
        interrupted.revision += 1;
        let later = run_at(&[interrupted], &[], 600);
        assert_eq!(op_close(&later, "a").unwrap().0, OperationClose::Expired);
        assert!(later.rehold.is_empty());
        assert_eq!(ledger.release(&entry.record), Some(held));
        assert!(ledger.fits(Scope::All, journal, receipts, finish));

        // Counter-case, a flat two-unit share: other work takes the rest of
        // the room and the finish no longer fits.
        let flat = Units {
            journal: 2,
            receipts: 1,
        };
        let taken = Units {
            journal: held.journal - flat.journal,
            receipts: held.receipts - flat.receipts,
        };
        let (journal, receipts) = budgets(taken);
        assert!(!ledger.fits(Scope::All, journal, receipts, finish));
    }
}

// ---- property tests over generated inputs ----
//
// A small deterministic generator (splitmix64) keeps the crate free of extra
// dependencies; every failure prints its seed so it can be replayed.

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize]
    }
}

const OP_PHASES: [OperationPhase; 6] = [
    OperationPhase::Accepted,
    OperationPhase::Preparing,
    OperationPhase::Ready,
    OperationPhase::Committing,
    OperationPhase::Interrupted,
    OperationPhase::Unknown,
];
const FX_PHASES: [EffectPhase; 7] = [
    EffectPhase::Prepared,
    EffectPhase::Submitting,
    EffectPhase::Confirmed { undone: false },
    EffectPhase::Confirmed { undone: true },
    EffectPhase::Failed,
    EffectPhase::Cancelled,
    EffectPhase::Unknown,
];

fn generate(rng: &mut Rng) -> (Vec<OperationRecord>, Vec<EffectRecord>) {
    let n_ops = rng.below(8) as usize;
    let ops: Vec<_> = (0..n_ops)
        .map(|i| OperationRecord {
            record: format!("r{i}").into(),
            original: OriginalId::new(format!("o{i}")).unwrap(),
            revision: rng.below(1000),
            phase: rng.pick(&OP_PHASES),
            epoch: if rng.below(8) == 0 { LIVE } else { DEAD }.into(),
            expires_at: (rng.below(2) == 0).then(|| rng.below(200)),
            reservation: match rng.below(3) {
                0 => None,
                n => held(
                    if n == 1 { "t1" } else { "t2" },
                    match rng.below(5) {
                        0 => Reserved::Stream,
                        1 => Reserved::Operation,
                        2 => Reserved::DataWrite,
                        3 => Reserved::DtmfDelivery,
                        _ => Reserved::Native {
                            reserve: 1 + rng.below(4) as u16,
                        },
                    },
                ),
            },
            cancel_requested: rng.below(3) == 0,
        })
        .collect();
    let n_fx = rng.below(16) as usize;
    let effects = (0..n_fx)
        .map(|i| {
            // Some effects belong to operations that are not passed in.
            let owner = rng.below(n_ops as u64 + 2) as usize;
            // A live effect only under a live or absent operation (the
            // mismatch is an error, tested on its own).
            let may_be_live = ops.get(owner).is_none_or(|o| &*o.epoch == LIVE);
            EffectRecord {
                effect: format!("e{i}").into(),
                attempt: format!("a{i}").into(),
                record: format!("r{owner}").into(),
                reach: rng.pick(&[Reach::InProcess, Reach::External]),
                phase: rng.pick(&FX_PHASES),
                epoch: if may_be_live && rng.below(4) == 0 {
                    LIVE
                } else {
                    DEAD
                }
                .into(),
            }
        })
        .collect();
    (ops, effects)
}

/// Apply a plan the way the durable store would, keeping only unfinished
/// operations (Expired is terminal).
fn apply(
    ops: &[OperationRecord],
    effects: &[EffectRecord],
    plan: &RecoveryPlan,
) -> (Vec<OperationRecord>, Vec<EffectRecord>) {
    let mut ops = ops.to_vec();
    let mut effects = effects.to_vec();
    for d in &plan.operations {
        let o = ops.iter_mut().find(|o| o.record == d.record).unwrap();
        assert_eq!(o.revision, d.from_revision);
        assert_eq!(o.phase, d.from);
        o.revision += 1;
        o.phase = match d.to {
            OperationClose::Interrupted => OperationPhase::Interrupted,
            OperationClose::Unknown => OperationPhase::Unknown,
            OperationClose::Expired => OperationPhase::Accepted, // removed below
        };
    }
    let expired: HashSet<_> = plan
        .operations
        .iter()
        .filter(|d| d.to == OperationClose::Expired)
        .map(|d| d.record.clone())
        .collect();
    ops.retain(|o| !expired.contains(&o.record));
    for d in &plan.effects {
        let e = effects.iter_mut().find(|e| e.effect == d.effect).unwrap();
        assert_eq!(e.phase, d.from);
        e.phase = match d.to {
            EffectClose::NotDispatched => EffectPhase::Cancelled,
            EffectClose::LostWithProcess => EffectPhase::Failed,
            EffectClose::Unknown => EffectPhase::Unknown,
        };
    }
    (ops, effects)
}

/// Independent oracle, written as the full truth table from the design rather
/// than from `Outside::note`: does this attempt mean something may have
/// changed outside the dead process and is not known to be settled?
const MAY_HAVE_LEFT: [(Reach, EffectPhase, bool); 14] = [
    // Never sent: nothing left.
    (Reach::External, EffectPhase::Prepared, false),
    (Reach::InProcess, EffectPhase::Prepared, false),
    // Sent, no answer: an external one may have arrived; an in-process one
    // died with the process.
    (Reach::External, EffectPhase::Submitting, true),
    (Reach::InProcess, EffectPhase::Submitting, false),
    // Happened and still in force outside; in-process state is gone.
    (
        Reach::External,
        EffectPhase::Confirmed { undone: false },
        true,
    ),
    (
        Reach::InProcess,
        EffectPhase::Confirmed { undone: false },
        false,
    ),
    // Happened and reversed.
    (
        Reach::External,
        EffectPhase::Confirmed { undone: true },
        false,
    ),
    (
        Reach::InProcess,
        EffectPhase::Confirmed { undone: true },
        false,
    ),
    // Settled as not having happened.
    (Reach::External, EffectPhase::Failed, false),
    (Reach::InProcess, EffectPhase::Failed, false),
    (Reach::External, EffectPhase::Cancelled, false),
    (Reach::InProcess, EffectPhase::Cancelled, false),
    // A recorded unknown is a fact recovery does not erase, whatever the reach.
    (Reach::External, EffectPhase::Unknown, true),
    (Reach::InProcess, EffectPhase::Unknown, true),
];

fn leaves_process(e: &EffectRecord) -> bool {
    let rows: Vec<_> = MAY_HAVE_LEFT
        .iter()
        .filter(|(reach, phase, _)| *reach == e.reach && *phase == e.phase)
        .collect();
    assert_eq!(rows.len(), 1, "oracle row for {e:?}");
    rows[0].2
}

#[test]
fn oracle_covers_every_reach_and_phase_once() {
    for reach in [Reach::InProcess, Reach::External] {
        for phase in FX_PHASES {
            let n = MAY_HAVE_LEFT
                .iter()
                .filter(|(r, p, _)| *r == reach && *p == phase)
                .count();
            assert_eq!(n, 1, "{reach:?} {phase:?}");
        }
    }
}

const CASES: u64 = 5_000;

#[test]
fn property_never_resubmits_and_closes_every_dead_attempt() {
    for seed in 0..CASES {
        let mut rng = Rng(seed);
        let (ops, effects) = generate(&mut rng);
        let plan = run_at(&ops, &effects, 100);
        let mut decided = HashSet::new();
        for d in &plan.effects {
            assert!(
                decided.insert(d.effect.clone()),
                "seed {seed}: one decision per effect"
            );
            let e = effects.iter().find(|e| e.effect == d.effect).unwrap();
            assert_eq!(&*e.epoch, DEAD, "seed {seed}");
            assert_eq!(e.attempt, d.attempt, "seed {seed}: same attempt ID");
            // Only an undispatched or submitting attempt is ever written, and
            // never into a phase that dispatches.
            match (e.phase, e.reach, d.to) {
                (EffectPhase::Prepared, _, EffectClose::NotDispatched)
                | (EffectPhase::Submitting, Reach::External, EffectClose::Unknown)
                | (EffectPhase::Submitting, Reach::InProcess, EffectClose::LostWithProcess) => {}
                other => panic!("seed {seed}: forbidden effect write {other:?}"),
            }
        }
        for e in &effects {
            if &*e.epoch == DEAD && e.phase == EffectPhase::Submitting {
                assert!(
                    decided.contains(&e.effect),
                    "seed {seed}: {e:?} left submitting"
                );
            }
        }
    }
}

#[test]
fn property_interrupted_only_when_nothing_left_the_process() {
    for seed in 0..CASES {
        let mut rng = Rng(seed);
        let (ops, effects) = generate(&mut rng);
        let plan = run_at(&ops, &effects, 100);
        for o in &ops {
            let reached = effects
                .iter()
                .any(|e| e.record == o.record && &*e.epoch == DEAD && leaves_process(e));
            let decision = plan.operations.iter().find(|d| d.record == o.record);
            if &*o.epoch == LIVE {
                assert!(decision.is_none(), "seed {seed}");
                continue;
            }
            assert_eq!(
                decision
                    .map(|d| d.original.clone())
                    .unwrap_or(o.original.clone()),
                o.original
            );
            let end = decision.map(|d| d.to);
            if reached || o.phase == OperationPhase::Committing {
                assert!(
                    end == Some(OperationClose::Unknown)
                        || (end.is_none() && o.phase == OperationPhase::Unknown),
                    "seed {seed}: {o:?} must be unknown, got {end:?}"
                );
            } else if o.phase == OperationPhase::Unknown {
                assert!(end.is_none(), "seed {seed}: Unknown is never downgraded");
            } else {
                assert!(
                    matches!(
                        end,
                        Some(OperationClose::Interrupted | OperationClose::Expired)
                    ) || (end.is_none() && o.phase == OperationPhase::Interrupted),
                    "seed {seed}: {o:?} got {end:?}"
                );
                let expired = o.expires_at.is_some_and(|at| at <= 100);
                assert_eq!(end == Some(OperationClose::Expired), expired, "seed {seed}");
            }
        }
        // A prepared attempt closes exactly when a dead epoch owned its
        // operation.
        for e in &effects {
            if &*e.epoch != DEAD || e.phase != EffectPhase::Prepared {
                continue;
            }
            let dead_op = ops
                .iter()
                .any(|o| o.record == e.record && &*o.epoch == DEAD);
            let close = plan
                .effects
                .iter()
                .find(|d| d.effect == e.effect)
                .map(|d| d.to);
            assert_eq!(
                close,
                dead_op.then_some(EffectClose::NotDispatched),
                "seed {seed}: {e:?}"
            );
        }
    }
}

#[test]
fn property_recovery_reaches_a_fixed_point_in_one_pass() {
    for seed in 0..CASES {
        let mut rng = Rng(seed);
        let (ops, effects) = generate(&mut rng);
        let plan = run_at(&ops, &effects, 100);
        let (ops2, effects2) = apply(&ops, &effects, &plan);
        let again = run_at(&ops2, &effects2, 100);
        assert!(again.is_empty(), "seed {seed}: second pass wrote {again:?}");
        // Every dead operation is now closed.
        for o in &ops2 {
            if &*o.epoch == DEAD {
                assert!(
                    matches!(
                        o.phase,
                        OperationPhase::Interrupted | OperationPhase::Unknown
                    ),
                    "seed {seed}: {o:?}"
                );
            }
        }
    }
}

#[test]
fn property_rehold_is_exactly_the_unfinished_reservations() {
    for seed in 0..CASES {
        let mut rng = Rng(seed);
        let (ops, effects) = generate(&mut rng);
        let plan = run_at(&ops, &effects, 100);
        let (after, after_fx) = apply(&ops, &effects, &plan);
        // Oracle from the applied state, not from the code's branch: every
        // dead operation still unfinished after the pass, with a reservation,
        // is held again with the units budget.rs charges an operation whose
        // state is no longer accepted or preparing (written from its SQL, not
        // from capacity's tables).
        let mut expected: Vec<_> = after
            .iter()
            .filter(|o| &*o.epoch == DEAD)
            .filter_map(|o| {
                let r = o.reservation.clone()?;
                assert!(
                    matches!(
                        o.phase,
                        OperationPhase::Unknown | OperationPhase::Interrupted
                    ),
                    "seed {seed}: dead operation left {:?}",
                    o.phase
                );
                let open = u64::from(!o.cancel_requested);
                let (journal, receipts) = match r.kind {
                    Reserved::Native { reserve } => (u64::from(reserve) + open, open),
                    Reserved::Stream => (1 + 2 * open, open),
                    Reserved::Operation => (1, 1),
                    Reserved::DataWrite | Reserved::DtmfDelivery => (1, 0),
                };
                Some((o.record.clone(), r.tenant, journal, receipts))
            })
            .collect();
        let mut got: Vec<_> = plan
            .rehold
            .iter()
            .map(|h| {
                let u = h.units();
                (h.record.clone(), h.tenant.clone(), u.journal, u.receipts)
            })
            .collect();
        expected.sort();
        got.sort();
        assert_eq!(got, expected, "seed {seed}");
        for h in &plan.rehold {
            let o = ops.iter().find(|o| o.record == h.record).unwrap();
            assert_eq!(h.original, o.original, "seed {seed}");
        }
        // A restart after this pass re-holds the same reservations again,
        // and nothing else: the list depends on durable state, not on which
        // pass closed the operation.
        let again = run_at(&after, &after_fx, 100);
        assert_eq!(again.rehold, plan.rehold, "seed {seed}");
    }
}

#[test]
fn property_decisions_do_not_depend_on_input_order() {
    fn sorted(plan: &RecoveryPlan) -> (Vec<String>, Vec<String>) {
        let mut o: Vec<_> = plan.operations.iter().map(|d| format!("{d:?}")).collect();
        let mut e: Vec<_> = plan.effects.iter().map(|d| format!("{d:?}")).collect();
        e.extend(plan.rehold.iter().map(|h| format!("{h:?}")));
        o.sort();
        e.sort();
        (o, e)
    }
    for seed in 0..CASES {
        let mut rng = Rng(seed);
        let (mut ops, mut effects) = generate(&mut rng);
        let first = run_at(&ops, &effects, 100);
        // Fisher-Yates with the same generator.
        for v in [ops.len()] {
            for i in (1..v).rev() {
                ops.swap(i, rng.below(i as u64 + 1) as usize);
            }
        }
        for i in (1..effects.len()).rev() {
            effects.swap(i, rng.below(i as u64 + 1) as usize);
        }
        let second = run_at(&ops, &effects, 100);
        assert_eq!(sorted(&first), sorted(&second), "seed {seed}");
    }
}
