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
    }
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
        None,
        "reconciliation, not recovery, decides an Unknown operation's prepared effects"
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
        &[fx("b1", "b", Reach::External, EffectPhase::Prepared)],
    );
    assert!(plan.is_empty(), "{plan:?}");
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
        })
        .collect();
    let n_fx = rng.below(16) as usize;
    let effects = (0..n_fx)
        .map(|i| EffectRecord {
            effect: format!("e{i}").into(),
            attempt: format!("a{i}").into(),
            // Some effects belong to operations that are not passed in.
            record: format!("r{}", rng.below(n_ops as u64 + 2)).into(),
            reach: rng.pick(&[Reach::InProcess, Reach::External]),
            phase: rng.pick(&FX_PHASES),
            epoch: if rng.below(8) == 0 { LIVE } else { DEAD }.into(),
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

fn leaves_process(e: &EffectRecord) -> bool {
    matches!(e.phase, EffectPhase::Unknown)
        || (e.reach == Reach::External
            && matches!(
                e.phase,
                EffectPhase::Submitting | EffectPhase::Confirmed { undone: false }
            ))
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
                .any(|e| e.record == o.record && leaves_process(e));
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
        for d in &plan.effects {
            if d.to == EffectClose::NotDispatched {
                let close = plan
                    .operations
                    .iter()
                    .find(|o| o.record == d.record)
                    .map(|o| o.to);
                let stays_interrupted = close.is_none()
                    && ops
                        .iter()
                        .any(|o| o.record == d.record && o.phase == OperationPhase::Interrupted);
                assert!(
                    matches!(
                        close,
                        Some(OperationClose::Interrupted | OperationClose::Expired)
                    ) || stays_interrupted,
                    "seed {seed}: prepared effect cancelled under {close:?}"
                );
            }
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
fn property_decisions_do_not_depend_on_input_order() {
    fn sorted(plan: &RecoveryPlan) -> (Vec<String>, Vec<String>) {
        let mut o: Vec<_> = plan.operations.iter().map(|d| format!("{d:?}")).collect();
        let mut e: Vec<_> = plan.effects.iter().map(|d| format!("{d:?}")).collect();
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
