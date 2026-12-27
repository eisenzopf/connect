use super::*;

/// The restart form of a native entry with this cancel flag.
fn unknown_native(reserve: u16, cancel_requested: bool) -> Kind {
    Kind::Native {
        reserve,
        phase: Phase::InFlight {
            unknown: false,
            cancel_requested,
        },
    }
    .at_restart()
}

fn t(s: &str) -> TenantId {
    TenantId::new(s).unwrap()
}
fn budget(limit: u64) -> Budget {
    Budget {
        limit,
        consumed: 0,
        other: 0,
    }
}
const IMMEDIATE: Units = Units {
    journal: 1,  // operation_accepted
    receipts: 1, // the root receipt
};
const NONE: Units = Units {
    journal: 0,
    receipts: 0,
};
fn admit(
    l: &mut CapacityLedger<u32>,
    h: u32,
    tenant: &str,
    kind: Kind,
) -> Result<Units, CapacityError> {
    l.admit_kind(
        h,
        t(tenant),
        kind,
        IMMEDIATE,
        Scope::All,
        budget(1_000_000),
        budget(1_000_000),
    )
}
fn u(journal: u64, receipts: u64) -> Units {
    Units { journal, receipts }
}

#[test]
fn units_match_the_budget_sql_for_every_kind_and_phase() {
    // r = 3 (two resources plus one).
    let n = |unknown, cancel_requested| {
        units(
            3,
            Phase::InFlight {
                unknown,
                cancel_requested,
            },
        )
    };
    assert_eq!(n(false, false), u(8, 1)); // 2r+1 + 1
    assert_eq!(n(false, true), u(7, 0));
    assert_eq!(n(true, false), u(4, 1)); // r + 1
    assert_eq!(n(true, true), u(3, 0));
    assert_eq!(units(3, Phase::Live), u(3, 0));
    let s = |stage, cancel_requested| {
        Kind::Stream {
            stage,
            cancel_requested,
        }
        .units()
    };
    assert_eq!(s(StreamStage::Accepted, false), u(5, 1));
    assert_eq!(s(StreamStage::Preparing, false), u(4, 1));
    assert_eq!(s(StreamStage::Later, false), u(3, 1));
    assert_eq!(s(StreamStage::Accepted, true), u(3, 0));
    assert_eq!(s(StreamStage::Later, true), u(1, 0));
    assert_eq!(Kind::Task.units(), u(1, 1));
    assert_eq!(Kind::Operation.units(), u(1, 1));
    assert_eq!(Kind::DataWrite.units(), u(1, 0));
    assert_eq!(Kind::DtmfDelivery.units(), u(1, 0));
}

#[test]
fn admission_checks_the_same_sum_as_native_offers_and_is_all_or_nothing() {
    let mut l = CapacityLedger::new();
    // native_offers.rs: journal needs 1 + 2r + 2 more, receipts 2 more.
    // r = 3: 9 journal units, 2 receipts.
    let j = Budget {
        limit: 20,
        consumed: 11,
        other: 0,
    };
    let rc = Budget {
        limit: 5,
        consumed: 3,
        other: 0,
    };
    assert_eq!(
        l.admit(1, t("a"), 3, IMMEDIATE, Scope::All, j, rc),
        Ok(u(8, 1))
    );
    let j = Budget {
        limit: 20,
        consumed: 12,
        other: 0,
    };
    assert_eq!(
        l.admit(2, t("a"), 3, IMMEDIATE, Scope::All, j, rc),
        Err(CapacityError::Journal)
    );
    let rc = Budget {
        limit: 4,
        consumed: 3,
        other: 0,
    };
    assert_eq!(
        l.admit(2, t("a"), 3, IMMEDIATE, Scope::All, budget(100), rc),
        Err(CapacityError::Receipts)
    );
    assert_eq!(l.len(), 1, "a refused admission holds nothing");
    assert_eq!(l.held(Scope::All), u(8, 1));
    let j = Budget {
        limit: 100,
        consumed: 0,
        other: 84,
    };
    assert_eq!(
        l.admit(3, t("a"), 3, IMMEDIATE, Scope::All, j, budget(100)),
        Err(CapacityError::Journal)
    );
    let j = Budget {
        limit: 100,
        consumed: 0,
        other: 83,
    };
    assert!(l
        .admit(3, t("a"), 3, IMMEDIATE, Scope::All, j, budget(100))
        .is_ok());
}

#[test]
fn every_term_competes_for_the_same_budget() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", Kind::Task).unwrap();
    admit(&mut l, 2, "a", Kind::Operation).unwrap();
    admit(&mut l, 3, "a", Kind::stream()).unwrap();
    admit(&mut l, 4, "a", Kind::DataWrite).unwrap();
    admit(&mut l, 5, "a", Kind::DtmfDelivery).unwrap();
    assert_eq!(l.held(Scope::All), u(1 + 1 + 5 + 1 + 1, 1 + 1 + 1));
    // tasks/storage.rs appends one task event: budget::journal(connection, limit, 1).
    let j = budget(10);
    assert!(l.fits(Scope::All, j, budget(10), u(1, 0)));
    assert!(!l.fits(Scope::All, j, budget(10), u(2, 0)));
    let rc = budget(4);
    assert!(l.fits(Scope::All, budget(100), rc, u(0, 1)));
    assert!(!l.fits(Scope::All, budget(100), rc, u(0, 2)));
    // A disposition frees the writer's unit.
    assert_eq!(l.release(&4), Some(u(1, 0)));
    assert!(l.fits(Scope::All, j, budget(10), u(2, 0)));
    // A new stream is refused when its 5 + 1 units do not fit.
    assert_eq!(
        l.admit_kind(
            9,
            t("a"),
            Kind::stream(),
            IMMEDIATE,
            Scope::All,
            budget(13),
            budget(10)
        ),
        Err(CapacityError::Journal)
    );
}

#[test]
fn native_transitions_release_exactly_what_they_should() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", Kind::native(3)).unwrap();
    l.cancel_requested(&1).unwrap();
    l.cancel_requested(&1).unwrap();
    assert_eq!(
        l.held(Scope::All),
        u(7, 0),
        "the first cancel spends its unit once"
    );
    l.uncertain(&1).unwrap();
    assert_eq!(l.held(Scope::All).journal, 3);
    // Nothing here ends an unknown hold or makes it live. Only an attributed
    // custody.release may, and this ledger has no way to send one.
    assert_eq!(l.live(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.release(&1), None);
    assert_eq!(l.held(Scope::All), u(3, 0));
}

#[test]
fn a_live_native_returns_its_reserve_once() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", Kind::native(3)).unwrap();
    l.cancel_requested(&1).unwrap();
    l.live(&1).unwrap();
    assert_eq!(l.held(Scope::All), u(3, 0));
    assert_eq!(l.phase(&1), Some(Phase::Live));
    assert_eq!(l.uncertain(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.cancel_requested(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.live(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.release(&1), Some(u(3, 0)));
    assert_eq!(l.release(&1), None);
    assert_eq!(l.held(Scope::All), Units::default());
    assert_eq!(l.tenants(), 0, "an empty tenant is dropped");
    assert_eq!(l.live(&9), Err(CapacityError::Unknown));
}

#[test]
fn stream_transitions_follow_the_stage_and_never_go_back() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", Kind::stream()).unwrap();
    l.advance(&1, StreamStage::Preparing).unwrap();
    assert_eq!(l.held(Scope::All), u(4, 1));
    assert_eq!(
        l.advance(&1, StreamStage::Accepted),
        Err(CapacityError::WrongPhase)
    );
    l.cancel_requested(&1).unwrap();
    assert_eq!(l.held(Scope::All), u(2, 0));
    l.advance(&1, StreamStage::Later).unwrap();
    assert_eq!(l.held(Scope::All), u(1, 0));
    assert_eq!(l.phase(&1), None, "not a native entry");
    assert_eq!(l.live(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.uncertain(&1), Err(CapacityError::WrongPhase));
    admit(&mut l, 2, "a", Kind::Task).unwrap();
    assert_eq!(l.cancel_requested(&2), Err(CapacityError::WrongPhase));
    assert_eq!(
        l.advance(&2, StreamStage::Later),
        Err(CapacityError::WrongPhase)
    );
}

/// What the recovery plan hands over for one operation left Unknown.
struct Owed {
    record: u32,
    tenant: &'static str,
    reserve: u16,
    cancel_requested: bool,
}

#[test]
fn rehold_after_a_crash_restores_exactly_the_totals_held_before_it() {
    // Before the crash: three natives reached Unknown (one with its first
    // cancel decision written), plus work that closes Interrupted on restart.
    let owed = [
        Owed {
            record: 1,
            tenant: "a",
            reserve: 3,
            cancel_requested: false,
        },
        Owed {
            record: 2,
            tenant: "a",
            reserve: 257,
            cancel_requested: true,
        },
        Owed {
            record: 3,
            tenant: "b",
            reserve: 1,
            cancel_requested: false,
        },
    ];
    let mut before = CapacityLedger::new();
    for o in &owed {
        admit(&mut before, o.record, o.tenant, Kind::native(o.reserve)).unwrap();
        before.uncertain(&o.record).unwrap();
        if o.cancel_requested {
            before.cancel_requested(&o.record).unwrap();
        }
    }
    let lost = Kind::native(9);
    admit(&mut before, 50, "a", lost).unwrap();
    let crash = before.held(Scope::All).journal - lost.units().journal;

    // After restart: a full budget would refuse an admission, never a re-hold.
    let mut after: CapacityLedger<u32> = CapacityLedger::new();
    for o in &owed {
        let held = after
            .rehold(
                o.record,
                t(o.tenant),
                unknown_native(o.reserve, o.cancel_requested),
            )
            .unwrap();
        assert_eq!(
            held,
            units(
                o.reserve,
                Phase::InFlight {
                    unknown: true,
                    cancel_requested: o.cancel_requested
                }
            )
        );
        assert!(
            held.journal <= u64::from(o.reserve) + 1,
            "never charged the in-flight 2r+1"
        );
    }
    assert_eq!(after.held(Scope::All).journal, crash);
    for tenant in ["a", "b"] {
        let mut b = before.held(Scope::Tenant(&t(tenant)));
        if tenant == "a" {
            b = b.sub(lost.units());
        }
        assert_eq!(after.held(Scope::Tenant(&t(tenant))), b);
    }
    for o in &owed {
        assert_eq!(after.phase(&o.record), before.phase(&o.record));
    }
    assert_eq!(
        after.rehold(1, t("a"), unknown_native(3, false)),
        Err(CapacityError::AlreadyReserved)
    );
    assert_eq!(
        after.rehold(4, t("a"), unknown_native(0, false)),
        Err(CapacityError::InvalidReserve)
    );
}

#[test]
fn rehold_cannot_be_used_to_exceed_limits_for_new_work() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    // Re-held work alone already exceeds the journal limit of 10.
    l.rehold(1, t("a"), unknown_native(9, false)).unwrap(); // 10
    l.rehold(2, t("a"), Kind::Task).unwrap(); // 1
    let j = budget(10);
    // Every kind of new work is refused, and nothing is held for it.
    for (h, kind) in [
        (10, Kind::native(1)),
        (11, Kind::stream()),
        (12, Kind::Task),
        (13, Kind::Operation),
        (14, Kind::DataWrite),
        (15, Kind::DtmfDelivery),
    ] {
        assert_eq!(
            l.admit_kind(h, t("a"), kind, NONE, Scope::All, j, budget(100)),
            Err(CapacityError::Journal)
        );
    }
    assert!(!l.fits(Scope::All, j, budget(100), u(0, 0)), "already over");
    assert_eq!(l.len(), 2);
    // Work whose end is known gives its unit back, but the Unknown keeps its
    // own: it fills the limit alone, so nothing new fits.
    assert_eq!(l.release(&1), None);
    l.release(&2).unwrap();
    assert_eq!(
        l.admit_kind(12, t("a"), Kind::Task, NONE, Scope::All, j, budget(100)),
        Err(CapacityError::Journal)
    );
    let j = budget(11);
    assert!(l
        .admit_kind(12, t("a"), Kind::Task, NONE, Scope::All, j, budget(100))
        .is_ok());
}

#[test]
fn per_tenant_totals_are_kept_beside_the_store_wide_total() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", Kind::native(1)).unwrap(); // 4
    admit(&mut l, 2, "b", Kind::native(2)).unwrap(); // 6
    admit(&mut l, 3, "a", Kind::native(3)).unwrap(); // 8
    assert_eq!(l.held(Scope::Tenant(&t("a"))).journal, 12);
    assert_eq!(l.held(Scope::Tenant(&t("b"))).journal, 6);
    assert_eq!(l.held(Scope::All).journal, 18);
    let tight = budget(20);
    assert!(l
        .admit(
            4,
            t("b"),
            3,
            IMMEDIATE,
            Scope::Tenant(&t("b")),
            tight,
            budget(9)
        )
        .is_ok());
    assert_eq!(
        l.admit(
            5,
            t("a"),
            3,
            IMMEDIATE,
            Scope::Tenant(&t("a")),
            tight,
            budget(9)
        ),
        Err(CapacityError::Journal)
    );
    assert!(l.fits(Scope::Tenant(&t("c")), tight, budget(9), u(20, 0)));
    assert!(!l.fits(Scope::All, tight, budget(9), u(1, 0)));
}

#[test]
fn admission_refuses_bad_reserves_and_duplicates() {
    let mut l = CapacityLedger::new();
    assert_eq!(
        admit(&mut l, 1, "a", Kind::native(0)),
        Err(CapacityError::InvalidReserve)
    );
    assert_eq!(
        admit(&mut l, 1, "a", Kind::native(258)),
        Err(CapacityError::InvalidReserve)
    );
    admit(&mut l, 1, "a", Kind::native(257)).unwrap();
    assert_eq!(
        admit(&mut l, 1, "a", Kind::Task),
        Err(CapacityError::AlreadyReserved)
    );
}

#[test]
fn overflowing_budgets_refuse_instead_of_wrapping() {
    let mut l = CapacityLedger::new();
    let huge = Budget {
        limit: u64::MAX,
        consumed: u64::MAX - 2,
        other: 0,
    };
    assert_eq!(
        l.admit(1, t("a"), 3, IMMEDIATE, Scope::All, huge, budget(10)),
        Err(CapacityError::Journal)
    );
}

#[test]
fn immediate_cost_cannot_wrap_before_the_scope_check() {
    let mut l = CapacityLedger::new();
    let max = limits(u64::MAX, u64::MAX);
    for (immediate, budget) in [
        (u(u64::MAX, 0), CapacityError::Journal),
        (u(0, u64::MAX), CapacityError::Receipts),
    ] {
        assert_eq!(
            l.admit_within(1, t("a"), Kind::Task, immediate, max, None),
            Err(Refused::Limit {
                scope: Over::Store,
                budget,
                already_over: false,
            })
        );
        assert!(l.is_empty());
        assert_eq!(l.tenants(), 0);
        assert_eq!(l.held(Scope::All), NONE);
    }
    let exact = u(u64::MAX - 1, u64::MAX - 1);
    assert_eq!(
        l.admit_within(1, t("a"), Kind::Task, exact, max, None),
        Ok(u(1, 1))
    );
    assert_eq!(l.held(Scope::All), u(1, 1));
}

#[test]
fn fresh_admission_cannot_start_at_a_discounted_phase() {
    let mut l = CapacityLedger::new();
    for kind in [
        unknown_native(3, false),
        Kind::Native {
            reserve: 3,
            phase: Phase::Live,
        },
        Kind::Native {
            reserve: 3,
            phase: Phase::InFlight {
                unknown: false,
                cancel_requested: true,
            },
        },
        Kind::Stream {
            stage: StreamStage::Accepted,
            cancel_requested: true,
        },
        Kind::Stream {
            stage: StreamStage::Preparing,
            cancel_requested: false,
        },
        Kind::stream().at_restart(),
    ] {
        assert_eq!(
            admit(&mut l, 1, "a", kind),
            Err(CapacityError::WrongPhase),
            "{kind:?}"
        );
        assert!(l.is_empty());
        assert_eq!(l.held(Scope::All), NONE);
    }
    let owed = unknown_native(3, true);
    l.rehold(1, t("a"), owed).unwrap();
    assert_eq!(
        admit(&mut l, 1, "a", Kind::native(3)),
        Err(CapacityError::AlreadyReserved)
    );
    // The API suppresses a duplicate observation. An actual second
    // transition is still rejected by the chart, even for this holder.
    assert_eq!(
        Change::Uncertain.apply(owed, true),
        Err(CapacityError::WrongPhase)
    );
    assert_eq!(
        Change::Uncertain.apply(owed, false),
        Err(CapacityError::WrongPhase)
    );
    l.uncertain(&1).unwrap();
    assert_eq!(l.held(Scope::All), owed.units());
    assert_eq!(
        l.release(&1),
        None,
        "an unknown hold does not end by itself"
    );
    assert_eq!(l.held(Scope::All), owed.units());
}

#[test]
fn a_different_tenant_cannot_lend_headroom_to_the_one_being_charged() {
    let mut ledger = CapacityLedger::new();
    let held = admit(&mut ledger, 1, "a", Kind::native(2)).unwrap();
    assert_eq!(
        ledger.admit(
            2,
            t("a"),
            2,
            NONE,
            Scope::Tenant(&t("b")),
            budget(held.journal),
            budget(10)
        ),
        Err(CapacityError::WrongTenant)
    );
    assert_eq!(ledger.held(Scope::All), held);
    assert_eq!(ledger.held(Scope::Tenant(&t("b"))), NONE);
    assert_eq!(ledger.kind(&2), None);
}

#[test]
fn a_mismatched_holder_cannot_change_or_release_a_reservation() {
    let mut ledger = CapacityLedger::new();
    let held = admit(&mut ledger, 1, "a", Kind::native(2)).unwrap();
    assert_eq!(ledger.uncertain(&2), Err(CapacityError::Unknown));
    assert_eq!(ledger.cancel_requested(&2), Err(CapacityError::Unknown));
    assert_eq!(ledger.live(&2), Err(CapacityError::Unknown));
    assert_eq!(ledger.release(&2), None);
    assert_eq!(ledger.held(Scope::All), held);
    assert_eq!(ledger.kind(&1), Some(Kind::native(2)));
    for (kind, change) in [
        (Kind::native(3), Change::Uncertain),
        (Kind::native(3), Change::Live),
        (Kind::stream(), Change::Advance(StreamStage::Preparing)),
        (Kind::stream(), Change::CancelRequested),
    ] {
        assert_eq!(change.apply(kind, false), Err(CapacityError::WrongPhase));
        assert!(!chart::release(kind, false));
        assert!(change.apply(kind, true).is_ok());
        assert!(chart::release(kind, true));
    }
    // An unknown hold is refused even to its own holder.
    let unknown = unknown_native(3, false);
    assert_eq!(
        Change::Live.apply(unknown, true),
        Err(CapacityError::WrongPhase)
    );
    assert!(!chart::release(unknown, true));
}

// ---- counter-test against a literal model of budget.rs -------------------

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x % n
    }
}

/// One `native_admission_sources` row joined to its operation and lifetime.
struct NativeRow {
    holder: u32,
    state: &'static str,
    cancel_requested: bool,
    reserve: u64,
    /// `Some(retired)` once a lifetime row exists.
    lifetime: Option<bool>,
}

/// Rows as the tables hold them today, with the state strings the SQL uses.
#[derive(Default)]
struct Tables {
    native: Vec<NativeRow>,
    /// native_stream_operations joined to operations: holder, state, cancel.
    streams: Vec<(u32, &'static str, bool)>,
    tasks: Vec<(u32, &'static str)>,
    v1_operations: Vec<(u32, &'static str)>,
    /// holder, disposition recorded.
    data_writes: Vec<(u32, bool)>,
    dtmf: Vec<(u32, bool)>,
}

const TERMINAL: [&str; 3] = ["completed", "cancelled", "failed"];
const LIVE_TASK: [&str; 3] = ["ready", "running", "waiting"];

fn open(state: &str) -> bool {
    !TERMINAL.contains(&state)
}

impl Tables {
    /// `budget.rs` `fits`: common + native + streams + writers, written the
    /// way its SQL computes them, for the journal (true) or receipt (false)
    /// budget.
    fn sum(&self, journal: bool) -> u64 {
        let count = |n: usize| n as u64;
        let common = count(
            self.tasks
                .iter()
                .filter(|(_, s)| LIVE_TASK.contains(s))
                .count(),
        ) + count(self.v1_operations.iter().filter(|(_, s)| open(s)).count());
        let native = if journal {
            let in_flight: u64 = self
                .native
                .iter()
                .filter(|n| open(n.state))
                .map(|n| {
                    (if n.state == "unknown" {
                        n.reserve
                    } else {
                        2 * n.reserve + 1
                    }) + u64::from(!n.cancel_requested)
                })
                .sum();
            let lifetimes: u64 = self
                .native
                .iter()
                .filter(|n| n.lifetime == Some(false))
                .map(|n| n.reserve)
                .sum();
            in_flight + lifetimes
        } else {
            count(
                self.native
                    .iter()
                    .filter(|n| open(n.state) && !n.cancel_requested)
                    .count(),
            )
        };
        let streams = if journal {
            self.streams
                .iter()
                .filter(|(_, s, _)| open(s))
                .map(|(_, s, c)| {
                    (match *s {
                        "accepted" => 3,
                        "preparing" => 2,
                        _ => 1,
                    }) + if *c { 0 } else { 2 }
                })
                .sum()
        } else {
            count(
                self.streams
                    .iter()
                    .filter(|(_, s, c)| open(s) && !c)
                    .count(),
            )
        };
        let writers = if journal {
            count(self.data_writes.iter().filter(|(_, d)| !d).count())
                + count(self.dtmf.iter().filter(|(_, d)| !d).count())
        } else {
            0
        };
        common + native + streams + writers
    }
}

fn pick<'a, T>(r: &mut Rng, v: &'a mut [T]) -> Option<&'a mut T> {
    if v.is_empty() {
        return None;
    }
    let i = r.below(v.len() as u64) as usize;
    v.get_mut(i)
}

/// Counter-test: over random histories the ledger's running totals equal
/// budget.rs's sums over the equivalent rows, and a full recount.
#[test]
fn running_totals_equal_the_budget_sql_over_random_histories() {
    let mut ops = [0u64; 9];
    for seed in 1..=200u64 {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut l: CapacityLedger<u32> = CapacityLedger::new();
        let mut db = Tables::default();
        let mut next = 0u32;
        for _ in 0..400 {
            let k = r.below(9) as usize;
            let ok = match k {
                0 => {
                    next += 1;
                    let reserve = 1 + r.below(257);
                    let tenant = format!("t{}", r.below(3));
                    db.native.push(NativeRow {
                        holder: next,
                        state: "accepted",
                        cancel_requested: false,
                        reserve,
                        lifetime: None,
                    });
                    admit(&mut l, next, &tenant, Kind::native(reserve as u16)).is_ok()
                }
                1 => {
                    next += 1;
                    db.streams.push((next, "accepted", false));
                    admit(&mut l, next, "t0", Kind::stream()).is_ok()
                }
                2 => {
                    next += 1;
                    let kind = match r.below(4) {
                        0 => {
                            db.tasks.push((next, LIVE_TASK[r.below(3) as usize]));
                            Kind::Task
                        }
                        1 => {
                            db.v1_operations.push((next, "accepted"));
                            Kind::Operation
                        }
                        2 => {
                            db.data_writes.push((next, false));
                            Kind::DataWrite
                        }
                        _ => {
                            db.dtmf.push((next, false));
                            Kind::DtmfDelivery
                        }
                    };
                    admit(&mut l, next, "t1", kind).is_ok()
                }
                3 => match pick(&mut r, &mut db.native) {
                    // A native outcome becomes unknown.
                    Some(n) if open(n.state) && n.state != "unknown" => {
                        n.state = "unknown";
                        l.uncertain(&n.holder).is_ok()
                    }
                    _ => false,
                },
                4 => {
                    // The first cancel decision on a native or stream entry.
                    if r.below(2) == 0 {
                        match pick(&mut r, &mut db.native) {
                            Some(n) if open(n.state) => {
                                n.cancel_requested = true;
                                l.cancel_requested(&n.holder).is_ok()
                            }
                            _ => false,
                        }
                    } else {
                        match pick(&mut r, &mut db.streams) {
                            Some(s) if open(s.1) => {
                                s.2 = true;
                                l.cancel_requested(&s.0).is_ok()
                            }
                            _ => false,
                        }
                    }
                }
                5 => match pick(&mut r, &mut db.native) {
                    // A native completes and its lifetime starts.
                    Some(n) if open(n.state) && n.state != "unknown" => {
                        n.state = "completed";
                        n.lifetime = Some(false);
                        l.live(&n.holder).is_ok()
                    }
                    _ => false,
                },
                6 => match pick(&mut r, &mut db.streams) {
                    // A stream moves on.
                    Some(s) if open(s.1) => {
                        let (state, stage) = match s.1 {
                            "accepted" => ("preparing", StreamStage::Preparing),
                            // Every other non-terminal state is the SQL's ELSE 1.
                            _ => (
                                ["ready", "committing", "unknown", "interrupted"]
                                    [r.below(4) as usize],
                                StreamStage::Later,
                            ),
                        };
                        s.1 = state;
                        l.advance(&s.0, stage).is_ok()
                    }
                    _ => false,
                },
                7 => match pick(&mut r, &mut db.tasks) {
                    // A task moves between live states: no unit change.
                    Some(task) if task.1 != "completed" => {
                        task.1 = LIVE_TASK[r.below(3) as usize];
                        true
                    }
                    _ => false,
                },
                _ => {
                    // Something ends: release in the ledger, end the row.
                    let h = 1 + r.below(u64::from(next.max(1))) as u32;
                    let released = l.release(&h).is_some();
                    if let Some(n) = db.native.iter_mut().find(|n| n.holder == h) {
                        if n.state == "unknown" {
                            assert!(!released, "an unknown hold must stay");
                        } else if n.lifetime == Some(false) {
                            n.lifetime = Some(true);
                        } else if open(n.state) {
                            n.state = "failed";
                        }
                    } else if let Some(s) = db.streams.iter_mut().find(|s| s.0 == h) {
                        s.1 = "completed";
                    } else if let Some(x) = db.tasks.iter_mut().find(|x| x.0 == h) {
                        x.1 = "completed";
                    } else if let Some(x) = db.v1_operations.iter_mut().find(|x| x.0 == h) {
                        x.1 = "completed";
                    } else if let Some(x) = db.data_writes.iter_mut().find(|x| x.0 == h) {
                        x.1 = true;
                    } else if let Some(x) = db.dtmf.iter_mut().find(|x| x.0 == h) {
                        x.1 = true;
                    }
                    released
                }
            };
            if ok {
                ops[k] += 1;
            }
            let held = l.held(Scope::All);
            assert_eq!(held.journal, db.sum(true), "seed {seed}: journal sum");
            assert_eq!(held.receipts, db.sum(false), "seed {seed}: receipt count");
            assert_eq!(held, l.recount(Scope::All));
            for i in 0..3 {
                let tenant = t(&format!("t{i}"));
                assert_eq!(
                    l.held(Scope::Tenant(&tenant)),
                    l.recount(Scope::Tenant(&tenant))
                );
            }
        }
    }
    // Every kind of step really happens.
    assert!(ops.iter().all(|n| *n > 1_000), "{ops:?}");
}

fn limits(journal: u64, receipts: u64) -> Limits {
    Limits {
        journal: budget(journal),
        receipts: budget(receipts),
    }
}

#[test]
fn held_work_finishes_and_releases_while_the_store_is_over_its_limit() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    // After a restart the re-held work alone is over both limits.
    l.rehold(1, t("a"), unknown_native(9, false)).unwrap(); // 10 journal, 1 receipt
    l.rehold(2, t("a"), Kind::stream().at_restart()).unwrap(); // 3, 1
    let store = limits(10, 1);
    assert!(l.breach(Scope::All, store).is_some());
    // Its own writes spend what it holds: no transition consults a budget.
    l.cancel_requested(&1).unwrap();
    l.cancel_requested(&2).unwrap();
    l.advance(&2, StreamStage::Later).unwrap();
    assert_eq!(l.held(Scope::All), u(9 + 1, 0));
    // The finished stream returns its unit. The unknown native keeps its own,
    // which alone is within the limit.
    assert_eq!(l.release(&1), None);
    assert_eq!(l.release(&2), Some(u(1, 0)));
    assert_eq!(l.held(Scope::All), u(9, 0));
    assert_eq!(l.breach(Scope::All, store), None);
    assert!(l
        .admit_within(3, t("a"), Kind::Task, NONE, store, None)
        .is_ok());
}

#[test]
fn a_tenant_over_its_quota_is_refused_alone() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    let store = limits(1_000, 1_000);
    let quota = Some(limits(10, 10));
    l.rehold(1, t("a"), unknown_native(9, false)).unwrap(); // tenant a: 10 journal
    assert_eq!(
        l.admit_within(2, t("a"), Kind::Task, NONE, store, quota),
        Err(Refused::Limit {
            scope: Over::Tenant,
            budget: CapacityError::Journal,
            already_over: false,
        }),
        "at the quota but not over it"
    );
    l.rehold(3, t("a"), Kind::DataWrite).unwrap(); // 11: over
    assert_eq!(
        l.admit_within(2, t("a"), Kind::DataWrite, NONE, store, quota),
        Err(Refused::Limit {
            scope: Over::Tenant,
            budget: CapacityError::Journal,
            already_over: true,
        })
    );
    assert_eq!(
        l.breach(Scope::Tenant(&t("a")), limits(10, 10)),
        Some(Breach {
            journal: 1,
            receipts: 0
        })
    );
    // Another tenant is unaffected.
    assert!(l
        .admit_within(4, t("b"), Kind::Task, IMMEDIATE, store, quota)
        .is_ok());
    assert_eq!(l.breach(Scope::Tenant(&t("b")), limits(10, 10)), None);
}

#[test]
fn a_store_over_its_limit_refuses_every_tenant_and_reports_the_breach() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    let store = Limits {
        journal: Budget {
            limit: 20,
            consumed: 15,
            other: 0,
        },
        receipts: budget(100),
    };
    l.rehold(1, t("a"), unknown_native(9, true)).unwrap(); // 9 journal: 24 > 20
    for (h, tenant) in [(2, "a"), (3, "b"), (4, "c")] {
        assert_eq!(
            l.admit_within(
                h,
                t(tenant),
                Kind::DtmfDelivery,
                NONE,
                store,
                Some(limits(1_000, 1_000))
            ),
            Err(Refused::Limit {
                scope: Over::Store,
                budget: CapacityError::Journal,
                already_over: true,
            })
        );
    }
    assert_eq!(
        l.breach(Scope::All, store),
        Some(Breach {
            journal: 4,
            receipts: 0
        }),
        "a value the service can raise as an operator alert"
    );
    assert_eq!(l.len(), 1, "refused work holds nothing");
    assert_eq!(
        l.admit_within(1, t("a"), Kind::Task, NONE, store, None),
        Err(Refused::Invalid(CapacityError::AlreadyReserved))
    );
}

#[test]
fn owed_streams_and_natives_are_re_held_in_their_unknown_form() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    let held = l
        .rehold(
            1,
            t("a"),
            Kind::Stream {
                stage: StreamStage::Accepted,
                cancel_requested: true,
            }
            .at_restart(),
        )
        .unwrap();
    assert_eq!(held, u(1, 0), "unknown stream: ELSE 1, cancel kept");
    let held = l.rehold(2, t("a"), Kind::native(3).at_restart()).unwrap();
    assert_eq!(
        held,
        units(
            3,
            Phase::InFlight {
                unknown: true,
                cancel_requested: false
            }
        )
    );
    assert_eq!(
        l.rehold(3, t("a"), Kind::Task.at_restart()).unwrap(),
        u(1, 1)
    );
    assert_eq!(
        l.rehold(4, t("a"), Kind::native(0).at_restart()),
        Err(CapacityError::InvalidReserve)
    );
}

#[test]
fn admit_within_holds_what_it_admits_so_headroom_is_used_once() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    let store = limits(10, 100);
    // A task holds 1 and needs 1 immediate on top. With a limit of 3 (and
    // `consumed` left at 0) two fit; a third only fits if the first two
    // were never held.
    let store4 = limits(3, 100);
    assert_eq!(
        l.admit_within(1, t("a"), Kind::Task, IMMEDIATE, store4, None),
        Ok(u(1, 1))
    );
    assert_eq!(l.held(Scope::All), u(1, 1), "the admission is held");
    assert_eq!(l.kind(&1), Some(Kind::Task));
    assert!(l
        .admit_within(2, t("a"), Kind::Task, IMMEDIATE, store4, None)
        .is_ok());
    assert_eq!(
        l.admit_within(3, t("a"), Kind::Task, IMMEDIATE, store4, None),
        Err(Refused::Limit {
            scope: Over::Store,
            budget: CapacityError::Journal,
            already_over: false,
        }),
        "the same headroom is not handed out twice"
    );
    // Per tenant too.
    let quota = Some(limits(2, 100));
    assert!(l
        .admit_within(4, t("b"), Kind::Task, IMMEDIATE, store, quota)
        .is_ok());
    assert_eq!(
        l.admit_within(5, t("b"), Kind::Task, IMMEDIATE, store, quota),
        Err(Refused::Limit {
            scope: Over::Tenant,
            budget: CapacityError::Journal,
            already_over: false,
        })
    );
}

#[test]
fn admit_within_checks_the_receipt_limit_at_both_scopes() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    // A native needs 1 receipt held plus 1 immediate.
    assert_eq!(
        l.admit_within(1, t("a"), Kind::native(1), IMMEDIATE, limits(100, 1), None),
        Err(Refused::Limit {
            scope: Over::Store,
            budget: CapacityError::Receipts,
            already_over: false,
        })
    );
    assert_eq!(
        l.admit_within(
            1,
            t("a"),
            Kind::native(1),
            IMMEDIATE,
            limits(100, 100),
            Some(limits(100, 1))
        ),
        Err(Refused::Limit {
            scope: Over::Tenant,
            budget: CapacityError::Receipts,
            already_over: false,
        })
    );
    assert!(l
        .admit_within(
            1,
            t("a"),
            Kind::native(1),
            IMMEDIATE,
            limits(100, 2),
            Some(limits(100, 2))
        )
        .is_ok());
    assert_eq!(l.len(), 1);
}

#[test]
fn admit_within_counts_the_immediate_units() {
    let mut l: CapacityLedger<u32> = CapacityLedger::new();
    // A data write holds 1 journal unit; with 2 immediate it needs 3.
    let immediate = u(2, 0);
    assert!(matches!(
        l.admit_within(1, t("a"), Kind::DataWrite, immediate, limits(2, 10), None),
        Err(Refused::Limit {
            budget: CapacityError::Journal,
            ..
        })
    ));
    assert!(matches!(
        l.admit_within(1, t("a"), Kind::DataWrite, u(0, 1), limits(10, 0), None),
        Err(Refused::Limit {
            budget: CapacityError::Receipts,
            ..
        })
    ));
    assert_eq!(
        l.admit_within(1, t("a"), Kind::DataWrite, immediate, limits(3, 10), None),
        Ok(u(1, 0)),
        "immediate units are checked, not held"
    );
    assert_eq!(l.held(Scope::All), u(1, 0));
}

/// Both admission entry points take the same decision for the same input.
#[test]
fn admit_kind_and_admit_within_agree() {
    let mut r = Rng(99);
    for _ in 0..2_000 {
        let mut a: CapacityLedger<u32> = CapacityLedger::new();
        let mut b: CapacityLedger<u32> = CapacityLedger::new();
        for h in 0..r.below(6) as u32 {
            let k = Kind::native(1 + r.below(20) as u16);
            a.rehold(h, t("a"), k).unwrap();
            b.rehold(h, t("a"), k).unwrap();
        }
        let kind = match r.below(4) {
            0 => Kind::native(1 + r.below(30) as u16),
            1 => Kind::stream(),
            2 => Kind::Task,
            _ => Kind::DtmfDelivery,
        };
        let immediate = u(r.below(3), r.below(3));
        let lim = Limits {
            journal: Budget {
                limit: r.below(200),
                consumed: r.below(50),
                other: r.below(10),
            },
            receipts: Budget {
                limit: r.below(12),
                consumed: r.below(4),
                other: 0,
            },
        };
        let x = a.admit_kind(
            100,
            t("a"),
            kind,
            immediate,
            Scope::All,
            lim.journal,
            lim.receipts,
        );
        let y = b.admit_within(100, t("a"), kind, immediate, lim, None);
        match (x, y) {
            (Ok(p), Ok(q)) => assert_eq!(p, q),
            (Err(e), Err(Refused::Limit { budget, .. })) => assert_eq!(e, budget),
            other => panic!("disagree: {other:?}"),
        }
        assert_eq!(a.held(Scope::All), b.held(Scope::All));
    }
}

#[test]
fn at_restart_keeps_a_native_entrys_cancel_flag() {
    for unknown in [false, true] {
        for cancel_requested in [false, true] {
            let k = Kind::Native {
                reserve: 3,
                phase: Phase::InFlight {
                    unknown,
                    cancel_requested,
                },
            }
            .at_restart();
            assert_eq!(
                k,
                Kind::Native {
                    reserve: 3,
                    phase: Phase::InFlight {
                        unknown: true,
                        cancel_requested
                    }
                },
                "unknown {unknown}, cancel {cancel_requested}"
            );
            // r plus the decision slot and a receipt, both gone once cancelled.
            let open = u64::from(!cancel_requested);
            assert_eq!(k.units(), u(3 + open, open));
            let mut l: CapacityLedger<u32> = CapacityLedger::new();
            assert_eq!(l.rehold(1, t("a"), k).unwrap(), u(3 + open, open));
        }
    }
    let live = Kind::Native {
        reserve: 3,
        phase: Phase::Live,
    };
    assert_eq!(live.at_restart(), unknown_native(3, false));
    for cancel_requested in [false, true] {
        for stage in [
            StreamStage::Accepted,
            StreamStage::Preparing,
            StreamStage::Later,
        ] {
            assert_eq!(
                Kind::Stream {
                    stage,
                    cancel_requested
                }
                .at_restart(),
                Kind::Stream {
                    stage: StreamStage::Later,
                    cancel_requested
                }
            );
        }
    }
}

#[test]
fn only_a_decided_release_gives_back_what_a_lost_move_holds() {
    use connect_call_settlement::{release, Attestation, Call, Outcome, Request};
    let decided = release(
        &Call {
            runtime: "1",
            revision: 4,
            outcome: Outcome::Unknown,
            sent_at: Some(1_000),
            ring_limit: None,
            retired: false,
            released: false,
        },
        "2",
        2_000,
        Request {
            authorized: true,
            expected_revision: 4,
            without_ring_limit: true,
            original_may_run: false,
            evidence: Attestation::new("credential", "The trunk shows no call").unwrap(),
        },
    )
    .unwrap();
    for cancelled in [false, true] {
        let mut l = CapacityLedger::<u32>::new();
        let lost = unknown_native(3, cancelled);
        l.rehold(1, t("a"), lost).unwrap();
        l.rehold(2, t("a"), lost).unwrap();
        admit(&mut l, 3, "a", Kind::native(3)).unwrap();
        let before = l.held(Scope::All);
        assert_eq!(l.release(&1), None, "ordinary cleanup proves nothing");
        assert_eq!(
            l.release_lost(&3, &decided),
            None,
            "a live move is not lost"
        );
        assert_eq!(l.release_lost(&9, &decided), None);
        assert_eq!(l.held(Scope::All), before);
        let back = l.release_lost(&1, &decided).unwrap();
        assert_eq!(back, lost.units());
        assert_eq!(l.release_lost(&1, &decided), None);
        for scope in [Scope::All, Scope::Tenant(&t("a"))] {
            let now = l.held(scope);
            assert_eq!(now.journal + back.journal, before.journal);
            assert_eq!(now.receipts + back.receipts, before.receipts);
        }
        assert_eq!(l.kind(&2), Some(lost));
    }
}
