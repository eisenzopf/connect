use super::*;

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
fn admit(
    l: &mut CapacityLedger<u32>,
    h: u32,
    tenant: &str,
    reserve: u16,
) -> Result<Units, CapacityError> {
    l.admit(
        h,
        t(tenant),
        reserve,
        IMMEDIATE,
        Scope::All,
        budget(10_000),
        budget(10_000),
    )
}

#[test]
fn units_match_the_budget_sql_for_every_phase() {
    // r = 3 (two resources plus one).
    let f = |unknown, cancel_requested| {
        units(
            3,
            Phase::InFlight {
                unknown,
                cancel_requested,
            },
        )
    };
    assert_eq!(
        f(false, false),
        Units {
            journal: 8,
            receipts: 1
        }
    ); // 2r+1 + 1
    assert_eq!(
        f(false, true),
        Units {
            journal: 7,
            receipts: 0
        }
    );
    assert_eq!(
        f(true, false),
        Units {
            journal: 4,
            receipts: 1
        }
    ); // r + 1
    assert_eq!(
        f(true, true),
        Units {
            journal: 3,
            receipts: 0
        }
    );
    assert_eq!(
        units(3, Phase::Live),
        Units {
            journal: 3,
            receipts: 0
        }
    );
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
        Ok(Units {
            journal: 8,
            receipts: 1
        })
    );
    // The next one would need 9 more journal units beside 8 held.
    let j = Budget {
        limit: 20,
        consumed: 12,
        other: 0,
    };
    assert_eq!(
        l.admit(2, t("a"), 3, IMMEDIATE, Scope::All, j, rc),
        Err(CapacityError::Journal)
    );
    let j = Budget {
        limit: 100,
        consumed: 0,
        other: 0,
    };
    let rc = Budget {
        limit: 4,
        consumed: 3,
        other: 0,
    };
    assert_eq!(
        l.admit(2, t("a"), 3, IMMEDIATE, Scope::All, j, rc),
        Err(CapacityError::Receipts)
    );
    assert_eq!(l.len(), 1, "a refused admission holds nothing");
    assert_eq!(
        l.held(Scope::All),
        Units {
            journal: 8,
            receipts: 1
        }
    );
    // `other` (tasks, streams, writers) counts against the same limit.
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
fn transitions_release_exactly_what_they_should() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", 3).unwrap();
    assert_eq!(l.held(Scope::All).journal, 8);
    l.cancel_requested(&1).unwrap();
    l.cancel_requested(&1).unwrap();
    assert_eq!(
        l.held(Scope::All),
        Units {
            journal: 7,
            receipts: 0
        },
        "the first cancel spends its unit once"
    );
    l.uncertain(&1).unwrap();
    assert_eq!(l.held(Scope::All).journal, 3);
    l.live(&1).unwrap();
    assert_eq!(
        l.held(Scope::All),
        Units {
            journal: 3,
            receipts: 0
        }
    );
    assert_eq!(l.uncertain(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.cancel_requested(&1), Err(CapacityError::WrongPhase));
    assert_eq!(l.live(&1), Err(CapacityError::WrongPhase));
    assert_eq!(
        l.release(&1),
        Some(Units {
            journal: 3,
            receipts: 0
        })
    );
    assert_eq!(l.release(&1), None);
    assert_eq!(l.held(Scope::All), Units::default());
    assert_eq!(l.tenants(), 0, "an empty tenant is dropped");
    assert_eq!(l.live(&9), Err(CapacityError::Unknown));
}

#[test]
fn per_tenant_totals_are_kept_beside_the_store_wide_total() {
    let mut l = CapacityLedger::new();
    admit(&mut l, 1, "a", 1).unwrap(); // 4
    admit(&mut l, 2, "b", 2).unwrap(); // 6
    admit(&mut l, 3, "a", 3).unwrap(); // 8
    assert_eq!(l.held(Scope::Tenant(&t("a"))).journal, 12);
    assert_eq!(l.held(Scope::Tenant(&t("b"))).journal, 6);
    assert_eq!(l.held(Scope::All).journal, 18);
    // A tenant-scoped quota sees only its own reservations.
    let tight = Budget {
        limit: 20,
        consumed: 0,
        other: 0,
    };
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
    assert!(l.fits(
        Scope::Tenant(&t("c")),
        tight,
        budget(9),
        Units {
            journal: 20,
            receipts: 0
        }
    ));
    assert!(!l.fits(
        Scope::All,
        tight,
        budget(9),
        Units {
            journal: 1,
            receipts: 0
        }
    ));
}

#[test]
fn admission_refuses_bad_reserves_and_duplicates() {
    let mut l = CapacityLedger::new();
    assert_eq!(admit(&mut l, 1, "a", 0), Err(CapacityError::InvalidReserve));
    assert_eq!(
        admit(&mut l, 1, "a", 258),
        Err(CapacityError::InvalidReserve)
    );
    admit(&mut l, 1, "a", 257).unwrap();
    assert_eq!(
        admit(&mut l, 1, "a", 1),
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

/// Counter-test: the running totals always equal a recount of the entries,
/// the way the SQL `SUM` computed them, for the whole ledger and per tenant.
#[test]
fn running_totals_equal_a_full_recount_over_random_histories() {
    let mut ops = [0u64; 6];
    for seed in 1..=300u64 {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut l: CapacityLedger<u32> = CapacityLedger::new();
        for _ in 0..500 {
            let h = r.below(40) as u32;
            let k = r.below(6) as usize;
            let ok = match k {
                0 | 1 => {
                    let tenant = format!("t{}", r.below(3));
                    admit(&mut l, h, &tenant, 1 + r.below(257) as u16).is_ok()
                }
                2 => l.uncertain(&h).is_ok(),
                3 => l.cancel_requested(&h).is_ok(),
                4 => l.live(&h).is_ok(),
                _ => l.release(&h).is_some(),
            };
            if ok {
                ops[k] += 1;
            }
            assert_eq!(l.held(Scope::All), l.recount(Scope::All), "seed {seed}");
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
