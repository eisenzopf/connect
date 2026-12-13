//! Live capacity reservations, replacing the `terminal_reserve` column and
//! every SQL sum and count in `connect-store/src/tasks/budget.rs`.
//!
//! Today every journal or receipt admission re-runs `COUNT(*)` and `SUM`
//! queries over tasks, ledger-version-1 operations, native offers and
//! lifetimes, stream operations, data writes and DTMF deliveries, to learn
//! how much of the store's journal and receipt budget is promised to work
//! that must always be able to finish (terminal facts, audience fan-out, the
//! first cancel decision). Here each such entry holds a typed reservation and
//! the ledger keeps running totals, so a check is O(1) and a transition is
//! O(1). Nothing scans resident entries.
//!
//! Units per entry, exactly as `budget.rs` counts them (`r` is
//! [`crate::binding::Resources::reserve`], resources plus one; "c" means a
//! first explicit cancel decision has been recorded):
//!
//! | [`Kind`]                              | journal units                   | receipt units |
//! |---------------------------------------|---------------------------------|---------------|
//! | `Native`, in flight                   | `2r+1` + (c ? 0 : 1)            | c ? 0 : 1     |
//! | `Native`, in flight, outcome unknown  | `r` + (c ? 0 : 1)               | c ? 0 : 1     |
//! | `Native`, live (unretired lifetime)   | `r`                             | 0             |
//! | `Stream`, accepted / preparing / later | 3 / 2 / 1 + (c ? 0 : 2)        | c ? 0 : 1     |
//! | `Task` (ready, running or waiting)    | 1                               | 1             |
//! | `Operation` (ledger v1, not terminal) | 1                               | 1             |
//! | `DataWrite`, `DtmfDelivery` (no disposition yet) | 1                    | 0             |
//!
//! An entry leaves the ledger when its row would leave the sum (terminal
//! operation, retired lifetime, task done, disposition recorded).
//!
//! Totals are kept for the whole ledger and per tenant. `budget.rs` sums
//! store-wide ([`Scope::All`]); [`Scope::Tenant`] gives per-tenant quotas
//! without another scan. The rows already stored (`consumed`) are the
//! durable side's running counters; see the R5b report for that contract.
//!
//! After a restart the service re-adds, before admitting new work, every
//! entry whose reservation must survive (open tasks, open ledger-v1
//! operations, writes without a disposition, and operations left Unknown
//! whose terminal facts are still owed) with [`CapacityLedger::rehold`],
//! which never refuses for budget.
//!
//! Held work never asks for room. A transition or terminal write of an
//! entry the ledger holds (finish, cancel decision, reconciliation, release)
//! spends the reservation it already has and never calls
//! [`CapacityLedger::fits`] or an admission. That is what lets held work
//! finish and release even while the totals are over a limit. Only new work
//! is checked, at the scope that is over ([`CapacityLedger::admit_within`]).
//!
//! Pure memory: no I/O, clock or storage.
#[cfg(test)]
mod tests;

use crate::binding::Holder;
use crate::ids::TenantId;
use std::collections::HashMap;

/// Phase of a native offer or replacement entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    InFlight {
        unknown: bool,
        cancel_requested: bool,
    },
    Live,
}

/// Stage of a native stream operation (`operations.state` of its record).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum StreamStage {
    Accepted,
    Preparing,
    /// Every other non-terminal state (`ready`, `committing`, `unknown`,
    /// `interrupted`, ...): the SQL's `ELSE 1`. Only `completed`,
    /// `cancelled` and `failed` are terminal and leave the ledger.
    Later,
}

/// What an entry is, with the state its units depend on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A native offer or replacement source (`native_admission_sources`).
    Native { reserve: u16, phase: Phase },
    Stream {
        stage: StreamStage,
        cancel_requested: bool,
    },
    /// A task in `ready`, `running` or `waiting`.
    Task,
    /// A ledger-version-1 operation that is not terminal.
    Operation,
    /// A native data write without a disposition.
    DataWrite,
    /// A native DTMF delivery without a disposition.
    DtmfDelivery,
}

impl Kind {
    /// A newly admitted native entry.
    pub fn native(reserve: u16) -> Self {
        Self::Native {
            reserve,
            phase: Phase::InFlight {
                unknown: false,
                cancel_requested: false,
            },
        }
    }

    /// A newly admitted stream operation.
    pub fn stream() -> Self {
        Self::Stream {
            stage: StreamStage::Accepted,
            cancel_requested: false,
        }
    }

    /// The units this entry holds.
    pub fn units(&self) -> Units {
        match *self {
            Self::Native { reserve, phase } => {
                let r = u64::from(reserve);
                match phase {
                    Phase::InFlight {
                        unknown,
                        cancel_requested,
                    } => Units {
                        journal: if unknown { r } else { 2 * r + 1 } + u64::from(!cancel_requested),
                        receipts: u64::from(!cancel_requested),
                    },
                    Phase::Live => Units {
                        journal: r,
                        receipts: 0,
                    },
                }
            }
            Self::Stream {
                stage,
                cancel_requested,
            } => Units {
                journal: match stage {
                    StreamStage::Accepted => 3,
                    StreamStage::Preparing => 2,
                    StreamStage::Later => 1,
                } + if cancel_requested { 0 } else { 2 },
                receipts: u64::from(!cancel_requested),
            },
            Self::Task | Self::Operation => Units {
                journal: 1,
                receipts: 1,
            },
            Self::DataWrite | Self::DtmfDelivery => Units {
                journal: 1,
                receipts: 0,
            },
        }
    }

    fn valid(&self) -> bool {
        match self {
            Self::Native { reserve, .. } => (1..=257).contains(reserve),
            _ => true,
        }
    }
}

/// Units a native entry with terminal reserve `reserve` holds in `phase`.
pub fn units(reserve: u16, phase: Phase) -> Units {
    Kind::Native { reserve, phase }.units()
}

/// Journal and receipt units.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Units {
    pub journal: u64,
    pub receipts: u64,
}

impl Units {
    fn add(self, o: Units) -> Units {
        Units {
            journal: self.journal + o.journal,
            receipts: self.receipts + o.receipts,
        }
    }
    fn sub(self, o: Units) -> Units {
        Units {
            journal: self.journal - o.journal,
            receipts: self.receipts - o.receipts,
        }
    }
}

/// One of the store's budgets as the caller knows it at the admission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Budget {
    pub limit: u64,
    /// Rows already stored: the durable side's running counter (journal
    /// events; operation plus task-request receipts).
    pub consumed: u64,
    /// Reservations held outside this ledger. Every term of `budget.rs` is an
    /// entry kind here, so this is 0 once all writers report their entries.
    pub other: u64,
}

impl Budget {
    fn fits(&self, held: u64, additional: u64) -> bool {
        self.consumed
            .checked_add(additional)
            .and_then(|n| n.checked_add(self.other))
            .and_then(|n| n.checked_add(held))
            .is_some_and(|n| n <= self.limit)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope<'a> {
    /// The whole ledger, as `budget.rs` sums today.
    All,
    Tenant(&'a TenantId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapacityError {
    /// The journal budget cannot hold this entry's reservation.
    Journal,
    /// The receipt budget cannot hold this entry's reservation.
    Receipts,
    AlreadyReserved,
    Unknown,
    /// The transition does not apply to the entry's kind or phase.
    WrongPhase,
    /// A native reserve outside 1..=257.
    InvalidReserve,
}

/// A store's limits, or one tenant's quota.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Limits {
    pub journal: Budget,
    pub receipts: Budget,
}

/// Which limit refused new work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Over {
    /// The store-wide limit: every tenant is refused.
    Store,
    /// This tenant's quota only.
    Tenant,
}

/// Why [`CapacityLedger::admit_within`] refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The entry itself is invalid or already held.
    Invalid(CapacityError),
    Limit {
        scope: Over,
        /// [`CapacityError::Journal`] or [`CapacityError::Receipts`].
        budget: CapacityError,
        /// The scope was over its limit before this admission (held work
        /// alone exceeds it, as after a re-hold). The service turns this into
        /// an operator alert; [`CapacityLedger::breach`] gives the amounts.
        already_over: bool,
    },
}

/// How far held work plus stored rows exceed a limit.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Breach {
    pub journal: u64,
    pub receipts: u64,
}

struct Reservation {
    tenant: TenantId,
    kind: Kind,
}

pub struct CapacityLedger<H: Holder> {
    entries: HashMap<H, Reservation>,
    total: Units,
    by_tenant: HashMap<TenantId, Units>,
}

impl<H: Holder> Default for CapacityLedger<H> {
    fn default() -> Self {
        Self::new()
    }
}

impl<H: Holder> CapacityLedger<H> {
    pub fn new() -> Self {
        Self {
            entries: HashMap::new(),
            total: Units::default(),
            by_tenant: HashMap::new(),
        }
    }

    /// Admit a new native entry (offer or replacement source) with terminal
    /// reserve `reserve`. `immediate` is what the admission itself writes now
    /// (the accepted fact, the root receipt); it is checked with the
    /// reservation but not held by the ledger, because the caller's
    /// `consumed` counts it once written. Admission is all-or-nothing.
    ///
    /// Today's checks: a native offer passes `Kind::native(r)` and
    /// immediate (1, 1), which is `1 + 2r + 2` journal and 2 receipts as in
    /// `native_offers.rs`.
    #[allow(clippy::too_many_arguments)]
    pub fn admit(
        &mut self,
        holder: H,
        tenant: TenantId,
        reserve: u16,
        immediate: Units,
        scope: Scope<'_>,
        journal: Budget,
        receipts: Budget,
    ) -> Result<Units, CapacityError> {
        self.admit_kind(
            holder,
            tenant,
            Kind::native(reserve),
            immediate,
            scope,
            journal,
            receipts,
        )
    }

    /// Admit a new entry of any kind; see [`admit`](Self::admit).
    #[allow(clippy::too_many_arguments)]
    pub fn admit_kind(
        &mut self,
        holder: H,
        tenant: TenantId,
        kind: Kind,
        immediate: Units,
        scope: Scope<'_>,
        journal: Budget,
        receipts: Budget,
    ) -> Result<Units, CapacityError> {
        let limits = Limits { journal, receipts };
        self.try_admit(
            holder,
            tenant,
            kind,
            immediate,
            &[(scope, limits, Over::Store)],
        )
        .map_err(|refused| match refused {
            Refused::Invalid(e) | Refused::Limit { budget: e, .. } => e,
        })
    }

    /// The one admission path: validate, check every `(scope, limits)` in
    /// order, then hold. Both [`admit_kind`](Self::admit_kind) and
    /// [`admit_within`](Self::admit_within) go through it.
    fn try_admit(
        &mut self,
        holder: H,
        tenant: TenantId,
        kind: Kind,
        immediate: Units,
        checks: &[(Scope<'_>, Limits, Over)],
    ) -> Result<Units, Refused> {
        if !kind.valid() {
            return Err(Refused::Invalid(CapacityError::InvalidReserve));
        }
        if self.entries.contains_key(&holder) {
            return Err(Refused::Invalid(CapacityError::AlreadyReserved));
        }
        let new = kind.units();
        let need = new.add(immediate);
        for (scope, limits, over) in checks {
            let held = self.held(*scope);
            let room = |budget: CapacityError, b: Budget, held: u64, need: u64| {
                if b.fits(held, need) {
                    Ok(())
                } else {
                    Err(Refused::Limit {
                        scope: *over,
                        budget,
                        already_over: !b.fits(held, 0),
                    })
                }
            };
            room(
                CapacityError::Journal,
                limits.journal,
                held.journal,
                need.journal,
            )?;
            room(
                CapacityError::Receipts,
                limits.receipts,
                held.receipts,
                need.receipts,
            )?;
        }
        self.credit(&tenant, new);
        self.entries.insert(holder, Reservation { tenant, kind });
        Ok(new)
    }

    /// Re-hold the reservation of an entry the durable records show is still
    /// owed, at start-up and before any new admission: open tasks, open
    /// ledger-v1 operations, writes without a disposition, and operations the
    /// recovery decision left Unknown (`Kind::Native` with
    /// `Phase::InFlight { unknown: true, .. }`). No budget check: the work
    /// already exists, and if the totals now exceed a limit, new admissions
    /// are refused until releases bring them back under it. Released by the
    /// same calls as an admitted entry (reconciliation calls `release`).
    pub fn rehold(
        &mut self,
        holder: H,
        tenant: TenantId,
        kind: Kind,
    ) -> Result<Units, CapacityError> {
        if !kind.valid() {
            return Err(CapacityError::InvalidReserve);
        }
        if self.entries.contains_key(&holder) {
            return Err(CapacityError::AlreadyReserved);
        }
        let units = kind.units();
        self.credit(&tenant, units);
        self.entries.insert(holder, Reservation { tenant, kind });
        Ok(units)
    }

    /// Admit new work against the store-wide limits and, when given, the
    /// tenant's quota, and say which one refused. A tenant over its quota is
    /// refused alone; a store over its limit refuses every tenant until
    /// releases bring it back, and reports `already_over` so the service can
    /// raise an alert instead of refusing silently.
    pub fn admit_within(
        &mut self,
        holder: H,
        tenant: TenantId,
        kind: Kind,
        immediate: Units,
        store: Limits,
        quota: Option<Limits>,
    ) -> Result<Units, Refused> {
        let quota_scope = Scope::Tenant(&tenant);
        let mut checks = vec![(Scope::All, store, Over::Store)];
        if let Some(q) = quota {
            checks.push((quota_scope, q, Over::Tenant));
        }
        self.try_admit(holder, tenant.clone(), kind, immediate, &checks)
    }

    /// How far a scope is over its limits right now, if at all. For the
    /// service's operator alert after a re-hold or a limit change.
    pub fn breach(&self, scope: Scope<'_>, limits: Limits) -> Option<Breach> {
        let held = self.held(scope);
        let excess = |b: Budget, held: u64| {
            let used = u128::from(b.consumed) + u128::from(b.other) + u128::from(held);
            u64::try_from(used.saturating_sub(u128::from(b.limit))).unwrap_or(u64::MAX)
        };
        let breach = Breach {
            journal: excess(limits.journal, held.journal),
            receipts: excess(limits.receipts, held.receipts),
        };
        (breach != Breach::default()).then_some(breach)
    }

    /// Re-hold an owed entry of any kind in its outcome-unknown form, as the
    /// recovery plan lists them (Unknown or Interrupted operations): a native
    /// entry goes to `InFlight { unknown: true }`, a stream to
    /// [`StreamStage::Later`] (`unknown` falls in the SQL's `ELSE 1`); the
    /// cancel flag is kept. Other kinds are re-held as they are. No budget
    /// check, as [`rehold`](Self::rehold).
    pub fn rehold_unknown_kind(
        &mut self,
        holder: H,
        tenant: TenantId,
        kind: Kind,
    ) -> Result<Units, CapacityError> {
        let kind = match kind {
            Kind::Native { reserve, phase } => Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    unknown: true,
                    cancel_requested: matches!(
                        phase,
                        Phase::InFlight {
                            cancel_requested: true,
                            ..
                        }
                    ),
                },
            },
            Kind::Stream {
                cancel_requested, ..
            } => Kind::Stream {
                stage: StreamStage::Later,
                cancel_requested,
            },
            other => other,
        };
        self.rehold(holder, tenant, kind)
    }

    /// Start-up form of [`rehold`](Self::rehold) for the recovery plan's
    /// `rehold` entries: an operation left Unknown is inserted directly in
    /// the in-flight, outcome-unknown phase (`r`, plus 1 unless its first
    /// cancel decision is already written). It never passes through the
    /// in-flight `2r+1` amount and is never refused for budget.
    pub fn rehold_unknown(
        &mut self,
        holder: H,
        tenant: TenantId,
        reserve: u16,
        cancel_requested: bool,
    ) -> Result<Units, CapacityError> {
        self.rehold(
            holder,
            tenant,
            Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    unknown: true,
                    cancel_requested,
                },
            },
        )
    }

    /// Would `additional` units of other work fit beside what is reserved?
    /// For a writer that appends without holding an entry here.
    pub fn fits(
        &self,
        scope: Scope<'_>,
        journal: Budget,
        receipts: Budget,
        additional: Units,
    ) -> bool {
        let held = self.held(scope);
        journal.fits(held.journal, additional.journal)
            && receipts.fits(held.receipts, additional.receipts)
    }

    /// A native entry's physical outcome became unknown
    /// (`operations.state='unknown'`).
    pub fn uncertain(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |k| match k {
            Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    cancel_requested, ..
                },
            } => Some(Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    unknown: true,
                    cancel_requested,
                },
            }),
            _ => None,
        })
    }

    /// The first explicit cancel decision of a native or stream entry was
    /// recorded; its reserved units are now spent. Repeating it changes
    /// nothing.
    pub fn cancel_requested(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |k| match k {
            Kind::Native {
                reserve,
                phase: Phase::InFlight { unknown, .. },
            } => Some(Kind::Native {
                reserve,
                phase: Phase::InFlight {
                    unknown,
                    cancel_requested: true,
                },
            }),
            Kind::Stream { stage, .. } => Some(Kind::Stream {
                stage,
                cancel_requested: true,
            }),
            _ => None,
        })
    }

    /// A native original completed and the entry is live (an unretired
    /// lifetime).
    pub fn live(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |k| match k {
            Kind::Native {
                reserve,
                phase: Phase::InFlight { .. },
            } => Some(Kind::Native {
                reserve,
                phase: Phase::Live,
            }),
            _ => None,
        })
    }

    /// A stream operation moved forward. Stages never go back.
    pub fn advance(&mut self, holder: &H, to: StreamStage) -> Result<(), CapacityError> {
        self.transition(holder, |k| match k {
            Kind::Stream {
                stage,
                cancel_requested,
            } if to >= stage => Some(Kind::Stream {
                stage: to,
                cancel_requested,
            }),
            _ => None,
        })
    }

    /// The entry ended: a terminal operation without a lifetime, a retired
    /// lifetime, a finished task, a recorded disposition. Returns the units
    /// released.
    pub fn release(&mut self, holder: &H) -> Option<Units> {
        let r = self.entries.remove(holder)?;
        let u = r.kind.units();
        self.debit(&r.tenant, u);
        Some(u)
    }

    pub fn held(&self, scope: Scope<'_>) -> Units {
        match scope {
            Scope::All => self.total,
            Scope::Tenant(t) => self.by_tenant.get(t).copied().unwrap_or_default(),
        }
    }

    /// The phase of a native entry.
    pub fn phase(&self, holder: &H) -> Option<Phase> {
        match self.entries.get(holder)?.kind {
            Kind::Native { phase, .. } => Some(phase),
            _ => None,
        }
    }

    pub fn kind(&self, holder: &H) -> Option<Kind> {
        self.entries.get(holder).map(|r| r.kind)
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Tenants with a non-zero reservation (empty tenants are dropped).
    pub fn tenants(&self) -> usize {
        self.by_tenant.len()
    }

    fn transition(
        &mut self,
        holder: &H,
        next: impl FnOnce(Kind) -> Option<Kind>,
    ) -> Result<(), CapacityError> {
        let r = self.entries.get(holder).ok_or(CapacityError::Unknown)?;
        let to = next(r.kind).ok_or(CapacityError::WrongPhase)?;
        if to == r.kind {
            return Ok(());
        }
        let (before, after) = (r.kind.units(), to.units());
        let tenant = r.tenant.clone();
        // Every transition only lowers the held units, so the totals can
        // never overflow after admission.
        debug_assert!(after.journal <= before.journal && after.receipts <= before.receipts);
        self.debit(&tenant, before);
        self.credit(&tenant, after);
        if let Some(r) = self.entries.get_mut(holder) {
            r.kind = to;
        }
        Ok(())
    }

    fn credit(&mut self, tenant: &TenantId, u: Units) {
        self.total = self.total.add(u);
        let t = self.by_tenant.entry(tenant.clone()).or_default();
        *t = t.add(u);
    }

    fn debit(&mut self, tenant: &TenantId, u: Units) {
        self.total = self.total.sub(u);
        if let Some(t) = self.by_tenant.get_mut(tenant) {
            *t = t.sub(u);
            if *t == Units::default() {
                self.by_tenant.remove(tenant);
            }
        }
    }

    /// Recompute the totals from the entries. O(n); tests compare it with
    /// the running totals.
    #[cfg(test)]
    pub(crate) fn recount(&self, scope: Scope<'_>) -> Units {
        self.entries
            .values()
            .filter(|r| match scope {
                Scope::All => true,
                Scope::Tenant(t) => &r.tenant == t,
            })
            .fold(Units::default(), |acc, r| acc.add(r.kind.units()))
    }
}
