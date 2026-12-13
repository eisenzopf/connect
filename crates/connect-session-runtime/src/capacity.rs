//! Live capacity reservations for native entries, replacing the
//! `terminal_reserve` column and the SQL sums over it in
//! `connect-store/src/tasks/budget.rs`.
//!
//! Today every journal or receipt admission re-runs a `SUM` over all live
//! `native_admission_sources` and unretired `native_connection_lifetimes` to
//! learn how much of the store's journal and receipt budget is promised to
//! terminal work that must always be able to finish (cleanup facts, audience
//! fan-out, the first cancel decision). Here each entry holds a typed
//! reservation and the ledger keeps the running totals, so a check is O(1)
//! and an entry's transition is O(1). Nothing scans resident entries.
//!
//! Units per entry, with `r` = [`crate::binding::Resources::reserve`]
//! (resources plus one), exactly as `budget.rs` counts them:
//!
//! | Phase                               | journal units                       | receipt units |
//! |-------------------------------------|-------------------------------------|---------------|
//! | in flight                           | `2r+1`, plus 1 unless cancel requested | 1 unless cancel requested |
//! | in flight, outcome unknown          | `r`, plus 1 unless cancel requested    | 1 unless cancel requested |
//! | live (completed, lifetime unretired) | `r`                                 | 0             |
//! | released                            | 0 (entry removed)                   | 0             |
//!
//! Totals are kept for the whole ledger and per tenant. `budget.rs` sums
//! store-wide; a per-tenant quota can use [`Scope::Tenant`] without another
//! scan. The other terms of `budget.rs` (tasks, ledger-version-1 operations,
//! stream operations, data and DTMF writes) are not entries of this runtime
//! yet: the caller passes them in [`Budget::other`].
//!
//! Pure memory: no I/O, clock or storage.
#[cfg(test)]
mod tests;

use crate::binding::Holder;
use crate::ids::TenantId;
use std::collections::HashMap;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    InFlight {
        unknown: bool,
        cancel_requested: bool,
    },
    Live,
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

/// Units an entry with terminal reserve `reserve` holds in `phase`.
pub fn units(reserve: u16, phase: Phase) -> Units {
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

/// One of the store's budgets as the caller knows it at the admission.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Budget {
    pub limit: u64,
    /// Rows already stored (journal events, operation receipts).
    pub consumed: u64,
    /// Reservations held outside this ledger (see the module notes).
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
    /// The transition does not apply to the entry's phase.
    WrongPhase,
    /// A reserve outside 1..=257.
    InvalidReserve,
}

struct Reservation {
    tenant: TenantId,
    reserve: u16,
    phase: Phase,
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

    /// Admit a new in-flight entry. `immediate` is what the admission itself
    /// writes now (the accepted fact, the root receipt); it is checked with
    /// the reservation but not held by the ledger, because the caller's
    /// `consumed` counts it once written. Admission is all-or-nothing.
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
        if !(1..=257).contains(&reserve) {
            return Err(CapacityError::InvalidReserve);
        }
        if self.entries.contains_key(&holder) {
            return Err(CapacityError::AlreadyReserved);
        }
        let phase = Phase::InFlight {
            unknown: false,
            cancel_requested: false,
        };
        let new = units(reserve, phase);
        let held = self.held(scope);
        if !journal.fits(held.journal, new.journal + immediate.journal) {
            return Err(CapacityError::Journal);
        }
        if !receipts.fits(held.receipts, new.receipts + immediate.receipts) {
            return Err(CapacityError::Receipts);
        }
        self.credit(&tenant, new);
        self.entries.insert(
            holder,
            Reservation {
                tenant,
                reserve,
                phase,
            },
        );
        Ok(new)
    }

    /// Would `additional` units of other work fit beside what is reserved?
    /// For every other writer that today calls `budget::journal` or
    /// `budget::receipts`.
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

    /// The physical outcome became unknown (`operations.state='unknown'`).
    pub fn uncertain(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |p| match p {
            Phase::InFlight {
                cancel_requested, ..
            } => Some(Phase::InFlight {
                unknown: true,
                cancel_requested,
            }),
            Phase::Live => None,
        })
    }

    /// The first explicit cancel decision was recorded; its reserved receipt
    /// and journal unit are now spent. Repeating it changes nothing.
    pub fn cancel_requested(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |p| match p {
            Phase::InFlight { unknown, .. } => Some(Phase::InFlight {
                unknown,
                cancel_requested: true,
            }),
            Phase::Live => None,
        })
    }

    /// The original completed and the entry is live (an unretired lifetime).
    pub fn live(&mut self, holder: &H) -> Result<(), CapacityError> {
        self.transition(holder, |p| match p {
            Phase::InFlight { .. } => Some(Phase::Live),
            Phase::Live => None,
        })
    }

    /// The entry ended: a terminal original without a lifetime, or a retired
    /// lifetime. Returns the units released.
    pub fn release(&mut self, holder: &H) -> Option<Units> {
        let r = self.entries.remove(holder)?;
        let u = units(r.reserve, r.phase);
        self.debit(&r.tenant, u);
        Some(u)
    }

    pub fn held(&self, scope: Scope<'_>) -> Units {
        match scope {
            Scope::All => self.total,
            Scope::Tenant(t) => self.by_tenant.get(t).copied().unwrap_or_default(),
        }
    }

    pub fn phase(&self, holder: &H) -> Option<Phase> {
        self.entries.get(holder).map(|r| r.phase)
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
        next: impl FnOnce(Phase) -> Option<Phase>,
    ) -> Result<(), CapacityError> {
        let r = self.entries.get(holder).ok_or(CapacityError::Unknown)?;
        let to = next(r.phase).ok_or(CapacityError::WrongPhase)?;
        if to == r.phase {
            return Ok(());
        }
        let (before, after) = (units(r.reserve, r.phase), units(r.reserve, to));
        let tenant = r.tenant.clone();
        // Every transition only lowers the held units, so the totals can
        // never overflow after admission.
        self.debit(&tenant, before);
        self.credit(&tenant, after);
        if let Some(r) = self.entries.get_mut(holder) {
            r.phase = to;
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

    /// Recompute the totals from the entries, as the SQL `SUM` did. O(n);
    /// tests compare it with the running totals.
    #[cfg(test)]
    pub(crate) fn recount(&self, scope: Scope<'_>) -> Units {
        self.entries
            .values()
            .filter(|r| match scope {
                Scope::All => true,
                Scope::Tenant(t) => &r.tenant == t,
            })
            .fold(Units::default(), |acc, r| {
                acc.add(units(r.reserve, r.phase))
            })
    }
}
