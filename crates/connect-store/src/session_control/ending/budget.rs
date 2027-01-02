//! The connection writer reserves its offer and replacement deliveries.
//! Session ends and appearances use the separate membership journal.
//! Never wait for SQL with the reservation ledger locked.
pub(crate) mod occupancy;
mod offers;
mod shared;
#[cfg(test)]
mod tests;
use super::*;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Mutex,
};

struct Replacement {
    accepted_revision: u64,
    deliveries: u64,
}

#[derive(Default)]
struct Totals {
    charged: u64,
    /// Immutable projections owned by the installed journal. Neither
    /// the legacy journal count nor a Store writer can account for them.
    addressed: u64,
    application_receipts: u64,
    ordinary: shared::Allowance,
    covered: u64,
    offers: HashMap<durable::OpKey, offers::Offer>,
    replacements: HashMap<durable::OpKey, Replacement>,
    sessions: Sessions,
}

/// The membership journal's share. Its saved rows are in `addressed`.
#[derive(Clone, Copy, Default)]
struct Sessions {
    /// Rows and receipts that live Sessions may still write unasked.
    promised: durable::SessionPromise,
    /// Receipts that Session commands keep.
    kept: u64,
}

impl Sessions {
    fn apply(self, charge: &durable::SessionCharge) -> Option<Self> {
        let moved = |now: u64, before: u64, after: u64| now.checked_add(after)?.checked_sub(before);
        Some(Self {
            promised: durable::SessionPromise {
                rows: moved(self.promised.rows, charge.before.rows, charge.after.rows)?,
                receipts: moved(
                    self.promised.receipts,
                    charge.before.receipts,
                    charge.after.receipts,
                )?,
            },
            kept: self.kept.checked_add(charge.receipts)?,
        })
    }
}

impl Totals {
    fn reserved(&self, op: durable::OpKey) -> bool {
        self.offers.contains_key(&op) || self.replacements.contains_key(&op)
    }
}

#[derive(Default)]
pub(crate) struct Book(
    Mutex<Totals>,
    std::sync::atomic::AtomicBool,
    Mutex<occupancy::Ledger>,
);

struct WriterToken(Arc<Book>);
impl Drop for WriterToken {
    fn drop(&mut self) {
        self.0 .1.store(false, std::sync::atomic::Ordering::Release);
    }
}

impl Book {
    fn totals(&self) -> std::sync::MutexGuard<'_, Totals> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn lock(&self) -> durable::Result<std::sync::MutexGuard<'_, Totals>> {
        self.0.lock().map_err(|_| durable::Error::Storage)
    }
}

/// Additional journal promises, immutable addressed events and application
/// receipts. The ordinary ledger already counts all Store-owned obligations.
pub(crate) fn pending(c: &Connection) -> (u64, u64) {
    crate::authority_facts::active_owner(c).map_or((0, 0), |o| {
        let book = o.facts().session_budget().totals();
        (
            book.charged
                .saturating_add(book.addressed)
                .saturating_add(book.sessions.promised.rows),
            book.application_receipts
                .saturating_add(book.sessions.kept)
                .saturating_add(book.sessions.promised.receipts),
        )
    })
}

/// Promises for unfinished work alone, without deliveries already committed.
#[cfg(test)]
pub(crate) fn promised(store: &Store) -> u64 {
    let owner = store.require_runtime_owner().unwrap();
    let charged = owner.facts().session_budget().totals().charged;
    charged
}

/// Every durable event and receipt: the retired tables, then the journal.
/// Promises for unfinished work are not included.
#[cfg(test)]
pub(crate) fn durable_usage(store: &Store) -> (u64, u64) {
    let c = store.connection().unwrap();
    let (events, receipts): (u64, u64) = c
        .query_row(
            "SELECT (SELECT COUNT(*) FROM journal)+(SELECT COUNT(*) FROM task_events),
                (SELECT COUNT(*) FROM operations)+(SELECT COUNT(*) FROM task_requests)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let owner = store.require_runtime_owner().unwrap();
    let book = owner.facts().session_budget().totals();
    (
        events + book.addressed,
        receipts + book.application_receipts,
    )
}

struct Limits {
    // A cloned journal configuration never keeps the installation alive.
    owner: Weak<InstallationOwnership>,
    memory: Option<Memory>,
    book: Arc<Book>,
    journal: u64,
    receipts: u64,
}

struct Memory {
    marker: PathBuf,
    uri: PathBuf,
}

impl Store {
    /// A committed membership batch that was not charged in its own
    /// transaction: every command but a new invitation, and each Session
    /// recovered after a restart. These only give promises back or use
    /// them, so they are never refused.
    pub fn adjust_session_capacity(&self, charge: &durable::SessionCharge) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let mut t = owner.facts().session_budget().totals();
        t.sessions = t.sessions.apply(charge).ok_or_else(Error::storage)?;
        t.ordinary = Default::default();
        Ok(())
    }

    /// The membership journal's part of the installation's counts: saved and
    /// promised rows, then kept and promised receipts.
    #[cfg(any(test, feature = "test-support"))]
    pub fn session_capacity_for_test(&self) -> (u64, u64, u64, u64) {
        let owner = self.require_runtime_owner().unwrap();
        let t = owner.facts().session_budget().totals();
        (
            t.addressed,
            t.sessions.promised.rows,
            t.sessions.kept,
            t.sessions.promised.receipts,
        )
    }

    /// Bound once when opening a runtime installation.
    pub fn session_capacity(
        &self,
        journal: durable::TransitionJournal,
    ) -> Result<durable::TransitionJournal> {
        let limits = Limits::new(self)?;
        // Seed the installation once. Each other Store handle and the
        // ordered journal writer subsequently share these same counters.
        if limits.book.occupancy()?.is_none() {
            let mut c = self.connection()?;
            let tx = c
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                .map_err(|_| Error::storage())?;
            limits.book.activate(&tx)?;
            tx.commit().map_err(|_| Error::storage())?;
        }
        // The journal trigger checks the installed participant directory. Its
        // callbacks and the append's membership lookup must see the same owner
        // as these permits, including on the private in-memory writer.
        let owner = limits.owner.clone();
        Ok(journal
            .with_writer_setup(move |c| crate::membership::journal::register(c, &owner).is_ok())
            .with_capacity(Arc::new(limits)))
    }
}

impl Limits {
    fn new(store: &Store) -> Result<Self> {
        let owner = store.require_runtime_owner()?;
        Ok(Self {
            owner: Arc::downgrade(&owner),
            memory: store.is_ephemeral().then(|| Memory {
                marker: store.path().to_owned(),
                uri: store.transition_database().to_owned(),
            }),
            book: owner.facts().session_budget().clone(),
            journal: store.limits.journal_events,
            receipts: store.limits.operation_receipts,
        })
    }

    fn owner(&self) -> durable::Result<Arc<InstallationOwnership>> {
        self.owner
            .upgrade()
            .filter(|owner| owner.current())
            .ok_or(durable::Error::Forbidden("retired journal owner"))
    }

    fn check_receipts(&self, receipts: i64) -> durable::Result<()> {
        if u64::try_from(receipts).map_err(|_| durable::Error::Storage)? > self.receipts {
            return Err(durable::Error::Busy);
        }
        Ok(())
    }
}

impl durable::TransitionCapacity for Limits {
    fn installation_lease(
        &self,
        opening: Option<(&Path, bool)>,
    ) -> durable::Result<Option<Arc<dyn Send + Sync>>> {
        let owner = self.owner()?;
        if let Some((database, ephemeral)) = opening {
            let path = match (&self.memory, ephemeral) {
                (None, false) => database,
                (Some(memory), true) if database == memory.uri.as_path() => memory.marker.as_path(),
                _ => return Err(durable::Error::Forbidden("foreign journal database")),
            };
            // Check the physical owner once at startup. The memory VFS
            // additionally requires the exact name of this activation.
            owner
                .check(path)
                .map_err(|_| durable::Error::Forbidden("foreign journal database"))?;
        }
        Ok(Some(owner))
    }

    fn claim_writer(&self) -> durable::Result<Option<Box<dyn Send>>> {
        let _owner = self.owner()?;
        if self.book.1.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Err(durable::Error::Busy);
        }
        Ok(Some(Box::new(WriterToken(self.book.clone()))))
    }

    fn restore_deliveries(
        &self,
        rows: u64,
        application_receipts: u64,
        holds: &mut dyn Iterator<Item = &durable::OperationRecord>,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        // The reader has validated each original, address and attempt.
        // Derive only its remaining obligation. Replaying an opening is
        // never a new admission or an additional acceptance event.
        let mut next = Totals {
            addressed: rows,
            application_receipts,
            ..Default::default()
        };
        for row in holds {
            let accepted_revision = row.accepted_revision;
            let reserve = u64::from(row.terminal_reserve.unwrap_or(1));
            if reserve == 0 || next.reserved(row.op) {
                return Err(durable::Error::Storage);
            }
            if row.command == durable::Command::ConnectionReplace {
                let deliveries = (reserve - 1).max(1);
                next.charged = next
                    .charged
                    .checked_add(deliveries)
                    .ok_or(durable::Error::Storage)?;
                next.replacements.insert(
                    row.op,
                    Replacement {
                        accepted_revision,
                        deliveries,
                    },
                );
            } else {
                next.charged = next
                    .charged
                    .checked_add(2 * reserve - 1)
                    .ok_or(durable::Error::Storage)?;
                next.offers.insert(
                    row.op,
                    offers::Offer::Pending {
                        accepted_revision,
                        reserve,
                    },
                );
                if !row.state.is_open() {
                    next.finish_offer(row)
                }
            }
        }
        *self.book.lock()? = next;
        Ok(())
    }
    fn record_ordinary(&self, rows: u64) -> durable::Result<()> {
        let _owner = self.owner()?;
        self.book
            .adjust(occupancy::Delta::ordinary(rows))
            .map_err(|_| durable::Error::Storage)
    }

    fn uncertain_ordinary(&self) {
        self.book.invalidate_occupancy();
    }

    fn rollback_ordinary(&self, rows: u64) {
        if self.book.adjust(-occupancy::Delta::ordinary(rows)).is_err() {
            self.book.invalidate_occupancy();
        }
    }

    fn charge_session(
        &self,
        c: &Connection,
        charge: &durable::SessionCharge,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        // The resident counts, already current inside this writer's
        // transaction. Only a new invitation is compared with the limits.
        let (events, receipts) = if charge.admission {
            self.book.activate(c).map_err(|_| durable::Error::Storage)?
        } else {
            (0, 0)
        };
        let mut t = self.book.lock()?;
        let next = t.sessions.apply(charge).ok_or(durable::Error::Busy)?;
        if charge.admission {
            let sum = |parts: &[u64]| parts.iter().try_fold(0u64, |n, part| n.checked_add(*part));
            let mandatory = t.charged.checked_sub(t.covered);
            let rows = mandatory.and_then(|held| {
                sum(&[events, t.addressed, held, next.promised.rows, charge.rows])
            });
            let kept = sum(&[
                receipts,
                t.application_receipts,
                next.kept,
                next.promised.receipts,
            ]);
            if rows.is_none_or(|n| n > self.journal) || kept.is_none_or(|n| n > self.receipts) {
                return Err(durable::Error::Busy);
            }
        }
        t.sessions = next;
        // Permits handed out earlier did not know this batch.
        t.ordinary = Default::default();
        Ok(())
    }

    fn rollback_session(&self, charge: &durable::SessionCharge) {
        let mut t = self.book.totals();
        let s = &mut t.sessions;
        // Exactly what this job's charge applied, taken back. This runs in
        // the ordered writer with the ledger held, so a pair that does not
        // fit must not panic: keep the larger count, which refuses sooner
        // and never overbooks, and let the next restart recount the journal.
        let back = |now: u64, before: u64, after: u64| {
            now.checked_add(before).and_then(|n| n.checked_sub(after))
        };
        let rows = back(s.promised.rows, charge.before.rows, charge.after.rows);
        let receipts = back(
            s.promised.receipts,
            charge.before.receipts,
            charge.after.receipts,
        );
        let kept = s.kept.checked_sub(charge.receipts);
        if rows.is_none() || receipts.is_none() || kept.is_none() {
            tracing::error!(
                ?charge,
                promised_rows = s.promised.rows,
                promised_receipts = s.promised.receipts,
                kept = s.kept,
                "A Session's capacity charge could not be taken back exactly; the ledger keeps the larger count until the next restart recounts the journal"
            );
        }
        s.promised.rows = rows.unwrap_or(s.promised.rows);
        s.promised.receipts = receipts.unwrap_or(s.promised.receipts);
        s.kept = kept.unwrap_or(s.kept);
        t.ordinary = Default::default();
    }

    fn record_deliveries(&self, rows: u64) -> durable::Result<()> {
        let mut totals = self.book.lock()?;
        totals.addressed = totals
            .addressed
            .checked_add(rows)
            .ok_or(durable::Error::Storage)?;
        Ok(())
    }
    fn record_session_deliveries(&self, rows: u64) -> durable::Result<()> {
        let mut totals = self.book.lock()?;
        totals.addressed = totals
            .addressed
            .checked_add(rows)
            .ok_or(durable::Error::Storage)?;
        // Permits handed out before these rows arrived are void.
        totals.ordinary = Default::default();
        Ok(())
    }
    fn rollback_deliveries(&self, rows: u64) {
        let mut totals = self.book.totals();
        totals.addressed = totals
            .addressed
            .checked_sub(rows)
            .expect("owned delivery debit");
    }

    fn reserve_connection_end(
        &self,
        op: durable::OpKey,
        accepted_revision: u64,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        let mut t = self.book.lock()?;
        if t.reserved(op) {
            return Err(durable::Error::Conflict("duplicate connection reservation"));
        }
        // One owner finish, no new physical lifetime. Its acceptance row
        // is counted by the same device fold as an ordinary control. Any
        // unused ordinary permits must be recalculated after this charge.
        t.charged = t.charged.checked_add(1).ok_or(durable::Error::Storage)?;
        t.ordinary = Default::default();
        t.offers.insert(
            op,
            offers::Offer::Pending {
                accepted_revision,
                reserve: 1,
            },
        );
        Ok(())
    }

    fn reserve_offer(
        &self,
        c: &Connection,
        op: durable::OpKey,
        accepted_revision: u64,
        reserve: u16,
        receipts: i64,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        self.check_receipts(receipts)?;
        let reserve = u64::from(reserve);
        if reserve == 0 {
            return Err(durable::Error::Conflict("invalid offer reservation"));
        }
        // Promise r finish deliveries and r-1 lifetime deliveries. The
        // immediate acceptance must fit now, but append spends it once.
        let mut t = self.book.hold(c, op, 2 * reserve - 1, 1, self.journal)?;
        t.offers.insert(
            op,
            offers::Offer::Pending {
                accepted_revision,
                reserve,
            },
        );
        Ok(())
    }

    fn reserve_replace(
        &self,
        c: &Connection,
        op: durable::OpKey,
        accepted_revision: u64,
        reserve: u16,
        receipts: i64,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        if !(1..=257).contains(&reserve) {
            return Err(durable::Error::Invalid("invalid replacement reserve"));
        }
        // The runtime reserves one plus the recipient count. A replacement
        // writes no acceptance event and needs at least the issuer's terminal
        // delivery, including when closed out by recovery.
        let deliveries = (u64::from(reserve) - 1).max(1);
        self.check_receipts(receipts)?;
        let mut t = self.book.hold(c, op, deliveries, 0, self.journal)?;
        t.replacements.insert(
            op,
            Replacement {
                accepted_revision,
                deliveries,
            },
        );
        Ok(())
    }

    fn retiring(&self, row: &durable::OperationRecord, events: usize) -> durable::Result<()> {
        let _owner = self.owner()?;
        self.book.lock()?.retire(row, events)
    }

    fn append(
        &self,
        c: &Connection,
        rows: usize,
        finishing: &[durable::OperationRecord],
        retiring: Option<durable::OpKey>,
    ) -> durable::Result<u64> {
        let _owner = self.owner()?;
        let rows = rows as u64;
        let covered = if retiring.is_some() {
            rows
        } else if finishing.is_empty() {
            0
        } else {
            let t = self.book.lock()?;
            finishing
                .iter()
                .map(|row| t.allowance(row))
                .sum::<u64>()
                .min(rows)
        };
        // Held terminal events spend their promise even at a full journal.
        // A newly admitted row must still fit alongside every promise.
        if rows > covered {
            self.book.spend_ordinary(c, rows - covered, self.journal)?;
        }
        self.book.lock()?.delivery(covered)?;
        Ok(covered)
    }

    fn release(&self, op: durable::OpKey) {
        self.book.totals().release(op);
    }
    fn committed(
        &self,
        finished: &[durable::OperationRecord],
        covered: u64,
        retiring: Option<durable::OpKey>,
    ) {
        let mut t = self.book.totals();
        t.covered -= covered;
        if let Some(op) = retiring {
            t.release(op);
        }
        for row in finished {
            match row.command {
                durable::Command::ConnectionReplace if t.replacement(row).is_some() => {
                    t.release(row.op)
                }
                _ if t.offers.contains_key(&row.op) => t.finish_offer(row),
                _ => {}
            }
        }
    }

    fn rolled_back(&self, covered: u64, retiring: Option<durable::OpKey>) {
        let mut t = self.book.totals();
        t.covered -= covered;
        t.ordinary = Default::default();
        if let Some(op) = retiring {
            t.cancel_retirement(op);
        }
    }
}

/// Unowned commits elsewhere in this process discard every count. Run the
/// body alone, so a lost debit cannot be hidden by a rebuild.
#[cfg(test)]
pub(crate) fn isolated_capacity(module: &str, name: &str) -> bool {
    const ISOLATED: &str = "CONNECT_TEST_ISOLATED_CAPACITY";
    if std::env::var_os(ISOLATED).is_some() {
        return true;
    }
    let module = module.split_once("::").unwrap().1;
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &format!("{module}::{name}"), "--test-threads=1"])
        .env(ISOLATED, "1")
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    false
}
