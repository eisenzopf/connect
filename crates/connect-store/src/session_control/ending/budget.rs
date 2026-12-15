//! The connection writer reserves its offer and replacement deliveries.
//! Session ends and appearances use the separate membership journal.
//! Never wait for SQL with the reservation ledger locked.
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

#[cfg(test)]
#[derive(Clone, Copy, Default)]
struct Units {
    events: u64,
    departures: u64,
}

#[cfg(test)]
impl Units {
    fn check_departures(self, used: u64, promised: u64, limit: u64) -> durable::Result<()> {
        if self.departures != 0
            && !used
                .checked_add(promised)
                .and_then(|n| n.checked_add(self.departures))
                .is_some_and(|n| n <= limit)
        {
            return Err(durable::Error::Busy);
        }
        Ok(())
    }
}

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
    ordinary: shared::Allowance,
    covered: u64,
    offers: HashMap<durable::OpKey, offers::Offer>,
    replacements: HashMap<durable::OpKey, Replacement>,
}

impl Totals {
    fn reserved(&self, op: durable::OpKey) -> bool {
        self.offers.contains_key(&op) || self.replacements.contains_key(&op)
    }
}

#[derive(Default)]
pub(crate) struct Book(Mutex<Totals>, std::sync::atomic::AtomicBool);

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

/// Only connection deliveries are charged here. The second count is the
/// number of participant receipts reserved in this writer, which owns none.
pub(crate) fn pending(c: &Connection) -> (u64, u64) {
    let held = crate::authority_facts::active_owner(c).map_or(0, |o| {
        let book = o.facts().session_budget().totals();
        book.charged.saturating_add(book.addressed)
    });
    (held, 0)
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
    /// Bound once when opening a runtime installation.
    pub fn session_capacity(
        &self,
        journal: durable::TransitionJournal,
    ) -> Result<durable::TransitionJournal> {
        Ok(journal.with_capacity(Arc::new(Limits::new(self)?)))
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
        holds: &mut dyn Iterator<Item = &durable::OperationRecord>,
    ) -> durable::Result<()> {
        let _owner = self.owner()?;
        // The reader has validated each original, address and attempt.
        // Derive only its remaining obligation. Replaying an opening is
        // never a new admission or an additional acceptance event.
        let mut next = Totals {
            addressed: rows,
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
    fn record_deliveries(&self, rows: u64) -> durable::Result<()> {
        let mut totals = self.book.lock()?;
        totals.addressed = totals
            .addressed
            .checked_add(rows)
            .ok_or(durable::Error::Storage)?;
        Ok(())
    }
    fn rollback_deliveries(&self, rows: u64) {
        let mut totals = self.book.totals();
        totals.addressed = totals
            .addressed
            .checked_sub(rows)
            .expect("owned delivery debit");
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

#[cfg(test)]
/// Session control goes to the full live content audience, including valid
/// history shares. A departure can only shrink its frozen join audience.
/// The participant facts use a separate receipt ceiling.
fn fanout(c: &Connection, conversation: &str, session: &str) -> durable::Result<Units> {
    let people = crate::audience::source_members(c, conversation, ContentKind::Session, session)
        .map_err(|_| durable::Error::Storage)?;
    if people.is_empty() {
        return Err(durable::Error::Forbidden("missing end audience"));
    }
    let departures = crate::runtime_membership::adapters::roster(c, session)
        .map_err(|_| durable::Error::Storage)?
        .len() as u64;
    let events = departures
        .checked_mul(people.len() as u64)
        .ok_or(durable::Error::Busy)?;
    let events = events
        .checked_add(people.len() as u64)
        .and_then(|n| n.checked_add(1))
        .ok_or(durable::Error::Busy)?;
    Ok(Units { events, departures })
}

#[cfg(test)]
pub(crate) fn delivery_cost(
    c: &Connection,
    conversation: &str,
    session: &str,
    limit: u64,
) -> durable::Result<(u64, u64)> {
    let units = fanout(c, conversation, session)?;
    let facts: u64 = c
        .query_row("SELECT COUNT(*) FROM session_participant_facts", [], |r| {
            r.get(0)
        })
        .map_err(|_| durable::Error::Storage)?;
    units.check_departures(facts, 0, limit)?;
    Ok((units.events, units.departures))
}
