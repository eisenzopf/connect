//! While the client journal is shared, Store and durable jobs must honor
//! the same terminal reservations. Only the ordered durable worker changes
//! the ledger, inside the accepting transaction or after terminal commit.
//! Readers never wait on SQL with the ledger locked.
mod offers;
mod shared;
use super::*;
use std::{collections::HashMap, sync::Mutex};

#[derive(Clone, Copy, Default)]
struct Units {
    events: u64,
    departures: u64,
}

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

    fn less(self, other: Self) -> Self {
        Self {
            events: self.events - other.events,
            departures: self.departures - other.departures,
        }
    }
}

struct End {
    accepted_revision: u64,
    units: Units,
}

struct Replacement {
    accepted_revision: u64,
    deliveries: u64,
}

#[derive(Default)]
struct Totals {
    charged: Units,
    ordinary: shared::Allowance,
    covered: u64,
    offers: HashMap<durable::OpKey, offers::Offer>,
    replacements: HashMap<durable::OpKey, Replacement>,
    held: HashMap<durable::OpKey, End>,
    spending: Option<(usize, durable::OpKey)>,
}

impl Totals {
    fn reserved(&self, op: durable::OpKey) -> bool {
        self.held.contains_key(&op)
            || self.offers.contains_key(&op)
            || self.replacements.contains_key(&op)
    }
}

#[derive(Default)]
pub(crate) struct Book(Mutex<Totals>);

impl Book {
    fn totals(&self) -> std::sync::MutexGuard<'_, Totals> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
    fn lock(&self) -> durable::Result<std::sync::MutexGuard<'_, Totals>> {
        self.0.lock().map_err(|_| durable::Error::Storage)
    }

    fn pending(&self, c: &Connection) -> Units {
        let totals = self.totals();
        if let Some((tag, op)) = totals.spending {
            if tag == c as *const _ as usize {
                return totals.charged.less(totals.held[&op].units);
            }
        }
        totals.charged
    }

    pub(super) fn spend(
        &self,
        c: &Connection,
        handle: &durable::Accepted,
    ) -> durable::Result<Spending<'_>> {
        let mut t = self.0.lock().map_err(|_| durable::Error::Storage)?;
        let op = handle.op();
        // The Session projection runs only after the one device signal
        // moved the original from Accepted to Committing.
        if t.spending.is_some()
            || !t
                .held
                .get(&op)
                .is_some_and(|end| end.accepted_revision.checked_add(1) == Some(handle.revision()))
        {
            return Err(durable::Error::Conflict("unreserved Session end"));
        }
        t.spending = Some((c as *const _ as usize, op));
        Ok(Spending(self))
    }
}

pub(super) struct Spending<'a>(&'a Book);
impl Drop for Spending<'_> {
    fn drop(&mut self) {
        self.0.totals().spending = None;
    }
}

pub(crate) fn pending(c: &Connection) -> (u64, u64) {
    let units = crate::authority_facts::active_owner(c)
        .map_or(Units::default(), |o| o.facts().session_budget().pending(c));
    (units.events, units.departures)
}

struct Limits {
    book: Arc<Book>,
    journal: u64,
    receipts: u64,
}

impl Store {
    /// Bound once when opening the installation. Administrative readers
    /// cannot issue a live Session end.
    pub fn session_capacity(
        &self,
        journal: durable::TransitionJournal,
    ) -> Result<durable::TransitionJournal> {
        let Some(owner) = self.runtime_ownership.permit(&self.path)? else {
            return Ok(journal);
        };
        Ok(journal.with_capacity(Arc::new(Limits {
            book: owner.facts().session_budget().clone(),
            journal: self.limits.journal_events,
            receipts: self.limits.operation_receipts,
        })))
    }
}

impl Limits {
    fn admission(&self, c: &Connection, receipts: i64) -> durable::Result<shared::Usage> {
        if u64::try_from(receipts).map_err(|_| durable::Error::Storage)? > self.receipts {
            return Err(durable::Error::Busy);
        }
        self.book.usage(c)
    }
}

impl durable::TransitionCapacity for Limits {
    fn reserve_end(
        &self,
        c: &Connection,
        op: durable::OpKey,
        accepted_revision: u64,
        scope: &durable::OperationSource,
        receipts: i64,
    ) -> durable::Result<()> {
        let usage = self.admission(c, receipts)?;
        let units = fanout(c, &scope.conversation_id, &scope.session_id)?;
        let mut t = self.book.lock()?;
        if t.reserved(op) || t.spending.is_some() {
            return Err(durable::Error::Conflict(
                "duplicate Session end reservation",
            ));
        }
        units.check_departures(usage.facts, t.charged.departures, self.receipts)?;
        t.reserve(usage, units.events, 1, self.journal)?;
        t.charged.events += units.events;
        t.charged.departures += units.departures;
        t.held.insert(
            op,
            End {
                accepted_revision,
                units,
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
        let usage = self.admission(c, receipts)?;
        let reserve = u64::from(reserve);
        let mut t = self.book.lock()?;
        if reserve == 0 || t.reserved(op) {
            return Err(durable::Error::Conflict("invalid offer reservation"));
        }
        // One accept now, r finish deliveries, r-1 lifetime deliveries.
        t.reserve(usage, 2 * reserve - 1, 1, self.journal)?;
        t.charged.events += 2 * reserve - 1;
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
        if !(1..=257).contains(&reserve) {
            return Err(durable::Error::Invalid("invalid replacement reserve"));
        }
        // The runtime reserves one plus the recipient count. A replacement
        // writes no acceptance event and needs at least the issuer's terminal
        // delivery, including when closed out by recovery.
        let deliveries = (u64::from(reserve) - 1).max(1);
        let usage = self.admission(c, receipts)?;
        let mut t = self.book.lock()?;
        if t.reserved(op) {
            return Err(durable::Error::Conflict(
                "duplicate replacement reservation",
            ));
        }
        t.reserve(usage, deliveries, 0, self.journal)?;
        t.charged.events += deliveries;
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
        self.book.lock()?.retire(row, events)
    }

    fn append(
        &self,
        c: &Connection,
        rows: usize,
        finishing: &[durable::OperationRecord],
        retiring: Option<durable::OpKey>,
    ) -> durable::Result<u64> {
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
                durable::Command::SessionEnd if t.owns_end(row) => t.release(row.op),
                durable::Command::ConnectionReplace if t.replacement(row).is_some() => {
                    t.release(row.op)
                }
                durable::Command::ConnectionOffer => t.finish_offer(row),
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

/// Session control goes to the full live content audience, including valid
/// history shares. A departure can only shrink its frozen join audience.
/// The participant facts use a separate receipt ceiling.
fn fanout(c: &Connection, conversation: &str, session: &str) -> durable::Result<Units> {
    let people = crate::audience::source_members(c, conversation, ContentKind::Session, session)
        .map_err(|_| durable::Error::Storage)?;
    if people.is_empty() {
        return Err(durable::Error::Forbidden("missing end audience"));
    }
    let (departures, events): (u64, u64) = c
        .prepare_cached(
            "SELECT COUNT(*),COALESCE(SUM(json_array_length(f.audience_json)),0)
         FROM session_connected_presence p JOIN session_participant_facts f ON f.fact_id=p.fact_id
         WHERE p.session_id=?1 AND p.state='joined' AND f.conversation_id=?2
           AND f.session_id=p.session_id",
        )
        .and_then(|mut s| {
            s.query_row(params![session, conversation], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
        })
        .map_err(|_| durable::Error::Storage)?;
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
