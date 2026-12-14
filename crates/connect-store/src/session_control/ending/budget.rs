//! While the client journal is shared, Store and durable jobs must honor
//! the same terminal reservations. Only the ordered durable worker changes
//! the ledger, inside the accepting transaction or after terminal commit.
//! Readers never wait on SQL with the ledger locked.
use super::*;
use std::{collections::HashMap, sync::Mutex};

#[derive(Clone, Copy, Default)]
struct Units {
    events: u64,
    departures: u64,
}

impl Units {
    fn less(self, other: Self) -> Self {
        Self {
            events: self.events - other.events,
            departures: self.departures - other.departures,
        }
    }
}

#[derive(Default)]
struct Totals {
    charged: Units,
    held: HashMap<durable::OpKey, Units>,
    spending: Option<(usize, durable::OpKey)>,
}

#[derive(Default)]
pub(crate) struct Book(Mutex<Totals>);

impl Book {
    fn pending(&self, c: &Connection) -> Units {
        let totals = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((tag, op)) = totals.spending {
            if tag == c as *const _ as usize {
                return totals.charged.less(totals.held[&op]);
            }
        }
        totals.charged
    }

    pub(super) fn spend(
        &self,
        c: &Connection,
        op: durable::OpKey,
    ) -> durable::Result<Spending<'_>> {
        let mut t = self.0.lock().map_err(|_| durable::Error::Storage)?;
        if t.spending.is_some() || !t.held.contains_key(&op) {
            return Err(durable::Error::Conflict("unreserved Session end"));
        }
        t.spending = Some((c as *const _ as usize, op));
        Ok(Spending(self))
    }
}

pub(super) struct Spending<'a>(&'a Book);
impl Drop for Spending<'_> {
    fn drop(&mut self) {
        self.0 .0.lock().unwrap_or_else(|e| e.into_inner()).spending = None;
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
    fn check_journal(&self, c: &Connection, needed: u64) -> durable::Result<()> {
        let fits = crate::authority_facts::journal_fits(c, |used| {
            crate::tasks::budget::journal_total(c, self.journal, used, needed)
        })
        .map_err(|_| durable::Error::Storage)?;
        if !fits {
            return Err(durable::Error::Busy);
        }
        Ok(())
    }
}

impl durable::TransitionCapacity for Limits {
    fn reserve_end(
        &self,
        c: &Connection,
        op: durable::OpKey,
        scope: &durable::OperationSource,
        receipts: i64,
    ) -> durable::Result<()> {
        if u64::try_from(receipts).map_err(|_| durable::Error::Storage)? > self.receipts {
            return Err(durable::Error::Busy);
        }
        let other = self.book.pending(c);
        let units = fanout(
            c,
            &scope.conversation_id,
            &scope.session_id,
            other.departures,
            self.receipts,
        )?;
        let total = Units {
            events: other
                .events
                .checked_add(units.events)
                .ok_or(durable::Error::Busy)?,
            departures: other
                .departures
                .checked_add(units.departures)
                .ok_or(durable::Error::Busy)?,
        };
        // One accepted fact now. Its matching update is in units.events.
        self.check_journal(c, total.events.checked_add(1).ok_or(durable::Error::Busy)?)?;
        let mut t = self.book.0.lock().map_err(|_| durable::Error::Storage)?;
        if t.held.contains_key(&op) || t.spending.is_some() {
            return Err(durable::Error::Conflict(
                "duplicate Session end reservation",
            ));
        }
        t.held.insert(op, units);
        t.charged = total;
        Ok(())
    }

    fn append(
        &self,
        c: &Connection,
        rows: usize,
        finishing: &[durable::OperationRecord],
    ) -> durable::Result<()> {
        let remaining = {
            let t = self.book.0.lock().map_err(|_| durable::Error::Storage)?;
            if t.held.is_empty() {
                return Ok(());
            }
            let mut remaining = t.charged.events;
            for row in finishing {
                if let Some(held) = t.held.get(&row.op) {
                    remaining = remaining
                        .checked_sub(held.events)
                        .ok_or(durable::Error::Storage)?;
                }
            }
            remaining
        };
        self.check_journal(
            c,
            remaining
                .checked_add(rows as u64)
                .ok_or(durable::Error::Busy)?,
        )
    }

    fn release(&self, op: durable::OpKey) {
        let mut t = self.book.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(units) = t.held.remove(&op) {
            t.charged = t.charged.less(units);
        }
    }
}

/// Session control goes to the full live content audience, including valid
/// history shares. A departure can only shrink its frozen join audience.
/// The participant facts use a separate receipt ceiling.
fn fanout(
    c: &Connection,
    conversation: &str,
    session: &str,
    promised: u64,
    limit: u64,
) -> durable::Result<Units> {
    let people = crate::audience::source_members(c, conversation, ContentKind::Session, session)
        .map_err(|_| durable::Error::Storage)?;
    if people.is_empty() {
        return Err(durable::Error::Forbidden("missing end audience"));
    }
    let (departures,events,used):(u64,u64,u64)=c.query_row(
        "SELECT COUNT(*),COALESCE(SUM(json_array_length(f.audience_json)),0),
             CASE WHEN COUNT(*)>0 THEN (SELECT COUNT(*) FROM session_participant_facts) ELSE 0 END
         FROM session_connected_presence p JOIN session_participant_facts f ON f.fact_id=p.fact_id
         WHERE p.session_id=?1 AND p.state='joined' AND f.conversation_id=?2 AND f.session_id=p.session_id",
        params![session,conversation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))
    ).map_err(|_|durable::Error::Storage)?;
    if departures != 0
        && !used
            .checked_add(promised)
            .and_then(|n| n.checked_add(departures))
            .is_some_and(|n| n <= limit)
    {
        return Err(durable::Error::Busy);
    }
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
    fanout(c, conversation, session, 0, limit).map(|v| (v.events, v.departures))
}
