//! One immutable interleaving of two allocation streams. Consecutive
//! Session appends at the same ordinary boundary share a single run.
//! The normal all-Session path needs just one run for the installation.
use super::*;
use rusqlite::Connection;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Ordinary {
    high: i64,
    floor: i64,
}

#[derive(Clone, Copy)]
struct Tentative {
    connection: usize,
    next: Ordinary,
    proposed: bool,
}

/// A mark belongs to one writer and one open savepoint.
#[derive(Clone, Copy, Default)]
pub struct JournalMark(Option<Tentative>);

#[derive(Default)]
struct State {
    ordinary: Ordinary,
    tentative: Option<Tentative>,
    runs: Vec<(i64, i64)>, // first Session sequence, ordinary prefix
    uncertain: Option<usize>,
    fenced: bool,
    /// Counts the commits that added something to read.
    growth: u64,
    /// Rooms whose saved content the open transaction may take away.
    lost: Vec<(usize, Option<i64>)>,
}

/// Only the Store installation receives this capability. Its transaction
/// hooks must never acquire the Session head lock (a movement can hold it
/// through the SQLite commit hook). Readers enter through Durable instead.
pub struct JournalOrder(Mutex<State>, std::sync::Weak<Sequence>);

/// Allocation boundaries at one cut. The Session prefix includes hidden
/// deliveries. An exact Session hit is distinct from an ordinary gap.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct JournalCut {
    pub ordinary: i64,
    pub floor: i64,
    pub sessions: i64,
    pub session_prefix: i64,
    pub session_hit: bool,
}

pub(super) fn tag(c: &Connection) -> usize {
    c as *const Connection as usize
}

impl State {
    fn push(&mut self, first: i64, anchor: i64) {
        if self.runs.last().is_none_or(|r| r.1 != anchor) {
            self.runs.push((first, anchor));
        }
    }

    fn prefix(&self, rank: i64, sessions: i64) -> (i64, bool) {
        let n = self
            .runs
            .partition_point(|&(s, a)| s.checked_add(a).is_some_and(|r| r <= rank));
        if n == 0 {
            return (0, false);
        }
        let end = self.runs.get(n).map_or(sessions, |r| r.0 - 1);
        let candidate = rank - self.runs[n - 1].1;
        (end.min(candidate), candidate <= end)
    }

    fn read(&self, connection: usize) -> Result<Ordinary> {
        if self.uncertain.is_some() {
            return Err(Error::Busy);
        }
        match self.tentative {
            Some(t) if t.connection == connection => Ok(t.next),
            Some(t) if t.proposed => Err(Error::Busy),
            _ => Ok(self.ordinary),
        }
    }

    // Only the releasing connection can certify its own successful COMMIT.
    // SQLite releases the WAL write lock before invoking rollback_hook.
    fn committed(&mut self, id: usize) {
        if let Some(t) = self.tentative.filter(|t| t.proposed && t.connection == id) {
            self.growth += u64::from(t.next.high > self.ordinary.high);
            self.ordinary = t.next;
            self.tentative = None;
        }
    }
}

impl JournalOrder {
    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        let state = self.0.lock().map_err(|_| Error::Storage)?;
        if state.fenced {
            return Err(Error::Storage);
        }
        Ok(state)
    }

    fn recover_ordinary(c: &Connection) -> Result<Ordinary> {
        c.query_row(
            "SELECT coalesce((SELECT seq FROM main.sqlite_sequence WHERE name='journal'),0),
             floor FROM main.journal_retention WHERE singleton=1",
            [],
            |r| {
                Ok(Ordinary {
                    high: r.get(0)?,
                    floor: r.get(1)?,
                })
            },
        )
        .map_err(crate::check::storage)
    }

    fn restore(c: &Connection, high: i64, sequence: &Arc<Sequence>) -> Result<Self> {
        let mut state = State {
            ordinary: Self::recover_ordinary(c)?,
            ..State::default()
        };
        if !(0..=state.ordinary.high).contains(&state.ordinary.floor)
            || state.ordinary.high.checked_add(high).is_none()
        {
            return Err(Error::Storage);
        }
        let mut previous = 0;
        crate::session_journal::visit_order(c, |seq, anchor| {
            if seq != previous + 1
                || !(state.runs.last().map_or(0, |r| r.1)..=state.ordinary.high).contains(&anchor)
            {
                return Err(Error::Storage);
            }
            state.push(seq, anchor);
            previous = seq;
            Ok(())
        })?;
        if previous != high {
            return Err(Error::Storage);
        }
        Ok(Self(Mutex::new(state), Arc::downgrade(sequence)))
    }

    // A new SQLite writer can get here between a veto and rollback_hook,
    // or after a successful COMMIT but before its Store guard is released.
    // Distinguish the two from the allocator under this writer's lock.
    // A Store INSERT has already reserved its own slots, including conflicts.
    // Strip those slots before staging them, so rollback still restores the
    // exact earlier cut. A DELETE may obscure the previous floor, so its
    // caller must roll back and relinquish the writer on this rare overlap.
    fn resolve_previous(state: &mut State, c: &Connection, count: i64, floor: i64) -> Result<()> {
        if state.uncertain.is_none()
            && state
                .tentative
                .is_none_or(|t| !t.proposed && t.connection == tag(c))
        {
            return Ok(());
        }
        if floor != 0 {
            return Err(Error::Busy);
        }
        let mut previous = Self::recover_ordinary(c)?;
        previous.high = previous.high.checked_sub(count).ok_or(Error::Storage)?;
        if !(0..=previous.high).contains(&previous.floor)
            || previous.high < state.ordinary.high
            || previous.floor < state.ordinary.floor
        {
            return Err(Error::Storage);
        }
        state.growth += u64::from(previous.high > state.ordinary.high);
        state.ordinary = previous;
        state.tentative = None;
        state.uncertain = None;
        Ok(())
    }

    /// Reserve exactly the attempted insert count, including ignored
    /// conflicting IDs, or the greatest successfully pruned sequence.
    pub fn stage(&self, c: &Connection, count: usize, floor: i64) -> Result<()> {
        // A worker can release SQLite a moment before publishing its
        // committed group. Never charge the next write against an old head.
        let sequence = self.1.upgrade().ok_or(Error::Closed)?;
        let _head = sequence.head()?;
        let mut state = self.lock()?;
        let count = i64::try_from(count).map_err(|_| Error::Storage)?;
        Self::resolve_previous(&mut state, c, count, floor)?;
        let id = tag(c);
        let mut next = state.read(id)?;
        if state.tentative.is_some_and(|t| t.connection != id) || floor > next.high {
            return Err(Error::Storage);
        }
        next.high = next.high.checked_add(count).ok_or(Error::Storage)?;
        next.floor = next.floor.max(floor);
        state.tentative = Some(Tentative {
            connection: id,
            next,
            proposed: false,
        });
        Ok(())
    }

    pub fn mark(&self, id: usize) -> Result<JournalMark> {
        Ok(JournalMark(
            self.lock()?
                .tentative
                .filter(|t| t.connection == id && !t.proposed),
        ))
    }

    pub fn rewind(&self, id: usize, mark: JournalMark) -> Result<()> {
        let mut state = self.lock()?;
        if mark.0.is_some_and(|t| t.connection != id) {
            return Err(Error::Storage);
        }
        // An empty savepoint in a subsequent transaction can share the
        // connection with a committed proposal awaiting guard release.
        if state
            .tentative
            .is_some_and(|t| t.connection == id && !t.proposed)
        {
            state.tentative = mark.0;
        }
        Ok(())
    }

    pub fn propose(&self, id: usize) -> Result<()> {
        let mut state = self.lock()?;
        if let Some(t) = state.tentative.as_mut().filter(|t| t.connection == id) {
            t.proposed = true;
        }
        Ok(())
    }

    pub(super) fn note_lost(&self, id: usize, facts: &[Fact]) -> Result<()> {
        use crate::session_journal::{given_content, GivenContent};
        let mut state = self.lock()?;
        for fact in facts {
            let lost = (id, fact.conversation_k);
            if given_content(fact.subject_kind) == GivenContent::MayBeLost
                && !state.lost.contains(&lost)
            {
                state.lost.push(lost);
            }
        }
        Ok(())
    }

    /// Rooms to recheck before this connection's commit can be seen. None
    /// means every room. A rolled back savepoint may leave an extra room.
    pub fn take_lost(&self, id: usize) -> Result<Vec<Option<i64>>> {
        let mut state = self.lock()?;
        let mut rooms = Vec::new();
        state.lost.retain(|(connection, room)| {
            if *connection == id {
                rooms.push(*room);
            }
            *connection != id
        });
        Ok(rooms)
    }

    pub fn rollback(&self, id: usize) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.lost.retain(|(connection, _)| *connection != id);
        if let Some(t) = state.tentative.filter(|t| t.connection == id) {
            state.tentative = None;
            // SQLite also invokes rollback_hook for a vetoed COMMIT.
            // It cannot distinguish that veto from a later empty transaction
            // rolling back before the same Store unit has been released.
            if t.proposed {
                state.uncertain = Some(id);
            }
        }
    }

    pub fn finish(&self, c: &Connection, clean: bool) {
        let id = tag(c);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.uncertain == Some(id) {
            drop(state);
            let recovered = clean.then(|| Self::recover_ordinary(c));
            state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            if state.uncertain != Some(id) {
                return;
            }
            match recovered {
                Some(Ok(recovered)) => {
                    state.growth += u64::from(recovered.high > state.ordinary.high);
                    state.ordinary = recovered;
                    state.uncertain = None;
                }
                _ => state.fenced = true,
            }
        }
        if let Some(t) = state.tentative.filter(|t| t.connection == id) {
            if !clean || !t.proposed {
                state.fenced = true;
            } else {
                state.committed(id);
            }
        }
    }

    /// Differs once a commit added an entry since the earlier answer. A
    /// reader's own bookkeeping adds none, so it never looks like news.
    pub fn growth(&self) -> u64 {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).growth
    }

    pub(super) fn writer_high(&self, c: &Connection) -> Result<i64> {
        let mut state = self.lock()?;
        Self::resolve_previous(&mut state, c, 0, 0)?;
        Ok(state.read(tag(c))?.high)
    }

    pub(super) fn publish(&self, id: usize, runs: &[(i64, i64)], high: Option<i64>) {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        state.committed(id);
        if let Some(high) = high {
            state.growth += u64::from(high > state.ordinary.high);
            state.ordinary.high = high;
        }
        state.growth += u64::from(!runs.is_empty());
        for &(first, anchor) in runs {
            state.push(first, anchor);
        }
    }
}

impl Durable {
    /// The Store calls this exactly once before intake in its installation
    /// write transaction. No pre-mount table or cursor survives this seed.
    pub fn mount_journal_order(&self, c: &Connection) -> Result<Arc<JournalOrder>> {
        self.require_store_writer(c)?;
        let mut head = self.sequence().head()?;
        if !head.ordinary || head.store.is_none() || head.order.is_some() {
            return Err(Error::Invalid("expected mounted Store originals"));
        }
        let order = Arc::new(JournalOrder::restore(c, head.high, self.sequence())?);
        head.order = Some(order.clone());
        Ok(order)
    }

    pub fn journal_cut(&self, c: &Connection, rank: i64) -> Result<JournalCut> {
        let head = self.sequence().head()?;
        let state = head.order.as_ref().ok_or(Error::Storage)?.lock()?;
        let ordinary = state.read(tag(c))?;
        ordinary.high.checked_add(head.high).ok_or(Error::Storage)?;
        let (session_prefix, session_hit) = state.prefix(rank, head.high);
        Ok(JournalCut {
            ordinary: ordinary.high,
            floor: ordinary.floor,
            sessions: head.high,
            session_prefix,
            session_hit,
        })
    }

    pub fn ordinary_rank(&self, c: &Connection, seq: i64) -> Result<i64> {
        let head = self.sequence().head()?;
        let state = head.order.as_ref().ok_or(Error::Storage)?.lock()?;
        if seq < 0 || seq > state.read(tag(c))?.high {
            return Err(Error::Storage);
        }
        let n = state.runs.partition_point(|&(_, anchor)| anchor < seq);
        let prefix = state.runs.get(n).map_or(head.high, |r| r.0 - 1);
        seq.checked_add(prefix).ok_or(Error::Storage)
    }

    pub fn session_rank(&self, seq: i64) -> Result<i64> {
        let head = self.sequence().head()?;
        let state = head.order.as_ref().ok_or(Error::Storage)?.lock()?;
        let n = state.runs.partition_point(|&(first, _)| first <= seq);
        if n == 0 || seq > head.high {
            return Err(Error::Storage);
        }
        seq.checked_add(state.runs[n - 1].1).ok_or(Error::Storage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_writer_cannot_promote_a_veto_before_the_late_rollback_hook() {
        let sequence = Arc::new(Sequence::default());
        let path = "file:/connect-4d71016aef84465f9f7746121c6f9d31?vfs=memdb";
        let first = Connection::open(path).unwrap();
        let next = Connection::open(path).unwrap();
        crate::session_journal::order_fixture::seed(&first);
        let order = JournalOrder::restore(&first, 4, &sequence).unwrap();
        let propose = || {
            first
                .execute_batch(
                    "BEGIN IMMEDIATE;
                 INSERT INTO journal(id) VALUES('failed');
                 UPDATE journal_retention SET floor=3;",
                )
                .unwrap();
            order.stage(&first, 1, 3).unwrap();
            order.propose(tag(&first)).unwrap();
        };
        let original = Ordinary { high: 4, floor: 1 };

        // Split SQLite's lock release and callback explicitly. The new
        // worker owns the writer but no proposed slot or prune persisted.
        propose();
        first.execute_batch("ROLLBACK").unwrap();
        next.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(order.writer_high(&next).unwrap(), original.high);
        order.rollback(tag(&first));
        order.finish(&first, true);
        assert_eq!(order.lock().unwrap().ordinary, original);
        next.execute_batch("COMMIT").unwrap();

        // A Store writer has already allocated two slots (one conflict)
        // when it reaches stage. Its own rollback must restore exactly four.
        propose();
        first.execute_batch("ROLLBACK").unwrap();
        next.execute_batch(
            "BEGIN IMMEDIATE;
             INSERT OR IGNORE INTO journal(id) VALUES('new'),('new');",
        )
        .unwrap();
        order.stage(&next, 2, 0).unwrap();
        order.rollback(tag(&first));
        assert_eq!(order.writer_high(&next).unwrap(), 6);
        assert_eq!(order.lock().unwrap().ordinary, original);
        next.execute_batch("ROLLBACK").unwrap();
        order.rollback(tag(&next));
        assert_eq!(order.lock().unwrap().ordinary, original);

        // A successful predecessor still counts before its guard drops.
        propose();
        first.execute_batch("COMMIT").unwrap();
        // A savepoint in a later transaction can roll back before its
        // first append. It must leave the earlier committed cut intact.
        first.execute_batch("BEGIN; SAVEPOINT later").unwrap();
        let mark = order.mark(tag(&first)).unwrap();
        first
            .execute_batch("ROLLBACK TO later; RELEASE later; COMMIT")
            .unwrap();
        order.rewind(tag(&first), mark).unwrap();
        next.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(order.writer_high(&next).unwrap(), 5);
        order.finish(&first, true);
        assert_eq!(
            order.lock().unwrap().ordinary,
            Ordinary { high: 5, floor: 3 }
        );
        next.execute_batch("COMMIT").unwrap();
    }

    #[test]
    fn rank_runs_preserve_gaps_hidden_facts_and_failed_store_proposals() {
        let sequence = Arc::new(Sequence::default());
        let c = Connection::open_in_memory().unwrap();
        crate::session_journal::order_fixture::seed(&c);
        let order = JournalOrder::restore(&c, 4, &sequence).unwrap();
        {
            let state = order.lock().unwrap();
            assert_eq!(state.runs, [(1, 0), (3, 2), (4, 4)]);
            assert_eq!(state.ordinary, Ordinary { high: 4, floor: 1 });
            let prefix: Vec<_> = (0..=9).map(|rank| state.prefix(rank, 4)).collect();
            assert_eq!(
                prefix,
                [
                    (0, false),
                    (1, true),
                    (2, true),
                    (2, false),
                    (2, false),
                    (3, true),
                    (3, false),
                    (3, false),
                    (4, true),
                    (4, false)
                ]
            );
        }
        order.stage(&c, 2, 3).unwrap();
        let other = Connection::open_in_memory().unwrap();
        assert_eq!(order.lock().unwrap().read(tag(&other)).unwrap().high, 4);
        order.propose(tag(&c)).unwrap();
        assert!(matches!(
            order.lock().unwrap().read(tag(&other)),
            Err(Error::Busy)
        ));
        order.rollback(tag(&c));
        order.finish(&c, true);
        assert_eq!(
            order.lock().unwrap().ordinary,
            Ordinary { high: 4, floor: 1 }
        );
        crate::session_journal::order_fixture::regress(&c);
        assert!(JournalOrder::restore(&c, 4, &sequence).is_err());
        crate::session_journal::order_fixture::gap(&c);
        assert!(JournalOrder::restore(&c, 4, &sequence).is_err());
    }
}
