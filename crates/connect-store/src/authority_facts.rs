//! Installation-scoped writer epochs and admission windows. SQL reads always
//! run on the caller's connection. No SQL result survives its read.
use crate::installation_ownership::InstallationOwnership;
use connect_protocol::{Error, Result};
use rusqlite::Connection;
use std::{
    cell::RefCell,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

mod statements;
pub(crate) use statements::{all, one, row};

/// Unowned writers also bracket changes so an overlapping admission
/// cannot mistake an administration commit for an unchanged installation.
static UNOWNED: AtomicU64 = AtomicU64::new(0);
static UNOWNED_ACTIVE: AtomicU64 = AtomicU64::new(0);

pub(crate) fn unowned_writes() -> u64 {
    UNOWNED.load(Ordering::Acquire)
}

/// Each commit by an unidentified writer preempts ordered journal permits
/// before SQLite can make the rows visible, even within a single SQL unit.
pub(crate) fn unowned_commit() {
    UNOWNED.fetch_add(1, Ordering::AcqRel);
}

#[derive(Default)]
pub(crate) struct Facts {
    writers: Mutex<Writers>,
    budget: Arc<crate::session_control::ending::budget::Book>,
}
#[derive(Default)]
struct Writers {
    active: u64,
    epoch: u64,
}
impl Facts {
    pub(crate) fn session_budget(&self) -> &Arc<crate::session_control::ending::budget::Book> {
        &self.budget
    }
    fn current(&self) -> Option<(u64, u64)> {
        let writers = self.writers.lock().ok()?;
        let epoch = UNOWNED.load(Ordering::Acquire);
        (writers.active == 0
            && UNOWNED_ACTIVE.load(Ordering::Acquire) == 0
            && UNOWNED.load(Ordering::Acquire) == epoch)
            .then_some((writers.epoch, epoch))
    }
}

/// Bracket the first COMMIT hook through the end of the SQL unit. A failed
/// commit may force a fresh derivation, but cannot publish tentative rows.
pub(crate) struct Change(Option<Arc<InstallationOwnership>>);
impl Change {
    pub(crate) fn schema(owner: Arc<InstallationOwnership>) -> Self {
        Self::begin(Some(owner))
    }
    pub(crate) fn begin(owner: Option<Arc<InstallationOwnership>>) -> Self {
        if let Some(owner) = &owner {
            let mut writers = owner
                .facts()
                .writers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            writers.active += 1;
        } else {
            UNOWNED_ACTIVE.fetch_add(1, Ordering::AcqRel);
            unowned_commit();
        }
        Self(owner)
    }
}
impl Drop for Change {
    fn drop(&mut self) {
        if let Some(owner) = &self.0 {
            let mut writers = owner
                .facts()
                .writers
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            writers.epoch += 1;
            writers.active -= 1;
        } else {
            UNOWNED.fetch_add(1, Ordering::AcqRel);
            UNOWNED_ACTIVE.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

struct Active {
    id: u64,
    connection: usize,
    owner: Option<Arc<InstallationOwnership>>,
    /// Set for the Store's primary writer only.
    writer: Option<Arc<crate::authority_writer_boundary::State>>,
}
thread_local! {
    // SQL guards stay on the thread that took them, so this names the facts
    // that belong to a borrowed Connection without changing every reader.
    static ACTIVE: RefCell<Vec<Active>> = const { RefCell::new(Vec::new()) };
}
thread_local! {
    static PROCESS_STATE: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}
static NEXT: AtomicU64 = AtomicU64::new(0);

/// A derivation used process state, so an unchanged SQL epoch alone cannot
/// establish that the same scopes still apply after acquiring the guard.
pub(crate) fn used_process_state() {
    PROCESS_STATE.set(PROCESS_STATE.get().wrapping_add(1));
}

/// What a derivation could see when it began: every commit so far, in this
/// second. Take it before the derivation opens its connection.
pub(crate) struct Seen {
    owner: Arc<InstallationOwnership>,
    epoch: (u64, u64),
    second: i64,
    process_state: u64,
}
impl Seen {
    pub(crate) fn begin(owner: Option<Arc<InstallationOwnership>>) -> Option<Self> {
        let owner = owner?;
        let epoch = owner.facts().current()?;
        Some(Self {
            owner,
            epoch,
            second: crate::now(),
            process_state: PROCESS_STATE.get(),
        })
    }
    /// Deriving again now would read the same rows in the same second, and the
    /// derivation used nothing else. This says nothing about file custody.
    pub(crate) fn holds(&self) -> bool {
        self.owner.current()
            && self.process_state == PROCESS_STATE.get()
            && self.second == crate::now()
            && self.owner.facts().current() == Some(self.epoch)
    }
}

/// Bind the installation's live journal reservations to this borrowed
/// connection. Nested intervals must restore the previous owner.
#[must_use]
pub(crate) struct Interval {
    id: u64,
    _thread: PhantomData<*const ()>,
}
impl Interval {
    pub(crate) fn begin(
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
    ) -> Option<Self> {
        Self::enter(connection, Some(owner?), None)
    }
    /// The Store's primary writer also names the state that its writes charge.
    /// It is named even before an owner is bound: a mutation proof can bind the
    /// owner later in the same SQL unit.
    pub(crate) fn writer(
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
        writer: &Arc<crate::authority_writer_boundary::State>,
    ) -> Option<Self> {
        Self::enter(connection, owner, Some(writer.clone()))
    }
    fn enter(
        connection: &Connection,
        owner: Option<&Arc<InstallationOwnership>>,
        writer: Option<Arc<crate::authority_writer_boundary::State>>,
    ) -> Option<Self> {
        let owner = owner.cloned();
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        ACTIVE
            .try_with(|active| {
                active.borrow_mut().push(Active {
                    id,
                    connection: connection as *const Connection as usize,
                    owner,
                    writer,
                })
            })
            .ok()?;
        Some(Self {
            id,
            _thread: PhantomData,
        })
    }
}
impl Drop for Interval {
    fn drop(&mut self) {
        // Release the owner outside the borrow: its last drop runs callbacks.
        let ended = ACTIVE.try_with(|active| {
            let mut active = active.borrow_mut();
            let at = active.iter().rposition(|entry| entry.id == self.id)?;
            Some(active.remove(at))
        });
        drop(ended);
    }
}

pub(crate) fn active_owner(connection: &Connection) -> Option<Arc<InstallationOwnership>> {
    let tag = connection as *const Connection as usize;
    ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            let entry = active.iter().rev().find(|e| e.connection == tag)?;
            entry.owner.clone()
        })
        .ok()?
}

/// The primary writer's state, when this connection is one.
pub(crate) fn active_writer(
    connection: &Connection,
) -> Option<Arc<crate::authority_writer_boundary::State>> {
    let tag = connection as *const Connection as usize;
    ACTIVE
        .try_with(|active| {
            let active = active.borrow();
            let entry = active.iter().rev().find(|e| e.connection == tag)?;
            entry.writer.clone()
        })
        .ok()?
}

/// A new decision needs the installation's own Session writer. Without one
/// nothing can record it, so refuse; there is no second writer to fall back to.
/// Retained receipts stay readable, so call this after the replay lookup.
pub(crate) fn require_session_writer(connection: &Connection) -> Result<()> {
    active_owner(connection)
        .filter(|owner| {
            owner
                .session_writer
                .get()
                .is_some_and(|w| w.available() && w.durable.upgrade().is_some())
        })
        .map(|_| ())
        .ok_or_else(|| {
            Error::new(
                "authority-unavailable",
                "No Session owner is installed; nothing was recorded",
            )
        })
}

/// These tables hold only history recorded before an owner was mounted. With
/// no owner nothing can record the decision; a mounted owner records it in the
/// journal. Neither may write a second way, so every such write is refused.
/// Replays and reads of that history are answered before this call.
pub(crate) fn refuse_retired_write(connection: &Connection) -> Result<()> {
    #[cfg(test)]
    if retired_history::importing() {
        return crate::identity::directory::require_unmounted(connection);
    }
    require_session_writer(connection)?;
    Err(Error::storage())
}

/// Work that an earlier installation left in the old tables can still settle
/// there while an owner is mounted. Without one, nothing may settle it.
pub(crate) fn refuse_unowned_settlement(connection: &Connection) -> Result<()> {
    #[cfg(test)]
    if retired_history::importing() {
        return Ok(());
    }
    require_session_writer(connection)
}

/// Tests stand in for an earlier installation that did write these tables.
#[cfg(test)]
pub(crate) mod retired_history {
    use std::cell::Cell;
    thread_local! {
        static IMPORTING: Cell<bool> = const { Cell::new(false) };
    }
    pub(super) fn importing() -> bool {
        IMPORTING.get()
    }
    pub(crate) fn import<T>(record: impl FnOnce() -> T) -> T {
        struct Reset(bool);
        impl Drop for Reset {
            fn drop(&mut self) {
                IMPORTING.set(self.0);
            }
        }
        let _reset = Reset(IMPORTING.replace(true));
        record()
    }
}

/// Read a group exactly once against a single SQLite snapshot.
pub(crate) fn steady<T>(
    connection: &Connection,
    read: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    if !connection.is_autocommit() {
        return read(connection);
    }
    let transaction = connection
        .unchecked_transaction()
        .map_err(|_| Error::storage())?;
    let value = read(&transaction)?;
    transaction.commit().map_err(|_| Error::storage())?;
    Ok(value)
}

pub(crate) fn installation(c: &Connection) -> Result<(String, String)> {
    if let Some(index) = crate::participant_routes::bindings::installed(c) {
        return index.routing.cursor();
    }
    one(
        c,
        "SELECT id,cursor_key FROM installation WHERE singleton=1",
        &[],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// The tenant of an identity that is not revoked.
pub(crate) fn tenant(c: &Connection, identity: &str) -> Result<Option<String>> {
    if let Some(index) = crate::participant_routes::bindings::installed(c) {
        return match index.identities.get(identity) {
            Ok(p) => Ok((!p.revoked).then_some(p.tenant_id)),
            Err(e) if e.code == "forbidden" => Ok(None),
            Err(e) => Err(e),
        };
    }
    row(
        c,
        "SELECT tenant_id FROM identities WHERE id=?1 AND revoked=0",
        &[&identity],
        |r| r.get(0),
    )
}

pub(crate) fn participant_identity(
    c: &Connection,
    conversation: &str,
    participant: &str,
) -> Result<Option<String>> {
    if crate::membership::journal::index(c).is_some() {
        return Ok(crate::membership::journal::appearance(c, participant)?
            .filter(|(cid, _)| cid == conversation)
            .map(|(_, who)| who));
    }
    row(
        c,
        "SELECT identity_id FROM participants WHERE participant_id=?1 AND conversation_id=?2",
        &[&participant, &conversation],
        |r| r.get(0),
    )
}

/// A single response assembled entirely from the mounted directories. Its
/// caller retains Store custody and revalidates the credential before finish.
/// The writer hook brackets COMMIT through publication, including on sibling
/// handles. A crossing commit invalidates the whole page and its cursor.
/// Unowned SQL writers cannot publish these directories.
#[must_use]
pub(crate) struct MountedRead {
    owner: Arc<InstallationOwnership>,
    epoch: u64,
}

impl MountedRead {
    fn epoch(owner: &InstallationOwnership) -> Result<u64> {
        let writers = owner.facts().writers.lock().map_err(|_| Error::storage())?;
        if !owner.current() {
            return Err(Error::forbidden());
        }
        if writers.active != 0 {
            return Err(crate::events::admission::changed());
        }
        Ok(writers.epoch)
    }

    pub(crate) fn begin(c: &Connection) -> Result<Option<Self>> {
        let Some(owner) = active_owner(c).filter(|o| o.session_writer.get().is_some()) else {
            return Ok(None);
        };
        used_process_state();
        let epoch = Self::epoch(&owner)?;
        Ok(Some(Self { owner, epoch }))
    }

    pub(crate) fn finish<T>(self, response: T) -> Result<T> {
        if Self::epoch(&self.owner)? != self.epoch {
            return Err(crate::events::admission::changed());
        }
        Ok(response)
    }
}

#[cfg(test)]
mod ownerless_tests;
#[cfg(test)]
mod tests;
