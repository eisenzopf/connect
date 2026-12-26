//! A handoff keeps its Session's turn from the start of the switch until the
//! switch is recorded. Whatever changes meanwhile gets the next revision.
//! Nobody's silence waits for that: a removal fences its person at once, and
//! an end or a leave hushes the sound here before it waits for the turn.
use super::*;
use connect_protocol::{Error, Result as ApiResult};
use std::sync::atomic::AtomicBool;

pub(super) type Turns = Arc<Mutex<HashMap<String, Held>>>;

pub(super) struct Held {
    session: String,
    base: u64,
    recorded: Arc<AtomicBool>,
    turn: tokio::sync::OwnedMutexGuard<()>,
}

/// Sessions shown under a newer directory than the one that records them.
#[derive(Default)]
pub(super) struct Ahead(Mutex<HashMap<(i64, i64), Arc<Directory>>>);

impl Ahead {
    pub(super) fn of(
        &self,
        directory: &Directory,
        session_k: i64,
    ) -> Result<Option<Arc<Directory>>, Refusal> {
        let shown = self.0.lock().map_err(|_| Refusal::Unavailable)?;
        Ok(shown.get(&(directory.tenant_k, session_k)).cloned())
    }

    /// The conversation's owner publishes this directory everywhere now.
    pub(super) fn caught_up(&self, directory: &Directory) -> ApiResult<()> {
        self.0.lock().map_err(|_| Error::storage())?.retain(|_, d| {
            d.tenant_k != directory.tenant_k || d.conversation_k != directory.conversation_k
        });
        Ok(())
    }
}

/// Owned by the task that makes and records the switch. However that task
/// ends, the next change of the Session can go on.
pub(crate) struct HandoffTurn {
    turns: Turns,
    record: String,
}

impl Drop for HandoffTurn {
    fn drop(&mut self) {
        self.turns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.record);
    }
}

/// An admitted end or leave that found a switch waiting for its record.
/// The sound it stops is stopped now. Its own record follows the switch.
#[derive(Clone)]
pub(crate) struct Following(Arc<Hush>);

struct Hush {
    runtime: Arc<Runtime>,
    clock: Instant,
    slot: SlotRef,
    target: Option<ParticipantId>,
    owned: bool,
    base: u64,
    recorded: Arc<AtomicBool>,
}

impl Drop for Hush {
    fn drop(&mut self) {
        if self.owned {
            let _ = self
                .runtime
                .lift_hush(self.slot, tick(self.clock), self.target.as_ref());
        }
    }
}

impl Following {
    /// The revision this command applies to, once the switch it waited for is
    /// recorded. Any other change in between leaves the command stale.
    pub(super) fn revision(&self, expected: Option<u64>) -> Option<u64> {
        (expected == Some(self.0.base) && self.0.recorded.load(MemoryOrder::Acquire))
            .then(|| self.0.base.checked_add(1))
            .flatten()
    }
}

impl Writer {
    fn session_slot(&self, dir: &Directory, sid: &str) -> Result<SlotRef, Refusal> {
        self.runtime
            .resolve(&SessionKey {
                tenant: dir.tenant.clone(),
                session: SessionId::new(sid).map_err(|_| Refusal::WrongScope)?,
            })
            .map_err(|_| Refusal::WrongScope)
    }

    /// Take the turn directly before the switch starts. Everything that ends
    /// or changes the Session before this point still comes first.
    pub(crate) async fn handoff_turn(
        &self,
        record: &str,
        sid: &str,
        base: u64,
        expires: Instant,
    ) -> Result<HandoffTurn, Refusal> {
        let dir = self.delivery.directory(sid).ok_or(Refusal::WrongScope)?;
        let slot = self.session_slot(&dir, sid)?;
        let turn = self.replacement_turn(sid, slot, base, expires).await?;
        let turns = self.host.turns.clone();
        let mut held = turns.lock().map_err(|_| Refusal::Unavailable)?;
        if held.contains_key(record) {
            return Err(Refusal::Conflict);
        }
        held.insert(
            record.to_owned(),
            Held {
                session: sid.to_owned(),
                base,
                recorded: Default::default(),
                turn,
            },
        );
        drop(held);
        Ok(HandoffTurn {
            turns,
            record: record.to_owned(),
        })
    }

    /// Stop the sound that an end or a leave stops, when only the record of a
    /// switch keeps it waiting. `None` when there is nothing to wait for.
    pub(crate) fn hush(
        &self,
        dir: &Directory,
        actor: &Actor,
        sid: &str,
        expected: Option<u64>,
        target: Option<&str>,
    ) -> Result<Option<Following>, Refusal> {
        let Some((base, recorded)) = self.host.switching(sid)? else {
            return Ok(None);
        };
        // A stale command changes nothing, so it silences nobody either.
        if expected.is_some_and(|revision| revision != base) {
            return Ok(None);
        }
        let slot = self.session_slot(dir, sid)?;
        let target = target
            .map(|id| ParticipantId::new(id).map_err(|_| Refusal::WrongScope))
            .transpose()?;
        let (owned, effects) =
            self.runtime
                .hush_membership(slot, tick(self.clock), actor, target.as_ref())?;
        let following = Following(Arc::new(Hush {
            runtime: self.runtime.clone(),
            clock: self.clock,
            slot,
            target,
            owned,
            base,
            recorded,
        }));
        self.host.dispatch(
            slot,
            Decision {
                effects,
                ..Decision::default()
            },
        );
        Ok(Some(following))
    }
}

impl Writer {
    /// A removal waits for the Session's turn. Its person is cut off already.
    /// If a switch that waits to be saved holds the turn, everybody else gets
    /// a roster without that person now, so storage never keeps them silent.
    pub(super) async fn with_the_others<T>(
        &self,
        old: &Directory,
        next: Option<&connect_store::RuntimeSessionDirectory>,
        session_k: i64,
        sid: &str,
        turn: impl std::future::Future<Output = T>,
    ) -> T {
        tokio::pin!(turn);
        let Some(mut next) = next.cloned() else {
            return turn.await;
        };
        loop {
            if let Err(error) = self.show_ahead(old, &next, session_k, sid) {
                tracing::warn!(target:"connect_service::membership", ?error, "People in a call wait for the record of a switch");
            }
            // Another change of the conversation retires this roster too.
            tokio::select! { biased; done = &mut turn => return done, _ = next.invalidated() => {} }
            let Some(server) = self.host.server.get().and_then(|s| s.upgrade()) else {
                return turn.await;
            };
            tokio::select! { biased;
                done = &mut turn => return done,
                read = server.provision(old.conversation.as_str()) => match read {
                    Ok(read) => next = read,
                    // The owner reads it again after this turn.
                    Err(_) => return turn.await,
                },
            }
        }
    }

    fn show_ahead(
        &self,
        old: &Directory,
        next: &connect_store::RuntimeSessionDirectory,
        session_k: i64,
        sid: &str,
    ) -> Result<(), Refusal> {
        // Only a switch keeps every other change of the Session out until its
        // record. A shorter turn is given back at once.
        if self.host.switching(sid)?.is_none() || next.closed {
            return Ok(());
        }
        let directory = Directory::from_provisioning(&old.tenant, next)
            .map(Arc::new)
            .map_err(|_| Refusal::Unavailable)?;
        self.host
            .ahead
            .0
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .insert((directory.tenant_k, session_k), directory.clone());
        self.host.publish(&self.views, &directory, session_k)
    }
}

impl host::Host {
    /// The switch is recorded: hand its turn over to that publication.
    pub(super) fn take_turn(&self, record: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let held = self.turns.lock().ok()?.remove(record)?;
        held.recorded.store(true, MemoryOrder::Release);
        Some(held.turn)
    }

    pub(super) fn holds_turn(&self, record: &str) -> bool {
        self.turns
            .lock()
            .is_ok_and(|held| held.contains_key(record))
    }

    pub(super) fn switching(&self, sid: &str) -> Result<Option<(u64, Arc<AtomicBool>)>, Refusal> {
        Ok(self
            .turns
            .lock()
            .map_err(|_| Refusal::Unavailable)?
            .values()
            .find(|held| held.session == sid)
            .map(|held| (held.base, held.recorded.clone())))
    }
}

#[cfg(test)]
#[path = "handoff_turn/tests.rs"]
mod tests;
