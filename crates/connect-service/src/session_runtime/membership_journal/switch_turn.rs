//! A switch that Core makes before it is recorded (a handoff today) keeps its
//! Session's turn from its start until its record. One rule for everybody else:
//! - Every change of the Session waits for the turn and gets the next revision.
//! - Whoever goes is silent at once, in both directions: a removal fences its
//!   person, an end or a leave hushes the sound before it waits. A record that
//!   fails gives nothing back.
//! - Nobody else notices: they are shown a roster ahead of the record.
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
pub(crate) struct SwitchTurn {
    turns: Turns,
    record: String,
}

impl Drop for SwitchTurn {
    fn drop(&mut self) {
        self.turns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.record);
    }
}

/// An admitted end or leave that found a switch waiting for its record.
/// The sound it stops is stopped now and does not come back, also when its own
/// record fails. That record follows the switch.
#[derive(Clone)]
pub(crate) struct Following(Arc<Hush>);

struct Hush {
    base: u64,
    recorded: Arc<AtomicBool>,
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

/// Whose sound an end (everybody's) or a leave stops, and whether it did.
#[derive(Clone)]
pub(crate) struct Silences {
    who: Option<String>,
    stopped: Arc<AtomicBool>,
}

impl Silences {
    pub(crate) fn of(action: &Action) -> Option<Self> {
        let who = match action {
            Action::End { .. } => None,
            Action::Leave { participant_id } => Some(participant_id.clone()),
            _ => return None,
        };
        Some(Self {
            who,
            stopped: Default::default(),
        })
    }

    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(MemoryOrder::Acquire)
    }
}

impl Writer {
    /// Stop the sound of an admitted end or leave, if a switch holds the turn.
    pub(crate) fn silence_now(
        &self,
        admission: &mut Admission,
        request: &Request,
    ) -> Result<(), Refusal> {
        let Some(sound) = admission.silences.clone() else {
            return Ok(());
        };
        if admission.follows.is_none() {
            admission.follows = self.hush(
                &admission.directory,
                &admission.actor,
                &request.session_id,
                request.expected_revision,
                sound.who.as_deref(),
            )?;
            if admission.follows.is_some() {
                sound.stopped.store(true, MemoryOrder::Release);
            }
        }
        Ok(())
    }

    /// Wait for the turn that another change holds. That may be a switch which
    /// took it only after this end or leave had asked, or one that waited in
    /// front of it. Either stops the sound when it begins.
    pub(super) async fn turn_for(
        &self,
        admission: &mut Admission,
        request: &Request,
        turn: Arc<tokio::sync::Mutex<()>>,
        current: &impl Fn() -> bool,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, Refusal> {
        let generation = admission.directory.generation.load(MemoryOrder::Acquire);
        let turn = turn.lock_owned();
        tokio::pin!(turn);
        loop {
            let switched = self.host.switched.notified();
            tokio::pin!(switched);
            switched.as_mut().enable();
            // Only an end or a leave has sound to stop. Every other command
            // is asked whether it is still current once, at its commit.
            if admission.silences.is_some()
                && current()
                && admission.directory.publication_current(generation)
            {
                self.silence_now(admission, request)?;
            }
            tokio::select! { biased;
                turn = &mut turn => return Ok(turn),
                _ = switched => {}
            }
        }
    }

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
    pub(crate) async fn switch_turn(
        &self,
        record: &str,
        sid: &str,
        base: u64,
        expires: Instant,
    ) -> Result<SwitchTurn, Refusal> {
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
        self.host.switched.notify_waiters();
        Ok(SwitchTurn {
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
        let effects =
            self.runtime
                .hush_membership(slot, tick(self.clock), actor, target.as_ref())?;
        self.host.dispatch(
            slot,
            Decision {
                effects,
                ..Decision::default()
            },
        );
        // Packets follow the Store's roster, not the owner's permits.
        self.host.silence(sid, target.as_ref())?;
        Ok(Some(Following(Arc::new(Hush { base, recorded }))))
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
            // A switch may take the turn in front of this removal just now.
            let switched = self.host.switched.notified();
            tokio::pin!(switched);
            switched.as_mut().enable();
            if let Err(error) = self.show_ahead(old, &next, session_k, sid) {
                tracing::warn!(target:"connect_service::membership", ?error, "People in a call wait for the record of a switch");
            }
            // Another change of the conversation retires this roster too.
            tokio::select! { biased;
                done = &mut turn => return done,
                _ = next.invalidated() => {}
                _ = switched => continue,
            }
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
    fn silence(&self, sid: &str, who: Option<&ParticipantId>) -> Result<(), Refusal> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let store = store.upgrade().ok_or(Refusal::Unavailable)?;
        store
            .silence_runtime_roster(sid, who.map(ParticipantId::as_str))
            .map_err(|_| Refusal::Unavailable)
    }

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
#[path = "switch_turn/tests.rs"]
mod tests;
