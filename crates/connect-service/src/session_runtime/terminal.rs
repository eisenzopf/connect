//! Terminal commands and reconnect expiry identify the same installation,
//! conversation and live Session. A still-issued cut keeps only the fenced
//! owner until its physical result arrives. The writer keeps its own work.
use super::*;
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::oneshot;

/// At most one live teardown waiter per exact slot generation. No
/// registration survives the slot or follows a reusable public name.
#[derive(Default)]
pub(super) struct Joins(Mutex<HashMap<SlotRef, oneshot::Sender<()>>>);

impl Joins {
    pub(super) fn retired(&self, slot: SlotRef, observed: bool) {
        let sender = self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&slot);
        if let Some(sender) = sender.filter(|_| observed) {
            let _ = sender.send(());
        }
    }
}

pub(crate) struct Release(oneshot::Receiver<()>);

impl Release {
    pub(crate) async fn joined(self) -> Result<(), RuntimeError> {
        self.0.await.map_err(|_| RuntimeError::Stale)
    }
}

type Named = (SlotRef, OriginalId);

/// Each ticket is held by its exact Store queue item, including while a
/// blocking writer runs or retries. Dropping an unsent item cannot advertise
/// a commit. Duplicate deliveries do not retire each other's observations.
#[derive(Default)]
pub(super) struct Settlements(Mutex<HashMap<Named, usize>>);

pub(crate) struct Ticket {
    pending: Arc<Settlements>,
    name: Named,
}

impl Settlements {
    pub(super) fn register(self: &Arc<Self>, slot: SlotRef, effect: &Effect) -> Option<Ticket> {
        let id = match effect {
            Effect::Settle { original, .. } => original,
            Effect::Reconcile { attempt } => &attempt.original,
            _ => return None,
        };
        let name = (slot, id.clone());
        let mut pending = self.0.lock().unwrap_or_else(|p| p.into_inner());
        *pending.entry(name.clone()).or_default() += 1;
        Some(Ticket {
            pending: self.clone(),
            name,
        })
    }
}

impl Ticket {
    pub(super) fn covers(&self, slot: SlotRef, original: &OriginalId) -> bool {
        self.name.0 == slot && &self.name.1 == original
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let mut pending = self.pending.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(count) = pending.get_mut(&self.name) {
            *count -= 1;
            if *count == 0 {
                pending.remove(&self.name);
            }
        }
    }
}

impl SessionRuntime {
    /// Install the waiter in the same owner turn that withdraws routes.
    /// A forced directory close drops it without confirming the physical
    /// attempt. The original slot can only complete through can_release.
    pub(crate) fn fence_and_join(
        &self,
        slot: SlotRef,
        conversation: &str,
    ) -> Result<Release, RuntimeError> {
        self.turn(slot, |s| {
            if s.conversation() != Some(conversation) {
                return (Err(RuntimeError::Stale), Vec::new());
            }
            let effects = s.end();
            if effects.is_empty() {
                return (Err(RuntimeError::Stale), effects);
            }
            let (sender, receiver) = oneshot::channel();
            self.joins
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(slot, sender);
            (Ok(Release(receiver)), effects)
        })?
    }

    pub(crate) fn recovery_page(
        &self,
        cursor: connect_session_runtime::ResidentCursor,
    ) -> Result<
        (
            Vec<SessionKey>,
            Option<connect_session_runtime::ResidentCursor>,
        ),
        RuntimeError,
    > {
        self.runtime.recovery_page(cursor)
    }

    pub(super) fn settlement_pending(&self, slot: SlotRef, original: &OriginalId) -> bool {
        self.lanes
            .settlements
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(&(slot, original.clone()))
    }

    pub(crate) fn terminal(
        &self,
        key: &SessionKey,
        conversation: &str,
    ) -> Result<bool, RuntimeError> {
        let slot = match self.resolve(key) {
            Ok(slot) => slot,
            Err(RuntimeError::UnknownSession) => return Ok(false),
            Err(error) => return Err(error),
        };
        self.turn(slot, |s| {
            if s.conversation() != Some(conversation) {
                return (false, Vec::new());
            }
            (true, s.end())
        })
    }
}

impl crate::canonical_runtime::Runtime {
    pub(crate) fn terminal_session(&self, conversation: &str, session: &str) {
        let Some(owner) = self.session_owner.get() else {
            return;
        };
        let Ok(session) = connect_session_runtime::SessionId::new(session) else {
            return;
        };
        let key = SessionKey {
            tenant: self.session_namespace.clone(),
            session,
        };
        if let Err(RuntimeError::Poisoned) = owner.terminal(&key, conversation) {
            tracing::error!("Cannot fence terminal Session on a poisoned shard");
            self.stop.cancel();
        }
    }
}

#[cfg(feature = "test-support")]
impl crate::Service {
    /// A local lifecycle observation. Only a verified absence counts as
    /// released. A missing runtime or poisoned shard is a distinct failure.
    pub fn native_session_resident_for_test(&self, session: &str) -> Option<bool> {
        let runtime = self.canonical_runtime.get()?;
        let key = SessionKey {
            tenant: runtime.session_namespace.clone(),
            session: connect_session_runtime::SessionId::new(session).ok()?,
        };
        match runtime.session_owner.get()?.resolve(&key) {
            Ok(_) => Some(true),
            Err(RuntimeError::UnknownSession) => Some(false),
            Err(_) => None,
        }
    }
}
