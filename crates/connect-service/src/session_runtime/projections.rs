//! Per-attachment projections and the conversation key used for recovery.
//! The first registration publishes a load slot before resolving the key.
//! Other Sessions in this conversation share it until the last detach.
use super::{ConnectionId, SessionRuntime, SlotRef};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

mod release;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Attached {
    pub(crate) runtime: ConnectionId,
    pub(crate) identity: Arc<str>,
    pub(crate) slot: SlotRef,
    pub(crate) conversation: Arc<str>,
    pub(crate) conversation_k: Option<i64>,
    pub(crate) initiator: Option<Arc<str>>,
    pub(crate) membership_epoch: Option<u64>,
}

struct Projected {
    native: Option<Arc<super::NativeAttachment>>,
    identity: Arc<str>,
    public: Arc<str>,
    origin: Option<(Arc<str>, u64)>,
    slot: SlotRef,
    conversation: Arc<str>,
}

#[derive(Default)]
struct Conversation {
    attachments: usize,
    key: Arc<OnceLock<Option<i64>>>,
}

#[derive(Default)]
pub(super) struct Projections {
    by_runtime: HashMap<ConnectionId, Projected>,
    by_slot: HashMap<SlotRef, HashSet<ConnectionId>>,
    by_public: HashMap<Arc<str>, ConnectionId>,
    roles: HashMap<ConnectionId, Arc<str>>,
    conversations: HashMap<Arc<str>, Conversation>,
}

impl Projections {
    pub(super) fn native(
        &self,
        slot: SlotRef,
        connection: &ConnectionId,
    ) -> Option<&Arc<super::NativeAttachment>> {
        let projected = self.by_runtime.get(connection)?;
        (projected.slot == slot).then_some(projected.native.as_ref()?)
    }

    pub(super) fn record_role(&mut self, connection: &ConnectionId, role: Option<String>) {
        if let Some(role) = role {
            self.roles.insert(connection.clone(), role.into());
        } else {
            self.roles.remove(connection);
        }
    }

    pub(super) fn remove(&mut self, slot: SlotRef, connection: &ConnectionId) -> bool {
        if self
            .by_runtime
            .get(connection)
            .is_some_and(|p| p.slot != slot)
        {
            return false;
        }
        self.roles.remove(connection);
        self.remove_owner(connection);
        true
    }

    pub(super) fn release_slot(&mut self, slot: SlotRef) {
        if let Some(attached) = self.by_slot.remove(&slot) {
            for id in attached {
                self.remove(slot, &id);
            }
        }
    }

    fn remove_owner(&mut self, connection: &ConnectionId) {
        if let Some(old) = self.by_runtime.remove(connection) {
            if let Some(ids) = self.by_slot.get_mut(&old.slot) {
                ids.remove(connection);
                if ids.is_empty() {
                    self.by_slot.remove(&old.slot);
                }
            }
            if self.by_public.get(&old.public) == Some(connection) {
                self.by_public.remove(&old.public);
            }
            if let Some(loaded) = self.conversations.get_mut(&old.conversation) {
                loaded.attachments -= 1;
                if loaded.attachments == 0 {
                    self.conversations.remove(&old.conversation);
                }
            }
        }
    }
}

impl SessionRuntime {
    pub(crate) fn project_owner(
        &self,
        connection: ConnectionId,
        public: &str,
        identity: &str,
        slot: SlotRef,
        conversation: &str,
    ) {
        self.project_bound_owner(connection, public, identity, slot, conversation, None);
    }

    pub(crate) fn project_bound_owner(
        &self,
        connection: ConnectionId,
        public: &str,
        identity: &str,
        slot: SlotRef,
        conversation: &str,
        native: Option<Arc<super::NativeAttachment>>,
    ) {
        let mut projections = self.owners.lock().unwrap_or_else(|p| p.into_inner());
        let conversation: Arc<str> = conversation.into();
        // Register first so re-projecting the final attachment retains the key.
        projections
            .conversations
            .entry(conversation.clone())
            .or_default()
            .attachments += 1;
        projections.remove_owner(&connection);
        projections
            .by_slot
            .entry(slot)
            .or_default()
            .insert(connection.clone());
        let public: Arc<str> = public.into();
        projections
            .by_public
            .insert(public.clone(), connection.clone());
        projections.by_runtime.insert(
            connection,
            Projected {
                native,
                identity: identity.into(),
                origin: None,
                public,
                slot,
                conversation,
            },
        );
    }

    /// Fill the immutable authorization source from the same signed
    /// attachment projection. Never bind a delayed read to a reused slot.
    pub(crate) fn project_origin(
        &self,
        connection: &ConnectionId,
        slot: SlotRef,
        conversation: &str,
        key: i64,
        initiator: &str,
        epoch: u64,
    ) -> bool {
        if key <= 0 || initiator.is_empty() || epoch == 0 {
            return false;
        }
        let mut owners = self.owners.lock().unwrap_or_else(|p| p.into_inner());
        let Some(entry) = owners.by_runtime.get(connection) else {
            return false;
        };
        if entry.slot != slot || &*entry.conversation != conversation {
            return false;
        }
        let Some(loaded) = owners.conversations.get(conversation) else {
            return false;
        };
        if *loaded.key.get_or_init(|| Some(key)) != Some(key) {
            return false;
        }
        let Some(entry) = owners.by_runtime.get_mut(connection) else {
            return false;
        };
        let origin = (Arc::from(initiator), epoch);
        match &entry.origin {
            Some(current) => *current == origin,
            None => {
                entry.origin = Some(origin);
                true
            }
        }
    }

    /// A failed activation closes admission for this load. A fresh
    /// activation after all attachments leave gets another chance.
    pub(crate) fn load_conversation(
        &self,
        id: &str,
        load: impl FnOnce() -> Option<i64>,
    ) -> Option<i64> {
        let key = self
            .owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .conversations
            .get(id)?
            .key
            .clone();
        *key.get_or_init(load)
    }

    /// Projection: the Session role of the participant behind `connection`
    /// (for example `observer`). Never taken from a request or from the
    /// attachment's presence.
    pub(crate) fn project_role(&self, connection: ConnectionId, role: &str) {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .roles
            .insert(connection, role.into());
    }

    /// The Session role projected for an attached connection, from memory.
    pub(crate) fn role_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .roles
            .get(connection)
            .cloned()
    }

    /// Whether the Session gives this exact admitted person a role that
    /// listens and may not speak, with the generation of that role. It never
    /// says why somebody else was refused.
    pub(crate) fn listens_only_at(
        &self,
        slot: SlotRef,
        source: &rvoip_core::staged_streams::MediaParticipantSource,
    ) -> Option<u64> {
        use rvoip_core::stream_lifecycle::Medium;
        if !matches!(source.medium, Medium::Audio | Medium::Video) {
            return None;
        }
        let id = ConnectionId::new(source.connection.as_str()).ok()?;
        let person =
            connect_session_runtime::ParticipantId::new(source.participant.as_str()).ok()?;
        self.read(slot, |s| {
            s.listens_only(&id, &person, source.membership_epoch)
        })
        .ok()
        .flatten()
    }

    /// Route a role observation to the Session that owns the runtime ID.
    /// Release the index lock before entering its shard.
    pub(super) fn project_role_revision_at(
        &self,
        connection: &ConnectionId,
        conversation: &str,
        revision: u64,
        role: &str,
        expected: Option<(SlotRef, u64)>,
    ) -> bool {
        let slot = {
            let projections = self.owners.lock().unwrap_or_else(|p| p.into_inner());
            let Some(entry) = projections.by_runtime.get(connection) else {
                return false;
            };
            if entry.conversation.as_ref() != conversation
                || expected.is_some_and(|(slot, _)| slot != entry.slot)
            {
                return false;
            }
            entry.slot
        };
        self.turn(slot, |s| {
            let Some(participant) = s
                .attachment(connection)
                .filter(|a| {
                    a.state == connect_session_runtime::AttachmentState::Active
                        && expected.is_none_or(|(_, generation)| a.generation == generation)
                })
                .map(|a| a.participant.clone())
            else {
                return (false, Vec::new());
            };
            let Ok(mut effects) = s.project_topology(conversation, revision) else {
                return (false, Vec::new());
            };
            if !connect_protocol::session_control::role_permits_rtp_source(role) {
                match s.restrict_observer(&participant) {
                    Ok(more) => effects.extend(more),
                    Err(_) => return (false, effects),
                }
            }
            self.project_role(connection.clone(), role);
            (true, effects)
        })
        .unwrap_or(false)
    }

    /// The identity behind an attached connection, from memory.
    pub(crate) fn owner_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_runtime
            .get(connection)
            .map(|projected| projected.identity.clone())
    }

    /// The public connection ID an attached runtime connection answers to,
    /// from memory.
    pub(crate) fn public_of(&self, connection: &ConnectionId) -> Option<Arc<str>> {
        self.owners
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_runtime
            .get(connection)
            .map(|projected| projected.public.clone())
    }

    /// The runtime attachment a public connection ID names, from memory.
    pub(crate) fn attached(&self, public: &str) -> Option<Attached> {
        let projections = self.owners.lock().unwrap_or_else(|p| p.into_inner());
        let runtime = projections.by_public.get(public)?;
        let projected = projections.by_runtime.get(runtime)?;
        Some(Attached {
            runtime: runtime.clone(),
            identity: projected.identity.clone(),
            initiator: projected
                .origin
                .as_ref()
                .map(|(initiator, _)| initiator.clone()),
            membership_epoch: projected.origin.as_ref().map(|(_, epoch)| *epoch),
            slot: projected.slot,
            conversation: projected.conversation.clone(),
            conversation_k: projections
                .conversations
                .get(&projected.conversation)?
                .key
                .get()
                .copied()
                .flatten(),
        })
    }
}
