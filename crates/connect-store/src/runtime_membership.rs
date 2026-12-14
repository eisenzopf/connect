//! One bounded original-audience index per installation. Its startup read and
//! refreshes run on the owning writer. The hot path holds no SQLite handle.
mod load;
mod offer;
mod selection;
pub(crate) use offer::{ConnectionScope, NativeMember};
mod presence;
mod writer;
pub(crate) use presence::Presence;

use crate::media_authorization::established::Key;
use crate::{Actor, RuntimeReplacement, Store};
use connect_protocol::{Error, Limits, Result};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock};
mod generation;
pub(crate) use generation::{Generation, Withdrawals};

struct Member {
    presence: OnceLock<Arc<Presence>>,
    identity: String,
    epoch: u64,
    active: bool,
    // One indexed count from the same authoritative Session read. A
    // Session-only role projection cannot hide an older adapter.
    enrolled: usize,
    /// An invited or departed member can still recover an owned operation.
    /// Only present Session members can bind a new target.
    present_role: Option<String>,
    kind: connect_protocol::provisioning::IdentityKind,
    role: String,
    accepted: Option<Arc<serde_json::Value>>,
}

struct Session {
    id: Arc<str>,
    view: Arc<crate::session_control::SessionProjection>,
    tenant: String,
    source: Option<String>,
    reconnect_deadline: Option<i64>,
    original: HashMap<String, Member>,
    identities: HashSet<String>,
    generation: Generation,
    enrollment: OnceLock<Generation>,
}

impl Session {
    fn permits(&self, actor: &Actor, original: &RuntimeReplacement) -> bool {
        actor.identity_id == original.owner
            && self.view.session.conversation_id == original.conversation
            && self.tenant == original.tenant
            && self.view.initiator_identity == original.initiator
            && self
                .source
                .as_deref()
                .is_some_and(|identity| actor.permits_recipient(identity))
            && self.identities.contains(&original.retained_owner)
            && self
                .original
                .get(&original.participant)
                .is_some_and(|member| {
                    member.active
                        && member.identity == original.owner
                        && member.epoch == original.epoch
                        && (original.target.is_none() || member.present_role.is_some())
                })
    }
}

#[derive(Default)]
struct Directory {
    sessions: HashMap<Arc<str>, Session>,
    /// Only reverse edges of currently installed, bounded Sessions.
    dependents: HashMap<Key, BTreeSet<Arc<str>>>,
    suspended: Suspended,
}

#[derive(Default)]
pub(crate) struct Index(OnceLock<Installed>);

struct Installed {
    // A later joined handle cannot raise the original installation bound.
    limits: Limits,
    directory: RwLock<Directory>,
    runtime: String,
}

/// A pending ticket ceases to match if a later writer replaces it.
pub(crate) struct Ticket {
    membership: bool,
}
pub(crate) type Suspended = HashMap<String, Arc<Ticket>>;

impl Index {
    /// None means no active projection. Historical SQL must positively prove
    /// a terminal Session before authorizing any such original.
    pub(crate) fn permit(
        &self,
        actor: &Actor,
        original: &RuntimeReplacement,
    ) -> Result<Option<Generation>> {
        self.resolve(&original.session, |session| {
            session.permits(actor, original)
        })
    }

    /// A new move needs two distinct, present original members. The owner
    /// supplies the two sealed media origins, not participant names asserted by
    /// the wire command. Historical Session grants cannot start a new move.
    pub(crate) fn controller(
        &self,
        actor: &Actor,
        pair: &crate::RuntimeController,
    ) -> Result<Generation> {
        self.resolve(pair.source.session_id(), |session| {
            let present = |origin: &crate::NativeMediaOrigin, identity: &str| {
                session
                    .original
                    .get(origin.participant_id())
                    .is_some_and(|member| {
                        member.active
                            && member.present_role.is_some()
                            && member.identity == identity
                            && member.epoch == origin.membership_epoch()
                    })
            };
            session.tenant == pair.tenant
                && session.view.session.conversation_id == pair.source.conversation_id()
                && session.view.initiator_identity == pair.initiator
                && session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
                && present(&pair.source, &actor.identity_id)
                && present(&pair.retained, &pair.retained_owner)
        })?
        .ok_or_else(Error::forbidden)
    }

    pub(crate) fn installed(&self) -> bool {
        self.0.get().is_some()
    }

    pub(crate) fn enrollment(
        &self,
        conversation: &str,
        sid: &str,
        participant: &str,
        epoch: u64,
        count: usize,
    ) -> Result<Generation> {
        self.inspect(sid, |session| {
            if session.view.session.conversation_id != conversation
                || !session
                    .original
                    .get(participant)
                    .is_some_and(|m| m.active && m.epoch == epoch && m.enrolled == count)
            {
                return Err(Error::forbidden());
            }
            Ok(session.enrollment.get_or_init(Generation::default).clone())
        })?
        .ok_or_else(Error::forbidden)
    }

    fn resolve(
        &self,
        session_id: &str,
        permitted: impl FnOnce(&Session) -> bool,
    ) -> Result<Option<Generation>> {
        self.inspect(session_id, |session| {
            permitted(session)
                .then(|| session.generation.clone())
                .ok_or_else(Error::forbidden)
        })
    }

    fn inspect<T>(
        &self,
        session_id: &str,
        read: impl FnOnce(&Session) -> Result<T>,
    ) -> Result<Option<T>> {
        let index = self
            .0
            .get()
            .ok_or_else(|| Error::new("authority-busy", "Session membership has not loaded"))?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        if directory.suspended.contains_key(session_id) {
            return Err(Error::new(
                "authority-busy",
                "Session membership is changing",
            ));
        }
        let Some(session) = directory.sessions.get(session_id) else {
            return Ok(None);
        };
        if !session.generation.current() {
            return Err(Error::forbidden());
        }
        read(session).map(Some)
    }
}

impl Store {
    /// Called after recovery and before command admission. The immediate
    /// transaction excludes a concurrent first install or unobserved commit.
    pub fn load_runtime_memberships(&self) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = &owner.memberships;
        if index.0.get().is_some() {
            return Ok(());
        }
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        if index.0.get().is_none() {
            let directory = load::all(&tx, self.limits(), self.runtime_epoch())?;
            if !owner.current() {
                return Err(Error::forbidden());
            }
            index
                .0
                .set(Installed {
                    limits: self.limits().clone(),
                    directory: RwLock::new(directory),
                    runtime: self.runtime_epoch().to_owned(),
                })
                .map_err(|_| Error::storage())?;
        }
        tx.rollback().map_err(|_| Error::storage())
    }
}

impl Store {
    /// The normal overflow seed already includes active Sessions. Check
    /// only unindexed or changing owners for a missed terminal fact. Missing
    /// membership alone is never evidence of a closed Session.
    pub fn retain_unindexed_sessions(&self, ids: &mut Vec<String>) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let Some(index) = owner.memberships.0.get() else {
            return Ok(());
        };
        let state = index.directory.read().map_err(|_| Error::storage())?;
        ids.retain(|id| {
            !state
                .sessions
                .get(id.as_str())
                .is_some_and(|s| s.generation.current())
        });
        Ok(())
    }
}
