//! One bounded original-audience index per installation. Its startup read and
//! refreshes run on the owning writer. The hot path holds no SQLite handle.
pub(crate) mod adapters;
pub(crate) mod topology;
pub use topology::{
    CancelledConsultation, ConfirmedControl, ConfirmedHandoff, ConfirmedTopology,
    MovementPublication,
};
mod assistant;
pub(crate) mod releases;
pub use assistant::{AssistantGroup, AssistantJoin, SessionSources};
mod controller;
mod controls;
mod ending;
pub use controller::RuntimeControllerMembership;
pub(crate) use ending::EndScope;
mod load;
pub use load::{RuntimeCodecPolicy, RuntimeRoster, RuntimeRosterMember};
mod bindings;
pub(crate) use bindings::RouteClaim;
mod invitation_source;
pub(crate) mod journal_audience;
mod offer;
mod routed;
mod selection;
mod settling;
mod snapshots;
mod terminal_records;
pub(crate) use invitation_source::invitation;
pub use invitation_source::RuntimeInvitation;
#[cfg(test)]
pub(crate) use offer::NativeMember;
pub(crate) use offer::{Access, ConnectionScope};
mod presence;
pub use presence::{Reading, RuntimeTelephoneRole};
mod writer;
pub(crate) use presence::{rights::data as data_permitted, Presence, RoleGrant};
use writer::Refresh;

use crate::media_authorization::established::Key;
use crate::{Actor, RuntimeReplacement, Store};
use connect_protocol::{Error, Limits, Result};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, OnceLock, RwLock};
mod generation;
pub(crate) use generation::{Generation, Withdrawals};

struct Member {
    invitation: Option<Arc<RuntimeInvitation>>,
    session_role: String,
    presence: OnceLock<Arc<Presence>>,
    assistant: OnceLock<Arc<AssistantJoin>>,
    left: bool,
    invited: bool,
    identity: String,
    epoch: u64,
    active: bool,
    // One indexed count from the same authoritative Session read. A
    // Session-only role projection cannot hide an older adapter.
    enrolled: usize,
    /// An invited or departed member can still recover an owned operation.
    /// Only present Session members can bind a new target.
    present_role: Option<String>,
    affected_by_end: bool,
    kind: connect_protocol::provisioning::IdentityKind,
    role: String,
    accepted: Option<Arc<serde_json::Value>>,
}

/// What the conversation's owner still does for a roster that it published.
/// Only a finished activation starts this again. Any other publication keeps it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Owner {
    /// It watches for the change that retires this generation.
    Watching,
    /// Provisioning retired this generation. Only the owner can answer until
    /// it has published the next one.
    Publishing,
    /// It could not publish and has stopped watching. A retired generation is
    /// final now, whatever else changes.
    GaveUp,
}

struct Session {
    closing_hosts: std::sync::atomic::AtomicBool,
    codec_policy: Option<Arc<RuntimeCodecPolicy>>,
    counterpart: String,
    id: Arc<str>,
    view: Arc<crate::session_control::SessionProjection>,
    tenant: String,
    source: Option<String>,
    reconnect_deadline: Option<i64>,
    original: HashMap<String, Member>,
    identities: HashSet<String>,
    generation: Generation,
    owner: Owner,
    // Only for operation.get. A status reader cannot authorize a new move.
    status_reads: OnceLock<Generation>,
    controls: OnceLock<Generation>,
    connection_ends: OnceLock<Generation>,
    // Only for a public connection.offer until it is ready.
    offers: OnceLock<Generation>,
    enrollment: OnceLock<Generation>,
    /// The exact people present. A role or topology change keeps it.
    audience: OnceLock<Generation>,
    /// Who is silent although the roster still names them: everybody (`None`)
    /// or one appearance. Their end or leave is admitted and not recorded yet.
    silent: BTreeMap<Option<String>, u64>,
}

impl Session {
    /// The original may be read after the Conversation has joined. This
    /// never permits a new move, a target offer or use of an old binding.
    fn replacement_history(&self) -> bool {
        let session = &self.view.session;
        if !matches!(
            session.state.as_str(),
            "ended" | "cancelled" | "rejected" | "failed"
        ) {
            return self.view.is_open();
        }
        // A published terminal roster can predate the final close receipt.
        // A pending join or a lost owner cannot establish that receipt.
        self.view.authority.as_ref().is_none_or(|weak| {
            weak.upgrade().is_some_and(|host| {
                match host.conversation_close(&session.conversation_id) {
                    Ok(None) => true,
                    Ok(Some(crate::RuntimeConversationClose::Closed {
                        sequence, event, ..
                    })) => sequence > 0 && event.conversation_id == session.conversation_id,
                    _ => false,
                }
            })
        })
    }

    fn permits(&self, actor: &Actor, original: &RuntimeReplacement) -> bool {
        actor.identity_id == original.owner
            && original.owner != original.retained_owner
            && original.source != original.retained
            && original
                .candidate
                .as_ref()
                .is_none_or(|id| id != &original.source && id != &original.retained)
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
                        && if original.target.is_some() {
                            member.present_role.is_some() && self.movement_active()
                        } else {
                            self.replacement_history()
                        }
                })
    }
}

#[derive(Default)]
struct Directory {
    /// Unsettled provider effects by Conversation, Session and original delivery.
    providers: BTreeSet<(String, String, String)>,
    records: std::collections::BTreeMap<String, Arc<terminal_records::Pending>>,
    bindings: bindings::Bindings,
    sessions: HashMap<Arc<str>, Session>,
    /// How many of `sessions` have not ended. Only these count against the
    /// Session limit: the roster of an ended Session holds no place.
    open: u64,
    /// Only reverse edges of currently installed, bounded Sessions.
    dependents: HashMap<Key, BTreeSet<Arc<str>>>,
    suspended: Suspended,
}

#[derive(Default)]
pub(crate) struct Index(OnceLock<Installed>, routed::Routed, topology::Publication);

struct Installed {
    owner: std::sync::Weak<crate::InstallationOwnership>,
    standalone_retention: RwLock<connect_protocol::record_retention::Policy>,
    // A later joined handle cannot raise the original installation bound.
    limits: Limits,
    directory: RwLock<Directory>,
    /// The next roster publication is lost, as after a storage fault.
    #[cfg(any(test, feature = "test-support"))]
    lose_next: std::sync::atomic::AtomicBool,
}

/// A pending ticket ceases to match if a later writer replaces it.
pub(crate) struct Ticket {
    refresh: Refresh,
    /// A provisioning key changed, so the conversation owner publishes next.
    awaits_owner: bool,
    /// The commit may add or retire a connection on the older path.
    enrolls: bool,
    movement: OnceLock<Box<writer::CommittedRoles>>,
    settled: OnceLock<Generation>,
}
pub(crate) type Suspended = HashMap<String, Arc<Ticket>>;

impl Index {
    /// None means no installed projection. Absence never proves closure.
    pub(crate) fn permit_status(
        &self,
        actor: &Actor,
        original: &RuntimeReplacement,
    ) -> Result<Option<Generation>> {
        self.status_read(&original.session, |session| {
            session.permits(actor, original)
        })
    }

    pub(crate) fn permit(
        &self,
        actor: &Actor,
        original: &RuntimeReplacement,
    ) -> Result<Option<Generation>> {
        self.resolve(&original.session, |session| {
            session.permits(actor, original)
        })
    }

    /// Whether this exact present member currently has the observer role.
    pub(crate) fn observes(&self, sid: &str, participant: &str, epoch: u64) -> Result<bool> {
        self.inspect(sid, |session| {
            let member = session
                .original
                .get(participant)
                .filter(|m| m.active && m.epoch == epoch)
                .ok_or_else(Error::forbidden)?;
            Ok(member.present_role.as_deref() == Some("observer"))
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
            if !session.view.is_open()
                || session.view.session.conversation_id != conversation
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
        self.inspect_for(session_id, false, read)
    }

    /// Read the last published roster even if the conversation has retired it
    /// since. It shows who was in the call, and it is never a permission.
    fn inspect_last<T>(
        &self,
        session_id: &str,
        read: impl FnOnce(&Session) -> Result<T>,
    ) -> Result<Option<T>> {
        crate::authority_facts::used_process_state();
        let busy = |detail| Error::new("authority-busy", detail);
        let index = self
            .0
            .get()
            .ok_or_else(|| busy("Session membership has not loaded"))?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        if directory.suspended.contains_key(session_id) {
            return Err(busy("Session membership is changing"));
        }
        directory.sessions.get(session_id).map(read).transpose()
    }

    fn inspect_for<T>(
        &self,
        session_id: &str,
        control: bool,
        read: impl FnOnce(&Session) -> Result<T>,
    ) -> Result<Option<T>> {
        crate::authority_facts::used_process_state();
        let index = self
            .0
            .get()
            .ok_or_else(|| Error::new("authority-busy", "Session membership has not loaded"))?;
        let directory = index.directory.read().map_err(|_| Error::storage())?;
        // A live connection uses the exact authorized audience. A public
        // appearance refresh changes only the reported Session snapshot.
        let pending = directory.suspended.get(session_id);
        let observing = control && pending.is_some_and(|t| t.refresh == Refresh::Observation);
        if let Some(ticket) = pending.filter(|_| !observing) {
            crate::installation_ownership::native_work_membership(|| {
                Some(ticket.settled.get_or_init(Generation::default).clone())
            });
            return Err(Error::new(
                "authority-busy",
                crate::events::admission::MEMBERSHIP,
            ));
        }
        let session = directory.sessions.get(session_id);
        self.observe_event_source(session_id, session, index.limits.sessions)?;
        let Some(session) = session else {
            return Ok(None);
        };
        if !observing && !session.generation.current() {
            // What the retired roster already refuses, a removed member
            // included, is final. Anything else waits for the next roster.
            return match read(session) {
                Err(refused) if refused.code == "forbidden" => Err(refused),
                _ => Err(session.retired()),
            };
        }
        read(session).map(Some)
    }
}

#[cfg(test)]
impl Store {
    /// Both sources a restart reads: the scan of this Store's own migrated
    /// rows, and the calls its installed owner journaled.
    pub(crate) fn restart_obligations(&self) -> Vec<String> {
        let mut pending = assistant::restore_providers(&self.connection().unwrap(), 16).unwrap();
        if let Some(bound) = self.require_runtime_owner().unwrap().session_writer.get() {
            pending.extend(bound.private_executions.initial_releases().unwrap());
        }
        pending.into_iter().map(|(_, _, key)| key).collect()
    }
}

impl Store {
    /// Reserve the per-installation media projection before journal replay.
    pub fn load_runtime_memberships(&self) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if owner.memberships.installed() {
            return Ok(());
        }
        let c = self.connection()?;
        let retention = terminal_records::policy(&c)?;
        let providers = assistant::restore_providers(&c, self.limits().operation_receipts)?;
        owner.memberships.0.get_or_init(|| Installed {
            owner: Arc::downgrade(&owner),
            standalone_retention: RwLock::new(retention),
            limits: self.limits().clone(),
            #[cfg(any(test, feature = "test-support"))]
            lose_next: Default::default(),
            directory: RwLock::new(Directory {
                providers,
                ..Default::default()
            }),
        });
        if let Some(bound) = owner.session_writer.get() {
            self.restore_voice_releases(&bound.voice)?;
        }
        Ok(())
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

pub(crate) fn conversation_sessions(c: &rusqlite::Connection, cid: &str) -> Result<Vec<String>> {
    let Some(owner) = crate::authority_facts::active_owner(c) else {
        return Ok(Vec::new());
    };
    let Some(index) = owner.memberships.0.get() else {
        return Ok(Vec::new());
    };
    let entries = index.directory.read().map_err(|_| Error::storage())?;
    Ok(entries
        .dependents
        .get(&Key::new("conversation", cid, None))
        .into_iter()
        .flatten()
        .map(|id| id.to_string())
        .collect())
}

impl Member {
    /// Only a pending appearance owns the original invitation. An accepted
    /// target keeps the same evidence for routing without being invited again.
    fn pending_id(&self) -> Option<&str> {
        self.invitation
            .as_ref()
            .filter(|_| self.invited)
            .map(|source| source.record_id.as_str())
    }
}
