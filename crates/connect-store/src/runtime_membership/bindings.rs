//! A socket is an observation owned by this process. Physical identities,
//! accepted epochs and the one-video-binding rule never live in SQLite.
use super::*;
use connect_protocol::Session as RoutedSession;

struct Binding {
    sid: String,
    participant: String,
    identity: String,
    epoch: u64,
}
#[derive(Default)]
pub(super) struct Bindings {
    sockets: HashMap<String, Binding>,
    routes: HashMap<String, String>,
    #[cfg(feature = "test-support")]
    observations: Option<tokio::sync::watch::Sender<SocketObservations>>,
}

// Fixture-local evidence, keyed by the physical connection. Retain the
// original Session, authenticated subject and whether that socket is live.
// Observers arm before opening any sockets, so absence never proves release.
#[cfg(feature = "test-support")]
type SocketObservations = HashMap<String, (String, String, bool)>;

#[cfg(feature = "test-support")]
impl Store {
    pub fn session_socket_trace_for_test(
        &self,
    ) -> Result<tokio::sync::watch::Receiver<SocketObservations>> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let bindings = &mut entries.bindings;
        if let Some(trace) = &bindings.observations {
            return Ok(trace.subscribe());
        }
        if !bindings.sockets.is_empty() {
            return Err(Error::storage());
        }
        let (sender, receiver) = tokio::sync::watch::channel(HashMap::new());
        bindings.observations = Some(sender);
        Ok(receiver)
    }

    pub fn runtime_session_count_for_test(&self) -> Result<usize> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        Ok(entries.sessions.len())
    }
}

impl Bindings {
    #[cfg(feature = "test-support")]
    fn observe_removals(&self) {
        if let Some(trace) = &self.observations {
            trace.send_if_modified(|observations| {
                let mut removed = false;
                for (connection, (_, _, live)) in observations {
                    if *live && !self.sockets.contains_key(connection) {
                        *live = false;
                        removed = true;
                    }
                }
                removed
            });
        }
    }

    pub(super) fn retire(&mut self, sid: &str) {
        self.sockets.retain(|_, b| b.sid != sid);
        #[cfg(feature = "test-support")]
        self.observe_removals();
        self.routes.remove(sid);
    }

    pub(super) fn reconcile(&mut self, next: &Session) {
        if !next.attachable() {
            if next.view.session.state != "invited" {
                self.retire(&next.id);
            }
            return;
        }
        self.sockets.retain(|_, b| {
            b.sid != next.id.as_ref()
                || next.original.get(&b.participant).is_some_and(|m| {
                    m.active
                        && m.present_role.is_some()
                        && m.epoch == b.epoch
                        && m.identity == b.identity
                })
        });
        #[cfg(feature = "test-support")]
        self.observe_removals();
    }

    fn connected(&self, sid: &str) -> bool {
        self.sockets.values().any(|b| b.sid == sid)
    }
}

impl Session {
    fn attachable(&self) -> bool {
        self.view.is_open()
            && matches!(
                self.view.session.state.as_str(),
                "accepted" | "ready" | "active"
            )
    }
    fn routed(&self, connected: bool) -> RoutedSession {
        let v = &self.view.session;
        RoutedSession {
            id: v.id.clone(),
            conversation_id: v.conversation_id.clone(),
            initiator_id: self.view.initiator_identity.clone(),
            participant_id: self.counterpart.clone(),
            state: if connected && v.state == "accepted" {
                "ready".into()
            } else {
                v.state.clone()
            },
            media: v.media.clone(),
            created_at: v.created_at,
            updated_at: v.updated_at,
            ended_reason: v.ended_reason.clone(),
        }
    }
}

impl Directory {
    fn attached(&self, sid: &str) -> Result<&Session> {
        let live = self.sessions.get(sid).ok_or_else(Error::forbidden)?;
        if self.suspended.contains_key(sid) || !live.generation.current() {
            return Err(Error::forbidden());
        }
        Ok(live)
    }
}

impl Index {
    pub(crate) fn routed_session(&self, sid: &str) -> Result<RoutedSession> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        Ok(entries
            .attached(sid)?
            .routed(entries.bindings.connected(sid)))
    }

    pub(crate) fn register_route(&self, sid: &str, credential: &str) -> Result<()> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let live = entries.attached(sid)?;
        if !live.attachable() && live.view.session.state != "invited" {
            return Err(Error::forbidden());
        }
        entries
            .bindings
            .routes
            .insert(sid.into(), credential.into());
        Ok(())
    }

    pub(crate) fn route_credential(&self, sid: &str) -> Result<String> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        entries.attached(sid)?;
        entries
            .bindings
            .routes
            .get(sid)
            .cloned()
            .ok_or_else(Error::forbidden)
    }

    /// A writer can suspend a live projection while applying an observation.
    /// Wait for that exact ticket. Suspension is not an observed terminal fact.
    pub(crate) fn projection_lifetime(&self, sid: &str) -> Result<Option<(Generation, bool)>> {
        let index = self.0.get().ok_or_else(Error::storage)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        if let Some(ticket) = entries.suspended.get(sid) {
            return Ok(Some((
                ticket.settled.get_or_init(Generation::default).clone(),
                true,
            )));
        }
        Ok(entries
            .sessions
            .get(sid)
            .filter(|live| live.generation.current() && live.attachable())
            .map(|live| (live.generation.clone(), false)))
    }

    pub(crate) fn terminal_bindings(&self, ids: &[String]) -> Result<Vec<String>> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        Ok(ids
            .iter()
            .filter(|id| !entries.attached(id).is_ok_and(Session::attachable))
            .cloned()
            .collect())
    }

    pub(crate) fn bind_socket(
        &self,
        sid: &str,
        connection: &str,
        member: &connect_protocol::membership::MemberView,
        #[cfg(feature = "test-support")] subject: &str,
    ) -> Result<RoutedSession> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let live = entries.attached(sid)?;
        if !live.attachable()
            || live.view.session.conversation_id != member.conversation_id
            || !live.original.get(&member.participant_id).is_some_and(|m| {
                m.active
                    && m.present_role.is_some()
                    && m.identity == member.identity_id
                    && m.epoch == member.membership_epoch
            })
        {
            return Err(Error::forbidden());
        }
        if let Some(old) = entries.bindings.sockets.get(connection) {
            if old.sid == sid
                && old.identity == member.identity_id
                && old.epoch == member.membership_epoch
                && old.participant == member.participant_id
            {
                return Ok(live.routed(true));
            }
            return Err(Error::forbidden());
        }
        if entries.bindings.sockets.len() >= index.limits.connections {
            return Err(load::capacity());
        }
        if live.view.session.media.iter().any(|kind| kind == "video")
            && entries
                .bindings
                .sockets
                .values()
                .any(|b| b.sid == sid && b.identity == member.identity_id)
        {
            return Err(Error::new(
                "video-participant-already-connected",
                "The video participant already has an active connection",
            ));
        }
        let current = live.routed(true);
        entries.bindings.sockets.insert(
            connection.into(),
            Binding {
                sid: sid.into(),
                participant: member.participant_id.clone(),
                identity: member.identity_id.clone(),
                epoch: member.membership_epoch,
            },
        );
        #[cfg(feature = "test-support")]
        if let Some(trace) = &entries.bindings.observations {
            trace.send_modify(|observations| {
                observations.insert(connection.into(), (sid.into(), subject.into(), true));
            });
        }
        Ok(current)
    }

    pub(crate) fn unbind_socket(&self, connection: &str) -> Result<Option<RoutedSession>> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let Some(binding) = entries.bindings.sockets.remove(connection) else {
            return Ok(None);
        };
        #[cfg(feature = "test-support")]
        entries.bindings.observe_removals();
        Ok(entries
            .attached(&binding.sid)
            .ok()
            .map(|s| s.routed(entries.bindings.connected(&binding.sid))))
    }
}
