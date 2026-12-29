//! A socket is an observation owned by this process. Physical identities,
//! accepted epochs and the one-video-binding rule never live in SQLite.
use super::*;
use connect_protocol::{
    session_control::{Action, Request},
    Session as RoutedSession,
};

// One route owns one logical termination. Its issuer and command are immutable
// once selected. They are inputs to normal command admission, never a grant.
struct Route {
    credential: String,
    end: Option<Box<Request>>,
    // One admission at a time decides a call's name. A repeat that arrives
    // meanwhile is told to come back and never starts a second decision.
    admitting: bool,
}

/// Select the owner's shutdown obligation before issuing a routed command.
/// A public Session.End reason never enters this path. The admitted End (or
/// invitation cancellation) still owns the fence, join and terminal receipt.
fn select_shutdown(state: &str, reconnecting: bool, correlated: bool) -> Result<()> {
    use connect_orchestration::typed::{
        connection_selection::{Event, GuardValues},
        presence::{grace, Engagement, GraceChange},
    };
    let from = match state {
        "invited" => Engagement::Inviting,
        "accepted" | "ready" => Engagement::Negotiating,
        "active" if reconnecting => Engagement::Grace,
        "active" => Engagement::Active,
        _ => return Err(Error::storage()),
    };
    let facts = GuardValues {
        event_custody_matches_fact_custody: correlated,
        ..Default::default()
    };
    match grace(from, Event::Shutdown, &facts) {
        Ok(GraceChange::FenceAndJoin) => Ok(()),
        _ => Err(Error::storage()),
    }
}

/// What a call's name already stands for when it is claimed.
pub(crate) enum RouteClaim {
    /// Nothing yet. The caller now holds the name and one place.
    Reserved,
    /// The same call was admitted before. Nothing more is to be written.
    Admitted(RoutedSession),
}

struct Binding {
    sid: String,
    participant: String,
    identity: String,
    epoch: u64,
}
#[derive(Default)]
pub(super) struct Bindings {
    sockets: HashMap<String, Binding>,
    routes: HashMap<String, Route>,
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
        // A withdrawn roster or a physical disconnect is not a terminal receipt.
    }

    pub(super) fn reconcile(&mut self, next: &Session) {
        if terminal(&next.view.session.state) {
            self.routes.remove(next.id.as_ref());
        }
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

    /// Reserve the shutdown obligation before the invitation can commit.
    /// This reserves capacity only. The Session owner still decides admission.
    /// The name is the Session's: a repeated call finds what the first made.
    pub(crate) fn claim_route(&self, sid: &str, credential: &str) -> Result<RouteClaim> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let known = entries.sessions.contains_key(sid);
        if entries.suspended.contains_key(sid) {
            // A writer is applying an observation to this very Session.
            return Err(Error::new("authority-busy", "The call is being updated"));
        }
        if known {
            let live = entries.attached(sid)?;
            let session = live.routed(entries.bindings.connected(sid));
            if terminal(&session.state) {
                return Err(Error::new("gone", "The call has ended"));
            }
            // Without its route this is not a call this server admitted and
            // still holds, whatever its name.
            let route = entries
                .bindings
                .routes
                .get(sid)
                .filter(|route| route.credential == credential)
                .ok_or_else(Error::forbidden)?;
            if route.admitting {
                return Err(Error::new("authority-busy", "The call is being admitted"));
            }
            if !matches!(session.state.as_str(), "accepted" | "ready" | "active") {
                return Err(Error::forbidden());
            }
            return Ok(RouteClaim::Admitted(session));
        }
        if let Some(route) = entries.bindings.routes.get_mut(sid) {
            if route.credential != credential {
                return Err(Error::forbidden());
            }
            if std::mem::replace(&mut route.admitting, true) {
                return Err(Error::new("authority-busy", "The call is being admitted"));
            }
            return Ok(RouteClaim::Reserved);
        }
        if entries.bindings.routes.len() as u64 >= index.limits.sessions {
            return Err(load::capacity());
        }
        entries.bindings.routes.insert(
            sid.into(),
            Route {
                credential: credential.into(),
                end: None,
                admitting: true,
            },
        );
        Ok(RouteClaim::Reserved)
    }

    /// The admission returned. A refusal gives the place back; a published
    /// Session keeps its route until its terminal fact, even without a socket.
    pub(crate) fn settle_route(&self, sid: &str) -> Result<()> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        if !entries.sessions.contains_key(sid) && !entries.suspended.contains_key(sid) {
            entries.bindings.routes.remove(sid);
        } else if let Some(route) = entries.bindings.routes.get_mut(sid) {
            route.admitting = false;
        }
        Ok(())
    }

    // Select the action and revision under the same directory turn. Release
    // the lock before the command owner revalidates the original credential.
    pub(crate) fn routed_end(&self, sid: &str, reason: &str) -> Result<Option<(String, Request)>> {
        let index = self.0.get().ok_or_else(Error::forbidden)?;
        let mut entries = index.directory.write().map_err(|_| Error::storage())?;
        let session = entries.attached(sid)?;
        let reconnecting = session.reconnect_deadline.is_some();
        let view = session.view.clone();
        let correlated = session.id.as_ref() == sid && view.session.id == sid;
        if terminal(&view.session.state) {
            return Ok(None);
        }
        let route = entries
            .bindings
            .routes
            .get_mut(sid)
            .ok_or_else(Error::forbidden)?;
        // The live installation and route are both keyed by the same
        // immutable Session ID under this lock. A retry must keep the first
        // original, including a leg end which won a race with shutdown.
        if route.end.is_none() && reason == "server-shutdown" {
            select_shutdown(&view.session.state, reconnecting, correlated)?;
        }
        let request = route.end.get_or_insert_with(|| {
            Box::new(Request {
                operation_id: format!("route-end-{sid}"),
                conversation_id: view.session.conversation_id.clone(),
                session_id: sid.into(),
                by_participant: None,
                expected_revision: Some(view.session.topology_revision),
                action: if view.session.state == "invited" {
                    Action::Cancel {
                        reason_code: 0,
                        reason: reason.into(),
                    }
                } else {
                    Action::End {
                        reason_code: 0,
                        reason: reason.into(),
                    }
                },
            })
        });
        Ok(Some((route.credential.clone(), request.as_ref().clone())))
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

fn terminal(state: &str) -> bool {
    matches!(state, "ended" | "rejected" | "cancelled" | "failed")
}

impl Store {
    /// A vanished socket, revoked issuer or unavailable roster proves nothing
    /// about settlement. Only a confirmed terminal Session clears an End.
    #[doc(hidden)]
    pub fn routed_inbound_terminal(&self, sid: &str) -> Result<bool> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        Ok(terminal(&entries.attached(sid)?.view.session.state))
    }

    /// Called after the listener has joined all admission and End workers.
    /// Includes refused admission rollback, which has no physical binding.
    #[doc(hidden)]
    pub fn require_routed_inbound_drain(&self) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        let index = owner.memberships.0.get().ok_or_else(Error::storage)?;
        let entries = index.directory.read().map_err(|_| Error::storage())?;
        if !entries.bindings.routes.is_empty() {
            return Err(Error::new(
                "incomplete-drain",
                "Routed Sessions remain unsettled",
            ));
        }
        Ok(())
    }
}

#[test]
fn route_capacity_is_reserved_before_admission_and_a_refusal_releases_only_its_own_slot() {
    let dir = tempfile::tempdir().unwrap();
    let mut limits = connect_protocol::Limits::default();
    limits.sessions = 1;
    let store = Store::initialize(&dir.path().join("reserved.sqlite3"), limits).unwrap();
    store.load_runtime_memberships().unwrap();
    let owner = store.require_runtime_owner().unwrap();
    let claim = |sid: &str, credential: &str| {
        owner
            .memberships
            .claim_route(sid, credential)
            .map(|claim| matches!(claim, RouteClaim::Reserved))
            .map_err(|error| error.code)
    };
    assert_eq!(claim("first", "issuer"), Ok(true));
    // The same call again while it is decided: no second decision, and a
    // different credential never takes over a name.
    assert_eq!(claim("first", "issuer"), Err("authority-busy".into()));
    assert_eq!(claim("first", "replacement"), Err("forbidden".into()));
    assert_eq!(claim("second", "other"), Err("capacity-exceeded".into()));
    owner.memberships.settle_route("second").unwrap();
    assert_eq!(
        store.require_routed_inbound_drain().unwrap_err().code,
        "incomplete-drain"
    );
    owner.memberships.settle_route("first").unwrap();
    store.require_routed_inbound_drain().unwrap();
    assert_eq!(claim("second", "other"), Ok(true));
    owner.memberships.settle_route("second").unwrap();
    // A refused call left nothing, so its name can be decided again.
    assert_eq!(claim("first", "issuer"), Ok(true));
    owner.memberships.settle_route("first").unwrap();
    store.require_routed_inbound_drain().unwrap();
}

#[test]
fn routed_shutdown_requires_a_live_correlated_engagement() {
    for (state, reconnecting) in [
        ("invited", false),
        ("accepted", false),
        ("ready", false),
        ("active", false),
        ("active", true),
    ] {
        select_shutdown(state, reconnecting, true).unwrap();
        assert!(select_shutdown(state, reconnecting, false).is_err());
    }
    for state in ["ended", "cancelled", "failed", "rejected", "reserved"] {
        assert!(select_shutdown(state, false, true).is_err());
    }
}
