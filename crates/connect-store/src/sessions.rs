use crate::{Actor, Store};
pub(crate) mod commands;
use connect_protocol::session_control::{Action, Request};
use connect_protocol::{Error, Result, Session};
use rusqlite::Connection;

#[derive(Clone, Debug, PartialEq, Eq)]
/// Resolved assistant route for one authorized durable Session.
pub struct VapiSessionRoute {
    /// Durable parent conversation.
    pub conversation_id: String,
    /// Durable bounded session.
    pub session_id: String,
    /// Invited assistant identity.
    pub assistant_identity_id: String,
    /// Provider assistant identifier retained server-side.
    pub assistant_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Result of admitting one explicitly routed inbound SIP/WebRTC leg.
pub struct RoutedInboundSession {
    /// Newly created accepted Session in the configured conversation.
    pub session: Session,
    /// Credential whose current authority admitted the leg.
    pub credential_id: String,
    /// Identity represented by that configured credential.
    pub caller_identity_id: String,
}

pub(crate) fn get(c: &Connection, conversation_id: &str, session_id: &str) -> Result<Session> {
    let session = get_by_id(c, session_id)?;
    if session.conversation_id != conversation_id {
        return Err(Error::forbidden());
    }
    Ok(session)
}

impl Store {
    /// Revalidate an administrator-selected credential and accepted Session
    /// before an authenticated transport leg joins that exact Session.
    pub fn admit_configured_session(
        &self,
        route_credential_id: &str,
        conversation_id: &str,
        assistant_identity_id: &str,
        session_id: &str,
    ) -> Result<RoutedInboundSession> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let actor = crate::identity::actor_from_connection(tx, route_credential_id)?;
            let session = authorize_binding(tx, &actor, session_id)?;
            if session.conversation_id != conversation_id
                || session.participant_id != assistant_identity_id
                || !actor.permits_recipient(assistant_identity_id)
                || (actor.identity_id != session.initiator_id
                    && actor.identity_id != session.participant_id)
            {
                return Err(Error::forbidden());
            }
            // A left or re-admitted assistant cannot accept a transport leg
            // for the previous appearance, even if the caller is still present.
            let counterpart =
                crate::audience::member(tx, assistant_identity_id, conversation_id, true)?;
            let current = crate::runtime_membership::adapters::require(
                tx,
                session_id,
                &counterpart.participant_id,
                counterpart.membership_epoch,
            )?;
            if current.identity != assistant_identity_id {
                return Err(Error::forbidden());
            }
            if session.media != ["audio"] {
                return Err(Error::new(
                    "unsupported-media-profile",
                    "The configured SIP or legacy browser route supports audio only",
                ));
            }
            Ok(RoutedInboundSession {
                session,
                credential_id: actor.credential_id,
                caller_identity_id: actor.identity_id,
            })
        })
    }

    /// Admit one unauthenticated SIP/WebRTC connection through an explicit
    /// administrator-configured route. The route credential remains the
    /// authority; signaling metadata and caller ID never select an identity or
    /// conversation.
    pub fn admit_routed_inbound_session(
        &self,
        route_credential_id: &str,
        conversation_id: &str,
        assistant_identity_id: &str,
    ) -> Result<RoutedInboundSession> {
        let (actor, assistant) = {
            let c = self.connection()?;
            crate::authority_facts::steady(&c, |tx| {
                let actor = crate::identity::actor_from_connection(tx, route_credential_id)?;
                actor.require("session_invite")?;
                let room =
                    crate::conversations::authorized_conversation(tx, &actor, conversation_id)?;
                if room.closed
                    || !room
                        .participants
                        .iter()
                        .any(|id| id == assistant_identity_id)
                    || !actor.permits_recipient(assistant_identity_id)
                {
                    return Err(Error::forbidden());
                }
                let assistant = self.routed_assistant(
                    tx,
                    conversation_id,
                    assistant_identity_id,
                    &actor.identity_id,
                )?;
                assistant.require("session.accept")?;
                if !assistant.permits_recipient(&actor.identity_id) {
                    return Err(Error::forbidden());
                }
                Ok((actor, assistant))
            })?
        };
        let sid = uuid::Uuid::new_v4().to_string();
        let command = |prefix: &str, action| Request {
            operation_id: format!("{prefix}-{sid}"),
            conversation_id: conversation_id.into(),
            session_id: sid.clone(),
            by_participant: None,
            expected_revision: matches!(action, Action::Accept { .. }).then_some(0),
            action,
        };
        let caps = serde_json::json!({"audio":["opus","g.711-mu","g.711-a"]});
        self.run_routed_session_command(
            route_credential_id,
            command(
                "route-invite",
                Action::Invite {
                    participants: vec![assistant_identity_id.into()],
                    medium: "voice".into(),
                    intent: "incoming-call".into(),
                    capabilities: caps.clone(),
                },
            ),
        )?;
        self.require_runtime_owner()?
            .memberships
            .register_route(&sid, route_credential_id)?;
        if let Err(error) = self.run_routed_session_command(
            &assistant.credential_id,
            command("route-accept", Action::Accept { capabilities: caps }),
        ) {
            let _ = self.end_routed_inbound_session(&sid, "route-accept-refused");
            return Err(error);
        }
        let session = get(&*self.connection()?, conversation_id, &sid)?;
        Ok(RoutedInboundSession {
            session,
            credential_id: actor.credential_id,
            caller_identity_id: actor.identity_id,
        })
    }

    pub fn end_routed_inbound_session(&self, session_id: &str, reason: &str) -> Result<Session> {
        if reason.is_empty() || reason.len() > 128 {
            return Err(invalid("A routed session end reason is required"));
        }
        let owner = self.require_runtime_owner()?;
        let current = owner.memberships.routed_session(session_id)?;
        if matches!(
            current.state.as_str(),
            "ended" | "rejected" | "cancelled" | "failed"
        ) {
            return Ok(current);
        }
        let credential = owner.memberships.route_credential(session_id)?;
        let action = if current.state == "invited" {
            Action::Cancel {
                reason_code: 0,
                reason: reason.into(),
            }
        } else {
            Action::End {
                reason_code: 0,
                reason: reason.into(),
            }
        };
        let revision = owner
            .memberships
            .projected(&current.conversation_id, session_id)?
            .session
            .topology_revision;
        self.run_routed_session_command(
            &credential,
            Request {
                operation_id: format!("route-end-{session_id}"),
                conversation_id: current.conversation_id,
                session_id: session_id.into(),
                by_participant: None,
                expected_revision: Some(revision),
                action,
            },
        )?;
        owner.memberships.routed_session(session_id)
    }

    /// Revalidate the authenticated credential before exposing a durable
    /// Session as a process-wide UCTP media namespace.
    pub fn authorize_session_binding(
        &self,
        credential_id: &str,
        session_id: &str,
    ) -> Result<Session> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let actor = crate::identity::actor_from_connection(&tx, credential_id)?;
        authorize_binding(&tx, &actor, session_id)
    }

    /// Classify an existing media binding for trusted peer lifetime supervision.
    /// Current credential, membership and participant authority are checked in
    /// the same transaction as state. An ended Session permits exact transport
    /// retirement only; this never authorizes another attachment or media write.
    pub fn authorize_session_lifetime(
        &self,
        credential_id: &str,
        session_id: &str,
    ) -> Result<Session> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let actor = crate::identity::actor_from_connection(&tx, credential_id)?;
        authorize_binding_lifetime(&tx, &actor, session_id)
    }

    /// Return terminal durable media Sessions among the supplied runtime projections.
    /// This operational lookup also reconciles idle projections with no live socket.
    /// Callers own the process namespace; credential admission remains a separate check.
    pub fn terminal_media_session_ids(&self, session_ids: &[String]) -> Result<Vec<String>> {
        if session_ids.len() > 10_000 {
            return Err(Error::new(
                "capacity-exceeded",
                "Media projection capacity exceeded",
            ));
        }
        self.require_runtime_owner()?
            .memberships
            .terminal_bindings(session_ids)
    }

    /// Resolve the one enabled Vapi assistant that may answer an initiator's
    /// accepted Session. The durable route is bound to the invited assistant
    /// identity, so merely knowing a Session ID cannot trigger a provider call.
    pub fn vapi_session_route(
        &self,
        credential_id: &str,
        session_id: &str,
    ) -> Result<Option<VapiSessionRoute>> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let native = credential_id.starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX);
        let (actor, session) = if native {
            let authority = Self::native_session_authority(&tx, credential_id, session_id)?;
            (authority.actor, authority.session)
        } else {
            let actor = crate::identity::actor_from_connection(&tx, credential_id)?;
            actor.require("session_get")?;
            let session = authorize_binding(&tx, &actor, session_id)?;
            (actor, session)
        };
        if actor.identity_id != session.initiator_id
            || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
        {
            return Ok(None);
        }
        crate::conversations::authorized_conversation(&tx, &actor, &session.conversation_id)?;
        let route = crate::session_routes::vapi_assistant(
            &tx,
            &session.conversation_id,
            &session.participant_id,
        )?
        .map(|assistant_id| VapiSessionRoute {
            conversation_id: session.conversation_id,
            session_id: session.id,
            assistant_identity_id: session.participant_id,
            assistant_id,
        });
        if route.is_some() && session.media.iter().any(|kind| kind == "video") {
            return Err(Error::new(
                "unsupported-media-profile",
                "The configured Vapi route supports audio only",
            ));
        }
        Ok(route)
    }

    /// Socket observations belong to the installation, never to the journal.
    pub fn bind_session_connection(
        &self,
        credential_id: &str,
        session_id: &str,
        connection_id: &str,
    ) -> Result<Session> {
        let c = self.connection()?;
        crate::authority_facts::steady(&c, |tx| {
            let (actor, current) =
                if credential_id.starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX) {
                    let auth = Self::native_session_authority(tx, credential_id, session_id)?;
                    (auth.actor, auth.session)
                } else {
                    let actor = crate::identity::actor_from_connection(tx, credential_id)?;
                    let current = authorize_binding(tx, &actor, session_id)?;
                    (actor, current)
                };
            let member =
                crate::audience::member(tx, &actor.identity_id, &current.conversation_id, true)?;
            crate::audience::session_runtime(tx)?
                .memberships
                .bind_socket(session_id, connection_id, &member)
        })
    }

    /// A fresh installation cannot inherit sockets from an interrupted process.
    pub fn reconcile_interrupted_video_connections(&self) -> Result<usize> {
        self.require_runtime_owner()?;
        Ok(0)
    }

    pub fn unbind_session_connection(&self, connection_id: &str) -> Result<Option<Session>> {
        self.require_runtime_owner()?
            .memberships
            .unbind_socket(connection_id)
    }
}

pub(crate) fn ensure_conversation_closable(c: &Connection, conversation_id: &str) -> Result<()> {
    let sessions = crate::audience::session_runtime(c)?
        .memberships
        .snapshot_sessions(conversation_id)?;
    if sessions.iter().any(|s| {
        !matches!(
            s.session.state.as_str(),
            "ended" | "rejected" | "cancelled" | "failed"
        )
    }) {
        return Err(conflict(
            "End or reject live sessions before closing the conversation",
        ));
    }
    ensure_external_releases(c, conversation_id)
}

pub(crate) fn pending_bootstrap_operation(c: &Connection, conversation_id: &str) -> Result<bool> {
    // Only adopted rooms can have an ordinary operation. Its composite
    // foreign key requires a physical Conversation in the same tenant.
    if crate::membership::journal::index(c).is_some()
        && crate::membership::journal::room(c, conversation_id)?.journal
    {
        return Ok(false);
    }
    c.query_row("SELECT EXISTS(SELECT 1 FROM operations WHERE conversation_id=?1 AND ledger_version=1 AND state NOT IN ('completed','cancelled','failed'))",[conversation_id],|r|r.get(0)).map_err(|_|Error::storage())
}
pub(crate) fn ensure_external_releases(c: &Connection, conversation_id: &str) -> Result<()> {
    let live = crate::voice::journal::installed(c)
        .map(|index| index.busy(conversation_id))
        .transpose()?
        .unwrap_or(false)
        || pending_bootstrap_operation(c, conversation_id)?;
    if live {
        Err(conflict(
            "End or reject live sessions before closing the conversation",
        ))
    } else {
        Ok(())
    }
}

fn get_by_id(c: &Connection, session_id: &str) -> Result<Session> {
    crate::audience::session_runtime(c)?
        .memberships
        .routed_session(session_id)
}

fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}
fn conflict(message: &str) -> Error {
    Error::new("conflict", message)
}

/// Common current participant and accepted-session boundary, used inside the
/// caller's authority transaction for owner and task-specific composition.
pub(crate) fn authorize_binding(
    c: &Connection,
    actor: &Actor,
    session_id: &str,
) -> Result<Session> {
    let session = authorize_binding_lifetime(c, actor, session_id)?;
    if !matches!(session.state.as_str(), "accepted" | "ready" | "active") {
        return Err(Error::forbidden());
    }
    Ok(session)
}

/// Current authority for either a live binding or its explicit durable end.
pub(crate) fn authorize_binding_lifetime(
    c: &Connection,
    actor: &Actor,
    session_id: &str,
) -> Result<Session> {
    actor.require("session_get")?;
    let session = get_by_id(c, session_id)?;
    crate::audience::require(
        c,
        actor,
        &session.conversation_id,
        connect_protocol::membership::ContentKind::Session,
        session_id,
    )?;
    // Sharing historical Session metadata never revives old live presence.
    require_original_epoch(c, &actor.identity_id, &session)?;
    let conversation =
        crate::conversations::authorized_conversation(c, actor, &session.conversation_id)?;
    if conversation.closed
        || !matches!(
            session.state.as_str(),
            "accepted" | "ready" | "active" | "ended"
        )
    {
        return Err(Error::forbidden());
    }
    if session.state != "ended" {
        let member =
            crate::audience::member(c, &actor.identity_id, &session.conversation_id, true)?;
        let current = crate::runtime_membership::adapters::require(
            c,
            session_id,
            &member.participant_id,
            member.membership_epoch,
        )?;
        if current.identity != actor.identity_id {
            return Err(Error::forbidden());
        }
    }
    Ok(session)
}

impl Store {
    /// Current, recipient-filtered Session appearances. A historical audience or
    /// a readmitted Participant never revives presence from an earlier epoch.
    pub fn session_presence(
        &self,
        credential_id: &str,
        conversation_id: &str,
        session_id: &str,
    ) -> Result<Vec<connect_protocol::events::SessionAppearance>> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let actor = crate::identity::actor_from_connection(&tx, credential_id)?;
        actor.require("session_get")?;
        crate::conversations::authorized_conversation(&tx, &actor, conversation_id)?;
        crate::audience::require(
            &tx,
            &actor,
            conversation_id,
            connect_protocol::membership::ContentKind::Session,
            session_id,
        )?;
        crate::audience::session_runtime(&tx)?
            .memberships
            .snapshot_appearances(&actor, conversation_id, session_id, None)
    }
}

pub(crate) fn require_original_epoch(
    c: &Connection,
    identity: &str,
    session: &Session,
) -> Result<()> {
    let bound = crate::audience::original_to_identity(
        c,
        identity,
        &session.conversation_id,
        connect_protocol::membership::ContentKind::Session,
        &session.id,
    )?;
    if bound {
        Ok(())
    } else {
        Err(Error::forbidden())
    }
}

#[cfg(test)]
#[path = "session_lifetime_tests.rs"]
mod lifetime_tests;

#[cfg(test)]
#[path = "session_presence_tests.rs"]
mod presence_tests;
