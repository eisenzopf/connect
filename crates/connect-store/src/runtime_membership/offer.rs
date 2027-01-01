//! The current Session generation and the frozen offer audience serve
//! different purposes. A later join cannot extend either party's rights.
use super::*;

pub(crate) struct ConnectionScope<'a> {
    pub tenant: &'a str,
    pub conversation: &'a str,
    pub session: &'a str,
    pub participant: &'a str,
    pub epoch: u64,
    pub subjects: &'a [String],
    pub epochs: Option<&'a [(String, u64)]>,
}

/// How long the permission of one signed command has to hold.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    /// Exactly as long as the roster it was read from.
    Roster,
    /// Its own departure may publish a new deadline first.
    End,
    /// The sender's own microphone or camera: as long as nobody's rights
    /// change, also across somebody else's device move.
    Gate,
    Status,
}

impl Index {
    pub(crate) fn offer(
        &self,
        actor: &Actor,
        offer: &crate::RuntimeOffer,
        subjects: &[String],
        status: bool,
    ) -> Result<Generation> {
        if actor.identity_id != offer.owner {
            return Err(Error::forbidden());
        }
        self.connection_control(
            actor,
            ConnectionScope {
                tenant: &offer.tenant,
                conversation: &offer.conversation,
                session: &offer.session,
                participant: &offer.participant,
                epoch: offer.epoch,
                subjects,
                epochs: if matches!(
                    offer.command,
                    crate::RuntimeConnectionCommand::Advertise(_)
                        | crate::RuntimeConnectionCommand::Subscribe(_)
                        | crate::RuntimeConnectionCommand::Unsubscribe(_)
                        | crate::RuntimeConnectionCommand::Reconcile(_)
                ) {
                    Some(
                        offer
                            .audience
                            .as_ref()
                            .and_then(|a| a.control_memberships())
                            .ok_or_else(Error::forbidden)?,
                    )
                } else {
                    None
                },
            },
            if status {
                Access::Status
            } else {
                Access::Roster
            },
        )
    }

    pub(crate) fn connection(
        &self,
        actor: &Actor,
        scope: ConnectionScope<'_>,
    ) -> Result<Generation> {
        self.connection_control(actor, scope, Access::Roster)
    }

    pub(crate) fn connection_control(
        &self,
        actor: &Actor,
        scope: ConnectionScope<'_>,
        access: Access,
    ) -> Result<Generation> {
        let permits = |session: &Session| {
            session.view.is_open()
                && session.view.session.conversation_id == scope.conversation
                && session.tenant == scope.tenant
                && scope.epochs.is_none_or(|epochs| {
                    scope.subjects.len() == epochs.len()
                        && scope
                            .subjects
                            .iter()
                            .zip(epochs)
                            .all(|(identity, (id, epoch))| {
                                session.original.get(id).is_some_and(|member| {
                                    member.active
                                        && member.identity == *identity
                                        && member.epoch == *epoch
                                })
                            })
                })
                && session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
                && session
                    .original
                    .get(scope.participant)
                    .is_some_and(|member| {
                        member.active
                            && member.identity == actor.identity_id
                            && member.epoch == scope.epoch
                    })
                && scope
                    .subjects
                    .iter()
                    .all(|id| session.identities.contains(id) && actor.permits_recipient(id))
        };
        if access == Access::End {
            self.inspect(scope.session, |session| {
                if !permits(session) {
                    return Err(Error::forbidden());
                }
                let grant = session.connection_ends.get_or_init(Generation::default);
                grant
                    .current()
                    .then(|| grant.clone())
                    .ok_or_else(|| session.retired())
            })?
            .ok_or_else(Error::forbidden)
        } else if scope.epochs.is_some() || access == Access::Gate {
            self.control_access(scope.session, permits)
        } else if access == Access::Status {
            self.status_read(scope.session, permits)?
                .ok_or_else(Error::forbidden)
        } else {
            self.resolve(scope.session, permits)?
                .ok_or_else(Error::forbidden)
        }
    }
}

use connect_protocol::{connection_control::OfferIntent, membership::MemberView};

use crate::connection_control::private_consultation::session::Audience;

pub(crate) struct NativeMember {
    pub session: crate::PeerSessionProjection,
    pub presence_role: String,
    pub accepted: Arc<serde_json::Value>,
    pub subjects: Vec<String>,
    pub memberships: Arc<[(String, u64)]>,
    /// For a private leg, whom an ordinary offer would have addressed now.
    pub once_public: Arc<[(String, u64)]>,
    /// What this offer depends on while it waits for its client.
    pub generation: Generation,
    /// The exact published roster. A device move stays bound to it.
    pub roster: Generation,
    pub presence: Arc<Presence>,
    pub reconnect_deadline: Option<i64>,
}

/// All fields are from the same installed, active Session audience.
pub(crate) struct SignedOfferScope {
    pub(crate) generation: Generation,
    pub(crate) participant: (String, u64),
    pub(crate) scopes: Vec<crate::AuthorityScope>,
}

impl Index {
    pub(crate) fn require_offer_topology(
        &self,
        session: &str,
        tenant: &str,
        conversation: &str,
        revision: u64,
    ) -> Result<()> {
        self.inspect(session, |s| {
            let view = &s.view.session;
            if s.tenant != tenant
                || !s.view.is_open()
                || view.conversation_id != conversation
                || view.topology_revision != revision
                || !matches!(view.state.as_str(), "accepted" | "ready" | "active")
            {
                return Err(Error::forbidden());
            }
            Ok(())
        })?
        .ok_or_else(Error::forbidden)
    }

    /// Determine the exact signed scope without a preparation or a ledger
    /// read. A history share never expands an offer's original audience.
    pub(crate) fn signed_offer_scope(
        &self,
        actor: &Actor,
        tenant: &str,
        intent: &OfferIntent,
        audience: &Audience,
    ) -> Result<SignedOfferScope> {
        use crate::{AuthorityMode::Read, AuthorityScope};
        actor.require("connection.offer")?;
        self.inspect(&intent.session_id, |session| {
            if session.tenant != tenant
                || session.view.session.conversation_id != intent.conversation_id
                || !session.view.is_open()
                || !session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
            {
                return Err(Error::forbidden());
            }
            let mut participant = None;
            let mut scopes = vec![
                AuthorityScope::conversation(&intent.conversation_id, Read)?,
                AuthorityScope::connection(&intent.connection_id, Read)?,
            ];
            let mut count = 0;
            for (id, m) in session.original.iter().filter(|(_, member)| member.active) {
                if !audience.includes(actor, &m.identity, id, m.epoch) {
                    continue;
                }
                count += 1;
                if !actor.permits_recipient(&m.identity) {
                    return Err(Error::forbidden());
                }
                if m.identity == actor.identity_id {
                    if id.is_empty()
                        || m.epoch == 0
                        || participant.is_some()
                        || intent.by_participant.as_deref().is_some_and(|by| by != id)
                    {
                        return Err(Error::forbidden());
                    }
                    participant = Some((id.clone(), m.epoch));
                }
                scopes.push(AuthorityScope::identity(&m.identity, Read)?);
            }
            audience.require_complete(count)?;
            // Somebody who is gone is refused for good, before a retired roster
            // may ask anyone to wait.
            let participant = participant.ok_or_else(Error::forbidden)?;
            Ok(SignedOfferScope {
                generation: session.offer_access(audience)?,
                participant,
                scopes,
            })
        })?
        .ok_or_else(Error::forbidden)
    }

    /// Freeze the current, active original recipients for a new public offer.
    /// History lookup above deliberately retains the original, wider set.
    pub(crate) fn prepare_offer(
        &self,
        actor: &Actor,
        tenant: &str,
        intent: &OfferIntent,
        participant: &str,
        epoch: u64,
    ) -> Result<NativeMember> {
        self.prepare_scoped_offer(actor, tenant, intent, participant, epoch, &Audience::Public)
    }

    pub(crate) fn prepare_scoped_offer(
        &self,
        actor: &Actor,
        tenant: &str,
        intent: &OfferIntent,
        participant: &str,
        epoch: u64,
        audience: &Audience,
    ) -> Result<NativeMember> {
        actor.require("connection.offer")?;
        self.inspect(&intent.session_id, |session| {
            let member = session
                .original
                .get(participant)
                .ok_or_else(Error::forbidden)?;
            if session.tenant != tenant
                || session.view.session.conversation_id != intent.conversation_id
                || !session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
                || !member.active
                || member.epoch != epoch
                || member.identity != actor.identity_id
                || intent
                    .by_participant
                    .as_deref()
                    .is_some_and(|id| id != participant)
            {
                return Err(Error::forbidden());
            }
            let presence_role = member.present_role.clone().ok_or_else(Error::forbidden)?;
            let accepted = member.accepted.clone().ok_or_else(Error::forbidden)?;
            let view = session.view.as_ref().clone().open()?;
            if !matches!(view.session.state.as_str(), "accepted" | "ready" | "active") {
                return Err(Error::new(
                    "not-ready",
                    "Session has not accepted its media intent",
                ));
            }
            // The identity list used in the digest and the journal addresses
            // must be captured from the same generation in the same order.
            let mut current: Vec<_> = session
                .original
                .iter()
                .filter(|(id, m)| m.active && audience.includes(actor, &m.identity, id, m.epoch))
                .map(|(id, m)| (m.identity.as_str(), id, m.epoch))
                .collect();
            audience.require_complete(current.len())?;
            current.sort_unstable();
            if current.is_empty() || current.len() > 256 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Session audience exceeds Connection bound",
                ));
            }
            if current.windows(2).any(|pair| pair[0].0 == pair[1].0)
                || current.iter().any(|(identity, id, epoch)| {
                    id.is_empty() || *epoch == 0 || !actor.permits_recipient(identity)
                })
            {
                return Err(Error::forbidden());
            }
            let (subjects, memberships): (Vec<_>, Vec<_>) = current
                .into_iter()
                .map(|(identity, id, epoch)| (identity.to_owned(), (id.clone(), epoch)))
                .unzip();
            let once_public = match audience {
                Audience::Private(..) => session
                    .original
                    .iter()
                    .filter(|(_, m)| m.active && actor.permits_recipient(&m.identity))
                    .map(|(id, m)| (id.clone(), m.epoch))
                    .collect(),
                _ => Arc::default(),
            };
            let actor = MemberView {
                participant_id: participant.into(),
                conversation_id: intent.conversation_id.clone(),
                identity_id: member.identity.clone(),
                kind: member.kind.clone(),
                role: member.role.clone(),
                membership_epoch: epoch,
                active: true,
                removal_reason: None,
            };
            Ok(NativeMember {
                session: crate::PeerSessionProjection {
                    session: view.session,
                    conversation_k: view.conversation_k,
                    initiator_identity: view.initiator_identity,
                    actor,
                    conversation_revision: view.conversation_revision,
                    present: true,
                },
                presence: member.presence(session, &presence_role),
                presence_role,
                accepted,
                subjects,
                memberships: memberships.into(),
                once_public,
                generation: session.offer_access(audience)?,
                roster: session.generation.clone(),
                reconnect_deadline: session.reconnect_deadline,
            })
        })?
        .ok_or_else(Error::forbidden)
    }
}
