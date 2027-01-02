//! Pending work depends on the entire Session admission. A published
//! telephone line loses its transport only with one of its two physical
//! presences. Each sending direction has its own original role epoch.
use super::*;
use connect_protocol::provisioning::EndpointTransport;
use std::{
    future::{poll_fn, Future},
    pin::pin,
    task::Poll,
};

pub struct RuntimeControllerMembership {
    pub(crate) generation: Generation,
    view: Arc<crate::session_control::SessionProjection>,
    /// The mover and the retained person, each in one physical appearance.
    /// Both outlive the Session revision that this very move publishes.
    parties: [Arc<Presence>; 2],
    telephone: Option<[Endpoint; 2]>,
    telephone_move: Option<TelephoneMove>,
    retained_native: Option<(std::sync::Weak<crate::NativeMediaOrigin>, Endpoint)>,
}

/// What the original move could install. No reference to the retired
/// device, its credential or the old operator grant survives on the line.
struct TelephoneMove {
    endpoint: std::sync::Weak<crate::VerifiedEndpoint>,
    predecessor_generation: u64,
    retained: String,
}

struct Endpoint {
    physical: Arc<Presence>,
    role: Generation,
    sender: bool,
}

impl Member {
    fn line_endpoint(&self, session: &Session, role: &str) -> Endpoint {
        let physical = self.presence(session, role);
        physical.hold_whole();
        Endpoint {
            role: physical.role_generation(),
            physical,
            sender: connect_protocol::session_control::role_permits_rtp_source(role),
        }
    }
}

impl Session {
    // ORCH-REPLACE and ORCH-HANDOFF begin only in active engagement.
    // Grace retains the previous public state until reconnect or end.
    pub(super) fn movement_active(&self) -> bool {
        self.view.is_open()
            && self.view.session.state == "active"
            && self.reconnect_deadline.is_none()
    }
}

impl Index {
    /// A new move needs two distinct, present original members. Capture
    /// their physical witnesses under the very same Session generation.
    pub(crate) fn controller(
        &self,
        actor: &Actor,
        pair: &crate::RuntimeController,
    ) -> Result<RuntimeControllerMembership> {
        self.inspect(pair.source.session_id(), |session| {
            if !session.movement_active()
                || session.tenant != pair.tenant
                || session.view.session.conversation_id != pair.source.conversation_id()
                || session.view.initiator_identity != pair.initiator
                || !session
                    .source
                    .as_deref()
                    .is_some_and(|id| actor.permits_recipient(id))
            {
                return Err(Error::forbidden());
            }
            let present = |participant: &str, epoch: u64, identity: &str| {
                let member = session
                    .original
                    .get(participant)
                    .filter(|m| m.active && m.identity == identity && m.epoch == epoch)
                    .ok_or_else(Error::forbidden)?;
                let role = member
                    .present_role
                    .as_deref()
                    .ok_or_else(Error::forbidden)?;
                Ok::<_, Error>((member, role))
            };
            let (source, local_role) = present(
                pair.source.participant_id(),
                pair.source.membership_epoch(),
                &actor.identity_id,
            )?;
            let (retained, remote_role) = present(
                pair.retained.participant_id(),
                pair.retained.membership_epoch(),
                &pair.retained_owner,
            )?;
            let parties = [
                source.presence(session, local_role),
                retained.presence(session, remote_role),
            ];
            // A moved line belongs to two specific physical appearances, in
            // this order. The earlier move itself advanced Session generation.
            if let Some(phone) = pair.source.installed() {
                let line = phone.move_membership();
                if !line.telephone_present()
                    || !Arc::ptr_eq(&parties[0], &line.parties[0])
                    || !Arc::ptr_eq(&parties[1], &line.parties[1])
                {
                    return Err(Error::forbidden());
                }
            }
            let telephone = (pair.target.transport == EndpointTransport::Telephone).then(|| {
                [
                    source.line_endpoint(session, local_role),
                    retained.line_endpoint(session, remote_role),
                ]
            });
            Ok(RuntimeControllerMembership {
                generation: session.generation.clone(),
                view: session.view.clone(),
                parties,
                retained_native: matches!(
                    pair.target.transport,
                    EndpointTransport::Quic | EndpointTransport::Webtransport
                )
                .then_some(())
                .and(pair.retained.device())
                .map(|origin| {
                    (
                        Arc::downgrade(origin),
                        retained.line_endpoint(session, remote_role),
                    )
                }),
                telephone_move: telephone.as_ref().map(|_| TelephoneMove {
                    endpoint: Arc::downgrade(&pair.target),
                    predecessor_generation: pair.source.generation(),
                    retained: pair.retained.connection_id().to_owned(),
                }),
                telephone,
            })
        })?
        .ok_or_else(Error::forbidden)
    }
}

impl RuntimeControllerMembership {
    /// Any membership change invalidates the original pending move.
    pub fn current(&self) -> bool {
        // A close fences new physical work before its per-Session end
        // changes the generation. Existing physical lines still join under
        // their own receipt, independently of controller admission.
        self.generation.current()
            && self.view.authority.as_ref().is_none_or(|host| {
                host.upgrade()
                    .is_some_and(|h| h.conversation_can_issue(&self.view.session.conversation_id))
            })
    }

    pub async fn invalidated(&self) {
        self.generation.invalidated().await;
    }

    /// Resolves once either person of a published move loses their place in
    /// the call. The move's own new Session revision, another person's
    /// arrival or a change of role does not end it.
    pub async fn parties_retired(&self) {
        let [source, retained] = &self.parties;
        either(&source.life, &retained.life).await;
    }

    /// Veto an already selected private route on loss of the exact retained
    /// incarnation or its presence. A change of role fences the old sender,
    /// while a listener may still receive from the selected successor.
    pub fn private_retained_current(
        &self,
        origin: &Arc<crate::NativeMediaOrigin>,
        publishing: bool,
    ) -> bool {
        self.private_retained(origin, publishing, Reading::InForce)
    }

    pub fn private_retained(
        &self,
        origin: &Arc<crate::NativeMediaOrigin>,
        publishing: bool,
        reading: Reading,
    ) -> bool {
        self.retained_native
            .as_ref()
            .is_some_and(|(original, end)| {
                original.as_ptr() == Arc::as_ptr(origin)
                    && end.physical.holds(reading)
                    && (!publishing || (end.sender && end.role.current()))
            })
    }

    pub(crate) fn matches_telephone_move(
        &self,
        endpoint: &Arc<crate::VerifiedEndpoint>,
        generation: u64,
        retained: &str,
    ) -> bool {
        self.telephone_move.as_ref().is_some_and(|issued| {
            issued.endpoint.as_ptr() == Arc::as_ptr(endpoint)
                && issued.predecessor_generation.checked_add(1) == Some(generation)
                && issued.retained == retained
        })
    }

    /// A physical observation can veto a line. It grants no packet rights.
    pub fn telephone_present(&self) -> bool {
        self.telephone_holds(Reading::InForce)
    }

    fn telephone_holds(&self, reading: Reading) -> bool {
        self.telephone
            .as_ref()
            .is_some_and(|ends| ends.iter().all(|e| e.physical.holds(reading)))
    }

    /// A re-INVITE requires both directions of the original grant.
    pub fn telephone_duplex_current(&self) -> bool {
        self.telephone.as_ref().is_some_and(|ends| {
            ends.iter()
                .all(|e| e.physical.active() && e.sender && e.role.current())
        })
    }

    /// Preserving the dialog cannot revive either sender's old permission.
    pub fn telephone_sender_current(&self, from_target: bool) -> bool {
        self.telephone_sender(from_target, Reading::InForce)
    }

    pub fn telephone_sender(&self, from_target: bool, reading: Reading) -> bool {
        self.telephone.as_ref().is_some_and(|ends| {
            let source = &ends[usize::from(!from_target)];
            self.telephone_holds(reading) && source.sender && source.role.current()
        })
    }

    /// Observe one current role under the originally admitted physical pair.
    /// A later role can only be used in a new Core projection, never to
    /// change the result of the original sender or pending-move checks.
    pub fn telephone_role(&self, from_target: bool) -> Option<RuntimeTelephoneRole> {
        let source = &self.telephone.as_ref()?[usize::from(!from_target)];
        let role = source.physical.observe_telephone_role();
        self.telephone_role_current(from_target, &role)
            .then_some(role)
    }

    /// A compatible writer can temporarily hide both endpoints. Wait for
    /// its actual settlement rather than polling or requiring a role change.
    /// Physical loss is terminal even for a waiter arriving after settlement.
    pub async fn settled_telephone_role(&self, from_target: bool) -> Option<RuntimeTelephoneRole> {
        let ends = self.telephone.as_ref()?;
        loop {
            if let Some(role) = self.telephone_role(from_target) {
                return Some(role);
            }
            if ends.iter().any(|e| !e.physical.life.current()) {
                return None;
            }
            if let Some(writer) = ends.iter().find_map(|e| e.physical.settlement()) {
                writer.invalidated().await;
            }
            // A writer may have already finished between the two checks.
        }
    }

    pub fn telephone_role_current(&self, from_target: bool, role: &RuntimeTelephoneRole) -> bool {
        self.telephone_role_holds(from_target, role, Reading::InForce)
    }

    pub fn telephone_role_holds(
        &self,
        from_target: bool,
        role: &RuntimeTelephoneRole,
        reading: Reading,
    ) -> bool {
        self.telephone.as_ref().is_some_and(|ends| {
            self.telephone_holds(reading)
                && role.exact(&ends[usize::from(!from_target)].physical, reading)
        })
    }

    /// A role change does not retire a compatible dialog. Removal or a
    /// change of epoch or accepted media always retires the original line.
    pub async fn telephone_retired(&self) {
        if let Some([a, b]) = &self.telephone {
            either(&a.physical.life, &b.physical.life).await;
        }
    }

    /// A pending in-dialog change also needs the original two roles.
    pub async fn telephone_role_changed(&self) {
        if let Some([a, b]) = &self.telephone {
            either(&a.role, &b.role).await;
        }
    }
}

async fn either(a: &Generation, b: &Generation) {
    let mut first = pin!(a.invalidated());
    let mut second = pin!(b.invalidated());
    poll_fn(|cx| {
        if first.as_mut().poll(cx).is_ready() || second.as_mut().poll(cx).is_ready() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}
