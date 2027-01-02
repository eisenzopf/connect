//! Refresh the retained signer's two existing SIP directions. Core's
//! credential publication selects both new programmes and fences queued
//! leases on the previous signer. No route or membership can be added here.
use super::*;
use crate::canonical_media::credential_refresh::RtpCredentialOwner;
use connect_protocol::{Error, Result};
use connect_store::{
    NativeCredentialRefreshAttempt, NativeCredentialRefreshPlan, PeerAuthorityGuard,
};

// Only a telephone pair allocates a fence. Role renewals retain it, so
// previously queued packets cannot acquire the next signer's authority.
#[derive(Default, Clone)]
pub(super) struct Binding(Option<Arc<Fence>>);

#[derive(Default)]
struct Fence {
    incumbent: OnceLock<Arc<dyn PacketEpoch>>,
    successor: Option<(Arc<dyn PacketEpoch>, Arc<dyn Fn() -> bool + Send + Sync>)>,
}

impl Binding {
    pub(super) fn for_route(successor: &Successor) -> Self {
        Self(matches!(successor, Successor::Telephone(_)).then(Arc::default))
    }
    fn stage(
        &self,
        prior: Arc<dyn PacketEpoch>,
        next: Arc<dyn PacketEpoch>,
        signer: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self> {
        let previous = self.0.as_ref().ok_or_else(Error::forbidden)?;
        if !previous.incumbent.get_or_init(|| prior).current() || next.current() || !signer() {
            return Err(Error::forbidden());
        }
        Ok(Self(Some(Arc::new(Fence {
            incumbent: OnceLock::new(),
            successor: Some((next, signer)),
        }))))
    }
    pub(super) fn selected(&self) -> bool {
        self.0
            .as_ref()
            .and_then(|f| f.successor.as_ref())
            .is_none_or(|(e, _)| e.current())
    }
    pub(super) fn rotated(&self) -> bool {
        self.0.as_ref().is_some_and(|f| f.successor.is_some())
    }
    pub(super) fn current(&self) -> bool {
        self.0.as_ref().is_none_or(|f| {
            f.incumbent.get().is_none_or(|e| e.current())
                && f.successor
                    .as_ref()
                    .is_none_or(|(epoch, signer)| epoch.current() && signer())
        })
    }
}

// Returned only for the exact physically published owner pair. Initial SIP
// calls and other transports keep their independent staging mechanisms.
fn retained(entry: &Arc<Connection>) -> Result<Option<Arc<Program>>> {
    let routes = entry.routes.0.snapshot().map_err(|_| Error::storage())?;
    let Some(program) = routes.visible() else {
        return Ok(None);
    };
    let incoming = &program.epoch.audio;
    if !matches!(incoming.successor, Successor::Telephone(_)) || program.ended() {
        return Ok(None);
    }
    if !incoming
        .retained
        .upgrade()
        .is_some_and(|c| Arc::ptr_eq(&c, entry))
        || !same_credential(&entry.principal, &program.principal)
        || program.owner.connection.connection().as_str() != entry.origin.runtime_connection_id()
        || !incoming.publication.is_published()
    {
        return Err(Error::forbidden());
    }
    Ok(Some(program.clone()))
}

fn reciprocal(p: &Program, other: &Program) -> bool {
    p.send
        .get()
        .is_some_and(|send| Arc::ptr_eq(&send.audio, &other.epoch.audio))
}

fn unsealed_pair(incoming: &Direction, outgoing: &Direction, retained: &str, line: &str) -> bool {
    let now = chrono::Utc::now();
    retained != line
        && incoming.from.as_str() == line
        && incoming.to.as_str() == retained
        && outgoing.from == incoming.to
        && outgoing.to == incoming.from
        && incoming.attempt == outgoing.attempt
        && Arc::ptr_eq(&incoming.view, &outgoing.view)
        && [incoming, outgoing].into_iter().all(|d| {
            d.publication.is_published()
                && d.track.as_str() == "audio"
                && d.private.is_none()
                && !d.credential.rotated()
                && d.credential.current()
                && now < d.expires
                && d.granted.get().is_none()
        })
}

impl Connection {
    // Refusal only. The refresh Writer can withdraw the retained Presence
    // reader used by packet admission. The published pair and the Session's
    // exact pending table still identify a cut awaiting owner enrollment.
    pub(crate) fn telephone_cut_pending(self: &Arc<Self>) -> bool {
        let Ok(Some(native)) = retained(self) else {
            return false;
        };
        let incoming = &native.epoch.audio;
        let Successor::Telephone(line) = &incoming.successor else {
            return false;
        };
        let Some(line) = line.upgrade() else {
            return false;
        };
        let Ok(slots) = line.routes.0.snapshot() else {
            return false;
        };
        let Some(phone) = slots.visible() else {
            return false;
        };
        let outgoing = &phone.epoch.audio;
        reciprocal(&native, phone)
            && reciprocal(phone, &native)
            && outgoing.retained.is(self)
            && matches!(&outgoing.successor, Successor::Telephone(owner) if owner.is(&line))
            && phone.owner.connection.connection() == &line.connection
            && !self.physical_retirement.peer_ended()
            && self.origin.session_offer_live() != Some(false)
            && line.current()
            && outgoing
                .source_role
                .as_ref()
                .is_none_or(|role| role.publication_direction_current())
            && self
                .owner_view
                .get()
                .is_some_and(|view| Arc::ptr_eq(view, &incoming.view))
            && incoming
                .view
                .pending(&incoming.attempt)
                .is_some_and(|routes| {
                    routes.admits(&incoming.from, &incoming.to, &incoming.track)
                        && routes.admits(&outgoing.from, &outgoing.to, &outgoing.track)
                })
            && unsealed_pair(
                incoming,
                outgoing,
                self.origin.runtime_connection_id(),
                line.connection.as_str(),
            )
    }
}

pub(crate) struct Staged {
    activation: Arc<dyn PacketEpoch>,
    programmes: Vec<(Arc<Routes>, Arc<Program>)>,
}
impl Drop for Staged {
    fn drop(&mut self) {
        if !self.activation.current() {
            for (routes, program) in &self.programmes {
                routes.withdraw(program);
            }
        }
    }
}

fn pair_expiry(
    phone: Option<chrono::DateTime<chrono::Utc>>,
    successor: Option<chrono::DateTime<chrono::Utc>>,
) -> Result<chrono::DateTime<chrono::Utc>> {
    Ok(phone
        .ok_or_else(Error::forbidden)?
        .min(successor.ok_or_else(Error::forbidden)?))
}

// Staging requires the already-enrolled direction, never a pending cut.
// These observations alone grant no packet authority.
fn enrolled_direction(old: &Direction) -> bool {
    old.private.is_none()
        && matches!(&old.successor, Successor::Telephone(_))
        && old.publication.is_published()
        && old.granted.get().is_some()
        && old.selected()
        && chrono::Utc::now() < old.expires
        && old.credential.current()
        && old
            .source_role
            .as_ref()
            .is_none_or(|role| role.publication_direction_current())
}

// Rebind only the authenticated view. An existing point-to-point line
// keeps the same verified endpoint, capabilities and routing permissions.
fn rebind_owner(
    old: &MediaOwner,
    principal: &AuthenticatedPrincipal,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<MediaOwner> {
    let identity =
        IdentityBinding::from_authenticated(principal, old.member.identity().clone(), now)
            .map_err(|_| Error::forbidden())?;
    let mut rebound = old.clone();
    rebound.member = old
        .member
        .with_authenticated_identity(&identity)
        .map_err(|_| Error::forbidden())?;
    rebound.actor = old
        .actor
        .with_authenticated_identity(&identity)
        .map_err(|_| Error::forbidden())?;
    Ok(rebound)
}

impl RtpCredentialOwner {
    /// The phone whose two directions `stage_retained_telephone` rebinds.
    /// Its call belongs to the Session owner, not to the native registry.
    pub(crate) fn retained_telephone(&self) -> Result<Option<ConnectionId>> {
        Ok(retained(&self.previous)?
            .map(|native| ConnectionId::from_string(native.epoch.audio.from.as_str())))
    }

    pub(crate) fn stage_retained_telephone(
        &self,
        store: &Store,
        plan: &NativeCredentialRefreshPlan,
        attempt: &NativeCredentialRefreshAttempt,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<Staged>> {
        let Some(native) = retained(&self.previous)? else {
            return Ok(None);
        };
        let Successor::Telephone(line) = &native.epoch.audio.successor else {
            return Err(Error::forbidden());
        };
        let line = line
            .upgrade()
            .filter(|line| line.published_present())
            .ok_or_else(Error::forbidden)?;
        let phone = line
            .routes
            .0
            .snapshot()
            .map_err(|_| Error::storage())?
            .visible()
            .cloned()
            .ok_or_else(Error::forbidden)?;
        if !reciprocal(&native, &phone)
            || !reciprocal(&phone, &native)
            || !self.previous_current()
            || !proof
                .metadata
                .actor
                .permits_recipient(phone.owner.member.identity().as_str())
            || !proof.metadata.actor.permits("stream.subscribe")
        {
            return Err(Error::forbidden());
        }
        // The prior signer bounds only its own queued leases. Preserve
        // the phone's deadline and independent grant while binding the
        // same Member, Endpoint and connection to the successor.
        let expires = pair_expiry(
            phone.principal.expires_at,
            self.successor.principal.expires_at,
        )?;
        let rebound = rebind_owner(&native.owner, &self.successor.principal, chrono::Utc::now())?;
        let signer = attempt.retained_telephone_credential(
            store,
            plan,
            proof,
            &self.previous.origin,
            &self.successor.origin,
        )?;
        let prior = self
            .epoch_for(&self.previous)
            .map_err(|_| Error::forbidden())?;
        let activation = self
            .epoch_for(&self.successor)
            .map_err(|_| Error::forbidden())?;
        let mut staged = Staged {
            activation: activation.clone(),
            programmes: Vec::new(),
        };
        let prepare = |p: &Program, phone_target: bool| -> Result<Arc<Program>> {
            let old = p
                .epoch
                .for_port(Medium::Audio)
                .map_err(|_| Error::forbidden())?;
            // retained_telephone_credential has verified this exact Writer,
            // original registered Session lease and projected signer. That
            // Writer withdraws the ordinary Presence reader used by packet
            // admission. Recheck the live lease directly while staging only.
            if p.epoch.video.is_some()
                || !enrolled_direction(&old)
                || !proof.current()
                || self.previous.physical_retirement.peer_ended()
                || self.previous.origin.session_offer_live() != Some(true)
                || !old.successor.current(
                    &old.from,
                    &old.to,
                    old.telephone_role.as_ref(),
                    Reading::InForce,
                )
                || !old
                    .retained
                    .upgrade()
                    .is_some_and(|c| Arc::ptr_eq(&c, &self.previous))
                || !matches!(&old.successor, Successor::Telephone(owner) if owner.upgrade().is_some_and(|c| Arc::ptr_eq(&c, &line)))
            {
                return Err(Error::forbidden());
            }
            // A definite refusal before Begin leaves this epoch current.
            let credential =
                old.credential
                    .stage(prior.clone(), activation.clone(), signer.clone())?;
            let role = if phone_target {
                self.successor.origin.capture_publication_direction()?
            } else {
                old.source_role.clone()
            };
            let direction = Direction {
                credential,
                private: None,
                publication: old.publication.clone(),
                attempt: old.attempt.clone(),
                view: old.view.clone(),
                from: old.from.clone(),
                to: old.to.clone(),
                track: old.track.clone(),
                granted: OnceLock::from(old.granted.get().ok_or_else(Error::forbidden)?.clone()),
                source_role: role,
                telephone_role: old.telephone_role.clone(),
                retained: Arc::downgrade(&self.successor).into(),
                successor: old.successor.clone(),
                expires,
                next: Default::default(),
            };
            Ok(Arc::new(Program {
                replaced: p.replaced.clone(),
                ending: p.ending.clone(),
                unchosen: p.unchosen.clone(),
                others: p.others.clone(),
                sip: None,
                principal: if phone_target {
                    p.principal.clone()
                } else {
                    self.successor.principal.clone()
                },
                owner: if phone_target {
                    p.owner.clone()
                } else {
                    rebound.clone()
                },
                peer: if phone_target {
                    rebound.clone()
                } else {
                    p.peer.clone()
                },
                incoming: p.incoming.clone(),
                outgoing: p.outgoing.clone(),
                epoch: Tracks {
                    audio: Arc::new(direction),
                    renewed: Some(Arc::new(arc_swap::ArcSwapOption::empty())),
                    video: None,
                },
                send: OnceLock::new(),
                signed: None,
            }))
        };
        let next_phone = prepare(&phone, true)?;
        let next_native = prepare(&native, false)?;
        next_phone
            .send
            .set(next_native.epoch.clone())
            .map_err(|_| Error::forbidden())?;
        next_native
            .send
            .set(next_phone.epoch.clone())
            .map_err(|_| Error::forbidden())?;
        for (routes, previous, replacement) in [
            (&line.routes, phone, next_phone),
            (&self.previous.routes, native, next_native),
        ] {
            let mut slots = routes.0.try_lock().map_err(|e| match e {
                std::sync::TryLockError::WouldBlock => {
                    Error::new("authority-busy", "Programme change in progress")
                }
                std::sync::TryLockError::Poisoned(_) => Error::storage(),
            })?;
            if !slots.visible().is_some_and(|p| Arc::ptr_eq(p, &previous))
                || slots
                    .prepared
                    .as_ref()
                    .is_some_and(|p| !Arc::ptr_eq(p, &previous))
                || !self.previous_current()
                || !proof.current()
                || self.previous.physical_retirement.peer_ended()
                || self.previous.origin.session_offer_live() != Some(true)
                || !signer()
            {
                return Err(Error::forbidden());
            }
            slots.active = Some(previous);
            slots.prepared = Some(replacement.clone());
            staged.programmes.push((routes.clone(), replacement));
        }
        Ok(Some(staged))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    struct Selected(Arc<AtomicU64>, u64);
    impl PacketEpoch for Selected {
        fn current(&self) -> bool {
            self.0.load(Ordering::Acquire) == self.1
        }
    }

    fn cut_leg(session: &Session, from: &str, to: &str) -> Direction {
        let successor = Successor::Telephone(Default::default());
        Direction {
            credential: Binding::for_route(&successor),
            private: None,
            publication: PeerCutPublication::default(),
            attempt: CutAttempt {
                original: connect_session_runtime::OriginalId::new("move").unwrap(),
                route_generation: 7,
                sequence: 1,
            },
            view: session.route_view(),
            from: AttachmentId::new(from).unwrap(),
            to: AttachmentId::new(to).unwrap(),
            track: TrackId::new("audio").unwrap(),
            granted: OnceLock::new(),
            source_role: None,
            telephone_role: None,
            retained: Default::default(),
            successor,
            expires: chrono::Utc::now() + chrono::Duration::minutes(5),
            next: Default::default(),
        }
    }

    fn publish(publication: &PeerCutPublication) {
        use rvoip_core_traits::peer_switch::PeerRouteGuardSet;
        PeerRouteGuardSet::try_acquire(&[])
            .unwrap()
            .publish_on_drop(publication.clone());
    }

    #[test]
    fn public_video_seal_keeps_exact_pending_direction_until_route_publication() {
        exercise_public_video_seal(false);
        exercise_public_video_seal(true);
    }

    fn exercise_public_video_seal(revoke_during_publication: bool) {
        use connect_session_runtime::{
            CutOutcome, Direction as Flow, Edge, Effect, MoveRequest, MoveVariant, OriginalId,
            ParticipantId, Permit, Runtime, SessionEngagement, SessionKey, TenantId, TrackKey,
        };
        let runtime = Runtime::new(1, 4);
        let slot = runtime
            .open(SessionKey {
                tenant: TenantId::new("tenant").unwrap(),
                session: connect_session_runtime::SessionId::new("video").unwrap(),
            })
            .unwrap();
        let mut leg = runtime
            .turn(slot, 0, |session| {
                let device = ParticipantId::new("device").unwrap();
                for name in ["remote", "device"] {
                    let participant = ParticipantId::new(name).unwrap();
                    session.permit_for_test(
                        &participant,
                        Some(Permit {
                            epoch: 1,
                            may_send: true,
                            may_receive: true,
                        }),
                    );
                    session
                        .attach(AttachmentId::new(name).unwrap(), participant)
                        .unwrap();
                }
                let mut leg = cut_leg(session, "remote", "next");
                leg.track = TrackId::new("video").unwrap();
                let old = AttachmentId::new("device").unwrap();
                session
                    .subscribe(Edge {
                        source: leg.from.clone(),
                        receiver: old.clone(),
                        track: leg.track.clone(),
                    })
                    .unwrap();
                session.attach(leg.to.clone(), device.clone()).unwrap();
                let original = OriginalId::new("switch").unwrap();
                session
                    .admit(MoveRequest {
                        engagement: SessionEngagement::Active,
                        expected_revision: session.topology_revision(),
                        original: original.clone(),
                        digest: "switch".into(),
                        variant: MoveVariant::ReplaceAttachment {
                            participant: device,
                            old,
                            new: leg.to.clone(),
                        },
                        required: vec![TrackKey {
                            track: leg.track.clone(),
                            direction: Flow::Receive,
                        }],
                        deadline: 100,
                        drain: None,
                        durable: true,
                        successor_may_receive: [leg.from.clone()].into(),
                    })
                    .unwrap();
                let effects = session.reserved(&original);
                let [Effect::Prepare {
                    generation,
                    required,
                    ..
                }] = effects.as_slice()
                else {
                    panic!("missing preparation")
                };
                session.observe_ready(&original, &required[0], *generation);
                leg.attempt = session.begin_cut(&original, 1).unwrap().attempt;
                leg
            })
            .unwrap();
        let unsealed = runtime
            .read(slot, |session| {
                let mut other = cut_leg(session, "remote", "next");
                other.attempt = leg.attempt.clone();
                other.track = leg.track.clone();
                other.publication = leg.publication.clone();
                other
            })
            .unwrap();
        publish(&leg.publication);
        assert!(unsealed.packet_selected());
        assert!(leg.packet_selected());
        runtime
            .turn(slot, 2, |session| {
                session
                    .complete_cut(&leg.attempt, CutOutcome::Published, 2)
                    .unwrap();
                let edge = session
                    .directed_witness(&leg.from, &leg.to, &leg.track)
                    .unwrap();
                assert!(leg.granted.set(edge).is_ok());
                assert!(!leg.view.admits(&leg.from, &leg.to, &leg.track));
                assert!(
                    leg.packet_selected(),
                    "sealed before the owner publishes routes"
                );
                assert!(
                    !leg.selected(),
                    "credential rotation still needs the current route"
                );
                leg.track = TrackId::new("other").unwrap();
                assert!(!leg.packet_selected(), "a different track is not selected");
                leg.track = TrackId::new("video").unwrap();
                leg.attempt.sequence += 1;
                assert!(
                    !leg.packet_selected(),
                    "another attempt must not bridge the cut"
                );
                leg.attempt.sequence -= 1;
                assert!(!leg.current(), "selection alone never grants credentials");
                if revoke_during_publication {
                    let _ = session.detach(&leg.to);
                    assert!(leg.view.cut_pending(&leg.attempt));
                    assert!(
                        !leg.packet_selected(),
                        "a pending table cannot override revocation"
                    );
                }
            })
            .unwrap();
        assert!(!leg.view.cut_pending(&leg.attempt));
        assert!(
            !unsealed.packet_selected(),
            "withdrawal needs a sealed grant"
        );
        if revoke_during_publication {
            assert!(!leg.packet_selected());
            return;
        }
        assert!(leg.packet_selected());
        runtime
            .turn(slot, 3, |session| {
                let _ = session.detach(&leg.to);
                assert!(
                    !leg.packet_selected(),
                    "revocation precedes table publication"
                );
            })
            .unwrap();
        assert!(!leg.packet_selected());
    }

    #[test]
    fn retained_telephone_refusal_requires_the_published_reciprocal_cut() {
        let session = Session::new(4);
        let incoming = cut_leg(&session, "line", "native");
        let mut outgoing = cut_leg(&session, "native", "line");
        let pending = |outgoing: &Direction| unsealed_pair(&incoming, outgoing, "native", "line");
        publish(&incoming.publication);
        assert!(!pending(&outgoing));
        outgoing.publication = incoming.publication.clone();
        assert!(pending(&outgoing));
        // Classification cannot mint a packet lease in the absence of its owner.
        assert!(!incoming.current() && !outgoing.current());
        assert!(!unsealed_pair(&incoming, &outgoing, "other", "line"));
        assert!(!unsealed_pair(&incoming, &outgoing, "native", "other"));
        outgoing.from = incoming.from.clone();
        assert!(!pending(&outgoing));
        outgoing.from = incoming.to.clone();
        outgoing.attempt.sequence += 1;
        assert!(!pending(&outgoing));
        outgoing.attempt = incoming.attempt.clone();
        outgoing.view = Session::new(4).route_view();
        assert!(!pending(&outgoing));
        outgoing.view = session.route_view();
        assert!(pending(&outgoing));
        outgoing.expires = chrono::Utc::now();
        assert!(!pending(&outgoing));
    }

    #[test]
    fn retained_telephone_refusal_ends_at_the_first_owner_witness() {
        use connect_session_runtime::{Edge, ParticipantId, Permit};
        let mut session = Session::new(4);
        for name in ["native", "line"] {
            let participant = ParticipantId::new(name).unwrap();
            session.permit_for_test(
                &participant,
                Some(Permit {
                    epoch: 1,
                    may_send: true,
                    may_receive: true,
                }),
            );
            session
                .attach(AttachmentId::new(name).unwrap(), participant)
                .unwrap();
        }
        for phone_first in [false, true] {
            let incoming = cut_leg(&session, "line", "native");
            let mut outgoing = cut_leg(&session, "native", "line");
            outgoing.publication = incoming.publication.clone();
            publish(&incoming.publication);
            assert!(unsealed_pair(&incoming, &outgoing, "native", "line"));
            let first = if phone_first { &outgoing } else { &incoming };
            session
                .subscribe(Edge {
                    source: first.from.clone(),
                    receiver: first.to.clone(),
                    track: first.track.clone(),
                })
                .unwrap();
            let witness = session
                .directed_witness(&first.from, &first.to, &first.track)
                .unwrap();
            assert!(first.granted.set(witness).is_ok());
            assert!(!unsealed_pair(&incoming, &outgoing, "native", "line"));
        }
    }

    #[test]
    fn retained_telephone_rotation_requires_an_enrolled_live_edge_and_grants_no_packets() {
        use connect_session_runtime::{Edge, ParticipantId, Permit, Runtime, SessionKey, TenantId};
        // Owner turns publish the routes that a selected direction reads.
        let runtime = Runtime::new(1, 4);
        let slot = runtime
            .open(SessionKey {
                tenant: TenantId::new("tenant").unwrap(),
                session: connect_session_runtime::SessionId::new("call").unwrap(),
            })
            .unwrap();
        let mut leg = runtime
            .turn(slot, 0, |session| {
                for name in ["native", "line"] {
                    let participant = ParticipantId::new(name).unwrap();
                    session.permit_for_test(
                        &participant,
                        Some(Permit {
                            epoch: 1,
                            may_send: true,
                            may_receive: true,
                        }),
                    );
                    session
                        .attach(AttachmentId::new(name).unwrap(), participant)
                        .unwrap();
                }
                let leg = cut_leg(session, "line", "native");
                session
                    .subscribe(Edge {
                        source: leg.from.clone(),
                        receiver: leg.to.clone(),
                        track: leg.track.clone(),
                    })
                    .unwrap();
                leg
            })
            .unwrap();
        publish(&leg.publication);
        assert!(!enrolled_direction(&leg));
        let edge = runtime
            .read(slot, |session| {
                session.directed_witness(&leg.from, &leg.to, &leg.track)
            })
            .unwrap()
            .unwrap();
        assert!(leg.granted.set(edge).is_ok());
        assert!(enrolled_direction(&leg));
        assert!(!leg.current(), "a sealed edge alone cannot admit a packet");
        let expiry = leg.expires;
        leg.expires = chrono::Utc::now();
        assert!(!enrolled_direction(&leg));
        leg.expires = expiry;
        let controller = Arc::new(AtomicU64::new(1));
        let epoch =
            |revision| Arc::new(Selected(controller.clone(), revision)) as Arc<dyn PacketEpoch>;
        let _ = leg
            .credential
            .stage(epoch(1), epoch(2), Arc::new(|| true))
            .unwrap();
        assert!(enrolled_direction(&leg));
        let _ = runtime
            .turn(slot, 1, |session| session.detach(&leg.to))
            .unwrap();
        assert!(
            !enrolled_direction(&leg),
            "withdrawn direction cannot rebind"
        );
    }

    #[test]
    fn retained_telephone_uses_both_current_deadlines_and_keeps_the_old_lease_bound() {
        let at = |s| chrono::DateTime::from_timestamp(s, 0).unwrap();
        let old = pair_expiry(Some(at(300)), Some(at(100))).unwrap();
        let new = pair_expiry(Some(at(300)), Some(at(200))).unwrap();
        assert_eq!((old, new), (at(100), at(200)));
        assert_eq!(pair_expiry(Some(at(300)), Some(at(400))).unwrap(), at(300));
        assert!(pair_expiry(None, Some(at(400))).is_err());
        assert!(pair_expiry(Some(at(300)), None).is_err());
    }

    #[test]
    fn retained_telephone_rebinds_the_native_member_without_extending_the_previous_signer() {
        use crate::canonical_media::test_owner::{owner, principal};
        use rvoip_core::ids::ConversationId;
        let previous = owner(
            "native",
            &ConversationId::from_string("room"),
            &SessionId::from_string("call"),
            &ConnectionId::from_string("retained"),
        );
        let now = chrono::Utc::now();
        let after_previous = now + chrono::Duration::minutes(6);
        let mut next = principal("native");
        next.expires_at = Some(now + chrono::Duration::minutes(10));
        let rebound = rebind_owner(&previous, &next, now).unwrap();
        for (before, after) in [
            (&previous.actor, &rebound.actor),
            (&previous.member, &rebound.member),
        ] {
            assert!(before.revalidate_principal(&next, after_previous).is_err());
            assert!(after.revalidate_principal(&next, after_previous).is_ok());
            assert!(after
                .revalidate_principal(&next, next.expires_at.unwrap())
                .is_err());
            assert_eq!(before.epoch(), after.epoch());
            assert_eq!(before.participant(), after.participant());
        }
        assert_eq!(previous.endpoint.endpoint(), rebound.endpoint.endpoint());
        assert_eq!(
            previous.connection.connection(),
            rebound.connection.connection()
        );
        assert!(rebind_owner(&previous, &principal("unrelated"), now).is_err());
    }

    #[test]
    fn retained_telephone_fences_queued_packets_and_revocation_cannot_restore_the_old_signer() {
        let prior = Binding(Some(Arc::default()));
        let queued = prior.clone();
        let controller = Arc::new(AtomicU64::new(1));
        let epoch = |n| Arc::new(Selected(controller.clone(), n)) as Arc<dyn PacketEpoch>;
        let live = Arc::new(AtomicBool::new(true));
        let check = live.clone();
        let next = prior
            .stage(
                epoch(1),
                epoch(2),
                Arc::new(move || check.load(Ordering::Acquire)),
            )
            .unwrap();
        assert!(prior.current() && queued.current());
        assert!(!next.selected() && !next.current());
        controller.store(2, Ordering::Release);
        assert!(!queued.current() && !prior.current());
        assert!(next.selected() && next.current());
        live.store(false, Ordering::Release);
        assert!(next.selected() && !next.current() && !queued.current());
    }
}
