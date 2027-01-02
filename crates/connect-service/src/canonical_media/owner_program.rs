//! The physical switch and packet permission share Core's publication bit.
//! The Session publishes the exact future route table before dispatching
//! the cut. Until the owner acknowledges it, only that pending table can
//! authorize media on the newly selected ports.
use super::{owner_continuation::Invocation, *};
mod credential;
use connect_session_runtime::{
    ConnectionId as AttachmentId, CutAttempt, DirectedEdgeWitness, RouteView, Session, TrackId,
};
use connect_store::Reading;
use rvoip_core::{
    orchestrator::participant_control::PeerCutPublication,
    staged_streams::{
        reliable_data::same_credential, PacketEpoch, SelectedRtpEdge, SelectedRtpPort,
    },
    stream_lifecycle::ReadyMediaBinding,
};
use std::sync::{atomic::Ordering, OnceLock};

#[derive(Default)]
pub(super) struct Routes(Published<Slots>);

#[derive(Clone, Default)]
struct Slots {
    active: Option<Arc<Program>>,
    prepared: Option<Arc<Program>>,
    /// Only on a device that joined a called phone.
    beside_phone: Option<Arc<beside_phone::BesidePhone>>,
}

impl Slots {
    fn beside_phone(&self) -> Option<&Arc<beside_phone::BesidePhone>> {
        self.beside_phone.as_ref().filter(|p| p.published())
    }

    fn visible(&self) -> Option<&Arc<Program>> {
        self.prepared
            .as_ref()
            .filter(|p| {
                p.epoch.audio.publication.is_published() && p.epoch.audio.credential.selected()
            })
            .or(self.active.as_ref())
    }
}

/// The end of a public programme: the move is saved and the device at the
/// other end is gone for good. Neither fact is ever taken back.
#[derive(Clone)]
struct Ending {
    peer: Peer,
    /// The device from before the move. It stays out of the call.
    before: ConnectionId,
    saved: Arc<std::sync::atomic::AtomicBool>,
}

#[derive(Clone)]
enum Peer {
    Native(Arc<PhysicalRetirement>),
    Telephone(tokio_util::sync::CancellationToken),
}

struct Program {
    /// The device that a public native move replaced. Any source other than
    /// this one and `peer` is not a matter of this programme.
    replaced: Option<ConnectionId>,
    /// When this programme has nothing left to decide.
    ending: Option<Ending>,
    /// What the retained person never chose to receive from the moving device.
    /// Their own later choice is a matter of their ordinary route.
    unchosen: Vec<Medium>,
    /// The other people who came along with the new device.
    others: Vec<Arc<Carried>>,
    sip: Option<super::sip_installed::RetainedProgramme>,
    principal: AuthenticatedPrincipal,
    owner: MediaOwner,
    peer: MediaOwner,
    incoming: Vec<SelectedRtpEdge>,
    outgoing: Vec<SelectedRtpPort>,
    epoch: Tracks,
    send: OnceLock<Tracks>,
    signed: Option<Signed>,
}

/// The two sign-ins that a public move between devices joined.
#[derive(Clone)]
struct Signed {
    replaced: ConnectionId,
    renewed: [Arc<std::sync::atomic::AtomicBool>; 2],
    saved: Arc<std::sync::atomic::AtomicBool>,
}

impl Signed {
    fn over(&self) -> bool {
        self.saved.load(Ordering::Acquire)
            && self.renewed.iter().any(|by| by.load(Ordering::Acquire))
    }
}

/// One direction between the new device and somebody other than the retained
/// person. The new device keeps it for both of them from the cut on, because
/// the ordinary route begins only when the result of the move has been saved.
struct Carried {
    principal: AuthenticatedPrincipal,
    receiver: MediaOwner,
    source: MediaOwner,
    edge: SelectedRtpEdge,
    epoch: Arc<Direction>,
    /// Set when the move is saved. This lease covers only the time before.
    saved: Arc<std::sync::atomic::AtomicBool>,
}

impl Carried {
    fn admits(
        &self,
        scope: &MediaScope<'_>,
        source: &MediaSource,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> bool {
        source.conversation == *self.source.member.conversation()
            && source.session == *self.source.presence.session()
            && source.participant == *self.source.member.participant()
            && source.membership_epoch == self.source.member.epoch()
            && source.connection == *self.source.connection.connection()
            && source.connection_generation == self.source.connection.generation()
            && self.edge.source.matches_source(source)
            && self.edge.target.matches(transport, binding)
            && scope.connection == self.receiver.connection.connection()
            && scope.conversation == self.receiver.member.conversation()
            && scope.session == self.receiver.presence.session()
            && same_credential(scope.principal, &self.principal)
            && !self.saved.load(Ordering::Acquire)
            && self.epoch.current()
    }
}

struct CarriedLease(Arc<Carried>);

impl MediaAuthorityLease for CarriedLease {
    fn authority(&self) -> &MediaOwner {
        &self.0.receiver
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.0.epoch.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        Some(self.0.epoch.clone())
    }
}

#[derive(Clone)]
struct Tracks {
    audio: Arc<Direction>,
    // Both ends share a pointer to a new role issuance. Already-issued
    // leases continue to reference their exact, permanently fenced epoch.
    renewed: Option<Arc<arc_swap::ArcSwapOption<Direction>>>,
    video: Option<Arc<Direction>>,
}

impl Tracks {
    fn for_port(&self, medium: Medium) -> ControlResult<Arc<Direction>> {
        match medium {
            Medium::Audio => Ok(self
                .renewed
                .as_ref()
                .and_then(|slot| slot.load_full())
                .unwrap_or_else(|| self.audio.clone())),
            Medium::Video => self.video.clone().ok_or(StreamControlError::Authority),
            _ => Err(StreamControlError::Authority),
        }
    }
}

struct Direction {
    credential: credential::Binding,
    private: Option<Arc<established_native::private_rtp::PrivateGroup>>,
    publication: PeerCutPublication,
    attempt: CutAttempt,
    view: Arc<RouteView>,
    from: AttachmentId,
    to: AttachmentId,
    track: TrackId,
    granted: OnceLock<DirectedEdgeWitness>,
    source_role: Option<connect_store::SessionLifetime>,
    telephone_role: Option<connect_store::RuntimeTelephoneRole>,
    retained: crate::back_reference::BackRef<Connection>,
    successor: Successor,
    expires: chrono::DateTime<chrono::Utc>,
    /// The same person's sound to the device that replaces `to`. It is staged
    /// with that move and says nothing before the switch.
    next: arc_swap::ArcSwapOption<Direction>,
}

/// The epoch of sound that somebody sent under one direction.
///
/// When the person at the other end moves once more, this direction ends with
/// their old device. A packet that came in just before still waits for the
/// mixer then. Its sender kept every right of their own and goes on sending to
/// the new device, so the packet stays valid while both hold. It grants no
/// listener anything: each one is decided anew when the packet is mixed.
struct Sent(Arc<Direction>);

impl PacketEpoch for Sent {
    fn current(&self) -> bool {
        self.0.current()
            || self
                .0
                .next
                .load()
                .as_ref()
                .is_some_and(|next| self.0.sender(Reading::InForce) && next.current())
    }
    fn paused(&self) -> bool {
        self.0.paused()
            || self
                .0
                .next
                .load()
                .as_ref()
                .is_some_and(|next| self.0.sender(Reading::MayResume) && next.paused())
    }
    fn identity(&self) -> usize {
        self.0.identity()
    }
    fn continues_as(&self, other: &dyn PacketEpoch) -> bool {
        self.identity() == other.identity()
            || self
                .0
                .next
                .load()
                .as_ref()
                .is_some_and(|next| next.identity() == other.identity())
    }
}

#[derive(Clone)]
enum Successor {
    Native {
        physical: crate::back_reference::BackRef<crate::canonical_runtime::Physical>,
        origin: Arc<NativeMediaOrigin>,
        private_membership: Option<Arc<connect_store::RuntimeControllerMembership>>,
        post_cut_video: bool,
    },
    Telephone(crate::back_reference::BackRef<owner_telephone::line::Line>),
}
impl Successor {
    fn current(
        &self,
        from: &AttachmentId,
        to: &AttachmentId,
        role: Option<&connect_store::RuntimeTelephoneRole>,
        reading: Reading,
    ) -> bool {
        match self {
            Self::Native {
                physical, origin, ..
            } => {
                role.is_none()
                    && origin.runtime_successor_current() == Some(true)
                    && physical
                        .upgrade()
                        .is_some_and(|p| !p.lifetime.is_cancelled())
            }
            Self::Telephone(line) => line
                .upgrade()
                .is_some_and(|a| a.permits_direction(from, to, role, reading)),
        }
    }
}

impl Direction {
    /// It was selected once and is not any more. It never comes back.
    fn ended(&self) -> bool {
        matches!(self.granted.get(), Some(edge) if !edge.current())
    }

    /// What is left of `authorized` when the device at the other end is gone:
    /// the sender's own sign-in, role and presence. The sender is either the
    /// person who stayed at this switch or the one who moved.
    fn sender(&self, reading: Reading) -> bool {
        let moved = matches!(&self.successor, Successor::Native { origin, .. }
            if origin.runtime_connection_id() == self.from.as_str());
        chrono::Utc::now() < self.expires
            && self.private.is_none()
            && self
                .source_role
                .as_ref()
                .is_none_or(|g| g.publication_direction(reading))
            && if moved {
                self.credential.current()
                    && self.successor.current(
                        &self.from,
                        &self.to,
                        self.telephone_role.as_ref(),
                        reading,
                    )
            } else {
                self.retained(reading)
            }
    }

    fn authorized(&self) -> bool {
        self.authority(Reading::InForce)
    }

    fn authority(&self, reading: Reading) -> bool {
        chrono::Utc::now() < self.expires
            && self.private.as_ref().is_none_or(|p| {
                p.permits_program()
                    && matches!(&self.successor, Successor::Native { origin, .. }
                    if origin.private_custody_current())
            })
            && self
                .source_role
                .as_ref()
                .is_none_or(|g| g.publication_direction(reading))
            && self
                .successor
                .current(&self.from, &self.to, self.telephone_role.as_ref(), reading)
            && self.retained(reading)
    }

    fn retained_current(&self) -> bool {
        self.retained(Reading::InForce)
    }

    fn retained(&self, reading: Reading) -> bool {
        self.retained.upgrade().is_some_and(|remote| {
            if remote.physical_retirement.peer_ended() || !self.credential.current() {
                return false;
            }
            if self.private.is_some() {
                // The sealed private pair already pins both credentials,
                // endpoints, expiry and cut. Its retained role and presence
                // must survive an unrelated signaling Writer withdrawing
                // the Registry's temporary Presence reader.
                let Successor::Native {
                    private_membership: Some(membership),
                    ..
                } = &self.successor
                else {
                    return false;
                };
                return !remote.private_audio_retired.load(Ordering::Acquire)
                    && remote.origin.session_offer_live() != Some(false)
                    && membership.private_retained(
                        &remote.origin,
                        self.from.as_str() == remote.origin.runtime_connection_id(),
                        reading,
                    );
            }
            if self.credential.rotated() {
                // The exact staged signer has its own retirement witness.
                // Its predecessor's presence reader retires at this cut.
                return true;
            }
            // A device that the Session owns says by itself whether it is
            // still live: its sign-in, its right and its presence end there
            // at once. Asking the registry's presence reader instead would
            // silence both directions for as long as an unrelated save
            // holds the conversation, because the save withdraws that
            // reader. Only an origin that no Session owns is read there.
            remote
                .origin
                .session_offer_live()
                .or_else(|| remote.origin.runtime_successor_current())
                .unwrap_or_else(|| {
                    remote.lifetime.snapshot().is_ok_and(|lifetime| {
                        lifetime
                            .as_ref()
                            .as_ref()
                            .is_some_and(|lease| lease.observe_original(&remote.origin).is_ok())
                    })
                })
        })
    }

    // The owner seals the exact edge inside Runtime::turn, which publishes
    // current routes on return and only then withdraws the pending table.
    // Packet readers can see a witness before the matching current table.
    // Keep enrollment and credential rotation on their stricter selected()
    // path. Neither a witness alone nor a different cut can admit media.
    fn packet_selected(&self) -> bool {
        let current = || self.view.admits(&self.from, &self.to, &self.track);
        if let Some(edge) = self.granted.get() {
            if current() {
                return edge.current();
            }
        }
        if let Some(routes) = self.view.pending(&self.attempt) {
            let admits = |table: &connect_session_runtime::RouteTable| {
                table.admits(&self.from, &self.to, &self.track)
            };
            // A turn may republish the same attempt with fewer edges.
            // Presence of its key alone cannot confirm this selection.
            if admits(&routes)
                && self
                    .view
                    .pending(&self.attempt)
                    .is_some_and(|latest| Arc::ptr_eq(&latest, &routes) || admits(&latest))
            {
                return self.granted.get().is_none_or(DirectedEdgeWitness::current);
            }
        }
        // Publication may have crossed either load. Only a live sealed edge
        // and the current route can authorize this final observation.
        self.granted
            .get()
            .is_some_and(|edge| current() && edge.current())
    }

    fn selected(&self) -> bool {
        if let Some(edge) = self.granted.get() {
            return edge.current() && self.view.admits(&self.from, &self.to, &self.track);
        }
        self.view
            .pending(&self.attempt)
            .is_some_and(|routes| routes.admits(&self.from, &self.to, &self.track))
    }
}

impl PacketEpoch for Direction {
    fn current(&self) -> bool {
        self.publication.is_published() && self.packet_selected() && self.authorized()
    }
    fn paused(&self) -> bool {
        self.publication.is_published()
            && self.packet_selected()
            && self.authority(Reading::MayResume)
    }
}

impl Ending {
    /// A saved public move whose other device has ended for good.
    fn over(&self, private: bool) -> bool {
        !private
            && self.saved.load(Ordering::Acquire)
            && match &self.peer {
                Peer::Native(device) => device.ended(),
                Peer::Telephone(line) => line.is_cancelled(),
            }
    }
}

fn carried(
    others: &[Arc<Carried>],
    scope: &MediaScope<'_>,
    source: &MediaSource,
    transport: Transport,
    binding: &ReadyMediaBinding,
) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
    let other = others
        .iter()
        .find(|other| other.admits(scope, source, transport, binding))?;
    Some(Ok(Arc::new(CarriedLease(other.clone()))))
}

impl Program {
    /// Only the other device's own end counts here, for whatever reason it left
    /// (`PhysicalRetirement::ended`). While it is still there, a lost right, an
    /// expiry or a changed role is a refusal. A private pair waits for its
    /// return. The ordinary route decides anew for whoever joins next, and
    /// `from_the_past` keeps the ended and the replaced device out.
    fn ended(&self) -> bool {
        let private = self.epoch.audio.private.is_some();
        self.ending
            .as_ref()
            .is_some_and(|ending| ending.over(private))
    }

    /// Whether this packet names the device that the move replaced, or the
    /// one that ended since. Both stay out of the call.
    fn from_the_past(&self, scope: &MediaScope<'_>) -> bool {
        matches!((&self.ending, &scope.purpose), (Some(ending), MediaPurpose::Receive { source })
            if source.connection == ending.before
                || source.connection == *self.peer.connection.connection())
    }

    /// The new device's own sound or picture, when the retained person never
    /// chose to receive it. Each person who came along holds their own
    /// direction. One that is current is enough to send, and which of them
    /// receives is still decided for each by itself. `None` says that the
    /// retained person's programme decides.
    fn to_others(
        self: &Arc<Self>,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>>> {
        let medium = binding.negotiated.requested.medium;
        if !matches!(scope.purpose, MediaPurpose::Publish)
            || self
                .send
                .get()
                .is_some_and(|send| send.for_port(medium).is_ok())
        {
            return None;
        }
        let mut own = self
            .others
            .iter()
            .filter(|other| {
                &other.edge.source.connection == self.owner.connection.connection()
                    && other.edge.source.binding.negotiated.requested.medium == medium
            })
            .peekable();
        let saved = own.peek()?.saved.load(Ordering::Acquire);
        if saved {
            // As for the receivers: the ordinary route decides from here on.
            return Some(None);
        }
        let granted = own.find(|other| {
            other.edge.source.matches(transport, binding)
                && scope.connection == self.owner.connection.connection()
                && scope.conversation == self.owner.member.conversation()
                && scope.session == self.owner.presence.session()
                && same_credential(scope.principal, &self.principal)
                && other.epoch.current()
        });
        Some(Some(
            granted
                .map(|other| {
                    Arc::new(Lease {
                        program: self.clone(),
                        sends: false,
                        epoch: other.epoch.clone(),
                    }) as Arc<dyn MediaAuthorityLease + Sync>
                })
                .ok_or(StreamControlError::Authority),
        ))
    }

    /// This programme names the exact sign-ins of the switch. Once the move is
    /// saved and one of them has been renewed, it can never decide again, and
    /// the ordinary route does with all its own checks. It only says that the
    /// server itself installed the renewal. A lost permission, a private talk
    /// or a move that is not saved never leads there.
    fn given_over(&self) -> Option<&Signed> {
        self.signed.as_ref().filter(|signed| signed.over())
    }

    fn unmapped_native_video(&self, scope: &MediaScope<'_>, transport: Transport) -> bool {
        let send = self.send.get();
        if !matches!(transport, Transport::Quic | Transport::WebTransport)
            || self.epoch.video.is_some()
            || send.is_some_and(|send| send.video.is_some())
            || self.sip.is_some()
            || !self.leaves_cameras(&self.incoming, Some(&*self.epoch.audio))
            || !self.leaves_cameras(&self.outgoing, send.map(|send| &*send.audio))
            || self.epoch.audio.private.is_some()
            || !matches!(
                &self.epoch.audio.successor,
                Successor::Native {
                    private_membership: None,
                    post_cut_video: true,
                    ..
                }
            )
            || scope.connection != self.owner.connection.connection()
            || scope.conversation != self.owner.member.conversation()
            || scope.session != self.owner.presence.session()
            || !same_credential(scope.principal, &self.principal)
        {
            return false;
        }
        match scope.purpose {
            MediaPurpose::Publish => true,
            MediaPurpose::Receive { source } => {
                source.connection == *self.peer.connection.connection()
                    && source.connection_generation == self.peer.connection.generation()
                    && source.conversation == *self.peer.member.conversation()
                    && source.session == *self.peer.presence.session()
                    && source.participant == *self.peer.member.participant()
                    && source.membership_epoch == self.peer.member.epoch()
            }
            MediaPurpose::Control => false,
        }
    }

    /// The move is saved, and this is what it selected for two devices. A
    /// changed role or a new choice ends such a direction, and it never comes
    /// back, so from then on the ordinary route or the live selection decides,
    /// with every check of its own.
    fn saved_public_move(&self) -> bool {
        matches!(
            &self.epoch.audio.successor,
            Successor::Native {
                origin,
                private_membership: None,
                ..
            } if origin.successor_stream_revision().is_some()
        ) && self.sip.is_none()
            && self.epoch.audio.private.is_none()
    }

    /// The camera that the switch left out follows the live selection while the
    /// voice beside it is current or only paused, or once a changed role ended
    /// that voice. The live selection asks every right of its own.
    fn still_decides_or_ended(&self, voice: &Direction) -> bool {
        voice.current() || voice.paused() || (voice.ended() && self.saved_public_move())
    }

    /// Somebody who only listened at the switch gave it no voice. Once the move
    /// is saved, their camera follows the live selection like any other.
    fn leaves_cameras<T>(&self, selected: &[T], voice: Option<&Direction>) -> bool {
        if selected.is_empty() {
            return self.saved_public_move();
        }
        voice.is_some_and(|voice| {
            voice.granted.get().is_some() && self.still_decides_or_ended(voice)
        })
    }

    /// The switch has nothing left of this medium for this purpose. A changed
    /// role or a new choice ended the direction it selected, or the one who
    /// would send only listened at the switch and got none.
    fn direction_ended(&self, scope: &MediaScope<'_>, medium: Medium) -> bool {
        let none_left = |tracks: &Tracks| match medium {
            Medium::Audio => tracks.audio.ended(),
            Medium::Video => tracks.video.as_ref().is_some_and(|picture| picture.ended()),
            _ => false,
        };
        let sent = matches!(medium, Medium::Audio | Medium::Video);
        let ended = match scope.purpose {
            MediaPurpose::Publish => self.send.get().map_or(sent, none_left),
            MediaPurpose::Receive { source } => {
                source.connection == *self.peer.connection.connection()
                    && ((sent && self.incoming.is_empty()) || none_left(&self.epoch))
            }
            MediaPurpose::Control => false,
        };
        ended && self.saved_public_move()
    }

    fn matches_packet(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> bool {
        let matching = match scope.purpose {
            MediaPurpose::Publish => self.outgoing.iter().any(|p| p.matches(transport, binding)),
            MediaPurpose::Receive { source } => {
                source.conversation == *self.peer.member.conversation()
                    && source.session == *self.peer.presence.session()
                    && source.participant == *self.peer.member.participant()
                    && source.membership_epoch == self.peer.member.epoch()
                    && source.connection == *self.peer.connection.connection()
                    && source.connection_generation == self.peer.connection.generation()
                    && self.incoming.iter().any(|edge| {
                        edge.target.matches(transport, binding)
                            && edge.source.matches_source(source)
                    })
            }
            MediaPurpose::Control => false,
        };
        matching
            && scope.connection == self.owner.connection.connection()
            && scope.conversation == self.owner.member.conversation()
            && scope.session == self.owner.presence.session()
            && same_credential(scope.principal, &self.principal)
    }

    // Core adopts the exact public B floor before it releases the compound
    // route cut. During that interval the warm grant no longer applies, and
    // the private preview A can never authorize B. Defer only this receiver
    // to Core's original FIFO. No lease survives or is granted by this check.
    fn pending_video_refusal(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        eligible: impl FnOnce(&Direction) -> bool,
    ) -> Option<StreamControlError> {
        let MediaPurpose::Receive { source } = scope.purpose else {
            return None;
        };
        let video = self.epoch.video.as_ref()?;
        if transport != Transport::WebRtc
            || binding.negotiated.requested.medium != Medium::Video
            || video.publication.is_published()
            || video.private.is_some()
            || video.granted.get().is_some()
            || self.sip.is_some()
            || !self.matches_packet(scope, transport, binding)
            || video.from.as_str() != source.connection.as_str()
            || video.to.as_str() != scope.connection.as_str()
            || video.track.as_str() != "video"
        {
            return None;
        }
        let allowed = eligible(video);
        // Publication may have won during the live direction checks. The
        // ordinary programme must decide then, including any revocation.
        if video.publication.is_published() {
            return None;
        }
        Some(if allowed {
            StreamControlError::NotReady
        } else {
            StreamControlError::Authority
        })
    }

    fn admit(
        self: &Arc<Self>,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>> {
        let publishing = matches!(scope.purpose, MediaPurpose::Publish);
        let epoch = if publishing {
            self.send.get().ok_or(StreamControlError::Authority)?
        } else {
            &self.epoch
        }
        .for_port(binding.negotiated.requested.medium)?;
        if !self.matches_packet(scope, transport, binding) {
            return Err(StreamControlError::Authority);
        }
        let sends = publishing && binding.negotiated.requested.medium == Medium::Audio;
        if !epoch.current() {
            // A change of the Session is being saved. The packet may wait for
            // it, within its own age.
            let waits = epoch.paused().then(|| {
                scope.paused_by(if sends {
                    Arc::new(Sent(epoch.clone()))
                } else {
                    epoch.clone()
                })
            });
            if publishing {
                if let Some(sip) = &self.sip {
                    return sip.publish(scope, transport, binding);
                }
            }
            return Err(waits.unwrap_or(StreamControlError::Authority));
        }
        Ok(Arc::new(Lease {
            program: self.clone(),
            sends,
            epoch,
        }))
    }
}

struct Lease {
    program: Arc<Program>,
    /// This lease admits sound from the device that owns the programme.
    sends: bool,
    epoch: Arc<Direction>,
}

impl MediaAuthorityLease for Lease {
    fn authority(&self) -> &MediaOwner {
        &self.program.owner
    }
    fn expires_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        Some(self.epoch.expires)
    }
    fn packet_epoch(&self) -> Option<Arc<dyn PacketEpoch>> {
        if self.sends {
            return Some(Arc::new(Sent(self.epoch.clone())));
        }
        Some(self.epoch.clone())
    }
}

impl Routes {
    #[cfg(feature = "test-support")]
    pub(super) fn check_independent_sip_publisher(
        self: &Arc<Self>,
        retired: &ConnectionId,
    ) -> Box<dyn Fn() -> bool + Send + Sync> {
        let program = self.0.snapshot().unwrap().visible().unwrap().clone();
        let native = program.send.get().unwrap().for_port(Medium::Audio).unwrap();
        assert!(
            !native.current(),
            "the native sibling must have lost its direction"
        );
        let port = program
            .outgoing
            .iter()
            .find(|p| p.binding.negotiated.requested.medium == Medium::Audio)
            .unwrap()
            .clone();
        let routes = self.clone();
        let admit = move |probe: Option<&ConnectionId>| {
            let scope = MediaScope {
                connection: program.owner.connection.connection(),
                conversation: program.owner.member.conversation(),
                session: program.owner.presence.session(),
                principal: &program.principal,
                purpose: MediaPurpose::Publish,
                paused: None,
            };
            if let Some(other) = probe {
                program
                    .sip
                    .as_ref()
                    .unwrap()
                    .check_publisher_limits(&scope, &port, other);
            }
            routes.admit(&scope, port.transport, &port.binding)
        };
        let authorized = admit(Some(retired)).unwrap().unwrap();
        assert!(!authorized.authority().may_control && !authorized.authority().may_route_source);
        let packet = authorized.packet_epoch().unwrap();
        assert!(packet.current());
        Box::new(move || {
            !packet.current() && matches!(admit(None), Some(Err(StreamControlError::Authority)))
        })
    }

    #[cfg(feature = "test-support")]
    pub(super) fn retained_sip_evidence(&self) -> Option<serde_json::Value> {
        Some(self.0.snapshot().ok()?.visible()?.sip.as_ref()?.evidence())
    }

    /// Repeated private moves borrow the serving owner's sealed direction.
    /// A new projection would revoke the old receiver before confirmation.
    pub(super) fn private_witness(
        &self,
        group: &Arc<established_native::private_rtp::PrivateGroup>,
        from: &AttachmentId,
        to: &AttachmentId,
    ) -> Option<DirectedEdgeWitness> {
        let slots = self.0.snapshot().ok()?;
        let program = slots.visible()?;
        let audio = &program.epoch.audio;
        if &audio.from != from
            || &audio.to != to
            || program.epoch.video.is_some()
            || !Arc::ptr_eq(audio.private.as_ref()?, group)
            || !audio.current()
        {
            return None;
        }
        audio.granted.get().cloned()
    }

    pub(super) fn retained_sip(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        ordinary: Ordinary<'_>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let slots = self.0.snapshot().ok()?;
        slots
            .beside_phone()
            .and_then(|p| p.with_phone(scope, transport, binding, ordinary))
            .or_else(|| {
                let program = slots.visible().filter(|program| !program.ended())?;
                program.sip.as_ref()?.admit(scope, transport, binding)
            })
    }

    pub(super) fn admit(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let slots = match self.0.snapshot() {
            Ok(slots) => slots,
            Err(_) => return Some(Err(StreamControlError::Authority)),
        };
        if transport == Transport::WebRtc && binding.negotiated.requested.medium == Medium::Video {
            if let Some(program) = slots
                .prepared
                .as_ref()
                .filter(|_| slots.active.is_none() && slots.beside_phone.is_none())
            {
                if let Some(error) =
                    program.pending_video_refusal(scope, transport, binding, |video| {
                        let Successor::Native {
                            origin,
                            private_membership: None,
                            ..
                        } = &video.successor
                        else {
                            return false;
                        };
                        origin.runtime_connection_id() == scope.connection.as_str()
                            && origin.generation() == binding.connection_generation
                            && video.selected()
                            && video.authorized()
                    })
                {
                    return Some(Err(error));
                }
            }
        }
        let none = &|| None;
        Self::admit_snapshot(Ok(slots), scope, transport, binding, none, || {
            Err(StreamControlError::Authority)
        })
    }

    pub(super) fn admit_installed(
        &self,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        ordinary: Ordinary<'_>,
        camera: impl FnOnce() -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        Self::admit_snapshot(
            self.0.snapshot(),
            scope,
            transport,
            binding,
            ordinary,
            camera,
        )
    }

    fn admit_snapshot(
        snapshot: Result<Arc<Slots>, ()>,
        scope: &MediaScope<'_>,
        transport: Transport,
        binding: &ReadyMediaBinding,
        ordinary: Ordinary<'_>,
        camera: impl FnOnce() -> ControlResult<Arc<dyn MediaAuthorityLease + Sync>>,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        match snapshot {
            Ok(slots) => {
                if let Some(result) = slots
                    .beside_phone()
                    .and_then(|p| p.with_phone(scope, transport, binding, ordinary))
                {
                    return Some(result);
                }
                let Some(program) = slots.visible() else {
                    return slots.beside_phone()?.admit(scope, transport, binding);
                };
                if program.ended() {
                    return program
                        .from_the_past(scope)
                        .then_some(Err(StreamControlError::Authority));
                }
                // A confirmed return owns a separate exact programme.
                if program
                    .epoch
                    .audio
                    .private
                    .as_ref()
                    .is_some_and(|p| p.released())
                {
                    return None;
                }
                if let Some(result) = program
                    .sip
                    .as_ref()
                    .and_then(|sip| sip.admit(scope, transport, binding))
                {
                    return Some(result);
                }
                // An audio-only cut did not transfer either camera. A later
                // signed subscription and unmute are controlled by the live
                // native selection, including the exact port and queue epoch.
                // Hand off only this unclaimed medium. A failed transferred
                // direction must never fall through to another authority.
                if binding.negotiated.requested.medium == Medium::Video
                    && program.unmapped_native_video(scope, transport)
                {
                    return Some(camera());
                }
                if let (Some(replaced), MediaPurpose::Receive { source }) =
                    (&program.replaced, &scope.purpose)
                {
                    // It stays out, whoever would decide about the others.
                    if source.connection == *replaced {
                        return Some(Err(StreamControlError::Authority));
                    }
                    if program
                        .unchosen
                        .contains(&binding.negotiated.requested.medium)
                    {
                        return None;
                    }
                    if source.connection != *program.peer.connection.connection() {
                        // The switch joined these two, or it had nothing to do
                        // with them and their ordinary route decides.
                        return carried(&program.others, scope, source, transport, binding);
                    }
                }
                if let Some(decided) = program.to_others(scope, transport, binding) {
                    return decided;
                }
                if program.direction_ended(scope, binding.negotiated.requested.medium) {
                    return None;
                }
                // Whatever is left concerns the two people of the switch.
                if let Some(signed) = program.given_over() {
                    return match &scope.purpose {
                        MediaPurpose::Receive { source }
                            if source.connection == signed.replaced =>
                        {
                            Some(Err(StreamControlError::Authority))
                        }
                        _ if binding.negotiated.requested.medium == Medium::Video => Some(camera()),
                        _ => None,
                    };
                }
                Some(program.admit(scope, transport, binding))
            }
            Err(_) => Some(Err(StreamControlError::Authority)),
        }
    }

    /// For somebody who hears the device that owns this programme. No answer
    /// means that their ordinary route decides, never that they are refused.
    pub(super) fn admit_other(
        &self,
        scope: &MediaScope<'_>,
        source: &MediaSource,
        transport: Transport,
        binding: &ReadyMediaBinding,
    ) -> Option<ControlResult<Arc<dyn MediaAuthorityLease + Sync>>> {
        let slots = self.0.snapshot().ok()?;
        let others = match slots.visible() {
            Some(program) if program.ended() => return None,
            Some(program) => program.others.as_slice(),
            None => slots.beside_phone()?.others(),
        };
        carried(others, scope, source, transport, binding)
    }

    fn prepare(&self, program: Arc<Program>) -> ControlResult<()> {
        let mut slots = self.0.try_lock().map_err(|error| match error {
            std::sync::TryLockError::WouldBlock => StreamControlError::MetadataBusy,
            std::sync::TryLockError::Poisoned(_) => StreamControlError::Authority,
        })?;
        if slots.prepared.as_ref().is_some_and(|p| {
            !p.epoch.audio.publication.is_published() || !p.epoch.audio.credential.selected()
        }) {
            return Err(StreamControlError::Authority);
        }
        slots.active = slots.visible().cloned();
        slots.prepared = Some(program);
        Ok(())
    }
    /// The person who owns these routes stays while the one they talk to moves
    /// from `replaced`. Their sound already on the way follows the switch. An
    /// attempt that never switches stays unpublished and changes nothing.
    fn keep_sending(&self, replaced: &str, next: &Arc<Direction>) {
        let Ok(slots) = self.0.snapshot() else {
            return;
        };
        let sent = slots
            .active
            .as_ref()
            .and_then(|program| program.send.get())
            .and_then(|send| send.for_port(Medium::Audio).ok());
        if let Some(sent) = sent.filter(|sent| {
            sent.private.is_none()
                && next.private.is_none()
                && sent.from == next.from
                && sent.track == next.track
                && sent.to.as_str() == replaced
        }) {
            sent.next.store(Some(next.clone()));
        }
    }
    fn withdraw(&self, program: &Arc<Program>) {
        if let Ok(mut slots) = self.0.lock() {
            if slots
                .prepared
                .as_ref()
                .is_some_and(|p| Arc::ptr_eq(p, program))
            {
                slots.prepared = None;
            }
        }
    }
}

/// A staged pair is invisible to both peers until the one Core release.
mod beside_phone;
use beside_phone::Ordinary;
pub(super) mod listening;
mod pair;
pub(super) mod renewal;
pub(super) use pair::Pair;
mod party;
pub(super) use party::Party;

impl Routes {
    /// Select from the programme Core actually published. The warm ports
    /// belong to this conversation but cannot authorize release themselves.
    pub(super) fn released_video(
        &self,
        target: &rvoip_core::staged_streams::direct_subscriptions::PublicVideoWarmTarget,
        source: &MediaSource,
    ) -> ControlResult<(
        ReadyMediaBinding,
        Arc<dyn PacketEpoch>,
        chrono::DateTime<chrono::Utc>,
    )> {
        let deny = || StreamControlError::Authority;
        let slots = self.0.snapshot().map_err(|_| deny())?;
        let program = slots.visible().ok_or_else(deny)?;
        let (binding, epoch) = Self::video_binding(program, target, source)?;
        if !epoch.current() {
            return Err(deny());
        }
        Ok((binding.clone(), epoch.clone(), epoch.expires))
    }

    /// A queued public receiver can follow its own publication only. Even
    /// another move of the same device and track has a different original.
    pub(super) fn receiver_generation(
        &self,
        original: &connect_session_runtime::OriginalId,
        scope: &rvoip_core::staged_streams::direct_subscriptions::PostCutPublicVideoScope,
        pending: bool,
    ) -> bool {
        self.original_receiver(original, scope, pending).is_some()
    }

    fn original_receiver(
        &self,
        original: &connect_session_runtime::OriginalId,
        scope: &rvoip_core::staged_streams::direct_subscriptions::PostCutPublicVideoScope,
        pending: bool,
    ) -> Option<()> {
        let slots = self.0.snapshot().ok()?;
        let program = if pending {
            slots
                .prepared
                .as_ref()
                .filter(|_| slots.active.is_none() && slots.beside_phone.is_none())?
        } else {
            slots.visible()?
        };
        let (_, epoch) = Self::video_binding(program, scope.target(), scope.source()).ok()?;
        if &epoch.attempt.original != original
            || epoch.private.is_some()
            || program.sip.is_some()
            || epoch.from.as_str() != scope.source().connection.as_str()
            || epoch.to.as_str() != scope.frontier().target_connection().as_str()
            || epoch.track.as_str() != "video"
        {
            return None;
        }
        let Successor::Native {
            origin,
            private_membership: None,
            ..
        } = &epoch.successor
        else {
            return None;
        };
        if origin.runtime_connection_id() != epoch.to.as_str()
            || origin.generation() != scope.target().connection_generation
        {
            return None;
        }
        if pending {
            (epoch.granted.get().is_none()
                && epoch.selected()
                && epoch.authorized()
                && !epoch.publication.is_published())
            .then_some(())
        } else {
            epoch.current().then_some(())
        }
    }

    fn video_binding<'a>(
        program: &'a Program,
        target: &rvoip_core::staged_streams::direct_subscriptions::PublicVideoWarmTarget,
        source: &MediaSource,
    ) -> ControlResult<(&'a ReadyMediaBinding, &'a Arc<Direction>)> {
        let deny = || StreamControlError::Authority;
        let epoch = program.epoch.video.as_ref().ok_or_else(deny)?;
        let mut matches = program.incoming.iter().filter(|edge| {
            let b = &edge.target.binding;
            edge.target.transport == Transport::WebRtc
                && edge.source.matches_source(source)
                && b.negotiated.requested.medium == Medium::Video
                && b.negotiated.requested.logical_id == target.logical_id
                && b.transport_id == target.transport_id
                && b.generation == target.stream_generation
                && b.connection_generation == target.connection_generation
        });
        let binding = &matches.next().ok_or_else(deny)?.target.binding;
        if matches.next().is_some() {
            return Err(deny());
        }
        Ok((binding, epoch))
    }
}

#[cfg(feature = "test-support")]
impl Routes {
    /// The epoch of sound that the owner of these routes sends right now,
    /// admitted as its next packet would be.
    fn sound_on_the_way(&self) -> Option<Arc<dyn PacketEpoch>> {
        let slots = self.0.snapshot().ok()?;
        let program = slots.active.as_ref()?;
        let port = program
            .outgoing
            .iter()
            .find(|port| port.binding.negotiated.requested.medium == Medium::Audio)?;
        let scope = MediaScope {
            connection: program.owner.connection.connection(),
            conversation: program.owner.member.conversation(),
            session: program.owner.presence.session(),
            principal: &program.principal,
            purpose: MediaPurpose::Publish,
            paused: None,
        };
        program
            .admit(&scope, port.transport, &port.binding)
            .ok()?
            .packet_epoch()
    }

    pub(super) fn private_directions(&self, target: &str, peer: &str) -> Option<(bool, bool)> {
        let slots = self.0.snapshot().ok()?;
        let route = slots.visible()?;
        let inbound = &route.epoch.audio;
        let outbound = &route.send.get()?.audio;
        (inbound.to.as_str() == target
            && inbound.from.as_str() == peer
            && outbound.from == inbound.to
            && outbound.to == inbound.from
            && Arc::ptr_eq(inbound.private.as_ref()?, outbound.private.as_ref()?))
        .then(|| (inbound.current(), outbound.current()))
    }

    pub(super) fn pending_private_pair(
        &self,
        target: &str,
        other: &str,
    ) -> connect_protocol::Result<bool> {
        let deny = connect_protocol::Error::forbidden;
        let peer = AttachmentId::new(other).map_err(|_| deny())?;
        let slots = self.0.snapshot().map_err(|_| deny())?;
        let route = slots.visible().ok_or_else(deny)?;
        let inbound = &route.epoch.audio;
        let outbound = &route.send.get().ok_or_else(deny)?.audio;
        if inbound.to.as_str() != target
            || outbound.from != inbound.to
            || outbound.to != inbound.from
            || !inbound.current()
            || !outbound.current()
            || !Arc::ptr_eq(
                inbound.private.as_ref().ok_or_else(deny)?,
                outbound.private.as_ref().ok_or_else(deny)?,
            )
        {
            return Err(deny());
        }
        let selected = inbound.view.pending(&inbound.attempt).ok_or_else(deny)?;
        let hears = selected.admits(&peer, &inbound.to, &inbound.track);
        let heard = selected.admits(&outbound.from, &peer, &outbound.track);
        if hears != heard || hears != (peer == inbound.from) {
            return Err(deny());
        }
        Ok(hears)
    }
}

#[cfg(test)]
mod deciding_tests;
#[cfg(test)]
mod ending_tests {
    use super::*;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn only_a_saved_public_move_ends_and_only_with_its_other_device() {
        type End = fn(&Peer);
        let detached: End = |peer| match peer {
            Peer::Native(device) => device.detach(),
            Peer::Telephone(line) => line.cancel(),
        };
        let lost: End = |peer| match peer {
            Peer::Native(device) => {
                let lifetime = CancellationToken::new();
                device.bind(&lifetime);
                lifetime.cancel();
            }
            Peer::Telephone(line) => line.cancel(),
        };
        for (peer, end) in [
            (Peer::Native(Default::default()), detached),
            (Peer::Native(Default::default()), lost),
            (Peer::Telephone(CancellationToken::new()), lost),
        ] {
            let ending = Ending {
                peer,
                before: ConnectionId::from_string("before"),
                saved: Default::default(),
            };
            ending.saved.store(true, Ordering::Release);
            assert!(!ending.over(false), "the other device still serves");
            end(&ending.peer);
            assert!(ending.over(false));
            assert!(!ending.over(true), "a private pair waits for its return");
            ending.saved.store(false, Ordering::Release);
            assert!(!ending.over(false), "the move is not saved yet");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_renewed_sign_in_ends_the_programme_only_once_the_move_is_saved() {
        for who in 0..2 {
            let signed = Signed {
                replaced: ConnectionId::from_string("replaced"),
                renewed: Default::default(),
                saved: Default::default(),
            };
            assert!(!signed.over());
            signed.renewed[who].store(true, Ordering::Release);
            assert!(!signed.over(), "the move is not saved");
            signed.saved.store(true, Ordering::Release);
            assert!(signed.over());
        }
        // A saved move alone changes nothing either.
        let signed = Signed {
            replaced: ConnectionId::from_string("replaced"),
            renewed: Default::default(),
            saved: Arc::new(true.into()),
        };
        assert!(!signed.over());
    }
}
