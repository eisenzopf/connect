//! Everybody besides the retained person who hears the moving device or is
//! heard by it. The pair with the retained person stays mandatory. One of
//! these directions moves along only while its own subscription is the one
//! that was captured, and only with a right of the new device's own.
use super::{owner_move::NativeMove, *};
use crate::{canonical_runtime::Runtime, lock_release, session_runtime::SessionRuntime};
use connect_protocol::{Error, Result};
use connect_session_runtime::{
    AttachmentState, ConnectionId as Attachment, CutPlan, DirectedEdgeWitness, Edge, Effect, Floor,
    Session, TrackId,
};
use connect_store::{NativeMediaRead, NativeRecoveryWait};
use rvoip_core::{
    ids::StreamId,
    orchestrator::participant_control::{
        ManagedAudioDeviceReplacementPlan, ParticipantControlError,
    },
    staged_streams::metadata_release,
};
use tokio_util::sync::CancellationToken;

/// One subscription as it was with the device that is replaced.
pub(super) struct Other {
    pub(super) from: Attachment,
    pub(super) to: Attachment,
    /// Sound and picture between the same two people are two subscriptions.
    pub(super) track: TrackId,
    witness: DirectedEdgeWitness,
}

#[derive(Default)]
pub(super) struct Others {
    edges: Vec<Other>,
    /// Core still names a person's choice, but nothing may flow for it: the
    /// stream does not exist yet, or that person lost their part in it. It is
    /// kept for them and admits nothing.
    choices: BTreeSet<Edge>,
    /// The stream revision of each uninvolved person when the plan was made.
    revisions: BTreeMap<ConnectionId, u64>,
    /// These are exactly the directions of the issued plan. Before that they
    /// only name whom the preparation may ask about.
    settled: bool,
    /// The result of the move is saved. From then on the ordinary routes
    /// answer for these people, with every check an ordinary route makes.
    saved: Arc<std::sync::atomic::AtomicBool>,
}

impl Others {
    pub(super) fn saved(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.saved.clone()
    }

    pub(super) fn capture(
        s: &Session,
        old: &Attachment,
        retained: &Attachment,
        video: bool,
    ) -> Self {
        let edges = touching(s, old, retained, video)
            .filter_map(|edge| {
                Some(Other {
                    witness: s.directed_witness(&edge.source, &edge.receiver, &edge.track)?,
                    track: edge.track.clone(),
                    from: edge.source.clone(),
                    to: edge.receiver.clone(),
                })
            })
            .collect();
        Self {
            edges,
            ..Self::default()
        }
    }

    fn find(&self, from: &Attachment, to: &Attachment, track: &TrackId) -> Option<&Other> {
        self.edges
            .iter()
            .find(|e| &e.from == from && &e.to == to && &e.track == track)
    }

    /// Withdrawn and made again is another subscription.
    pub(super) fn holds(
        &self,
        s: &Session,
        from: &Attachment,
        to: &Attachment,
        track: &TrackId,
    ) -> bool {
        self.find(from, to, track).is_some_and(|captured| {
            captured.witness.current()
                && s.directed_witness(from, to, track)
                    .is_some_and(|now| now.generation() == captured.witness.generation())
        })
    }

    pub(super) fn chose(&self, from: &Attachment, to: &Attachment, track: &TrackId) -> bool {
        self.choices.contains(&Edge {
            source: from.clone(),
            receiver: to.clone(),
            track: track.clone(),
        })
    }

    /// Core may go on naming this picture, and nothing flows for it.
    pub(super) fn names_picture(&self, from: &ConnectionId, to: &ConnectionId) -> bool {
        self.choices.iter().any(|edge| {
            edge.track.as_str() == "video"
                && edge.source.as_str() == from.as_str()
                && edge.receiver.as_str() == to.as_str()
        })
    }

    /// Somebody besides the retained person receives this track of `from`.
    pub(super) fn received_from(&self, from: &Attachment, track: &str) -> bool {
        self.edges
            .iter()
            .any(|e| &e.from == from && e.track.as_str() == track)
    }

    pub(super) fn current(&self) -> bool {
        self.edges.iter().all(|e| e.witness.current())
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Other> {
        self.edges.iter()
    }

    /// The issued plan names these directions and no other. `edges` leaves out
    /// the retained person and still names the replaced device.
    pub(super) fn match_plan<'a>(&self, edges: impl Iterator<Item = &'a Edge>) -> bool {
        let mut count = 0;
        let mut known = true;
        for edge in edges {
            count += 1;
            known &= !self.settled
                || self
                    .find(&edge.source, &edge.receiver, &edge.track)
                    .is_some();
        }
        known && (!self.settled || count == self.edges.len())
    }
}

/// The tracks that can move along with a device. A picture does so only in a
/// move whose command maps the camera or a receiver of one.
pub(super) fn is_moved(edge: &Edge, video: bool) -> bool {
    match edge.track.as_str() {
        "audio" => true,
        "video" => video,
        _ => false,
    }
}

fn touching<'a>(
    s: &'a Session,
    old: &'a Attachment,
    retained: &'a Attachment,
    video: bool,
) -> impl Iterator<Item = &'a Edge> {
    s.edges().filter(move |edge| {
        is_moved(edge, video)
            && ((&edge.source == old && &edge.receiver != retained)
                || (&edge.receiver == old && &edge.source != retained))
    })
}

/// Why the plan that the Session issued was not cut, when that can change.
pub(super) enum Stale {
    /// This person's newest selection has not reached the Session yet.
    Behind(Arc<Connection>),
}

enum Standing {
    Carried(Other),
    /// They lost it themselves. Only this direction is left out.
    Lost,
    Behind(Arc<Connection>),
}

/// What Core shows, before anybody's right to it is asked.
#[derive(Default)]
pub(super) struct Pictures {
    /// They watch the camera of the device that is replaced.
    viewers: BTreeSet<Attachment>,
    /// The replaced device watches them on a receiver that the command maps.
    watched: BTreeSet<Attachment>,
    /// It watches them on a receiver that the command leaves out.
    unmapped: BTreeSet<Attachment>,
}

/// A camera that the old device watches has no receiver in the command.
fn unmapped_picture() -> Error {
    tracing::warn!(stage = "unmapped-video", "Replacement cut refused");
    Error::forbidden()
}

fn attachment(id: &ConnectionId) -> Result<Attachment> {
    Attachment::new(id.as_str()).map_err(|_| Error::forbidden())
}

fn beside_a_listener() -> Error {
    Error::new(
        "unsupported-operation",
        "A phone cannot take over, or be left, while the person who stays may only listen",
    )
}

impl NativeMove {
    /// Audio and mapped pictures in the ordinary call, to a device that is not
    /// a telephone. Every other kind of move still refuses a further listener
    /// or speaker, and so does a target that its client prepared beforehand,
    /// unless it moves audio between native devices only.
    pub(super) fn moves_others(&self) -> bool {
        use connect_protocol::provisioning::EndpointTransport;
        let native = match self.endpoint.transport {
            EndpointTransport::Quic | EndpointTransport::Webtransport => true,
            EndpointTransport::Webrtc => false,
            _ => return false,
        };
        self.source.phone().is_none() && self.private.is_none()
            // Beside a called phone only sound comes along, and only native.
            && (self.sip.is_none()
                || (self.retained.is_phone() && native && self.video.is_none()))
            && (self.provisional.is_none() || (native && self.video.is_none()))
    }

    /// Each picture that the issued plan joins to the new device, as
    /// (receiver, source).
    pub(super) fn issued_pictures(
        &self,
        issued: &CutPlan,
    ) -> BTreeSet<(ConnectionId, ConnectionId)> {
        let name = |id: &Attachment| ConnectionId::from_string(id.as_str());
        let picture = |edge: &&Edge| edge.track.as_str() == "video";
        let new = &self.candidate;
        let watched = issued.add_receivers.iter().filter(picture);
        let viewers = issued.switch_sources.iter().filter(picture);
        watched
            .map(|e| (new.clone(), name(&e.source)))
            .chain(viewers.map(|e| (name(&e.receiver), new.clone())))
            .collect()
    }

    /// A phone takes over from one device beside one person, and nobody else
    /// comes along. Asked before the phone is called, and again at the switch,
    /// because somebody may begin to listen or to speak while it rings.
    pub(super) fn phone_moves_alone(&self, runtime: &Runtime) -> Result<()> {
        use connect_protocol::provisioning::EndpointTransport;
        if self.source.phone().is_none() && self.endpoint.transport != EndpointTransport::Telephone
        {
            return Ok(());
        }
        // A phone is no part of a move beside somebody without a voice, and the
        // switch refuses it. Say so before anybody's phone rings.
        if self.edges.remote_silent() {
            return Err(beside_a_listener());
        }
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        owner
            .read(self.slot, |s| self.phone_moves_alone_in(s))
            .map_err(|_| Error::forbidden())?
    }

    /// The initial INVITE checks the same directions inside its existing
    /// candidate read. Other listeners of the retained party do not move.
    pub(super) fn phone_moves_alone_in(&self, s: &Session) -> Result<()> {
        let [old, retained, _] = self.ends()?;
        // Pictures count too, although the command maps none for a phone.
        if touching(s, &old, &retained, true).next().is_some() {
            return Err(Error::new(
                "unsupported-operation",
                "A phone cannot take over while somebody else hears or sees this person, or is heard or seen by them",
            ));
        }
        Ok(())
    }

    /// The person who stays may only listen by now. The INVITE asks it once more,
    /// because their role may have changed since the move was admitted.
    pub(super) fn kept_listens(&self, s: &Session) -> bool {
        self.ends().is_ok_and(|[_, kept, _]| {
            s.attachment(&kept).is_some_and(|a| {
                s.listens_only(&kept, &a.participant, a.membership_epoch)
                    .is_some()
            })
        })
    }

    fn ends(&self) -> Result<[Attachment; 3]> {
        let id = |id: &str| Attachment::new(id).map_err(|_| Error::forbidden());
        Ok([
            id(self.source.origin.runtime_connection_id())?,
            id(self.retained.origin.runtime_connection_id())?,
            id(self.candidate.as_str())?,
        ])
    }

    /// Ask the Session again who hears the moving device and whom it hears.
    pub(super) fn recapture_others(&self, runtime: &Runtime) -> Result<()> {
        if !self.moves_others() {
            return Ok(());
        }
        let [old, retained, _] = self.ends()?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let next = owner
            .read(self.slot, |s| {
                Others::capture(s, &old, &retained, self.video.is_some())
            })
            .map_err(|_| Error::forbidden())?;
        self.edges.set_others(next);
        Ok(())
    }

    /// Make Core and the Session cut one set. Each direction that Core selected
    /// is carried, or left out because that person lost it, or refuses the move.
    pub(super) fn settle_others(
        &self,
        runtime: &Runtime,
        plan: ManagedAudioDeviceReplacementPlan,
        issued: &CutPlan,
        pictures: &Pictures,
    ) -> Result<std::result::Result<(ManagedAudioDeviceReplacementPlan, CutPlan), Stale>> {
        if !self.moves_others() {
            return Ok(Ok((plan, issued.clone())));
        }
        let [old, retained, new] = self.ends()?;
        let owner = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let mut next = Others {
            revisions: self.revisions(&plan),
            settled: true,
            ..Default::default()
        };
        let track = TrackId::new("audio").map_err(|_| Error::forbidden())?;
        let was = |id: &Attachment| if id == &new { old.clone() } else { id.clone() };
        let mut selected = BTreeSet::new();
        let mut live = BTreeSet::new();
        let mut further = false;
        // What Core decided about, named as the Session still names it.
        let mut answered = BTreeSet::new();
        for edge in plan.media().selected_audio() {
            let pair = (edge.receiver.clone(), edge.source.clone());
            let (to, from) = (attachment(&edge.receiver)?, attachment(&edge.source)?);
            let other = if edge.receiver == self.candidate {
                &edge.source
            } else {
                &edge.receiver
            };
            let mut carried = edge.live;
            if other.as_str() != retained.as_str() {
                further = true;
                if edge.live {
                    let now = Edge {
                        source: from.clone(),
                        receiver: to.clone(),
                        track: track.clone(),
                    };
                    let before = Edge {
                        source: was(&from),
                        receiver: was(&to),
                        track: track.clone(),
                    };
                    answered.insert(before.clone());
                    let standing = self
                        .standing(runtime, owner, other, before, &now)
                        .inspect_err(|_| {
                            tracing::warn!(stage = "carried-standing", "Replacement cut refused")
                        })?;
                    match standing {
                        Standing::Carried(edge) => next.edges.push(edge),
                        Standing::Lost => {
                            tracing::debug!(
                                stage = "carried-lost",
                                "Left one person's audio out of a move"
                            );
                            continue;
                        }
                        Standing::Behind(entry) => {
                            tracing::debug!(
                                stage = "carried-behind",
                                "Replacement cut waits for a selection"
                            );
                            return Ok(Err(Stale::Behind(entry)));
                        }
                    }
                } else {
                    next.choices.insert(Edge {
                        source: from.clone(),
                        receiver: to.clone(),
                        track: track.clone(),
                    });
                }
            } else if !edge.live {
                carried = false;
            }
            selected.insert(pair);
            // The Session has no route of a called phone to keep or to drop.
            if carried && !(self.retained.is_phone() && other.as_str() == retained.as_str()) {
                live.insert(Edge {
                    source: from,
                    receiver: to,
                    track: track.clone(),
                });
            }
        }
        // Core moves each viewer of the camera and each mapped receiver by
        // itself. Whether they may come along is decided here, for the picture
        // alone: the same person's sound has its own answer above.
        for edge in issued.switch_sources.iter().chain(&issued.add_receivers) {
            if edge.track.as_str() != "video" || self.video.is_none() {
                continue;
            }
            let speaks = edge.source == old;
            let now = Edge {
                source: if speaks {
                    new.clone()
                } else {
                    edge.source.clone()
                },
                ..edge.clone()
            };
            let other = if speaks { &edge.receiver } else { &edge.source };
            if other == &retained {
                live.insert(now);
                continue;
            }
            further = true;
            let before = Edge {
                receiver: was(&edge.receiver),
                ..edge.clone()
            };
            answered.insert(before.clone());
            let unmapped = !speaks && pictures.unmapped.contains(other);
            if !speaks && !unmapped && !pictures.watched.contains(other) {
                // The old device gave this camera up, and the Session has not
                // been told yet. There is nothing to bring along.
                tracing::debug!(
                    stage = "withdrawn-video",
                    "Left a withdrawn picture out of a move"
                );
                continue;
            }
            let id = ConnectionId::from_string(other.as_str());
            let standing = self
                .standing(runtime, owner, &id, before, &now)
                .inspect_err(|_| {
                    tracing::warn!(stage = "carried-video-standing", "Replacement cut refused")
                })?;
            match standing {
                // The old device watches them and the command names no stream
                // for it. The move may not end that without being asked to.
                Standing::Carried(_) if unmapped => return Err(unmapped_picture()),
                Standing::Lost if unmapped => {}
                Standing::Carried(edge) => {
                    next.edges.push(edge);
                    live.insert(now);
                }
                Standing::Lost => {
                    tracing::debug!(
                        stage = "carried-video-lost",
                        "Left one person's picture out of a move"
                    );
                    next.choices.insert(now);
                }
                Standing::Behind(entry) => {
                    tracing::debug!(
                        stage = "carried-video-behind",
                        "Replacement cut waits for a selection"
                    );
                    return Ok(Err(Stale::Behind(entry)));
                }
            }
        }
        // Core shows a picture that the issued plan does not name. Either it
        // has not reached the Session yet, or that person lost their part.
        for (other, speaks) in (pictures.viewers.iter().map(|id| (id, true)))
            .chain(pictures.watched.iter().map(|id| (id, false)))
            .chain(pictures.unmapped.iter().map(|id| (id, false)))
        {
            let edge = |mover: &Attachment| {
                let (source, receiver) = if speaks {
                    (mover, other)
                } else {
                    (other, mover)
                };
                Ok::<_, Error>(Edge {
                    source: source.clone(),
                    receiver: receiver.clone(),
                    track: TrackId::new("video").map_err(|_| Error::forbidden())?,
                })
            };
            if answered.contains(&edge(&old)?) {
                continue;
            }
            let id = ConnectionId::from_string(other.as_str());
            match self.unselected(runtime, owner, &id, speaks) {
                Ok(None) => {
                    answered.insert(edge(&old)?);
                    next.choices.insert(edge(&new)?);
                }
                Ok(Some(entry)) => return Ok(Err(Stale::Behind(entry))),
                Err(error) => {
                    tracing::warn!(stage = "unnamed-video", "Replacement cut refused");
                    return Err(error);
                }
            }
        }
        // The Session holds a subscription that Core did not select for the
        // new device. Only that person's own loss explains it.
        let video = self.video.is_some();
        let held: Vec<Edge> = owner
            .read(self.slot, |s| {
                touching(s, &old, &retained, video).cloned().collect()
            })
            .map_err(|_| Error::forbidden())?;
        let unselected = !held.is_empty();
        for edge in held {
            if answered.contains(&edge) {
                continue;
            }
            let other = if edge.source == old {
                &edge.receiver
            } else {
                &edge.source
            };
            let other = ConnectionId::from_string(other.as_str());
            match self.unselected(runtime, owner, &other, edge.source == old) {
                Ok(None) => {}
                Ok(Some(entry)) => {
                    tracing::debug!(
                        stage = "unselected-behind",
                        "Replacement cut waits for a selection"
                    );
                    return Ok(Err(Stale::Behind(entry)));
                }
                Err(error) => {
                    tracing::warn!(stage = "unselected", "Replacement cut refused");
                    return Err(error);
                }
            }
        }
        // An ordinary pair takes the plan as it was issued.
        if !further && !unselected {
            self.edges.set_others(next);
            return Ok(Ok((plan, issued.clone())));
        }
        let plan = if selected.len() == plan.media().selected_audio().len() {
            plan
        } else if self.video.as_ref().is_some_and(|v| v.requires_public()) {
            // The new device has already decoded the picture of exactly this
            // plan. Leaving somebody's sound out would make it another plan.
            tracing::warn!(stage = "carried-frozen", "Replacement cut refused");
            return Err(Error::forbidden());
        } else {
            plan.carrying_audio(&selected).map_err(|error| {
                super::owner_turn::cut_refused("carried-audio", &error.into());
                Error::forbidden()
            })?
        };
        let narrowed = owner
            .turn(self.slot, |s| (s.narrow_cut(issued, &live), Vec::new()))
            .map_err(|_| Error::forbidden())?;
        let Some(narrowed) = narrowed else {
            tracing::warn!(stage = "carried-routes", "Replacement cut refused");
            return Err(Error::forbidden());
        };
        self.edges.set_others(next);
        Ok(Ok((plan, narrowed)))
    }

    /// `before` still names the replaced device; `now` already names the new
    /// one. Both name one track, and the answer is about that track alone.
    fn standing(
        &self,
        runtime: &Runtime,
        owner: &SessionRuntime,
        other: &ConnectionId,
        before: Edge,
        now: &Edge,
    ) -> Result<Standing> {
        let Edge {
            source: from,
            receiver: to,
            track,
        } = before;
        // A telephone hears through its own adapter and has no Session route.
        let media = &runtime.media;
        if media
            .initial_target(other)
            .map_err(|_| Error::forbidden())?
            .is_some()
            || media
                .telephone_target(other)
                .map_err(|_| Error::forbidden())?
                .is_some()
        {
            return Err(Error::forbidden());
        }
        let Ok(entry) = media.entry(other) else {
            return Ok(Standing::Lost);
        };
        let id = attachment(other)?;
        let speaks = from == id;
        let found = owner
            .read(self.slot, |s| {
                if matches!(s.floor(&id), Some(Floor::Private(_))) {
                    return Err(Error::forbidden());
                }
                let allowed = s.attachment(&id).is_some_and(|a| {
                    matches!(a.state, AttachmentState::Active)
                        && s.permit_of(&a.participant).is_some_and(|permit| {
                            permit.epoch == a.membership_epoch
                                && if speaks {
                                    permit.may_send
                                } else {
                                    permit.may_receive
                                }
                        })
                });
                if !allowed {
                    return Ok(Some(None));
                }
                let Some(witness) = s
                    .directed_witness(&from, &to, &track)
                    .filter(DirectedEdgeWitness::current)
                else {
                    return Ok(None);
                };
                // The person kept the right, so the new device lacks it.
                if !s.permits_replacement_receive(
                    &self.original,
                    &now.source,
                    &now.receiver,
                    &now.track,
                ) {
                    return Err(Error::forbidden());
                }
                Ok(Some(Some(witness)))
            })
            .map_err(|_| Error::forbidden())??;
        match found {
            Some(Some(witness)) => Ok(Standing::Carried(Other {
                from,
                to,
                track,
                witness,
            })),
            Some(None) => Ok(Standing::Lost),
            // Only a complete observation tells a withdrawn subscription from
            // one that the Session has not been told about.
            None if !entry.has_ordinary_established_rtp()
                || !self.source.has_ordinary_established_rtp() =>
            {
                Err(Error::forbidden())
            }
            None => {
                let session = SessionId::from_string(entry.origin.session_id());
                let clock = runtime
                    .core
                    .staged_media_selection_clock(&session)
                    .map_err(|_| Error::forbidden())?;
                if entry.enrollment.completed(clock.generation()) {
                    Ok(Standing::Lost)
                } else {
                    Ok(Standing::Behind(entry))
                }
            }
        }
    }

    /// Nothing, if this person lost their part themselves. The person, if
    /// their newest selection has not reached the Session. Otherwise nobody
    /// can say why the two differ, and the move is refused.
    fn unselected(
        &self,
        runtime: &Runtime,
        owner: &SessionRuntime,
        other: &ConnectionId,
        hears: bool,
    ) -> Result<Option<Arc<Connection>>> {
        let Ok(entry) = runtime.media.entry(other) else {
            return Ok(None);
        };
        let id = attachment(other)?;
        let allowed = owner
            .read(self.slot, |s| {
                s.attachment(&id).is_some_and(|a| {
                    matches!(a.state, AttachmentState::Active)
                        && s.permit_of(&a.participant).is_some_and(|permit| {
                            permit.epoch == a.membership_epoch
                                && if hears {
                                    permit.may_receive
                                } else {
                                    permit.may_send
                                }
                        })
                })
            })
            .map_err(|_| Error::forbidden())?;
        if !allowed {
            return Ok(None);
        }
        if !entry.has_ordinary_established_rtp() || !self.source.has_ordinary_established_rtp() {
            return Err(Error::forbidden());
        }
        let session = SessionId::from_string(entry.origin.session_id());
        let clock = runtime
            .core
            .staged_media_selection_clock(&session)
            .map_err(|_| Error::forbidden())?;
        if entry.enrollment.completed(clock.generation()) {
            return Err(Error::forbidden());
        }
        Ok(Some(entry))
    }

    fn revisions(&self, plan: &ManagedAudioDeviceReplacementPlan) -> BTreeMap<ConnectionId, u64> {
        plan.media()
            .audience()
            .expected_receiver_revisions()
            .iter()
            .filter(|(id, _)| {
                *id != &self.candidate
                    && ![
                        self.source.origin.runtime_connection_id(),
                        self.retained.origin.runtime_connection_id(),
                    ]
                    .contains(&id.as_str())
            })
            .map(|(id, revision)| (id.clone(), *revision))
            .collect()
    }

    /// The plan can be made again only because somebody else changed. A
    /// refusal with everybody unchanged stays a refusal.
    pub(super) async fn others_changed(&self, runtime: &Runtime) -> bool {
        let used = self.edges.others();
        if !self.moves_others()
            || !used.settled
            // Its picture was decoded for one plan. There is no second one.
            || self.video.as_ref().is_some_and(|v| v.requires_public())
        {
            return false;
        }
        let video = self.video.is_some();
        tracing::debug!(
            stage = "others-changed",
            "Checking whether a refused cut may be planned again"
        );
        let (Some(owner), Some(preparation), Ok([old, retained, _])) = (
            runtime.session_owner.get(),
            self.prepared.get(),
            self.ends(),
        ) else {
            return false;
        };
        let same = owner.read(self.slot, |s| {
            let now = touching(s, &old, &retained, video)
                .filter(|edge| used.holds(s, &edge.source, &edge.receiver, &edge.track))
                .count();
            now == used.edges.len() && now == touching(s, &old, &retained, video).count()
        });
        match same {
            Ok(false) => return true,
            Err(_) => return false,
            Ok(true) => {}
        }
        let mapping = self.video.as_ref().map(|v| v.mapping.clone());
        self.when_available(&preparation.cancellation(), || {
            runtime
                .core
                .plan_staged_device_replacement(preparation, mapping.clone())
        })
        .await
        .is_ok_and(|plan| self.revisions(&plan) != used.revisions)
    }

    /// Whom Core shows to whom around the moving device, besides the retained
    /// person. Only Core knows which receiver of the old device shows whom.
    pub(super) async fn pictures(
        &self,
        runtime: &Runtime,
        cancel: &CancellationToken,
    ) -> Result<Pictures> {
        let mut pictures = Pictures::default();
        let Some(video) = self.video.as_ref().filter(|_| self.moves_others()) else {
            return Ok(pictures);
        };
        let moved = &self.source.origin;
        let session = SessionId::from_string(moved.session_id());
        let old = ConnectionId::from_string(moved.runtime_connection_id());
        let retained = self.retained.origin.runtime_connection_id();
        let people: Vec<ConnectionId> = runtime
            .media
            .entries
            .snapshot()
            .map_err(|_| Error::forbidden())?
            .session(moved.session_id())
            .filter(|entry| entry.origin.conversation_id() == moved.conversation_id())
            .map(|entry| entry.origin.runtime_connection_id())
            .filter(|id| *id != old.as_str() && *id != retained && *id != self.candidate.as_str())
            .map(ConnectionId::from_string)
            .collect();
        for person in people {
            for (to, from) in [(&old, &person), (&person, &old)] {
                let edges = self
                    .when_available(cancel, || {
                        match runtime.core.try_selected_rtp_pair(&session, to, from) {
                            // They left since the list was made.
                            Err(ParticipantControlError::Media(
                                StreamControlError::NotReady | StreamControlError::Cancelled,
                            )) => Ok(Vec::new()),
                            result => result,
                        }
                    })
                    .await?;
                let mut ports = edges
                    .iter()
                    .map(|edge| &edge.target.binding.negotiated.requested)
                    .filter(|port| port.medium == Medium::Video)
                    .peekable();
                if ports.peek().is_none() {
                    continue;
                }
                let mapped = |port: &StreamId| {
                    let mut receivers = video.mapping.receivers.iter();
                    receivers.any(|m| &m.previous == port)
                };
                let kind = if from == &old {
                    &mut pictures.viewers
                } else if ports.all(|port| mapped(&port.logical_id)) {
                    &mut pictures.watched
                } else {
                    &mut pictures.unmapped
                };
                kind.insert(attachment(&person)?);
            }
        }
        Ok(pictures)
    }

    /// Bring one person's newest selection into the Session. It waits for the
    /// lock that refused it, never for a time.
    pub(super) async fn catch_up(&self, runtime: &Runtime, other: &Arc<Connection>) -> bool {
        let session = SessionId::from_string(other.origin.session_id());
        let id = ConnectionId::from_string(other.origin.runtime_connection_id());
        loop {
            if self.current().is_err() {
                return false;
            }
            let (result, refused) = metadata_release::recording(|| {
                runtime.try_enroll_selected_media_routes(&session, &id, &other.enrollment)
            });
            if result.is_ok() {
                return true;
            }
            // Somebody who left or renewed their credential is judged anew.
            if !runtime
                .media
                .entry(&id)
                .is_ok_and(|now| Arc::ptr_eq(&now, other))
            {
                return true;
            }
            tracing::debug!(stage = "catch-up", code = ?result.as_ref().err().map(|e| &e.code), "A selection has not reached the Session");
            if lock_release::released(refused, &[&self.cancel], Some(self.deadline))
                .await
                .is_err()
            {
                return false;
            }
        }
    }

    /// The final proof for each person: their own right and the new device's
    /// own, held together until the switch has been made or refused.
    pub(super) async fn prove_others(
        &self,
        runtime: &Runtime,
        successor: &Arc<Connection>,
        cancel: &CancellationToken,
    ) -> Result<Vec<NativeMediaRead>> {
        let others = self.edges.others();
        let mut proofs = Vec::with_capacity(others.edges.len());
        // One reading proves both people's rights in one direction. It names
        // no medium: which media each device may send or receive is fixed by
        // its own admission and checked for each track where it is staged.
        let mut proved = BTreeSet::new();
        for edge in others.iter() {
            if !proved.insert((&edge.from, &edge.to)) {
                continue;
            }
            let speaks = edge.from.as_str() == self.source.origin.runtime_connection_id();
            let other = ConnectionId::from_string(if speaks {
                edge.to.as_str()
            } else {
                edge.from.as_str()
            });
            let entry = self.member(runtime, &other).map_err(|_| {
                tracing::warn!(stage = "carried-member", "Replacement cut refused");
                Error::forbidden()
            })?;
            let (target, source) = if speaks {
                (&entry.origin, &successor.origin)
            } else {
                (&successor.origin, &entry.origin)
            };
            loop {
                let mut wake = NativeRecoveryWait::default();
                let read = wake.recording(|| {
                    runtime.media.store.try_prepared_successor_read(
                        self.source.origin.device().ok_or_else(Error::forbidden)?,
                        target,
                        source,
                    )
                });
                match read {
                    Ok(read) => {
                        proofs.push(read);
                        break;
                    }
                    Err(error) if error.code == "authority-busy" && wake.blocked() => {
                        tokio::select! { biased;
                            _ = self.cancel.cancelled() => return Err(Error::forbidden()),
                            _ = cancel.cancelled() => return Err(Error::forbidden()),
                            _ = tokio::time::sleep_until(self.deadline) => {
                                return Err(Error::forbidden())
                            }
                            _ = wake.released() => {}
                        }
                        self.current()?;
                    }
                    Err(error) => {
                        tracing::warn!(
                            stage = "carried-authority",
                            code = %error.code,
                            "Replacement cut refused"
                        );
                        return Err(Error::forbidden());
                    }
                }
            }
        }
        Ok(proofs)
    }

    /// The result is saved, so the ordinary routes can now serve the people
    /// who came along. Register them first, so that nobody's sound stops
    /// between the two, and then end the leases of the switch. They end in
    /// any case: an ordinary route makes checks that such a lease does not.
    pub(super) async fn hand_over_others(&self, runtime: &Runtime) {
        let others = self.edges.others();
        let mut people = BTreeSet::new();
        for edge in others.iter() {
            people.extend([&edge.from, &edge.to].map(|id| id.as_str().to_owned()));
        }
        if !people.is_empty() {
            people.insert(self.candidate.as_str().to_owned());
        }
        // A pass can be refused once for each lock that somebody else holds.
        for _ in 0..16 {
            let mut busy = None;
            for id in &people {
                let id = ConnectionId::from_string(id.as_str());
                let Ok(entry) = runtime.media.entry(&id) else {
                    continue;
                };
                let session = SessionId::from_string(entry.origin.session_id());
                let (result, refused) = metadata_release::recording(|| {
                    runtime.try_enroll_selected_media_routes(&session, &id, &entry.enrollment)
                });
                if result.is_err_and(|error| error.code == "authority-busy") {
                    busy = Some(refused);
                    break;
                }
            }
            let Some(refused) = busy else {
                break;
            };
            if lock_release::released(refused, &[&runtime.stop], None)
                .await
                .is_err()
            {
                break;
            }
        }
        others
            .saved
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Close the issued attempt as not made and let the Session decide again.
    /// Its owner issues a new plan, or refuses at the original deadline.
    /// Some(false) means a terminal event settled this attempt in the same turn.
    pub(super) fn plan_again(&self, owner: &SessionRuntime, plan: &CutPlan) -> Option<bool> {
        let now = owner.now();
        owner
            .turn(self.slot, |s| {
                match s.complete_cut(
                    &plan.attempt,
                    connect_session_runtime::CutOutcome::Unpublished,
                    now,
                ) {
                    Ok(effects) => (
                        Some(matches!(
                            s.phase(&plan.attempt.original),
                            Some(connect_session_runtime::MovePhase::Preparing)
                        )),
                        effects,
                    ),
                    Err(_) => (None, Vec::new()),
                }
            })
            .ok()
            .flatten()
    }

    /// The Session holds this move as preparing again. End it as refused.
    pub(super) fn refuse_preparation(&self, owner: &SessionRuntime) {
        let _ = owner.turn(self.slot, |s| ((), s.prepare_refused(&self.original)));
    }

    /// The call changed under this move while it was prepared. End it as a
    /// conflict: the old device keeps the call and the move can be asked
    /// for again at once.
    /// Whether this call ended it.
    pub(super) fn end_outdated(&self, owner: &SessionRuntime) -> bool {
        owner
            .turn(self.slot, |s| {
                let effects = s.prepare_outdated(&self.original);
                (!effects.is_empty(), effects)
            })
            .unwrap_or(false)
    }

    pub(super) fn reconsider(&self, owner: &SessionRuntime) {
        tracing::debug!(
            stage = "plan-again",
            "A changed call asks the Session for another cut"
        );
        let original = self.original.clone();
        let _ = owner.turn(self.slot, |_| ((), vec![Effect::Runnable { original }]));
    }
}
