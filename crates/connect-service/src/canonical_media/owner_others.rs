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
    orchestrator::participant_control::ManagedAudioDeviceReplacementPlan,
    staged_streams::metadata_release,
};
use tokio_util::sync::CancellationToken;

/// One subscription as it was with the device that is replaced.
pub(super) struct Other {
    pub(super) from: Attachment,
    pub(super) to: Attachment,
    witness: DirectedEdgeWitness,
}

#[derive(Default)]
pub(super) struct Others {
    edges: Vec<Other>,
    /// Core names a person's choice to hear a stream that does not exist yet.
    /// It is kept for them and admits nothing. Each is (source, receiver).
    choices: BTreeSet<(Attachment, Attachment)>,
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

    pub(super) fn capture(s: &Session, old: &Attachment, retained: &Attachment) -> Self {
        let edges = touching(s, old, retained)
            .filter_map(|edge| {
                Some(Other {
                    witness: s.directed_witness(&edge.source, &edge.receiver, &edge.track)?,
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

    fn find(&self, from: &Attachment, to: &Attachment) -> Option<&Other> {
        self.edges.iter().find(|e| &e.from == from && &e.to == to)
    }

    /// Withdrawn and made again is another subscription.
    pub(super) fn holds(&self, s: &Session, from: &Attachment, to: &Attachment) -> bool {
        self.find(from, to).is_some_and(|captured| {
            captured.witness.current()
                && s.directed_audio_witness(from, to)
                    .is_some_and(|now| now.generation() == captured.witness.generation())
        })
    }

    pub(super) fn chose(&self, from: &Attachment, to: &Attachment) -> bool {
        self.choices.contains(&(from.clone(), to.clone()))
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
            known &= is_audio(edge)
                && (!self.settled || self.find(&edge.source, &edge.receiver).is_some());
        }
        known && (!self.settled || count == self.edges.len())
    }
}

pub(super) fn is_audio(edge: &Edge) -> bool {
    edge.track.as_str() == "audio"
}

fn touching<'a>(
    s: &'a Session,
    old: &'a Attachment,
    retained: &'a Attachment,
) -> impl Iterator<Item = &'a Edge> {
    s.edges().filter(move |edge| {
        is_audio(edge)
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

fn attachment(id: &ConnectionId) -> Result<Attachment> {
    Attachment::new(id.as_str()).map_err(|_| Error::forbidden())
}

impl NativeMove {
    /// Audio between native devices in the ordinary call. Every other kind of
    /// move still refuses a further listener or speaker.
    pub(super) fn moves_others(&self) -> bool {
        use connect_protocol::provisioning::EndpointTransport;
        self.private.is_none()
            && self.sip.is_none()
            && self.video.is_none()
            && matches!(
                self.endpoint.transport,
                EndpointTransport::Quic | EndpointTransport::Webtransport
            )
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
            .read(self.slot, |s| Others::capture(s, &old, &retained))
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
                    let was = |id: &Attachment| if id == &new { old.clone() } else { id.clone() };
                    answered.insert((was(&from), was(&to)));
                    let standing = self
                        .standing(runtime, owner, other, was(&from), was(&to), &from, &to)
                        .inspect_err(|_| {
                            tracing::warn!(stage = "carried-standing", "Replacement cut refused")
                        })?;
                    match standing {
                        Standing::Carried(edge) => next.edges.push(edge),
                        Standing::Lost => {
                            tracing::debug!(stage = "carried-lost", "Left one person's audio out of a move");
                            continue;
                        }
                        Standing::Behind(entry) => {
                            tracing::debug!(stage = "carried-behind", "Replacement cut waits for a selection");
                            return Ok(Err(Stale::Behind(entry)));
                        }
                    }
                } else {
                    next.choices.insert((from.clone(), to.clone()));
                }
            } else if !edge.live {
                carried = false;
            }
            selected.insert(pair);
            if carried {
                live.insert(Edge {
                    source: from,
                    receiver: to,
                    track: track.clone(),
                });
            }
        }
        // The Session holds a subscription that Core did not select for the
        // new device. Only that person's own loss explains it.
        let held: Vec<Edge> = owner
            .read(self.slot, |s| touching(s, &old, &retained).cloned().collect())
            .map_err(|_| Error::forbidden())?;
        let unselected = !held.is_empty();
        for edge in held {
            if answered.contains(&(edge.source.clone(), edge.receiver.clone())) {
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
                    tracing::debug!(stage = "unselected-behind", "Replacement cut waits for a selection");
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
        let plan = plan.carrying_audio(&selected).map_err(|error| {
            super::owner_turn::cut_refused("carried-audio", &error.into());
            Error::forbidden()
        })?;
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

    /// `from` and `to` still name the replaced device; `source` and `receiver`
    /// already name the new one.
    #[allow(clippy::too_many_arguments)]
    fn standing(
        &self,
        runtime: &Runtime,
        owner: &SessionRuntime,
        other: &ConnectionId,
        from: Attachment,
        to: Attachment,
        source: &Attachment,
        receiver: &Attachment,
    ) -> Result<Standing> {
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
        let speaks = &from == &id;
        let audio = TrackId::new("audio").map_err(|_| Error::forbidden())?;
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
                    .directed_witness(&from, &to, &audio)
                    .filter(DirectedEdgeWitness::current)
                else {
                    return Ok(None);
                };
                // The person kept the right, so the new device lacks it.
                if !s.permits_replacement_receive(&self.original, source, receiver, &audio) {
                    return Err(Error::forbidden());
                }
                Ok(Some(Some(witness)))
            })
            .map_err(|_| Error::forbidden())??;
        match found {
            Some(Some(witness)) => Ok(Standing::Carried(Other { from, to, witness })),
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
                    && ![&self.source, &self.retained]
                        .iter()
                        .any(|c| c.origin.runtime_connection_id() == id.as_str())
            })
            .map(|(id, revision)| (id.clone(), *revision))
            .collect()
    }

    /// The plan can be made again only because somebody else changed. A
    /// refusal with everybody unchanged stays a refusal.
    pub(super) async fn others_changed(&self, runtime: &Runtime) -> bool {
        let used = self.edges.others();
        if !self.moves_others() || !used.settled {
            return false;
        }
        tracing::debug!(stage = "others-changed", "Checking whether a refused cut may be planned again");
        let (Some(owner), Some(preparation), Ok([old, retained, _])) = (
            runtime.session_owner.get(),
            self.prepared.get(),
            self.ends(),
        ) else {
            return false;
        };
        let same = owner.read(self.slot, |s| {
            let now = touching(s, &old, &retained)
                .filter(|edge| used.holds(s, &edge.source, &edge.receiver))
                .count();
            now == used.edges.len() && now == touching(s, &old, &retained).count()
        });
        match same {
            Ok(false) => return true,
            Err(_) => return false,
            Ok(true) => {}
        }
        self.when_available(&preparation.cancellation(), || {
            runtime
                .core
                .plan_staged_device_replacement(preparation, None)
        })
        .await
        .is_ok_and(|plan| self.revisions(&plan) != used.revisions)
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
        for edge in others.iter() {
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
                        &self.source.origin,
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

    /// The server stops before the result is known. The leases of the switch
    /// end without a hand-over: silence, never extra sound.
    pub(super) fn end_others(&self) {
        self.edges
            .others()
            .saved
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Close the issued attempt as not made and let the Session decide again.
    /// Its owner issues a new plan, or refuses at the original deadline.
    pub(super) fn plan_again(&self, owner: &SessionRuntime, plan: &CutPlan) -> bool {
        let now = owner.now();
        owner
            .turn(self.slot, |s| {
                match s.complete_cut(
                    &plan.attempt,
                    connect_session_runtime::CutOutcome::Unpublished,
                    now,
                ) {
                    Ok(effects) => (true, effects),
                    Err(_) => (false, Vec::new()),
                }
            })
            .unwrap_or(false)
    }

    /// The Session holds this move as preparing again. End it as refused.
    pub(super) fn refuse_preparation(&self, owner: &SessionRuntime) {
        let _ = owner.turn(self.slot, |s| ((), s.prepare_refused(&self.original)));
    }

    pub(super) fn reconsider(&self, owner: &SessionRuntime) {
        tracing::debug!(stage = "plan-again", "A changed call asks the Session for another cut");
        let original = self.original.clone();
        let _ = owner.turn(self.slot, |_| ((), vec![Effect::Runnable { original }]));
    }
}
