//! Stage the selected directions before Core switches the pair. Dropping an
//! unpublished pair withdraws the exact route program from both endpoints.
use super::*;
pub(in crate::canonical_media) struct Pair {
    pub(in crate::canonical_media) publication: PeerCutPublication,
    pub(super) private: Option<established_native::private_rtp::Reselection>,
    pub(super) programs: Vec<(Arc<Routes>, Arc<Program>)>,
    /// Instead of the two programmes, when the retained person is on a phone.
    pub(super) beside_phone: Option<(Arc<Routes>, Arc<beside_phone::BesidePhone>)>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        if !self.publication.is_published() {
            for (routes, program) in &self.programs {
                routes.withdraw(program);
            }
            if let Some((routes, programme)) = &self.beside_phone {
                routes.withdraw_beside_phone(programme);
            }
        }
    }
}

impl Pair {
    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn sip_readers(
        &self,
        root: &owner_move::NativeMove,
        record: &str,
    ) -> Option<Arc<continuation_fixture::SipReaders>> {
        if self.beside_phone.is_some() {
            return None;
        }
        let [(_, target), (_, remote)] = self.programs.as_slice() else {
            panic!("expected the exact selected SIP pair");
        };
        let to_phone = target.epoch.audio.clone();
        let to_native = remote.epoch.audio.clone();
        assert_eq!(
            to_phone.from.as_str(),
            root.retained.origin.runtime_connection_id()
        );
        assert_eq!(to_phone.to.as_str(), root.candidate.as_str());
        assert_eq!(to_native.from, to_phone.to);
        assert_eq!(to_native.to, to_phone.from);
        assert_ne!(
            to_phone.from.as_str(),
            root.source.origin.runtime_connection_id()
        );
        Some(Arc::new(continuation_fixture::SipReaders {
            retained: root.retained.origin.connection_id().to_owned(),
            record: record.to_owned(),
            dormant: self.pending() && !to_phone.current() && !to_native.current(),
            detaching: root.source.physical_retirement.detach_wait_for_test(),
            to_phone,
            to_native,
            lost: Default::default(),
            recovered: Default::default(),
        }))
    }

    /// Both endpoints were staged from this one attempt and Session view.
    /// The Session can withdraw it between resource capture and Core's cut.
    pub(in crate::canonical_media) fn pending(&self) -> bool {
        if let Some((_, programme)) = &self.beside_phone {
            return programme.pending();
        }
        let [(_, target), (_, _)] = self.programs.as_slice() else {
            return false;
        };
        let audio = &target.epoch.audio;
        use rvoip_core::staged_streams::PrivateAudioPublication;
        !self.publication.is_published()
            && audio.view.cut_pending(&audio.attempt)
            && self.private.as_ref().is_none_or(|p| p.current())
    }

    pub(in crate::canonical_media) fn stage(
        held: &Invocation,
        attempt: &CutAttempt,
        target: &Arc<Connection>,
        edges: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
    ) -> ControlResult<Self> {
        let denied = || StreamControlError::Authority;
        let start = &held.started()?.start;
        let root = &held.root;
        let allocation = root.allocated.get().ok_or_else(denied)?;
        let successor = Successor::Native {
            physical: allocation.physical.clone().into(),
            origin: target.origin.clone(),
            private_membership: root.private.as_ref().map(|_| root.membership.clone()),
            post_cut_video: target
                .established_quic
                .as_ref()
                .is_some_and(|s| s.post_cut_video),
        };
        // The programme of the two devices covers their own directions only.
        let remote = root.retained.origin.runtime_connection_id();
        let pair = |edge: &SelectedRtpEdge| {
            [&edge.target.connection, &edge.source.connection]
                .into_iter()
                .any(|id| id.as_str() == remote)
        };
        let (own, other): (Vec<_>, Vec<_>) = if root.moves_others() {
            edges.iter().cloned().partition(pair)
        } else {
            (edges.to_vec(), Vec::new())
        };
        if root.retained.is_phone() {
            return Self::stage_beside_phone(
                root,
                attempt,
                &successor,
                sip_installed::Successor::Device(target),
                &start.principal,
                &start.routes,
                (&own, &other),
                ports,
                |id| held.owner(id),
                |id| held.entry(id),
            );
        }
        Self::stage_pair(
            root,
            attempt,
            successor,
            Some(target),
            &start.principal,
            &start.routes,
            &own,
            &other,
            ports,
            |id| held.owner(id),
            |id| held.entry(id),
        )
    }

    /// One direction for each person who comes along, under the same release
    /// as the pair. The Session's own route decides whether it is selected.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn carry(
        root: &owner_move::NativeMove,
        attempt: &CutAttempt,
        successor: &Successor,
        publication: &PeerCutPublication,
        principal: &AuthenticatedPrincipal,
        edges: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
        owner_of: &impl Fn(&ConnectionId) -> ControlResult<MediaOwner>,
        entry_of: &impl Fn(&ConnectionId) -> ControlResult<Arc<Connection>>,
    ) -> ControlResult<Vec<Arc<Carried>>> {
        let denied = || StreamControlError::Authority;
        let Successor::Native { origin, .. } = successor else {
            return if edges.is_empty() {
                Ok(Vec::new())
            } else {
                Err(denied())
            };
        };
        let view = root.source.view().ok_or_else(denied)?;
        let saved = root.edges.others().saved();
        edges
            .iter()
            .map(|edge| {
                let (to, from) = (&edge.target.connection, &edge.source.connection);
                let speaks = from == &root.candidate;
                let medium = edge.source.binding.negotiated.requested.medium;
                let track = match medium {
                    Medium::Audio => "audio",
                    Medium::Video if root.video.is_some() => "video",
                    _ => return Err(denied()),
                };
                if speaks == (to == &root.candidate)
                    || !root.selected_ports(edge)
                    || (speaks
                        && !ports.iter().any(|port| {
                            port.connection == *from
                                && port.matches(edge.source.transport, &edge.source.binding)
                        }))
                {
                    return Err(denied());
                }
                let entry = entry_of(if speaks { to } else { from })?;
                let mut receiver = owner_of(to)?;
                let source = owner_of(from)?;
                if !receiver.send_media.contains(&medium) || !source.receive_media.contains(&medium)
                {
                    return Err(denied());
                }
                receiver.may_route_source = true;
                let publisher = if speaks { origin } else { &entry.origin };
                let epoch = Arc::new(Direction {
                    credential: credential::Binding::for_route(successor),
                    private: None,
                    publication: publication.clone(),
                    attempt: attempt.clone(),
                    view: view.clone(),
                    from: AttachmentId::new(from.as_str()).map_err(|_| denied())?,
                    to: AttachmentId::new(to.as_str()).map_err(|_| denied())?,
                    track: TrackId::new(track).map_err(|_| denied())?,
                    granted: OnceLock::new(),
                    source_role: publisher
                        .capture_publication_direction()
                        .map_err(|_| denied())?,
                    telephone_role: None,
                    retained: Arc::downgrade(&entry).into(),
                    successor: successor.clone(),
                    expires: principal
                        .expires_at
                        .ok_or_else(denied)?
                        .min(entry.principal.expires_at.ok_or_else(denied)?),
                    next: Default::default(),
                });
                if !epoch.selected() || !epoch.authorized() {
                    return Err(denied());
                }
                Ok(Arc::new(Carried {
                    principal: if speaks {
                        entry.principal.clone()
                    } else {
                        principal.clone()
                    },
                    receiver,
                    source,
                    edge: edge.clone(),
                    epoch,
                    saved: saved.clone(),
                }))
            })
            .collect()
    }
    pub(in crate::canonical_media) fn telephone(
        bound: &owner_telephone::commit::Owners,
        attempt: &CutAttempt,
        edges: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
    ) -> ControlResult<Self> {
        if ports.len() != 1
            || edges.len() != 2
            || ports[0].transport != Transport::Sip
            || ports[0].connection != bound.root.candidate
            || edges.iter().any(|edge| {
                let sip = if edge.source.connection == bound.root.candidate {
                    &edge.source
                } else {
                    &edge.target
                };
                sip.connection != bound.root.candidate
                    || !ports[0].matches(sip.transport, &sip.binding)
            })
        {
            return Err(StreamControlError::Authority);
        }
        if bound.root.retained.is_phone() {
            let line = &bound.audio.line;
            let route = bound.principal(&bound.root.candidate)?;
            return Self::stage_beside_phone(
                &bound.root,
                attempt,
                &Successor::Telephone(Arc::downgrade(line).into()),
                sip_installed::Successor::Phone(line, route),
                route,
                &line.routes,
                (edges, &[]),
                ports,
                |id| bound.owner(id),
                |_| Err(StreamControlError::Authority),
            );
        }
        Self::stage_pair(
            &bound.root,
            attempt,
            Successor::Telephone(Arc::downgrade(&bound.audio.line).into()),
            None,
            bound.principal(&bound.root.candidate)?,
            &bound.audio.line.routes,
            edges,
            &[],
            ports,
            |id| bound.owner(id),
            |_| Err(StreamControlError::Authority),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn stage_pair(
        root: &owner_move::NativeMove,
        attempt: &CutAttempt,
        successor: Successor,
        entry: Option<&Arc<Connection>>,
        principal: &AuthenticatedPrincipal,
        routes: &Arc<Routes>,
        edges: &[SelectedRtpEdge],
        others: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
        owner_of: impl Fn(&ConnectionId) -> ControlResult<MediaOwner>,
        entry_of: impl Fn(&ConnectionId) -> ControlResult<Arc<Connection>>,
    ) -> ControlResult<Self> {
        let denied = || StreamControlError::Authority;
        let retained = root.retained.device()?;
        let view = retained.owner_view.get().ok_or_else(denied)?;
        let mut expires = principal
            .expires_at
            .ok_or_else(denied)?
            .min(retained.principal.expires_at.ok_or_else(denied)?);
        let mut pair = Self {
            publication: PeerCutPublication::default(),
            programs: Vec::new(),
            private: None,
            beside_phone: None,
        };
        let private = if let Some(scene) = &root.private {
            if edges.len() != 2
                || edges
                    .iter()
                    .any(|e| e.source.binding.negotiated.requested.medium != Medium::Audio)
            {
                return Err(denied());
            }
            let runtime = root.runtime.upgrade().ok_or_else(denied)?;
            let (transition, group) = scene.stage(
                &runtime.media,
                entry.ok_or_else(denied)?,
                retained,
                pair.publication.clone(),
            )?;
            pair.private = Some(transition);
            expires = expires.min(
                chrono::DateTime::from_timestamp(scene.grant.expires_at(), 0).ok_or_else(denied)?,
            );
            Some(group)
        } else {
            None
        };
        let replaced = root
            .moves_others()
            .then(|| ConnectionId::from_string(root.source.origin.runtime_connection_id()))
            .filter(|_| entry.is_some());
        // Whom else the retained person hears is no matter of this switch, also
        // when nobody comes along with the new device or phone. Their ordinary
        // route goes on to decide about each of them.
        let beside = replaced.clone().or_else(|| {
            (private.is_none() && root.sip.is_none())
                .then(|| ConnectionId::from_string(root.source.origin.runtime_connection_id()))
        });
        let mut carried = Self::carry(
            root,
            attempt,
            &successor,
            &pair.publication,
            principal,
            others,
            ports,
            &owner_of,
            &entry_of,
        )?;
        let saved = root
            .runtime
            .upgrade()
            .and_then(|runtime| runtime.replacer.get()?.saved_move(&root.original));
        let ending = |of_target: bool| {
            let peer = match (&successor, entry) {
                // A phone has no ordinary route for its own side, and a phone
                // that came along still needs the programme of the new device.
                (Successor::Telephone(_), _) if of_target => return None,
                _ if of_target && root.sip.is_some() => return None,
                _ if of_target => Peer::Native(retained.physical_retirement.clone()),
                (Successor::Telephone(line), _) => Peer::Telephone(line.upgrade()?.ended()),
                (Successor::Native { .. }, entry) => {
                    Peer::Native(entry?.physical_retirement.clone())
                }
            };
            Some(Ending {
                peer,
                before: ConnectionId::from_string(root.source.origin.runtime_connection_id()),
                saved: saved.clone()?,
            })
        };
        let signed = entry
            .filter(|_| private.is_none() && root.sip.is_none())
            .map(|target| Signed {
                replaced: ConnectionId::from_string(root.source.origin.runtime_connection_id()),
                renewed: [target.renewed.clone(), retained.renewed.clone()],
                saved: root.edges.others().saved(),
            });
        let target = &root.candidate;
        let remote = ConnectionId::from_string(root.retained.origin.runtime_connection_id());
        // Only the signed native role can select a one-way programme.
        // Unselected decoder ports used during preparation are never grants.
        let observer = entry.is_some()
            && root
                .started
                .get()
                .is_some_and(|active| active.start.target.presence_role == "observer");
        if observer
            && (private.is_some()
                || root.publishes_video()
                || edges
                    .iter()
                    .any(|e| &e.target.connection != target || e.source.connection != remote))
        {
            return Err(denied());
        }
        // In a larger call the retained person may never have chosen to hear
        // the moving device. Then it sends to the others only.
        let unheard =
            entry.is_some() && !observer && root.moves_others() && !root.edges.retained_hears();
        if unheard
            && (!root.heard()
                || edges
                    .iter()
                    .any(|e| &e.target.connection != target || e.source.connection != remote))
        {
            return Err(denied());
        }
        // The retained person may only listen. Then the new device hears nobody
        // here, and the one selected direction is its own voice to them.
        let silent = entry.is_some() && root.beside_silence();
        if silent
            && (observer
                || unheard
                || private.is_some()
                || edges
                    .iter()
                    .any(|e| &e.source.connection != target || e.target.connection != remote))
        {
            return Err(denied());
        }
        let mut ends = [
            (target, &remote, principal, routes),
            (&remote, target, &retained.principal, &retained.routes),
        ];
        // Whoever receives comes first: their direction is the one that the
        // other end shares. The programme of the new device is stored first.
        if silent {
            ends.reverse();
        }
        for (this, peer, principal, routes) in ends {
            let mut owner = owner_of(this)?;
            let other = owner_of(peer)?;
            let incoming: Vec<_> = edges
                .iter()
                .filter(|e| &e.target.connection == this && &e.source.connection == peer)
                .cloned()
                .collect();
            // Core separately enumerates the candidate publishers. For
            // the retained peer only the concrete selected edge is proof.
            let outgoing: Vec<_> = edges
                .iter()
                .filter(|e| &e.source.connection == this && &e.target.connection == peer)
                .map(|e| e.source.clone())
                .filter(|p| {
                    this != target
                        || ports.iter().any(|candidate| {
                            &candidate.connection == this
                                && candidate.matches(p.transport, &p.binding)
                        })
                })
                .collect();
            // An Observer has no publication direction to capture, and an
            // unheard device none towards this person. Whoever hears nobody
            // here uses the very same selected forward epoch
            // for sending and programme visibility. No receive port exists.
            if ((observer || unheard) && this == &remote) || (silent && this == target) {
                let (_, receiver) = pair.programs.first().ok_or_else(denied)?;
                if !incoming.is_empty()
                    || outgoing.is_empty()
                    || !owner.receive_media.contains(&Medium::Audio)
                {
                    return Err(denied());
                }
                owner.may_route_source = true;
                let program = Arc::new(Program {
                    replaced: replaced.clone(),
                    ending: ending(this == target),
                    unchosen: if unheard {
                        vec![Medium::Audio, Medium::Video]
                    } else {
                        Vec::new()
                    },
                    others: if this == target {
                        std::mem::take(&mut carried)
                    } else {
                        Vec::new()
                    },
                    sip: None,
                    principal: principal.clone(),
                    owner,
                    peer: other,
                    incoming,
                    outgoing,
                    epoch: receiver.epoch.clone(),
                    send: OnceLock::new(),
                    signed: signed.clone(),
                });
                routes.prepare(program.clone())?;
                pair.programs.push((routes.clone(), program));
                continue;
            }
            // Each direction has a different sender. An observer may keep
            // receiving from its peer after its own sender grant is revoked.
            let publisher = if peer == target {
                match &successor {
                    Successor::Native { origin, .. } => Some(origin),
                    Successor::Telephone(_) => None,
                }
            } else {
                Some(&retained.origin)
            };
            let source_role = publisher
                .map(|origin| origin.capture_publication_direction())
                .transpose()
                .map_err(|_| denied())?
                .flatten();
            let direction = |track: &str| -> ControlResult<Arc<Direction>> {
                let epoch = Arc::new(Direction {
                    credential: credential::Binding::for_route(&successor),
                    private: private.clone(),
                    publication: pair.publication.clone(),
                    attempt: attempt.clone(),
                    view: view.clone(),
                    from: AttachmentId::new(peer.as_str()).map_err(|_| denied())?,
                    to: AttachmentId::new(this.as_str()).map_err(|_| denied())?,
                    track: TrackId::new(track).map_err(|_| denied())?,
                    granted: OnceLock::new(),
                    source_role: source_role.clone(),
                    telephone_role: None,
                    retained: Arc::downgrade(retained).into(),
                    successor: successor.clone(),
                    expires,
                    next: Default::default(),
                });
                if !epoch.selected() || !epoch.authorized() {
                    return Err(denied());
                }
                Ok(epoch)
            };
            let needs_video = if this == target {
                root.receives_video()
            } else {
                root.publishes_video() && root.edges.retained_watches()
            };
            if !incoming
                .iter()
                .any(|e| e.source.binding.negotiated.requested.medium == Medium::Audio)
                || (!observer
                    && !unheard
                    && !silent
                    && !outgoing
                        .iter()
                        .any(|p| p.binding.negotiated.requested.medium == Medium::Audio))
                || !incoming.iter().all(|edge| root.selected_ports(edge))
                || needs_video
                    != incoming
                        .iter()
                        .any(|e| e.source.binding.negotiated.requested.medium == Medium::Video)
                || (needs_video
                    && (!owner.send_media.contains(&Medium::Video)
                        || !other.receive_media.contains(&Medium::Video)))
                || !owner.send_media.contains(&Medium::Audio)
                || !other.receive_media.contains(&Medium::Audio)
                || (!observer && !silent && !owner.receive_media.contains(&Medium::Audio))
            {
                return Err(denied());
            }
            let epoch = Tracks {
                renewed: matches!(&successor, Successor::Telephone(_))
                    .then(|| Arc::new(arc_swap::ArcSwapOption::empty())),
                audio: direction("audio")?,
                video: needs_video.then(|| direction("video")).transpose()?,
            };
            // This is permission to route an already selected source *to*
            // this port. An Observer never gets the reciprocal send epoch.
            owner.may_route_source = true;
            let sip = match (&root.sip, entry) {
                (Some(phone), Some(candidate)) if this == target => Some(phone.stage(
                    root.source.device()?,
                    sip_installed::Successor::Device(candidate),
                    &owner,
                    edges,
                    pair.publication.clone(),
                )?),
                _ => None,
            };
            let program = Arc::new(Program {
                replaced: if this == &remote {
                    beside.clone()
                } else {
                    replaced.clone()
                },
                ending: ending(this == target),
                unchosen: if this == &remote
                    && root.publishes_video()
                    && !root.edges.retained_watches()
                {
                    vec![Medium::Video]
                } else {
                    Vec::new()
                },
                others: if this == target {
                    std::mem::take(&mut carried)
                } else {
                    Vec::new()
                },
                sip,
                principal: principal.clone(),
                owner,
                peer: other,
                incoming,
                outgoing,
                epoch,
                send: OnceLock::new(),
                signed: signed.clone(),
            });
            routes.prepare(program.clone())?;
            pair.programs.push((routes.clone(), program));
        }
        if silent {
            pair.programs.reverse();
        }
        let [(_, target), (kept, remote)] = pair.programs.as_slice() else {
            return Err(denied());
        };
        if !observer && !unheard {
            target
                .send
                .set(remote.epoch.clone())
                .map_err(|_| denied())?;
        }
        // Somebody who may only listen sends nothing, so none of their sound is
        // on its way to either device.
        if !silent {
            remote
                .send
                .set(target.epoch.clone())
                .map_err(|_| denied())?;
            #[cfg(feature = "test-support")]
            if let Some(runtime) = root.runtime.upgrade() {
                (runtime.media.switch_faults).waits_for_the_mixer(kept.sound_on_the_way());
            }
            kept.keep_sending(
                root.source.origin.runtime_connection_id(),
                &target.epoch.audio,
            );
        }
        Ok(pair)
    }

    /// Whether a packet that arrives right now is let in: from either person of
    /// the switch, and from the new device to whoever came along. Asked in the
    /// owner turn that seals the pair, before it has published its routes.
    #[cfg(feature = "test-support")]
    pub(in crate::canonical_media) fn arriving_packets(&self) -> Vec<switch_faults::Arriving> {
        let sending = |(at, (routes, program)): (usize, &(Arc<Routes>, Arc<Program>))| {
            let scope = MediaScope {
                connection: program.owner.connection.connection(),
                conversation: program.owner.member.conversation(),
                session: program.owner.presence.session(),
                principal: &program.principal,
                purpose: MediaPurpose::Publish,
                paused: None,
            };
            let pair = program
                .outgoing
                .iter()
                .filter(|_| program.send.get().is_some());
            let others = program.others.iter().map(|other| &other.edge.source);
            pair.chain(others.filter(|port| &port.connection == scope.connection))
                .map(|port| {
                    let admitted = matches!(
                        routes.admit(&scope, port.transport, &port.binding),
                        Some(Ok(lease)) if lease.packet_epoch().is_some_and(|e| e.current())
                    );
                    switch_faults::Arriving {
                        medium: port.binding.negotiated.requested.medium,
                        // The programme of the new device is staged first.
                        from_new_device: at == 0,
                        admitted,
                    }
                })
                .collect::<Vec<_>>()
        };
        self.programs.iter().enumerate().flat_map(sending).collect()
    }

    /// Called in the same owner turn that installs the published edges.
    pub(in crate::canonical_media) fn seal(&self, session: &Session) -> bool {
        // Somebody who came along may have left since the switch. That ends
        // their own direction and never undoes the move.
        for other in self
            .programs
            .iter()
            .flat_map(|(_, p)| p.others.as_slice())
            .chain(self.beside_phone.iter().flat_map(|(_, p)| p.others()))
        {
            let Direction {
                from, to, track, ..
            } = &*other.epoch;
            if let Some(edge) = session.directed_witness(from, to, track) {
                let _ = other.epoch.granted.set(edge);
            }
        }
        self.publication.is_published()
            // Each selected edge is sealed by its receiver exactly once.
            && self.programs.iter().filter(|(_, p)| !p.incoming.is_empty()).all(|(_, p)| {
                std::iter::once(&p.epoch.audio)
                    .chain(p.epoch.video.iter())
                    .all(|epoch| {
                        session
                            .directed_witness(&epoch.from, &epoch.to, &epoch.track)
                            .is_some_and(|w| epoch.granted.set(w).is_ok())
                    })
            })
    }
}
