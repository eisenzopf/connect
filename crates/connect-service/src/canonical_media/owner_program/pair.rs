//! Stage both directions before Core switches the pair. Dropping an
//! unpublished pair withdraws the exact route program from both endpoints.
use super::*;
pub(in crate::canonical_media) struct Pair {
    pub(in crate::canonical_media) publication: PeerCutPublication,
    programs: Vec<(Arc<Routes>, Arc<Program>)>,
}

impl Drop for Pair {
    fn drop(&mut self) {
        if !self.publication.is_published() {
            for (routes, program) in &self.programs {
                routes.withdraw(program);
            }
        }
    }
}

impl Pair {
    pub(in crate::canonical_media) fn stage(
        held: &Invocation,
        attempt: &CutAttempt,
        successor: &Arc<NativeMediaOrigin>,
        edges: &[SelectedRtpEdge],
        ports: &[SelectedRtpPort],
    ) -> ControlResult<Self> {
        let denied = || StreamControlError::Authority;
        let start = &held.started()?.start;
        let root = &held.root;
        let allocation = root.allocated.get().ok_or_else(denied)?;
        let view = root.retained.owner_view.get().ok_or_else(denied)?;
        let expires = start
            .principal
            .expires_at
            .ok_or_else(denied)?
            .min(root.retained.principal.expires_at.ok_or_else(denied)?);
        let mut pair = Self {
            publication: PeerCutPublication::default(),
            programs: Vec::new(),
        };
        let target = &root.candidate;
        let remote = ConnectionId::from_string(root.retained.origin.runtime_connection_id());
        for (this, peer, principal, routes) in [
            (target, &remote, &start.principal, &start.routes),
            (
                &remote,
                target,
                &root.retained.principal,
                &root.retained.routes,
            ),
        ] {
            let mut owner = held.owner(this)?;
            let other = held.owner(peer)?;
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
            let direction = |track: &str| -> ControlResult<Arc<Direction>> {
                let epoch = Arc::new(Direction {
                    publication: pair.publication.clone(),
                    attempt: attempt.clone(),
                    view: view.clone(),
                    from: AttachmentId::new(peer.as_str()).map_err(|_| denied())?,
                    to: AttachmentId::new(this.as_str()).map_err(|_| denied())?,
                    track: TrackId::new(track).map_err(|_| denied())?,
                    granted: OnceLock::new(),
                    retained: Arc::downgrade(&root.retained),
                    successor: successor.clone(),
                    physical: allocation.physical.clone(),
                    expires,
                });
                if !epoch.selected() || !epoch.authorized() {
                    return Err(denied());
                }
                Ok(epoch)
            };
            let needs_video = if this == target {
                root.receives_video()
            } else {
                root.publishes_video()
            };
            if !incoming
                .iter()
                .any(|e| e.source.binding.negotiated.requested.medium == Medium::Audio)
                || !outgoing
                    .iter()
                    .any(|p| p.binding.negotiated.requested.medium == Medium::Audio)
                || !incoming.iter().all(|edge| root.selected_ports(edge))
                || needs_video
                    != incoming
                        .iter()
                        .any(|e| e.source.binding.negotiated.requested.medium == Medium::Video)
                || (needs_video
                    && (!owner.receive_media.contains(&Medium::Video)
                        || !other.send_media.contains(&Medium::Video)))
                || !owner.send_media.contains(&Medium::Audio)
                || !owner.receive_media.contains(&Medium::Audio)
            {
                return Err(denied());
            }
            let epoch = Tracks {
                audio: direction("audio")?,
                video: needs_video.then(|| direction("video")).transpose()?,
            };
            owner.may_route_source = true;
            let program = Arc::new(Program {
                principal: principal.clone(),
                owner,
                peer: other,
                incoming,
                outgoing,
                epoch,
                send: OnceLock::new(),
            });
            routes.prepare(program.clone())?;
            pair.programs.push((routes.clone(), program));
        }
        let [(_, target), (_, remote)] = pair.programs.as_slice() else {
            return Err(denied());
        };
        target
            .send
            .set(remote.epoch.clone())
            .map_err(|_| denied())?;
        remote
            .send
            .set(target.epoch.clone())
            .map_err(|_| denied())?;
        Ok(pair)
    }

    /// Called in the same owner turn that installs the published edges.
    pub(in crate::canonical_media) fn seal(&self, session: &Session) -> bool {
        self.publication.is_published()
            && self.programs.iter().all(|(_, p)| {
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
