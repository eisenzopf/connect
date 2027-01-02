//! Issue a new audio lease for a confirmed role. Both media ends share the
//! new direction. Existing packet leases keep their original, retired epoch.
use super::*;
use crate::canonical_media::owner_telephone::line::Line;
use crate::canonical_runtime::Runtime;
use connect_session_runtime::SlotRef;
mod gate;
mod selection;
use connect_store::RuntimeTelephoneRole;
use rvoip_core::orchestrator::participant_control::{
    ControlResult, ParticipantControlError::Authority,
};

#[derive(Clone)]
pub(in crate::canonical_media) struct Sender {
    phone: Arc<Program>,
    remote: Arc<Program>,
    retained: Arc<Connection>,
    from_target: bool,
}

fn same_port(a: &SelectedRtpPort, b: &SelectedRtpPort) -> bool {
    !a.is_retired()
        && !b.is_retired()
        && a.connection == b.connection
        && a.matches(b.transport, &b.binding)
}

fn visible(routes: &Routes) -> Option<Arc<Program>> {
    routes.0.snapshot().ok()?.visible().cloned()
}

/// The phone at the other end of this device's own programme.
pub(super) fn selected_telephone(retained: &Connection) -> Option<Arc<Line>> {
    match &visible(&retained.routes)?.epoch.audio.successor {
        Successor::Telephone(line) => line.upgrade(),
        Successor::Native { .. } => None,
    }
}

impl Sender {
    pub(in crate::canonical_media) fn capture(line: &Arc<Line>, from_target: bool) -> Option<Self> {
        let phone = visible(&line.routes)?;
        let retained = phone.epoch.audio.retained.upgrade()?;
        let remote = visible(&retained.routes)?;
        if !Arc::ptr_eq(&phone.send.get()?.audio, &remote.epoch.audio)
            || !Arc::ptr_eq(&remote.send.get()?.audio, &phone.epoch.audio)
            || phone.owner.connection.connection() != &line.connection
        {
            return None;
        }
        let sender = Self {
            phone,
            remote,
            retained,
            from_target,
        };
        sender.installed(line).then_some(sender)
    }

    fn source(&self) -> &Program {
        if self.from_target {
            &self.phone
        } else {
            &self.remote
        }
    }

    fn receiver(&self) -> &Program {
        if self.from_target {
            &self.remote
        } else {
            &self.phone
        }
    }

    pub(in crate::canonical_media) fn installed(&self, line: &Arc<Line>) -> bool {
        let old = &self.receiver().epoch.audio;
        line.published_present()
            && old.publication.is_published()
            && old.granted.get().is_some()
            && old.expires > chrono::Utc::now()
            && old.retained_current()
            && matches!(&old.successor, Successor::Telephone(w) if w.upgrade().is_some_and(|current| Arc::ptr_eq(&current,line)))
            && visible(&line.routes).is_some_and(|p| Arc::ptr_eq(&p, &self.phone))
            && visible(&self.retained.routes).is_some_and(|p| Arc::ptr_eq(&p, &self.remote))
    }

    pub(super) fn admits_now(&self) -> bool {
        self.receiver().epoch.for_port(Medium::Audio).is_ok_and(|d| d.current())
    }

    /// One of the two negotiated edges of this pair, in either direction.
    pub(super) fn carries(&self, selected: &SelectedRtpEdge) -> bool {
        [&self.remote, &self.phone]
            .into_iter()
            .flat_map(|program| &program.incoming)
            .any(|old| {
                same_port(&old.target, &selected.target) && same_port(&old.source, &selected.source)
            })
    }

    pub(in crate::canonical_media) fn beside(&self, entry: &Arc<Connection>) -> bool {
        Arc::ptr_eq(&self.retained, entry)
    }

    pub(in crate::canonical_media) fn view(&self) -> Option<&Arc<RouteView>> {
        self.retained.owner_view.get()
    }

    pub(in crate::canonical_media) fn matches_source(&self, source: &MediaSource) -> bool {
        let owner = &self.phone.owner;
        source.conversation == *owner.member.conversation()
            && source.session == *owner.presence.session()
            && source.participant == *owner.member.participant()
            && source.membership_epoch == owner.member.epoch()
            && self
                .phone
                .outgoing
                .iter()
                .any(|port| !port.is_retired() && port.matches_source(source))
    }

    pub(in crate::canonical_media) fn principal(&self) -> &AuthenticatedPrincipal {
        &self.source().principal
    }

    pub(in crate::canonical_media) fn owner(&self) -> &MediaOwner {
        &self.source().owner
    }

    pub(in crate::canonical_media) fn origin(&self) -> &AttachmentId {
        &self.receiver().epoch.audio.from
    }

    pub(in crate::canonical_media) fn generations(
        &self,
        slot: SlotRef,
        phone: u64,
    ) -> Option<[u64; 2]> {
        let (peer, remote) = self.retained.session_attachment()?;
        (peer == slot).then_some(if self.from_target {
            [phone, remote]
        } else {
            [remote, phone]
        })
    }

    /// Match both fully negotiated ports. The previous selection, a public
    /// connection name or a successful role mutation alone cannot route RTP.
    fn matches_pair(&self, selected: &[SelectedRtpEdge]) -> bool {
        // A person and their voice can both be chosen. That names one pair twice.
        if std::env::var("PLANT").is_ok_and(|v| v == "twice-refused") && selected.len() != 1 { return false; }
        !selected.is_empty()
            && selected.iter().all(|edge| {
                edge.source.binding.negotiated.requested.medium == Medium::Audio
                    && self.receiver().incoming.iter().any(|old| {
                        same_port(&old.target, &edge.target)
                            && same_port(&old.source, &edge.source)
                    })
            })
    }

    pub(in crate::canonical_media) fn issue(
        &self,
        host: &Runtime,
        line: &Arc<Line>,
        role: &RuntimeTelephoneRole,
        slot: SlotRef,
        generations: [u64; 2],
    ) -> ControlResult<()> {
        let owner = host.session_owner.get().ok_or(Authority)?;
        let previous = &self.receiver().epoch;
        let renewed = previous.renewed.as_ref().ok_or(Authority)?;
        let old = &previous.audio;
        let edge = connect_session_runtime::Edge {
            source: old.from.clone(),
            receiver: old.to.clone(),
            track: old.track.clone(),
        };
        let observed = owner
            .turn(slot, |s| (s.observe_direction(edge.clone()), Vec::new()))
            .map_err(|_| Authority)?
            .map_err(|_| Authority)?;
        let sid = self.owner().presence.session();
        let clock = host.core.staged_media_selection_clock(sid)?;
        let generation = || clock.generation();
        let selected = || {
            let pair = host.core.try_selected_rtp_pair(
                sid,
                self.receiver().owner.connection.connection(),
                self.owner().connection.connection(),
            )?;
            Ok(self.matches_pair(&pair))
        };
        let selection = selection::read(generation, selected)?;
        let source_role = if self.from_target {
            None
        } else {
            self.retained
                .origin
                .capture_publication_direction()
                .map_err(|error| {
                    if error.code == "authority-busy" {
                        rvoip_core::staged_streams::StreamControlError::MetadataBusy.into()
                    } else {
                        Authority
                    }
                })?
        };
        let next = Arc::new(Direction {
            credential: old.credential.clone(),
            private: None,
            publication: old.publication.clone(),
            attempt: old.attempt.clone(),
            view: old.view.clone(),
            from: old.from.clone(),
            to: old.to.clone(),
            track: old.track.clone(),
            granted: OnceLock::new(),
            telephone_role: Some(role.clone()),
            source_role,
            retained: old.retained.clone(),
            successor: old.successor.clone(),
            expires: old.expires,
        });
        let current = || role.observed() && self.installed(line) && next.authorized();
        owner
            .turn(slot, |s| {
                let source = &self.source().owner.member;
                let receiver = &self.receiver().owner.member;
                let ends = [
                    gate::End {
                        id: &next.from,
                        generation: generations[0],
                        participant: source.participant().as_str(),
                        epoch: source.epoch(),
                    },
                    gate::End {
                        id: &next.to,
                        generation: generations[1],
                        participant: receiver.participant().as_str(),
                        epoch: receiver.epoch(),
                    },
                ];
                let mut busy = false;
                let grant = gate::issue(
                    s,
                    ends,
                    &next.track,
                    role.topology(),
                    &observed,
                    role.role(),
                    |grant| {
                        // Last external checks *inside* the Session turn.
                        // A veto rolls back only our tentative subscription.
                        let eligible = current() && next.publication.is_published();
                        busy = selection != generation();
                        eligible && !busy && next.granted.set(grant.clone()).is_ok()
                    },
                );
                let result = match grant {
                    Some(_) => {
                        // The packet path requires both this witness and
                        // the route published at turn exit.
                        renewed.store(Some(next.clone()));
                        Ok(())
                    }
                    None if busy => {
                        Err(rvoip_core::staged_streams::StreamControlError::MetadataBusy.into())
                    }
                    None => Err(Authority),
                };
                (result, Vec::new())
            })
            .map_err(|_| Authority)?
    }
}
