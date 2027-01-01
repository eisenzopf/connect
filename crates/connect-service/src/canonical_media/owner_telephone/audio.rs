//! The one negotiated SIP stream shares the incumbent Core policy. Only
//! this reservation may configure its controller, and only while muted.
use super::{
    control::Invocation,
    dialog::{codec, Dialog},
};
use crate::canonical_media::{owner_members::active, owner_program::Routes, Policy};
use connect_media::replace::telephone::{Acceptance, ResourcesObservation};
use connect_protocol::{Error, Result};
use rvoip_core::{
    capability::CodecInfo, ids::StreamId, participant_transitions::PreparedParticipantReplacement,
    staged_streams::*, stream_lifecycle::*,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, OnceLock, Weak},
};

pub(crate) struct Audio {
    pub(in crate::canonical_media) policy: Weak<Policy>,
    pub(in crate::canonical_media) pending: PreparedParticipantReplacement,
    pub(in crate::canonical_media) line: Arc<super::line::Line>,
    pub(super) control: Invocation,
    pub(super) context: Arc<rvoip_sip::SipDeviceReplacementContext>,
    pub(super) codec: CodecInfo,
    pub(super) proof: OnceLock<Arc<PreparedMediaObservation>>,
    pub(super) probe: OnceLock<super::private::Probe>,
    pub(super) binding: OnceLock<ReadyMediaBinding>,
    activating: Mutex<()>,
}
pub(crate) struct Muted {
    pub(super) audio: Arc<Audio>,
    pub(super) controller: Arc<StreamController>,
    pub(crate) observed: ResourcesObservation,
    pub(crate) acceptance: Acceptance,
}
fn desired() -> DesiredStream {
    DesiredStream {
        logical_id: StreamId::from_string("telephone-audio"),
        medium: Medium::Audio,
        direction: StreamDirection::Both,
    }
}
fn configure_only(intent: &MediaControlIntent<'_>) -> bool {
    match intent {
        MediaControlIntent::Initialize => true,
        MediaControlIntent::Change {
            expected,
            desired: streams,
            replace,
        } => *expected == 0 && replace.is_empty() && **streams == [desired()],
        MediaControlIntent::Gate {
            expected,
            streams,
            action,
        } => {
            *expected == 1
                && *action == StreamGateAction::Mute
                && **streams == BTreeSet::from([desired().logical_id])
        }
        _ => false,
    }
}
impl Dialog {
    pub(crate) async fn mute(&self) -> Result<Muted> {
        let permit = &self.held.permit;
        let runtime = permit.current()?;
        let root = &permit.leg.pair;
        let handle = root.prepared.get().ok_or_else(Error::forbidden)?;
        let negotiated = self
            .context
            .negotiated_audio_codec()
            .map_err(|_| Error::forbidden())?;
        let acceptance = Acceptance {
            codecs: self.replacement()?.audio_codecs.clone(),
        };
        if negotiated.payload_type.is_none()
            || !acceptance.codecs.contains(&codec(&negotiated.name))
        {
            return Err(Error::forbidden());
        }
        let session = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let attachment = connect_session_runtime::ConnectionId::new(root.candidate.as_str())
            .map_err(|_| Error::forbidden())?;
        let audio = Arc::new_cyclic(|weak| Audio {
            policy: Arc::downgrade(&runtime.media),
            pending: handle.prepared_binding(),
            line: Arc::new(super::line::Line {
                policy: Arc::downgrade(&runtime.media).into(),
                private: weak.clone().into(),
                controller: OnceLock::new(),
                routes: Arc::new(Routes::default()),
                connection: root.candidate.clone(),
                generation: handle.prepared_binding().generation(),
                slot: root.slot,
                attachment,
                public: format!("conn_{}", uuid::Uuid::new_v4().simple()),
                record: handle.intent().operation_id.clone(),
                credential: permit.leg.account.witness.clone(),
                session: Arc::downgrade(session).into(),
                stop: runtime.stop.child_token(),
                tone_start: runtime.stop.child_token(),
                tone_order: Default::default(),
                endpoint: root.endpoint.clone(),
                issued: permit.generation,
                active: OnceLock::new(),
                codec: negotiated.clone(),
                projection: OnceLock::new(),
                origin: OnceLock::new(),
                retirement: Default::default(),
                release: Default::default(),
                context: self.context.clone(),
                membership: permit.leg.membership.clone(),
                host: Arc::downgrade(&runtime).into(),
            }),
            control: self.held.clone(),
            context: self.context.clone(),
            codec: negotiated,
            proof: OnceLock::new(),
            probe: OnceLock::new(),
            binding: OnceLock::new(),
            activating: Mutex::new(()),
        });
        audio.line.retirement.bind(&audio.line.stop);
        audio
            .line
            .register(&runtime.media)
            .map_err(|_| Error::forbidden())?;
        let controller = self
            .context
            .prepare_media_controller(runtime.media.clone(), 4, &audio)
            .map_err(|_| Error::forbidden())?;
        audio
            .line
            .controller
            .set(Arc::downgrade(&controller).into())
            .map_err(|_| Error::forbidden())?;
        controller
            .change_with_held(
                0,
                &[desired()],
                &BTreeSet::new(),
                root.deadline,
                handle.cancellation(),
                Arc::new(audio.clone()),
            )
            .await
            .map_err(|_| Error::forbidden())?;
        controller
            .set_media_gate_with_held(
                1,
                &BTreeSet::from([desired().logical_id]),
                StreamGateAction::Mute,
                root.deadline,
                Arc::new(audio.clone()),
            )
            .await
            .map_err(|_| Error::forbidden())?;
        permit.current()?;
        let bindings = controller.active_bindings();
        let [binding] = bindings.as_slice() else {
            return Err(Error::forbidden());
        };
        if controller.revision() != 2
            || binding.connection_generation != audio.pending.generation()
            || binding.negotiated.requested != desired()
            || binding.negotiated.format != audio.format()
            || !audio.proof.get().is_some_and(|p| p.is_committed())
        {
            return Err(Error::forbidden());
        }
        audio
            .binding
            .set(binding.clone())
            .map_err(|_| Error::forbidden())?;
        let observed = ResourcesObservation {
            bindings: bindings.len(),
            controller_revision: controller.revision(),
            codec: codec(&audio.codec.name),
            payload_type: audio.codec.payload_type,
            clock_rate_hz: audio.codec.clock_rate_hz,
            channels: audio.codec.channels,
            stream_id: binding.negotiated.requested.logical_id.as_str().into(),
            stream_generation: binding.generation,
        };
        Ok(Muted {
            audio,
            controller,
            acceptance,
            observed,
        })
    }
}
impl Audio {
    fn format(&self) -> MediaFormat {
        MediaFormat::Encoded {
            name: codec(&self.codec.name),
            clock_rate_hz: self.codec.clock_rate_hz,
            channels: self.codec.channels,
            fmtp: self.codec.fmtp.clone(),
        }
    }
    pub(super) fn scope(&self, scope: &MediaScope<'_>) -> ControlResult<()> {
        if scope.connection != self.pending.binding().connection()
            || scope.session != self.pending.appearance().session()
            || scope.conversation != self.control.target.member.conversation()
            || !reliable_data::same_credential(scope.principal, &self.control.target.principal)
        {
            return Err(StreamControlError::Authority);
        }
        Ok(())
    }
    pub(super) fn owners(&self) -> ControlResult<(MediaOwner, MediaOwner)> {
        self.owners_at(None)
    }
    pub(super) fn owners_at(
        &self,
        attempt: Option<&connect_session_runtime::CutAttempt>,
    ) -> ControlResult<(MediaOwner, MediaOwner)> {
        self.control
            .permit
            .current_at(attempt)
            .map_err(|_| StreamControlError::Authority)?;
        let leg = &self.control.permit.leg;
        let target = &self.control.target;
        let old = active(
            leg.pair
                .source
                .device()
                .map_err(|_| StreamControlError::Authority)?,
        )
        .map_err(|_| StreamControlError::Authority)?;
        if target.principal.is_expired()
            || target.principal.subject != leg.route.identity_id
            || target.member.identity() != old.member.identity()
            || target.member.participant() != old.member.participant()
            || target.member.epoch() != old.member.epoch()
            || !old.receive_media.contains(&Medium::Audio)
            || !old.send_media.contains(&Medium::Audio)
            || self
                .context
                .negotiated_audio_codec()
                .map_err(|_| StreamControlError::NotReady)?
                != self.codec
        {
            return Err(StreamControlError::Authority);
        }
        let formats = vec![MediaCapability {
            medium: Medium::Audio,
            formats: vec![self.format()],
        }];
        let caps = EndpointMediaCapabilities {
            send: formats.clone(),
            receive: formats,
            max_streams: 1,
            renegotiation: false,
        };
        let owner = MediaOwner {
            actor: target.member.clone(),
            member: target.member.clone(),
            presence: self.pending.appearance().clone(),
            endpoint: target.endpoint.clone(),
            connection: self.pending.binding().clone(),
            local: caps.clone(),
            remote: caps,
            send_media: BTreeSet::from([Medium::Audio]),
            receive_media: BTreeSet::from([Medium::Audio]),
            may_control: true,
            may_route_source: false,
        };
        Ok((owner, old))
    }
    pub(super) fn owner(&self) -> ControlResult<MediaOwner> {
        let (owner, old) = self.owners()?;
        match self.proof.get().filter(|p| p.is_committed()) {
            Some(proof) => proof.current_replacement_resources(owner, &old, &self.pending),
            None => Ok(owner),
        }
    }
    pub(in crate::canonical_media) fn resources(
        self: &Arc<Self>,
        policy: &Policy,
        scope: &MediaScope<'_>,
        intent: &MediaControlIntent<'_>,
    ) -> ControlResult<MediaControl> {
        self.scope(scope)?;
        if !std::ptr::eq(policy, self.policy.as_ptr())
            || !configure_only(intent)
            || self.binding.get().is_some()
        {
            return Err(StreamControlError::Authority);
        }
        let pair = &self.control.permit.leg.pair;
        MediaControl::new(
            Box::new(Held {
                audio: self.clone(),
                owner: self.owner()?,
            }),
            pair.prepared
                .get()
                .ok_or(StreamControlError::Authority)?
                .cancellation(),
            pair.deadline,
        )
    }
}
struct Held {
    audio: Arc<Audio>,
    owner: MediaOwner,
}
impl MediaAuthorityLease for Held {
    fn authority(&self) -> &MediaOwner {
        &self.owner
    }
    fn control_owner(&self) -> ControlResult<Box<MediaOwner>> {
        self.audio.owner().map(Box::new)
    }
    fn control_prepared(
        &self,
        proof: &Arc<PreparedMediaObservation>,
    ) -> ControlResult<Box<MediaOwner>> {
        let (new, old) = self.audio.owners()?;
        let _guard = self
            .audio
            .activating
            .try_lock()
            .map_err(|_| StreamControlError::NotReady)?;
        if self
            .audio
            .proof
            .get()
            .is_some_and(|p| !Arc::ptr_eq(p, proof))
        {
            return Err(StreamControlError::Authority);
        }
        let active = proof.activate_replacement_resources(new, &old, &self.audio.pending)?;
        self.audio.proof.get_or_init(|| proof.clone());
        Ok(Box::new(active))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resource_control_admits_one_initial_duplex_stream_and_no_replacement() {
        let change = |expected, streams: &[DesiredStream], replace: &BTreeSet<StreamId>| {
            configure_only(&MediaControlIntent::Change {
                expected,
                desired: streams,
                replace,
            })
        };
        let empty = BTreeSet::new();
        assert!(configure_only(&MediaControlIntent::Initialize));
        assert!(change(0, &[desired()], &empty));
        assert!(!change(1, &[desired()], &empty));
        assert!(!change(0, &[desired(), desired()], &empty));
        assert!(!change(
            0,
            &[desired()],
            &BTreeSet::from([desired().logical_id])
        ));
        let mut other = desired();
        other.logical_id = StreamId::from_string("incumbent-audio");
        assert!(!change(0, &[other], &empty));
        let mut video = desired();
        video.medium = Medium::Video;
        assert!(!change(0, &[video], &empty));
    }

    #[test]
    fn private_resource_grant_cannot_unmute_or_control_the_incumbent() {
        use StreamGateAction::*;
        let gate = |expected, action, streams: &BTreeSet<StreamId>| {
            configure_only(&MediaControlIntent::Gate {
                expected,
                streams,
                action,
            })
        };
        let mut selected = BTreeSet::from([desired().logical_id]);
        assert!(gate(1, Mute, &selected));
        assert!(!gate(0, Mute, &selected));
        assert!(!gate(2, Mute, &selected));
        for other in [Unmute, Pause, Resume] {
            assert!(!gate(1, other, &selected));
        }
        selected.insert(StreamId::from_string("incumbent-audio"));
        assert!(!gate(1, Mute, &selected));
        selected.remove(&desired().logical_id);
        assert!(!gate(1, Mute, &selected));
    }
}
