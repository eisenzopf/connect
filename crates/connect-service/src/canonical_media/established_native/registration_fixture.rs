use super::*;
use connect_protocol::Error;
use rvoip_core::{
    ids::{ConversationId, ParticipantId},
    orchestrator::Orchestrator,
};
use std::sync::TryLockError;

impl crate::Service {
    /// Exercise the exact post-cut control selections through the same
    /// installed policy as Core, without bypassing a retired lease.
    pub fn check_post_cut_camera_for_test(&self, from: &str, to: &str, send: u16, receive: u16) {
        let runtime = self.canonical_runtime.get().unwrap();
        let policy = &runtime.media;
        let entries = policy.entries.snapshot().unwrap();
        let member = |id: &str| {
            let mut selected = entries
                .public(id)
                .filter(|e| e.origin.connection_id() == id);
            let one = selected.next().unwrap().clone();
            assert!(selected.next().is_none());
            one
        };
        let source = member(from);
        let target = member(to);
        let publisher = ConnectionId::from_string(source.origin.runtime_connection_id());
        let recipient = ConnectionId::from_string(target.origin.runtime_connection_id());
        let conversation = ConversationId::from_string(source.origin.conversation_id());
        let session = SessionId::from_string(source.origin.session_id());
        let pair = runtime
            .core
            .try_selected_rtp_pair(&session, &recipient, &publisher)
            .unwrap();
        let edge = pair
            .iter()
            .find(|edge| {
                edge.source.binding.stream_local_id == send
                    && edge.target.binding.stream_local_id == receive
                    && edge.source.binding.negotiated.requested.medium == Medium::Video
                    && edge.target.binding.negotiated.requested.medium == Medium::Video
            })
            .expect("selected camera pair");
        let incoming = MediaSource {
            conversation: conversation.clone(),
            session: session.clone(),
            connection: publisher.clone(),
            participant: ParticipantId::from_string(source.origin.participant_id()),
            membership_epoch: source.origin.membership_epoch(),
            connection_generation: edge.source.binding.connection_generation,
            logical_id: edge.source.binding.negotiated.requested.logical_id.clone(),
            transport_id: edge.source.binding.transport_id.clone(),
            stream_generation: edge.source.binding.generation,
        };
        let publish = MediaScope {
            conversation: &conversation,
            session: &session,
            connection: &publisher,
            principal: &source.principal,
            purpose: MediaPurpose::Publish,
            paused: None,
        };
        let receive = MediaScope {
            conversation: &conversation,
            session: &session,
            connection: &recipient,
            principal: &target.principal,
            purpose: MediaPurpose::Receive { source: &incoming },
            paused: None,
        };
        let check =
            |request: &MediaScope<'_>, port: &SelectedRtpPort, binding: &ReadyMediaBinding| {
                policy
                    .current_established_rtp_packet(request, port.transport, binding)
                    .expect("an owned camera cannot fall through to a generic packet grant")
            };
        for (request, port) in [(&publish, &edge.source), (&receive, &edge.target)] {
            let admitted = check(request, port, &port.binding).expect("exact camera selection");
            assert!(admitted.packet_epoch().unwrap().current());
            let mut changed = port.binding.clone();
            changed.stream_local_id ^= 1;
            assert!(check(request, port, &changed).is_err());
            changed = port.binding.clone();
            changed.generation ^= 1;
            assert!(check(request, port, &changed).is_err());
        }
        let mut wrong = incoming.clone();
        wrong.stream_generation ^= 1;
        let mismatched = MediaScope {
            purpose: MediaPurpose::Receive { source: &wrong },
            ..receive
        };
        assert!(check(&mismatched, &edge.target, &edge.target.binding).is_err());
        let mut outside = incoming.clone();
        outside.connection = ConnectionId::from_string("unselected-camera");
        let foreign = MediaScope {
            purpose: MediaPurpose::Receive { source: &outside },
            ..mismatched
        };
        assert!(check(&foreign, &edge.target, &edge.target.binding).is_err());
        let wrong_signer = MediaScope {
            principal: &target.principal,
            ..publish
        };
        assert!(check(&wrong_signer, &edge.source, &edge.source.binding).is_err());
    }

    /// Whether the switch itself still answers for the selected voice of
    /// `from`: for its own sending, and for `to` hearing it. A switch that
    /// answers refuses another port of the same device too, so nothing it
    /// refuses reaches the ordinary route.
    pub fn switch_decides_voice_for_test(&self, from: &str, to: &str) -> [bool; 2] {
        let media = &self.canonical_runtime.get().unwrap().media;
        self.selected_voice_for_test(from, to, |member, scope, port| {
            let answer = switch_answers(member, scope, port, &port.binding);
            assert_ne!(answer, Some(false), "the selected voice passes");
            let mut other = port.binding.clone();
            other.stream_local_id ^= 1;
            let refused = switch_answers(member, scope, port, &other);
            assert_ne!(refused, Some(true));
            assert_eq!(answer.is_some(), refused.is_some());
            // The whole check agrees, whoever answered. Core asks for a fresh
            // decision where no installed route gives one.
            let whole = media
                .current_established_rtp_packet(scope, port.transport, &port.binding)
                .map_or_else(|| media.current(scope).map(drop), |lease| lease.map(drop));
            whole.expect("the selected voice stays allowed");
            answer.is_some()
        })
    }

    /// What the switch alone says about the selected voice of `from`, for its
    /// own sending and for `to` hearing it: allowed, refused, or no answer.
    pub fn switch_answers_voice_for_test(&self, from: &str, to: &str) -> [Option<bool>; 2] {
        self.selected_voice_for_test(from, to, |member, scope, port| {
            switch_answers(member, scope, port, &port.binding)
        })
    }

    /// End the voice of a person's devices in the live Session, as a changed
    /// role does there. Nothing is saved, and Core's selection stays.
    pub fn end_voice_in_session_for_test(&self, connection: &str) {
        let runtime = self.canonical_runtime.get().unwrap();
        let owner = runtime.session_owner.get().unwrap();
        let attached = owner.attached(connection).unwrap();
        owner
            .turn(attached.slot, |session| {
                let person = session
                    .attachment(&attached.runtime)
                    .unwrap()
                    .participant
                    .clone();
                ((), session.restrict_observer(&person).unwrap())
            })
            .unwrap();
    }

    fn selected_voice_for_test<T>(
        &self,
        from: &str,
        to: &str,
        ask: impl Fn(&Connection, &MediaScope<'_>, &SelectedRtpPort) -> T,
    ) -> [T; 2] {
        let runtime = self.canonical_runtime.get().unwrap();
        let entries = runtime.media.entries.snapshot().unwrap();
        let member = |id: &str| {
            let mut found = entries
                .values()
                .filter(|entry| entry.origin.connection_id() == id);
            let one = found.next().unwrap().clone();
            assert!(found.next().is_none());
            one
        };
        let (source, target) = (member(from), member(to));
        let publisher = ConnectionId::from_string(source.origin.runtime_connection_id());
        let recipient = ConnectionId::from_string(target.origin.runtime_connection_id());
        let conversation = ConversationId::from_string(source.origin.conversation_id());
        let session = SessionId::from_string(source.origin.session_id());
        let pair = runtime
            .core
            .try_selected_rtp_pair(&session, &recipient, &publisher)
            .unwrap();
        let edge = pair
            .iter()
            .find(|edge| edge.source.binding.negotiated.requested.medium == Medium::Audio)
            .expect("selected voice pair");
        let incoming = MediaSource {
            conversation: conversation.clone(),
            session: session.clone(),
            connection: publisher.clone(),
            participant: ParticipantId::from_string(source.origin.participant_id()),
            membership_epoch: source.origin.membership_epoch(),
            connection_generation: edge.source.binding.connection_generation,
            logical_id: edge.source.binding.negotiated.requested.logical_id.clone(),
            transport_id: edge.source.binding.transport_id.clone(),
            stream_generation: edge.source.binding.generation,
        };
        let ask = |member: &Connection, port: &SelectedRtpPort, purpose: MediaPurpose<'_>| {
            let scope = MediaScope {
                conversation: &conversation,
                session: &session,
                connection: &ConnectionId::from_string(member.origin.runtime_connection_id()),
                principal: &member.principal,
                purpose,
                paused: None,
            };
            ask(member, &scope, port)
        };
        [
            ask(&source, &edge.source, MediaPurpose::Publish),
            ask(
                &target,
                &edge.target,
                MediaPurpose::Receive { source: &incoming },
            ),
        ]
    }
}

fn switch_answers(
    member: &Connection,
    scope: &MediaScope<'_>,
    port: &SelectedRtpPort,
    binding: &ReadyMediaBinding,
) -> Option<bool> {
    member
        .routes
        .admit_installed(scope, port.transport, binding, &|| None, || {
            panic!("a voice is not a camera")
        })
        .map(|answer| {
            answer.is_ok_and(|lease| lease.packet_epoch().is_some_and(|epoch| epoch.current()))
        })
}

impl Policy {
    pub(crate) fn with_native_registration_writers_for_test<T>(
        &self,
        core: &Orchestrator,
        [publisher, recipient]: [&ConnectionId; 2],
        sends: [u16; 2],
        receives: [u16; 2],
        hold: impl FnOnce() -> T,
    ) -> connect_protocol::Result<T> {
        if publisher == recipient {
            return Err(Error::forbidden());
        }
        let source = self.entry(publisher).map_err(|_| Error::forbidden())?;
        let target = self.entry(recipient).map_err(|_| Error::forbidden())?;
        if source.origin.conversation_id() != target.origin.conversation_id()
            || source.origin.session_id() != target.origin.session_id()
        {
            return Err(Error::forbidden());
        }
        let source_routes = source
            .established_quic
            .as_ref()
            .filter(|bindings| bindings.is_ordinary())
            .ok_or_else(|| established_preparation_error(StreamControlError::NotReady))?;
        let target_routes = target
            .established_quic
            .as_ref()
            .filter(|bindings| bindings.is_ordinary())
            .ok_or_else(|| established_preparation_error(StreamControlError::NotReady))?;
        let session = SessionId::from_string(source.origin.session_id());
        let selected = core
            .try_selected_rtp_pair(&session, recipient, publisher)
            .map_err(core_rtp_metadata_error)
            .map_err(established_preparation_error)?;

        // Core's metadata reads have ended. Exclude the two real installed-route
        // writers in stable order, then check the same immutable packet epochs
        // actual RTP uses. Neither check prepares or refreshes a route.
        let (first, second) = if publisher < recipient {
            (source_routes, target_routes)
        } else {
            (target_routes, source_routes)
        };
        let _first = first.routes.try_lock().map_err(writer_error)?;
        let _second = second.routes.try_lock().map_err(writer_error)?;
        for ((medium, send), receive) in [Medium::Audio, Medium::Video]
            .into_iter()
            .zip(sends)
            .zip(receives)
        {
            let mut ports = selected
                .iter()
                .filter(|edge| {
                    edge.source.binding.negotiated.requested.medium == medium
                        && edge.target.binding.negotiated.requested.medium == medium
                })
                .peekable();
            if ports.peek().is_none() {
                return Err(established_preparation_error(StreamControlError::NotReady));
            }
            let edge = ports
                .find(|edge| {
                    edge.source.connection == *publisher
                        && edge.target.connection == *recipient
                        && edge.source.transport == Transport::Quic
                        && edge.target.transport == Transport::Quic
                        && edge.source.binding.stream_local_id == send
                        && edge.target.binding.stream_local_id == receive
                        && edge.source.binding.connection_generation == source.origin.generation()
                        && edge.target.binding.connection_generation == target.origin.generation()
                        && !edge.source.is_retired()
                        && !edge.target.is_retired()
                })
                .ok_or_else(Error::forbidden)?;
            let ingress = &edge.source.binding;
            let incoming = MediaSource {
                conversation: ConversationId::from_string(source.origin.conversation_id()),
                session: session.clone(),
                connection: publisher.clone(),
                participant: ParticipantId::from_string(source.origin.participant_id()),
                membership_epoch: source.origin.membership_epoch(),
                connection_generation: ingress.connection_generation,
                logical_id: ingress.negotiated.requested.logical_id.clone(),
                transport_id: ingress.transport_id.clone(),
                stream_generation: ingress.generation,
            };
            let publish = MediaScope {
                conversation: &incoming.conversation,
                session: &session,
                connection: publisher,
                principal: &source.principal,
                purpose: MediaPurpose::Publish,
                paused: None,
            };
            source_routes
                .admit(&publish, None, None, edge.source.transport, ingress)
                .map_err(established_preparation_error)?;
            let receive = MediaScope {
                connection: recipient,
                principal: &target.principal,
                purpose: MediaPurpose::Receive { source: &incoming },
                ..publish
            };
            target_routes
                .admit(
                    &receive,
                    Some(&incoming),
                    Some(&source.origin),
                    edge.target.transport,
                    &edge.target.binding,
                )
                .map_err(established_preparation_error)?;
        }
        Ok(hold())
    }
}

fn writer_error<T>(error: TryLockError<T>) -> Error {
    match error {
        TryLockError::WouldBlock => established_preparation_error(StreamControlError::MetadataBusy),
        TryLockError::Poisoned(_) => Error::storage(),
    }
}
