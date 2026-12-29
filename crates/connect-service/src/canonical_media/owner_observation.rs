//! Assemble the SDK receipt only from a confirmed participant movement,
//! activated transport and Core's exact sequence boundaries.
use super::{owner_move::NativeMove, owner_turn::Publication, *};
use connect_protocol::{
    provisioning::EndpointTransport,
    replacement_activation::{
        NativeActivationAudience, NativeActivationBoundary, NativeSequenceCut, PROFILE,
    },
    Error, Result,
};
use rvoip_core::staged_streams::ReplacementActivationScope;
use serde_json::json;

impl NativeMove {
    pub(super) fn observation(
        &self,
        publication: &Publication,
        origin: &NativeMediaOrigin,
    ) -> Result<serde_json::Value> {
        let outcome = &publication.observed;
        let media = &outcome.media;
        let actual = media
            .participant_replacement
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let boundary = media
            .replacement_activation
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        let preparation = self.prepared.get().ok_or_else(Error::forbidden)?;
        let expected = preparation.intent();
        let started = self.started.get().ok_or_else(Error::forbidden)?;
        let start = &started.start;
        let connection = &start.target.connection;
        let revision = media
            .receiver_revisions
            .get(&self.candidate)
            .copied()
            .ok_or_else(Error::forbidden)?;
        if !publication.pair.publication.is_published()
            || !preparation.is_committed()
            || actual.operation_id != start.record
            || actual.correlation_id != expected.correlation_id
            || actual.session.as_str() != connection.session_id
            || actual.participant.as_str() != connection.participant_id
            || actual.membership_epoch != connection.membership_epoch
            || actual.replaced != expected.source
            || actual.replaced != outcome.replaced
            || actual.admitted != self.candidate
            || actual.admitted != outcome.admitted
            || actual.retained != expected.retained
            || actual.retained != outcome.retained
            || actual.endpoint != expected.endpoint
            || actual.device != expected.device
            || actual.confirmation != expected.confirmation
            || actual.generation != connection.generation
            || actual.role != *start.pending.appearance().role()
            || actual.revision <= expected.expected_revision
            || boundary.operation() != actual.operation_id
            || boundary.source() != &actual.replaced
            || boundary.target() != &actual.admitted
            || boundary.generation() != actual.generation
            || boundary.revision() != revision
            || started.controller.revision() != revision
        {
            return Err(Error::forbidden());
        }
        let streams = boundary
            .streams()
            .iter()
            .map(|cut| {
                let id = cut.identity();
                NativeSequenceCut {
                    stream_id: id.logical().as_str().to_owned(),
                    stream_local_id: id.handle(),
                    stream_generation: id.generation(),
                    physical_incarnation: format!("{:032x}", id.incarnation()),
                    sequence_space: "native-outer-u32".into(),
                    public_sequence_floor: cut.public_sequence_floor(),
                    cursor_ordinal: cut.ordinal(),
                    submission_observed: false,
                }
            })
            .collect::<Vec<_>>();
        let private = origin.private_successor_capture();
        let audience = match (&self.private, publication.handle.private_successor()) {
            (None, None) if private.is_none() => {
                if matches!(boundary.scope(), ReplacementActivationScope::PublicNative) {
                    let gates = publication
                        .handle
                        .audience()
                        .commit()
                        .captured_gates(&self.candidate)
                        .ok_or_else(Error::forbidden)?;
                    if streams.iter().any(|cut| {
                        !gates.iter().any(|gate| {
                            gate.negotiated.requested.logical_id.as_str() == cut.stream_id
                                && gate.stream_local_id == cut.stream_local_id
                                && gate.generation == cut.stream_generation
                        })
                    }) {
                        return Err(Error::forbidden());
                    }
                }
                // Core inherits gates only for the mapped streams. A muted
                // auxiliary camera can be negotiated without joining the cut.
                let selected_video = self
                    .video
                    .iter()
                    .flat_map(|v| {
                        v.mapping
                            .receivers
                            .iter()
                            .chain(&v.mapping.publications)
                            .map(|m| m.replacement.as_str())
                    })
                    .collect::<BTreeSet<_>>();
                audience(
                    &self.endpoint.transport,
                    &start.target.offer,
                    &selected_video,
                    boundary.scope(),
                    streams,
                )?
            }
            (Some(pair), Some(next))
                if next.succeeds(&pair.handle)
                    && next.primary_connection() == &actual.admitted
                    && next.audience().operation_id() == pair.grant.consultation()
                    && private.is_some() =>
            {
                private_audience(
                    &self.endpoint.transport,
                    &start.target.offer,
                    pair.grant.consultation(),
                    boundary.scope(),
                    &streams,
                )?
            }
            _ => return Err(Error::forbidden()),
        };
        let proof = NativeActivationBoundary {
            profile: PROFILE.into(),
            operation_record_id: start.record.clone(),
            operation_id: self.operation.clone(),
            source_connection_id: self.source.origin.connection_id().into(),
            target_connection_id: connection.connection_id.clone(),
            target_generation: actual.generation,
            stream_revision: revision,
            audience,
        };
        proof.validate()?;
        let topology = self
            .expected_revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        let readiness = json!({
            "streams": started.accepted,
            "stream_revision": revision,
            "participant_revision": actual.revision,
        });
        let mut result = json!({
            "activation_state":"ready",
            "retained_connection_ids":[self.retained.origin.connection_id()],
            "admitted_connection_ids":[connection.connection_id],
            "retired_connection_ids":[self.source.origin.connection_id()],
            "conversation_revision":null, "session_revision":topology,
            "connection_id":connection.connection_id,
            "replaces":self.source.origin.connection_id(),
            "generation":actual.generation, "participant_id":connection.participant_id,
            "membership_epoch":actual.membership_epoch, "endpoint_id":connection.endpoint_id,
            "device_id":start.target.device_id, "readiness":readiness,
            "physical_readiness":readiness, "native_activation":proof,
        });
        if let Some(capture) = private {
            let pair = self.private.as_ref().ok_or_else(Error::forbidden)?;
            let expected = publication
                .private_before
                .as_ref()
                .ok_or_else(Error::forbidden)?;
            let commit = publication.handle.audience().commit();
            let mut revisions = serde_json::Map::new();
            // Use only the sealed plan and its actual commit. The peer may
            // have disconnected by now. Installing a live route separately
            // requires current authority over both physical endpoints.
            for runtime_id in std::iter::once(self.retained.origin.runtime_connection_id())
                .chain(pair.grant.held_native_runtime_id())
            {
                let id = ConnectionId::from_string(runtime_id);
                let before = *expected.get(&id).ok_or_else(Error::forbidden)?;
                let after = *media
                    .receiver_revisions
                    .get(&id)
                    .ok_or_else(Error::forbidden)?;
                if !commit
                    .captured_gates(&id)
                    .is_some_and(|gates| gates.is_empty())
                    || before == 0
                    || (before != after && before.checked_add(1) != Some(after))
                    || revisions
                        .insert(runtime_id.to_owned(), json!([before, after]))
                        .is_some()
                {
                    return Err(Error::forbidden());
                }
            }
            result["private_receiver_revisions"] = revisions.into();
            result["private_successor"] = capture;
        } else {
            // Preserve the sealed pre-cut scene and actual public receiver
            // revision even if the physical peer is gone by installation.
            let retained = &self.retained.origin;
            let id = &outcome.retained;
            let before = publication.retained_before.ok_or_else(Error::forbidden)?;
            let after = *media
                .receiver_revisions
                .get(id)
                .ok_or_else(Error::forbidden)?;
            let commit = publication.handle.audience().commit();
            // An already installed, unchanged SIP receiver is also in this
            // cut. Read only sealed facts here. Live installation separately
            // verifies the controller, credentials and current ports.
            let phone = self
                .sip
                .as_ref()
                .map(|sip| sip.phone.owner.connection.connection());
            if let Some(sip) = phone {
                let previous = publication.sip_before.ok_or_else(Error::forbidden)?;
                let observed = *media
                    .receiver_revisions
                    .get(sip)
                    .ok_or_else(Error::forbidden)?;
                if (sip == id) != self.retained.is_phone()
                    || sip == &outcome.replaced
                    || sip == &outcome.admitted
                    || commit.captured_gates(sip).is_none()
                    || previous == 0
                    || (previous != observed && previous.checked_add(1) != Some(observed))
                {
                    return Err(Error::forbidden());
                }
            }
            if retained.runtime_connection_id() != id.as_str()
                || commit.captured_gates(id).is_none()
                || commit.connections().any(|c| {
                    c != id
                        && c != &outcome.replaced
                        && c != &outcome.admitted
                        && Some(c) != phone
                        && !publication.kept(c)
                })
                || before == 0
                || !(before == after || before.checked_add(1) == Some(after))
            {
                return Err(Error::forbidden());
            }
            // Whoever is on a phone has no public stream counter to confirm.
            if self.retained.device().is_ok() {
                result["retained_receiver_revision"] =
                    crate::session_runtime::publications::retained_receipt(retained, before, after);
            }
        }
        if let Some(video) = self.video.as_ref().filter(|v| v.requires_public()) {
            result["webrtc_public_video_phase"] =
                serde_json::to_value(video.observation(self, true)?)
                    .map_err(|_| Error::storage())?;
            if let Some(bridge) = self.bridge_snapshot() {
                if bridge.feeding.is_none() || bridge.decoded_ready.is_none() {
                    return Err(Error::forbidden());
                }
                result["webrtc_public_video_bridge"] =
                    serde_json::to_value(bridge).map_err(|_| Error::storage())?;
            }
        }
        Ok(result)
    }
}

// Only Core's exact closed audience can continue an established pair.
// A public cursor, another consultation, or an adapter fallback is a refusal.
fn private_audience(
    transport: &EndpointTransport,
    offer: &serde_json::Value,
    parent: &str,
    scope: &ReplacementActivationScope,
    streams: &[NativeSequenceCut],
) -> Result<NativeActivationAudience> {
    let ReplacementActivationScope::PrivateConsultation { original_operation } = scope else {
        return Err(Error::forbidden());
    };
    if original_operation != parent
        || parent.is_empty()
        || !streams.is_empty()
        || !matches!(
            (transport, offer["substrate"].as_str()),
            (EndpointTransport::Quic, Some("quic"))
                | (EndpointTransport::Webtransport, Some("webtransport"))
        )
    {
        return Err(Error::forbidden());
    }
    Ok(NativeActivationAudience::PrivateConsultation {
        original_operation: original_operation.clone(),
    })
}

// WebRTC owns its own packet sequence space. A non-native boundary must
// never satisfy a native floor check, nor can a native cursor stand in for
// a WebRTC decoder or packet observation.
fn audience(
    transport: &EndpointTransport,
    offer: &serde_json::Value,
    selected_video: &BTreeSet<&str>,
    scope: &ReplacementActivationScope,
    streams: Vec<NativeSequenceCut>,
) -> Result<NativeActivationAudience> {
    match (transport, offer["substrate"].as_str(), scope) {
        (
            EndpointTransport::Webrtc,
            Some("websocket+webrtc"),
            ReplacementActivationScope::UnsupportedAdapter,
        ) if streams.is_empty() => {
            return Ok(NativeActivationAudience::Unsupported {
                reason: "non-native-adapter".into(),
            });
        }
        (EndpointTransport::Quic, Some("quic"), ReplacementActivationScope::PublicNative)
        | (
            EndpointTransport::Webtransport,
            Some("webtransport"),
            ReplacementActivationScope::PublicNative,
        ) => {}
        _ => return Err(Error::forbidden()),
    }
    let expected: BTreeSet<_> = offer["streams_offered"]
        .as_array()
        .ok_or_else(Error::forbidden)?
        .iter()
        .filter(|s| {
            matches!(s["direction"].as_str(), Some("recvonly" | "sendrecv"))
                && (s["kind"] == "audio"
                    || (s["kind"] == "video"
                        && s["id"]
                            .as_str()
                            .is_some_and(|id| selected_video.contains(id))))
        })
        .map(|s| s["id"].as_str().ok_or_else(Error::forbidden))
        .collect::<Result<_>>()?;
    if expected.is_empty()
        || expected.len() != streams.len()
        || expected != streams.iter().map(|cut| cut.stream_id.as_str()).collect()
    {
        return Err(Error::forbidden());
    }
    Ok(NativeActivationAudience::Public { streams })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ReplacementActivationScope::{PublicNative, UnsupportedAdapter};
    #[test]
    fn a_web_rtc_result_has_no_native_cursor_and_cannot_stand_in_for_one() {
        let rtc = json!({"substrate":"websocket+webrtc"});
        let cursor = NativeSequenceCut {
            stream_id: "ear".into(),
            stream_local_id: 1,
            stream_generation: 1,
            physical_incarnation: format!("{:032x}", 1),
            sequence_space: "native-outer-u32".into(),
            public_sequence_floor: 1,
            cursor_ordinal: 1,
            submission_observed: false,
        };
        let none = BTreeSet::new();
        let eye_only = BTreeSet::from(["eye"]);
        let target = &EndpointTransport::Webrtc;
        assert!(
            matches!(audience(target,&rtc,&none,&UnsupportedAdapter,vec![]),Ok(NativeActivationAudience::Unsupported{reason}) if reason=="non-native-adapter")
        );
        assert!(audience(target, &rtc, &none, &PublicNative, vec![cursor.clone()]).is_err());
        assert!(audience(
            target,
            &rtc,
            &none,
            &UnsupportedAdapter,
            vec![cursor.clone()]
        )
        .is_err());
        for (transport, substrate) in [
            (EndpointTransport::Quic, "quic"),
            (EndpointTransport::Webtransport, "webtransport"),
        ] {
            let offer = json!({"substrate":substrate,"streams_offered":[{"id":"ear","kind":"audio","direction":"sendrecv"}]});
            assert!(audience(
                &transport,
                &offer,
                &none,
                &PublicNative,
                vec![cursor.clone()]
            )
            .is_ok());
            assert!(audience(&transport, &offer, &none, &PublicNative, vec![]).is_err());
            assert!(audience(&transport, &offer, &none, &UnsupportedAdapter, vec![]).is_err());
            assert!(audience(&transport, &rtc, &none, &UnsupportedAdapter, vec![]).is_err());
            assert!(audience(target, &offer, &none, &UnsupportedAdapter, vec![]).is_err());
            let av = json!({"substrate":substrate,"streams_offered":[
                {"id":"ear","kind":"audio","direction":"sendrecv"},
                {"id":"eye","kind":"video","direction":"recvonly"},
                {"id":"camera","kind":"video","direction":"sendonly"}
            ]});
            assert!(audience(
                &transport,
                &av,
                &eye_only,
                &PublicNative,
                vec![cursor.clone()]
            )
            .is_err());
            assert!(audience(&transport, &av, &none, &PublicNative, vec![cursor.clone()]).is_ok());
            let mut eye = cursor.clone();
            eye.stream_id = "eye".into();
            eye.stream_local_id = 2;
            assert!(audience(
                &transport,
                &av,
                &eye_only,
                &PublicNative,
                vec![cursor.clone(), eye.clone()]
            )
            .is_ok());
            assert!(audience(
                &transport,
                &av,
                &eye_only,
                &PublicNative,
                vec![cursor.clone(), eye.clone(), eye]
            )
            .is_err());
        }
    }
}

#[test]
fn private_activation_requires_the_original_closed_cut_and_never_a_public_cursor() {
    use ReplacementActivationScope::{PrivateConsultation, PublicNative, UnsupportedAdapter};
    let scope = PrivateConsultation {
        original_operation: "consult".into(),
    };
    let native = json!({"substrate":"quic"});
    let classify =
        |parent, scope| private_audience(&EndpointTransport::Quic, &native, parent, scope, &[]);
    assert!(
        matches!(classify("consult",&scope),Ok(NativeActivationAudience::PrivateConsultation { original_operation }) if original_operation == "consult")
    );
    assert!(classify("another", &scope).is_err());
    assert!(classify("consult", &PublicNative).is_err());
    assert!(classify("consult", &UnsupportedAdapter).is_err());
    assert!(audience(
        &EndpointTransport::Quic,
        &native,
        &BTreeSet::new(),
        &scope,
        vec![]
    )
    .is_err());
    assert!(private_audience(&EndpointTransport::Webrtc, &native, "consult", &scope, &[]).is_err());
    let cut = NativeSequenceCut {
        stream_id: "audio".into(),
        stream_local_id: 1,
        stream_generation: 1,
        physical_incarnation: format!("{:032x}", 1),
        sequence_space: "native-outer-u32".into(),
        public_sequence_floor: 1,
        cursor_ordinal: 1,
        submission_observed: false,
    };
    assert!(
        private_audience(&EndpointTransport::Quic, &native, "consult", &scope, &[cut]).is_err()
    );
}
