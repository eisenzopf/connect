//! Assemble the SDK receipt only from a confirmed participant movement,
//! activated transport and Core's exact sequence boundaries.
use super::{owner_move::NativeMove, owner_turn::Publication, *};
use connect_protocol::{
    replacement_activation::{
        NativeActivationAudience, NativeActivationBoundary, NativeSequenceCut, PROFILE,
    },
    Error, Result,
};
use rvoip_core::staged_streams::ReplacementActivationScope;
use serde_json::json;

impl NativeMove {
    pub(super) fn observation(&self, publication: &Publication) -> Result<String> {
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
            || !matches!(boundary.scope(), ReplacementActivationScope::PublicNative)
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
        let offered = start.target.offer["streams_offered"]
            .as_array()
            .ok_or_else(Error::forbidden)?;
        let expected_audio: BTreeSet<_> = offered
            .iter()
            .filter(|s| s["kind"] == "audio" && s["direction"] != "sendonly")
            .map(|s| s["id"].as_str().ok_or_else(Error::forbidden))
            .collect::<Result<_>>()?;
        if expected_audio != streams.iter().map(|cut| cut.stream_id.as_str()).collect() {
            return Err(Error::forbidden());
        }
        let proof = NativeActivationBoundary {
            profile: PROFILE.into(),
            operation_record_id: start.record.clone(),
            operation_id: self.operation.clone(),
            source_connection_id: self.source.origin.connection_id().into(),
            target_connection_id: connection.connection_id.clone(),
            target_generation: actual.generation,
            stream_revision: revision,
            audience: NativeActivationAudience::Public { streams },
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
        Ok(json!({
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
        })
        .to_string())
    }
}
