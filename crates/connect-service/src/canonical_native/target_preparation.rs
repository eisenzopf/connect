//! The target's isolated handoff port has its own preparation. It never
//! consumes the caller's handoff or proves decoded audio or a usable route.
//! A mounted Session also reserves its ordinary offer. Both permissions
//! precede the same single adapter dispatch and muted activation.
use super::{Attempt, Error, Medium, Physical, Result, Runtime, StreamController};
use crate::canonical_media::Connection;
use connect_orchestration::{
    typed::connection_selection::{step, ConnectionTransport, Event, GuardValues, State},
    Effect,
};
use connect_store::{NativeMediaRead, PreparedOffer};
use rvoip_core::{
    ids::ConnectionId,
    stream_lifecycle::{NegotiatedStream, ReadyMediaBinding, StreamDirection},
};
use rvoip_uctp::v2::native::NativePhysicalBinding;
use std::sync::Arc;

/// Owned only by the original worker. Keep identity across negotiation,
/// never the admission read or a transferable authorization.
pub(crate) struct TargetPreparation {
    state: State,
    attempt: Attempt,
    entry: Arc<Connection>,
    physical: Arc<NativePhysicalBinding>,
}

fn registered(runtime: &Runtime, entry: &Arc<Connection>) -> bool {
    let id = ConnectionId::from_string(entry.origin.runtime_connection_id());
    runtime
        .media
        .entry(&id)
        .is_ok_and(|live| Arc::ptr_eq(&live, entry))
}

fn compatible(selected: &[NegotiatedStream]) -> bool {
    matches!(selected, [stream] if stream.requested.medium == Medium::Audio
        && stream.requested.direction == StreamDirection::Both)
}

fn dispatch(facts: GuardValues) -> Result<State> {
    let (next, row) = step(State::default(), Event::TargetOwnedPreparation, &facts)
        .map_err(|_| Error::forbidden())?;
    if row.id != "ORCH-CONNECTION-PREPARE/target-owned-preparation"
        || next.connection_transport != ConnectionTransport::Preparing
        || row.effects != [Effect::AdapterPrepareTransportAndCodecs]
    {
        return Err(Error::forbidden());
    }
    Ok(next)
}

fn confirm(state: State, facts: GuardValues) -> Result<()> {
    let (next, row) =
        step(state, Event::PreparedResources, &facts).map_err(|_| Error::forbidden())?;
    if row.id != "ORCH-CONNECTION-CONFIRM/prepared-resources"
        || next.connection_transport != ConnectionTransport::Negotiated
        || !row.effects.is_empty()
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

fn exact_audio(
    generation: u64,
    selected: &[NegotiatedStream],
    observed: &[ReadyMediaBinding],
    active: &[ReadyMediaBinding],
) -> bool {
    let ([stream], [actual], [live]) = (selected, observed, active) else {
        return false;
    };
    actual.connection_generation == generation
        && actual.connection_generation == live.connection_generation
        && actual.generation != 0
        && actual.generation == live.generation
        && actual.stream_local_id != 0
        && actual.stream_local_id == live.stream_local_id
        && actual.transport_id == live.transport_id
        && actual.negotiated == *stream
        && live.negotiated == *stream
        && actual.source_ready
        && actual.sink_ready
        && live.source_ready
        && live.sink_ready
}

impl TargetPreparation {
    pub(crate) fn start(
        runtime: &Runtime,
        entry: &Arc<Connection>,
        lease: &Attempt,
        offer: &PreparedOffer,
        read: &NativeMediaRead,
        physical: &Physical,
    ) -> Result<Option<Self>> {
        let expected = offer.view();
        let live = read.target();
        if !expected.handoff_preparation && !live.handoff_preparation {
            return Ok(None);
        }
        let state = dispatch(GuardValues {
            fact_current_authority: expected.handoff_preparation
                && live.handoff_preparation
                && live.private_consultation.is_none()
                && read.current()
                && !runtime.stop.is_cancelled()
                && !physical.lifetime.is_cancelled()
                && expected.runtime_connection_id == live.runtime_connection_id
                && expected.connection.conversation_id == live.connection.conversation_id
                && expected.connection.session_id == live.connection.session_id
                && expected.connection.endpoint_id == live.connection.endpoint_id
                && expected.device_id == live.device_id
                && expected.connection.connection_id == live.connection.connection_id
                && expected.connection.generation == live.connection.generation
                && expected.connection.participant_id == live.connection.participant_id
                && expected.connection.membership_epoch == live.connection.membership_epoch
                && offer.intent().operation_id == lease.operation_id(),
            event_revision: Some(expected.connection.revision),
            fact_revision: Some(live.connection.revision),
            // The issued offer holds completion capacity. Registration
            // also had to claim this connection's bounded media slot.
            fact_reserved_capacity: lease.matches_origin(&entry.origin)
                && registered(runtime, entry),
            fact_compatible: compatible(entry.plan.selected()),
            ..Default::default()
        })?;
        Ok(Some(Self {
            state,
            attempt: lease.clone(),
            entry: entry.clone(),
            physical: physical.binding.clone(),
        }))
    }

    pub(crate) fn finish(
        self,
        runtime: &Runtime,
        lease: &Attempt,
        read: &NativeMediaRead,
        physical: &Physical,
        observed: &[ReadyMediaBinding],
        controller: &Arc<StreamController>,
    ) -> Result<()> {
        let same_attempt = match (&self.attempt, lease) {
            (Attempt::Session(a), Attempt::Session(b)) => Arc::ptr_eq(a, b),
            (Attempt::Private(a), Attempt::Private(b)) => Arc::ptr_eq(a, b),
            _ => false,
        };
        let live = read.target();
        let entry = &self.entry;
        let origin = &entry.origin;
        // WebRTC activation seals the actual port and worker set. Native
        // activation seals the controller, so compare the signed outcome
        // against that controller's live ports as well.
        let activation = entry
            .activation()
            .map_err(|_| Error::forbidden())?
            .ok_or_else(Error::forbidden)?;
        let resources = activation
            .try_final_resources_for(observed)
            .map_err(|_| Error::forbidden())?;
        let native;
        let active = match activation.as_ref() {
            crate::canonical_replacement::Activation::Native(_) => {
                native = controller.active_bindings();
                native.as_slice()
            }
            crate::canonical_replacement::Activation::WebRtc(_) => resources.bindings(),
        };
        confirm(
            self.state,
            GuardValues {
                event_custody_matches_fact_custody: same_attempt && lease.matches_origin(origin),
                event_binding_matches_fact_binding: Arc::ptr_eq(&self.physical, &physical.binding)
                    && !physical.lifetime.is_cancelled()
                    && !runtime.stop.is_cancelled()
                    && registered(runtime, entry)
                    && live.runtime_connection_id == origin.runtime_connection_id()
                    && live.connection.conversation_id == origin.conversation_id()
                    && live.connection.session_id == origin.session_id()
                    && live.connection.endpoint_id == entry.original_view.connection.endpoint_id
                    && live.device_id == entry.original_view.device_id
                    && live.connection.connection_id == origin.connection_id()
                    && live.connection.generation == origin.generation()
                    && live.connection.membership_epoch == origin.membership_epoch()
                    && live.connection.participant_id == origin.participant_id()
                    && resources.belongs_to(controller)
                    && exact_audio(origin.generation(), entry.plan.selected(), observed, active)
                    && resources.is_current()
                    && read.current(),
                fact_compatible: live.handoff_preparation
                    && live.private_consultation.is_none()
                    && compatible(entry.plan.selected()),
                ..Default::default()
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rvoip_core::{
        ids::StreamId,
        stream_lifecycle::{DesiredStream, MediaFormat},
    };

    fn admission() -> GuardValues {
        GuardValues {
            event_revision: Some(3),
            fact_revision: Some(3),
            fact_current_authority: true,
            fact_reserved_capacity: true,
            fact_compatible: true,
            ..Default::default()
        }
    }

    fn prepared() -> GuardValues {
        GuardValues {
            event_custody_matches_fact_custody: true,
            event_binding_matches_fact_binding: true,
            fact_compatible: true,
            ..Default::default()
        }
    }

    #[test]
    fn only_current_reserved_targets_can_prepare_and_only_their_resources_can_confirm() {
        for denied in [
            GuardValues {
                event_revision: Some(2),
                ..admission()
            },
            GuardValues {
                fact_current_authority: false,
                ..admission()
            },
            GuardValues {
                fact_reserved_capacity: false,
                ..admission()
            },
            GuardValues {
                fact_compatible: false,
                ..admission()
            },
        ] {
            assert!(dispatch(denied).is_err());
        }
        let pending = dispatch(admission()).unwrap();
        assert!(confirm(State::default(), prepared()).is_err());
        assert!(confirm(
            pending,
            GuardValues {
                event_binding_matches_fact_binding: false,
                ..prepared()
            }
        )
        .is_err());
        assert!(confirm(
            pending,
            GuardValues {
                event_custody_matches_fact_custody: false,
                ..prepared()
            }
        )
        .is_err());
        assert!(confirm(
            pending,
            GuardValues {
                fact_compatible: false,
                ..prepared()
            }
        )
        .is_err());
        confirm(pending, prepared()).unwrap();
    }

    #[test]
    fn replaced_audio_ports_or_foreign_generations_cannot_confirm_a_signed_selection() {
        let selected = [NegotiatedStream {
            requested: DesiredStream {
                logical_id: StreamId::from_string("target-audio"),
                medium: Medium::Audio,
                direction: StreamDirection::Both,
            },
            format: MediaFormat::Encoded {
                name: "opus".into(),
                clock_rate_hz: 48_000,
                channels: 1,
                fmtp: None,
            },
        }];
        let observed = [ReadyMediaBinding {
            negotiated: selected[0].clone(),
            transport_id: StreamId::from_string("port"),
            stream_local_id: 7,
            generation: 2,
            connection_generation: 5,
            source_ready: true,
            sink_ready: true,
        }];
        assert!(compatible(&selected));
        assert!(exact_audio(5, &selected, &observed, &observed));
        assert!(!exact_audio(6, &selected, &observed, &observed));
        assert!(!exact_audio(5, &selected, &observed, &[]));
        let mut one_way = selected.clone();
        one_way[0].requested.direction = StreamDirection::Send;
        assert!(!compatible(&one_way));
        let mut other_codec = selected.clone();
        if let MediaFormat::Encoded { channels, .. } = &mut other_codec[0].format {
            *channels = 2;
        }
        assert!(!exact_audio(5, &other_codec, &observed, &observed));
        let edits: [fn(&mut ReadyMediaBinding); 6] = [
            |b| b.transport_id = StreamId::from_string("reused"),
            |b| b.generation += 1,
            |b| b.connection_generation += 1,
            |b| b.stream_local_id += 1,
            |b| b.source_ready = false,
            |b| b.sink_ready = false,
        ];
        for edit in edits {
            let mut changed = observed.clone();
            edit(&mut changed[0]);
            assert!(!exact_audio(5, &selected, &observed, &changed));
        }
    }
}
