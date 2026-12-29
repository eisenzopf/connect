//! The Session's transport region controls dispatch and confirmation of
//! ordinary native offers. The signed admission and terminal observation
//! belong to the same worker as the transport.
use super::*;
use crate::canonical_media::Connection;
use connect_session_runtime::{
    connection as model, ConnectionId as PublicId, Negotiation, ParticipantId as Member, SlotRef,
    TrackId,
};
use rvoip_core::stream_lifecycle::{NegotiatedStream, ReadyMediaBinding, StreamDirection};

/// Anchor the monotonic limit before sampling the wall clock. Rounding
/// the current second down gives a lease up to one extra second of authority.
pub(crate) fn deadline(
    until: i64,
    started: Instant,
    now: chrono::DateTime<chrono::Utc>,
) -> Result<Instant> {
    let expires = chrono::DateTime::from_timestamp(until, 0).ok_or_else(Error::forbidden)?;
    let remaining = (expires - now).to_std().map_err(denied)?;
    if remaining.is_zero() {
        return Err(Error::forbidden());
    }
    started.checked_add(remaining).ok_or_else(Error::forbidden)
}

pub(crate) struct Transport {
    slot: SlotRef,
    negotiation: Negotiation,
}

fn medium(medium: Medium) -> model::Medium {
    match medium {
        Medium::Audio => model::Medium::Audio,
        Medium::Video => model::Medium::Video,
        Medium::Screen => model::Medium::Screen,
        Medium::Data => model::Medium::Data,
    }
}

fn direction(direction: StreamDirection) -> model::StreamDirection {
    match direction {
        StreamDirection::Both => model::StreamDirection::SendRecv,
        StreamDirection::Send => model::StreamDirection::SendOnly,
        StreamDirection::Receive => model::StreamDirection::RecvOnly,
    }
}

fn codec(stream: &NegotiatedStream) -> Result<Box<str>> {
    // Keep the entire negotiated tuple including rate and parameters.
    let wire = crate::peer_authority::native_stream_codec(&stream.format).map_err(denied)?;
    Ok(serde_json::to_string(&wire)
        .map_err(denied)?
        .into_boxed_str())
}

fn negotiated(binding: &ReadyMediaBinding) -> Result<model::NegotiatedStream> {
    let stream = &binding.negotiated;
    Ok(model::NegotiatedStream {
        id: TrackId::new(stream.requested.logical_id.as_str()).map_err(denied)?,
        medium: medium(stream.requested.medium),
        direction: direction(stream.requested.direction),
        codec: codec(stream)?,
        local_id: binding.stream_local_id,
        stream_generation: binding.generation,
        connection_generation: binding.connection_generation,
    })
}

impl Transport {
    pub(crate) fn start(
        runtime: &Runtime,
        entry: &Arc<Connection>,
        lease: &Attempt,
        prepared: &connect_store::PreparedOffer,
        physical: &Physical,
        deadline: Instant,
    ) -> Result<Option<Self>> {
        let view = &entry.original_view;
        if matches!(lease, Attempt::Private(_)) {
            // Only an unmounted preparation has no Session transport owner.
            // A mounted isolated slot still needs its own activation fence.
            return Ok(None);
        }
        let (slot, generation) = entry.session_attachment().ok_or_else(Error::forbidden)?;
        let sessions = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        let Attempt::Session(running) = lease else {
            return Err(Error::forbidden());
        };
        let credentials = running.lease.credentials();
        let admission = &running.admission;
        if !Arc::ptr_eq(running.lease.origin(), &entry.origin)
            || !running.lease.current()
            || !credentials.current_in(&runtime.media.store)
            || running.lease.operation_id() != prepared.intent().operation_id
            || view.runtime_connection_id != prepared.view().runtime_connection_id
        {
            return Err(Error::forbidden());
        }
        let connection = PublicId::new(entry.origin.connection_id()).map_err(denied)?;
        // The record is scoped to the authenticated principal and operation.
        // Two participants may use the same wire operation ID.
        let original = admission.original()?;
        let streams = entry
            .plan
            .selected()
            .iter()
            .map(|stream| {
                Ok(model::OfferedStream {
                    id: TrackId::new(stream.requested.logical_id.as_str()).map_err(denied)?,
                    medium: medium(stream.requested.medium),
                    direction: direction(stream.requested.direction),
                    codecs: vec![codec(stream)?],
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let spec = model::PrepareSpec {
            connection: connection.clone(),
            participant: Member::new(entry.origin.participant_id()).map_err(denied)?,
            membership_epoch: entry.origin.membership_epoch(),
            endpoint: model::EndpointId::new(&view.connection.endpoint_id).map_err(denied)?,
            runtime_connection: model::RuntimeConnectionId::new(lease.runtime_id())
                .map_err(denied)?,
            generation: entry.origin.generation(),
            replaces: None,
            offer_original: original.clone(),
            offer: model::Offer { streams },
            // The current writer resolves its own immutable audience.
            recipients: Default::default(),
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        let request = model::OfferRequest {
            original,
            connection,
            digest: admission.scoped_digest().into(),
            deadline: sessions.now().saturating_add(remaining.as_millis() as u64),
        };
        let credentials = credentials.clone();
        let stop = physical.lifetime.clone();
        // The legacy declaration is revision zero. R1 counts its
        // preparing hint as the first revision on this physical binding.
        let expected = view
            .connection
            .revision
            .checked_add(1)
            .ok_or_else(Error::forbidden)?;
        let expires_at = lease.expires_at();
        let grant = Arc::new(move |revision: u64| model::OfferAuthority {
            current: Instant::now() < deadline
                && chrono::Utc::now().timestamp() < expires_at
                && credentials.current(),
            binding: !stop.is_cancelled(),
            // The accepting lease includes the terminal reservation.
            capacity: true,
            expected_revision: Some(if revision == 0 { 0 } else { expected }),
        });
        let negotiation = sessions
            .accept_transport(slot, running.stop.clone(), move |session| {
                session.accepted_offer(spec, request, generation, grant)
            })
            .map_err(denied)?
            .map_err(denied)?;
        Ok(Some(Self { slot, negotiation }))
    }

    pub(crate) fn answered(&self, runtime: &Runtime, bindings: &[ReadyMediaBinding]) -> Result<()> {
        let answer = model::Answer {
            streams: bindings.iter().map(negotiated).collect::<Result<_>>()?,
        };
        runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .turn(self.slot, |session| {
                (session.answer_offer(&self.negotiation, answer), Vec::new())
            })
            .map_err(denied)?
            .map_err(denied)
    }

    pub(crate) fn ready(
        &self,
        runtime: &Runtime,
        controller: &StreamController,
        expected: &NativeReadyObservation,
    ) -> Result<()> {
        // Sample the actual active controller separately from the answer.
        // The original activation proof and writer recheck the same revisions.
        let bindings = controller.active_bindings();
        let report = model::ReadyReport {
            streams: bindings.iter().map(negotiated).collect::<Result<_>>()?,
            stream_revision: controller.revision(),
            participant_revision: expected.participant_revision,
        };
        if expected.stream_revision != report.stream_revision {
            return Err(Error::forbidden());
        }
        let done = runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .turn(self.slot, |session| {
                (session.ready_offer(&self.negotiation, report), Vec::new())
            })
            .map_err(denied)?
            .map_err(denied)?;
        match done {
            model::Durable::Finished {
                readiness: Some(ready),
                fact,
                ..
            } if fact.generation == expected.generation
                && ready.stream_revision == expected.stream_revision
                && ready.participant_revision == expected.participant_revision =>
            {
                Ok(())
            }
            _ => Err(Error::forbidden()),
        }
    }

    pub(crate) fn remote_ended(&self, runtime: &Runtime) -> Result<()> {
        runtime
            .session_owner
            .get()
            .ok_or_else(Error::forbidden)?
            .turn(self.slot, |session| {
                match session.remote_offer_ended(&self.negotiation, true) {
                    Ok(effects) => (Ok(()), effects),
                    Err(error) => (Err(error), Vec::new()),
                }
            })
            .map_err(denied)?
            .map_err(denied)
    }

    pub(crate) fn released(
        self,
        runtime: &Runtime,
    ) -> Result<(
        Option<model::ConnectionFact>,
        Option<crate::session_runtime::OfferRetirement>,
    )> {
        let sessions = runtime.session_owner.get().ok_or_else(Error::forbidden)?;
        // The exact original ticket survives attachment removal. Never
        // synthesize a retirement from the current owner of its public ID.
        let (observed, settlement) = sessions
            .release_for_record(self.slot, &self.negotiation)
            .map_err(denied)?;
        match observed {
            model::Observed::Applied(effects) => {
                let mut release = None;
                for effect in effects {
                    if let model::ConnectionEffect::Durable(model::Durable::Retired {
                        fact, ..
                    }) = effect
                    {
                        if release.replace(fact).is_some() {
                            return Err(Error::forbidden());
                        }
                    }
                }
                Ok((release, settlement))
            }
            model::Observed::Stale | model::Observed::Duplicate => Ok((None, None)),
            model::Observed::Invalid => Err(Error::forbidden()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_last_millisecond_does_not_become_one_more_second_of_preparation() {
        let start = Instant::now();
        let expiry = chrono::DateTime::from_timestamp(1_900_000_000, 0).unwrap();
        let last = chrono::Duration::milliseconds(1);
        assert_eq!(
            deadline(expiry.timestamp(), start, expiry - last).unwrap() - start,
            Duration::from_millis(1)
        );
        assert!(deadline(expiry.timestamp(), start, expiry).is_err());
        assert!(deadline(expiry.timestamp(), start, expiry + last).is_err());
    }
}
