//! The offer and the physical attachment share the Session's linearization
//! point. A callback always names the original attachment incarnation as well
//! as the adapter attempt. No callback resolves an owner from a public ID.
use super::*;
use crate::connection::{
    Answer, AttemptId, ConnectionBook, ConnectionEffect, ConnectionError, Durable, Observed,
    OfferAdmit, OfferAuthority, OfferOutcome, OfferRequest, PrepareSpec, ReadyReport,
    RuntimeConnectionId,
};
use std::sync::Arc;

pub(crate) type Authority = Arc<dyn Fn(u64) -> OfferAuthority + Send + Sync>;

/// Opaque custody of the one negotiation issued for an accepted receipt.
/// The host also carries the SlotRef returned by the Session directory.
pub struct Negotiation {
    public: ConnectionId,
    attachment: ConnectionId,
    runtime: RuntimeConnectionId,
    generation: u64,
    participant: ParticipantId,
    epoch: u64,
    original: OriginalId,
    attempt: AttemptId,
    ticket: crate::connection::Reservation,
}

impl Negotiation {
    /// Exact physical attachment assigned when this offer was accepted.
    pub fn attachment_id(&self) -> &ConnectionId {
        &self.attachment
    }

    pub fn original(&self) -> &OriginalId {
        &self.original
    }
}

impl Session {
    fn permits_offer(
        &self,
        id: &ConnectionId,
        generation: u64,
        who: &ParticipantId,
        epoch: u64,
    ) -> bool {
        !self.ended
            && self.attachment(id).is_some_and(|a| {
                a.state == AttachmentState::Active
                    && a.generation == generation
                    && &a.participant == who
                    && a.membership_epoch == epoch
            })
            && self
                .permit_of(who)
                .is_some_and(|grant| grant.epoch == epoch)
    }

    /// Install the exact acceptance already committed by the host. The
    /// reservation effect must agree with the committed receipt before
    /// the chart can dispatch. The original host owns its deadline.
    pub fn accepted_offer(
        &mut self,
        spec: PrepareSpec,
        request: OfferRequest,
        generation: u64,
        authority: Arc<dyn Fn(u64) -> OfferAuthority + Send + Sync>,
    ) -> Result<Negotiation, ConnectionError> {
        let attachment = ConnectionId::new(spec.runtime_connection.as_str())
            .map_err(|_| ConnectionError::InvalidRequest)?;
        if request.original != spec.offer_original
            || request.connection != spec.connection
            || !self.permits_offer(
                &attachment,
                generation,
                &spec.participant,
                spec.membership_epoch,
            )
        {
            return Err(ConnectionError::WrongState);
        }
        let now = self.now;
        let book = self.offers.get_or_insert_with(|| {
            Box::new(ConnectionBook::with_model(
                self.model,
                1,
                |check: &Authority, _, revision| check(revision),
            ))
        });
        let public = spec.connection.clone();
        let original = spec.offer_original.clone();
        let participant = spec.participant.clone();
        let epoch = spec.membership_epoch;
        let runtime = spec.runtime_connection.clone();
        let deadline = request.deadline;
        book.prepare_bound(spec, authority)?;
        let issued = match book.offer(request, now) {
            Ok(OfferAdmit::Accepted(effects)) => effects,
            Ok(OfferAdmit::Replay(_)) => return Err(ConnectionError::Conflict),
            Err(error) => {
                book.retire(&public, crate::connection::RetireCause::Ended)?;
                return Err(error);
            }
        };
        let [ConnectionEffect::Durable(Durable::Accepted {
            original: key,
            connection,
            participant: member,
            membership_epoch,
            reservation,
            ..
        }), ConnectionEffect::Schedule { at, .. }] = issued.as_slice()
        else {
            return Err(ConnectionError::WrongState);
        };
        if key != &original
            || connection != &public
            || member != &participant
            || *membership_epoch != epoch
            || *at != deadline
        {
            return Err(ConnectionError::WrongState);
        }
        let effects = book.reserved(&original, reservation, now)?;
        let [ConnectionEffect::Negotiate { attempt, .. }] = effects.as_slice() else {
            return Err(ConnectionError::WrongState);
        };
        Ok(Negotiation {
            ticket: reservation.clone(),
            public,
            attachment,
            runtime,
            generation,
            participant,
            epoch,
            original,
            attempt: *attempt,
        })
    }

    fn live_offer(
        &mut self,
        n: &Negotiation,
    ) -> Result<&mut ConnectionBook<Authority>, ConnectionError> {
        if !self.permits_offer(&n.attachment, n.generation, &n.participant, n.epoch) {
            return Err(ConnectionError::WrongState);
        }
        self.offers
            .as_deref_mut()
            .filter(|book| book.owns(&n.public, &n.ticket))
            .ok_or(ConnectionError::UnknownConnection)
    }

    pub fn answer_offer(&mut self, n: &Negotiation, answer: Answer) -> Result<(), ConnectionError> {
        match self.live_offer(n)?.answered(&n.runtime, n.attempt, answer) {
            Observed::Applied(_) | Observed::Duplicate => Ok(()),
            _ => Err(ConnectionError::WrongState),
        }
    }

    /// The host publishes the terminal result only after checking the
    /// activated media and the exact matching Finished effect.
    pub fn ready_offer(
        &mut self,
        n: &Negotiation,
        report: ReadyReport,
    ) -> Result<Durable, ConnectionError> {
        let now = self.now;
        let Observed::Applied(mut effects) = self
            .live_offer(n)?
            .ready(&n.runtime, n.attempt, report, now)
        else {
            return Err(ConnectionError::WrongState);
        };
        match effects.pop() {
            Some(ConnectionEffect::Durable(
                done @ Durable::Finished {
                    outcome: OfferOutcome::Completed,
                    ..
                },
            )) if effects.is_empty()
                && matches!(&done,Durable::Finished{original,fact,..} if original==&n.original && fact.connection==n.public) =>
            {
                Ok(done)
            }
            _ => Err(ConnectionError::WrongState),
        }
    }

    /// Fences a spontaneous transport loss. A later release of this exact
    /// negotiation is still required. The Session and other members stay live.
    pub fn remote_offer_ended(
        &mut self,
        n: &Negotiation,
        confirmed: bool,
    ) -> Result<Vec<Effect>, ConnectionError> {
        self.live_offer(n)?
            .remote_end(&n.runtime, n.attempt, &n.original, confirmed)?;
        Ok(self.fence_connection(&n.attachment))
    }

    /// Only after confirmed absence. Disconnect may already have advanced
    /// the attachment generation, so use the original attempt for release.
    pub fn release_offer(&mut self, n: &Negotiation) -> Observed {
        self.offers
            .as_deref_mut()
            .filter(|book| book.owns(&n.public, &n.ticket))
            .map_or(Observed::Stale, |book| book.released(&n.runtime, n.attempt))
    }
}

impl Session {
    /// Until when an offer made in time still holds a Session whose reconnect
    /// time ran out. Completing the offer does not end this: the first audio
    /// follows it.
    pub fn pending_offer_deadline(&self) -> Option<u64> {
        self.offers.as_ref()?.pending_until(self.now)
    }

    pub(crate) fn device_offer_deadline(&self, connection: &ConnectionId) -> Option<u64> {
        let runtime = RuntimeConnectionId::new(connection.as_str()).ok()?;
        self.offers
            .as_ref()?
            .device_pending_until(&runtime, self.now)
    }
}
