//! Session controls share the operation namespace and durable writer.
//! Only an actual offer can publish a new public Connection.
use super::{durable, finish::Answer, Admission, Arc, JournalWriter, Open, Pending};
use connect_protocol::{
    native_streams::{Command as Wire, SelectionObservation},
    Error, Result,
};
use connect_session_runtime::connection::{ConnectionFact, ConnectionState};
use connect_store::{PreparedControl, RuntimeConnectionCommand as Kind};
use durable::{Command, OperationAuthority as Authority};
use serde_json::Value;
mod catalog;
mod codecs;
pub(super) use codecs::CodecRefusal;
pub(crate) use codecs::CodecSelection;
mod witness;
pub(super) use witness::{Applied, Witness};
mod update;
pub(super) use update::GateRefusal;

pub(super) fn issuer(
    source: &durable::OperationSource,
    command: Command,
) -> Option<&durable::OfferAuthority> {
    if command == Command::ConnectionOffer {
        source.offer()
    } else {
        source.control(command)
    }
}

pub(super) fn kind(command: Command, digest: [u8; 32]) -> durable::Result<Kind> {
    Ok(match command {
        Command::ConnectionOffer => Kind::Offer,
        Command::ConnectionEnd => Kind::End(digest),
        Command::ConnectionUpdate => Kind::Update(digest),
        Command::CapabilityAdvertise => Kind::Advertise(digest),
        Command::StreamSubscribe => Kind::Subscribe(digest),
        Command::StreamUnsubscribe => Kind::Unsubscribe(digest),
        Command::StreamReconcile => Kind::Reconcile(digest),
        _ => return Err(durable::Error::Invalid("unsupported Session operation")),
    })
}

impl Admission {
    pub(crate) fn control(plan: &PreparedControl) -> Result<Self> {
        let wire = plan.intent();
        let origin = plan.origin();
        let (tenant, principal) = plan.keys();
        if tenant <= 0 || principal <= 0 || plan.conversation_key() <= 0 {
            return Err(Error::forbidden());
        }
        let actor = durable::OfferAuthority {
            actor_participant_id: origin.participant_id().into(),
            actor_epoch: origin.membership_epoch(),
            initiator_identity: plan.owner().into(),
        };
        let authority = match wire.command {
            Wire::End => Authority::End(actor),
            Wire::Update if wire.local_update() || wire.codec_update() => Authority::Update(actor),
            Wire::Advertise => Authority::Advertise(actor),
            Wire::Subscribe => Authority::Subscribe(actor),
            Wire::Unsubscribe => Authority::Unsubscribe(actor),
            Wire::Reconcile => Authority::Reconcile {
                actor,
                subscription: plan.subscription_key()?.ok_or_else(Error::forbidden)?,
            },
            _ => return Err(Error::forbidden()),
        };
        let audience = plan.audience();
        Ok(Self {
            owner: durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal),
            identity: plan.owner().into(),
            operation: wire.operation_id.clone(),
            digest: audience.request_digest(),
            ready: None,
            parent: Some(Arc::new(plan.binding()?)),
            current_end: wire.command == Wire::End && plan.revision_matches(),
            source: durable::OperationSource {
                conversation_id: wire.conversation_id.clone(),
                session_id: wire.session_id.clone(),
                connection_id: Some(wire.connection_id.clone()),
                expected_revision: wire.expected_revision,
                authority: Some(authority),
            },
            subjects: audience.recipients().to_owned(),
            audience: Some(audience.clone()),
            conversation: plan.conversation_key(),
            until: plan
                .expires_at()
                .checked_mul(1000)
                .ok_or_else(Error::forbidden)?,
        })
    }

    pub(super) fn command(&self) -> durable::Result<Command> {
        let invalid = durable::Error::Invalid("invalid connection scope");
        match (&self.source.authority, self.ready.is_some()) {
            (Some(Authority::Offer(_)), true) => Ok(Command::ConnectionOffer),
            (Some(Authority::End(_)), false) => Ok(Command::ConnectionEnd),
            (Some(Authority::Update(_)), false) if self.source.expected_revision.is_some() => {
                Ok(Command::ConnectionUpdate)
            }
            (
                Some(
                    a @ (Authority::Advertise(_)
                    | Authority::Subscribe(_)
                    | Authority::Unsubscribe(_)
                    | Authority::Reconcile { .. }),
                ),
                false,
            ) => {
                if self.source.expected_revision.is_none()
                    || self
                        .audience
                        .as_deref()
                        .and_then(connect_store::OfferAudience::control_memberships)
                        .is_none_or(|epochs| epochs.len() != self.subjects.len())
                {
                    return Err(invalid);
                }
                match a {
                    Authority::Subscribe(_) => Ok(Command::StreamSubscribe),
                    Authority::Unsubscribe(_) => Ok(Command::StreamUnsubscribe),
                    Authority::Reconcile { .. } => Ok(Command::StreamReconcile),
                    Authority::Advertise(_) => Ok(Command::CapabilityAdvertise),
                    _ => Err(invalid),
                }
            }
            _ => Err(invalid),
        }
    }

    pub(super) fn record_digest(&self) -> durable::Result<[u8; 32]> {
        if self.ready.is_some() {
            if self.parent.is_some() {
                return Err(durable::Error::Invalid("unexpected control origin"));
            }
            return Ok(super::audience_digest(&self.digest, &self.subjects));
        }
        let parent = self
            .parent
            .as_ref()
            .ok_or(durable::Error::Invalid("missing control parent"))?;
        let command = self.command()?;
        let actor = issuer(&self.source, command)
            .ok_or(durable::Error::Invalid("missing control issuer"))?;
        if parent.origin.participant_id != actor.actor_participant_id
            || parent.origin.membership_epoch != actor.actor_epoch
            || Some(parent.origin.connection_id.as_str()) != self.source.connection_id.as_deref()
            || !parent.matches_request(&self.digest)
        {
            return Err(durable::Error::Conflict(
                "control parent differs from the original",
            ));
        }
        let memberships = self.audience.as_ref().and_then(|a| a.control_memberships());
        parent
            .seal(
                kind(command, self.digest)?.name(),
                &self.operation,
                &self.subjects,
                memberships,
            )
            .map_err(|_| durable::Error::Invalid("invalid control binding"))
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Ended {
    connection_id: String,
    ended: bool,
}

pub(super) fn details(
    record: &durable::OperationRecord,
    source: &durable::OperationSource,
    generation: Option<u64>,
) -> Result<Value> {
    let bytes = record.outcome.as_deref().ok_or_else(Error::storage)?;
    let id = source.connection_id.as_deref().ok_or_else(Error::storage)?;
    let command = match record.command {
        Command::ConnectionOffer => return super::ready::details(Some(bytes)),
        Command::ConnectionEnd => {
            let outcome: Ended = serde_json::from_slice(bytes).map_err(|_| Error::storage())?;
            if !outcome.ended || outcome.connection_id != id {
                return Err(Error::storage());
            }
            return serde_json::to_value(outcome).map_err(|_| Error::storage());
        }
        Command::ConnectionUpdate => {
            return update::details(bytes, id, generation, source.expected_revision)
        }
        Command::CapabilityAdvertise => return catalog::details(bytes, source, generation),
        Command::StreamSubscribe => Wire::Subscribe,
        Command::StreamUnsubscribe => Wire::Unsubscribe,
        Command::StreamReconcile => Wire::Reconcile,
        _ => return Err(Error::storage()),
    };
    let observed: SelectionObservation =
        serde_json::from_slice(bytes).map_err(|_| Error::storage())?;
    observed.validate().map_err(|_| Error::storage())?;
    // On cold reads the Store checks the observed generation against the
    // signed parent from the same acceptance read used for authorization.
    if observed.command_type != command
        || observed.connection_id != id
        || generation.is_some_and(|issued| observed.connection_generation != issued)
        || Some(observed.expected_revision) != source.expected_revision
    {
        return Err(Error::storage());
    }
    serde_json::to_value(observed).map_err(|_| Error::storage())
}

impl Open {
    fn control_result(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        outcome: Applied<'_>,
    ) -> Result<Pending<durable::OperationRecord>> {
        if self
            .request
            .audience
            .as_ref()
            .is_none_or(|a| !Arc::ptr_eq(a, plan.audience()))
        {
            return Err(Error::forbidden());
        }
        let wire = plan.intent();
        let witness = self.control_witness(
            &plan.reference()?,
            &wire.operation_id,
            wire.expected_revision,
            outcome,
        )?;
        Ok(self.completion(journal, Answer::Control(witness)))
    }

    pub(crate) fn selection(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        observed: &SelectionObservation,
    ) -> Result<Pending<durable::OperationRecord>> {
        plan.require_selection(observed)?;
        self.control_result(journal, plan, Applied::Selection(observed))
    }

    pub(crate) fn ended(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        fact: &ConnectionFact,
    ) -> Result<Pending<durable::OperationRecord>> {
        self.verify_end(plan, fact)?;
        self.control_result(
            journal,
            plan,
            Applied::End {
                connection_id: fact.connection.as_str(),
                ended: true,
            },
        )
    }

    pub(crate) fn verify_end(&self, plan: &PreparedControl, fact: &ConnectionFact) -> Result<()> {
        let parent = plan.reference()?;
        if plan.intent().command != Wire::End
            || self
                .request
                .parent
                .as_ref()
                .is_none_or(|p| p.origin != parent)
            || fact.state != ConnectionState::Retired
            || fact.connection.as_str() != parent.connection_id
            || fact.endpoint.as_str() != parent.endpoint_id
            || fact.participant.as_str() != parent.participant_id
            || fact.membership_epoch != parent.membership_epoch
            || fact.generation != parent.generation + 1
            || fact.revision != 3
            || fact.replaces.as_ref().map(|id| id.as_str()) != parent.predecessor.as_deref()
            || fact.stream_revision.is_some()
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }

    pub(crate) fn selection_refused(
        &self,
        journal: Arc<dyn JournalWriter>,
        plan: &PreparedControl,
        code: &str,
    ) -> Result<Pending<durable::OperationRecord>> {
        if !matches!(plan.intent().command, Wire::Subscribe | Wire::Unsubscribe)
            || self.request.ready.is_some()
            || self
                .request
                .audience
                .as_ref()
                .is_none_or(|a| !Arc::ptr_eq(a, plan.audience()))
            || self.attempt.activating()
        {
            return Err(Error::forbidden());
        }
        Ok(self.completion(journal, Answer::Failed(selection_failure(code))))
    }

    pub(crate) fn stale_revision(
        &self,
        journal: Arc<dyn JournalWriter>,
    ) -> Result<Pending<durable::OperationRecord>> {
        if self.request.ready.is_some() || self.attempt.acknowledged() {
            return Err(Error::forbidden());
        }
        Ok(self.completion(journal, Answer::Failed(durable::FailureCode::Conflict)))
    }
}

/// The recorded failure of a subscription that changed nothing. Contention is
/// not a refusal: a caller may try again with a new operation ID.
pub(super) fn selection_failure(code: &str) -> durable::FailureCode {
    match code {
        "not-found" => durable::FailureCode::SelectionNotFound,
        "incompatible-capabilities" => durable::FailureCode::SelectionIncompatible,
        "conflict" => durable::FailureCode::Conflict,
        "forbidden" => durable::FailureCode::Forbidden,
        "busy" => durable::FailureCode::Unavailable,
        "authority-busy" | "storage-unavailable" => durable::FailureCode::Unavailable,
        _ => durable::FailureCode::Refused,
    }
}

#[cfg(test)]
mod selection_failures {
    use super::{durable::FailureCode as C, selection_failure};

    #[test]
    fn contention_is_recorded_as_unavailable_one_code_at_a_time() {
        assert_eq!(selection_failure("busy"), C::Unavailable);
        assert_eq!(selection_failure("authority-busy"), C::Unavailable);
        assert_eq!(selection_failure("storage-unavailable"), C::Unavailable);
        assert_eq!(selection_failure("not-found"), C::SelectionNotFound);
        assert_eq!(selection_failure("forbidden"), C::Forbidden);
        assert_eq!(selection_failure("provider-said-no"), C::Refused);
    }
}
