//! Native effect result bindings at the normalized entry. Other public ingress
//! and SDK observations arrive through their own authentication boundaries.
use super::{effects::EffectCompletion, OwnerError};
use connect_orchestration::{production_model, Effect, EffectOutcomeKind, EventId};

pub(super) fn restrictive(event: EventId) -> bool {
    matches!(
        event.id(),
        "conversation.close"
            | "idle-expiry"
            | "session.end"
            | "connection.end"
            | "move.target-withdrawn"
            | "move.old-revoked"
            | "artifact_delete"
            | "artifact-expiry"
            | "shutdown"
            | "remote-end"
            | "grace-expiry"
            | "move.prepare-deadline"
            | "session-leave"
            | "session.update:leave"
            | "move.drain-expiry"
            | "move.presented"
    )
}

pub(super) fn recovery_effect(effect: Effect) -> bool {
    matches!(
        effect.id(),
        "executor.reconcileOriginalCut"
            | "executor.inspectOriginalReservation"
            | "executor.releaseOriginalReservation"
            | "journal.settleOriginalCut"
    )
}

pub(super) fn drives_handoff(effect: Effect) -> bool {
    matches!(
        effect.id(),
        "core.compareAndPublishOriginal"
            | "executor.reconcileOriginalCut"
            | "journal.reserveMoveAndOutbox"
    )
}

pub(super) fn verify(
    event: EventId,
    completion: Option<&EffectCompletion>,
) -> Result<(), OwnerError> {
    use EffectOutcomeKind::{Applied, NotApplied, Unknown};
    // These installed handoff bindings identify the only owner that can
    // attest an actual cut, reservation, definite refusal or unknown result.
    let binding: Option<(&[&str], EffectOutcomeKind)> = match event.id() {
        "physical-publication" => Some((
            &[
                "core.compareAndPublishOriginal",
                "executor.reconcileOriginalCut",
            ],
            Applied,
        )),
        "move.publish-unknown" => Some((&["core.compareAndPublishOriginal"], Unknown)),
        "move.not-applied" => Some((
            &[
                "core.compareAndPublishOriginal",
                "executor.reconcileOriginalCut",
            ],
            NotApplied,
        )),
        "move.reserved" => Some((&["journal.reserveMoveAndOutbox"], Applied)),
        "move.reserve-refused" => Some((&["journal.reserveMoveAndOutbox"], NotApplied)),
        "move.prepare-refused" => Some((
            &[
                "adapter.preparePrivateCandidate",
                "adapter.prepareTransportAndCodecs",
            ],
            NotApplied,
        )),
        _ => None,
    };
    if let Some((owners, kind)) = binding {
        return completion.filter(|c| owners.contains(&c.effect.id()) && c.outcome.kind()==kind
            && !matches!(&c.outcome,super::effects::EffectOutcome::Applied(w) if w.is_empty()))
            .map(|_|()).ok_or(OwnerError::WitnessRequired);
    }
    let generic = match event.id() {
        "effect-completion:applied" => Some(Applied),
        "effect-completion:not-applied" => Some(NotApplied),
        "effect-completion:unknown" => Some(Unknown),
        _ => None,
    };
    if let Some(kind) = generic {
        return completion
            .filter(|c| c.outcome.kind() == kind && !drives_handoff(c.effect)
                && !matches!(&c.outcome,super::effects::EffectOutcome::Applied(w) if w.is_empty()))
            .map(|_| ())
            .ok_or(OwnerError::WitnessRequired);
    }
    // Domain-specific completion bindings are installed with their normal
    // entry migrations. Fail closed if a producer is still absent.
    let requires_outcome = production_model()
        .event_fields(event.id())
        .is_some_and(|mut fields| {
            fields.any(|field| matches!(field, "appliedWitness" | "definitelyNotApplied"))
        });
    if requires_outcome || completion.is_some() {
        return Err(OwnerError::WitnessRequired);
    }
    Ok(())
}

/// Correlation facts verified by the accepted physical publication request.
/// Subsequent callbacks must still belong to that exact original receiver.
#[derive(Debug)]
pub(super) struct PublicationInputs {
    custody: String,
    binding: String,
    tracks: Vec<String>,
}
impl PublicationInputs {
    pub(super) fn capture(facts: &connect_orchestration::Values) -> Result<Self, OwnerError> {
        use connect_orchestration::Value;
        match (
            facts.get("custody"),
            facts.get("binding"),
            facts.get("requiredTracks"),
        ) {
            (
                Some(Value::Token(custody)),
                Some(Value::Token(binding)),
                Some(Value::TokenSet(tracks)),
            ) => Ok(Self {
                custody: custody.clone(),
                binding: binding.clone(),
                tracks: tracks.clone(),
            }),
            _ => Err(OwnerError::WitnessRequired),
        }
    }
    pub(super) fn check(
        &self,
        args: &connect_orchestration::Values,
        facts: &connect_orchestration::Values,
    ) -> Result<(), OwnerError> {
        use connect_orchestration::Value;
        for (key, frozen) in [("custody", &self.custody), ("binding", &self.binding)] {
            if args.contains_key(key)
                && !matches!(facts.get(key),Some(Value::Token(value)) if value==frozen)
            {
                return Err(OwnerError::Stale);
            }
        }
        if args.contains_key("readyTracks")
            && !matches!(facts.get("requiredTracks"),Some(Value::TokenSet(tracks))
            if tracks.len()==self.tracks.len() && self.tracks.iter().all(|t|tracks.contains(t)))
        {
            return Err(OwnerError::Stale);
        }
        Ok(())
    }
}
