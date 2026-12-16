//! Translate the native adapter’s prepared handoff and the original journal
//! reservation into a control decision. No packet or decoder calls the reducer.
use super::*;
use connect_orchestration::{production_model, Effect, EventId, State, Value, Values};
use serde::Deserialize;
use tokio::time::Instant;

#[derive(Deserialize)]
struct ReservedPlan {
    operation_id: String,
    expected_receiver_revisions: BTreeMap<String, u64>,
    handoff: Endpoints,
}

#[derive(Deserialize)]
struct Endpoints {
    outgoing: String,
    incoming: String,
    retained: String,
    participant_revision: u64,
    disposition: String,
}

// The chart takes bounded tokens. Encode the full typed tuple, including the
// receiver revisions, so two different bindings cannot alias by concatenation.
fn token(value: impl serde::Serialize) -> Result<Value> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(&value).map_err(|_| Error::storage())?;
    Ok(Value::Token(hex::encode(Sha256::digest(bytes))))
}

pub(super) struct Publication {
    state: State,
    args: Values,
    facts: Values,
    start: Instant,
}

fn nanos(value: Duration) -> u64 {
    value.as_nanos().try_into().unwrap_or(u64::MAX)
}

impl Publication {
    fn same_original(lease_record: &str, reserved_record: &str, physical_record: &str) -> bool {
        lease_record == reserved_record && lease_record == physical_record
    }

    fn same_disposition(
        authorized: OutgoingDisposition,
        reserved: &str,
        actual: OldHandoffDisposition,
    ) -> bool {
        matches!(
            (authorized, reserved, actual),
            (
                OutgoingDisposition::Observe,
                "observe",
                OldHandoffDisposition::Observer
            ) | (
                OutgoingDisposition::Leave,
                "leave",
                OldHandoffDisposition::Leave
            )
        )
    }

    pub(super) fn prepare(
        lease: &connect_store::NativeHandoffLease,
        plan: &ManagedAudioHandoffPlan,
        until: Instant,
    ) -> Result<Self> {
        let saved: ReservedPlan =
            serde_json::from_value(lease.plan()?).map_err(|_| Error::storage())?;
        let origin = lease.publication_origin();
        let command = origin.request();
        let connect_protocol::transitions::TransitionIntent::Handoff {
            outgoing,
            role_scope,
            expected_conversation_revision,
            ..
        } = &command.intent
        else {
            return Err(Error::forbidden());
        };
        let owner = lease.session_owner_reservation().map(|r| r.owner());
        if owner
            .as_ref()
            .is_some_and(|o| o.tenant() != origin.tenant() || o.session_id() != command.session_id)
        {
            return Err(Error::forbidden());
        }
        let scope = (
            origin.tenant(),
            &command.conversation_id,
            &command.session_id,
            owner.as_ref().map(|o| o.incarnation()),
            role_scope,
            expected_conversation_revision,
            command.expected_revision,
        );
        let endpoint = &saved.handoff;
        let request = plan.media().request();
        if !Self::same_original(
            lease.record_id(),
            &saved.operation_id,
            &request.operation_id,
        ) || !Self::same_disposition(*outgoing, &endpoint.disposition, request.old_disposition)
        {
            return Err(Error::forbidden());
        }
        let actual_receivers: BTreeMap<_, _> = plan
            .media()
            .audience()
            .expected_receiver_revisions()
            .iter()
            .map(|(id, rev)| (id.as_str(), *rev))
            .collect();
        let selected = token((
            scope,
            request.old.as_str(),
            request.admitted.as_str(),
            request.retained.as_str(),
            &actual_receivers,
        ))?;
        let expected = token((
            scope,
            &endpoint.outgoing,
            &endpoint.incoming,
            &endpoint.retained,
            &saved.expected_receiver_revisions,
        ))?;
        let state = production_model()
            .state_with(
                [
                    ("Connection.selection".into(), "preparing".into()),
                    ("Connection.transport".into(), "usable".into()),
                    ("Operation.notice".into(), "reserved".into()),
                    ("Session.engagement".into(), "active".into()),
                ]
                .into(),
            )
            .map_err(|_| Error::storage())?;
        // A ManagedAudioHandoffPlan carries the adapter-issued duplex stamp.
        // Core revalidates the exact controller, ports and generation at its cut.
        let args = [
            ("binding".into(), selected),
            (
                "revision".into(),
                Value::U64(plan.expected_participant_revision()),
            ),
            ("readyTracks".into(), Value::TokenSet(vec!["audio".into()])),
        ]
        .into();
        let start = Instant::now();
        let facts = [
            ("binding".into(), expected),
            ("custody".into(), token(lease.attempt_binding())?),
            ("revision".into(), Value::U64(endpoint.participant_revision)),
            (
                "requiredTracks".into(),
                Value::TokenSet(vec!["audio".into()]),
            ),
            (
                "prepareDeadline".into(),
                Value::U64(nanos(until.saturating_duration_since(start))),
            ),
        ]
        .into();
        Ok(Self {
            state,
            args,
            facts,
            start,
        })
    }

    pub(super) fn authorize(
        &mut self,
        binding: (&str, &str, &str),
        allowed_overlap: bool,
        current: bool,
    ) -> Result<()> {
        self.args.insert("custody".into(), token(binding)?);
        self.args
            .insert("now".into(), Value::U64(nanos(self.start.elapsed())));
        self.facts
            .insert("allowedOverlap".into(), Value::Bool(allowed_overlap));
        self.facts
            .insert("currentAuthority".into(), Value::Bool(current));
        let decision = production_model()
            .decide_typed(
                &self.state,
                EventId::MovePublishRequest,
                &self.args,
                &self.facts,
            )
            .map_err(|_| Error::storage())?;
        if decision.effects.as_slice() != [Effect::CoreCompareAndPublishOriginal] {
            tracing::debug!(target: "connect_service::canonical_handoff", outcome = decision.outcome.label(), "Session publication refused by the statechart");
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leave_and_observe_cannot_trade_their_grant_or_prepared_plan() {
        for (authorized, reserved, physical, expected) in [
            (
                OutgoingDisposition::Leave,
                "leave",
                OldHandoffDisposition::Leave,
                true,
            ),
            (
                OutgoingDisposition::Observe,
                "observe",
                OldHandoffDisposition::Observer,
                true,
            ),
            (
                OutgoingDisposition::Observe,
                "leave",
                OldHandoffDisposition::Leave,
                false,
            ),
            (
                OutgoingDisposition::Leave,
                "observe",
                OldHandoffDisposition::Leave,
                false,
            ),
            (
                OutgoingDisposition::Leave,
                "leave",
                OldHandoffDisposition::Observer,
                false,
            ),
        ] {
            assert_eq!(
                Publication::same_disposition(authorized, reserved, physical),
                expected
            );
        }
    }

    #[test]
    fn native_publication_requires_the_bound_original_generation_and_usable_audio() {
        assert!(Publication::same_original("op", "op", "op"));
        assert!(!Publication::same_original(
            "op",
            "op",
            "other-physical-operation"
        ));
        assert!(!Publication::same_original("op", "other-reservation", "op"));
        let original = ("op", "attempt", "effect");
        let state = production_model()
            .state_with(
                [
                    ("Connection.selection".into(), "preparing".into()),
                    ("Connection.transport".into(), "usable".into()),
                    ("Operation.notice".into(), "reserved".into()),
                    ("Session.engagement".into(), "active".into()),
                ]
                .into(),
            )
            .unwrap();
        let mut p = Publication {
            state,
            args: [
                ("binding".into(), token(("candidate", 2)).unwrap()),
                ("revision".into(), Value::U64(8)),
                ("readyTracks".into(), Value::TokenSet(vec!["audio".into()])),
            ]
            .into(),
            facts: [
                ("binding".into(), token(("candidate", 2)).unwrap()),
                ("custody".into(), token(original).unwrap()),
                ("revision".into(), Value::U64(8)),
                (
                    "requiredTracks".into(),
                    Value::TokenSet(vec!["audio".into()]),
                ),
                ("prepareDeadline".into(), Value::U64(u64::MAX)),
            ]
            .into(),
            start: Instant::now(),
        };
        assert!(p.authorize(original, true, true).is_ok());
        assert!(p.authorize(("op", "other", "effect"), true, true).is_err());
        assert!(p.authorize(original, false, true).is_err());
        assert!(p.authorize(original, true, false).is_err());
        p.args
            .insert("binding".into(), token(("candidate", 1)).unwrap());
        assert!(p.authorize(original, true, true).is_err());
        p.args
            .insert("binding".into(), token(("candidate", 2)).unwrap());
        p.args
            .insert("readyTracks".into(), Value::TokenSet(vec!["video".into()]));
        assert!(p.authorize(original, true, true).is_err());
        p.args
            .insert("readyTracks".into(), Value::TokenSet(vec!["audio".into()]));
        assert!(p.authorize(original, true, true).is_ok());
    }
}
