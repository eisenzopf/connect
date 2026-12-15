//! An ordinary handoff may resume an unstarted reservation. Its opaque
//! attempt ID binds the existing record and random effect to this live
//! generation. Historical receipts never need to reproduce the ID.
use super::*;
use hmac::{Hmac, Mac};

impl NativeHandoffOrigin {
    pub(in crate::transitions) fn attempt_id(&self, effect: &str) -> Result<String> {
        if !self.movement.current() {
            return Err(Error::forbidden());
        }
        // Each independent reservation gets a fresh random effect, even if
        // an earlier reservation rolled back for this same logical command.
        let mut mac = Hmac::<Sha256>::new_from_slice(self.movement.handoff_nonce().as_bytes())
            .map_err(|_| Error::storage())?;
        mac.update(b"connect.native-handoff.attempt.v1");
        for part in [self.runtime.as_str(), self.record.as_str(), effect] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&mac.finalize().into_bytes()[..16]);
        let id = uuid::Builder::from_random_bytes(bytes).into_uuid();
        Ok(format!("nha_{id}"))
    }

    pub(super) fn require_reserved_attempt(
        &self,
        worker: Option<&str>,
        effects: &[OperationEffect],
    ) -> Result<()> {
        let [effect] = effects else {
            return Err(Error::forbidden());
        };
        if effect.provider != "native-handoff"
            || effect.correlation_key != self.record
            || effect.state != EffectState::Prepared
            || effect.attempt != 0
            || effect.submission_generation != 0
            || worker != Some(self.attempt_id(&effect.id)?.as_str())
        {
            return Err(Error::forbidden());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn origin() -> NativeHandoffOrigin {
        NativeHandoffOrigin {
            movement: Default::default(),
            owner_actor: None,
            session_incarnation: None,
            tenant: "tenant".into(),
            owner: Weak::new(),
            runtime: "runtime-a".into(),
            record: "original".into(),
            credential: "credential".into(),
            digest: "digest".into(),
            request: TransitionRequest {
                operation_id: "op".into(),
                conversation_id: "room".into(),
                session_id: "call".into(),
                connection_id: Some("source".into()),
                expected_revision: 3,
                expires_at: crate::now() + 60,
                intent: TransitionIntent::Handoff {
                    source_participant: "outgoing".into(),
                    target_participant: "incoming".into(),
                    retained_connid: "retained".into(),
                    candidate_connid: Some("candidate".into()),
                    outgoing: OutgoingDisposition::Observe,
                    role_scope: RoleScope::Session,
                    expected_conversation_revision: None,
                },
                payload_extensions: Default::default(),
            },
            policy_ref: "policy".into(),
            consultation: None,
        }
    }

    #[test]
    fn ordinary_handoff_resume_requires_the_same_generation_runtime_and_unstarted_effect() {
        let first = origin();
        let effect = OperationEffect {
            id: format!("nhe_{}", uuid::Uuid::new_v4()),
            provider: "native-handoff".into(),
            correlation_key: first.record.clone(),
            idempotency: IdempotencyMode::None,
            state: EffectState::Prepared,
            attempt: 0,
            compensates_effect_id: None,
            submission_generation: 0,
        };
        let attempt = first.attempt_id(&effect.id).unwrap();
        let parsed = uuid::Uuid::parse_str(attempt.strip_prefix("nha_").unwrap()).unwrap();
        assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
        assert_eq!(parsed.get_variant(), uuid::Variant::RFC4122);
        let resume = |o: &NativeHandoffOrigin, e: &OperationEffect| {
            o.require_reserved_attempt(Some(&attempt), std::slice::from_ref(e))
        };
        let reread = first.clone();
        assert_eq!(reread.attempt_id(&effect.id).unwrap(), attempt);
        resume(&reread, &effect).unwrap();
        let mut restarted = first.clone();
        restarted.runtime = "runtime-b".into();
        assert!(resume(&restarted, &effect).is_err());
        let mut other = first.clone();
        other.record = "another-original".into();
        assert_ne!(other.attempt_id(&effect.id).unwrap(), attempt);
        let mut fresh = effect.clone();
        fresh.id = format!("nhe_{}", uuid::Uuid::new_v4());
        assert_ne!(first.attempt_id(&fresh.id).unwrap(), attempt);
        assert!(resume(&first, &fresh).is_err());
        let mut started = effect.clone();
        started.state = EffectState::Submitting;
        started.attempt = 1;
        started.submission_generation = 1;
        assert!(resume(&first, &started).is_err());
        // A grace period may end with identical public identifiers.
        let mut retired = crate::runtime_membership::Withdrawals::default();
        retired.invalidate(&first.movement);
        assert!(resume(&reread, &effect).is_err());
        let rejoined = origin();
        assert!(rejoined.movement.current());
        assert!(resume(&rejoined, &effect).is_err());
    }
}
