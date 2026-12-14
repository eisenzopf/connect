//! Bind an authorized cold operation to the immutable signed parent.
//! Receipt lookup reuses the one already selected acceptance event.
use super::*;
use crate::{ControlBinding, RuntimeConnectionCommand as Kind, RuntimeOffer};
use connect_protocol::native_streams::Intent;

#[derive(serde::Deserialize)]
struct Original {
    control_binding: ControlBinding,
    offer_subjects: Vec<String>,
    control_memberships: Option<Vec<(String, u64)>>,
}

impl Acceptance<'_> {
    pub(super) fn control(
        &self,
        accepted: &Value,
        receipt: Option<&RuntimeOffer>,
        wire: Option<&Intent>,
    ) -> Result<bool> {
        let Ok(stored) = serde_json::from_value::<Original>(accepted.clone()) else {
            return Ok(false);
        };
        let parent = &stored.control_binding.origin;
        if parent.participant_id != self.participant
            || parent.membership_epoch != self.epoch
            || Some(parent.connection_id.as_str()) != self.connection
            || parent.record_id == self.record
        {
            return Ok(false);
        }
        let Ok(raw) = stored.control_binding.request() else {
            return Ok(false);
        };
        let Ok(seal) = stored.control_binding.seal(
            self.command,
            self.operation,
            &stored.offer_subjects,
            stored.control_memberships.as_deref(),
        ) else {
            return Ok(false);
        };
        let Some(receipt) = receipt else {
            return Ok(wire.is_none());
        };
        if receipt
            .observed_generation
            .is_some_and(|generation| generation != parent.generation)
        {
            return Ok(false);
        }
        let command = match receipt.command {
            Kind::End(hash) if hash == seal => Kind::End(raw),
            Kind::Update(hash) if hash == seal => Kind::Update(raw),
            Kind::Advertise(hash) if hash == seal => Kind::Advertise(raw),
            Kind::Subscribe(hash) if hash == seal => Kind::Subscribe(raw),
            Kind::Unsubscribe(hash) if hash == seal => Kind::Unsubscribe(raw),
            Kind::Reconcile(hash) if hash == seal && wire.is_none() => Kind::Reconcile(raw),
            _ => return Ok(false),
        };
        if let Some(wire) = wire {
            // Compare the command to the normalized payload only after
            // matching the complete typed parent and its original audience.
            let mut original = receipt.clone();
            original.command = command;
            original.require_control(wire)?;
        }
        Ok(true)
    }
}
