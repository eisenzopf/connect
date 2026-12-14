//! Bind the actual prepared adapter action to the installed Session model.
//! Only the attempt holding the original device signal can keep this turn.
use super::*;
use connect_session_runtime::connection::{
    ControlEffect, ControlFacts, ControlIntent, ControlTurn,
};

fn intent_kind(wire: &Intent) -> Result<ControlIntent> {
    use ControlIntent::*;
    Ok(match wire.command {
        Command::End => End,
        Command::Subscribe => Subscribe,
        Command::Unsubscribe => Unsubscribe,
        Command::Update => match wire.payload["action"].as_str() {
            Some("quality") => Quality,
            Some("hold") => Hold,
            Some("resume") => Resume,
            Some("mute") => Mute,
            Some("unmute") => Unmute,
            Some("codec-renegotiate") => Codecs,
            _ => return Err(Error::forbidden()),
        },
        _ => return Err(Error::forbidden()),
    })
}

impl Armed {
    pub(super) fn permit(&self, runtime: &Runtime, adapter: ControlEffect) -> Result<ControlTurn> {
        if self.turn.is_some() {
            return Err(Error::forbidden());
        }
        let plan = &self.prepared;
        let wire = plan.intent();
        let revision = plan.stream_revision();
        // End is the only optional-revision wire command here. Its exact
        // current slot is reserved and rechecked before physical dispatch.
        let expected = wire
            .expected_revision
            .or_else(|| (wire.command == Command::End).then_some(revision));
        let facts = ControlFacts {
            current_authority: !self.stop.is_cancelled()
                && !runtime.stop.is_cancelled()
                && chrono::Utc::now().timestamp() < plan.expires_at(),
            current_binding: plan.origin().session_offer_live() == Some(true),
            signal_scope: wire.quality_interval_ms().is_some()
                && adapter == ControlEffect::PublishQuality,
            compatible: matches!(
                adapter,
                ControlEffect::ReplaceProgram | ControlEffect::PrepareParameters
            ),
            expected_revision: expected,
            stream_revision: revision,
        };
        let turn = runtime
            .model
            .control(intent_kind(wire)?, facts)
            .map_err(|_| Error::forbidden())?;
        if turn.effect() != adapter {
            return Err(Error::forbidden());
        }
        Ok(turn)
    }

    pub(super) fn observe_applied(&mut self, record: &durable::OperationRecord) -> Result<()> {
        if record.state != durable::OperationState::Succeeded {
            return Ok(());
        }
        let turn = self.turn.take().ok_or_else(Error::storage)?;
        let original = self.open.observed_control(record);
        let witnessed = record.outcome.is_some();
        let binding = self.prepared.reference().is_ok_and(|parent| {
            record.source.as_ref().is_some_and(|source| {
                source.connection_id.as_deref() == Some(parent.connection_id.as_str())
                    && source.expected_revision == self.prepared.intent().expected_revision
            })
        });
        turn.applied(original, witnessed, binding)
            .map_err(|_| Error::storage())
    }
}
