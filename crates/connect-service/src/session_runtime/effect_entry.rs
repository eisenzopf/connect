//! What an operation attempted outside, as its record shows it. One
//! conversion for every projection, so a first reply and a later read agree.
//! An entry carries no provider reference and no idempotency key.
use connect_durable as durable;
use connect_protocol::transitions::{EffectState, IdempotencyMode, OperationEffect};

/// Every provider name a record may show: the closed list of
/// `contracts/connect-operations.md`, "Effects of an operation".
pub(crate) const PROVIDERS: &[&str] = &[
    "native-offer",
    "native-replacement-prepare",
    "native-replacement-commit",
    "native-handoff",
    "native-consultation",
    "native-stream",
    "native-session-end",
    "telephone",
    "assistant",
    "transcription",
];

/// The listed name for a saved attempt of `command`, or nothing when that
/// command has no such attempt. Never pass an unlisted name on.
pub(crate) fn provider(
    command: durable::Command,
    provider: durable::Provider,
) -> Option<&'static str> {
    use durable::{Command as C, Provider as P};
    Some(match (provider, command) {
        (P::SipInitial | P::SipConsult | P::SipReplace, _) => "telephone",
        (P::Assistant, _) => "assistant",
        (P::Transcription, _) => "transcription",
        (P::DeviceSignal, C::ConnectionOffer) => "native-offer",
        (P::DeviceSignal, C::ConnectionReplace) => "native-replacement-commit",
        (P::DeviceSignal, C::SessionHandoff) => "native-handoff",
        (P::DeviceSignal, C::SessionConsult | C::SessionConsultReturn) => "native-consultation",
        (P::DeviceSignal, C::SessionEnd) => "native-session-end",
        (P::DeviceSignal, C::TelephoneOffer) => "telephone",
        (
            P::DeviceSignal,
            C::ConnectionUpdate
            | C::ConnectionEnd
            | C::StreamData
            | C::StreamDtmf
            | C::StreamSubscribe
            | C::StreamUnsubscribe
            | C::StreamReconcile
            | C::CapabilityAdvertise
            | C::ReceivedDtmf,
        ) => "native-stream",
        (P::DeviceSignal, _) => return None,
    })
}

fn state(saved: durable::EffectState) -> EffectState {
    match saved {
        durable::EffectState::Submitting => EffectState::Submitting,
        durable::EffectState::Confirmed => EffectState::Confirmed,
        durable::EffectState::Failed => EffectState::Failed,
        durable::EffectState::Unknown => EffectState::Unknown,
    }
}

/// One entry. Its id is the effect key through the installation's codec: the
/// same after a restart, and unreadable without the installation's secret.
pub(crate) fn entry(
    ids: &durable::IdCodec,
    record_id: &str,
    command: durable::Command,
    attempt: &durable::Attempt,
) -> Result<OperationEffect, durable::Error> {
    Ok(OperationEffect {
        id: ids.encode(attempt.effect),
        provider: provider(command, attempt.provider)
            .ok_or(durable::Error::Storage)?
            .into(),
        correlation_key: record_id.to_owned(),
        idempotency: IdempotencyMode::None,
        state: state(attempt.state),
        attempt: 1,
        compensates_effect_id: None,
        submission_generation: 1,
    })
}

/// The `effects` of the record with `record_id`, in the order they began.
pub(crate) fn entries(
    ids: &durable::IdCodec,
    record_id: &str,
    row: &durable::OperationRecord,
) -> Result<Vec<OperationEffect>, durable::Error> {
    row.attempts
        .iter()
        .map(|attempt| entry(ids, record_id, row.command, attempt))
        .collect()
}

#[cfg(test)]
#[path = "effect_entry_tests.rs"]
mod tests;
