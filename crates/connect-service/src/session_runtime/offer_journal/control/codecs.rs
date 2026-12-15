//! The admitted codec set belongs to one device attempt. Only a matching
//! observation or the adapter's explicit pre-effect error can settle it.
use super::*;
use crate::session_runtime::offer_journal::attempt::Attempt;
use connect_protocol::native_streams::CodecObservation;
use rvoip_uctp::v2::native_session_codecs::NativeSessionCodecError;
use sha2::{Digest, Sha256};
use std::sync::Weak;

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub(crate) struct CodecSelection(String);

impl CodecSelection {
    pub(crate) fn capture(mut streams: Vec<Value>) -> Result<Self> {
        if streams.is_empty() || streams.len() > 32 {
            return Err(Error::forbidden());
        }
        // The adapter may enumerate the same bindings in another order.
        streams.sort_unstable_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
        let bytes = serde_jcs::to_vec(&streams).map_err(|_| Error::storage())?;
        Ok(Self(hex::encode(Sha256::digest(bytes))))
    }

    pub(crate) fn valid(&self) -> bool {
        self.0.len() == 64 && self.0.bytes().all(|b| b.is_ascii_hexdigit())
    }

    pub(crate) fn matches(&self, receipt: &CodecObservation) -> bool {
        let observed = receipt
            .codec_bindings
            .iter()
            .map(|binding| {
                serde_json::json!({
                    "id": binding.stream_id, "kind": binding.medium,
                    "direction": binding.direction, "codec": binding.codec,
                })
            })
            .collect();
        Self::capture(observed).is_ok_and(|captured| captured == *self)
    }
}

#[derive(Clone)]
pub(in crate::session_runtime::offer_journal) struct CodecRefusal(Weak<Attempt>);

impl PartialEq for CodecRefusal {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}
impl Eq for CodecRefusal {}

impl CodecRefusal {
    pub(super) fn belongs_to(&self, attempt: &Arc<Attempt>) -> bool {
        self.0.ptr_eq(&Arc::downgrade(attempt))
    }
}

impl Open {
    pub(crate) fn bind_codec_selection(
        &self,
        operation: &str,
        selection: CodecSelection,
    ) -> Result<()> {
        if operation != self.request.operation
            || self.request.command().ok() != Some(Command::ConnectionUpdate)
            || self.request.parent.is_none()
            || self.issued_control()
            || self.attempt.turn.get().is_some()
            || self.attempt.answer.get().is_some()
            || !selection.valid()
        {
            return Err(Error::forbidden());
        }
        self.attempt
            .codec
            .set(selection)
            .map_err(|_| Error::forbidden())
    }

    pub(in crate::session_runtime::offer_journal) fn codec_refusal(
        &self,
        operation: &str,
        error: &NativeSessionCodecError,
    ) -> Result<Answer> {
        use connect_session_runtime::connection::ControlEffect;
        if error.effect_possible
            || operation != self.request.operation
            || !self.attempt.activating()
            || !self.issued_control()
            || self.attempt.codec.get().is_none()
            || self.attempt.answer.get().is_some()
            || !self
                .attempt
                .turn
                .get()
                .is_some_and(|turn| turn.effect() == ControlEffect::PrepareParameters)
        {
            return Err(Error::forbidden());
        }
        Ok(Answer::CodecRefused(CodecRefusal(Arc::downgrade(
            &self.attempt,
        ))))
    }

    pub(crate) fn codec_refused(
        &self,
        journal: Arc<dyn JournalWriter>,
        operation: &str,
        error: &NativeSessionCodecError,
    ) -> Result<Pending<durable::OperationRecord>> {
        Ok(self.completion(journal, self.codec_refusal(operation, error)?))
    }
}
