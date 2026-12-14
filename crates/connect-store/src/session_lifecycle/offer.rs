//! A Session start describes the current physical bindings even if another
//! participant took longer to connect. Keep the original flow immutable.
use super::*;
use connect_protocol::native_streams::{CodecBinding, SelectionObservation};
use std::sync::Arc;

pub(crate) struct Offered {
    pub origin: Arc<crate::NativeMediaOrigin>,
    pub revision: u64,
    pub capture: Option<Arc<Capture>>,
}

pub(crate) struct Capture {
    pub revision: u64,
    /// Absent after a resource change with no complete descriptor.
    /// Never fall back to the old ports in that case.
    pub capabilities: Option<serde_json::Value>,
}

impl Capture {
    pub(crate) fn selection(observed: SelectionObservation) -> Result<Option<Arc<Self>>> {
        if !observed.resources_changed && observed.stream_bindings.is_none() {
            return Ok(None);
        }
        Self::new(
            observed.stream_revision,
            observed.connection_generation,
            observed.stream_bindings,
        )
        .map(Some)
    }
    pub(crate) fn new(
        revision: u64,
        generation: u64,
        bindings: Option<Vec<CodecBinding>>,
    ) -> Result<Arc<Self>> {
        let capabilities = bindings
            .filter(|b| !b.is_empty())
            .map(|b| confirmed_capabilities(b, generation))
            .transpose()?;
        Ok(Arc::new(Self {
            revision,
            capabilities,
        }))
    }
}

pub(super) fn confirmed_capabilities(
    bindings: Vec<CodecBinding>,
    generation: u64,
) -> Result<serde_json::Value> {
    connect_protocol::native_streams::validate_codec_bindings(&bindings)?;
    if bindings
        .iter()
        .any(|b| b.connection_generation != generation)
    {
        return Err(Error::forbidden());
    }
    let mut out = serde_json::json!({});
    for binding in bindings {
        let key = match binding.medium.as_str() {
            "audio" => "audio_codecs",
            "video" | "screen" => "video_codecs",
            "data" => "data_protocols",
            _ => return Err(Error::forbidden()),
        };
        let mut codec = binding.codec;
        let value = if binding.medium == "data" {
            codec["name"].clone()
        } else {
            if let Some(name) = codec["name"].as_str() {
                codec["name"] = serde_json::json!(match name {
                    "pcmu" => "g.711-mu",
                    "pcma" => "g.711-a",
                    name => name,
                });
            }
            let params = codec["params"].as_object_mut().ok_or_else(Error::storage)?;
            params.remove("payload_type");
            params.entry("fmtp").or_insert(serde_json::Value::Null);
            codec
        };
        let values = out
            .as_object_mut()
            .ok_or_else(Error::storage)?
            .entry(key)
            .or_insert_with(|| serde_json::json!([]))
            .as_array_mut()
            .ok_or_else(Error::storage)?;
        if !values.contains(&value) {
            values.push(value);
        }
    }
    Ok(out)
}
