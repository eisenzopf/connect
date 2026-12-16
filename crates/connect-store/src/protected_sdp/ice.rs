//! Every ICE reference is bound to its actual operation and parent.
//! Baseline and answer additionally bind the only admitted physical attempt.
use super::*;
use connect_protocol::native_streams::Intent;

pub(crate) fn proposal_scope(
    tenant: &str,
    owner: &str,
    record: &str,
    digest: &str,
    parent: &str,
    generation: u64,
) -> Value {
    json!([
        "ice-offer",
        tenant,
        owner,
        record,
        digest,
        parent,
        generation
    ])
}

pub(crate) fn protect_proposal(
    vault: &Vault,
    scope: &Value,
    intent: &Intent,
) -> Result<(String, String)> {
    let mut retained = serde_json::to_value(intent).map_err(io)?;
    let setup = retained
        .pointer_mut("/payload/details/setup")
        .and_then(Value::as_object_mut)
        .ok_or_else(Error::storage)?;
    let original = setup.remove("sdp").ok_or_else(Error::storage)?;
    let proposed = vault.stage(scope, original.as_str().ok_or_else(Error::storage)?)?;
    setup.insert("protected_ref".into(), Value::String(proposed.clone()));
    Ok((crate::provisioning::canonical_json(&retained)?, proposed))
}

pub(crate) struct Evidence {
    pub expected: u64,
    pub previous: String,
    pub proposed: String,
    pub local: Option<String>,
    pub answer: Option<String>,
    pub local_scope: Value,
    pub answer_scope: Value,
    pub proposed_ref: String,
    pub previous_ref: String,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    pub(crate) tenant: String,
    pub(crate) owner: String,
    pub(crate) record: String,
    pub(crate) digest: String,
    pub(crate) parent: String,
    pub(crate) generation: u64,
    pub(crate) operation: String,
    pub(crate) conversation: String,
    pub(crate) session: String,
    pub(crate) connection: String,
    pub(crate) revision: u64,
    pub(crate) intent: Value,
    pub(crate) attempt: Option<String>,
    pub(crate) effect: Option<String>,
    pub(crate) runtime: Option<String>,
    pub(crate) expected: u64,
    pub(crate) previous: String,
    pub(crate) proposed: String,
    pub(crate) local: Option<String>,
    pub(crate) answer: Option<String>,
}

impl Binding {
    pub(crate) fn scope(&self) -> Value {
        proposal_scope(
            &self.tenant,
            &self.owner,
            &self.record,
            &self.digest,
            &self.parent,
            self.generation,
        )
    }

    fn proposal(&self, vault: &Vault) -> Result<String> {
        let mut intent = self.intent.clone();
        let setup = intent
            .pointer_mut("/payload/details/setup")
            .and_then(Value::as_object_mut)
            .ok_or_else(Error::storage)?;
        if setup
            .remove("protected_ref")
            .as_ref()
            .and_then(Value::as_str)
            != Some(self.proposed.as_str())
            || setup.contains_key("sdp")
        {
            return Err(Error::storage());
        }
        let text = vault.read(&self.scope(), &self.proposed)?;
        setup.insert("sdp".into(), Value::String(text.clone()));
        if crate::transitions::digest(&intent)?.0 != self.digest {
            return Err(Error::storage());
        }
        let wire: Intent = serde_json::from_value(intent).map_err(io)?;
        wire.validate().map_err(io)?;
        if !wire.is_ice_restart()
            || wire.operation_id != self.operation
            || wire.connection_id != self.connection
            || wire.session_id != self.session
            || wire.conversation_id != self.conversation
            || wire.expected_revision != Some(self.revision)
            || wire.payload["details"]["expected_ice_generation"].as_u64() != Some(self.expected)
        {
            return Err(Error::storage());
        }
        Ok(text)
    }
}

pub(crate) fn evidence(vault: &Vault, b: &Binding, previous_scope: &Value) -> Result<Evidence> {
    let proposed = b.proposal(vault)?;
    let previous = vault.read(previous_scope, &b.previous)?;
    if b.local.is_some() && (b.attempt.is_none() || b.effect.is_none() || b.runtime.is_none()) {
        return Err(Error::storage());
    }
    let local_scope = json!([
        "ice-baseline",
        b.scope(),
        b.previous,
        b.proposed,
        b.attempt,
        b.effect,
        b.runtime
    ]);
    let answer_scope = json!(["ice-answer", local_scope, b.local]);
    let local = b
        .local
        .as_ref()
        .map(|r| vault.read(&local_scope, r))
        .transpose()?;
    let answer = b
        .answer
        .as_ref()
        .map(|r| vault.read(&answer_scope, r))
        .transpose()?;
    Ok(Evidence {
        expected: b.expected,
        proposed,
        previous,
        local,
        answer,
        local_scope,
        answer_scope,
        proposed_ref: b.proposed.clone(),
        previous_ref: b.previous.clone(),
    })
}

#[cfg(test)]
#[test]
#[allow(clippy::unwrap_used)]
fn protected_sdp_wire_proposal_authenticates_original_request_and_rejects_scope_changes() {
    let private = "v=0\r\na=ice-ufrag:fixture\r\na=ice-pwd:controlled-fixture\r\n";
    let update = Intent {
        operation_id: "ice-operation".into(),
        conversation_id: "conversation-id".into(),
        session_id: "session-id".into(),
        connection_id: "connection-id".into(),
        expected_revision: Some(3),
        by_participant: None,
        command: connect_protocol::native_streams::Command::Update,
        payload: json!({"action":"ice-restart","details":{"expected_ice_generation":2,"setup":{"kind":"websocket+webrtc","sdp":private}}}),
    };
    update.validate().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let ids = IdCodec::new(&[6; 32]).unwrap();
    let create = || Vault::new(&ids, Storage::Disk(temp.path().join("objects"))).unwrap();
    let digest = crate::transitions::digest(&serde_json::to_value(&update).unwrap())
        .unwrap()
        .0;
    let scope = proposal_scope("tenant", "actor", "record", &digest, "parent", 8);
    let (retained, proposed) = protect_proposal(&create(), &scope, &update).unwrap();
    assert!(!retained.contains("ice-pwd"));
    assert!(!retained.contains("controlled-fixture"));
    let mut binding = Binding {
        tenant: "tenant".into(),
        owner: "actor".into(),
        record: "record".into(),
        digest,
        parent: "parent".into(),
        generation: 8,
        operation: update.operation_id,
        conversation: update.conversation_id,
        session: update.session_id,
        connection: update.connection_id,
        revision: 3,
        intent: serde_json::from_str(&retained).unwrap(),
        attempt: None,
        effect: None,
        runtime: None,
        expected: 2,
        previous: String::new(),
        proposed,
        local: None,
        answer: None,
    };
    assert_eq!(
        binding.intent["payload"]["details"]["setup"],
        json!({"kind":"websocket+webrtc","protected_ref":binding.proposed})
    );
    let reopened = create();
    assert_eq!(binding.proposal(&reopened).unwrap(), private);
    binding.expected = 1;
    assert!(binding.proposal(&reopened).is_err());
    binding.expected = 2;
    binding.revision = 4;
    assert!(binding.proposal(&reopened).is_err());
    binding.revision = 3;
    binding.intent["payload"]["details"]["setup"]["sdp"] = json!(private);
    assert!(binding.proposal(&reopened).is_err());
    binding.intent["payload"]["details"]["setup"]
        .as_object_mut()
        .unwrap()
        .remove("sdp");
    binding.intent["session_id"] = json!("changed-session");
    binding.session = "changed-session".into();
    assert!(binding.proposal(&reopened).is_err());
}
