//! Every ICE reference is bound to its actual operation and parent.
//! Baseline and answer additionally bind the only admitted physical attempt.
use super::*;
use connect_protocol::native_streams::Intent;
use rusqlite::params;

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

struct Binding {
    tenant: String,
    owner: String,
    record: String,
    digest: String,
    parent: String,
    generation: u64,
    operation: String,
    conversation: String,
    session: String,
    connection: String,
    revision: u64,
    intent: Value,
    attempt: Option<String>,
    effect: Option<String>,
    runtime: Option<String>,
    expected: u64,
    previous: String,
    proposed: String,
    local: Option<String>,
    answer: Option<String>,
}

impl Binding {
    fn load(c: &Connection, record: &str) -> Result<Self> {
        let (mut binding, intent) = c.query_row(
            "SELECT o.tenant_id,o.owner_id,o.record_id,o.digest,i.parent_record_id,n.generation,
               o.operation_id,o.conversation_id,o.session_id,o.connection_id,o.expected_revision,
               n.attempt_id,n.effect_id,n.attempt_runtime,i.expected_ice_generation,
               i.previous_remote_offer,i.proposed_remote_offer,i.previous_local_answer,i.answer_sdp,o.intent_json
             FROM native_webrtc_ice_operations i
             JOIN native_stream_operations n ON n.operation_record_id=i.operation_record_id AND n.parent_record_id=i.parent_record_id
             JOIN operations o ON o.record_id=n.operation_record_id AND o.command_type='connection.update'
             JOIN native_webrtc_ice_state s ON s.parent_record_id=n.parent_record_id AND s.connection_generation=n.generation AND s.connection_id=o.connection_id
             WHERE i.operation_record_id=?1",
            [record],
            |r| Ok((Self {
                tenant:r.get(0)?, owner:r.get(1)?, record:r.get(2)?, digest:r.get(3)?, parent:r.get(4)?, generation:r.get(5)?,
                operation:r.get(6)?, conversation:r.get(7)?, session:r.get(8)?, connection:r.get(9)?, revision:r.get(10)?,
                attempt:r.get(11)?, effect:r.get(12)?, runtime:r.get(13)?, expected:r.get(14)?,
                previous:r.get(15)?, proposed:r.get(16)?, local:r.get(17)?, answer:r.get(18)?, intent:Value::Null,
            },r.get::<_,String>(19)?)),
        ).map_err(io)?;
        binding.intent = serde_json::from_str(&intent).map_err(io)?;
        Ok(binding)
    }

    fn scope(&self) -> Value {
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

pub(crate) fn evidence(c: &Connection, vault: &Vault, record: &str) -> Result<Evidence> {
    let b = Binding::load(c, record)?;
    let proposed = b.proposal(vault)?;
    let previous = if b.expected == 0 {
        let (operation,reference): (String,String) = c.query_row(
            "SELECT m.operation_id,json_extract(m.offer_json,'$.substrate_setup.sdp')
             FROM connection_offers m JOIN native_admission_sources a ON a.operation_id=m.operation_id AND a.connection_id=m.connection_id
             WHERE a.operation_record_id=?1 AND a.owner_id=?2 AND a.tenant_id=?3 AND a.connection_id=?4",
            params![b.parent,b.owner,b.tenant,b.connection], |r| Ok((r.get(0)?,r.get(1)?))
        ).map_err(io)?;
        if reference != b.previous {
            return Err(Error::storage());
        }
        vault.read(
            &offer_scope(
                &b.owner,
                &operation,
                &b.conversation,
                &b.session,
                &b.connection,
            ),
            &reference,
        )?
    } else {
        let predecessor:String = c.query_row(
            "SELECT operation_record_id FROM native_webrtc_ice_operations
             WHERE parent_record_id=?1 AND committed=1 AND expected_ice_generation=?2 AND proposed_remote_offer=?3",
             params![b.parent,b.expected-1,b.previous],|r|r.get(0)).map_err(io)?;
        Binding::load(c, &predecessor)?.proposal(vault)?
    };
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
        proposed_ref: b.proposed,
        previous_ref: b.previous,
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
