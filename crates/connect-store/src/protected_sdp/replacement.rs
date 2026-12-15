//! A private replacement carries its original offer in two places. The live
//! capture stays exact. Only a sealed descriptor can enter the effect ledger.
//! The same object becomes the promoted offer on either publication path.
use super::*;
use rusqlite::params;

const SLOT: &str = "/intent/offer/substrate_setup/sdp";
const PROOF: &str = "sdp_binding";

struct Step<'a> {
    record: &'a str,
    phase: &'a str,
    attempt: &'a str,
    effect: &'a str,
    owner: &'a str,
}

impl Step<'_> {
    fn proof(&self, vault: &Vault, descriptor: &Value) -> Result<String> {
        let context = json!([
            "replacement-setup",
            self.owner,
            self.record,
            self.phase,
            self.attempt,
            self.effect
        ]);
        vault.reference(&context, &serde_jcs::to_vec(descriptor).map_err(io)?)
    }

    fn scope(&self, intent: &OfferIntent) -> Result<Value> {
        let marker = &intent.offer["replacement_preparation"];
        let profile = match self.phase {
            "allocate" => "connect-replacement-preparation-v1",
            "start" => "connect-replacement-media-v1",
            _ => return Err(Error::storage()),
        };
        if marker["operation_record_id"] != self.record || marker["profile"] != profile {
            return Err(Error::storage());
        }
        Ok(offer_scope(
            self.owner,
            &intent.operation_id,
            &intent.conversation_id,
            &intent.session_id,
            &intent.connection_id,
        ))
    }

    fn protect(&self, objects: &Vault, mut descriptor: Value, stage: bool) -> Result<String> {
        let mut intent: OfferIntent =
            serde_json::from_value(descriptor["intent"].clone()).map_err(io)?;
        intent.normalize().map_err(io)?;
        if descriptor.get(PROOF).is_some() {
            return Err(Error::storage());
        }
        let scope = self.scope(&intent)?;
        let slot = descriptor.pointer_mut(SLOT).ok_or_else(Error::storage)?;
        let text = slot.as_str().ok_or_else(Error::storage)?;
        let reference = if stage {
            objects.stage(&scope, text)?
        } else {
            // A read or strict plan check can never repair a missing object.
            let name = objects.reference(&scope, text.as_bytes())?;
            if objects.read(&scope, &name)? != text {
                return Err(Error::storage());
            }
            name
        };
        *slot = Value::String(reference);
        descriptor[PROOF] = Value::String(self.proof(objects, &descriptor)?);
        crate::provisioning::canonical_json(&descriptor)
    }

    fn open(&self, objects: &Vault, descriptor: &mut Value) -> Result<String> {
        let proof = descriptor
            .as_object_mut()
            .and_then(|v| v.remove(PROOF))
            .ok_or_else(Error::storage)?;
        if proof != self.proof(objects, descriptor)? {
            return Err(Error::storage());
        }
        let intent = serde_json::from_value(descriptor["intent"].clone()).map_err(io)?;
        let scope = self.scope(&intent)?;
        let slot = descriptor.pointer_mut(SLOT).ok_or_else(Error::storage)?;
        let name = slot.as_str().ok_or_else(Error::storage)?.to_owned();
        *slot = Value::String(objects.read(&scope, &name)?);
        Ok(name)
    }
}

// Tie a replacement to the original connection owner. A manager may
// authorize a move for another participant and is not the SDP issuer.
fn owner(c: &Connection, record: &str, descriptor: &Value) -> Result<String> {
    let intent: OfferIntent = serde_json::from_value(descriptor["intent"].clone()).map_err(io)?;
    let credential = descriptor["credential_id"]
        .as_str()
        .ok_or_else(Error::storage)?;
    c.query_row("SELECT source.identity_id FROM operations o
        JOIN native_replacements n ON n.operation_record_id=o.record_id
        JOIN connections source ON source.id=o.connection_id
        JOIN credentials k ON k.id=?2 AND k.identity_id=source.identity_id
        WHERE o.record_id=?1 AND o.command_type='connection.replace'
          AND o.operation_id=?3 AND o.conversation_id=?4 AND o.session_id=?5 AND n.candidate_connection_id=?6",
        params![record,credential,intent.operation_id,intent.conversation_id,intent.session_id,intent.connection_id],
        |r|r.get(0)).map_err(io)
}

pub(crate) fn expected(
    c: &Connection,
    record: &str,
    phase: &str,
    attempt: &str,
    effect: &str,
    original: &str,
    stage: bool,
) -> Result<String> {
    if !matches!(phase, "allocate" | "start") {
        return Ok(original.into());
    }
    let descriptor: Value = serde_json::from_str(original).map_err(io)?;
    if descriptor.pointer(SLOT).is_none() {
        return Ok(original.into());
    }
    let owner = owner(c, record, &descriptor)?;
    Step {
        record,
        phase,
        attempt,
        effect,
        owner: &owner,
    }
    .protect(vault(c)?.as_ref(), descriptor, stage)
}

pub(super) fn inventory(
    c: &Connection,
    objects: Option<&Vault>,
    refs: &mut std::collections::BTreeSet<String>,
) -> Result<()> {
    let mut q = c.prepare("SELECT e.operation_record_id,s.phase,s.attempt_id,e.id,e.observation_json
        FROM operation_effects e LEFT JOIN native_replacement_steps s
          ON s.effect_id=e.id AND s.operation_record_id=e.operation_record_id AND e.provider='native-replacement-'||s.phase
        WHERE e.provider IN ('native-replacement-allocate','native-replacement-start')
        AND (json_type(e.observation_json,'$.intent.offer.substrate_setup.sdp') IS NOT NULL
          OR json_type(e.observation_json,'$.sdp_binding') IS NOT NULL
          OR json_extract(e.observation_json,'$.intent.offer.substrate')='websocket+webrtc')").map_err(io)?;
    let mut rows = q.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let field = |i: usize| row.get::<_, String>(i).map_err(io);
        let record = field(0)?;
        let mut descriptor = serde_json::from_str(&field(4)?).map_err(io)?;
        let issuer = owner(c, &record, &descriptor)?;
        let step = Step {
            record: &record,
            phase: &field(1)?,
            attempt: &field(2)?,
            effect: &field(3)?,
            owner: &issuer,
        };
        refs.insert(step.open(objects.ok_or_else(Error::storage)?, &mut descriptor)?);
    }
    Ok(())
}

/// Successor settlement receives a durable descriptor, never a new grant.
pub(crate) fn restore(c: &Connection, record: &str, raw: &str) -> Result<String> {
    let mut descriptor: Value = serde_json::from_str(raw).map_err(io)?;
    if descriptor.pointer(SLOT).is_none() && descriptor.get(PROOF).is_none() {
        return Ok(raw.into());
    }
    let (attempt,effect):(String,String)=c.query_row(
        "SELECT s.attempt_id,s.effect_id FROM native_replacement_steps s
         JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=s.operation_record_id
         WHERE s.operation_record_id=?1 AND s.phase='start' AND e.provider='native-replacement-start'
           AND e.state='confirmed' AND e.observation_json=?2",
        params![record,raw],|r|Ok((r.get(0)?,r.get(1)?))).map_err(io)?;
    let issuer = owner(c, record, &descriptor)?;
    let step = Step {
        record,
        phase: "start",
        attempt: &attempt,
        effect: &effect,
        owner: &issuer,
    };
    step.open(vault(c)?.as_ref(), &mut descriptor)?;
    crate::provisioning::canonical_json(&descriptor)
}

pub(crate) fn destination(c: &Connection, owner: &str, intent: &OfferIntent) -> Result<Value> {
    let mut published = intent.clone();
    published
        .offer
        .as_object_mut()
        .ok_or_else(Error::storage)?
        .remove("replacement_preparation");
    published.normalize()?;
    stored_offer(c, owner, &published)
}

#[cfg(test)]
#[test]
#[allow(clippy::unwrap_used)]
fn protected_sdp_replacement_descriptors_and_promoted_offer_share_only_the_bound_object() {
    let tmp = tempfile::tempdir().unwrap();
    let store = Store::initialize(
        &tmp.path().join("state.sqlite3"),
        connect_protocol::Limits::default(),
    )
    .unwrap();
    let writer = super::tests::writer(&store);
    store.bind_session_writer(&writer).unwrap();
    let c = store.connection().unwrap();
    let objects = vault(&c).unwrap();
    let private = "v=0\r\na=ice-pwd:controlled-fixture-only\r\n";
    let mut previous = None;
    for (phase, profile) in [
        ("allocate", "connect-replacement-preparation-v1"),
        ("start", "connect-replacement-media-v1"),
    ] {
        let offer = OfferIntent {
            operation_id: "replace".into(),
            conversation_id: "conversation".into(),
            session_id: "session".into(),
            connection_id: "candidate".into(),
            expected_revision: Some(0),
            by_participant: None,
            offer: json!({"substrate":"websocket+webrtc","capabilities":{},
                "streams_offered":[{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}],
                "substrate_setup":{"kind":"websocket+webrtc","sdp":private},
                "replacement_preparation":{"operation_record_id":"record","profile":profile}}),
        };
        let step = Step {
            record: "record",
            phase,
            attempt: "attempt",
            effect: "effect",
            owner: "target",
        };
        let live = json!({"intent":offer,"credential_id":"credential","device_id":"device"});
        let raw = step.protect(&objects, live.clone(), true).unwrap();
        assert!(!raw.contains("ice-pwd"));
        assert_eq!(raw, step.protect(&objects, live.clone(), false).unwrap());
        let saved: Value = serde_json::from_str(&raw).unwrap();
        let mut restored = saved.clone();
        let reference = step.open(&objects, &mut restored).unwrap();
        assert_eq!(live, restored);
        if let Some((last, seal)) = previous {
            assert_eq!(last, reference);
            assert_ne!(seal, saved[PROOF]);
        }
        previous = Some((reference.clone(), saved[PROOF].clone()));
        let promoted = destination(&c, "target", &offer).unwrap();
        assert_eq!(promoted["substrate_setup"]["sdp"], reference);
        assert!(promoted.get("replacement_preparation").is_none());
        assert!(!promoted.to_string().contains("ice-pwd"));
        for foreign in [
            Step {
                owner: "foreign",
                ..step
            },
            Step {
                attempt: "foreign",
                ..step
            },
            Step {
                effect: "foreign",
                ..step
            },
            Step {
                record: "foreign",
                ..step
            },
        ] {
            assert!(foreign.open(&objects, &mut saved.clone()).is_err());
        }
        let mut crossed = saved.clone();
        crossed["device_id"] = json!("other");
        assert!(step.open(&objects, &mut crossed).is_err());
        assert!(step.open(&objects, &mut live.clone()).is_err());
        assert_eq!(offer.offer["substrate_setup"]["sdp"], private);
    }
}
