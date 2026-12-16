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

    fn protect(
        &self,
        objects: &Vault,
        mut descriptor: Value,
        stage: bool,
    ) -> Result<(String, parent::Object)> {
        let mut intent: OfferIntent =
            serde_json::from_value(descriptor["intent"].clone()).map_err(io)?;
        intent.normalize().map_err(io)?;
        if descriptor.get(PROOF).is_some() {
            return Err(Error::storage());
        }
        let scope = self.scope(&intent)?;
        let slot = descriptor.pointer_mut(SLOT).ok_or_else(Error::storage)?;
        let text = slot.as_str().ok_or_else(Error::storage)?;
        let object = if stage {
            parent::Object::stage(objects, &scope, text)?
        } else {
            // A read or strict plan check can never repair a missing object.
            let name = objects.reference(&scope, text.as_bytes())?;
            if objects.read(&scope, &name)? != text {
                return Err(Error::storage());
            }
            parent::Object::new(objects, name)?
        };
        *slot = Value::String(object.commitment.clone());
        descriptor[PROOF] = Value::String(self.proof(objects, &descriptor)?);
        Ok((crate::provisioning::canonical_json(&descriptor)?, object))
    }

    fn open(
        &self,
        objects: &Vault,
        parents: &parent::Index,
        descriptor: &mut Value,
    ) -> Result<String> {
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
        let (plain, name) =
            parents.read(objects, &scope, slot.as_str().ok_or_else(Error::storage)?)?;
        *slot = Value::String(plain);
        Ok(name)
    }
}

// Tie a replacement to the original connection owner. A manager may
// authorize a move for another participant and is not the SDP issuer.
pub(super) fn open(
    v: &Vault,
    parents: &parent::Index,
    record: &str,
    phase: &str,
    attempt: &str,
    effect: &str,
    owner: &str,
    descriptor: &mut Value,
) -> Result<String> {
    Step {
        record,
        phase,
        attempt,
        effect,
        owner,
    }
    .open(v, parents, descriptor)
}

fn lineage(c: &Connection, record: &str, descriptor: &Value) -> Result<capture::Lineage> {
    let intent: OfferIntent = serde_json::from_value(descriptor["intent"].clone()).map_err(io)?;
    let credential = descriptor["credential_id"]
        .as_str()
        .ok_or_else(Error::storage)?;
    let issuer = crate::identity::grants::owner(c, credential)?.ok_or_else(Error::storage)?;
    let binding="SELECT source.id,source.participant_id,source.membership_epoch,source.tenant_id,
        n.generation,n.candidate_runtime_id,n.runtime_epoch
        FROM operations o JOIN native_replacements n ON n.operation_record_id=o.record_id
        JOIN current_native_connections source ON source.id=o.connection_id
          AND source.session_id=o.session_id AND source.tenant_id=o.tenant_id
        WHERE o.record_id=?1 AND o.command_type='connection.replace' AND source.identity_id=?2
          AND o.operation_id=?3 AND o.conversation_id=?4 AND o.session_id=?5 AND n.candidate_connection_id=?6";
    let legacy;
    let sql = if crate::authority_facts::active_owner(c).is_some() {
        binding
    } else {
        legacy = binding.replace("current_native_connections", "main.connections");
        &legacy
    };
    c.query_row(
        sql,
        params![
            record,
            issuer,
            intent.operation_id,
            intent.conversation_id,
            intent.session_id,
            intent.connection_id
        ],
        |r| {
            Ok(capture::Lineage {
                issuer: issuer.clone(),
                source: r.get(0)?,
                participant: r.get(1)?,
                epoch: r.get(2)?,
                tenant: r.get(3)?,
                generation: r.get(4)?,
                candidate: r.get(5)?,
                runtime: r.get(6)?,
            })
        },
    )
    .map_err(io)
}
fn owner(c: &Connection, record: &str, descriptor: &Value) -> Result<String> {
    lineage(c, record, descriptor).map(|l| l.issuer)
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
    protected(c, record, phase, attempt, effect, original, stage).map(|x| x.0)
}
pub(crate) fn protected(
    c: &Connection,
    record: &str,
    phase: &str,
    attempt: &str,
    effect: &str,
    original: &str,
    stage: bool,
) -> Result<(String, Option<(parent::Object, capture::Lineage)>)> {
    if !matches!(phase, "allocate" | "start") {
        return Ok((original.into(), None));
    }
    let descriptor: Value = serde_json::from_str(original).map_err(io)?;
    if descriptor.pointer(SLOT).is_none() {
        return Ok((original.into(), None));
    }
    let parent = lineage(c, record, &descriptor)?;
    Step {
        record,
        phase,
        attempt,
        effect,
        owner: &parent.issuer,
    }
    .protect(vault(c)?.as_ref(), descriptor, stage)
    .map(|(text, object)| (text, Some((object, parent))))
}

pub(super) fn inventory(
    c: &Connection,
    objects: Option<&Vault>,
    parents: &parent::Index,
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
        refs.insert(step.open(
            objects.ok_or_else(Error::storage)?,
            parents,
            &mut descriptor,
        )?);
    }
    Ok(())
}

/// Successor settlement receives a durable descriptor, never a new grant.
pub(crate) fn restore(c: &Connection, record: &str, raw: &str) -> Result<String> {
    let descriptor: Value = serde_json::from_str(raw).map_err(io)?;
    if let Some(objects) = crate::authority_facts::active_owner(c)
        .and_then(|o| Some(o.session_writer.get()?.sdp.clone()))
    {
        crate::authority_facts::used_process_state();
        if let Some(capture) = objects.parents.capture(record, "start")? {
            if capture.descriptor != raw {
                return Err(Error::storage());
            }
            return capture
                .open(&objects, &objects.parents, record)
                .map(|v| v.0);
        }
    }
    if descriptor.pointer(SLOT).is_some()
        || descriptor.get(PROOF).is_some()
        || descriptor["intent"]["offer"]["substrate"] == "websocket+webrtc"
    {
        return Err(Error::storage());
    }
    Ok(raw.into())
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
        let (raw, object) = step.protect(&objects, live.clone(), true).unwrap();
        objects.parents.enroll_for_test(&objects, &object).unwrap();
        assert!(!raw.contains("ice-pwd"));
        assert_eq!(raw, step.protect(&objects, live.clone(), false).unwrap().0);
        let saved: Value = serde_json::from_str(&raw).unwrap();
        // Staged bytes and a valid descriptor alone cannot prove the
        // physical step. A successor needs its signed captured observation.
        assert!(restore(&c, "record", &raw).is_err());
        let mut stripped = saved.clone();
        stripped.as_object_mut().unwrap().remove(PROOF);
        stripped["intent"]["offer"]
            .as_object_mut()
            .unwrap()
            .remove("substrate_setup");
        assert!(restore(&c, "record", &stripped.to_string()).is_err());
        let mut restored = saved.clone();
        let reference = step
            .open(&objects, &objects.parents, &mut restored)
            .unwrap();
        assert_eq!(live, restored);
        if let Some((last, seal)) = previous {
            assert_eq!(last, reference);
            assert_ne!(seal, saved[PROOF]);
        }
        previous = Some((reference.clone(), saved[PROOF].clone()));
        let promoted = destination(&c, "target", &offer).unwrap();
        assert_eq!(promoted["substrate_setup"]["sdp"], object.commitment);
        assert_ne!(promoted["substrate_setup"]["sdp"], reference);
        assert!(!raw.contains(&reference));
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
            assert!(foreign
                .open(&objects, &objects.parents, &mut saved.clone())
                .is_err());
        }
        let mut crossed = saved.clone();
        crossed["device_id"] = json!("other");
        assert!(step.open(&objects, &objects.parents, &mut crossed).is_err());
        assert!(step
            .open(&objects, &objects.parents, &mut live.clone())
            .is_err());
        assert_eq!(offer.offer["substrate_setup"]["sdp"], private);
    }
}
