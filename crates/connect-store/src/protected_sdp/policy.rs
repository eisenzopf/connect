//! Private replacement confirmations. The encrypted object binds the
//! configured route, proposal, operation and original physical owner.
use super::*;
use crate::{ReplacementConfirmation, TelephoneReplacementPolicy};

#[derive(Clone, Copy)]
pub(crate) struct Binding<'a> {
    pub record: &'a str,
    pub credential: &'a str,
    pub digest: &'a str,
    pub runtime: &'a str,
}
impl Binding<'_> {
    fn scope(&self, plan: &Value) -> Result<Value> {
        if plan["operation_id"] != self.record
            || plan["expected_preparation"]["operation_id"] != self.record
        {
            return Err(Error::storage());
        }
        let mut public = plan.clone();
        let map = public.as_object_mut().ok_or_else(Error::storage)?;
        map.remove("confirmation");
        map.remove("telephone_policy");
        Ok(json!([
            "replacement-policy/v1",
            self.record,
            self.credential,
            self.digest,
            self.runtime,
            public
        ]))
    }

    pub(crate) fn protect(
        &self,
        c: &Connection,
        plan: &mut Value,
        stage: bool,
    ) -> Result<Option<parent::Object>> {
        if plan["confirmation"]["type"] == "media-only" && plan.get("telephone_policy").is_none() {
            return Ok(None);
        }
        self.protect_with(vault(c)?.as_ref(), plan, stage)
    }
    fn protect_with(
        &self,
        objects: &Vault,
        plan: &mut Value,
        stage: bool,
    ) -> Result<Option<parent::Object>> {
        let context = self.scope(plan)?;
        let raw = crate::provisioning::canonical_json(&json!({
            "confirmation":plan["confirmation"],"policy":plan["telephone_policy"],"route":plan["telephone_route"],
        }))?;
        let object = if stage {
            parent::Object::stage(objects, &context, &raw)?
        } else {
            // Derive a comparison only. A different retry has no object
            // and must conflict before the original is dereferenced.
            parent::Object::new(objects, objects.reference(&context, raw.as_bytes())?)?
        };
        let reference = &object.commitment;
        plan["confirmation"] = json!({"type":"answered-dtmf","reference":reference});
        if plan.get("telephone_policy").is_some() {
            plan["telephone_policy"] = json!({"reference":reference});
        }
        Ok(Some(object))
    }
    pub(crate) fn verify(&self, objects: &Vault, plan: &Value) -> Result<Option<String>> {
        self.verify_with(objects, &objects.parents, plan)
    }
    pub(super) fn verify_with(
        &self,
        objects: &Vault,
        parents: &parent::Index,
        plan: &Value,
    ) -> Result<Option<String>> {
        if plan["confirmation"] == json!({"type":"media-only"})
            && plan.get("telephone_policy").is_none()
            && plan.get("telephone_route").is_none()
        {
            return Ok(None);
        }
        let reference = plan["confirmation"]["reference"]
            .as_str()
            .ok_or_else(Error::storage)?;
        if plan["confirmation"] != json!({"type":"answered-dtmf","reference":reference}) {
            return Err(Error::storage());
        }
        let (raw, name) = parents.read(objects, &self.scope(plan)?, reference)?;
        let bound: Value = serde_json::from_str(&raw).map_err(io)?;
        let confirmation: ReplacementConfirmation =
            serde_json::from_value(bound["confirmation"].clone()).map_err(io)?;
        let ReplacementConfirmation::AnsweredDtmf { digits } = confirmation else {
            return Err(Error::storage());
        };
        if bound["route"] != plan["telephone_route"] {
            return Err(Error::storage());
        }
        if plan.get("telephone_route").is_some() {
            let policy: TelephoneReplacementPolicy =
                serde_json::from_value(bound["policy"].clone()).map_err(io)?;
            policy.validate().map_err(io)?;
            if policy.confirmation_digits != digits
                || policy.timeout_seconds as u64
                    != plan["timeout_seconds"]
                        .as_u64()
                        .ok_or_else(Error::storage)?
                || policy.route_reference
                    != bound["route"]["route_reference"]
                        .as_str()
                        .ok_or_else(Error::storage)?
                || plan["telephone_policy"] != json!({"reference":reference})
            {
                return Err(Error::storage());
            }
        } else if plan.get("telephone_policy").is_some() || !bound["policy"].is_null() {
            return Err(Error::storage());
        }
        Ok(Some(name))
    }
}

pub(super) fn inventory(
    c: &Connection,
    objects: Option<&Vault>,
    parents: &parent::Index,
    refs: &mut std::collections::BTreeSet<String>,
) -> Result<()> {
    let mut q=c.prepare("SELECT n.operation_record_id,n.credential_id,n.original_digest,n.runtime_epoch,n.plan_json,n.plan_digest
        FROM native_replacements n WHERE json_type(n.plan_json,'$.telephone_policy') IS NOT NULL
          OR json_type(n.plan_json,'$.telephone_route') IS NOT NULL
          OR json_extract(n.plan_json,'$.confirmation.type') IS NOT 'media-only'").map_err(io)?;
    let mut rows = q.query([]).map_err(io)?;
    while let Some(row) = rows.next().map_err(io)? {
        let value = |i: usize| row.get::<_, String>(i).map_err(io);
        let binding = Binding {
            record: &value(0)?,
            credential: &value(1)?,
            digest: &value(2)?,
            runtime: &value(3)?,
        };
        let plan: Value = serde_json::from_str(&value(4)?).map_err(io)?;
        if crate::transitions::digest(&plan)?.0 != value(5)? {
            return Err(Error::storage());
        }
        let name = binding
            .verify_with(objects.ok_or_else(Error::storage)?, parents, &plan)?
            .ok_or_else(Error::storage)?;
        refs.insert(name);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn protected_confirmation_rejects_crossed_route_operation_and_dangling_reference() {
        let objects = Vault::new(
            &IdCodec::new(&[5; 32]).unwrap(),
            Storage::Memory(Default::default()),
        )
        .unwrap();
        let binding = Binding {
            record: "original",
            credential: "issuer",
            digest: "original_digest",
            runtime: "first",
        };
        let mut plan = json!({"operation_id":"original","expected_preparation":{"operation_id":"original"},
            "telephone_policy":{"route_reference":"gateway","sip_authority":"carrier.example:5060","confirmation_digits":"74#","timeout_seconds":30},
            "telephone_route":{"route_reference":"gateway"},"confirmation":{"type":"answered-dtmf","digits":"74#"},"timeout_seconds":30});
        let pending = binding
            .protect_with(&objects, &mut plan, true)
            .unwrap()
            .unwrap();
        assert!(binding.verify(&objects, &plan).is_err());
        objects.parents.enroll_for_test(&objects, &pending).unwrap();
        assert!(!plan.to_string().contains("74#"));
        let reference = binding.verify(&objects, &plan).unwrap().unwrap();
        let crossed = Binding {
            runtime: "other",
            ..binding
        };
        assert!(crossed.verify(&objects, &plan).is_err());
        let mut route = plan.clone();
        route["telephone_route"]["route_reference"] = json!("other");
        assert!(binding.verify(&objects, &route).is_err());
        if let Storage::Memory(bytes) = &objects.storage {
            bytes.lock().unwrap().remove(&reference);
        }
        assert!(binding.verify(&objects, &plan).is_err());
    }
}
