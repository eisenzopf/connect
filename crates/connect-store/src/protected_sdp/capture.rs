//! Evidence required to reopen protected replacement objects. The custodian
//! is the issuer of the appearance, which may differ from the operation actor.
//! Runtime ownership and effect observations travel in the signed decision.
use super::*;
use crate::transitions::native_replacements::setup_memory::Step;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Lineage {
    pub(super) issuer: String,
    pub(super) source: String,
    pub(super) participant: String,
    pub(super) epoch: u64,
    pub(super) tenant: String,
    pub(super) generation: u64,
    pub(super) candidate: String,
    pub(super) runtime: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Capture {
    pub(crate) phase: String,
    pub(crate) attempt: String,
    pub(crate) effect: String,
    pub(crate) descriptor: String,
    pub(crate) observation: String,
    lineage: Lineage,
}
impl Capture {
    pub(crate) fn prepare(
        lineage: Lineage,
        phase: &str,
        step: &Step,
        descriptor: String,
    ) -> Result<Self> {
        let observation = step.observation.clone().ok_or_else(Error::storage)?;
        if step.unknown
            || observation.len() > 32768
            || serde_json::from_str::<Value>(&observation).is_err()
        {
            return Err(Error::storage());
        }
        Ok(Self {
            phase: phase.into(),
            attempt: step.attempt.clone(),
            effect: step.effect.clone(),
            descriptor,
            observation,
            lineage,
        })
    }
    pub(super) fn scope(
        &self,
        c: &Connection,
        record: &str,
        connection: &str,
        reference: &str,
    ) -> Result<Value> {
        let parsed: Value = serde_json::from_str(&self.descriptor).map_err(io)?;
        let intent: OfferIntent = serde_json::from_value(parsed["intent"].clone()).map_err(io)?;
        if intent.connection_id != connection
            || self.phase != "start"
            || intent.offer["substrate_setup"]["sdp"] != reference
            || intent.offer["replacement_preparation"]["operation_record_id"] != record
        {
            return Err(Error::storage());
        }
        // A surviving compatibility projection is evidence to check, never
        // authority to rebind an immutable object. No operation/effect rows
        // or current credentials are required during offline inventory.
        let l = &self.lineage;
        let mut expected = intent.offer;
        expected
            .as_object_mut()
            .ok_or_else(Error::storage)?
            .remove("replacement_preparation");
        let published:String=c.query_row("SELECT m.offer_json FROM main.connection_offers m
            JOIN main.connections n ON n.id=m.connection_id
            WHERE n.id=?1 AND n.replaces=?2 AND n.tenant_id=?3 AND n.identity_id=?4 AND n.session_id=?5
             AND n.participant_id=?6 AND n.membership_epoch=?7 AND n.endpoint_id=?8
             AND (n.generation=?9 OR (n.state='retired' AND n.generation>?9))
             AND (n.observed_runtime_id IS NULL OR n.observed_runtime_id=?10)
             AND m.runtime_connection_id=?11 AND m.operation_id=?12 AND m.credential_id=?13",
            rusqlite::params![connection,l.source,l.tenant,l.issuer,intent.session_id,l.participant,l.epoch,
                parsed["endpoint_id"].as_str().ok_or_else(Error::storage)?,l.generation,l.runtime,l.candidate,intent.operation_id,
                parsed["credential_id"].as_str().ok_or_else(Error::storage)?],
            |row|row.get(0)).map_err(io)?;
        if serde_json::from_str::<Value>(&published).map_err(io)? != expected {
            return Err(Error::storage());
        }
        Ok(offer_scope(
            &l.issuer,
            &intent.operation_id,
            &intent.conversation_id,
            &intent.session_id,
            connection,
        ))
    }
    pub(super) fn open(
        &self,
        v: &Vault,
        parents: &parent::Index,
        record: &str,
    ) -> Result<(String, String)> {
        let mut descriptor: Value = serde_json::from_str(&self.descriptor).map_err(io)?;
        let name = replacement::open(
            v,
            parents,
            record,
            &self.phase,
            &self.attempt,
            &self.effect,
            &self.lineage.issuer,
            &mut descriptor,
        )?;
        Ok((crate::provisioning::canonical_json(&descriptor)?, name))
    }
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Evidence {
    Confirmation {
        credential: String,
        runtime: String,
        plan: Value,
    },
    Media {
        captures: Vec<Capture>,
    },
}
impl Evidence {
    pub(super) fn inspect(
        &self,
        v: &Vault,
        parents: &parent::Index,
        record: &str,
        digest: &str,
        purpose: parent::Purpose,
        objects: &[parent::Object],
    ) -> Result<BTreeSet<String>> {
        let mut names = BTreeSet::new();
        match (purpose, self) {
            (
                parent::Purpose::Confirmation,
                Self::Confirmation {
                    credential,
                    runtime,
                    plan,
                },
            ) => {
                let binding = policy::Binding {
                    record,
                    credential,
                    digest,
                    runtime,
                };
                names.insert(
                    binding
                        .verify_with(v, parents, plan)?
                        .ok_or_else(Error::storage)?,
                );
            }
            (parent::Purpose::Setup | parent::Purpose::Uncertain, Self::Media { captures }) => {
                if captures.is_empty() || captures.len() > 2 {
                    return Err(Error::storage());
                }
                let mut phases = BTreeSet::new();
                let mut attempts = BTreeSet::new();
                let mut effects = BTreeSet::new();
                for capture in captures {
                    if capture.lineage != captures[0].lineage
                        || !phases.insert(&capture.phase)
                        || !attempts.insert(&capture.attempt)
                        || !effects.insert(&capture.effect)
                        || capture.attempt.is_empty()
                        || capture.effect.is_empty()
                        || serde_json::from_str::<Value>(&capture.observation).is_err()
                    {
                        return Err(Error::storage());
                    }
                    names.insert(capture.open(v, parents, record)?.1);
                }
            }
            _ => return Err(Error::storage()),
        }
        let expected = names
            .iter()
            .map(|n| parent::Object::new(v, n.clone()).map(|o| o.commitment))
            .collect::<Result<BTreeSet<_>>>()?;
        if !expected.iter().eq(objects.iter().map(|o| &o.commitment)) {
            return Err(Error::storage());
        }
        Ok(names)
    }
}

pub(crate) fn step(c: &Connection, record: &str, phase: &str) -> Result<Option<Step>> {
    if !matches!(phase, "start" | "allocate") {
        return Ok(None);
    }
    let Some(v) = crate::authority_facts::active_owner(c)
        .and_then(|o| Some(o.session_writer.get()?.sdp.clone()))
    else {
        return Ok(None);
    };
    crate::authority_facts::used_process_state();
    let Some(capture) = v.parents.capture(record, phase)? else {
        return Ok(None);
    };
    let expected = capture.open(&v, &v.parents, record)?.0;
    Ok(Some(Step {
        attempt: capture.attempt,
        effect: capture.effect,
        expected,
        observation: Some(capture.observation),
        unknown: false,
    }))
}
pub(crate) fn effects(c: &Connection, record: &str) -> Result<Vec<(String, String)>> {
    let Some(v) = crate::authority_facts::active_owner(c)
        .and_then(|o| Some(o.session_writer.get()?.sdp.clone()))
    else {
        return Ok(Vec::new());
    };
    crate::authority_facts::used_process_state();
    let mut ids = Vec::new();
    for phase in ["allocate", "start"] {
        if let Some(s) = v.parents.capture(record, phase)? {
            ids.push((s.effect, format!("native-replacement-{phase}")));
        }
    }
    Ok(ids)
}
// These two pre-journal Store triggers run inside the sealed switch-over.
// The current transaction can see its own staged, verified descriptor.
// Neither concurrent readers nor a failed transaction can observe it.
// Never allow this hook to open a description or expose a raw SDP.
thread_local! {
    static WRITING: std::cell::RefCell<Option<Staged>>=const{std::cell::RefCell::new(None)};
}
struct Staged {
    vault: std::sync::Weak<Vault>,
    record: String,
    entries: Vec<Capture>,
}
pub(crate) struct Projection(std::marker::PhantomData<std::rc::Rc<()>>);
impl Projection {
    pub(super) fn enter(v: &Arc<Vault>, record: &str, captures: &[Capture]) -> Result<Self> {
        WRITING.with(|cell| {
            let mut slot = cell.try_borrow_mut().map_err(io)?;
            if slot.is_some() {
                return Err(Error::storage());
            }
            *slot = Some(Staged {
                vault: Arc::downgrade(v),
                record: record.into(),
                entries: captures.to_vec(),
            });
            Ok(Self(std::marker::PhantomData))
        })
    }
}
impl Drop for Projection {
    fn drop(&mut self) {
        WRITING.with(|cell| *cell.borrow_mut() = None);
    }
}
fn staged(v: &Arc<Vault>, record: &str, phase: &str) -> Option<String> {
    WRITING.with(|cell| {
        let slot = cell.try_borrow().ok()?;
        let held = slot.as_ref()?;
        if held.record != record || !Arc::ptr_eq(&held.vault.upgrade()?, v) {
            return None;
        }
        held.entries
            .iter()
            .find(|step| step.phase == phase)
            .map(|step| step.descriptor.clone())
    })
}

pub(crate) fn register(
    c: &Connection,
    owner: &std::sync::Weak<crate::InstallationOwnership>,
) -> Result<()> {
    let writer = owner.clone();
    c.create_scalar_function(
        "connect_scoped_capture_v161",
        2,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(host) = writer.upgrade() else {
                return Ok(None::<String>);
            };
            let Some(bound) = host.session_writer.get() else {
                return Ok(None);
            };
            let record: String = ctx.get(0)?;
            let phase: String = ctx.get(1)?;
            if !host.current() {
                return Err(rusqlite::Error::InvalidQuery);
            }
            if let Some(projected) = staged(&bound.sdp, &record, &phase) {
                return Ok(Some(projected));
            }
            let row = bound
                .sdp
                .parents
                .capture(&record, &phase)
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(row.map(|v| v.descriptor))
        },
    )
    .map_err(io)?;
    let owner = owner.clone();
    c.create_scalar_function(
        "connect_protected_start_v1",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |ctx| {
            let Some(owner) = owner.upgrade() else {
                return Ok(None::<String>);
            };
            let Some(bound) = owner.session_writer.get() else {
                return Ok(None);
            };
            let record: String = ctx.get(0)?;
            let row = bound
                .sdp
                .parents
                .capture(&record, "start")
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(row.map(|r| r.descriptor))
        },
    )
    .map_err(io)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    #[test]
    fn switch_projection_is_bound_to_installation_thread_and_phase_then_expires() {
        let make = |byte| {
            let ids = IdCodec::new(&[byte; 32]).unwrap();
            Arc::new(Vault::new(&ids, Storage::Memory(Default::default())).unwrap())
        };
        let v = make(4);
        let step = Capture {
            phase: "start".into(),
            attempt: "claim".into(),
            effect: "effect".into(),
            descriptor: "sealed".into(),
            observation: "{}".into(),
            lineage: Lineage {
                issuer: "issuer".into(),
                source: "old".into(),
                participant: "pid".into(),
                epoch: 1,
                tenant: "tenant".into(),
                generation: 2,
                candidate: "candidate".into(),
                runtime: "host".into(),
            },
        };
        let scope = Projection::enter(&v, "one", &[step]).unwrap();
        assert_eq!(staged(&v, "one", "start").as_deref(), Some("sealed"));
        assert!(staged(&v, "one", "allocate").is_none());
        assert!(staged(&v, "other", "start").is_none());
        assert!(staged(&make(5), "one", "start").is_none());
        std::thread::scope(|s| {
            s.spawn(|| assert!(staged(&v, "one", "start").is_none()))
                .join()
                .unwrap()
        });
        drop(scope);
        assert!(staged(&v, "one", "start").is_none());
    }
}
