//! A release obligation belongs to the exact attempted physical resource.
//! It survives a lost creation result, revocation and loss of its original
//! runtime. Only a proven non-submission or closure can release it.
use crate::{protected_sdp::Vault, Store};
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_RELEASE_CUSTODY},
    MovementTransaction,
};
use connect_protocol::{Error, Result};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::RwLock};

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Kind {
    Assistant,
    Initial,
    Replacement,
}
impl Kind {
    fn key(self, record: &str) -> String {
        let prefix = match self {
            Self::Assistant => "assistant",
            Self::Initial => "sip",
            Self::Replacement => "sip-replacement",
        };
        format!("{prefix}:{record}")
    }
}
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    kind: Kind,
    record: String,
    conversation: String,
    session: String,
    runtime: String,
    connection: String,
    generation: u64,
    attempt: String,
    effect: String,
    resource: String,
    tenant: i64,
    actor: i64,
    room: i64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    installation: String,
    seq: i64,
    at: i64,
    original: Option<(i64, [u8; 32])>,
    binding: Binding,
}
struct Release {
    binding: Binding,
    issued: i64,
    digest: [u8; 32],
    closed: bool,
}
#[derive(Default)]
pub(crate) struct Index(RwLock<BTreeMap<String, Release>>);
fn err<T>(_: T) -> Error {
    Error::storage()
}

impl Binding {
    // These are the original publisher's authorization predicates. Recovery
    // uses the sealed binding, never re-resolves an appearance after rejoin.
    fn capture(c: &Connection, kind: Kind, record: &str, closing: bool) -> Result<Self> {
        let sql=match kind {
            Kind::Assistant=>"SELECT d.conversation_id,d.session_id,p.runtime_epoch,p.connection_id,p.generation,
                    p.attempt_id,p.context_credential_id,p.endpoint_id,i.durable_tenant_k,i.durable_principal_k,v.conversation_k
                FROM native_assistant_providers p JOIN context_deliveries d ON d.id=p.delivery_id AND d.owner_id=p.owner_id
                JOIN identities i ON i.id=p.owner_id JOIN conversations v ON v.id=d.conversation_id AND v.tenant_id=i.tenant_id
                WHERE p.delivery_id=?1 AND p.creation_started=1
                AND ((?2=0 AND p.closed_at IS NULL AND p.rejected_at IS NULL AND p.provider_ref IS NULL)
                 OR (?2=1 AND ((p.rejected_at IS NOT NULL AND p.provider_ref IS NULL)
                 OR (p.closed_at IS NOT NULL AND p.provider_ref IS NOT NULL AND p.end_started=1 AND p.end_uncertain=0))))",
            Kind::Initial=>"SELECT o.conversation_id,o.session_id,n.attempt_runtime,o.connection_id,1,
                    n.attempt_id,e.id,n.sip_call_id,i.durable_tenant_k,i.durable_principal_k,v.conversation_k
                FROM initial_telephone_operations n JOIN operations o ON o.record_id=n.operation_record_id
                JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id
                JOIN conversations v ON v.id=o.conversation_id AND v.tenant_id=i.tenant_id
                JOIN external_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id
                    AND e.provider='sip-initial' AND e.provider_ref=n.sip_call_id AND e.idempotency_key=n.operation_record_id
                WHERE n.operation_record_id=?1 AND n.signaling_started=1
                AND ((?2=0 AND e.state='submitting') OR (?2=1 AND EXISTS(
                    SELECT 1 FROM external_operation_effects cleanup WHERE cleanup.id=o.record_id||'-cleanup'
                    AND cleanup.operation_record_id=o.record_id AND cleanup.provider='sip-initial'
                    AND cleanup.provider_ref=n.sip_call_id AND cleanup.state='confirmed' AND cleanup.compensates_effect_id=e.id)))",
            Kind::Replacement=>"SELECT o.conversation_id,o.session_id,n.runtime_epoch,n.candidate_connection_id,n.generation,
                    s.attempt_id,s.effect_id,e.correlation_key,i.durable_tenant_k,i.durable_principal_k,v.conversation_k
                FROM native_replacements n JOIN operations o ON o.record_id=n.operation_record_id
                JOIN native_replacement_steps s ON s.operation_record_id=n.operation_record_id AND s.phase='start' AND s.started=1
                JOIN operation_effects e ON e.id=s.effect_id AND e.operation_record_id=o.record_id AND e.provider='native-replacement-start'
                JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id
                JOIN conversations v ON v.id=o.conversation_id AND v.tenant_id=i.tenant_id
                WHERE n.operation_record_id=?1 AND ((?2=0 AND e.state='submitting') OR
                    (?2=1 AND e.state='confirmed' AND json_extract(s.observation_json,'$.call_reference.kind')='sip.call-id'
                    AND json_extract(s.observation_json,'$.call_reference.value')=e.correlation_key AND EXISTS(
                      SELECT 1 FROM telephone_connection_lifetimes l JOIN telephone_replacement_resources r
                      ON r.operation_record_id=l.operation_record_id AND r.runtime_epoch=l.runtime_epoch
                      JOIN operation_effects a ON a.operation_record_id=r.operation_record_id AND a.id=r.effect_id
                      WHERE l.operation_record_id=n.operation_record_id AND l.runtime_epoch=n.runtime_epoch
                      AND l.connection_id=n.candidate_connection_id AND l.generation=n.generation AND l.retired=1
                      AND a.provider='telephone-replacement-resources' AND a.state='confirmed' AND a.correlation_key=e.correlation_key)))",
        };
        c.query_row(sql, params![record, closing], |r| {
            Ok(Self {
                kind,
                record: record.into(),
                conversation: r.get(0)?,
                session: r.get(1)?,
                runtime: r.get(2)?,
                connection: r.get(3)?,
                generation: r.get(4)?,
                attempt: r.get(5)?,
                effect: r.get(6)?,
                resource: r.get(7)?,
                tenant: r.get(8)?,
                actor: r.get(9)?,
                room: r.get(10)?,
            })
        })
        .map_err(err)
    }
}
impl Decision {
    fn key(&self) -> String {
        self.binding.kind.key(&self.binding.record)
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        let b = &self.binding;
        if self.installation.is_empty()
            || self.seq <= 0
            || self.at <= 0
            || b.generation == 0
            || b.tenant <= 0
            || b.room <= 0
            || b.actor <= 0
            || [
                &b.record,
                &b.conversation,
                &b.session,
                &b.runtime,
                &b.connection,
                &b.effect,
                &b.attempt,
                &b.resource,
            ]
            .iter()
            .any(|v| v.is_empty())
        {
            return Err(Error::storage());
        }
        let key = self.key();
        let version = if self.original.is_some() { 2 } else { 1 };
        Ok(Fact {
            tenant_k: b.tenant,
            actor_k: b.actor,
            conversation_k: Some(b.room),
            session_k: None,
            subject_kind: SUBJECT_RELEASE_CUSTODY,
            subject_k: session_address(b.tenant, b.actor, &key),
            revision: Some(version),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!(
                    "release_{}_{version}",
                    hex::encode(Sha256::digest(key.as_bytes()))
                ),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: vec![],
        })
    }
    fn next(&self, old: Option<&Release>, body: &[u8]) -> Result<Release> {
        match (self.original, old) {
            (None, None) => Ok(Release {
                binding: self.binding.clone(),
                issued: self.seq,
                digest: Sha256::digest(body).into(),
                closed: false,
            }),
            (Some((seq, digest)), Some(old))
                if old.binding == self.binding
                    && seq == old.issued
                    && digest == old.digest
                    && !old.closed
                    && seq < self.seq =>
            {
                Ok(Release {
                    binding: self.binding.clone(),
                    issued: seq,
                    digest,
                    closed: true,
                })
            }
            _ => Err(Error::storage()),
        }
    }
}
// A precommit refusal cannot have submitted anything. Retain the hold
// only from the moment a commit may have crossed the durability boundary.
struct OpenHold<'a> {
    store: &'a Store,
    session: Option<(&'a str, &'a str)>,
    key: String,
}
impl Drop for OpenHold<'_> {
    fn drop(&mut self) {
        if let Some((cid, sid)) = self.session.take() {
            let _ = self
                .store
                .retire_provider_release(cid, sid, std::mem::take(&mut self.key));
        }
    }
}

impl Store {
    pub fn check_release_custody(entry: &Entry) -> Result<()> {
        let f = &entry.fact;
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &f.phase
        else {
            return Err(Error::storage());
        };
        if entry.seq <= 0
            || f.body.len() <= 28
            || f.subject_kind != SUBJECT_RELEASE_CUSTODY
            || !f.deliveries.is_empty()
            || !mutation_id.starts_with("release_")
            || !matches!(f.revision, Some(1 | 2))
            || f.session_k.is_some()
            || f.conversation_k.is_none()
            || <[u8; 32]>::from(Sha256::digest(&f.body)) != *digest
        {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(crate) fn commit_provider_release(
        &self,
        tx: rusqlite::Transaction<'_>,
        kind: Kind,
        record: &str,
        opened: Option<(&str, &str)>,
        until: i64,
    ) -> Result<()> {
        let owner = self.require_runtime_owner()?;
        if let Some((cid, sid)) = opened {
            match kind {
                Kind::Assistant => self.hold_assistant_provider(cid, sid, record)?,
                Kind::Initial | Kind::Replacement => {
                    self.hold_telephone_provider(cid, sid, record, kind == Kind::Replacement)?
                }
            }
        }
        let closing = opened.is_none();
        let mut hold = OpenHold {
            store: self,
            session: opened,
            key: kind.key(record),
        };
        let Some(bound) = owner.session_writer.get() else {
            hold.session = None;
            return tx.commit().map_err(err);
        };
        let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
        let key = kind.key(record);
        let mut state = bound.releases.0.write().map_err(err)?;
        let old = state.get(&key);
        if closing && old.is_none() {
            // Legacy issued resources already own durable evidence.
            return tx.commit().map_err(err);
        }
        let binding = Binding::capture(&tx, kind, record, closing)?;
        if old.is_some_and(|v| v.closed && closing && v.binding == binding) {
            return tx.commit().map_err(err);
        }
        if closing != old.is_some()
            || binding.runtime != self.runtime_epoch()
            || opened
                .is_some_and(|(cid, sid)| cid != binding.conversation || sid != binding.session)
        {
            return Err(Error::forbidden());
        }
        let (installation, seq) = tx
            .query_row(
                "SELECT id,(SELECT coalesce(max(seq),0)+1 FROM durable_journal_facts)
            FROM installation WHERE singleton=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .map_err(err)?;
        let d = Decision {
            binding,
            installation,
            seq,
            at: crate::now(),
            original: old.map(|v| (v.issued, v.digest)),
        };
        let body = bound
            .sdp
            .seal_provider(serde_json::to_vec(&d).map_err(err)?)?;
        let next = d.next(old, &body)?;
        let fact = d.fact(body)?;
        let tx = MovementTransaction::new(tx);
        writer.append_application(&tx, &fact).map_err(err)?;
        if !owner.current() || crate::now() >= until {
            return Err(Error::forbidden());
        }
        hold.session = None;
        tx.commit().map_err(err)?;
        state.insert(key, next);
        Ok(())
    }
}
impl Index {
    pub(crate) fn recover(c: &Connection, vault: &Vault) -> Result<Self> {
        let mut state = BTreeMap::new();
        let mut after = 0;
        let mut installation = None;
        loop {
            let page = connect_durable::session_journal::release_custody_recovery(c, after)
                .map_err(err)?;
            if page.is_empty() {
                break;
            }
            for e in page {
                Store::check_release_custody(&e)?;
                if installation.is_none() {
                    installation = Some(
                        c.query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                            r.get::<_, String>(0)
                        })
                        .map_err(err)?,
                    );
                }
                let mut bytes = e.fact.body.clone();
                let d: Decision =
                    serde_json::from_slice(vault.open_provider(&mut bytes)?).map_err(err)?;
                if installation.as_ref() != Some(&d.installation)
                    || d.seq != e.seq
                    || d.fact(e.fact.body.clone())? != e.fact
                {
                    return Err(Error::storage());
                }
                let key = d.key();
                let next = d.next(state.get(&key), &e.fact.body)?;
                state.insert(key, next);
                after = e.seq;
            }
        }
        Ok(Index(RwLock::new(state)))
    }
    pub(super) fn merge(
        &self,
        pending: &mut std::collections::BTreeSet<(String, String, String)>,
        capacity: u64,
    ) -> Result<()> {
        let rows = self.0.read().map_err(err)?;
        for (cid, sid, key) in pending.iter() {
            if let Some(release) = rows.get(key) {
                if cid != &release.binding.conversation
                    || sid != &release.binding.session
                    || release.closed
                {
                    return Err(Error::storage());
                }
            }
        }
        for (key, release) in rows.iter().filter(|(_, v)| !v.closed) {
            let b = &release.binding;
            pending.insert((b.conversation.clone(), b.session.clone(), key.clone()));
            if pending.len() as u64 > capacity {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn issued() -> Decision {
        Decision {
            installation: "fixture".into(),
            seq: 7,
            at: 44,
            original: None,
            binding: Binding {
                kind: Kind::Initial,
                record: "invitation".into(),
                conversation: "room".into(),
                session: "session".into(),
                runtime: "host".into(),
                connection: "call".into(),
                generation: 1,
                attempt: "attempt".into(),
                effect: "invite".into(),
                resource: "sip-resource".into(),
                tenant: 1,
                actor: 2,
                room: 3,
            },
        }
    }
    #[test]
    fn release_replay_keeps_unconfirmed_attempt_and_refuses_crossed_cleanup() {
        let mut d = issued();
        let begin = d.next(None, b"private").unwrap();
        assert!(d.next(Some(&begin), b"new").is_err());
        let key = d.key();
        let index = Index::default();
        index.0.write().unwrap().insert(key.clone(), begin);
        let mut holds = std::collections::BTreeSet::new();
        index.merge(&mut holds, 1).unwrap();
        assert!(holds.contains(&("room".into(), "session".into(), key.clone())));
        let state = index.0.read().unwrap();
        let open = state.get(&key).unwrap();
        d.original = Some((open.issued, open.digest));
        d.seq += 1;
        d.binding.resource = "unrelated".into();
        assert!(d.next(Some(open), b"closed").is_err());
        d.binding.resource = open.binding.resource.clone();
        d.binding.generation += 1;
        assert!(d.next(Some(open), b"closed").is_err());
        d.binding.generation -= 1;
        let closed = d.next(Some(open), b"closed").unwrap();
        assert!(closed.closed);
        assert!(d.next(Some(&closed), b"repeated").is_err());
        drop(state);
        index.0.write().unwrap().insert(key, closed);
        let mut restored = std::collections::BTreeSet::new();
        index.merge(&mut restored, 1).unwrap();
        assert!(restored.is_empty());
    }
}
