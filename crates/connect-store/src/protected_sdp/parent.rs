//! The native parent only retains a keyed commitment. The object name,
//! its issuer and original digest live in a private journal envelope.
//! Staging a file cannot grant reads. Only a committed envelope can.
use super::*;
use connect_durable::{
    movement_ledger::session_address,
    session_journal::{Entry, Fact, Phase, SUBJECT_PROTECTED_PARENT},
    MovementTransaction,
};
use rusqlite::params;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, sync::RwLock};

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Object {
    pub(crate) commitment: String,
    name: String,
}
impl Object {
    pub(crate) fn ice_original(
        v: &Vault,
        scope: &Value,
        text: &str,
        direct: bool,
    ) -> Result<String> {
        if !direct {
            return Ok(Self::stage(v, scope, text)?.name);
        }
        // Direct native preparation acknowledged this object already. An
        // ICE update cannot manufacture a missing parent from its input.
        let proof = Self::new(v, v.reference(scope, text.as_bytes())?)?;
        if v.parents.read(v, scope, &proof.commitment)?.0 != text {
            return Err(Error::storage());
        }
        Ok(proof.name)
    }

    pub(super) fn new(vault: &Vault, name: String) -> Result<Self> {
        identifier(&name)?;
        let commitment = vault.reference(&json!(["protected-parent/v1"]), name.as_bytes())?;
        if name == commitment {
            return Err(Error::storage());
        }
        Ok(Self { commitment, name })
    }

    /// Staged ciphertext may only be created before first publication.
    /// A missing acknowledged object is a custody failure, even if an
    /// operator retries with an otherwise byte-identical description.
    pub(crate) fn stage(v: &Vault, scope: &Value, text: &str) -> Result<Self> {
        let proof = Self::new(v, v.reference(scope, text.as_bytes())?)?;
        let committed = v
            .parents
            .0
            .read()
            .map_err(io)?
            .contains_key(&proof.commitment);
        if committed {
            if v.parents.read(v, scope, &proof.commitment)?.0 != text {
                return Err(Error::storage());
            }
        } else if v.stage(scope, text)? != proof.name {
            return Err(Error::storage());
        }
        Ok(proof)
    }
}

#[derive(Default)]
pub(crate) struct Index(
    RwLock<BTreeMap<String, String>>,
    RwLock<BTreeMap<String, Vec<capture::Capture>>>,
    RwLock<BTreeSet<String>>,
);
impl Index {
    pub(super) fn capture(&self, record: &str, phase: &str) -> Result<Option<capture::Capture>> {
        Ok(self
            .1
            .read()
            .map_err(io)?
            .get(record)
            .and_then(|steps| steps.iter().find(|s| s.phase == phase))
            .cloned())
    }
    fn evidence(&self, record: &str, evidence: Option<capture::Evidence>) -> Result<()> {
        if let Some(capture::Evidence::Media { captures }) = evidence {
            if self
                .1
                .write()
                .map_err(io)?
                .insert(record.into(), captures)
                .is_some()
            {
                return Err(Error::storage());
            }
        }
        Ok(())
    }
    pub(super) fn retained(&self, refs: &mut BTreeSet<String>) -> Result<()> {
        refs.extend(self.2.read().map_err(io)?.iter().cloned());
        Ok(())
    }
    pub(crate) fn install(&self, v: &Vault, objects: &[Object]) -> Result<()> {
        let mut map = self.0.write().map_err(io)?;
        for o in objects {
            if Object::new(v, o.name.clone())? != *o
                || map.get(&o.commitment).is_some_and(|s| s != &o.name)
            {
                return Err(Error::storage());
            }
        }
        for o in objects {
            map.insert(o.commitment.clone(), o.name.clone());
        }
        Ok(())
    }
    pub(crate) fn read(
        &self,
        v: &Vault,
        scope: &Value,
        commitment: &str,
    ) -> Result<(String, String)> {
        identifier(commitment)?;
        let name = self
            .0
            .read()
            .map_err(io)?
            .get(commitment)
            .cloned()
            .ok_or_else(Error::storage)?;
        Ok((v.read(scope, &name)?, name))
    }
    #[cfg(test)]
    pub(super) fn enroll_for_test(&self, v: &Vault, object: &Object) -> Result<()> {
        self.install(v, std::slice::from_ref(object))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Purpose {
    Offer,
    Confirmation,
    Setup,
    Uncertain,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Decision {
    installation: String,
    sequence: i64,
    record: String,
    digest: String,
    purpose: Purpose,
    at: i64,
    tenant: i64,
    actor: i64,
    room: i64,
    objects: Vec<Object>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    evidence: Option<capture::Evidence>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    decision: Decision,
    tag: [u8; 32],
}
impl Decision {
    fn tag(&self, v: &Vault) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&("native-parent/v1", self)).map_err(io)?;
        hmac::sign(&v.refs, &bytes).as_ref().try_into().map_err(io)
    }
    fn fact(&self, body: Vec<u8>) -> Result<Fact> {
        if self.objects.is_empty()
            || self.objects.len() > 2
            || (self.purpose == Purpose::Offer) != self.evidence.is_none()
            || (!matches!(self.purpose, Purpose::Setup | Purpose::Uncertain)
                && self.objects.len() != 1)
            || self.installation.is_empty()
            || self.sequence <= 0
            || self.record.is_empty()
            || self.digest.len() != 64
            || self.at <= 0
            || self.tenant <= 0
            || self.actor <= 0
            || self.room <= 0
            || !self
                .objects
                .windows(2)
                .all(|p| p[0].commitment < p[1].commitment)
        {
            return Err(Error::storage());
        }
        for o in &self.objects {
            identifier(&o.name)?;
            identifier(&o.commitment)?;
            if o.name == o.commitment {
                return Err(Error::storage());
            }
        }
        let hash = Sha256::digest(serde_json::to_vec(&(&self.record, self.purpose)).map_err(io)?);
        Ok(Fact {
            subject_kind: SUBJECT_PROTECTED_PARENT,
            subject_k: session_address(self.tenant, self.actor, &self.record),
            tenant_k: self.tenant,
            actor_k: self.actor,
            conversation_k: Some(self.room),
            session_k: None,
            revision: Some(1),
            occurred_ms: self.at.checked_mul(1000).ok_or_else(Error::storage)?,
            phase: Phase::Immediate {
                mutation_id: format!("custody_{}", hex::encode(hash)),
                digest: Sha256::digest(&body).into(),
            },
            body,
            deliveries: Vec::new(),
        })
    }
    fn parent(
        c: &Connection,
        record: &str,
        purpose: Purpose,
    ) -> Result<(String, i64, i64, i64, String, Vec<String>)> {
        let (installation,tenant,actor,room,digest,command):(String,i64,i64,i64,String,String)=c.query_row(
            "SELECT (SELECT id FROM installation WHERE singleton=1),i.durable_tenant_k,i.durable_principal_k,v.conversation_k,o.digest,o.command_type
             FROM operations o JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id
             JOIN conversations v ON v.id=o.conversation_id AND v.tenant_id=o.tenant_id WHERE o.record_id=?1",
            [record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).map_err(io)?;
        let sql=match (purpose,command.as_str()){
            (Purpose::Offer,"connection.prepare")=>"SELECT json_extract(intent_json,'$.request.intent.offer.substrate_setup.sdp') FROM operations WHERE record_id=?1",
            (Purpose::Offer,"connection.offer")=>"SELECT json_extract(intent_json,'$.offer.substrate_setup.sdp') FROM operations WHERE record_id=?1",
            _=>return Err(Error::storage()),
        };
        let commitments = c
            .prepare_cached(sql)
            .map_err(io)?
            .query_map([record], |r| r.get(0))
            .map_err(io)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(io)?;
        Ok((installation, tenant, actor, room, digest, commitments))
    }
}

fn decode(entry: &Entry) -> Result<Envelope> {
    let env: Envelope = serde_json::from_slice(&entry.fact.body).map_err(io)?;
    if entry.seq != env.decision.sequence
        || env.decision.fact(entry.fact.body.clone())? != entry.fact
    {
        return Err(Error::storage());
    }
    Ok(env)
}
impl Store {
    pub fn check_protected_parent(entry: &Entry) -> Result<()> {
        decode(entry).map(|_| ())
    }
}

pub(crate) struct Pending {
    objects: Vec<Object>,
    vault: Arc<Vault>,
    pub(crate) fact: Fact,
    record: String,
    evidence: Option<capture::Evidence>,
}
impl Pending {
    pub(crate) fn prepare(
        c: &Connection,
        record: &str,
        purpose: Purpose,
        objects: Vec<Object>,
    ) -> Result<Option<Self>> {
        Self::with_capture(c, record, purpose, objects, Vec::new())
    }
    pub(crate) fn with_capture(
        c: &Connection,
        record: &str,
        purpose: Purpose,
        mut objects: Vec<Object>,
        captures: Vec<capture::Capture>,
    ) -> Result<Option<Self>> {
        if objects.is_empty() {
            return Ok(None);
        }
        let v = vault(c)?;
        objects.sort_by(|a, b| a.commitment.cmp(&b.commitment));
        objects.dedup();
        let (installation, tenant, actor, room, digest, evidence) = if !captures.is_empty()
            || purpose == Purpose::Confirmation
        {
            let (install, tenant, actor, room, digest, credential, runtime, plan, plan_digest):
                (String,i64,i64,i64,String,String,String,String,String) = c.query_row(
                "SELECT (SELECT id FROM installation WHERE singleton=1),i.durable_tenant_k,i.durable_principal_k,
                v.conversation_k,o.digest,n.credential_id,n.runtime_epoch,n.plan_json,n.plan_digest
                FROM operations o JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id
                JOIN conversations v ON v.id=o.conversation_id AND v.tenant_id=o.tenant_id
                JOIN native_replacements n ON n.operation_record_id=o.record_id AND n.original_digest=o.digest
                WHERE o.record_id=?1 AND o.command_type='connection.replace'",
                [record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?))).map_err(io)?;
            let evidence = if purpose == Purpose::Confirmation {
                let plan: Value = serde_json::from_str(&plan).map_err(io)?;
                if crate::transitions::digest(&plan)?.0 != plan_digest {
                    return Err(Error::storage());
                }
                capture::Evidence::Confirmation {
                    credential,
                    runtime,
                    plan,
                }
            } else {
                capture::Evidence::Media { captures }
            };
            let staging = Index::default();
            staging.install(&v, &objects)?;
            evidence.inspect(&v, &staging, record, &digest, purpose, &objects)?;
            (install, tenant, actor, room, digest, Some(evidence))
        } else {
            let (installation, tenant, actor, room, digest, expected) =
                Decision::parent(c, record, purpose)?;
            if !expected.iter().eq(objects.iter().map(|o| &o.commitment)) {
                return Err(Error::storage());
            }
            (installation, tenant, actor, room, digest, None)
        };
        // An accepted wire offer reuses the exact original preparation.
        // No second append or renewal of custody for this immutable object.
        if purpose == Purpose::Offer {
            let installed = v.parents.0.read().map_err(io)?;
            if objects
                .iter()
                .all(|o| installed.get(&o.commitment) == Some(&o.name))
            {
                return Ok(None);
            }
        }
        // Under the same immediate writer transaction, either this is
        // the only fact, or it follows the confirmed topology receipt.
        let high: i64 = c
            .query_row(
                "SELECT coalesce(max(seq),0) FROM durable_journal_facts",
                [],
                |r| r.get(0),
            )
            .map_err(io)?;
        let sequence = high
            .checked_add(if purpose == Purpose::Setup { 2 } else { 1 })
            .ok_or_else(Error::storage)?;
        let decision = Decision {
            installation,
            sequence,
            record: record.into(),
            purpose,
            at: crate::now(),
            objects,
            evidence,
            tenant,
            actor,
            room,
            digest,
        };
        let env = Envelope {
            tag: decision.tag(&v)?,
            decision,
        };
        let fact = env.decision.fact(serde_json::to_vec(&env).map_err(io)?)?;
        Ok(Some(Self {
            objects: env.decision.objects,
            record: record.into(),
            evidence: env.decision.evidence,
            vault: v,
            fact,
        }))
    }
    pub(crate) fn projection(&self) -> Result<capture::Projection> {
        let Some(capture::Evidence::Media { captures }) = &self.evidence else {
            return Err(Error::storage());
        };
        capture::Projection::enter(&self.vault, &self.record, captures)
    }
    pub(crate) fn publish(self) -> Result<()> {
        self.vault.parents.install(&self.vault, &self.objects)?;
        self.vault.parents.evidence(&self.record, self.evidence)
    }
}

pub(crate) fn offer(
    c: &Connection,
    owner: &str,
    intent: &OfferIntent,
    operation: &str,
) -> Result<Option<Pending>> {
    let Some(slot) = intent.offer.pointer("/substrate_setup/sdp") else {
        return Ok(None);
    };
    let scope = offer_scope(
        owner,
        &intent.operation_id,
        &intent.conversation_id,
        &intent.session_id,
        &intent.connection_id,
    );
    let objects = vault(c)?;
    let name = objects.reference(&scope, slot.as_str().ok_or_else(Error::storage)?.as_bytes())?;
    let object = Object::new(&objects, name)?;
    // Both successful and refused preparations retain their original in
    // the same preparation fact. Replaying the wire is never a new owner.
    if intent.operation_id != operation
        || objects
            .parents
            .read(&objects, &scope, &object.commitment)?
            .0
            != slot.as_str().ok_or_else(Error::storage)?
    {
        return Err(Error::storage());
    }
    Ok(None)
}

pub(crate) fn commit(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    pending: Option<Pending>,
    until: i64,
) -> Result<()> {
    let Some(pending) = pending else {
        return tx.commit().map_err(io);
    };
    let owner = store.require_runtime_owner()?;
    let bound = owner.session_writer.get().ok_or_else(Error::storage)?;
    let writer = bound.durable.upgrade().ok_or_else(Error::storage)?;
    if !Arc::ptr_eq(&bound.sdp, &pending.vault) {
        return Err(Error::storage());
    }
    let tx = MovementTransaction::new(tx);
    writer.append_application(&tx, &pending.fact).map_err(io)?;
    if !owner.current() || crate::now() >= until {
        return Err(Error::forbidden());
    }
    tx.commit().map_err(io)?;
    pending.publish()
}

/// Transient links for checking currently published offers during inventory.
/// The signed room and record are available before the membership fold and
/// on an offline copy without any connection-local projections.
#[derive(Default)]
pub(super) struct Publications(BTreeMap<String, (String, i64, Purpose)>);
impl Publications {
    pub(super) fn replacement_scope(
        &self,
        c: &Connection,
        parents: &Index,
        connection: &str,
        commitment: &str,
    ) -> Result<Option<Value>> {
        let Some((record, _, purpose)) = self.0.get(commitment) else {
            return Ok(None);
        };
        if *purpose == Purpose::Offer {
            return Ok(None);
        }
        let start = parents
            .capture(record, "start")?
            .ok_or_else(Error::storage)?;
        start.scope(c, record, connection, commitment).map(Some)
    }
    pub(super) fn scope(
        &self,
        c: &Connection,
        connection: &str,
        commitment: &str,
    ) -> Result<Value> {
        let (record, room, purpose) = self.0.get(commitment).ok_or_else(Error::storage)?;
        // A preparation records its participant in the immutable control
        // receipt. A replacement can be authorized by a manager, but its
        // offer must belong to the source appearance and exact start step.
        let query = match purpose {
            Purpose::Offer => "SELECT o.owner_id, o.conversation_id, o.session_id, m.operation_id
                FROM main.operations o JOIN main.conversations v ON v.id=o.conversation_id AND v.tenant_id=o.tenant_id
                JOIN main.operation_control_receipts r ON r.operation_record_id=o.record_id
                JOIN main.connections n ON n.id=o.connection_id AND n.tenant_id=o.tenant_id
                   AND n.identity_id=o.owner_id AND n.session_id=o.session_id
                   AND n.participant_id=r.actor_participant_id AND n.membership_epoch=r.actor_membership_epoch
                JOIN main.connection_offers m ON m.connection_id=n.id
                JOIN main.credentials k ON k.id=m.credential_id AND k.identity_id=n.identity_id
                WHERE o.record_id=?1 AND v.conversation_k=?2 AND n.id=?3
                  AND o.command_type='connection.prepare' AND o.state='completed'
                  AND json_extract(o.intent_json,'$.request.intent.operation_id')=m.operation_id
                  AND json_extract(o.intent_json,'$.request.intent.offer.substrate_setup.sdp')=?4",
            Purpose::Setup | Purpose::Uncertain => "SELECT n.identity_id, o.conversation_id, o.session_id, m.operation_id
                FROM main.operations o JOIN main.conversations v ON v.id=o.conversation_id AND v.tenant_id=o.tenant_id
                JOIN main.native_replacements r ON r.operation_record_id=o.record_id
                JOIN main.connections source ON source.id=o.connection_id AND source.session_id=o.session_id
                JOIN main.connections n ON n.id=r.candidate_connection_id AND n.replaces=source.id
                   AND n.tenant_id=o.tenant_id AND n.identity_id=source.identity_id AND n.session_id=o.session_id
                   AND n.participant_id=source.participant_id AND n.membership_epoch=source.membership_epoch
                JOIN main.connection_offers m ON m.connection_id=n.id AND m.operation_id=o.operation_id
                JOIN main.operation_effects e ON e.operation_record_id=o.record_id
                   AND e.provider='native-replacement-start' AND e.state='confirmed'
                WHERE o.record_id=?1 AND v.conversation_k=?2 AND n.id=?3
                  AND o.command_type='connection.replace'
                  AND json_extract(e.observation_json,'$.credential_id')=m.credential_id
                  AND json_extract(e.observation_json,'$.intent.offer.substrate_setup.sdp')=?4",
            Purpose::Confirmation => return Err(Error::storage()),
        };
        let (issuer, conversation, session, operation): (String, String, String, String) = c
            .prepare_cached(query)
            .map_err(io)?
            .query_row(params![record, room, connection, commitment], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .map_err(io)?;
        Ok(offer_scope(
            &issuer,
            &operation,
            &conversation,
            &session,
            connection,
        ))
    }
}

/// Rebuild from this snapshot alone. A live index must never satisfy a
/// missing or altered fact in a copied database.
pub(super) fn recover(c: &Connection, v: Option<&Vault>) -> Result<(Index, Publications)> {
    let index = Index::default();
    let mut publications = Publications::default();
    if !c.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='durable_journal_facts')",[],|r|r.get::<_,bool>(0)).map_err(io)?{
        return Ok((index, publications))
    }
    let mut q=c.prepare("SELECT seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,
        kind,format_version,occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body,
        EXISTS(SELECT 1 FROM durable_journal_deliveries d WHERE d.seq=f.seq)
        FROM durable_journal_facts f WHERE subject_kind=?1 ORDER BY seq").map_err(io)?;
    let mut rows = q.query([SUBJECT_PROTECTED_PARENT]).map_err(io)?;
    let mut originals = BTreeSet::new();
    while let Some(row) = rows.next().map_err(io)? {
        let v = v.ok_or_else(Error::storage)?;
        let entry = crate::session_signal::private_journal_entry(row)?;
        let env = decode(&entry)?;
        let d = env.decision;
        let Phase::Immediate { mutation_id, .. } = entry.fact.phase else {
            return Err(Error::storage());
        };
        if !originals.insert(mutation_id) || d.tag(v)? != env.tag {
            return Err(Error::storage());
        }
        if d.purpose == Purpose::Setup {
            let paired:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts f WHERE f.seq=?1 AND f.subject_kind=7
                AND f.tenant_k=?2 AND f.actor_k=?3 AND f.conversation_k=?4 AND f.kind=1 AND f.terminal=1
                AND json_extract(CAST(f.body AS TEXT),'$.effect.record')=?5 AND json_type(CAST(f.body AS TEXT),'$.effect.control') IS NULL)",
                params![d.sequence-1,d.tenant,d.actor,d.room,d.record],|r|r.get(0)).map_err(io)?;
            if !paired {
                return Err(Error::storage());
            }
        }
        index.install(v, &d.objects)?;
        if let Some(evidence) = d.evidence {
            let installation: String = c
                .query_row("SELECT id FROM installation WHERE singleton=1", [], |r| {
                    r.get(0)
                })
                .map_err(io)?;
            if d.installation != installation {
                return Err(Error::storage());
            }
            let names = evidence.inspect(v, &index, &d.record, &d.digest, d.purpose, &d.objects)?;
            index.2.write().map_err(io)?.extend(names);
            index.evidence(&d.record, Some(evidence))?;
        } else {
            let (installation, tenant, actor, room, digest, expected) =
                Decision::parent(c, &d.record, d.purpose)?;
            if (d.installation, d.tenant, d.actor, d.room, d.digest)
                != (installation, tenant, actor, room, digest)
                || !expected.iter().eq(d.objects.iter().map(|o| &o.commitment))
            {
                return Err(Error::storage());
            }
        }
        if d.purpose != Purpose::Confirmation {
            for object in &d.objects {
                if publications
                    .0
                    .insert(
                        object.commitment.clone(),
                        (d.record.clone(), d.room, d.purpose),
                    )
                    .is_some()
                {
                    return Err(Error::storage());
                }
            }
        }
    }
    Ok((index, publications))
}
impl Index {
    pub(super) fn finish(self, v: &Vault, refs: &BTreeSet<String>, install: bool) -> Result<()> {
        let map = self.0.into_inner().map_err(io)?;
        if map.values().any(|name| !refs.contains(name)) {
            return Err(Error::storage());
        }
        if install {
            *v.parents.0.write().map_err(io)? = map;
            *v.parents.1.write().map_err(io)? = self.1.into_inner().map_err(io)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn objects() -> Vault {
        Vault::new(
            &IdCodec::new(&[7; 32]).unwrap(),
            Storage::Memory(Default::default()),
        )
        .unwrap()
    }

    #[test]
    fn staged_parent_cannot_satisfy_a_read_or_repair_an_erased_acknowledged_object() {
        let v = objects();
        let scope = offer_scope("owner", "wire", "room", "session", "connection");
        let text = "v=0\r\na=ice-pwd:synthetic-parent\r\n";
        let o = Object::stage(&v, &scope, text).unwrap();
        assert_ne!(o.name, o.commitment);
        assert!(v.read(&scope, &o.commitment).is_err());
        assert!(v.parents.read(&v, &scope, &o.commitment).is_err());
        assert!(Object::ice_original(&v, &scope, text, true).is_err());
        v.parents.enroll_for_test(&v, &o).unwrap();
        assert_eq!(
            Object::ice_original(&v, &scope, text, true).unwrap(),
            o.name
        );
        assert_eq!(v.parents.read(&v, &scope, &o.commitment).unwrap().0, text);
        assert!(v
            .parents
            .read(
                &v,
                &offer_scope("other", "wire", "room", "session", "connection"),
                &o.commitment
            )
            .is_err());
        if let Storage::Memory(bytes) = &v.storage {
            bytes.lock().unwrap().remove(&o.name);
        }
        assert!(Object::stage(&v, &scope, text).is_err());
        assert!(Object::ice_original(&v, &scope, text, true).is_err());
        assert!(v.read(&scope, &o.name).is_err());
    }

    #[test]
    fn published_scope_uses_the_issued_appearance_and_the_actual_replacement_issuer() {
        let c = Connection::open_in_memory().unwrap();
        // Neither a durable participant row nor a live grant projection can
        // supply the address on an offline copy of a journal-owned room.
        c.execute_batch(r#"CREATE TABLE conversations(id,tenant_id,conversation_k INTEGER);
            INSERT INTO conversations VALUES('room','t',4);
            CREATE TABLE operations(record_id,owner_id,tenant_id,conversation_id,session_id,connection_id,operation_id,command_type,state,intent_json);
            INSERT INTO operations VALUES
              ('prepare','owner','t','room','s','old','private','connection.prepare','completed',
              '{"request":{"intent":{"operation_id":"wire","offer":{"substrate_setup":{"sdp":"initial"}}}}}'),
              ('replacement','manager','t','room','s','old','move','connection.replace','completed','{}');
            CREATE TABLE credentials(id,identity_id);
            INSERT INTO credentials VALUES('key','owner');
            CREATE TABLE operation_control_receipts(operation_record_id,actor_participant_id,actor_membership_epoch);
            INSERT INTO operation_control_receipts VALUES('prepare','p',3);
            CREATE TABLE connections(id,tenant_id,identity_id,session_id,participant_id,membership_epoch,replaces);
            INSERT INTO connections VALUES ('old','t','owner','s','p',3,NULL),('new','t','owner','s','p',3,'old');
            CREATE TABLE connection_offers(connection_id,operation_id,credential_id);
            INSERT INTO connection_offers VALUES('old','wire','key'),('new','move','key');
            CREATE TABLE native_replacements(operation_record_id,candidate_connection_id);
            INSERT INTO native_replacements VALUES('replacement','new');
            CREATE TABLE operation_effects(operation_record_id,provider,state,observation_json);
            INSERT INTO operation_effects VALUES('replacement','native-replacement-start','confirmed',
              '{"credential_id":"key","intent":{"offer":{"substrate_setup":{"sdp":"published"}}}}');"#).unwrap();
        let mut links = Publications::default();
        links
            .0
            .insert("initial".into(), ("prepare".into(), 4, Purpose::Offer));
        links.0.insert(
            "published".into(),
            ("replacement".into(), 4, Purpose::Setup),
        );
        let initial = || links.scope(&c, "old", "initial");
        let successor = || links.scope(&c, "new", "published");
        assert_eq!(
            initial().unwrap(),
            offer_scope("owner", "wire", "room", "s", "old")
        );
        assert_eq!(
            successor().unwrap(),
            offer_scope("owner", "move", "room", "s", "new")
        );
        assert!(links.scope(&c, "old", "published").is_err());
        assert!(links.scope(&c, "new", "initial").is_err());
        c.execute(
            "UPDATE connections SET membership_epoch=4 WHERE id='old'",
            [],
        )
        .unwrap();
        assert!(initial().is_err());
        assert!(successor().is_err());
        c.execute(
            "UPDATE connections SET membership_epoch=3 WHERE id='old'",
            [],
        )
        .unwrap();
        c.execute("UPDATE operation_effects SET state='unknown'", [])
            .unwrap();
        assert!(successor().is_err());
        c.execute("UPDATE conversations SET conversation_k=5", [])
            .unwrap();
        assert!(initial().is_err());
    }

    #[test]
    fn snapshot_requires_its_own_sealed_parent_and_exact_issuer_sequence_and_commitment() {
        let v = objects();
        let scope = offer_scope("owner", "wire", "room", "session", "connection");
        let text = "v=0\r\na=ice-pwd:synthetic-parent\r\n";
        let o = Object::stage(&v, &scope, text).unwrap();
        v.parents.enroll_for_test(&v, &o).unwrap();
        let d = Decision {
            record: "parent".into(),
            installation: "installation".into(),
            sequence: 1,
            tenant: 2,
            actor: 3,
            room: 4,
            at: 123,
            digest: "d".repeat(64),
            purpose: Purpose::Offer,
            objects: vec![o.clone()],
            evidence: None,
        };
        let env = Envelope {
            tag: d.tag(&v).unwrap(),
            decision: d,
        };
        let fact = env
            .decision
            .fact(serde_json::to_vec(&env).unwrap())
            .unwrap();
        let Phase::Immediate {
            mutation_id,
            digest,
        } = &fact.phase
        else {
            panic!()
        };
        assert!(!String::from_utf8_lossy(&fact.body).contains("ice-pwd"));
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch("CREATE TABLE installation(singleton,id);
            INSERT INTO installation VALUES(1,'installation');
            CREATE TABLE operations(record_id,tenant_id,owner_id,conversation_id,digest,command_type,intent_json);
            CREATE TABLE identities(tenant_id,id,durable_tenant_k,durable_principal_k);
            INSERT INTO identities VALUES('tenant','owner',2,3);
            CREATE TABLE conversations(tenant_id,id,conversation_k);
            INSERT INTO conversations VALUES('tenant','room',4);
            CREATE TABLE durable_journal_facts(seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,revision,kind,format_version,
                occurred_ms,actor_k,mutation_id,digest,original_seq,attempt_seq,terminal,body);
            CREATE TABLE durable_journal_deliveries(seq);").unwrap();
        c.execute("INSERT INTO operations VALUES('parent','tenant','owner','room',?1,'connection.offer',?2)",
            params![env.decision.digest,json!({"offer":{"substrate_setup":{"sdp":o.commitment}}}).to_string()]).unwrap();
        assert!(recover(&c, Some(&v))
            .unwrap()
            .0
            .read(&v, &scope, &o.commitment)
            .is_err());
        c.execute("INSERT INTO durable_journal_facts VALUES(1,2,4,NULL,38,?1,1,1,1,123000,3,?2,?3,1,NULL,1,?4)",
            params![fact.subject_k,mutation_id,digest.as_slice(),fact.body]).unwrap();
        let (replay, _) = recover(&c, Some(&v)).unwrap();
        assert_eq!(replay.read(&v, &scope, &o.commitment).unwrap().0, text);
        assert!(recover(&c, None).is_err());
        for sql in [
            "UPDATE installation SET id='other'",
            "UPDATE identities SET durable_principal_k=5",
            "UPDATE operations SET intent_json='{}'",
            "INSERT INTO durable_journal_deliveries VALUES(1)",
            "UPDATE durable_journal_facts SET seq=2, original_seq=2",
            "UPDATE durable_journal_facts SET body=zeroblob(100)",
        ] {
            c.execute_batch("SAVEPOINT x").unwrap();
            c.execute_batch(sql).unwrap();
            assert!(recover(&c, Some(&v)).is_err());
            c.execute_batch("ROLLBACK TO x; RELEASE x").unwrap();
        }
    }
}
