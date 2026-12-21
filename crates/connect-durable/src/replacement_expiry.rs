//! A retired replacement may outlive its source device. Preserve just the
//! names needed to authorize disclosure under today's grants. A v1 record
//! reserves its logical ID but cannot prove an audience.
use crate::{
    originals::Name, worker::Undo, Command, Error, OpKey, OperationAuthority, OperationSource,
    PrincipalKey, ReplacementAuthority, Result,
};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

/// Scope for a fresh read grant. Carries no dispatch or media capability.
pub struct ExpiredReplacement {
    pub op: OpKey,
    pub digest: [u8; 32],
    pub source: OperationSource,
}

#[derive(Clone)]
pub(crate) enum Witness {
    Unbound,
    Device(Arc<crate::device_ledger::Expired>),
    Scoped(Arc<ExpiredReplacement>),
}

// No lock or map on installations that have never retired a replacement.
pub(crate) struct Index {
    signer: Hmac<Sha256>,
    retired: OnceLock<RwLock<Snapshot>>,
}

#[derive(Default)]
struct Snapshot {
    suspended: bool,
    entries: HashMap<Name, Witness>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Scope {
    conversation: String,
    session: String,
    source: String,
    retained: String,
    candidate: Option<String>,
    participant: String,
    epoch: u64,
    initiator: String,
    retained_owner: String,
}

impl Scope {
    fn source(self) -> Result<OperationSource> {
        let source = OperationSource {
            conversation_id: self.conversation,
            session_id: self.session,
            connection_id: Some(self.source.clone()),
            expected_revision: None,
            authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
                private_consultation: None,
                transport: None,
                actor_participant_id: self.participant,
                actor_epoch: self.epoch,
                initiator_identity: self.initiator,
                retained_identity: self.retained_owner,
                source_connection_id: self.source,
                retained_connection_id: self.retained,
                candidate_connection_id: self.candidate,
                video: None,
            })),
        };
        source.bound_bytes(Command::ConnectionReplace)?;
        Ok(source)
    }
}

const INVALID: Error = Error::Invalid("replacement expiry witness");

pub(crate) fn command(body: &[u8]) -> Result<Command> {
    match body {
        [1, code] => Command::from_code(i64::from(*code)),
        [2, code, ..]
            if body.len() > 34 && i64::from(*code) == Command::ConnectionReplace.code() =>
        {
            Ok(Command::ConnectionReplace)
        }
        _ => Err(INVALID),
    }
}

impl Index {
    pub(crate) fn new(secret: &[u8; 32], installation: &[u8; 16]) -> Result<Self> {
        let mut signer = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| INVALID)?;
        signer.update(b"connect:replacement:expiry:v2\0");
        signer.update(installation);
        Ok(Self {
            signer,
            retired: OnceLock::new(),
        })
    }

    fn mac(&self, name: Name, op: i64, digest: &[u8; 32], body: &[u8]) -> Hmac<Sha256> {
        let mut signer = self.signer.clone();
        signer.update(&name.0);
        signer.update(&op.to_be_bytes());
        signer.update(digest);
        signer.update(body);
        signer
    }

    /// The DELETE's RETURNING material is from the same row as the digest.
    /// Never copy the private outcome, media reservation or capabilities.
    pub(crate) fn body(
        &self,
        row: &rusqlite::Row<'_>,
        command: Command,
        id: &[u8],
    ) -> Result<Vec<u8>> {
        let code = u8::try_from(command.code()).map_err(|_| INVALID)?;
        let Some(bytes) = row
            .get_ref(7)
            .map_err(crate::check::storage)?
            .as_str_or_null()
            .map_err(|_| INVALID)?
        else {
            return Ok(vec![1, code]);
        };
        if command != Command::ConnectionReplace {
            return Err(INVALID);
        }
        // Decode the projected fields before signing. Only the canonical
        // Rust encoding is accepted by restore and replay.
        let scope: Scope = serde_json::from_str(bytes).map_err(|_| INVALID)?;
        let mut body = vec![2, code];
        serde_json::to_writer(&mut body, &scope).map_err(|_| INVALID)?;
        let name = Name::new(
            row.get(0).map_err(crate::check::storage)?,
            row.get(1).map_err(crate::check::storage)?,
            id,
        );
        let tag = self
            .mac(
                name,
                row.get(5).map_err(crate::check::storage)?,
                &row.get(3).map_err(crate::check::storage)?,
                &body,
            )
            .finalize()
            .into_bytes();
        body.extend_from_slice(&tag);
        Ok(body)
    }

    pub(crate) fn verify(
        &self,
        name: Name,
        op: i64,
        digest: [u8; 32],
        body: &[u8],
    ) -> Result<Option<Witness>> {
        if command(body)? != Command::ConnectionReplace {
            return Ok(None);
        }
        if body[0] == 1 {
            return Ok(Some(Witness::Unbound));
        }
        let (signed, tag) = body.split_at(body.len() - 32);
        self.mac(name, op, &digest, signed)
            .verify_slice(tag)
            .map_err(|_| INVALID)?;
        let bytes = &signed[2..];
        let scope: Scope = serde_json::from_slice(bytes).map_err(|_| INVALID)?;
        if op <= 0 || serde_json::to_vec(&scope).map_err(|_| INVALID)? != bytes {
            return Err(INVALID);
        }
        Ok(Some(Witness::Scoped(Arc::new(ExpiredReplacement {
            op: OpKey(op),
            digest,
            source: scope.source()?,
        }))))
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Snapshot> {
        self.retired
            .get_or_init(Default::default)
            .write()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn restore(&self, name: Name, witness: Witness) {
        self.write().entries.insert(name, witness);
    }

    // No lock crosses COMMIT. Readers must not mistake a lost ack for a
    // live result. An indeterminate outcome keeps the worker fenced until
    // a verified reopen has rebuilt the index from the committed rows.
    pub(crate) fn suspend(&self) {
        self.write().suspended = true;
    }

    pub(crate) fn rolled_back(&self) {
        self.write().suspended = false;
    }

    pub(crate) fn committed(&self, changes: &[Undo]) {
        let mut index = self.write();
        for change in changes {
            if let Undo::Expired(name, Some(witness)) = change {
                index.entries.insert(*name, witness.clone());
            }
        }
        index.suspended = false;
    }

    pub(crate) fn device(
        &self,
        owner: PrincipalKey,
        operation: &[u8],
    ) -> Result<Option<Arc<crate::device_ledger::Expired>>> {
        let Some(index) = self.retired.get() else {
            return Ok(None);
        };
        let snapshot = index.read().map_err(|_| Error::Storage)?;
        if snapshot.suspended {
            return Err(Error::Closed);
        }
        match snapshot
            .entries
            .get(&Name::new(owner.tenant, owner.key, operation))
        {
            Some(Witness::Device(scope)) => Ok(Some(scope.clone())),
            _ => Ok(None),
        }
    }

    pub(crate) fn lookup(
        &self,
        owner: PrincipalKey,
        operation: &[u8],
    ) -> Result<Option<Arc<ExpiredReplacement>>> {
        let Some(index) = self.retired.get() else {
            return Ok(None);
        };
        let name = Name::new(owner.tenant, owner.key, operation);
        let snapshot = index.read().map_err(|_| Error::Storage)?;
        if snapshot.suspended {
            return Err(Error::Closed);
        }
        match snapshot.entries.get(&name) {
            Some(Witness::Scoped(scope)) => Ok(Some(scope.clone())),
            Some(Witness::Unbound) => Err(Error::Forbidden("unbound expired replacement")),
            Some(Witness::Device(_)) | None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_replacement_requires_exact_installation_scope_and_canonical_signed_body() {
        let index = Index::new(&[1; 32], &[2; 16]).unwrap();
        let name = Name::new(1, 2, b"move");
        let digest = [7; 32];
        let v1 = [1, Command::ConnectionReplace.code() as u8];
        let old = index.verify(name, 4, digest, &v1).unwrap().unwrap();
        index.restore(name, old);
        let owner = PrincipalKey::new(crate::TenantKey::new(1), 2);
        assert!(matches!(
            index.lookup(owner, b"move"),
            Err(Error::Forbidden(_))
        ));
        let seal = |scope: &[u8]| {
            let mut bytes = vec![2, v1[1]];
            bytes.extend_from_slice(scope);
            let tag = index.mac(name, 4, &digest, &bytes).finalize().into_bytes();
            bytes.extend_from_slice(&tag);
            bytes
        };
        let mut scope = Scope {
            conversation: "room".into(),
            session: "session".into(),
            source: "a".into(),
            retained: "b".into(),
            candidate: None,
            participant: "caller".into(),
            epoch: 1,
            initiator: "owner".into(),
            retained_owner: "peer".into(),
        };
        let mut bytes = serde_json::to_vec(&scope).unwrap();
        let body = seal(&bytes);
        let pending = index.verify(name, 4, digest, &body).unwrap();
        assert!(index
            .verify(Name::new(1, 2, b"other"), 4, digest, &body)
            .is_err());
        assert!(index
            .verify(Name::new(1, 3, b"move"), 4, digest, &body)
            .is_err());
        assert!(index.verify(name, 5, digest, &body).is_err());
        assert!(index.verify(name, 4, [8; 32], &body).is_err());
        let other = Index::new(&[1; 32], &[3; 16]).unwrap();
        assert!(other.verify(name, 4, digest, &body).is_err());
        bytes.push(b' ');
        assert!(index.verify(name, 4, digest, &seal(&bytes)).is_err());
        scope.epoch = 0;
        assert!(index
            .verify(name, 4, digest, &seal(&serde_json::to_vec(&scope).unwrap()))
            .is_err());
        assert!(index.lookup(owner, b"move").is_err());
        index.committed(&[Undo::Expired(name, pending)]);
        let witness = index.lookup(owner, b"move").unwrap().unwrap();
        assert_eq!(witness.op.get(), 4);
        assert!(witness.source.replacement().unwrap().video.is_none());
        assert!(index.lookup(owner, b"other").unwrap().is_none());
    }
}
