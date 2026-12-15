//! A movement proof covers the complete typed body and the delivery
//! addresses. Verify it on installation before exposing any recovered state.
//! An inbox projection alone never restores authority or grants dispatch.
use super::*;
use hmac::Mac;

const INVALID: Error = Error::Invalid("unverified movement fact");

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored<T> {
    change: T,
    proof: [u8; 32],
}

fn header(seq: i64, f: &Fact) -> Result<Vec<u8>> {
    serde_json::to_vec(&(
        seq,
        f.tenant_k,
        f.actor_k,
        f.conversation_k,
        f.session_k,
        f.subject_kind,
        f.subject_k,
        f.revision,
        f.occurred_ms,
        &f.phase,
        &f.deliveries,
    ))
    .map_err(|_| INVALID)
}

pub(super) fn seal(
    ids: &crate::IdCodec,
    installation: &[u8; 16],
    seq: i64,
    f: &Fact,
    change: &Change,
) -> Result<Vec<u8>> {
    let body = serde_json::to_vec(change).map_err(|_| INVALID)?;
    let mac = ids.movement_mac(installation, &header(seq, f)?, &body);
    let proof = mac.finalize().into_bytes().into();
    serde_json::to_vec(&Stored { change, proof }).map_err(|_| INVALID)
}

fn stored(bytes: &[u8]) -> Result<Stored<Change>> {
    serde_json::from_slice(bytes).map_err(|_| INVALID)
}

pub(super) fn verify(
    ids: &crate::IdCodec,
    installation: &[u8; 16],
    entry: &Entry,
) -> Result<Change> {
    let Stored { change, proof } = stored(&entry.fact.body)?;
    let body = serde_json::to_vec(&change).map_err(|_| INVALID)?;
    ids.movement_mac(installation, &header(entry.seq, &entry.fact)?, &body)
        .verify_slice(&proof)
        .map_err(|_| INVALID)?;
    Ok(change)
}

pub(super) fn projection(bytes: &[u8]) -> Result<Change> {
    Ok(stored(bytes)?.change)
}
