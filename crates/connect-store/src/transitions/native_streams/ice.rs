//! Exact private ICE negotiation custody. This module never calls an engine.
use super::*;
use crate::protected_sdp::{
    ice::{evidence, proposal_scope, protect_proposal},
    vault,
};
use connect_protocol::{provisioning::EndpointTransport, webrtc_ice_restart as wire};

pub struct NativeIceRestart {
    expected: u64,
    previous: String,
    proposed: String,
    local: Option<String>,
    answer: Option<String>,
}
impl std::fmt::Debug for NativeIceRestart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NativeIceRestart(redacted)")
    }
}
impl NativeIceRestart {
    pub fn expected_generation(&self) -> u64 {
        self.expected
    }
    pub fn previous_remote_offer(&self) -> &str {
        &self.previous
    }
    pub fn proposed_remote_offer(&self) -> &str {
        &self.proposed
    }
    pub fn previous_local_answer(&self) -> Option<&str> {
        self.local.as_deref()
    }
    pub fn answer(&self) -> Option<&str> {
        self.answer.as_deref()
    }
}
impl NativeStreamLease {
    pub fn ice_restart(&self) -> Option<&NativeIceRestart> {
        self.ice_restart.as_ref()
    }
}
pub(super) fn load(c: &Connection, record: &str) -> Result<NativeIceRestart> {
    let held = evidence(c, vault(c)?.as_ref(), record)?;
    Ok(NativeIceRestart {
        expected: held.expected,
        previous: held.previous,
        proposed: held.proposed,
        local: held.local,
        answer: held.answer,
    })
}

pub(super) struct Candidate {
    expected: u64,
    previous: String,
    proposed: String,
    initialize: bool,
}

// Stage the exact candidate under its original namespace. No logical replay
// may manufacture a new reference or substitute its own baseline.
pub(super) fn prepare(
    c: &Connection,
    intent: &Intent,
    record: &str,
    source: &crate::NativeStreamProjection,
    tenant: &str,
    owner: &str,
    hash: &str,
) -> Result<(String, Candidate)> {
    if source.connection.endpoint_transport != EndpointTransport::Webrtc {
        return Err(Error::new(
            "unsupported-media-profile",
            "ICE restart requires the original WebRTC peer",
        ));
    }
    let update = wire::parse_update(&intent.payload)?;
    let generation = source.connection.connection.generation;
    let objects = vault(c)?;
    let current: Option<(u64, String, Option<String>)> = c
        .query_row(
            "SELECT ice_generation,remote_offer,last_record_id FROM native_webrtc_ice_state
         WHERE parent_record_id=?1 AND connection_id=?2 AND connection_generation=?3",
            params![source.parent_record_id, intent.connection_id, generation],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(|_| Error::storage())?;
    let expected = update.details.expected_ice_generation;
    if expected != current.as_ref().map_or(0, |entry| entry.0) {
        return Err(conflict());
    }
    let initialize = current.is_none();
    let previous = if expected == 0 {
        let original: String = c.query_row(
            "SELECT json_extract(offer_json,'$.substrate_setup.sdp') FROM connection_offers WHERE connection_id=?1 AND operation_id=?2",
            params![intent.connection_id,source.parent_operation_id], |r| r.get(0)
        ).map_err(|_|Error::storage())?;
        if current.is_some_and(|(_, previous, last)| previous != original || last.is_some()) {
            return Err(Error::storage());
        }
        let remote = source.connection.offer["substrate_setup"]["sdp"]
            .as_str()
            .ok_or_else(Error::storage)?;
        wire::validate_restart_candidate(remote, &update.details.setup.sdp)?;
        original
    } else {
        let (_, previous, last) = current.ok_or_else(Error::storage)?;
        let held = evidence(c, &objects, &last.ok_or_else(Error::storage)?)?;
        if held.expected + 1 != expected || held.proposed_ref != previous || held.answer.is_none() {
            return Err(Error::storage());
        }
        wire::validate_restart_candidate(&held.proposed, &update.details.setup.sdp)?;
        previous
    };
    let scope = proposal_scope(
        tenant,
        owner,
        record,
        hash,
        &source.parent_record_id,
        generation,
    );
    let (retained, proposed) = protect_proposal(&objects, &scope, intent)?;
    Ok((
        retained,
        Candidate {
            expected,
            previous,
            proposed,
            initialize,
        },
    ))
}

pub(super) fn accept(
    c: &Connection,
    intent: &Intent,
    record: &str,
    source: &crate::NativeStreamProjection,
    candidate: Candidate,
) -> Result<()> {
    if candidate.initialize {
        c.execute("INSERT INTO native_webrtc_ice_state(parent_record_id,connection_id,connection_generation,ice_generation,remote_offer) VALUES(?1,?2,?3,0,?4)", params![source.parent_record_id,intent.connection_id,source.connection.connection.generation,candidate.previous]).map_err(|_|Error::storage())?;
    }
    c.execute("INSERT INTO native_webrtc_ice_operations(operation_record_id,parent_record_id,expected_ice_generation,previous_remote_offer,proposed_remote_offer) VALUES(?1,?2,?3,?4,?5)", params![record,source.parent_record_id,candidate.expected,candidate.previous,candidate.proposed]).map_err(|_|Error::storage())?;
    let held = load(c, record)?;
    if Some(held.proposed.as_str()) != intent.payload["details"]["setup"]["sdp"].as_str() {
        return Err(conflict());
    }
    Ok(())
}
fn sdp(value: &str) -> Result<()> {
    if !value.starts_with("v=0\r\n") || value.len() > wire::MAX_SDP_BYTES || value.contains('\0') {
        return Err(invalid());
    }
    Ok(())
}
impl Store {
    /// Trusted host capture of the actual original peer's descriptions before
    /// restart IO. This saves historical metadata, never a physical IO grant.
    pub fn capture_native_ice_baseline(
        &self,
        lease: &mut NativeStreamLease,
        local: &str,
        remote: &str,
    ) -> Result<()> {
        sdp(local)?;
        sdp(remote)?;
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        if remote != ice.previous || ice.local.as_deref().is_some_and(|v| v != local) {
            return Err(conflict());
        }
        // The trusted runtime captures this from the same admitted original
        // RTC peer under its exclusive slot BEFORE any restart engine IO.
        // Candidate admission alone never authorizes removing a mapping that
        // was actually negotiated in this original answer.
        wire::validate_negotiated_offer_change(&ice.previous, local, &ice.proposed)?;
        let owner = self.require_runtime_owner()?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = outcomes::exact(&tx, self, lease)?;
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let last: Option<String> = tx
            .query_row(
                "SELECT last_record_id FROM native_webrtc_ice_state WHERE parent_record_id=?1",
                [&lease.parent],
                |r| r.get(0),
            )
            .map_err(|_| Error::storage())?;
        let previous = last
            .map(|r| load(&tx, &r)?.answer.ok_or_else(Error::storage))
            .transpose()?;
        if previous.as_deref().is_some_and(|v| v != local) {
            return Err(conflict());
        }
        let objects = vault(&tx)?;
        let held = evidence(&tx, &objects, &lease.record)?;
        if held.previous != remote || held.proposed != ice.proposed {
            return Err(conflict());
        }
        if let Some(prior) = held.local {
            if prior != local {
                return Err(conflict());
            }
        } else {
            let reference = objects.stage(&held.local_scope, local)?;
            if tx.execute("UPDATE native_webrtc_ice_operations SET previous_local_answer=?2 WHERE operation_record_id=?1 AND previous_local_answer IS NULL",params![lease.record,reference]).map_err(|_|Error::storage())? != 1 {
                return Err(conflict());
            }
        }
        let saved = load(&tx, &lease.record)?;
        if saved.previous != remote || saved.local.as_deref() != Some(local) {
            return Err(conflict());
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        lease.ice_restart = Some(saved);
        Ok(())
    }
    /// Trusted host capture of the actual gathered answer. Call before reply
    /// delivery; a lost observer can read this exact answer without new IO.
    /// It is not evidence of nominated ICE, media readiness or completion.
    pub fn capture_native_ice_answer(
        &self,
        lease: &mut NativeStreamLease,
        answer: &str,
    ) -> Result<()> {
        sdp(answer)?;
        let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
        wire::validate_offer_change(ice.local.as_deref().ok_or_else(conflict)?, answer)?;
        if ice.answer.as_deref().is_some_and(|v| v != answer) {
            return Err(conflict());
        }
        let owner = self.require_runtime_owner()?;
        let mut c = self.connection()?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let row = outcomes::exact(&tx, self, lease)?;
        if !matches!(
            row.record.state,
            OperationState::Preparing | OperationState::Unknown
        ) {
            return Err(conflict());
        }
        let objects = vault(&tx)?;
        let held = evidence(&tx, &objects, &lease.record)?;
        if held.local != ice.local || held.local.is_none() || held.proposed != ice.proposed {
            return Err(conflict());
        }
        if let Some(prior) = held.answer {
            if prior != answer {
                return Err(conflict());
            }
        } else {
            let reference = objects.stage(&held.answer_scope, answer)?;
            if tx.execute("UPDATE native_webrtc_ice_operations SET answer_sdp=?2 WHERE operation_record_id=?1 AND answer_sdp IS NULL",params![lease.record,reference]).map_err(|_|Error::storage())? != 1 {
                return Err(conflict());
            }
        }
        let saved = load(&tx, &lease.record)?;
        if saved.answer.as_deref() != Some(answer) || saved.local != ice.local {
            return Err(conflict());
        }
        if !owner.current() {
            return Err(Error::forbidden());
        }
        tx.commit().map_err(|_| Error::storage())?;
        lease.ice_restart = Some(saved);
        Ok(())
    }
    /// Reauthorize the original request and its current audience before reading
    /// private negotiation metadata. No source/attempt is created on replay.
    pub fn native_ice_answer_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<Option<String>> {
        if !intent(proof)?.is_ice_restart() {
            return Err(Error::forbidden());
        }
        let c = self.connection()?;
        let row = checked_row(&c, self, credential, proof)?;
        let saved = load(&c, &row.record.record_id)?;
        self.require_peer_source(&c, proof, credential)?;
        Ok(saved.answer)
    }
}
pub(super) fn complete(c: &Connection, lease: &NativeStreamLease, generation: u64) -> Result<()> {
    let ice = lease.ice_restart.as_ref().ok_or_else(conflict)?;
    let saved = evidence(c, vault(c)?.as_ref(), &lease.record)?;
    if generation != ice.expected + 1
        || saved.expected != ice.expected
        || saved.previous != ice.previous
        || saved.proposed != ice.proposed
        || saved.local != ice.local
        || saved.answer != ice.answer
        || saved.answer.is_none()
    {
        return Err(conflict());
    }
    c.execute("UPDATE native_webrtc_ice_operations SET committed=1 WHERE operation_record_id=?1 AND committed=0",[&lease.record]).map_err(|_|Error::storage())?;
    let changed=c.execute("UPDATE native_webrtc_ice_state SET ice_generation=?2,remote_offer=?3,last_record_id=?4 WHERE parent_record_id=?1 AND ice_generation=?5 AND remote_offer=?6",params![lease.parent,generation,saved.proposed_ref,lease.record,ice.expected,saved.previous_ref]).map_err(|_|Error::storage())?;
    if changed != 1 {
        return Err(conflict());
    }
    Ok(())
}
