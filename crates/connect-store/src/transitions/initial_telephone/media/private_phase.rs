//! Original owned-call lifecycle metadata. No phase is an IO authority grant.
use super::*;
use crate::connection_control::private_consultation::{self as context, active, Purpose};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrivateInitialTelephonePhase {
    Quarantined,
    Prepared,
    Applied,
    Established,
    Closed,
}

impl Store {
    /// A bounded metadata probe for the custodian of this exact original call.
    /// It retains no authority guard and cannot authorize media, signals, a
    /// replayed command, public readiness or another allocation.
    pub fn private_initial_telephone_phase(
        &self,
        origin: &InitialTelephoneMediaOrigin,
    ) -> Result<PrivateInitialTelephonePhase> {
        self.private_initial_telephone_phase_until(origin)
            .map(|(phase, _)| phase)
    }
    /// The same probe with the earliest moment (Unix seconds) at which its
    /// answer can change without any commit, because something it relied on
    /// expires. Every other change of phase is a commit.
    pub fn private_initial_telephone_phase_until(
        &self,
        origin: &InitialTelephoneMediaOrigin,
    ) -> Result<(PrivateInitialTelephonePhase, Option<i64>)> {
        if !origin.source().is_private_candidate() {
            return Err(Error::forbidden());
        }
        let c = self.try_connection()?;
        historical_lifetime(self, &c, &origin.signal)?;
        let record = origin.source().parent.record_id();
        use crate::transitions::private_execution::{consultation, links, sip};
        let (sealed, attempt) = if sip::installed(&c, record)? {
            let runtime = self.runtime_epoch();
            let (session, leg) = links::binding(&c, record, runtime)?;
            if session != origin.source().session_id
                || leg.connection != origin.connection_id()
                || leg.sip_policy.is_none()
                || leg.offer.is_some()
            {
                return Err(Error::forbidden());
            }
            if links::media::consumed(&c, &session, runtime, record)? {
                return Ok((PrivateInitialTelephonePhase::Closed, None));
            }
            if let Some(issued) = consultation::issued(&c, record)? {
                if issued.runtime != runtime {
                    return Err(Error::forbidden());
                }
                let applied = issued.started && issued.applied.is_some();
                let mut sealed = false;
                if applied {
                    let Some(pair) = links::applied_lifetime(&c, record, false)? else {
                        return Err(Error::forbidden());
                    };
                    if pair.restored {
                        return Ok((PrivateInitialTelephonePhase::Closed, None));
                    }
                    sealed = links::applied_lifetime(&c, record, true)?.is_some();
                }
                (
                    sealed,
                    Some((
                        issued.plan.selection.clone(),
                        leg.audience,
                        applied,
                        issued.plan.until,
                    )),
                )
            } else {
                (false, None)
            }
        } else {
            let closed: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM issued_native_returns r JOIN issued_consultation_effects e ON e.id=r.effect_id AND e.state='confirmed' WHERE r.consultation_record_id=?1 AND r.runtime_epoch=?2 AND r.applied_json IS NOT NULL) OR EXISTS(SELECT 1 FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=n.operation_record_id AND e.state='confirmed' WHERE n.applied_json IS NOT NULL AND json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')=?1 AND n.runtime_epoch=?2)", params![record,self.runtime_epoch()], |r|r.get(0)).map_err(|_|Error::storage())?;
            if closed {
                return Ok((PrivateInitialTelephonePhase::Closed, None));
            }
            let sealed: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM confirmed_private_lifetimes WHERE operation_record_id=?1 AND runtime_epoch=?2 AND restored_at IS NULL)", params![record,self.runtime_epoch()], |r|r.get(0)).map_err(|_|Error::storage())?;
            // Completion releases the operation lease. A sealed lifetime has no
            // pending attempt lease to decode or borrow.
            let attempt: Option<(String, String, bool, i64)> = if sealed {
                None
            } else {
                c.query_row("SELECT n.selection_json,b.audience_json,n.started=1 AND n.applied_json IS NOT NULL AND e.state='confirmed',o.lease_expires_at FROM issued_native_consultations n JOIN consultation_candidate_bindings b ON b.operation_record_id=n.operation_record_id JOIN private_execution_operations o ON o.record_id=n.operation_record_id JOIN issued_consultation_effects e ON e.id=n.effect_id WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2", params![record,self.runtime_epoch()], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(|_|Error::storage())?
            };
            (sealed, attempt)
        };
        // Admission is needed after the answer but before Core commit and the
        // connected record. Connected-only continuing facts cannot bootstrap it.
        // The admission validator requires this exact root to be unclaimed,
        // accepted and effect-free; it grants no packet or signal reader.
        if !sealed && attempt.is_none() {
            let expires = private_admission::current_until(self, &c, origin)?;
            return Ok((PrivateInitialTelephonePhase::Quarantined, Some(expires)));
        }
        let (_, _, facts_until) = private_facts::facts_for(self, &c, origin, Purpose::Presence)?;
        let until = context::registered_current(self, &c, record, Purpose::Presence)?
            .expires_at
            .min(facts_until);
        if sealed {
            return Ok((PrivateInitialTelephonePhase::Established, Some(until)));
        }
        let (selection, audience, applied, lease_expires) = attempt.ok_or_else(Error::forbidden)?;
        let mut physical =
            active::validate_for(self, &c, record, &selection, &audience, Purpose::Presence)?;
        if applied {
            active::require_provider(self, &c, record, &selection, &audience, &mut physical)?;
            Ok((
                PrivateInitialTelephonePhase::Applied,
                Some(until.min(physical.expires_at)),
            ))
        } else if crate::now() < lease_expires {
            Ok((
                PrivateInitialTelephonePhase::Prepared,
                Some(until.min(physical.expires_at).min(lease_expires)),
            ))
        } else {
            Err(Error::forbidden())
        }
    }
}
