//! Only exclusive successor ownership plus actual local adapter absence can
//! settle a prior runtime's native resources. No attempt is resumed or reissued.
use super::*;
use std::collections::BTreeMap;

/// Installed local engine callback, never an operator or wire assertion. It must
/// observe its actual native adapter and must not reenter Store.
pub trait NativeOfferRecoveryObservation: Send + Sync {
    fn observe_retired(
        &self,
        runtime_connection_id: &str,
        generation: u64,
    ) -> Result<NativeOfferObservation>;
}
struct Observation<'a> {
    source: &'a dyn NativeOfferRecoveryObservation,
    id: &'a str,
    generation: u64,
}
impl NativeOfferRuntimeObservation for Observation<'_> {
    fn observe(&self) -> Result<NativeOfferObservation> {
        self.source.observe_retired(self.id, self.generation)
    }
}
#[cfg(test)]
impl Store {
    /// The original lease of a started offer whose holder dropped it.
    pub(crate) fn native_offer_lease_for_test(&self, connection: &str) -> NativeOfferLease {
        let c = self.connection().unwrap();
        c.query_row(
            "SELECT o.record_id,n.attempt_id,n.effect_id,n.attempt_runtime,o.operation_id,o.connection_id,m.runtime_connection_id,n.generation,o.expires_at,n.source_expires_at FROM current_native_admissions n JOIN current_native_operations o ON o.record_id=n.operation_record_id JOIN current_native_offers m ON m.connection_id=o.connection_id WHERE o.connection_id=?1",
            [connection],
            |r| {
                Ok(NativeOfferLease {
                    acceptance: None,
                    record: r.get(0)?,
                    attempt: r.get(1)?,
                    effect: r.get(2)?,
                    runtime: r.get(3)?,
                    operation: r.get(4)?,
                    connection: r.get(5)?,
                    core_connection: r.get(6)?,
                    generation: r.get(7)?,
                    expires_at: r.get(8)?,
                    source_expires_at: r.get(9)?,
                })
            },
        )
        .unwrap()
    }
}
impl Store {
    /// Called before successor intake. The retained kernel installation owner
    /// excludes a still-owned predecessor; a recorded epoch alone is no proof.
    /// This closes only prior local native attempts, never provider resources.
    pub fn recover_native_offer_cleanup(
        &self,
        source: &dyn NativeOfferRecoveryObservation,
    ) -> Result<usize> {
        let owner = self.require_native_recovery_writer()?;
        let leases = {
            let c = self.connection()?;
            let mut statement = c.prepare("SELECT o.record_id,n.attempt_id,n.effect_id,n.attempt_runtime,o.operation_id,o.connection_id,m.runtime_connection_id,n.generation,o.expires_at,n.source_expires_at FROM current_native_admissions n JOIN current_native_operations o ON o.record_id=n.operation_record_id JOIN current_native_connections c ON c.id=o.connection_id JOIN current_native_offers m ON m.connection_id=c.id WHERE n.effect_started=1 AND n.attempt_runtime!=?1 AND NOT EXISTS(SELECT 1 FROM native_replacement_candidates q JOIN current_native_effects retirement ON retirement.id=q.retirement_effect_id AND retirement.operation_record_id=q.operation_record_id WHERE q.original_record_id=o.record_id AND retirement.provider='native-candidate-retire' AND retirement.state='confirmed' AND retirement.attempt=1 AND json_extract(q.claim_json,'$.core')=json_extract(retirement.observation_json,'$.core') AND json_extract(q.claim_json,'$.generation')=n.generation AND json_extract(q.claim_json,'$.attempt')=n.attempt_id AND json_extract(q.claim_json,'$.effect')=n.effect_id AND json_extract(q.claim_json,'$.runtime')=n.attempt_runtime AND json_extract(retirement.observation_json,'$.generation')=n.generation AND json_extract(retirement.observation_json,'$.retired_generation')=n.generation+1) AND (c.state!='retired' OR o.state NOT IN ('completed','failed','cancelled') OR EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.operation_record_id=o.record_id AND l.retired=0)) ORDER BY o.record_id LIMIT ?2").map_err(|_|Error::storage())?;
            let rows = statement
                .query_map(
                    params![self.runtime_epoch(), self.limits().connections + 1],
                    |r| {
                        Ok(NativeOfferLease {
                            acceptance: None,
                            record: r.get(0)?,
                            attempt: r.get(1)?,
                            effect: r.get(2)?,
                            runtime: r.get(3)?,
                            operation: r.get(4)?,
                            connection: r.get(5)?,
                            core_connection: r.get(6)?,
                            generation: r.get(7)?,
                            expires_at: r.get(8)?,
                            source_expires_at: r.get(9)?,
                        })
                    },
                )
                .map_err(|_| Error::storage())?;
            rows.collect::<std::result::Result<Vec<_>, _>>()
                .map_err(|_| Error::storage())?
        };
        if leases.len() > self.limits().connections || !owner.current() {
            return Err(Error::new(
                "authority-unavailable",
                "Native recovery exceeds the installed capacity or ownership ended",
            ));
        }
        let mut settled = 0;
        for lease in &leases {
            let observation = Observation {
                source,
                id: &lease.core_connection,
                generation: lease.generation,
            };
            match self.settle_native_offer_cleanup_at(lease, &observation) {
                Ok(()) => settled += 1,
                // Without proof of release this offer stays for the fence
                // below. It must not keep the other rooms closed.
                Err(error) if error.code == "reconciliation-required" => {}
                Err(error) => return Err(error),
            }
            if !owner.current() {
                return Err(Error::forbidden());
            }
        }
        Ok(settled)
    }

    /// Prepared connections are visible, and journal commands can be settled,
    /// only through the bound Session writer. Before that a recovery read
    /// would find nothing and report success.
    pub(super) fn require_native_recovery_writer(
        &self,
    ) -> Result<std::sync::Arc<crate::installation_ownership::InstallationOwnership>> {
        let owner = self.require_runtime_owner()?;
        if !self.has_session_journal() {
            return Err(Error::new(
                "authority-unavailable",
                "Native offer recovery requires the bound Session writer",
            ));
        }
        Ok(owner)
    }

    /// Close startup recovery. A journaled command of an earlier runtime that
    /// no recovery settled is settled here: Unknown once it was dispatched,
    /// failed if it never had an effect. Either way no later begin dispatches
    /// it. A confirmed offer without proof of release keeps its record; it is
    /// only counted. Returns the counts by command and the state found.
    pub fn fence_unsettled_native_commands(&self) -> Result<BTreeMap<(String, String), u32>> {
        let owner = self.require_native_recovery_writer()?;
        let found = {
            let c = self.connection()?;
            native_command::unsettled(&c, self.runtime_epoch())?
                .into_iter()
                .map(|(id, open)| Ok((rows::by_record(&c, &id)?, open)))
                .collect::<Result<Vec<_>>>()?
        };
        let mut counts = BTreeMap::new();
        for (row, open) in found {
            if open {
                let held = self.acquire_authority(
                    &[admission::native_recovery_scope(&row)?],
                    &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                )?;
                let mut c = self.connection_with_authority(&held)?;
                let tx = self.recording_immediate_transaction(&mut c)?;
                let row = rows::by_record(&tx, &row.record.record_id)?;
                native_command::recover(self, tx, &row, &held, || Ok(()))?;
            }
            if !owner.current() {
                return Err(Error::forbidden());
            }
            let state = serde_json::to_value(row.record.state).map_err(|_| Error::storage())?;
            let state = state.as_str().ok_or_else(Error::storage)?.to_owned();
            *counts.entry((row.record.command_type, state)).or_default() += 1;
        }
        Ok(counts)
    }
}
