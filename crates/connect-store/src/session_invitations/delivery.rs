//! The delivery queue reads an original once, registers the caller, then
//! looks up decisions made before or during registration. No read here
//! grants permission to deliver to a peer or to apply a new decision.
use super::{decisions::SessionInvitationDecisionOutcome, *};
use std::collections::HashMap;

const MAX_TARGETS: usize = 256;

/// Immutable fields common to every envelope for this source. Each target's
/// identity, participant and epoch come from its own original source handle.
pub struct SessionInvitationOffer {
    pub conversation_id: String,
    pub session_id: String,
    pub from_participant_id: String,
    pub medium: String,
    pub intent: String,
    pub capabilities_offer: Value,
}

pub struct SessionInvitationBatch {
    offer: Arc<SessionInvitationOffer>,
    targets: Vec<SessionInvitationSource>,
}

impl SessionInvitationBatch {
    pub fn sources(&self) -> &[SessionInvitationSource] {
        &self.targets
    }

    pub fn offer(&self) -> Arc<SessionInvitationOffer> {
        self.offer.clone()
    }

    /// Call after registering the original physical caller. A decision
    /// committed later is also delivered by the live route's completion.
    pub fn resolve(
        self,
        store: &Store,
    ) -> Result<
        Vec<(
            SessionInvitationSource,
            Option<SessionInvitationDecisionOutcome>,
        )>,
    > {
        let first = self.targets.first().ok_or_else(Error::storage)?;
        let owner = store.require_runtime_owner()?;
        if !Arc::ptr_eq(&owner, &first.owner) || first.runtime != store.runtime_epoch {
            return Err(Error::forbidden());
        }
        if first.registered.is_some() {
            return Ok(self
                .targets
                .into_iter()
                .map(|source| {
                    let saved = match source.committed() {
                        Some(SessionInvitationResolution::Decided(d)) => Some(d.as_ref().clone()),
                        _ => None,
                    };
                    (source, saved)
                })
                .collect());
        }
        let c = store.connection()?;
        let mut stmt = c
            .prepare(
                "SELECT participant_id,membership_epoch,outcome_json
                 FROM session_invitation_decisions WHERE source_id=?1 LIMIT ?2",
            )
            .map_err(|_| Error::storage())?;
        let mut rows = stmt
            .query(params![first.source, self.targets.len() + 1])
            .map_err(|_| Error::storage())?;
        let mut saved = HashMap::new();
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            let participant: String = row.get(0).map_err(|_| Error::storage())?;
            let epoch: u64 = row.get(1).map_err(|_| Error::storage())?;
            let raw: String = row.get(2).map_err(|_| Error::storage())?;
            let decision = resolution::parse_outcome(
                &raw,
                &first.source,
                &participant,
                epoch,
                &self.offer.conversation_id,
                &self.offer.session_id,
            )?;
            if saved.insert(participant, decision).is_some() {
                return Err(Error::storage());
            }
        }
        let mut result = Vec::with_capacity(self.targets.len());
        for source in self.targets {
            let decision = saved.remove(&source.participant);
            if decision
                .as_ref()
                .is_some_and(|v| v.membership_epoch != source.epoch)
            {
                return Err(Error::storage());
            }
            result.push((source, decision));
        }
        if !saved.is_empty() {
            return Err(Error::storage());
        }
        Ok(result)
    }
}

impl Store {
    /// Select only the complete live original from the activated Session.
    /// Partial and terminal originals, and a cold start, use the durable
    /// receipt. Neither route retains a grant for metadata or decision IO.
    pub fn session_invitation_delivery(
        &self,
        session: &str,
        record: &str,
    ) -> Result<Option<SessionInvitationBatch>> {
        let owner = self.require_runtime_owner()?;
        if let Some(active) = owner.memberships.live_invitation(session, record) {
            if active.targets.len() > MAX_TARGETS {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Invitation source capacity exceeded",
                ));
            }
            let targets = active
                .targets
                .into_iter()
                .map(|target| SessionInvitationSource {
                    owner: owner.clone(),
                    runtime: self.runtime_epoch.clone(),
                    registered: Some(target.signal),
                    source: target.source,
                    participant: target.participant,
                    identity: target.identity,
                    epoch: target.epoch,
                })
                .collect();
            return Ok(Some(SessionInvitationBatch {
                offer: active.offer,
                targets,
            }));
        }
        let cold = self.session_invitation_batch(record)?;
        if cold
            .as_ref()
            .is_some_and(|batch| batch.offer.session_id != session)
        {
            return Err(Error::forbidden());
        }
        Ok(cold)
    }

    /// Recover the exact completed, member-issued invitation. A task,
    /// delegated operation or unrelated receipt never supplies a route.
    pub fn session_invitation_batch(&self, record: &str) -> Result<Option<SessionInvitationBatch>> {
        let owner = self.require_runtime_owner()?;
        let c = self.connection()?;
        let mut stmt = c.prepare(
            "SELECT s.id,t.participant_id,t.identity_id,t.membership_epoch,
                    s.conversation_id,s.session_id,s.from_participant_id,s.medium,s.intent,s.capabilities_json
             FROM operations op
             JOIN session_invitation_sources s ON op.tenant_id=s.tenant_id
                AND op.owner_id=s.owner_id AND op.operation_id=s.operation_id
             JOIN operation_control_receipts receipt ON receipt.operation_record_id=op.record_id
                AND receipt.actor_participant_id=s.from_participant_id
                AND receipt.actor_membership_epoch=s.from_epoch
                AND receipt.actor_authority='member' AND receipt.task_id IS NULL AND receipt.grant_id IS NULL
             JOIN session_invitation_targets t ON t.source_id=s.id
             WHERE op.record_id=?1 AND op.command_type='session.invite' AND op.state='completed'
             ORDER BY t.participant_id LIMIT ?2",
        ).map_err(|_| Error::storage())?;
        let mut rows = stmt
            .query(params![record, MAX_TARGETS + 1])
            .map_err(|_| Error::storage())?;
        let mut offer = None;
        let mut targets = Vec::new();
        while let Some(row) = rows.next().map_err(|_| Error::storage())? {
            if targets.len() == MAX_TARGETS {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Invitation source capacity exceeded",
                ));
            }
            if offer.is_none() {
                let raw: String = row.get(9).map_err(|_| Error::storage())?;
                offer = Some(Arc::new(SessionInvitationOffer {
                    conversation_id: row.get(4).map_err(|_| Error::storage())?,
                    session_id: row.get(5).map_err(|_| Error::storage())?,
                    from_participant_id: row.get(6).map_err(|_| Error::storage())?,
                    medium: row.get(7).map_err(|_| Error::storage())?,
                    intent: row.get(8).map_err(|_| Error::storage())?,
                    capabilities_offer: serde_json::from_str(&raw).map_err(|_| Error::storage())?,
                }));
            }
            targets.push(SessionInvitationSource {
                owner: owner.clone(),
                registered: None,
                runtime: self.runtime_epoch.clone(),
                source: row.get(0).map_err(|_| Error::storage())?,
                participant: row.get(1).map_err(|_| Error::storage())?,
                identity: row.get(2).map_err(|_| Error::storage())?,
                epoch: row.get(3).map_err(|_| Error::storage())?,
            });
        }
        Ok(offer.map(|offer| SessionInvitationBatch { offer, targets }))
    }

    pub fn session_invitation_sources(&self, record: &str) -> Result<Vec<SessionInvitationSource>> {
        Ok(self
            .session_invitation_batch(record)?
            .map_or_else(Vec::new, |batch| batch.targets))
    }
}
