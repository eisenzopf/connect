//! A settled Session/Observe cut can supply the public speaker and retained
//! peer for a fresh private consultation. Its historical private content stays
//! bound to the originating consultation.
use super::*;

#[derive(Clone)]
pub(crate) struct ConsultationPredecessor {
    pub(crate) record: String,
    pub(crate) parent: String,
    /// Historical reservations for this very same continuously retained remote.
    pub(crate) released_holds: String,
    primary: String,
    retained: String,
}

impl ConsultationPredecessor {
    // The record comes from the published Session owner, or from a consultation
    // selection that was captured under that owner. Never accept one from wire input.
    pub(super) fn settled(
        store: &Store,
        c: &Connection,
        record: &str,
        session: &str,
        primary: &str,
        retained: &str,
    ) -> Result<Self> {
        let saved: Option<(Option<String>, String, String)> = c.prepare_cached(
            "SELECT json_extract(o.intent_json,'$.payload_extensions.consultation_record_id'),n.selection_json,n.plan_json
             FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.started=1
               AND n.applied_json IS NOT NULL AND connect_topology_state_v1(o.record_id)='completed' AND e.state='confirmed'
               AND o.session_id=?3 AND o.command_type='session.handoff'
               AND json_extract(o.intent_json,'$.intent.outgoing')='observe'
               AND json_extract(o.intent_json,'$.intent.role_scope')='session'
               AND json_extract(connect_topology_result_v1(o.record_id),'$.admitted_connection_ids[0]')=?4
               AND json_extract(connect_topology_result_v1(o.record_id),'$.retained_connection_ids[0]')=?5"
        ).map_err(|_| Error::storage())?.query_row(params![record, store.runtime_epoch(), session, primary, retained], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional().map_err(|_| Error::storage())?;
        let (parent, selected, plan) = saved.ok_or_else(Error::forbidden)?;
        let parent = parent.ok_or_else(Error::forbidden)?;
        let selected: serde_json::Value =
            serde_json::from_str(&selected).map_err(|_| Error::storage())?;
        let plan: serde_json::Value = serde_json::from_str(&plan).map_err(|_| Error::storage())?;
        for (id, port) in [
            (primary, &plan["handoff"]["incoming"]),
            (retained, &plan["handoff"]["retained"]),
        ] {
            let slot = selected
                .as_array()
                .and_then(|slots| slots.iter().find(|slot| slot["connection_id"] == id))
                .ok_or_else(Error::forbidden)?;
            if &slot["runtime_connection_id"] != port || !still_live(store, c, session, slot)? {
                return Err(Error::forbidden());
            }
        }
        // Follow immutable original IDs through the named Session only. A
        // sibling or uncertain consultation cannot enter this chain. Past holds
        // stop reserving the remote; private content floors themselves persist.
        let released_holds = c.prepare_cached(
            "WITH RECURSIVE consumed(consultation) AS (
                SELECT ?1 UNION
                SELECT prev.intent_json->>'$.payload_extensions.consultation_record_id'
                FROM consumed current
                JOIN issued_native_consultations prior ON prior.operation_record_id=current.consultation
                JOIN issued_native_handoffs h ON h.operation_record_id=prior.selection_json->>'predecessor_handoff_record'
                JOIN handoff_operations prev ON prev.record_id=h.operation_record_id
                JOIN handoff_effects e ON e.id=h.effect_id AND e.operation_record_id=prev.record_id
                WHERE prior.runtime_epoch=?2 AND prior.started=1 AND prior.applied_json IS NOT NULL
                  AND h.runtime_epoch=?2 AND h.started=1 AND h.applied_json IS NOT NULL
                  AND e.state='confirmed' AND connect_topology_state_v1(prev.record_id)='completed' AND prev.session_id=?3
                  AND prev.command_type='session.handoff'
                  AND prev.intent_json->>'$.intent.outgoing'='observe'
                  AND prev.intent_json->>'$.intent.role_scope'='session'
                  AND connect_topology_result_v1(prev.record_id)->>'$.retained_connection_ids[0]'=?4
            ) SELECT json_group_array(consultation) FROM consumed"
        ).map_err(|_| Error::storage())?.query_row(
            params![parent, store.runtime_epoch(), session, retained], |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        Ok(Self {
            record: record.into(),
            parent,
            released_holds,
            primary: primary.into(),
            retained: retained.into(),
        })
    }

    pub(super) fn outgoing(&self, id: &str) -> bool {
        id == self.primary
    }
    pub(super) fn retained(&self, id: &str) -> bool {
        id == self.retained
    }

    /// Resolve only the renewed private pair and its neutral held remote.
    /// The successor's signed offer binds its fresh candidate independently.
    pub(super) fn views(
        &self,
        store: &Store,
        c: &Connection,
        consultation: &str,
        candidate: &str,
        target: &NativeMediaOrigin,
        source: Option<&NativeMediaOrigin>,
        purpose: ReadPurpose,
        owner: Option<&Arc<InstallationOwnership>>,
    ) -> Result<(
        PeerConnectionProjection,
        Option<PeerConnectionProjection>,
        Vec<AuthorityScope>,
        i64,
    )> {
        let registered: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM issued_native_consultation_legs
             WHERE operation_record_id=?1 AND connection_id=?2 AND primary_connection_id=?3 AND runtime_epoch=?4)",
            params![consultation, candidate, self.primary, store.runtime_epoch()], |r| r.get(0),
        ).map_err(|_| Error::storage())?;
        let id = target.connection_id();
        if !registered
            || (id != self.primary && id != self.retained && id != candidate)
            || source.is_some_and(|s| {
                !((id == self.primary && s.connection_id() == candidate)
                    || (id == candidate && s.connection_id() == self.primary))
            })
        {
            return Err(Error::forbidden());
        }
        let member = |s: &NativeMediaOrigin| {
            if s.connection_id() == self.primary || s.connection_id() == self.retained {
                // settled() pins both physical generations. The originating
                // private offer is superseded only for this explicitly named route.
                returns::handoff_facts(store, c, s)
            } else {
                facts_for_with_runtime(store, c, s, purpose, owner)
            }
        };
        let (view, mut scopes, mut expiry) = member(target)?;
        let other = if let Some(source) = source {
            let (source_view, needed, until) = member(source)?;
            let target_actor = subscription_actor(c, target)?;
            let source_actor = subscription_actor(c, source)?;
            require_pair_recipient_ceilings(&target_actor, &source_actor, &view, &source_view)?;
            scopes.extend(needed);
            expiry = expiry.min(until);
            Some(source_view)
        } else {
            None
        };
        Ok((view, other, AuthorityScope::merged(&scopes)?, expiry))
    }
}

/// The same physical connection a settled cut selected, whoever keeps it.
fn still_live(
    store: &Store,
    c: &Connection,
    session: &str,
    slot: &serde_json::Value,
) -> Result<bool> {
    let id = slot["connection_id"].as_str().ok_or_else(Error::storage)?;
    if let Some(live) = held_connection(c, session, id)? {
        let now = live.origin();
        return Ok(slot["runtime_connection_id"] == now.runtime_connection_id()
            && slot["generation"] == now.generation()
            && slot["participant_id"] == now.participant_id()
            && slot["membership_epoch"] == now.membership_epoch());
    }
    c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM current_native_connections v
         JOIN current_native_offers m ON m.connection_id=v.id
         JOIN current_native_lifetimes life ON life.connection_id=v.id
            AND life.generation=v.generation AND life.runtime_epoch=?3 AND life.retired=0
         WHERE v.id=?1 AND v.session_id=?2 AND v.state IN ('ready','active') AND v.observed_runtime_id=?3
           AND v.generation=?4 AND v.participant_id=?5 AND v.membership_epoch=?6 AND m.runtime_connection_id=?7)",
    )
    .map_err(|_| Error::storage())?
    .query_row(
        params![
            id,
            session,
            store.runtime_epoch(),
            slot["generation"].as_u64().ok_or_else(Error::storage)?,
            slot["participant_id"].as_str().ok_or_else(Error::storage)?,
            slot["membership_epoch"].as_u64().ok_or_else(Error::storage)?,
            slot["runtime_connection_id"].as_str().ok_or_else(Error::storage)?
        ],
        |r| r.get(0),
    )
    .map_err(|_| Error::storage())
}
