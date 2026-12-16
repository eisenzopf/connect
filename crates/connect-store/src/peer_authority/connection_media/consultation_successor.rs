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
        let parent: Option<String> = c.prepare_cached(
            "SELECT json_extract(o.intent_json,'$.payload_extensions.consultation_record_id')
             FROM issued_native_handoffs n JOIN handoff_operations o ON o.record_id=n.operation_record_id
             JOIN handoff_effects e ON e.id=n.effect_id AND e.operation_record_id=o.record_id
             WHERE n.operation_record_id=?1 AND n.runtime_epoch=?2 AND n.started=1
               AND n.applied_json IS NOT NULL AND connect_topology_state_v1(o.record_id)='completed' AND e.state='confirmed'
               AND o.session_id=?3 AND o.command_type='session.handoff'
               AND json_extract(o.intent_json,'$.intent.outgoing')='observe'
               AND json_extract(o.intent_json,'$.intent.role_scope')='session'
               AND json_extract(connect_topology_result_v1(o.record_id),'$.admitted_connection_ids[0]')=?4
               AND json_extract(connect_topology_result_v1(o.record_id),'$.retained_connection_ids[0]')=?5
               AND 2=(SELECT count(*) FROM json_each(n.selection_json) s
                 JOIN current_native_connections v ON v.id=s.value->>'connection_id' AND v.session_id=o.session_id
                 JOIN current_native_offers m ON m.connection_id=v.id
                 JOIN current_native_lifetimes life ON life.connection_id=v.id
                    AND life.generation=v.generation AND life.runtime_epoch=n.runtime_epoch AND life.retired=0
                 WHERE v.id IN (?4,?5) AND v.state IN ('ready','active') AND v.observed_runtime_id=n.runtime_epoch
                   AND s.value->>'generation'=v.generation
                   AND s.value->>'participant_id'=v.participant_id AND s.value->>'membership_epoch'=v.membership_epoch
                   AND s.value->>'runtime_connection_id'=m.runtime_connection_id
                   AND m.runtime_connection_id=CASE v.id WHEN ?4 THEN n.plan_json->>'$.handoff.incoming'
                                                       ELSE n.plan_json->>'$.handoff.retained' END)"
        ).map_err(|_| Error::storage())?.query_row(params![record, store.runtime_epoch(), session, primary, retained], |r| r.get(0))
            .optional().map_err(|_| Error::storage())?.flatten();
        let parent = parent.ok_or_else(Error::forbidden)?;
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
