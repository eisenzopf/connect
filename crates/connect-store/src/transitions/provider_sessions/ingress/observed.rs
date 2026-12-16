//! Common observed inbound resource admission; never submits provider creation.
use super::*;
pub(super) fn insert(
    c: &Connection,
    store: &Store,
    scan: &ProviderVoiceScan,
    receipt: &InboundVoiceReceipt,
    batch: &mut journal::incoming::Batch,
) -> Result<String> {
    let actor = actor_from_connection(c, &scan.ingress.policy.assistant_credential_id)?;
    let r = &receipt.call;
    let request = request(scan, &r.provider_id);
    let (source, expiry) = super::super::source(
        c,
        &actor,
        &request,
        &scan.binding.target.participant_id,
        &scan.ingress.policy,
    )?;
    let id = format!(
        "pvoice_{}",
        hex::encode(Sha256::digest(format!(
            "{}\0{}",
            source.invitation_record_id, source.target.participant_id
        )))
    );
    let (total, active): (u64, u64) = c
        .query_row(
            "SELECT count(*),COALESCE(SUM(closed_at IS NULL),0) FROM provider_session_voice",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(|_| Error::storage())?;
    let (retained, pending) = journal::counts(c)?;
    if journal::get(c, &id)?.is_some() {
        return Err(conflict());
    }
    let (additional, open) = batch.counts();
    if total.saturating_add(retained).saturating_add(additional) >= store.limits.operation_receipts
        || (active.saturating_add(pending).saturating_add(open) >= store.limits.connections as u64
            && !State::Voice(receipt.state).terminal())
    {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming provider call budget exhausted",
        ));
    }
    let expires = expiry.min(crate::now() + i64::from(scan.ingress.policy.timeout_seconds));
    if batch.enabled() {
        let origin = ProviderSessionVoiceOrigin {
            owner: Arc::downgrade(&scan.owner),
            runtime: store.runtime_epoch().into(),
            credential: actor.credential_id.clone(),
            id: id.clone(),
            source,
            policy: scan.ingress.policy.clone(),
            expires,
            direction: ProviderCallDirection::Inbound,
        };
        batch.insert(c, store, &id, &origin, &scan.ingress.id, receipt)?;
        return Ok(id);
    }
    let mut projection =
        Projection::new(id.clone(), State::Voice(VoiceState::Starting)).map_err(|_| invalid())?;
    projection
        .apply(
            Observation {
                mutation_id: id.clone(),
                external_id: Some(r.provider_id.clone()),
                event_id: receipt.event_id.clone(),
                state: State::Voice(receipt.state),
                verification: receipt.verification,
            },
            true,
        )
        .map_err(|_| invalid())?;
    c.execute("INSERT INTO provider_session_voice(id,invitation_record_id,caller_credential_id,target_participant_id,endpoint_id,source_json,policy_json,projection_json,expires_at,direction,ingress_id) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'inbound',?10)",params![id,source.invitation_record_id,actor.credential_id,source.target.participant_id,source.endpoint_id,lifecycle::encoded(&source)?,lifecycle::encoded(&scan.ingress.policy)?,lifecycle::encoded(&projection)?,expires,scan.ingress.id]).map_err(|_|Error::storage())?;
    let observed = format!("pvobserve_{id}");
    use crate::external_effects::{self, Effect, Outcome, OBSERVED};
    external_effects::record(
        c,
        &Effect {
            id: &observed,
            operation_record_id: &source.invitation_record_id,
            provider: &scan.ingress.policy.provider,
            idempotency_key: &id,
            provider_ref: Some(&r.provider_id),
        },
        Outcome::Confirmed,
        Some(OBSERVED),
    )?;
    c.execute("UPDATE provider_session_voice SET create_started=1,create_effect_id=?2,attempt_runtime=?3,provider_id=?4,control_url=?5,ended_reason=?6,observed_at=?7 WHERE id=?1",params![id,observed,store.runtime_epoch(),r.provider_id,r.control_url,r.ended_reason,crate::now()]).map_err(|_|Error::storage())?;
    if State::Voice(receipt.state).terminal() {
        let end = format!("pvend_{id}");
        let key = format!("cleanup_{id}");
        external_effects::record(
            c,
            &Effect {
                id: &end,
                operation_record_id: &source.invitation_record_id,
                provider: &scan.ingress.policy.provider,
                idempotency_key: &key,
                provider_ref: Some(&r.provider_id),
            },
            Outcome::Confirmed,
            Some(OBSERVED),
        )?;
        c.execute("UPDATE provider_session_voice SET end_started=1,end_effect_id=?2,end_runtime=?3,closed_at=?4 WHERE id=?1",params![id,end,store.runtime_epoch(),crate::now()]).map_err(|_|Error::storage())?;
    }
    lifecycle::touch(c, &id, store)?;
    Ok(id)
}
pub(super) fn origin(
    c: &Connection,
    store: &Store,
    scan: &ProviderVoiceScan,
    call_id: String,
    batch: &journal::incoming::Batch,
) -> Result<ProviderSessionVoiceOrigin> {
    if let Some(origin) = batch.origin(c, &call_id, &scan.owner, store)? {
        if origin.direction != ProviderCallDirection::Inbound
            || origin.policy != scan.ingress.policy
        {
            return Err(conflict());
        }
        return Ok(origin);
    }
    let source = load_source(c, &call_id)?;
    let expires: i64 = c
        .query_row(
            "SELECT expires_at FROM provider_session_voice WHERE id=?1",
            [&call_id],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?;
    Ok(ProviderSessionVoiceOrigin {
        owner: Arc::downgrade(&scan.owner),
        runtime: store.runtime_epoch().into(),
        credential: scan.ingress.policy.assistant_credential_id.clone(),
        id: call_id,
        source,
        policy: scan.ingress.policy.clone(),
        expires,
        direction: ProviderCallDirection::Inbound,
    })
}
