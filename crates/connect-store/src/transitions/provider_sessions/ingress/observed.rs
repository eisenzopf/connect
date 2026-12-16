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
    let (total, active) = batch.counts()?;
    if journal::get(c, &id)?.is_some() {
        return Err(conflict());
    }
    if total >= store.limits.operation_receipts
        || (active >= store.limits.connections as u64 && !State::Voice(receipt.state).terminal())
    {
        return Err(Error::new(
            "capacity-exceeded",
            "Incoming provider call budget exhausted",
        ));
    }
    let expires = expiry.min(crate::now() + i64::from(scan.ingress.policy.timeout_seconds));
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
    Err(Error::forbidden())
}
