//! Freeze the same public destination used to acquire the original IO lease.
//! An activated Session may only present its own committed Ready.
use super::*;

pub(super) fn check(
    c: &Connection,
    context: &AssistantProviderContext,
    row: &journal::Row,
) -> Result<()> {
    let t = &row.seed.target;
    let origin = &context.origin;
    if row.seed.parent.is_some()
        || row.seed.attempt != context.attempt
        || context.runtime != t.runtime
        || t.connection != origin.connection_id()
        || t.generation != origin.generation()
        || t.conversation != origin.conversation_id()
        || t.session != origin.session_id()
        || t.participant != origin.participant_id()
        || t.epoch != origin.membership_epoch()
        || t.endpoint != context.endpoint
        || t.credential != context.credential
        || t.initialization != context.initialization
        || t.ready_record.as_deref() != context.ready_sequence.map(|_| origin.offer_record_id())
        || context
            .ready_sequence
            .is_some_and(|seq| seq != t.ready_sequence)
        || journal::installed(c).is_none()
    {
        return Err(Error::forbidden());
    }
    Ok(())
}

pub(super) fn reserve(
    store: &Store,
    tx: rusqlite::Transaction<'_>,
    context: &AssistantProviderContext,
    f: &Facts,
    operation: &str,
    watermark: u64,
    selection: String,
) -> Result<()> {
    let origin = &context.origin;
    let ready_sequence = if let Some(seq) = context.ready_sequence {
        let owner = current_owner(store, origin)?;
        let writer = owner
            .session_writer
            .get()
            .filter(|w| seq > w.previous)
            .and_then(|w| w.durable.upgrade())
            .ok_or_else(Error::forbidden)?;
        let op = writer
            .ids()
            .decode::<connect_durable::OpKey>(origin.offer_record_id())
            .map_err(|_| Error::forbidden())?;
        let ready:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM durable_journal_facts f
            JOIN durable_journal_deliveries r ON r.seq=f.seq AND r.recipient_k=f.actor_k
            JOIN identities i ON i.id=?1 AND i.durable_tenant_k=f.tenant_k AND i.durable_principal_k=r.recipient_k
            WHERE f.seq=?2 AND f.subject_kind=?3 AND f.subject_k=?4 AND f.kind=7 AND f.terminal=0
            AND r.projection=2 AND r.membership_epoch=?5
            AND NOT EXISTS(SELECT 1 FROM durable_journal_facts t WHERE t.original_seq=f.original_seq AND t.terminal=1))",
            params![f.delegate.identity_id,seq,connect_durable::session_journal::SUBJECT_DEVICE,op.get(),origin.membership_epoch()],
            |r|r.get(0)).map_err(|_|Error::storage())?;
        if !ready {
            return Err(Error::forbidden());
        }
        seq
    } else if let Some(media) =
        crate::transitions::native_command::capture(&tx, origin.connection_id())?
    {
        if media.parent != origin.offer_record_id()
            || media.state != "ready"
            || media.generation != origin.generation()
            || media.runtime.as_deref() != Some(store.runtime_epoch())
            || media.readiness.is_none()
            || f.view.connection.endpoint_id != origin.bound_endpoint()
            || f.view.connection.state != "ready"
        {
            return Err(Error::forbidden());
        }
        crate::transitions::native_command::media_sequence(&tx, origin.connection_id())?
            .ok_or_else(Error::forbidden)?
    } else {
        tx.query_row("SELECT j.sequence FROM (SELECT sequence,kind,data_json FROM journal
            WHERE conversation_id=?1 AND recipient=?2 AND recipient_participant_id=?3 AND recipient_epoch=?4
                AND kind IN ('connection_ready','connection_retired') AND json_extract(source_json,'$.correlation_id')=?5
            ORDER BY sequence DESC LIMIT 1) j WHERE j.kind='connection_ready'
                AND json_extract(j.data_json,'$.connection.endpoint_id')=?6
                AND json_extract(j.data_json,'$.connection.device_id')=?7
                AND json_extract(j.data_json,'$.operation_id')=?8",
            params![origin.conversation_id(),f.delegate.identity_id,origin.participant_id(),origin.membership_epoch(),
                origin.connection_id(),origin.bound_endpoint(),f.view.device_id,origin.intent.operation_id],|r|r.get(0))
            .optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?
    };
    let target = journal::Target {
        owner: f.actor.identity_id.clone(),
        runtime: context.runtime.clone(),
        conversation: origin.conversation_id().into(),
        session: origin.session_id().into(),
        credential: context.credential.clone(),
        connection: origin.connection_id().into(),
        generation: origin.generation(),
        participant: origin.participant_id().into(),
        epoch: origin.membership_epoch(),
        delegate: f.delegate.identity_id.clone(),
        endpoint: context.endpoint.clone(),
        endpoint_json: crate::provisioning::canonical_json(&f.endpoint)?,
        initialization: context.initialization,
        ready_record: context
            .ready_sequence
            .map(|_| origin.offer_record_id().into()),
        ready_sequence,
        audience: f.audience.clone(),
    };
    let seed = journal::Seed {
        target,
        operation: operation.into(),
        attempt: context.attempt.clone(),
        expires: f.expires,
        selection,
        watermark,
        parent: None,
    };
    journal::prepare(store, tx, &context.delivery, seed, || {
        f.view.session_lifetime.current()
            && context.ready_sequence.is_none_or(|seq| {
                origin
                    .session_active()
                    .and_then(|a| a.ready_sequence().ok())
                    == Some(seq)
            })
    })
}
