//! Both operation.get transports identify the original from the same
//! authenticated Conversation journal. They never execute close on a read.
use crate::{canonical_runtime::Runtime as Server, Service, StoreInvocationAuthority};
use connect_protocol::{
    transitions::{MutationReceipt, OperationRecord, OperationState},
    Error, Outcome, Result as ApiResult,
};
use connect_store::{PeerOperationClaim, RuntimeConversationClose};

impl Server {
    /// Private routing metadata, without any public result. A caller cannot
    /// use a Session or Connection scope to select a Conversation original.
    pub(crate) fn close_operation(
        &self,
        identity: &str,
        operation: &str,
        claim: &PeerOperationClaim,
    ) -> ApiResult<Option<OperationRecord>> {
        let Some(cid) = &claim.conversation_id else {
            return Ok(None);
        };
        let Some(owner) = self.session_owner.get() else {
            return Ok(None);
        };
        let Some(writer) = owner.membership.get() else {
            return Ok(None);
        };
        let records = writer.host.closes.read().map_err(|_| Error::storage())?;
        let Some(row) = records.get(cid).filter(|r| {
            r.scope.actor.as_str() == identity && r.scope.original.id.as_str() == operation
        }) else {
            return Ok(None);
        };
        if claim.session_id.is_some() || claim.connection_id.is_some() {
            return Err(Error::forbidden());
        }
        let (state, at) = match &row.status {
            RuntimeConversationClose::Closing => (OperationState::Preparing, 0),
            RuntimeConversationClose::Closed { event, .. } => {
                (OperationState::Completed, event.closed_at)
            }
        };
        Ok(Some(OperationRecord {
            operation_id: operation.into(),
            record_id: format!("opr_{}", row.scope.original.digest),
            command_type: "close".into(),
            conversation_id: Some(cid.clone()),
            session_id: None,
            connection_id: None,
            expected_revision: row.expected_revision,
            subscription_record_id: None,
            state,
            revision: 0,
            expires_at: None,
            created_at: at,
            updated_at: at,
            cancel_requested: false,
            result: None,
            problem: None,
            effects: Vec::new(),
            causal_event_ids: Vec::new(),
            custody: None,
            events_omitted: 0,
        }))
    }
}

impl Service {
    pub(crate) async fn read_close_operation(
        &self,
        credential: &str,
        claim: &PeerOperationClaim,
        authority: Option<&StoreInvocationAuthority>,
        mut record: OperationRecord,
        response: &mut crate::canonical_http::ReplyAuthority,
    ) -> ApiResult<OperationRecord> {
        let store = self.store.clone();
        let credential = credential.to_owned();
        let claim = claim.clone();
        let http_reply = authority.is_none();
        let authority = authority.map(StoreInvocationAuthority::retained);
        let original = record.operation_id.clone();
        let cid = record.conversation_id.clone().ok_or_else(Error::storage)?;
        let http = response.credential.clone();
        let (proof, mut view) = tokio::task::spawn_blocking(move || {
            let peer = authority
                .as_ref()
                .map(|held| held.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            store.runtime_close_status(&credential, &claim, &original, &cid, peer, http.as_ref())
        })
        .await
        .map_err(|_| Error::storage())??;
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let writer = runtime.membership_writer()?;
        let rows = writer.host.closes.read().map_err(|_| Error::storage())?;
        let row = rows.get(&view.id).ok_or_else(Error::forbidden)?;
        if !proof.member.active
            || row.scope.conversation_key != proof.conversation_k
            || row.scope.actor.as_str() != proof.actor.identity_id
            || row.scope.epoch != proof.member.membership_epoch
            || row.scope.original.id.as_str() != record.operation_id
            || format!("opr_{}", row.scope.original.digest) != record.record_id
            || !proof.current()
        {
            return Err(Error::forbidden());
        }
        let RuntimeConversationClose::Closed { event, .. } = &row.status else {
            return Err(Error::new(
                "unavailable",
                "Conversation close awaits release evidence",
            ));
        };
        if !view.closed
            || view.closed_at != Some(event.closed_at)
            || view.reason_code != Some(event.reason_code)
            || view.reason.as_ref() != Some(&event.reason)
        {
            return Err(Error::new(
                "unavailable",
                "Conversation close projection is changing",
            ));
        }
        view.receipt = Some(MutationReceipt::committed(
            record.operation_id.clone(),
            view.id.clone(),
        ));
        record.state = OperationState::Completed;
        record.created_at = event.closed_at;
        record.updated_at = event.closed_at;
        drop(rows);
        record.result =
            Some(serde_json::to_value(Outcome::Conversation(view)).map_err(|_| Error::storage())?);
        if !proof.current() {
            return Err(Error::forbidden());
        }
        if http_reply {
            response.session = Some(proof);
        }
        Ok(record)
    }
}
