//! Ordinary offer retries return metadata from the already issued attempt.
//! They never call prepare, begin, or register another native worker.
use super::*;
use connect_protocol::transitions::OperationRecord;
use connect_store::NativeOfferLease;
use std::any::Any;

pub(super) async fn pending(
    handler: &CanonicalHandler,
    authorized: &AuthorizedEnvelope,
    marker: &(dyn Any + Send + Sync),
) -> Result<HandlerReplies, DispatchError> {
    let request = authorized.envelope();
    let lookup = async {
        if let Some(operation) = marker.downcast_ref::<crate::canonical_native::Running>() {
            crate::canonical_native::intent(request)?;
            let credential = handler.authorize(authorized).await?;
            let proof = authorized
                .authority::<crate::StoreInvocationAuthority>()
                .and_then(|a| a.peer_guard())
                .ok_or_else(Error::forbidden)?;
            return operation.replay(&handler.service.store, &credential, proof);
        }
        let attempt = marker
            .downcast_ref::<NativeOfferLease>()
            .ok_or_else(Error::forbidden)?;
        let (_, witness) = attempt.acceptance().ok_or_else(Error::forbidden)?;
        if !witness.current_in(&handler.service.store) {
            return Err(Error::forbidden());
        }
        crate::canonical_native::intent(request)?;
        let credential = handler.authorize(authorized).await?;
        let proof = authorized
            .authority::<crate::StoreInvocationAuthority>()
            .and_then(|held| held.peer_guard())
            .ok_or_else(Error::forbidden)?;
        // This read checks the signed normalized digest, command and exact
        // issued effect, current membership and audience, expiry and cancel.
        let status =
            handler
                .service
                .store
                .validate_native_offer_attempt(&credential, attempt, proof)?;
        witness
            .current_in(&handler.service.store)
            .then_some(status)
            .ok_or_else(Error::forbidden)
    }
    .await;
    match lookup {
        Ok(record) => replies(request, record),
        Err(error) => HandlerReplies::new(vec![problem(request, error)?]),
    }
}

pub(super) fn replies(
    request: &Envelope,
    record: OperationRecord,
) -> Result<HandlerReplies, DispatchError> {
    let mut payload = json!({
        "operation_id":record.operation_id,
        "record_id":record.record_id,
        "command_type":record.command_type,
        "expected_revision":record.expected_revision,
        "state":record.state,
        "revision":record.revision,
    });
    if let Some(result) = record.result {
        payload["result"] = result;
    }
    if let Some(problem) = record.problem {
        payload["problem"] = problem;
    }
    HandlerReplies::new(vec![
        reply(request, "operation.updated", payload).map_err(|_| DispatchError::Closed)?,
        reply(request, "ack", json!({"details":{"reply_complete":true}}))
            .map_err(|_| DispatchError::Closed)?,
    ])
}
