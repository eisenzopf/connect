//! Exact idle physical binding metadata, then one fresh Store read union for
//! actual invitation IO. No historical grant is retained in the route origin.
use super::*;
use rvoip_uctp::v2::reachability::{RouteAuthority, RouteOrigin};
impl StorePeerAuthority {
    fn delivery_body<'a>(
        &'a self,
        c: &'a ValidatedBearer,
        d: &'a Device,
        i: &'a Identifier,
        origin: &'a RouteOrigin,
        e: &'a Envelope,
    ) -> crate::back_reference::Work<'a, Result<AuthorityLease, DispatchError>> {
        Box::pin(async move {
            let mut request = origin
                .metadata::<PeerAuthorityRequest>()
                .ok_or(DispatchError::Authority)?
                .clone();
            if e.scope(Scope::Connection).is_some()
                || e.expected_revision().is_some()
                || request.credentials.as_slice()
                    != [c.token_id.clone().ok_or(DispatchError::Authority)?]
                || request.device != device(d)
                || c.principal.subject != i.as_str()
            {
                return Err(DispatchError::Authority);
            }
            // The notice that a consultation returns belongs to the Session's
            // own frames below. Every other one follows a recorded operation.
            let returning = e.original()["payload"]["consultation"].is_object();
            if matches!(e.payload(), Payload::OperationUpdated(_)) && !returning {
                let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
                return runtime
                    .operation_delivery
                    .authorize(self, c, i, request, e)
                    .await;
            }
            let cid = e
                .scope(Scope::Conversation)
                .ok_or(DispatchError::Authority)?
                .to_owned();
            let sid = e
                .scope(Scope::Session)
                .ok_or(DispatchError::Authority)?
                .to_owned();
            let read = if matches!(e.payload(), Payload::RecordingVconReady(_)) {
                if e.scope(Scope::Reply).is_some() || e.scope(Scope::Operation).is_some() {
                    return Err(DispatchError::Authority);
                }
                request.command =
                    PeerCommand::RecordReadyRead(connect_store::records::RecordFetchIntent {
                        conversation_id: cid,
                        session_id: sid,
                        uuid: Some(
                            e.original()["payload"]["vcon_handle"]["uuid"]
                                .as_str()
                                .ok_or(DispatchError::Authority)?
                                .into(),
                        ),
                        url: None,
                    });
                None
            } else {
                let runtime = self.runtime.upgrade().ok_or(DispatchError::Closed)?;
                let writer = runtime
                    .session_owner
                    .get()
                    .and_then(|o| o.membership.get())
                    .ok_or(DispatchError::Authority)?;
                // No template submitted by a different producer, identity,
                // route exchange or membership epoch may borrow this read.
                let read = writer
                    .delivery
                    .read(i.as_str(), e)
                    .ok_or(DispatchError::Authority)?;
                request.command = PeerCommand::RuntimeSessionDelivery {
                    conversation_id: cid,
                    identities: read.identities(),
                };
                Some(read)
            };
            let store = self.store.clone();
            let credential = c.clone();
            let payload = e.original()["payload"].clone();
            let stop = self.stop.clone();
            let wait = AuthorityWait::new(Duration::from_secs(2));
            let _cancel = wait.cancel_on_drop();
            tokio::task::spawn_blocking(move || {
                let proof = Arc::new(
                    store
                        .admit_peer_authority(&request, &wait)
                        .map_err(store_error)?,
                );
                let binding =
                    StoreCredentialBinding::from_peer(&proof, &credential).map_err(store_error)?;
                if let Some(source) = read.as_ref() {
                    if !source.allows(&binding.actor, proof.native_member()) {
                        return Err(DispatchError::Authority);
                    }
                } else {
                    let fact = store
                        .record_ready_with_peer(binding.credential_id(), &proof)
                        .map_err(store_error)?;
                    if crate::canonical_session_lifecycle::record_ready_payload(&fact)
                        .map_err(store_error)?
                        != payload
                    {
                        return Err(DispatchError::Authority);
                    }
                }
                if stop.is_cancelled() {
                    return Err(DispatchError::Authority);
                }
                let expires = chrono::DateTime::from_timestamp(proof.expires_at(), 0)
                    .ok_or(DispatchError::Authority)?;
                let remaining = (expires - chrono::Utc::now())
                    .to_std()
                    .map_err(|_| DispatchError::Authority)?;
                let current = proof.clone();
                Ok(AuthorityLease::checking(
                    (proof, binding),
                    tokio::time::Instant::now() + remaining,
                    move || {
                        current.current()
                            && !stop.is_cancelled()
                            && read.as_ref().is_none_or(|s| s.current())
                    },
                ))
            })
            .await
            .map_err(|_| DispatchError::Authority)?
        })
    }
}
#[async_trait]
impl RouteAuthority for StorePeerAuthority {
    fn origin(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        held: &AuthorityLease,
    ) -> Result<RouteOrigin, DispatchError> {
        let authority = held
            .authority::<StoreInvocationAuthority>()
            .ok_or(DispatchError::Authority)?;
        let grant = authority
            .guard::<Arc<Grant>>()
            .ok_or(DispatchError::Authority)?;
        if grant.policy != self.id
            || !grant.proof.current()
            || self.stop.is_cancelled()
            || !authority.binding().matches(&c.principal)
            || c.token_id.as_deref() != Some(authority.binding().credential_id())
            || c.issued_at != grant.credential.issued_at
            || grant.request.device != device(d)
            || i.as_str() != c.principal.subject
        {
            return Err(DispatchError::Authority);
        }
        let mut request = grant.request.clone();
        request.credentials = vec![authority.binding().credential_id().into()];
        request.command = PeerCommand::Binding;
        // The transport separately retains the exact existing AuthorityLifetime,
        // including its key/credential retirement watch. This is metadata only.
        Ok(RouteOrigin::new(self.stop.child_token(), request))
    }
    async fn delivery(
        &self,
        c: &ValidatedBearer,
        d: &Device,
        i: &Identifier,
        origin: &RouteOrigin,
        e: &Envelope,
    ) -> Result<AuthorityLease, DispatchError> {
        self.delivery_body(c, d, i, origin, e).await
    }
}
