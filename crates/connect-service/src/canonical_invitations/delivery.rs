//! Resolve committed invitation targets and issue at most one exchange per target.
use super::*;
use rvoip_uctp::v2::Identifier;
use std::sync::Weak;
mod queue;

pub(crate) fn invitation_frame(source: &Source) -> Result<Envelope> {
    let offer = &source.offer;
    Envelope::from_value(json!({
        "v":2, "type":"session.invite", "id":format!("env_{}", uuid::Uuid::new_v4().simple()),
        "ts":chrono::Utc::now(), "cid":offer.conversation_id, "sid":offer.session_id,
        "operation_id":source.invitation_id(),
        "payload":{
            "from":offer.issuer.participant, "to":[source.target_participant_id()],
            "medium":offer.medium, "intent":offer.intent, "capabilities_offer":offer.capabilities_offer
        }
    }))
    .map_err(|_| Error::storage())
}

struct Job {
    runtime: crate::back_reference::BackRef<crate::canonical_runtime::Runtime>,
    id: String,
}
impl Drop for Job {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade() {
            if let Ok(mut jobs) = runtime.invitation_jobs.lock() {
                jobs.remove(&self.id);
            }
        }
    }
}
impl Service {
    /// Observe one committed invitation through the installed owner and
    /// the same target, envelope and credential checks used for delivery.
    #[cfg(feature = "test-support")]
    pub fn canonical_invitation_slots_for_test(
        &self,
        session: &str,
        record: &str,
        credential: &str,
    ) -> Result<Vec<serde_json::Value>> {
        let actor = self.store.authenticate(credential)?;
        let owner = self.delivery_index()?;
        let batch = owner.batch(session, record).ok_or_else(Error::forbidden)?;
        let visible = batch
            .iter()
            .filter(|source| source.target_identity_id() == actor.identity_id.as_str())
            .map(|source| {
                self.invitation_turn(source)?;
                let frame = invitation_frame(source)?;
                let _flight = owner.flight(
                    &actor.identity_id,
                    &frame,
                    Visibility::Invite(source.clone()),
                )?;
                let read = owner
                    .read(&actor.identity_id, &frame)
                    .ok_or_else(Error::forbidden)?;
                if !read.allows(
                    &actor,
                    Some((source.target_participant_id(), source.target.epoch)),
                ) {
                    return Err(Error::forbidden());
                }
                Ok(json!({
                    "identity_id":source.target_identity_id(),
                    "target_participant_id":source.target_participant_id(),
                    "target_membership_epoch":source.target.epoch,
                    "from_identity_id":source.offer.issuer.identity,
                    "conversation_id":source.offer.conversation_id,
                    "session_id":source.offer.session_id,
                    "invitation_id":source.invitation_id(),
                    "operation_id":source.offer.operation,
                    "payload":frame.original()["payload"],
                }))
            })
            .collect::<Result<Vec<_>>>()?;
        if visible.is_empty() {
            return Err(Error::forbidden());
        }
        Ok(visible)
    }

    pub(crate) async fn queue_session_invitations(
        self: &Arc<Self>,
        session_id: String,
        record_id: String,
        caller: Option<Caller>,
    ) -> Result<()> {
        let Some(runtime) = self.canonical_runtime.get().cloned() else {
            return Ok(());
        };
        let Some(registry) = runtime.routes.get().cloned() else {
            return Ok(());
        };
        let Some(batch) = self.delivery_index()?.batch(&session_id, &record_id) else {
            return Ok(());
        };
        if let (Some(caller), Some(source)) = (caller, batch.first()) {
            runtime
                .invitation_callers
                .lock()
                .map_err(|_| Error::storage())?
                .register(&registry, source, &caller, self.store.limits().connections)?;
        }
        let service = Arc::downgrade(self);
        let stop = runtime.stop.clone();
        let installation = runtime.session_namespace.as_str().to_owned();
        let owner = Arc::downgrade(&runtime);
        let mut work = runtime.work.lock().map_err(|_| Error::storage())?;
        runtime.reap_control_work(&mut work);
        if stop.is_cancelled() {
            return Ok(());
        }
        queue::dispatch(
            &mut work,
            self.store.limits().connections,
            batch.len(),
            move |index| {
                let source = batch[index].clone();
                let service = service.clone();
                let owner = owner.clone();
                let registry = registry.clone();
                let installation = installation.clone();
                let stop = stop.clone();
                async move {
                    let (Some(service), Some(runtime)) = (service.upgrade(), owner.upgrade())
                    else {
                        return;
                    };
                    if stop.is_cancelled() {
                        return;
                    }
                    if let Some(value) = source.resolved() {
                        if let Resolution::Decided(outcome) = value.as_ref() {
                            let _ = service.relay_session_decision(&source, outcome).await;
                        }
                        return;
                    }
                    let id = format!(
                        "{}:{}",
                        source.invitation_id(),
                        source.target_participant_id()
                    );
                    {
                        let Ok(mut jobs) = runtime.invitation_jobs.lock() else {
                            return;
                        };
                        if !jobs.insert(id.clone()) {
                            return;
                        }
                    }
                    let _job = Job {
                        runtime: owner.into(),
                        id,
                    };
                    drop(runtime);
                    let _ = service
                        .run_session_invitation(registry, installation, source, stop)
                        .await;
                }
            },
        );
        Ok(())
    }
    async fn run_session_invitation(
        self: &Arc<Self>,
        registry: Arc<ReachabilityRegistry>,
        installation: String,
        source: Source,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        let identity = Identifier::try_from(source.target_identity_id().to_owned())
            .map_err(|_| Error::forbidden())?;
        let owner = rvoip_auth_core::PrincipalOwnershipKey {
            issuer: Some("connect-local".into()),
            tenant: Some(installation),
            subject: identity.as_str().into(),
        };
        let routes = registry
            .routes_for(&owner, &identity)
            .map_err(|_| Error::forbidden())?;
        // The route's delivery policy still verifies the actual credential
        // and checks each field against its own current, scoped source.
        let template = invitation_frame(&source)?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut pending = tokio::task::JoinSet::new();
        for route in routes {
            // Each live physical route has an independent submission ticket.
            let mut frame = template.original().clone();
            frame["id"] = json!(format!("env_{}", uuid::Uuid::new_v4().simple()));
            let request = Envelope::from_value(frame).map_err(|_| Error::storage())?;
            let service = self.clone();
            let source = source.clone();
            let stop = stop.clone();
            pending.spawn(async move {
                let result = service
                    .wait_session_invitation(&route, &source, request, deadline, stop)
                    .await;
                (route, result)
            });
        }
        while let Some(result) = tokio::select! {biased;_=stop.cancelled()=>return Err(Error::forbidden()), result=pending.join_next()=>result}
        {
            if let Ok((route, Ok(reply))) = result {
                let outcome = match reply {
                    Reply::Saved(saved) => saved,
                    Reply::Physical((observed, pending)) => {
                        let request_id = observed.request_id().as_str().to_owned();
                        match self
                            .commit_session_invitation(source.clone(), observed, pending)
                            .await
                        {
                            Ok(committed) => {
                                self.notify_changed();
                                committed
                            }
                            // A cancellation or another decision can win after
                            // response verification but before this commit.
                            Err(_) => match self
                                .resolved_invitation(&source, Some((&route, &request_id)))
                                .await
                            {
                                Ok(saved) => saved,
                                Err(_) => continue,
                            },
                        }
                    }
                };
                return self.relay_session_decision(&source, &outcome).await;
            }
        }
        Err(Error::new(
            "unavailable",
            "No current invitation decision observed",
        ))
    }
}
