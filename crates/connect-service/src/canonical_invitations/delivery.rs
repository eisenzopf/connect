//! Prepare a bounded set of recipients without holding a Store reader
//! while registering callers, selecting routes or waiting for replies.
use super::*;
use connect_store::SessionInvitationOffer;
use rvoip_uctp::v2::Identifier;
use std::sync::Weak;

struct Job {
    runtime: Weak<crate::canonical_runtime::Runtime>,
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
        // One request has one invitation ID, even with many recipients.
        // Register its physical caller before the ACK and before checking
        // for decisions already committed by another delivery.
        let registered = if let Some(caller) = caller {
            let store = self.store.clone();
            let record = record_id.clone();
            let session = session_id.clone();
            let Some(batch) = tokio::task::spawn_blocking(move || {
                store.session_invitation_delivery(&session, &record)
            })
            .await
            .map_err(|_| Error::storage())??
            else {
                return Ok(());
            };
            let source = batch.sources().first().ok_or_else(Error::storage)?;
            runtime
                .invitation_callers
                .lock()
                .map_err(|_| Error::storage())?
                .register(&registry, source, &caller, self.store.limits().connections)?;
            Some(batch)
        } else {
            None
        };
        let service = Arc::downgrade(self);
        let stop = runtime.stop.clone();
        let store = self.store.clone();
        let owner = Arc::downgrade(&runtime);
        let Ok(mut work) = runtime.work.lock() else {
            return Ok(());
        };
        runtime.reap_control_work(&mut work);
        if stop.is_cancelled() || work.len() >= self.store.limits().connections {
            return Ok(());
        }
        work.spawn(async move {
            let loaded = tokio::task::spawn_blocking(move || -> Result<_> {
                let batch = match registered {
                    Some(batch) => batch,
                    None => match store.session_invitation_delivery(&session_id, &record_id)? {
                        Some(batch) => batch,
                        None => return Ok(None),
                    },
                };
                Ok(Some((
                    store.installation_id()?,
                    batch.offer(),
                    batch.resolve(&store)?,
                )))
            })
            .await;
            let Ok(Ok(Some((installation, offer, deliveries)))) = loaded else {
                return;
            };
            for (source, saved) in deliveries {
                let Some(service) = service.upgrade() else {
                    return;
                };
                let Some(runtime) = owner.upgrade() else {
                    return;
                };
                // A saved decision is relayed independently of the original
                // receiver job's lifetime and deduplication slot.
                if let Some(outcome) = saved {
                    let _ = service.relay_session_decision(&source, &outcome).await;
                    continue;
                }
                let id = format!(
                    "{}:{}",
                    source.invitation_id(),
                    source.target_participant_id()
                );
                let Ok(mut jobs) = runtime.invitation_jobs.lock() else {
                    return;
                };
                if jobs.len() >= service.store.limits().connections || !jobs.insert(id.clone()) {
                    continue;
                }
                drop(jobs);
                let job = Job {
                    runtime: Arc::downgrade(&runtime),
                    id,
                };
                let registry = registry.clone();
                let installation = installation.clone();
                let offer = offer.clone();
                let stop = stop.clone();
                let Ok(mut work) = runtime.work.lock() else {
                    return;
                };
                runtime.reap_control_work(&mut work);
                if stop.is_cancelled() || work.len() >= service.store.limits().connections {
                    continue;
                }
                work.spawn(async move {
                    let _job = job;
                    let _ = service
                        .run_session_invitation(registry, installation, source, offer, stop)
                        .await;
                });
            }
        });
        Ok(())
    }
    async fn run_session_invitation(
        self: &Arc<Self>,
        registry: Arc<ReachabilityRegistry>,
        installation: String,
        source: SessionInvitationSource,
        offer: Arc<SessionInvitationOffer>,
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
        let template = Envelope::from_value(json!({
            "v":2, "type":"session.invite", "id":format!("env_{}", uuid::Uuid::new_v4().simple()),
            "ts":chrono::Utc::now(), "cid":offer.conversation_id, "sid":offer.session_id,
            "operation_id":source.invitation_id(),
            "payload":{
                "from":offer.from_participant_id, "to":[source.target_participant_id()],
                "medium":offer.medium, "intent":offer.intent, "capabilities_offer":offer.capabilities_offer
            }
        }))
        .map_err(|_| Error::storage())?;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut pending = tokio::task::JoinSet::new();
        for route in routes {
            let request = template.clone();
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
                    Reply::Saved(saved) => *saved,
                    Reply::Physical((observed, watch)) => {
                        let request_id = observed.request_id().as_str().to_owned();
                        match self
                            .commit_session_invitation(source.clone(), observed, watch.clone())
                            .await
                        {
                            Ok(committed) => {
                                self.notify_changed();
                                committed
                            }
                            // A cancellation or another decision can win after
                            // response verification but before this commit.
                            Err(_) => match self
                                .resolved_invitation(
                                    &source,
                                    Some((&route, &request_id)),
                                    Some(&watch),
                                )
                                .await
                            {
                                Ok(saved) => *saved,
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
