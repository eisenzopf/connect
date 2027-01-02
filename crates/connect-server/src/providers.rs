//! Owned provider worker. One request per job, serialized chat context.
use connect_connector_api::DeliveryRequest;
use connect_connectors::{Connector, Failure, Telnyx, Vapi};
use connect_service::Service;
use futures_util::FutureExt;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Debug, PartialEq, Eq)]
enum Wake {
    Stop,
    Queue,
    Renew,
}

async fn wait_for_work(
    cancelled: &CancellationToken,
    queue: &tokio::sync::Notify,
    renewal: Option<tokio::time::Instant>,
) -> Wake {
    let deadline = async {
        match renewal {
            Some(at) => tokio::time::sleep_until(at).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        _ = cancelled.cancelled() => Wake::Stop,
        _ = queue.notified() => Wake::Queue,
        _ = deadline => Wake::Renew,
    }
}

pub struct Worker {
    stop: CancellationToken,
    role: Arc<connect_store::ProviderWorkerOwnership>,
    // Present only when a connector can answer a status question.
    check: Option<Arc<tokio::sync::Notify>>,
    tasks: Vec<tokio::task::JoinHandle<anyhow::Result<()>>>,
}
/// One explicit status pass reads at most this many original sends.
const STATUS_PASS: usize = 64;
impl Worker {
    pub async fn start(service: Arc<Service>) -> anyhow::Result<Self> {
        let mut drivers: Vec<Arc<dyn Connector>> = Vec::new();
        if let Some(key) = crate::secrets::optional("TELNYX_API_KEY")? {
            drivers.push(Arc::new(Telnyx::new(
                key.expose(),
                connect_connectors::telnyx_api_base()?.as_str(),
            )?));
        }
        if let Some(key) = crate::secrets::optional("VAPI_PRIVATE_KEY")? {
            drivers.push(Arc::new(Vapi::new(
                key.expose(),
                connect_connectors::vapi_api_base()?.as_str(),
            )?));
        }
        anyhow::ensure!(
            !drivers.is_empty(),
            "Provider worker requires TELNYX_API_KEY or VAPI_PRIVATE_KEY"
        );
        let authority = crate::sms_authority::Authority::from_env()?;
        Self::compose(
            service,
            drivers,
            authority.map(|policy| Arc::new(policy) as Arc<dyn crate::SmsPolicy>),
            true,
            None,
        )
        .await
    }
    /// Public adapter boundary also used by deterministic integration fixtures.
    pub async fn with_drivers(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
    ) -> anyhow::Result<Self> {
        Self::compose(service, drivers, None, false, None).await
    }
    /// Compose another authenticated enrollment service without provider-specific
    /// consent branches. Agents cannot invoke this protected composition boundary.
    pub async fn with_policy(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
        authority: Option<Arc<dyn crate::SmsPolicy>>,
    ) -> anyhow::Result<Self> {
        let expire = authority.is_some();
        Self::compose(service, drivers, authority, expire, None).await
    }
    pub async fn with_endpoint_routes(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
        operator: String,
        bindings: Vec<connect_store::ProviderMessageEndpoint>,
        authority: Option<Arc<dyn crate::SmsPolicy>>,
        expire: bool,
    ) -> anyhow::Result<Self> {
        Self::with_configured_endpoint_routes(
            service,
            drivers,
            operator,
            bindings,
            vec![],
            authority,
            expire,
        )
        .await
    }
    /// Protected startup route plans; callers supply public resource IDs, never
    /// write the application database. All routes remain disabled until bound.
    pub async fn with_configured_endpoint_routes(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
        operator: String,
        bindings: Vec<connect_store::ProviderMessageEndpoint>,
        routes: Vec<connect_store::Route>,
        authority: Option<Arc<dyn crate::SmsPolicy>>,
        expire: bool,
    ) -> anyhow::Result<Self> {
        Self::with_configured_accounts(
            service,
            drivers,
            operator,
            bindings,
            routes,
            authority,
            expire,
            &Default::default(),
        )
        .await
    }
    /// The same, with the connectors whose account the operator marked as
    /// receive-only. Such a connector must receive and must not be able to
    /// send; every other connector must be able to send.
    #[allow(clippy::too_many_arguments)]
    pub async fn with_configured_accounts(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
        operator: String,
        bindings: Vec<connect_store::ProviderMessageEndpoint>,
        routes: Vec<connect_store::Route>,
        authority: Option<Arc<dyn crate::SmsPolicy>>,
        expire: bool,
        receive_only: &std::collections::BTreeSet<String>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            routes.len() <= bindings.len()
                && routes.iter().enumerate().all(|(i, r)| r.enabled
                    && routes[..i].iter().all(|old| old.id != r.id)
                    && bindings
                        .iter()
                        .any(|p| p.route_id == r.id && p.connector == r.connector)),
            "Message route plan differs from selected Endpoint bindings"
        );
        anyhow::ensure!(
            !bindings.is_empty(),
            "Message hosting requires explicit Endpoint routes"
        );
        let mut seen = std::collections::BTreeSet::new();
        for driver in &drivers {
            anyhow::ensure!(
                seen.insert(driver.name().to_owned()),
                "One message account per connector must be selected explicitly"
            );
            let manifest = driver.manifest();
            let sends = manifest
                .operations
                .contains(&connect_connector_api::manifest::ConnectorOperation::MessageSend);
            if receive_only.contains(driver.name()) {
                anyhow::ensure!(
                    manifest.messaging
                        && !sends
                        && manifest.operations.contains(
                            &connect_connector_api::manifest::ConnectorOperation::MessageReceive
                        ),
                    "A receive-only message account requires a connector that receives and cannot send"
                );
            } else {
                anyhow::ensure!(
                    manifest.messaging && sends,
                    "Canonical message routes require sending capability"
                );
            }
        }
        for p in &bindings {
            let driver = drivers
                .iter()
                .find(|d| d.name() == p.connector)
                .ok_or_else(|| {
                    anyhow::anyhow!("Endpoint route has no configured message account")
                })?;
            driver
                .manifest()
                .validate_account_reference(&driver.configuration(), &p.secret_reference)
                .map_err(|_| {
                    anyhow::anyhow!("Endpoint route differs from selected account reference")
                })?;
        }
        Self::compose(
            service,
            drivers,
            authority,
            expire,
            Some((operator, bindings, routes)),
        )
        .await
    }
    async fn compose(
        service: Arc<Service>,
        drivers: Vec<Arc<dyn Connector>>,
        authority: Option<Arc<dyn crate::SmsPolicy>>,
        expire: bool,
        endpoint_routes: Option<(
            String,
            Vec<connect_store::ProviderMessageEndpoint>,
            Vec<connect_store::Route>,
        )>,
    ) -> anyhow::Result<Self> {
        let mut registry = connect_connector_api::manifest::Registry::default();
        let mut contracts = Vec::new();
        // Validate the entire composition before changing registration or claiming work.
        for driver in &drivers {
            let manifest = driver.manifest();
            let descriptor = driver.descriptor();
            manifest.validate_descriptor(descriptor)?;
            anyhow::ensure!(
                driver.name() == descriptor.name,
                "Connector name differs from descriptor"
            );
            manifest.validate_configuration(&driver.configuration())?;
            anyhow::ensure!(
                driver.readiness() == connect_connector_api::manifest::Readiness::Ready,
                "Connector is not ready"
            );
            registry.register(manifest.clone())?;
            contracts.push((descriptor, manifest));
        }
        let setup_store = service.store.clone();
        let setup_contracts = contracts.clone();
        let selected_routes = endpoint_routes
            .as_ref()
            .map(|(_, p, _)| p.iter().map(|p| p.route_id.clone()).collect::<Vec<_>>());
        let queue = Arc::new(tokio::sync::Notify::new());
        let signal = queue.clone();
        let scope = selected_routes.clone();
        let role = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
            let role = setup_store.acquire_provider_worker()?;
            if expire {
                setup_store.expire_sms_authorities()?;
            }
            for (descriptor, manifest) in &setup_contracts {
                setup_store.register_connector_manifest(*descriptor, manifest)?;
            }
            if let Some((operator, bindings, routes)) = &endpoint_routes {
                // The owned worker role excludes another dispatcher. New or
                // replayed route plans cannot dispatch before current verified
                // Endpoint/account binding succeeds; refusal leaves them dormant.
                for route in routes {
                    let mut dormant = route.clone();
                    dormant.enabled = false;
                    setup_store.configure_route(operator, &dormant)?;
                }
                setup_store.bind_provider_message_endpoints(operator, bindings)?;
                for route in routes {
                    setup_store.configure_route(operator, route)?;
                }
            }
            setup_store.recover_provider_jobs()?;
            setup_store.register_provider_queue_wake(&role, scope.as_deref(), &signal)?;
            Ok(role)
        })
        .await??;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let owned_role = role.clone();
        let readable: Vec<_> = drivers
            .iter()
            .zip(&contracts)
            .filter(|(_, (_, manifest))| can_check(manifest))
            .map(|(driver, _)| driver.clone())
            .collect();
        let mut tasks = Vec::new();
        let check = (!readable.is_empty()).then(|| {
            let requested = Arc::new(tokio::sync::Notify::new());
            tasks.push(crate::worker::spawn(
                service.readiness.clone(),
                "provider-status",
                stop.clone(),
                check_when_requested(
                    service.clone(),
                    role.clone(),
                    readable,
                    requested.clone(),
                    stop.clone(),
                ),
            ));
            requested
        });
        let task = crate::worker::spawn(
            service.readiness.clone(),
            "provider-delivery",
            stop.clone(),
            async move {
                let mut next_refresh = tokio::time::Instant::now();
                // Drain at startup, including jobs queued before registration.
                let mut drain = true;
                loop {
                    if cancelled.is_cancelled() {
                        break;
                    }
                    if !drain {
                        match wait_for_work(
                            &cancelled,
                            &queue,
                            authority.as_ref().map(|_| next_refresh),
                        )
                        .await
                        {
                            Wake::Stop => break,
                            Wake::Queue => drain = true,
                            Wake::Renew => (),
                        }
                    }
                    if let Some(authority) = &authority {
                        if tokio::time::Instant::now() >= next_refresh {
                            let result = tokio::select! {
                                _ = cancelled.cancelled() => break,
                                value = crate::synchronize_sms_policy(authority.as_ref(), service.store.clone()) => value,
                            };
                            if result.is_err() {
                                tracing::warn!(
                                "SMS enrollment refresh failed; stale grants expire automatically"
                            );
                            }
                            next_refresh = tokio::time::Instant::now()
                                + Duration::from_secs(connect_store::SMS_LEASE_SECONDS as u64 / 3);
                        }
                    }
                    // Renewals must not rescan an idle queue. A permit already
                    // present is covered by the impending read. Never clear a
                    // permit after that read, even if the result was empty.
                    if !drain {
                        continue;
                    }
                    let _ = queue.notified().now_or_never();
                    // A claim that finds a conversation's authority held is
                    // asked again, like the admission below.
                    let job = loop {
                        let store = service.store.clone();
                        let routes = selected_routes.clone();
                        let job = tokio::task::spawn_blocking(move || match routes {
                            Some(ids) => store.claim_provider_job_for_routes(&ids),
                            None => store.claim_provider_job(),
                        })
                        .await;
                        match job {
                            Ok(Err(error))
                                if error.code == "authority-busy" && !cancelled.is_cancelled() => {}
                            other => break other,
                        }
                    };
                    match job {
                        Ok(Ok(Some(job))) => {
                            let configuration = drivers
                                .iter()
                                .find(|d| d.name() == job.route.connector)
                                .map(|d| d.configuration())
                                .unwrap_or_default();
                            // A busy Store is asked again; each attempt waits
                            // inside the Store, so this is no timer loop.
                            let permit = loop {
                                let admission_store = service.store.clone();
                                let admission_job = job.clone();
                                let admission_role = owned_role.clone();
                                let configuration = configuration.clone();
                                let permit = tokio::task::spawn_blocking(move || {
                                    admission_store.admit_configured_provider_dispatch(
                                        &admission_role,
                                        &admission_job,
                                        &connect_store::AuthorityWait::new(Duration::from_secs(2)),
                                        &configuration,
                                    )
                                })
                                .await;
                                match permit {
                                    Ok(Err(error))
                                        if error.code == "authority-busy"
                                            && !cancelled.is_cancelled() => {}
                                    other => break other,
                                }
                            };
                            let permit=match permit {
                                Ok(Ok(permit))=>permit,
                                Ok(Err(error)) if matches!(error.code.as_str(),"forbidden"|"unauthorized"|"conflict")=>{
                                    let rejected_store=service.store.clone();let rejected_job=job.clone();
                                    tokio::task::spawn_blocking(move||rejected_store.reject_provider_claim(&rejected_job)).await??;
                                    service.notify_changed(); continue;
                                },
                                _=>anyhow::bail!("Provider dispatch authority unavailable; retained claim requires recovery"),
                            };

                            let request = DeliveryRequest {
                                target: job.route.target.clone(),
                                source: job.route.source.clone(),
                                body: job.body.clone(),
                                previous_chat_id: job.previous_chat_id.clone(),
                                context: job.context.clone(),
                            };
                            let selected = drivers.iter().zip(contracts.iter()).find(
                                |(_, (descriptor, _))| descriptor.name == job.route.connector,
                            );
                            let result = async { if let Some((driver, (_, manifest))) = selected {
                                if !manifest.operations.contains(
                                    &connect_connector_api::manifest::ConnectorOperation::MessageSend,
                                ) || manifest
                                    .validate_address(&request.target, request.source.as_deref())
                                    .is_err()
                                    || request.body.len() > manifest.limits.message_bytes
                                    || request.context.as_ref().is_some_and(|v| {
                                        !manifest.context || v.len() > manifest.limits.context_bytes
                                    })
                                {
                                    Err(Failure::Rejected)
                                } else {
                                    tokio::select! {
                                        _ = cancelled.cancelled() => Err(Failure::Uncertain),
                                        result = tokio::time::timeout(Duration::from_secs(35), driver.deliver_observed(&job.id, &request, permit)) => {
                                            result.unwrap_or(Err(Failure::Uncertain))
                                        },
                                    }
                                }
                            } else {
                                Err(Failure::Rejected)
                            } }.await;
                            // An adapter response belongs only to the claimed attempt.
                            // Do not let a malformed receipt select another durable
                            // job. Dispatch may already have succeeded, so retain the
                            // original ID as uncertain for read-only reconciliation.
                            let result = result.and_then(|receipt| {
                                if receipt.observation.mutation_id == job.id {
                                    Ok(receipt)
                                } else {
                                    Err(Failure::Uncertain)
                                }
                            });
                            let observed = result.unwrap_or_else(|failure| {
                                connect_connector_api::lifecycle::message_attempt(
                                    &job.id,
                                    Err(failure),
                                )
                            });
                            // A busy Store is asked again; each attempt waits
                            // inside the Store, so this is no timer loop.
                            let saved = loop {
                                let store = service.store.clone();
                                let connector = job.route.connector.clone();
                                let observed = observed.clone();
                                let saved = tokio::task::spawn_blocking(move || {
                                    store
                                        .apply_connector_receipt(&connector, &observed)
                                        .map(|_| ())
                                })
                                .await;
                                match saved {
                                    Ok(Err(error))
                                        if error.code == "authority-busy"
                                            && !cancelled.is_cancelled() => {}
                                    other => break other,
                                }
                            };
                            match saved {
                                Ok(Ok(())) => {}
                                // The Store refused this one result, whatever the
                                // reason (a full limit is answered as unavailable
                                // storage). The job stays admitted and is never sent
                                // again; it is settled as uncertain when the
                                // installation next starts. Other senders' work
                                // goes on; a Store that cannot be read at all ends
                                // the worker at the next claim.
                                Ok(Err(error)) => {
                                    tracing::warn!(
                                        code = %error.code,
                                        "Provider result not recorded; the job stays admitted"
                                    );
                                }
                                Err(_) => {
                                    tracing::warn!(
                                "Provider result not committed; stopping worker with uncertain job"
                            );
                                    anyhow::bail!(
                                        "Provider result not committed; recover uncertain work"
                                    );
                                }
                            }
                            service.notify_changed();
                        }
                        Ok(Ok(None)) => drain = false,
                        _ => {
                            tracing::warn!("Provider storage unavailable; stopping worker");
                            anyhow::bail!("Provider storage unavailable");
                        }
                    }
                }
                Ok(())
            },
        );
        tasks.push(task);
        Ok(Self {
            stop,
            role,
            check,
            tasks,
        })
    }
    /// Explicit host request for one bounded status pass over this
    /// installation's uncertain sends. It carries no job, route or outcome.
    /// A request during a pass starts one more pass after it; others coalesce.
    pub fn request_reconciliation(&self) -> connect_protocol::Result<()> {
        if self.stop.is_cancelled() || self.tasks.iter().any(|task| task.is_finished()) {
            return Err(connect_protocol::Error::new(
                "authority-unavailable",
                "Provider worker is stopping",
            ));
        }
        let Some(check) = &self.check else {
            return Err(connect_protocol::Error::new(
                "unsupported-connector-operation",
                "No configured connector can report the status of a message",
            ));
        };
        check.notify_one();
        Ok(())
    }
    #[cfg(unix)]
    pub(crate) fn checks_status(&self) -> bool {
        self.check.is_some()
    }
    /// Explicit read-only reconciliation of an existing logical attempt. Callers
    /// use the same trusted adapter composition as dispatch; uncertain sends are
    /// never resubmitted to discover their outcome.
    pub async fn reconcile(
        service: &Service,
        driver: &dyn Connector,
        mutation_id: &str,
    ) -> anyhow::Result<connect_connector_api::lifecycle::Apply> {
        Self::reconcile_until(service, driver, mutation_id, &CancellationToken::new()).await
    }
    /// Shutdown ends the provider read. It never abandons a captured answer.
    async fn reconcile_until(
        service: &Service,
        driver: &dyn Connector,
        mutation_id: &str,
        stop: &CancellationToken,
    ) -> anyhow::Result<connect_connector_api::lifecycle::Apply> {
        use connect_connector_api::lifecycle::Verification;
        let (descriptor, manifest) = driver_contract(driver)?;
        anyhow::ensure!(can_check(&manifest), "Connector has no status operation");
        let extension = driver
            .message_extension()
            .ok_or_else(|| anyhow::anyhow!("Connector has no normalized message extension"))?;
        let admission_store = service.store.clone();
        let id = mutation_id.to_owned();
        let connector = driver.name().to_owned();
        let configuration = driver.configuration();
        let admission = tokio::task::spawn_blocking(move || {
            admission_store.register_connector_manifest(descriptor, &manifest)?;
            admission_store.admit_configured_provider_reconciliation(
                &id,
                &connector,
                &connect_store::AuthorityWait::new(Duration::from_secs(2)),
                &configuration,
            )
        })
        .await??;
        let id = admission.job.id;
        let deadline = admission.permit.deadline();
        let receipt = tokio::select! {
            _ = stop.cancelled() => anyhow::bail!("Connector reconciliation stopped"),
            answer = tokio::time::timeout_at(
                deadline.into(),
                extension.message_status(&id, admission.permit),
            ) => answer,
        }
        .map_err(|_| anyhow::anyhow!("Connector reconciliation timed out"))?
        .map_err(|_| anyhow::anyhow!("Connector reconciliation unavailable"))?;
        anyhow::ensure!(
            receipt.observation.mutation_id == id
                && receipt.observation.verification == Verification::Reconciliation,
            "Invalid connector reconciliation"
        );
        let settlement_store = service.store.clone();
        let connector = driver.name().to_owned();
        let applied = tokio::task::spawn_blocking(move || {
            settlement_store.apply_connector_receipt(&connector, &receipt)
        })
        .await??;
        service.notify_changed();
        Ok(applied)
    }
    /// Protected ingress for an adapter-authenticated independent contact.
    /// Route configuration establishes the principal; provider IDs do not.
    pub fn receive(
        service: &Service,
        driver: &dyn Connector,
        route_id: &str,
        message: &connect_connector_api::lifecycle::IncomingMessage,
    ) -> anyhow::Result<String> {
        use connect_connector_api::manifest::ConnectorOperation;
        validate_driver(service, driver)?;
        service
            .store
            .require_provider_message_configuration(route_id, &driver.configuration())?;
        let manifest = driver.manifest();
        anyhow::ensure!(
            manifest
                .operations
                .contains(&ConnectorOperation::MessageReceive)
                && message.body.len() <= manifest.limits.message_bytes,
            "Connector incoming message is unsupported or exceeds bounds"
        );
        let id = service
            .store
            .receive_connector_message(driver.name(), route_id, message)?;
        service.notify_changed();
        Ok(id)
    }
    /// Apply a lifecycle callback only after the adapter verifies its exact raw
    /// bytes and binds it to the original logical attempt. Policy, source bounds
    /// and replay handling remain inside the transactional host boundary.
    pub fn observe(
        service: &Service,
        driver: &dyn Connector,
        receipt: &connect_connector_api::lifecycle::MessageReceipt,
    ) -> anyhow::Result<connect_connector_api::lifecycle::Apply> {
        use connect_connector_api::lifecycle::Verification;
        validate_driver(service, driver)?;
        service.store.require_provider_observation_configuration(
            &receipt.observation.mutation_id,
            driver.name(),
            &driver.configuration(),
        )?;
        anyhow::ensure!(
            driver.message_extension().is_some()
                && driver.manifest().messaging
                && receipt.observation.verification == Verification::VerifiedCallback,
            "Connector callback has not been verified"
        );
        let applied = service
            .store
            .apply_connector_receipt(driver.name(), receipt)?;
        service.notify_changed();
        Ok(applied)
    }
    pub async fn shutdown(mut self) -> anyhow::Result<()> {
        self.role.retire();
        self.stop.cancel();
        crate::worker::drain(std::mem::take(&mut self.tasks), Duration::from_secs(5)).await
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        self.role.retire();
        self.stop.cancel();
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}
fn can_check(manifest: &connect_connector_api::manifest::Manifest) -> bool {
    manifest
        .operations
        .contains(&connect_connector_api::manifest::ConnectorOperation::MessageStatus)
}
/// Passes run one after another, only when the host asked for one. A refused or
/// unclear answer leaves the original job uncertain, and nothing is sent again.
async fn check_when_requested(
    service: Arc<Service>,
    role: Arc<connect_store::ProviderWorkerOwnership>,
    drivers: Vec<Arc<dyn Connector>>,
    requested: Arc<tokio::sync::Notify>,
    stop: CancellationToken,
) -> anyhow::Result<()> {
    let names: Vec<_> = drivers.iter().map(|d| d.name().to_owned()).collect();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            _ = requested.notified() => {}
        }
        let (store, role, names) = (service.store.clone(), role.clone(), names.clone());
        let selected = tokio::task::spawn_blocking(move || {
            store.uncertain_provider_jobs(&role, &names, STATUS_PASS)
        })
        .await?;
        let Ok(jobs) = selected else {
            tracing::warn!("Uncertain messages are unavailable; no status was requested");
            continue;
        };
        let (found, mut recorded) = (jobs.len(), 0);
        for (id, connector) in jobs {
            if stop.is_cancelled() {
                return Ok(());
            }
            let Some(driver) = drivers.iter().find(|d| d.name() == connector) else {
                continue;
            };
            if Worker::reconcile_until(&service, driver.as_ref(), &id, &stop)
                .await
                .is_ok()
            {
                recorded += 1;
            }
        }
        tracing::info!(
            found,
            recorded,
            "Finished the requested message status pass"
        );
    }
}

fn validate_driver(service: &Service, driver: &dyn Connector) -> anyhow::Result<()> {
    let (descriptor, manifest) = driver_contract(driver)?;
    service
        .store
        .register_connector_manifest(descriptor, &manifest)?;
    Ok(())
}
fn driver_contract(
    driver: &dyn Connector,
) -> anyhow::Result<(
    connect_connector_api::Descriptor,
    connect_connector_api::manifest::Manifest,
)> {
    let manifest = driver.manifest();
    let descriptor = driver.descriptor();
    manifest.validate_descriptor(descriptor)?;
    anyhow::ensure!(
        driver.name() == descriptor.name,
        "Connector name differs from descriptor"
    );
    manifest.validate_configuration(&driver.configuration())?;
    anyhow::ensure!(
        driver.readiness() == connect_connector_api::manifest::Readiness::Ready,
        "Connector is not ready"
    );
    Ok((descriptor, manifest))
}

#[cfg(test)]
mod queue_tests {
    use super::*;

    #[tokio::test]
    async fn parked_provider_waits_for_a_claim_hint_lease_or_shutdown() {
        let stop = CancellationToken::new();
        let queue = tokio::sync::Notify::new();
        assert!(wait_for_work(&stop, &queue, None).now_or_never().is_none());
        queue.notify_one();
        assert_eq!(wait_for_work(&stop, &queue, None).await, Wake::Queue);
        assert_eq!(
            wait_for_work(&stop, &queue, Some(tokio::time::Instant::now())).await,
            Wake::Renew
        );
        let mut waiting = std::pin::pin!(wait_for_work(&stop, &queue, None));
        assert!(waiting.as_mut().now_or_never().is_none());
        queue.notify_one();
        stop.cancel();
        assert_eq!(waiting.await, Wake::Stop);
    }
}
