//! Execute once under the issued ledger lease and retain the observation through settlement.
use super::*;

enum Observed {
    Streams(rvoip_uctp::v2::native_subscriptions::NativeSubscriptionOutcome),
    Codecs(rvoip_uctp::v2::native_negotiation::NativeOfferOutcome),
    Gates(rvoip_uctp::v2::native_control::NativeControlOutcome),
}

impl Runtime {
    pub(super) async fn apply_ledger_control(self: Arc<Self>, attempt: Attempt) {
        let Attempt {
            a,
            credential,
            physical,
            native,
            id,
            plan,
            lease,
            started,
            tx,
            kind,
        } = attempt;
        let store = &self.media.store;
        let seconds = (lease.expires_at() - chrono::Utc::now().timestamp()).max(0) as u64;
        let deadline = Instant::now() + Duration::from_secs(seconds);
        let mut capability = None;
        let mut response_error = None;
        let changed_routes = (!matches!(kind, Control::End | Control::Quality)).then(|| id.clone());
        let captured = 'captured: {
            let mut preparation_stage = "stream-invocation";
            let ready = self
                .native_preflight(&a, deadline, || {
                    preparation_stage = "stream-invocation";
                    let invocation = plan
                        .clone()
                        .map(|plan| {
                            self.media
                                .stream_invocation(a.clone(), plan, &lease, deadline)
                        })
                        .transpose()?;
                    preparation_stage = "original-attempt";
                    store.validate_native_stream_attempt(&credential, proof(&a)?, &lease)?;
                    preparation_stage = "physical-source";
                    physical.validate(
                        &a,
                        a.authority::<StoreInvocationAuthority>()
                            .ok_or_else(Error::forbidden)?,
                    )?;
                    preparation_stage = "physical-lifetime";
                    if physical.lifetime.is_cancelled() || self.stop.is_cancelled() {
                        return Err(Error::forbidden());
                    }
                    let quality_invocation = if kind == Control::Quality {
                        preparation_stage = "quality-invocation";
                        Some(crate::canonical_native_quality::Invocation::prepare(
                            &self,
                            a.clone(),
                            crate::canonical_native_streams::metadata::Source::Ledger(&lease),
                            &physical,
                            deadline,
                        )?)
                    } else {
                        None
                    };
                    let advertisement = if kind == Control::Advertise {
                        preparation_stage = "capability-invocation";
                        Some(crate::canonical_native_capabilities::Received::prepare(
                            &self,
                            a.clone(),
                            crate::canonical_native_streams::metadata::Source::Ledger(&lease),
                            &physical,
                            deadline,
                        )?)
                    } else {
                        None
                    };
                    Ok((invocation, quality_invocation, advertisement))
                })
                .await;
            let (invocation, quality_invocation, advertisement) = match ready {
                Ok(v) => v,
                Err(e) => {
                    tracing::debug!(target: "connect_service::native_stream_preparation", stage = preparation_stage,
                    code = %e.code, "Native stream invocation preparation refused before media IO");
                    tracing::debug!(target: "connect_service::canonical_native_streams", code=%e.code, "Native stream invocation preparation refused");
                    break 'captured CapturedStreamOutcome::NoEffect(lease.without_effect(e));
                }
            };
            if let Some(Plan::Subscriptions(subscription)) = plan.as_ref() {
                if subscription.changes_resources() {
                    // Transfer this same admitted worker and exact attempt. Its
                    // resource wait must not retain the original planning readers.
                    let Some(invocation) = invocation else {
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(Error::forbidden()),
                        );
                    };
                    drop(quality_invocation);
                    drop(advertisement);
                    self.clone()
                        .subscription_resource_worker(
                            a,
                            physical,
                            credential,
                            id,
                            subscription.clone(),
                            invocation,
                            lease,
                            started,
                            deadline,
                            tx,
                        )
                        .await;
                    return;
                }
            }
            // Media and quality receipts capture actual returned outcomes. A
            // capability receipt instead captures the verified declaration above;
            // replacement is metadata, committed atomically with its operation.
            // Possible media IO stays uncertain; definite local refusal does not.
            let receipt = if let Some(received) = &advertisement {
                if !received.current() {
                    break 'captured CapturedStreamOutcome::NoEffect(
                        lease.without_effect(Error::forbidden()),
                    );
                }
                match native.declare_native_capabilities(&self.core, &id, &a, received) {
                    Ok(observed) => {
                        capability = Some((
                            Arc::new(observed),
                            received.entry(),
                            lease.record_id().to_owned(),
                        ));
                    }
                    Err(error) => {
                        // This synchronous local metadata setter returns errors only
                        // before commit. Interrupted calls remain uncertain instead.
                        let problem = match error {
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                                Error::new("conflict", "Native declaration revision conflicts")
                            }
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Unsupported => {
                                Error::new(
                                    "unsupported-media-profile",
                                    "Native declaration profile is unsupported",
                                )
                            }
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Capacity => {
                                Error::new(
                                    "capacity-exceeded",
                                    "Native declaration capacity exceeded",
                                )
                            }
                            _ => Error::forbidden(),
                        };
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(problem),
                        );
                    }
                }
                lease.advertisement_received()
            } else if let Some(invocation) = quality_invocation {
                match native.configure_native_quality(&id, &a, &invocation) {
                    Ok(interval_ms) => lease.quality_configured(interval_ms),
                    Err(error) => {
                        // Returned errors precede this synchronous local setter's
                        // commit. A panic/interruption still leaves its attempt
                        // uncertain rather than reconstructing or repeating it.
                        let problem = match error {
                            rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                                Error::new("conflict", "Native quality revision conflicts")
                            }
                            _ => Error::forbidden(),
                        };
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(problem),
                        );
                    }
                }
            } else if let Some(invocation) = invocation {
                // Bind metadata observation to the actual installed controller
                // BEFORE Core runs, not to a post-hoc revision/binding read.
                // Without an observer the commit could not be described later.
                let subscription_observation = if kind == Control::Selection {
                    let observation = native
                        .media_controller(&id)
                        .ok()
                        .and_then(|owner| invocation.begin_subscription_observation(&owner));
                    if observation.is_none() {
                        break 'captured CapturedStreamOutcome::NoEffect(
                            lease.without_effect(Error::forbidden()),
                        );
                    }
                    observation
                } else {
                    None
                };
                let outcome = tokio::select! {
                    r=async {
                        if kind == Control::Gates {native.control_native_media(&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Gates)}
                        else if kind == Control::Codecs {native.renegotiate_native_codecs(&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Codecs)}
                        else {native.subscribe_native_media(&self.core,&id,a.clone(),invocation.clone(),deadline).await.map(Observed::Streams)}
                    }=>r,
                    _=self.stop.cancelled()=>Err(rvoip_uctp::v2::native_negotiation::NativeOfferError::Cancelled),
                };
                let historical = match (&outcome, subscription_observation.as_ref()) {
                    (Ok(Observed::Streams(outcome)), Some(observation)) => {
                        observation.unchanged_av(lease.expected_revision(), outcome.revision)
                    }
                    _ => None,
                };
                if outcome.is_ok() {
                    invocation.remember_confirmed_selection();
                }
                drop(invocation);
                match outcome {
                    Ok(Observed::Gates(outcome)) => {
                        match gate_streams(&outcome.streams, lease.generation()) {
                            Ok(streams) => lease.gates_committed(outcome.revision, streams),
                            Err(error) => {
                                response_error = Some(error);
                                break 'captured CapturedStreamOutcome::Uncertain(lease);
                            }
                        }
                    }
                    Ok(Observed::Streams(outcome)) => {
                        let Some(bindings) = subscription_observation.and_then(|observation| {
                            committed_projection(
                                &observation,
                                lease.expected_revision(),
                                outcome.revision,
                            )
                        }) else {
                            break 'captured CapturedStreamOutcome::Uncertain(lease);
                        };
                        subscription_observation::capture(lease, &a, outcome, historical, bindings)
                    }
                    Ok(Observed::Codecs(outcome)) => match codec_bindings(&outcome.bindings) {
                        Ok(bindings) => lease.codecs_committed(outcome.revision, bindings),
                        Err(error) => {
                            response_error = Some(error);
                            break 'captured CapturedStreamOutcome::Uncertain(lease);
                        }
                    },
                    Err(error) => {
                        tracing::debug!(?error, operation_record = %lease.record_id(),
                        operation = a.envelope().scope(Scope::Operation),
                        connection = %id, command = a.envelope().kind(),
                        "Native stream engine outcome remains uncertain");
                        break 'captured CapturedStreamOutcome::Uncertain(lease);
                    }
                }
            } else {
                let outcome = tokio::select! {
                    r=self.core.end_connection(id.clone(),rvoip_core::EndReason::Normal)=>r.map_err(|_| Error::new("reconciliation-required", "Native termination is uncertain")),
                    _=self.stop.cancelled()=>Err(Error::forbidden()),
                    _=tokio::time::sleep_until(deadline)=>Err(Error::new("reconciliation-required", "Native termination is uncertain")),
                };
                if outcome.is_err() || native.is_connection_live(&id) {
                    break 'captured CapturedStreamOutcome::Uncertain(lease);
                }
                let absent = crate::canonical_native::Absent {
                    natives: self.media_adapters(),
                    id,
                    generation: lease.generation(),
                };
                lease.ended(&absent)
            };
            let receipt = match receipt {
                Ok(v) => v,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            };
            CapturedStreamOutcome::Committed(receipt)
        };
        let refresh_routes =
            changed_routes.filter(|_| matches!(&captured, CapturedStreamOutcome::Committed(_)));
        let first = captured.record(store);
        match first {
            Ok(record) => {
                let response = response_error.take().map_or_else(
                    || {
                        Ok(crate::canonical_native::Reply {
                            record,
                            answered: false,
                        })
                    },
                    Err,
                );
                let _ = tx.send(response);
                drop(a);
                drop(physical);
                drop(credential);
                if let Some(id) = &refresh_routes {
                    self.refresh_native_quic_routes(id);
                }
                if let Some((declaration, entry, record)) = capability.take() {
                    self.publish_capability(declaration, entry, record).await;
                }
                return;
            }
            Err(error) => {
                tracing::debug!(code=%error.code,"Native stream outcome awaits durable recording");
                let response = response_error.take().map_or_else(
                    || {
                        Ok(crate::canonical_native::Reply {
                            record: started,
                            answered: false,
                        })
                    },
                    Err,
                );
                let _ = tx.send(response);
            }
        }
        // Original command readers are bounded to control. This owned job now
        // retains only the captured outcome while storage recovers.
        // The same admitted worker remains owned; no second job or effect is started.
        drop(a);
        drop(physical);
        drop(credential);
        let recorded = match captured {
            CapturedStreamOutcome::Committed(receipt) if kind == Control::End => {
                settle_completed_native_end(receipt, store, &self.stop).await
            }
            outcome => outcome.settle(store, &self.stop).await,
        };
        if recorded {
            if let Some(id) = &refresh_routes {
                self.refresh_native_quic_routes(id);
            }
            if let Some((declaration, entry, record)) = capability.take() {
                self.publish_capability(declaration, entry, record).await;
            }
        }
    }
}
