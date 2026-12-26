//! One original subscription attempt across resource-only preparation and activation.
use super::*;
use crate::canonical_media::streams::StreamInvocation;
use rvoip_core::staged_streams::subscription_plan::SelectionChangeSignal;
use rvoip_uctp::v2::native_subscriptions::NativeSubscriptionPlan;
mod current_scene;

impl Runtime {
    pub(super) async fn subscription_resource_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        id: ConnectionId,
        plan: NativeSubscriptionPlan,
        invocation: Arc<StreamInvocation>,
        lease: connect_store::NativeStreamLease,
        started: connect_protocol::transitions::OperationRecord,
        deadline: Instant,
        tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    ) {
        let physical_cancel = physical.lifetime.child_token();
        #[cfg(feature = "test-support")]
        let admission_probe = self
            .media
            .take_preparation_registry_probe_for_test(&format!(
                "subscription-admission:{}",
                a.envelope().scope(Scope::Operation).unwrap_or("")
            ));
        #[cfg(feature = "test-support")]
        let scene_probe = self
            .media
            .take_preparation_registry_probe_for_test(&format!(
                "subscription-scene:{}",
                a.envelope().scope(Scope::Operation).unwrap_or("")
            ));
        let scene_busy_observed = std::sync::atomic::AtomicBool::new(false);
        let mut phase = "stage-resources";
        let work = async {
            let native = self.native_adapter(physical.binding.transport())?;
            // Core staging owns only an abortable local reservation. Keep the
            // same signed operation and deadline across a short readiness race;
            // adapter preparation below is a separate, once-only boundary.
            let stage = || {
                native.stage_native_subscription_resources(
                    &self.core,
                    &id,
                    &a,
                    invocation.clone(),
                    plan.clone(),
                    deadline,
                )
            };
            let original = a.invocation_cancellation();
            let selection = a.envelope().scope(Scope::Session).and_then(|session| {
                self.core
                    .staged_media_selection_clock(&rvoip_core::ids::SessionId::from_string(session))
                    .ok()
            });
            let staged = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = physical_cancel.cancelled() => return Err(Error::forbidden()),
                _ = original.cancelled() => return Err(Error::forbidden()),
                result = stage_before_adapter(deadline, selection, stage) => result.map_err(staging_error)?,
            };
            drop(invocation);
            let original = Arc::try_unwrap(a).map_err(|_| {
                Error::new(
                    "conflict",
                    "Original subscription planning authority remains retained",
                )
            })?;
            // This consumes the exact original command, drops its shared reply
            // reader and performs only its bounded parameter/codec exchange.
            phase = "prepare-parameters";
            let prepared = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                result = staged.prepare(original) => result.map_err(resource_error)?,
            };
            let resource = prepared.authorized();
            #[cfg(feature = "test-support")]
            if let Some(probe) = &admission_probe {
                // Same original worker, after parameter preparation released
                // every domain alias. The fixture may now hold a REAL writer;
                // no permit or error is fabricated by this rendezvous.
                probe.store(1, std::sync::atomic::Ordering::Release);
                let original = resource.invocation_cancellation();
                while probe.load(std::sync::atomic::Ordering::Acquire) == 1 {
                    tokio::select! { biased;
                        _ = self.stop.cancelled() => return Err(Error::forbidden()),
                        _ = physical_cancel.cancelled() => return Err(Error::forbidden()),
                        _ = original.cancelled() => return Err(Error::forbidden()),
                        _ = tokio::time::sleep_until(deadline) => return Err(Error::forbidden()),
                        _ = tokio::time::sleep(Duration::from_millis(1)) => {},
                    }
                }
                if probe.load(std::sync::atomic::Ordering::Acquire) != 2 {
                    return Err(Error::forbidden());
                }
            }
            // Join this original bounded policy acquisition even if its waiter
            // deadline/cancellation expires. Dropping it could detach the host's
            // blocking admission. It may never activate after the original cap.
            phase = "authorize-activation";
            let original = resource.invocation_cancellation();
            use rvoip_core::staged_streams::metadata_release::{self, Refused};
            let release =
                std::sync::Mutex::new(None::<(connect_store::NativeRecoveryWait, Refused)>);
            let take_release = || {
                let (mut wait, core) = release.lock().ok()?.take()?;
                Some(async move {
                    tokio::select! {
                        _ = wait.released(), if wait.blocked() => {},
                        _ = core.released(), if !core.is_empty() => {},
                    }
                })
            };
            let fresh=current_scene::capture(deadline,[&self.stop,&physical_cancel,&original],take_release, || {
            // Type erasure only: this SAME attempt future is awaited and joined
            // by capture; no task, cancellation select or custody is introduced.
            let attempt: std::pin::Pin<Box<dyn std::future::Future<Output = Result<Arc<StreamInvocation>>> + Send + '_>> = Box::pin(async {
            let resumed = resource
                .reauthorize_subscription_resource_preparation_observing(
                    &self.stop,
                    &physical_cancel,
                    deadline,
                    || {
                        #[cfg(feature = "test-support")]
                        if let Some(probe) = &admission_probe {
                            probe.store(3, std::sync::atomic::Ordering::Release);
                        }
                    },
                )
                .await
                .map_err(|_| Error::forbidden())?;
            #[cfg(feature = "test-support")]
            if let Some(probe) = &admission_probe {
                probe.store(4, std::sync::atomic::Ordering::Release);
            }
            let authority = resumed
                .authority::<StoreInvocationAuthority>()
                .ok_or_else(Error::forbidden)?;
            physical.validate(&resource, authority)?;
            if physical.lifetime.is_cancelled()
                || self.stop.is_cancelled()
                || Instant::now() >= deadline
            {
                return Err(Error::forbidden());
            }
            let bound = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            if !Arc::ptr_eq(&bound, &physical.binding) {
                return Err(Error::forbidden());
            }
            #[cfg(feature = "test-support")]
            let scope_custody = if scene_probe.is_some() {
                Some(authority.peer_guard().ok_or_else(Error::forbidden)?.retained_custody_probe_for_test())
            } else {None};
            #[cfg(feature = "test-support")]
            if let Some(probe)=&scene_probe {
                if probe.load(std::sync::atomic::Ordering::Acquire)==0 {
                    if !scope_custody.as_ref().is_some_and(|held|held()) {return Err(Error::new("test-custody-unobserved","Original scene command scope set was not live"));}
                    probe.store(1,std::sync::atomic::Ordering::Release);
                    while probe.load(std::sync::atomic::Ordering::Acquire)==1 {
                        tokio::select! {biased;
                            _=self.stop.cancelled()=>return Err(Error::forbidden()),
                            _=physical_cancel.cancelled()=>return Err(Error::forbidden()),
                            _=original.cancelled()=>return Err(Error::forbidden()),
                            _=tokio::time::sleep_until(deadline)=>return Err(Error::forbidden()),
                            _=tokio::time::sleep(Duration::from_millis(1))=>{},
                        }
                    }
                    if probe.load(std::sync::atomic::Ordering::Acquire)!=2 {return Err(Error::forbidden());}
                }
            }
            let mut blocked = connect_store::NativeRecoveryWait::default();
            let (fresh, metadata) = metadata_release::recording(|| blocked.recording(|| self.media.stream_invocation_with_activation(
                resource.clone(),
                Plan::Subscriptions(plan.clone()),
                &lease,
                deadline,
                Some(resumed.clone()),
            )));
            if blocked.blocked() || !metadata.is_empty() {
                *release.lock().map_err(|_| Error::forbidden())? = Some((blocked, metadata));
            }
            match fresh {
                Ok(fresh)=>{
                    #[cfg(feature = "test-support")]
                    if let Some(probe)=&scene_probe {probe.store(4,std::sync::atomic::Ordering::Release);}
                    Ok(fresh)
                }
                Err(error)=>{
                    // The complete effect-free factory has returned: partial
                    // scene reads have dropped. Release its fresh grant too
                    // before the bounded helper may pause/reacquire authority.
                    drop(resumed);
                    if error.code=="authority-busy" {
                        #[cfg(feature = "test-support")]
                        if let Some(probe)=&scene_probe {
                            if probe.load(std::sync::atomic::Ordering::Acquire)==2 {
                                if scope_custody.as_ref().is_some_and(|held|held()) {
                                    probe.store(5,std::sync::atomic::Ordering::Release);
                                    return Err(Error::new("test-custody-retained","Original scene command scope custody remains after metadata refusal"));
                                }
                                probe.store(3,std::sync::atomic::Ordering::Release);
                            }
                        }
                        if !scene_busy_observed.swap(true,std::sync::atomic::Ordering::AcqRel) {
                            tracing::debug!(target:"connect_service::canonical_replacement::subscription_resources",
                                operation_id=?resource.envelope().scope(Scope::Operation),
                                phase="scene-projection",code=%error.code,
                                "Original prepared subscription awaits fresh complete scene metadata");
                        }
                    }
                    Err(error)
                }
            }

            });
            attempt
            }).await?;
            // Same original selected resources and routes; fresh permission and
            // expected revision are checked at the existing atomic Core commit.
            // Without an observer the commit could not be described later.
            let subscription_observation = native
                .media_controller(&id)
                .ok()
                .and_then(|owner| fresh.begin_subscription_observation(&owner))
                .ok_or_else(Error::forbidden)?;
            phase = "activate-once";
            let outcome = tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                result = prepared.activate_with_held(fresh.clone()) => result.map_err(resource_error)?,
            };
            let expected = lease.expected_revision();
            let historical = subscription_observation.unchanged_av(expected, outcome.revision);
            let bindings =
                committed_projection(&subscription_observation, expected, outcome.revision)
                    .ok_or_else(|| {
                        Error::new(
                            "reconciliation-required",
                            "Committed subscription bindings were not observed",
                        )
                    })?;
            fresh.remember_confirmed_selection();
            // Do not retain activation authority in the outer reply slot while
            // the original historical outcome needs its short metadata writer.
            drop(fresh);
            Ok((outcome, resource, historical, bindings))
        };
        let result = work.await;
        if let Err(error) = &result {
            tracing::debug!(target:"connect_service::canonical_replacement::subscription_resources",
                phase, code=%error.code, "Original subscription resource phase stopped");
        }
        let (captured, resource, original_error) = match result {
            Ok((outcome, resource, observation, bindings)) => match {
                super::subscription_observation::capture(
                    lease,
                    &resource,
                    outcome,
                    observation,
                    bindings,
                )
            } {
                Ok(receipt) => (
                    CapturedStreamOutcome::Committed(receipt),
                    Some(resource),
                    None,
                ),
                Err(error) => {
                    let _ = tx.send(Err(error));
                    return;
                }
            },
            Err(error) if phase == "stage-resources" => (
                CapturedStreamOutcome::NoEffect(lease.without_effect(error.clone())),
                None,
                Some(error),
            ),
            Err(error) => {
                tracing::debug!(target: "connect_service::canonical_replacement::subscription_resources", code=%error.code,
                    "Original resource subscription retained uncertain outcome");
                (CapturedStreamOutcome::Uncertain(lease), None, Some(error))
            }
        };
        // No activation reader is published into reply custody yet. Record the
        // original outcome first; restoring the reply reader before this point
        // would contend with our own Conversation writer.
        drop(physical);
        drop(credential);
        let (record, unsettled) = match captured.record(&self.media.store) {
            Ok(record) => (record, false),
            Err(_) => (started, true),
        };
        if !unsettled && matches!(&captured, CapturedStreamOutcome::Committed(_)) {
            self.refresh_native_quic_routes(&id);
        }
        let response = if let Some(error) = original_error {
            Err(error)
        } else if let Some(resource) = resource {
            // Current permission to disclose this original result is separate
            // from its completed effect. Reauthorize the SAME signed command,
            // never the adapter/operation, and retain its original cutoff.
            let current = resource
                .reauthorize_subscription_resource_preparation(
                    &self.stop,
                    &physical_cancel,
                    deadline,
                )
                .await;
            match current
                .and_then(|authority| resource.install_resource_reply_authority(&authority))
            {
                Ok(()) => Ok(crate::canonical_native::Reply {
                    record,
                    answered: false,
                }),
                Err(_) => Err(Error::forbidden()),
            }
        } else {
            Err(Error::forbidden())
        };
        let _ = tx.send(response);
        if unsettled {
            // Only an independently busy metadata writer reaches this path on
            // success. The ordinary response releases its fresh reader, while
            // this SAME worker retains and settles the original captured receipt.
            let refresh_routes = matches!(&captured, CapturedStreamOutcome::Committed(_));
            if captured.settle(&self.media.store, &self.stop).await && refresh_routes {
                self.refresh_native_quic_routes(&id);
            }
        }
    }
}
fn resource_error(error: rvoip_uctp::v2::native_negotiation::NativeOfferError) -> Error {
    tracing::debug!(target: "connect_service::canonical_replacement::subscription_resources", ?error,
        "Original subscription resource or activation stage refused");
    Error::new(
        "reconciliation-required",
        "Original subscription resource outcome requires reconciliation",
    )
}

async fn stage_before_adapter<T, F, Fut>(
    deadline: Instant,
    selection: Option<Arc<SelectionChangeSignal>>,
    mut stage: F,
) -> std::result::Result<T, rvoip_uctp::v2::native_negotiation::NativeOfferError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<
        Output = std::result::Result<T, rvoip_uctp::v2::native_negotiation::NativeOfferError>,
    >,
{
    use rvoip_uctp::v2::native_negotiation::NativeOfferError;
    // Observe before staging. Both the metadata release and the selection
    // generation survive a change between refusal and our first waiting poll.
    let scene = selection.map(|clock| {
        let seen = clock.generation();
        (clock, seen)
    });
    let (first, refused) =
        rvoip_core::staged_streams::metadata_release::recording_async(async { stage().await })
            .await;
    if !matches!(first, Err(NativeOfferError::NotReady))
        || Instant::now() >= deadline
        || (scene.is_none() && refused.is_empty())
    {
        return first;
    }
    let ready = async move {
        if !refused.is_empty() {
            refused.released().await;
        } else if let Some((clock, seen)) = scene {
            crate::store_commits::selection_changed(&clock, seen).await;
        }
    };
    tokio::select! { biased;
        _ = tokio::time::sleep_until(deadline) => return Err(NativeOfferError::Deadline),
        _ = ready => {},
    }
    if Instant::now() >= deadline {
        return Err(NativeOfferError::Deadline);
    }
    // One fresh validation only, still before any adapter preparation.
    stage().await
}

fn staging_error(error: rvoip_uctp::v2::native_negotiation::NativeOfferError) -> Error {
    use rvoip_uctp::v2::native_negotiation::NativeOfferError;
    tracing::debug!(target: "connect_service::canonical_replacement::subscription_resources", ?error,
        "Original subscription stage refused before adapter preparation");
    match error {
        NativeOfferError::NotReady => Error::new(
            "authority-busy",
            "Original subscription resources are not ready",
        ),
        NativeOfferError::Conflict | NativeOfferError::RevisionConflict { .. } => {
            Error::new("conflict", "Original subscription resources conflict")
        }
        NativeOfferError::Capacity => Error::new(
            "capacity-exceeded",
            "Original subscription capacity is exhausted",
        ),
        NativeOfferError::Deadline => {
            Error::new("expired", "Original subscription staging deadline elapsed")
        }
        _ => Error::forbidden(),
    }
}

#[cfg(test)]
mod staging_tests {
    use super::*;
    use rvoip_uctp::v2::native_negotiation::NativeOfferError;

    #[tokio::test]
    async fn stage_before_adapter_retries_readiness_once_under_original_deadline() {
        let mut attempts = 0;
        let clock = Arc::new(SelectionChangeSignal::default());
        let result = stage_before_adapter(
            Instant::now() + Duration::from_secs(1),
            Some(clock.clone()),
            || {
                attempts += 1;
                std::future::ready(if attempts == 1 {
                    clock.notify_waiters();
                    Err(NativeOfferError::NotReady)
                } else {
                    Ok(())
                })
            },
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(attempts, 2);
    }

    #[tokio::test]
    async fn stage_before_adapter_preserves_definitive_refusal_and_expired_budget() {
        for (not_ready, budget) in [(true, Duration::ZERO), (false, Duration::from_secs(1))] {
            let mut attempts = 0;
            let result = stage_before_adapter(Instant::now() + budget, None, || {
                attempts += 1;
                std::future::ready(Err::<(), _>(if not_ready {
                    NativeOfferError::NotReady
                } else {
                    NativeOfferError::Authority
                }))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(attempts, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn staging_parks_on_its_scene_until_release_or_the_original_deadline() {
        use std::cell::Cell;
        for release in [false, true] {
            let attempts = Cell::new(0);
            let clock = Arc::new(SelectionChangeSignal::default());
            let deadline = Instant::now() + Duration::from_secs(5);
            let waiting = stage_before_adapter(deadline, Some(clock.clone()), || {
                attempts.set(attempts.get() + 1);
                std::future::ready(Err::<(), _>(NativeOfferError::NotReady))
            });
            tokio::pin!(waiting);
            tokio::select! { biased;
                _ = &mut waiting => panic!("retried on a timer"),
                _ = tokio::time::sleep(Duration::from_secs(2)) => {},
            }
            assert_eq!(attempts.get(), 1);
            if release {
                clock.notify_waiters();
                assert_eq!(waiting.await, Err(NativeOfferError::NotReady));
                assert_eq!(attempts.get(), 2);
            } else {
                assert_eq!(waiting.await, Err(NativeOfferError::Deadline));
                assert_eq!(attempts.get(), 1);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn staging_waits_for_the_refusing_metadata_owner_even_if_the_scene_moves() {
        use rvoip_core::staged_streams::metadata_release;
        use std::cell::Cell;
        let clock = Arc::new(SelectionChangeSignal::default());
        let held = Arc::new(tokio::sync::Semaphore::new(0));
        let calls = Cell::new(0);
        let waiting = stage_before_adapter(
            Instant::now() + Duration::from_secs(5),
            Some(clock.clone()),
            || {
                calls.set(calls.get() + 1);
                std::future::ready(match held.try_acquire() {
                    Ok(_) => Ok(()),
                    Err(_) => {
                        metadata_release::refused_semaphore(&held);
                        clock.notify_waiters();
                        Err(NativeOfferError::NotReady)
                    }
                })
            },
        );
        tokio::pin!(waiting);
        tokio::select! { biased;
            _ = &mut waiting => panic!("a scene change bypassed the metadata holder"),
            _ = tokio::time::sleep(Duration::from_secs(2)) => {},
        }
        assert_eq!(calls.get(), 1);
        held.add_permits(1);
        assert_eq!(waiting.await, Ok(()));
        assert_eq!(calls.get(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn staging_does_not_invent_a_signal_for_an_unattributed_miss() {
        let mut calls = 0;
        let result = stage_before_adapter(Instant::now() + Duration::from_secs(1), None, || {
            calls += 1;
            std::future::ready(Err::<(), _>(NativeOfferError::NotReady))
        })
        .await;
        assert_eq!(result, Err(NativeOfferError::NotReady));
        assert_eq!(calls, 1);
    }
}
