//! One signed start admission for both native and WebRTC transports.
//! Retain the original worker until all of its RTC resources have joined.
use super::*;
use connect_durable::{movement_ledger::Step, ReplacementTransport};

impl Runtime {
    pub(crate) async fn session_target_worker(
        self: &Arc<Self>,
        command: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        tx: tokio::sync::oneshot::Sender<Result<Reply>>,
    ) -> Result<()> {
        let mut rtc = None;
        let mut outcome = Box::pin(self.start_session_target(command, physical, &mut rtc)).await;
        let started = outcome.is_ok();
        if let Some(custody) = rtc.as_mut() {
            // A failed ICE or muted activation can follow a delivered SDP
            // answer. Complete that exact exchange once. The original
            // operation independently carries its observed failure.
            if !started && custody.answered {
                if let Some(reply) = custody.before_activation.take() {
                    outcome = Ok(reply);
                }
            }
        }
        let _ = tx.send(outcome);
        if let Some(custody) = rtc {
            return Box::pin(custody.finish(self, started)).await;
        }
        Ok(())
    }

    async fn start_session_target(
        self: &Arc<Self>,
        command: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        rtc: &mut Option<Custody>,
    ) -> Result<Reply> {
        let intent = crate::canonical_native::intent(command.envelope())?;
        let record = intent.offer["replacement_preparation"]["operation_record_id"]
            .as_str()
            .ok_or_else(Error::forbidden)?
            .to_owned();
        let replacer = self.replacer.get().ok_or_else(Error::forbidden)?;
        let (key, original, slot, named) =
            replacer.find_record(&record).ok_or_else(Error::forbidden)?;
        let root = replacer.native_plan(&record).ok_or_else(Error::forbidden)?;
        let allocated = root.allocated.get().ok_or_else(|| {
            Error::new("not-ready", "Allocate the signed target before starting it")
        })?;
        allocated.current(&physical, &command)?;
        // The signer is the allocation's (checked above): another operation
        // or candidate is a changed intent, not another caller.
        if key.operation != intent.operation_id
            || allocated.intent.connection_id != intent.connection_id
            || allocated.intent.session_id != intent.session_id
            || allocated.intent.conversation_id != intent.conversation_id
        {
            return Err(super::super::owner_allocation::changed_offer());
        }
        if allocated.webrtc.is_some()
            != (physical.binding.transport() == rvoip_core::Transport::WebSocket)
            || !self.native_connection_live(&root.candidate)
        {
            return Err(Error::forbidden());
        }
        let proof = command
            .authority::<StoreInvocationAuthority>()
            .and_then(|a| a.peer_guard())
            .ok_or_else(Error::forbidden)?;
        // The original WebRTC exchange has a short signaling and resource
        // window. Neither reauthorization nor ICE work renews that deadline.
        let expires = if allocated.webrtc.is_some() {
            proof.expires_at().min(chrono::Utc::now().timestamp() + 5)
        } else {
            proof.expires_at()
        };
        let start = Start::new(self, &root, &command, &intent)?;
        let arrival = root.arrival(self, &command, &physical, intent)?;
        let reply = |answered| -> Result<Reply> {
            let view = replacer
                .view(slot, &original)
                .ok_or_else(Error::forbidden)?;
            if view.record_id != record
                || !replacer
                    .native_plan(&record)
                    .is_some_and(|p| Arc::ptr_eq(&p, &root))
            {
                return Err(Error::forbidden());
            }
            let status = replacer.status(slot, &original);
            Ok(Reply {
                record: replace_submit::live_record(&key.operation, &named, &view, &status),
                answered,
            })
        };
        let accepted = allocated.webrtc.as_ref().map(|_| reply(true)).transpose()?;
        let refused = |r: connect_media::replace::target::Refusal| Error::new(r.code, r.message);
        let work = replacer
            .begin_target_start(slot, &arrival, start.gate(&root))
            .map_err(refused)?;
        let answered = work.is_some();
        if let Some(work) = work {
            let remaining = work
                .until
                .min(expires)
                .saturating_sub(chrono::Utc::now().timestamp())
                .max(0) as u64;
            let deadline = root
                .deadline
                .min(Instant::now() + Duration::from_secs(remaining));
            if let Some(binding) = &allocated.webrtc {
                *rtc = Some(Custody::new(
                    &root,
                    &start,
                    &physical,
                    binding.clone(),
                    root.deadline,
                    accepted,
                ));
            }
            let cancel = command.invocation_cancellation();
            // Replay never receives StartWork. For new device work, finish
            // recording the observation before giving the readiness gate
            // to the owner. Never infer a cut result from a missing reply.
            let _observation = if root.native_setup() {
                Some(root.watch.start_observation().await)
            } else {
                None
            };
            let mut issued = None;
            let mut stage = "start-checkpoint";
            let outcome = async {
                let checkpoint = if root.native_setup() {
                    if root.watch.target_refused().is_cancelled() {
                        return Err(Error::forbidden());
                    }
                    let generation = root.setup_generation()?;
                    let setup = root.setup_request(
                        Step::Start,
                        &record,
                        generation,
                        Some((physical.binding_id, &arrival.intent)),
                    )?;
                    issued = Some(replacer.begin_native_setup(&root, &record, setup).await?);
                    root.check_setup_generation(generation)?;
                    allocated.current(&physical, &command)?;
                    if !self.native_connection_live(&root.candidate) || Instant::now() >= deadline {
                        return Err(Error::forbidden());
                    }
                    Some(generation)
                } else {
                    None
                };
                // Dropping the last envelope cancels its invocation, including
                // `cancel`. Hold only its resource lease across the observation.
                stage = "muted-start";
                let (started, exchange) = tokio::select! { biased;
                    _ = root.watch.target_refused().cancelled() => Err(Error::forbidden()),
                    _ = root.cancel.cancelled() => Err(Error::forbidden()),
                    _ = cancel.cancelled() => Err(Error::forbidden()),
                    _ = physical.lifetime.cancelled() => Err(Error::forbidden()),
                    _ = tokio::time::sleep_until(deadline) =>
                        Err(Error::new("expired", "Replacement start deadline elapsed")),
                    result = start.activate(self, &physical, command, &work, deadline, rtc.as_mut()) => result,
                }?;
                if let Some(generation) = checkpoint {
                    stage = "confirm-start";
                    let ticket = issued.take().ok_or_else(Error::forbidden)?;
                    replacer.confirm_native_setup(ticket).await?;
                    stage = "start-witness";
                    root.check_setup_generation(generation)?;
                    // The fresh activation proof has been released. Check
                    // the original admission's live witnesses and exact route
                    // after the writer wait, without another admission.
                    // An SDP answer alone cannot certify the device. Require
                    // the activation and lifetime of the exact reserved adapter.
                    let observed = start.activation.get().and_then(|activation| {
                        let transport = match (
                            activation.as_ref(),
                            &started.lifecycle,
                            &allocated.webrtc,
                            rtc.as_ref(),
                        ) {
                            (Activation::Native(_), Lifecycle::Native(_), None, None) => ReplacementTransport::Native,
                            (Activation::WebRtc(_), Lifecycle::WebRtc(_), Some(_), Some(custody))
                                if custody.answered && !started.lifecycle.closing() => ReplacementTransport::Webrtc,
                            _ => return None,
                        };
                        Some((transport, activation.confirmed_generation()?))
                    });
                    // Preserve the first failed witness without repeating a
                    // control read or logging credentials or signalling frames.
                    let refusal = if !replacer.native_plan(&record).is_some_and(|p| Arc::ptr_eq(&p, &root)) {
                        Some("start-original")
                    } else if !allocated.physical.is(&physical) || !exchange.peer_admission().is_some_and(|peer| {
                        Weak::ptr_eq(&allocated.peer, &Arc::downgrade(peer))
                    }) {
                        Some("start-physical-peer")
                    } else if start.pending.binding().connection() != &root.candidate
                        || !NativeMove::confirms_physical_start(
                            &root.endpoint.transport,
                            start.pending.generation(),
                            observed,
                        ) {
                        Some("start-activation-generation")
                    } else if started.controller.revision() != 2 {
                        Some("start-controller-revision")
                    } else if !self.native_connection_live(&root.candidate) {
                        Some("start-adapter-lifetime")
                    } else if !self.core.connection_principal(&root.candidate).is_ok_and(|p| {
                        rvoip_core::staged_streams::reliable_data::same_credential(
                            &p, exchange.principal(),
                        )
                    }) {
                        Some("start-signer")
                    } else if physical.lifetime.is_cancelled() || cancel.is_cancelled() {
                        Some("start-cancelled")
                    } else if Instant::now() >= deadline
                        || chrono::Utc::now().timestamp() >= work.until.min(expires) {
                        Some("start-deadline")
                    } else {
                        None
                    };
                    if let Some(reason) = refusal {
                        stage = reason;
                        return Err(Error::forbidden());
                    }
                }
                Ok(started)
            }
            .await;
            // If the activation future was dropped, Core teardown can still
            // establish non-publication for this exact issued candidate.
            // A lost settlement or refused teardown leaves the journal
            // attempt unresolved. The finish owner then preserves Unknown.
            if let Some(ticket) = issued {
                let _ = replacer.cancel_native_start(&root, ticket).await;
            }
            let current =
                outcome.is_ok() && root.current().is_ok() && !physical.lifetime.is_cancelled();
            let settle = replacer
                .finish_target_start(work, current, current)
                .map_err(refused);
            let installed = outcome.and_then(|started| {
                stage = "finish-start";
                settle?;
                root.started.set(started).map_err(|_| Error::forbidden())?;
                stage = "begin-audio";
                root.begin_audio(self, &physical)
            });
            if let Err(error) = installed {
                tracing::debug!(target: "connect_service::session_runtime::replacement",
                    %record, stage, code = %error.code, "Replacement target start refused");
                root.discard();
                let _ = replacer
                    .owner()
                    .turn(slot, |s| ((), s.prepare_refused(&original)));
                return Err(error);
            }
        } else if root.started.get().is_none() {
            return Err(Error::new("not-ready", "Target activation is pending"));
        }
        root.current()?;
        reply(answered)
    }
}
