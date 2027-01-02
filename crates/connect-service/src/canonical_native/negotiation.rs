//! Ordinary native transport negotiation, activation and readiness.
use super::*;
use crate::canonical_webrtc::recovery;
use rvoip_uctp::v2::native_negotiation::NativeOfferError;

/// The right to reply ends with the offer. A device that never confirms is
/// given up this much earlier, so that it can still be told why.
const TO_SAY_WHY: std::time::Duration = std::time::Duration::from_secs(1);

impl Runtime {
    /// A lock that another step holds is waited for, as in every other step
    /// of an offer. Anything else ends the offer with its own reason.
    async fn offered_owner(
        &self,
        a: &AuthorizedEnvelope,
        deadline: Instant,
        lease: &Attempt,
        mut owner: impl FnMut() -> rvoip_core::staged_streams::ControlResult<MediaOwner>,
    ) -> Result<MediaOwner> {
        recovery::retry(
            &[&self.stop, &a.invocation_cancellation()],
            deadline,
            reason::expired(),
            || {
                let owner = owner().map_err(|error| lease.tell(error.into(), reason::of, deadline));
                std::future::ready((owner, connect_store::NativeRecoveryWait::default()))
            },
        )
        .await
    }

    pub(super) async fn native_start(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        lease_slot: &mut Option<OfferCustody>,
        stage: &mut &'static str,
        registration: Option<&workers::Registration>,
        invocation_stop: &tokio_util::sync::CancellationToken,
        operation_stop: tokio_util::sync::CancellationToken,
    ) -> Result<Reply> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(&a, authority)?;

        let transport = physical.binding.transport();
        let native = self.native_adapter(transport)?;
        let base = base_profile()?;
        *stage = "admission";
        let (lease, prepared) = match self
            .start_attempt(
                &a,
                &physical,
                credential,
                &base,
                registration,
                operation_stop,
            )
            .await?
        {
            attempt::Decision::Replay(reply) => return Ok(reply),
            attempt::Decision::Reject => {
                return self
                    .refuse_native_offer(
                        a,
                        &physical,
                        credential,
                        NativeOfferPreflightRefusal::UnsupportedProfile,
                    )
                    .await
            }
            attempt::Decision::Issue(lease, prepared) => (lease, prepared),
        };
        let custody = lease_slot.insert(OfferCustody {
            transport: None,
            lease,
            retirement: None,
        });
        let lease = &custody.lease;
        let deadline = transport::deadline(lease.expires_at(), Instant::now(), chrono::Utc::now())?;
        let failed = |error: NativeOfferError| lease.tell(error, reason::of, deadline);
        *stage = "origin";
        let origin = self
            .native_preflight(&a, deadline, || {
                lease.origin(&self.media.store, credential, proof(&a)?)
            })
            .await?;
        let read = self
            .native_preflight(&a, deadline, || {
                self.media
                    .store
                    .native_media_read_with_peer(&origin, None, proof(&a)?)
                    .map(Arc::new)
            })
            .await?;
        let peer = a.peer_admission().ok_or_else(Error::forbidden)?.clone();

        *stage = "attach";
        self.attach_until(
            &read.target().session,
            a.principal(),
            peer.clone(),
            authority.retained(),
            deadline,
            &a.invocation_cancellation(),
        )
        .await?;

        *stage = "register";
        let entry = self
            .media
            .register(origin, a.principal().clone(), &base, &read)
            .map_err(|error| failed(error.into()))?;
        // Capture at registration. A delayed failure cannot look up a
        // different incarnation after the public ID has been reused.
        custody.retirement = Some(entry.physical_retirement.clone());
        entry.physical_retirement.bind(&physical.lifetime);
        *stage = "session-offer";
        custody.transport =
            transport::Transport::start(self, &entry, lease, &prepared, &physical, deadline)?;
        if let Attempt::Session(operation) = lease {
            if custody.transport.is_none() {
                return Err(Error::forbidden());
            }
            operation.registered()?;
        }
        let sid = SessionId::from_string(entry.origin.session_id().to_owned());
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id().to_owned());
        let owner = self
            .offered_owner(&a, deadline, lease, || {
                entry.owner(read.target(), a.principal(), false)
            })
            .await?;
        let view = Preparing {
            authority: PeerNativeAuthority {
                actor: owner.member.clone(),
                endpoint: owner.endpoint.clone(),
                may_prepare: true,
            },
            _read: read.clone(),
        };

        let target = TargetPreparation::start(self, &entry, lease, &prepared, &read, &physical)?;
        *stage = "prepare-engine";
        self.core
            .prepare_peer_native_connection(
                peer.clone(),
                a.principal(),
                PeerNativeIntent {
                    session: sid.clone(),
                    connection: id.clone(),
                    transport,
                },
                &view,
                physical.binding.clone(),
            )
            .and_then(|engine| engine.retain(a.principal(), &view))
            .map_err(|error| lease.tell(error, reason::of_engine, deadline))?;
        let invocation = Arc::new(Invocation {
            policy: self.media.clone(),
            connection: entry.clone(),
            authorized: a.clone(),
            resumed: None,
            read: read.clone(),
            participant_revision: self
                .participant_revision_until(&sid, deadline, &a.invocation_cancellation())
                .await?,
        });

        *stage = "data-observer";
        let scope = StagedRtpScope {
            session: sid.clone(),
            connection: id.clone(),
            owner: a.principal().ownership_key(),
            wire_conversation: Some(entry.origin.conversation_id().into()),
            wire_session: entry.origin.session_id().into(),
            wire_connection: entry.origin.connection_id().into(),
        };
        let observer = Arc::new(
            self.native_preflight(&a, deadline, || {
                crate::canonical_media::data_writes::Observer::new(
                    self.media.store.clone(),
                    &entry.origin,
                    scope.clone(),
                )
            })
            .await?,
        );
        *stage = "configure";
        let controller = native
            .configure_negotiated_media_with_held(
                &id,
                &a,
                ConversationId::from_string(entry.origin.conversation_id().to_owned()),
                scope,
                self.media.clone(),
                entry.profile.clone(),
                Some(observer),
                32,
                invocation.as_ref(),
            )
            .map_err(failed)?;
        *stage = "native-activation";
        let activation = native.native_media_activation(&id, &a).map_err(failed)?;
        entry
            .set_activation(Arc::new(crate::canonical_replacement::Activation::Native(
                activation.clone(),
            )))
            .map_err(|error| failed(error.into()))?;
        *stage = "stage-resources";
        let quarantined = controller
            .stage_initial_selected_with_held(
                entry.plan.selected(),
                deadline,
                // Each invocation_cancellation() call creates a different
                // child. The worker must be able to cancel this exact
                // exchange before it can join the provisional offer.
                invocation_stop.clone(),
                invocation.clone(),
            )
            .await
            .map_err(|error| failed(error.into()))?;
        drop(invocation);
        drop(view);
        drop(read);
        let participant = entry.origin.participant_id().to_owned();
        let streams = entry
            .plan
            .selected()
            .iter()
            .map(|s| s.requested.logical_id.as_str().to_owned())
            .collect();
        // A normal offer can proceed even if its endpoint or private profile
        // does not permit a controller to select it for replacement.
        let provisional = match (registration, lease) {
            (Some(registration), Attempt::Session(operation)) => {
                Some(registration.publish(operation.lease.candidate()?, &physical)?)
            }
            (_, Attempt::Private(_)) => None,
            _ => return Err(Error::forbidden()),
        };
        let original = Arc::try_unwrap(a)
            .map_err(|_| Error::new("conflict", "Original resource invocation still retained"))?;
        let preparation = if let Attempt::Session(operation) = lease {
            original.into_pending_offer_preparation(
                participant,
                streams,
                deadline,
                operation.clone(),
            )
        } else {
            original.into_resource_preparation(participant, streams, deadline)
        };
        let a = Arc::new(preparation.map_err(|error| failed(error.into()))?);
        *stage = "prepare-resources";
        let exchange = native.prepare_quarantined_native_offer(&id, a.clone(), quarantined, None);
        #[cfg(feature = "test-support")]
        let exchange = offer_fault::after_answer(self, lease.operation_id(), &a, exchange);
        tokio::pin!(exchange);
        let prepared = tokio::select! {
            biased;
            prepared = &mut exchange => prepared,
            _ = tokio::time::sleep_until(deadline - TO_SAY_WHY) => {
                // End and join the original exchange; never detach it. What it
                // still brings was made under a right that has just ended.
                invocation_stop.cancel();
                let _ = exchange.await;
                Err(NativeOfferError::Deadline)
            }
        }
        .map_err(failed)?;
        if let Some(provisional) = provisional {
            provisional.activate()?;
        }
        // No signed/Store reader survived the network exchange. This fresh Write
        // proof spans the one current activation and its original durable commit.
        *stage = "authorize-activation";
        let until = deadline.min(Instant::now() + Duration::from_secs(2));
        let cancel = a.invocation_cancellation();
        let (activation_proof, current) = lease
            .resume(
                self,
                credential,
                &entry.origin,
                until,
                &cancel,
                &physical.lifetime,
            )
            .await?;
        if Instant::now() >= deadline
            || physical.lifetime.is_cancelled()
            || a.invocation_cancellation().is_cancelled()
        {
            return Err(lease.tell("stopped before activation", |_| reason::closed(), deadline));
        }
        let current_plan =
            crate::canonical_media::offer_plan(current.target(), &base, a.principal())
                .map_err(|error| failed(error.into()))?
                .1;
        if current_plan.selected() != entry.plan.selected()
            || current_plan.rejected() != entry.plan.rejected()
        {
            return Err(Error::new(
                "conflict",
                "Original resource plan is no longer current",
            ));
        }
        let role = current.target().presence_role.clone();
        let private = current.target().private_consultation.clone();
        let handoff_preparation = current.target().handoff_preparation;
        let isolated = private.is_some() || handoff_preparation;
        // For an isolated leg Core and the participant policy bind admission
        // and muted preparation to this exact issued record. Both public and
        // isolated offers can now be owned by the same Session lease.
        let admission_operation = if isolated {
            entry.origin.offer_record_id()
        } else {
            lease.operation_id()
        };
        if let Attempt::Session(operation) = lease {
            operation.committing()?;
        }
        let invocation = Arc::new(Invocation {
            policy: self.media.clone(),
            connection: entry.clone(),
            authorized: a.clone(),
            resumed: activation_proof.clone(),
            read: current.clone(),
            participant_revision: self
                .participant_revision_until(&sid, deadline, &a.invocation_cancellation())
                .await?,
        });
        #[cfg(feature = "test-support")]
        let publisher = crate::canonical_native_subscriptions::publisher_probe::watch(
            self,
            &entry.origin,
            lease.operation_id(),
        );
        *stage = "activate-resources";
        if target.is_some() != handoff_preparation {
            return Err(Error::forbidden());
        }
        let outcome = if isolated {
            prepared.activate_muted(invocation.clone()).await
        } else {
            prepared.activate(invocation.clone()).await
        }
        .map_err(failed)?;
        if let Some(target) = target {
            target.finish(
                self,
                lease,
                &current,
                &physical,
                &outcome.bindings,
                &controller,
            )?;
        }
        if let Some(offer) = &custody.transport {
            *stage = "session-answer";
            offer.answered(self, &outcome.bindings)?;
        }
        // This private revision is computed at admission, not held across the
        // remote exchange. A conflicting concurrent admission can retry only
        // before the controller records/commits this stable mutation ID.

        *stage = "admit";
        let mut observed = None;
        for _ in 0..8 {
            let mut i = (*invocation).clone();
            i.read = current.clone();
            i.participant_revision = self
                .participant_revision_until(&sid, deadline, &a.invocation_cancellation())
                .await?;
            let mutation = ParticipantMutation {
                operation_id: admission_operation.into(),
                correlation_id: a.envelope().id().into(),
                expected_revision: i.participant_revision,
                participant: ParticipantId::from_string(entry.origin.participant_id().to_owned()),
                change: ParticipantChange::Admit {
                    connection: id.clone(),
                    role_override: Some(crate::canonical_runtime::participant_role(&role)),
                },
            };
            let result = if isolated {
                self.core
                    .admit_private_peer_session_connection_with_held(
                        peer.clone(),
                        &sid,
                        a.principal().clone(),
                        mutation,
                        deadline,
                        a.invocation_cancellation(),
                        &i,
                    )
                    .await
            } else {
                self.core
                    .admit_peer_session_connection_with_held(
                        peer.clone(),
                        &sid,
                        a.principal().clone(),
                        mutation,
                        deadline,
                        a.invocation_cancellation(),
                        &i,
                    )
                    .await
            };
            match result {
                Ok(receipt)=>{observed=Some(receipt);break},
                Err(rvoip_core::orchestrator::participant_control::ParticipantControlError::Transition(rvoip_core::participant_transitions::ParticipantTransitionError::Conflict))=>continue,
                Err(error)=>{
                    tracing::debug!(?error,isolated,"Native participant admission refused");
                    return Err(lease.tell(error, reason::of_admission, deadline));
                },
            }
        }
        let admitted = observed
            .ok_or_else(|| Error::new("conflict", "Concurrent native admission did not settle"))?;
        if !admitted.admitted.contains(&id)
            || admitted.operation_id != admission_operation
            || admitted.membership_epoch != entry.origin.membership_epoch()
        {
            return Err(Error::forbidden());
        }
        *stage = "observed-owner";
        let owner = self
            .offered_owner(&a, deadline, lease, || {
                activation.current(entry.owner(current.target(), a.principal(), false)?)
            })
            .await?;
        let evidence = Ready {
            native: activation,
            controller: controller.clone(),
            owner,
            runtime: self.clone(),
            physical,
            bindings: crate::canonical_native_streams::codec_bindings(&outcome.bindings)?,
            expected: NativeReadyObservation {
                private_consultation: private,
                handoff_preparation,
                conversation_id: entry.origin.conversation_id().into(),
                session_id: entry.origin.session_id().into(),
                runtime_connection_id: id.as_str().into(),
                participant_id: admitted.participant.as_str().into(),
                membership_epoch: admitted.membership_epoch,
                endpoint_id: current.target().connection.endpoint_id.clone(),
                device_id: current.target().device_id.clone(),
                generation: entry.origin.generation(),
                stream_revision: controller.revision(),
                participant_revision: admitted.revision,
                streams: outcome.accepted.iter().map(|v| v.as_str().into()).collect(),
            },
        };

        if let Some(offer) = &custody.transport {
            *stage = "session-readiness";
            self.native_preflight(&a, deadline, || evidence.observe())
                .await?;
            offer.ready(self, &evidence.controller, &evidence.expected)?;
        }
        #[cfg(feature = "test-support")]
        if let Some(probe) = publisher {
            probe.hold(self).await;
        }
        *stage = "ready-commit";
        let record = match lease {
            Attempt::Session(operation) => {
                operation
                    .ready(self, &evidence.expected, &evidence.bindings)
                    .await?
            }
            Attempt::Private(lease) => {
                let proof = activation_proof.as_deref().ok_or_else(Error::forbidden)?;
                // Repeats only the same sealed observation, and only after
                // the release of the lock that refused it.
                recovery::retry(
                    &[&self.stop, &cancel, &evidence.physical.lifetime],
                    deadline,
                    Error::new("authority-busy", "Native offer completion did not settle"),
                    || {
                        let mut wake = connect_store::NativeRecoveryWait::default();
                        let result = self.media.store.complete_native_offer_with_peer_recovering(
                            credential, lease, proof, &evidence, &mut wake,
                        );
                        std::future::ready((result, wake))
                    },
                )
                .await?
            }
        };
        drop(invocation);
        drop(current);
        drop(activation_proof);
        *stage = "established-media-binding";
        let has_rtp = outcome.bindings.iter().any(|binding| {
            matches!(
                binding.negotiated.requested.medium,
                Medium::Audio | Medium::Video | Medium::Screen
            )
        });
        if !isolated && has_rtp {
            let installed = self
                .native_preflight(&a, deadline, || {
                    entry.install_established_unary(&self.media.store, &evidence.controller)
                })
                .await?;
            if !installed {
                return Err(Error::forbidden());
            }
        }
        self.enroll_selected_media_routes(&sid, &id, &entry.enrollment);
        if handoff_preparation {
            self.queue_handoff_preparation(entry.clone(), evidence.physical.lifetime.clone());
        }
        *stage = "subscription-reconciliation";
        self.native_preflight(&a, deadline, || {
            self.enable_native_reconciliation(&id, &a, &evidence.physical)
        })
        .await?;
        *stage = "lifecycle-registration";
        self.native_preflight(&a, deadline, || {
            self.enable_native_lifecycle(&id, &a, &evidence.physical)
        })
        .await?;
        *stage = "capability-registration";
        // Capturing listener metadata uses Core try-locks. Contention with the
        // real lifecycle worker is transient; retain the original offer and
        // bounded admission rather than retiring a successfully admitted route.
        self.native_preflight(&a, deadline, || {
            self.enable_capability_delivery(&id, &a, &evidence.physical)
        })
        .await?;
        *stage = "dtmf-registration";
        self.native_preflight(&a, deadline, || {
            self.enable_native_dtmf(&id, &a, &evidence.physical)
        })
        .await?;
        Ok(Reply {
            record,
            answered: true,
        })
    }
}
