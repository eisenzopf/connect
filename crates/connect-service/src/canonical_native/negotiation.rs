//! Ordinary native transport negotiation, activation and readiness.
use super::*;

impl Runtime {
    pub(super) async fn native_start(
        self: &Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: &str,
        lease_slot: &mut Option<OfferCustody>,
        stage: &mut &'static str,
        registration: Option<&workers::Registration>,
        invocation_stop: &tokio_util::sync::CancellationToken,
    ) -> Result<Reply> {
        let authority = a
            .authority::<StoreInvocationAuthority>()
            .ok_or_else(Error::forbidden)?;
        physical.validate(&a, authority)?;

        let transport = physical.binding.transport();
        let native = self.native_adapter(transport)?;
        let endpoint_transport = crate::canonical_runtime::endpoint_transport(transport)?;
        *stage = "prepare-status";
        let record = self.media.store.prepare_native_offer_with_peer(
            credential,
            proof(&a)?,
            physical.binding.media().map(|_| endpoint_transport.clone()),
        )?;
        if record.state != OperationState::Accepted {
            return Ok(Reply {
                record,
                answered: false,
            });
        }
        if physical.binding.media().is_none() {
            return Err(Error::new(
                "unsupported-media-profile",
                "This physical transport negotiated canonical control only",
            ));
        }
        *stage = "profile";
        let prepared = self
            .media
            .store
            .project_offer_with_peer(credential, proof(&a)?)?;
        let projection = prepared.view();
        if projection.endpoint_transport != endpoint_transport {
            return Err(Error::forbidden());
        }
        let base = base_profile()?;
        if crate::canonical_media::offer_plan(projection, &base, a.principal()).is_err() {
            return self
                .refuse_native_offer(
                    a,
                    &physical,
                    credential,
                    NativeOfferPreflightRefusal::UnsupportedProfile,
                )
                .await;
        }
        *stage = "begin";
        let Some((lease, _)) = self
            .media
            .store
            .begin_native_offer_with_peer(credential, proof(&a)?)?
        else {
            return Ok(Reply {
                record: self.media.store.prepare_native_offer_with_peer(
                    credential,
                    proof(&a)?,
                    physical.binding.media().map(|_| endpoint_transport.clone()),
                )?,
                answered: false,
            });
        };
        let custody = lease_slot.insert(OfferCustody {
            transport: None,
            lease: Arc::new(lease),
            retirement: None,
        });
        let lease = &custody.lease;
        let deadline = transport::deadline(lease.expires_at(), Instant::now(), chrono::Utc::now())?;
        *stage = "origin";
        let origin = self
            .native_preflight(&a, deadline, || {
                self.media
                    .store
                    .native_media_origin_with_peer(credential, proof(&a)?, lease)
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
            .map_err(denied)?;
        // Capture at registration. A delayed failure cannot look up a
        // different incarnation after the public ID has been reused.
        custody.retirement = Some(entry.physical_retirement.clone());
        entry.physical_retirement.bind(&physical.lifetime);
        *stage = "session-offer";
        custody.transport =
            transport::Transport::start(self, &entry, lease, &prepared, &physical, deadline)?;
        let sid = SessionId::from_string(entry.origin.session_id().to_owned());
        let id = ConnectionId::from_string(entry.origin.runtime_connection_id().to_owned());
        let owner = entry
            .owner(read.target(), a.principal(), false)
            .map_err(denied)?;
        let view = Preparing {
            authority: PeerNativeAuthority {
                actor: owner.member.clone(),
                endpoint: owner.endpoint.clone(),
                may_prepare: true,
            },
            _read: read.clone(),
        };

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
            .map_err(denied)?
            .retain(a.principal(), &view)
            .map_err(denied)?;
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

        *stage = "configure";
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
            .map_err(denied)?;
        let activation = native.native_media_activation(&id, &a).map_err(denied)?;
        entry
            .set_activation(Arc::new(crate::canonical_replacement::Activation::Native(
                activation.clone(),
            )))
            .map_err(denied)?;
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
            .map_err(denied)?;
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
        let provisional = if let Some(registration) = registration {
            match self
                .media
                .store
                .runtime_candidate(&entry.origin, lease, proof(&a)?)
            {
                Ok(offer) => Some(registration.publish(offer, &physical)?),
                Err(error) => {
                    tracing::debug!(code=%error.code, "Ordinary offer is ineligible for candidate selection");
                    None
                }
            }
        } else {
            None
        };
        let original = Arc::try_unwrap(a)
            .map_err(|_| Error::new("conflict", "Original resource invocation still retained"))?;
        let preparation = if custody.transport.is_some() {
            original.into_pending_offer_preparation(participant, streams, deadline, lease.clone())
        } else {
            original.into_resource_preparation(participant, streams, deadline)
        };
        let a = Arc::new(preparation.map_err(denied)?);
        *stage = "prepare-resources";
        let prepared = native
            .prepare_quarantined_native_offer(&id, a.clone(), quarantined, None)
            .await
            .map_err(denied)?;
        if let Some(provisional) = provisional {
            provisional.activate()?;
        }
        // No signed/Store reader survived the network exchange. This fresh Write
        // proof spans the one current activation and its original durable commit.
        *stage = "authorize-activation";
        let store = self.media.store.clone();
        let origin = entry.origin.clone();
        let original_attempt = lease.clone();
        let credential_for_read = credential.to_owned();
        let until = deadline.min(Instant::now() + Duration::from_secs(2));
        let cancel = a.invocation_cancellation();
        let wait =
            connect_store::AuthorityWait::new(until.saturating_duration_since(Instant::now()));
        let (activation_proof, current) = self
            .owned_store_call(move || loop {
                if Instant::now() >= until || cancel.is_cancelled() {
                    return Err(Error::forbidden());
                }
                let result = (|| {
                    let proof = store.resume_native_offer_activation_authority(
                        &credential_for_read,
                        &origin,
                        &original_attempt,
                        &wait,
                    )?;
                    let read = store.native_media_read_with_peer(&origin, None, &proof)?;
                    Ok::<_, Error>((Arc::new(proof), Arc::new(read)))
                })();
                match result {
                    Err(error) if error.code == "authority-busy" && Instant::now() < until => {
                        std::thread::sleep(
                            Duration::from_millis(5)
                                .min(until.saturating_duration_since(Instant::now())),
                        )
                    }
                    result => return result,
                }
            })
            .await?;
        if Instant::now() >= deadline
            || physical.lifetime.is_cancelled()
            || a.invocation_cancellation().is_cancelled()
        {
            return Err(Error::forbidden());
        }
        let current_plan =
            crate::canonical_media::offer_plan(current.target(), &base, a.principal())
                .map_err(denied)?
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
        let admission_operation = if isolated {
            lease.record_id()
        } else {
            lease.operation_id()
        };
        let invocation = Arc::new(Invocation {
            policy: self.media.clone(),
            connection: entry.clone(),
            authorized: a.clone(),
            resumed: Some(activation_proof.clone()),
            read: current.clone(),
            participant_revision: self
                .participant_revision_until(&sid, deadline, &a.invocation_cancellation())
                .await?,
        });
        *stage = "activate-resources";
        let outcome = if isolated {
            prepared.activate_muted(invocation.clone()).await
        } else {
            prepared.activate(invocation.clone()).await
        }
        .map_err(denied)?;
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
                Err(error)=>return Err(denied(error)),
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
        let owner = entry
            .owner(current.target(), a.principal(), false)
            .map_err(denied)?;
        let owner = activation.current(owner).map_err(denied)?;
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
            offer.ready(&evidence)?;
        }
        *stage = "ready-commit";
        let record = loop {
            match self.media.store.complete_native_offer_with_peer(
                credential,
                lease,
                &activation_proof,
                &evidence,
            ) {
                Ok(record) => break record,
                Err(error)
                    if error.code == "authority-busy"
                        && Instant::now() < deadline
                        && !a.invocation_cancellation().is_cancelled() =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await
                }
                Err(error) => return Err(error),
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
