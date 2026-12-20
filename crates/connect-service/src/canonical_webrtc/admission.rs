//! Actual original RTC resource admission after the signed SDP handler exits.
use super::*;
mod commit;
use crate::canonical_media::webrtc::RtcInvocation;
use connect_store::NativeReadyObservation;
use rvoip_core::{
    ids::ParticipantId,
    participant_transitions::{ParticipantChange, ParticipantMutation},
    staged_streams::{MediaActivation, MediaOwner, StreamController},
    stream_lifecycle::{Medium, ReadyMediaBinding},
};
use std::collections::BTreeSet;

pub(super) struct Ready {
    activation: Arc<dyn MediaActivation>,
    controller: Arc<StreamController>,
    owner: MediaOwner,
    runtime: Arc<Runtime>,
    physical: Arc<Physical>,
    peer: Arc<rvoip_core::peer_admission::PeerAdmission>,
    expected: NativeReadyObservation,
    bindings: Vec<ReadyMediaBinding>,
}
impl Ready {
    // Resource observation only. These saved relationship values never grant
    // packet IO; the installed policy still derives fresh current authority.
    pub(super) fn current(&self) -> Result<()> {
        self.observe_resources(false).map(|_| ())
    }
}
impl NativeOfferRuntimeObservation for Ready {
    fn bindings(&self) -> Result<Vec<connect_protocol::native_streams::CodecBinding>> {
        self.observe()?;
        crate::canonical_native_streams::codec_bindings(&self.bindings)
    }
    fn observe(&self) -> Result<NativeOfferObservation> {
        self.observe_resources(true)
    }
}
impl Ready {
    fn observe_resources(&self, original_revision: bool) -> Result<NativeOfferObservation> {
        let physical_closed = self.physical.lifetime.is_cancelled();
        let runtime_stopped = self.runtime.stop.is_cancelled();
        let peer_closed = self.peer.is_closed();
        let revision = self.controller.revision();
        let bindings = self.controller.active_bindings();
        let bindings_match = same_bindings(&bindings, &self.bindings);
        let generation = self.activation.confirmed_generation();
        if physical_closed
            || runtime_stopped
            || peer_closed
            || (if original_revision {
                revision != self.expected.stream_revision
            } else {
                revision < self.expected.stream_revision
            })
            || !bindings_match
            || generation != Some(self.expected.generation)
        {
            tracing::debug!(target: "connect_service::canonical_webrtc::ready", connection=%self.expected.runtime_connection_id,
                original_revision, physical_closed, runtime_stopped, peer_closed, revision,
                expected_revision=self.expected.stream_revision, bindings_match, binding_count=bindings.len(),
                ?generation, expected_generation=self.expected.generation, "RTC original resource observation refused");
            return Err(Error::forbidden());
        }
        let owner = self
            .activation
            .current(self.owner.clone())
            .map_err(denied)?;
        if owner.connection.connection().as_str() != self.expected.runtime_connection_id
            || owner.connection.generation() != self.expected.generation
            || owner.member.participant().as_str() != self.expected.participant_id
            || owner.member.epoch() != self.expected.membership_epoch
            || owner.endpoint.endpoint().as_str() != self.expected.endpoint_id
            || owner.endpoint.device().as_str() != self.expected.device_id
        {
            return Err(Error::forbidden());
        }
        let session = self
            .runtime
            .core
            .session(&SessionId::from_string(self.expected.session_id.clone()))
            .ok_or_else(Error::forbidden)?;
        let session = session
            .try_read()
            .map_err(|_| Error::new("authority-busy", "RTC managed Session observation is busy"))?;
        if session.conversation_id.as_str() != self.expected.conversation_id
            || !session
                .connections
                .get(&ConnectionId::from_string(
                    self.expected.runtime_connection_id.clone(),
                ))
                .is_some_and(|c| c.participant_id.as_str() == self.expected.participant_id)
            || !session.participants.contains(&ParticipantId::from_string(
                self.expected.participant_id.clone(),
            ))
        {
            tracing::debug!(target: "connect_service::canonical_webrtc::ready", connection=%self.expected.runtime_connection_id,
                original_revision, expected_participant=%self.expected.participant_id,
                connection_present=session.connections.contains_key(&ConnectionId::from_string(self.expected.runtime_connection_id.clone())),
                participant_present=session.participants.contains(&ParticipantId::from_string(self.expected.participant_id.clone())),
                "RTC original Session observation refused");
            return Err(Error::forbidden());
        }
        Ok(NativeOfferObservation::Ready(self.expected.clone()))
    }
}
fn same_bindings(current: &[ReadyMediaBinding], expected: &[ReadyMediaBinding]) -> bool {
    current.len() == expected.len()
        && current.iter().zip(expected).all(|(a, b)| {
            a.negotiated == b.negotiated
                && a.transport_id == b.transport_id
                && a.stream_local_id == b.stream_local_id
                && a.generation == b.generation
                && a.connection_generation == b.connection_generation
                && a.source_ready == b.source_ready
                && a.sink_ready == b.sink_ready
        })
}
fn denied<T: std::fmt::Debug>(error: T) -> Error {
    tracing::debug!(?error, "RTC actual admission boundary refused");
    Error::forbidden()
}
impl Runtime {
    pub(super) async fn webrtc_admit(
        self: &Arc<Self>,
        owned: &mut Owned,
        physical: Arc<Physical>,
        credential: &str,
        operation_stop: &CancellationToken,
    ) -> Result<Ready> {
        let id = owned.id.as_ref().ok_or_else(Error::forbidden)?;
        let deadline = owned.deadline.ok_or_else(Error::forbidden)?;
        let host = self.webrtc.get().ok_or_else(Error::forbidden)?;
        let adapter = host.adapter();
        let entry = owned.entry.as_ref().ok_or_else(Error::forbidden)?.clone();
        let controller = owned
            .controller
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .clone();
        let attempt = owned.attempt.as_ref().ok_or_else(Error::forbidden)?.clone();
        let peer = owned.peer.as_ref().ok_or_else(Error::forbidden)?.clone();
        let binding = owned.binding.as_ref().ok_or_else(Error::forbidden)?;
        if !attempt.original_attempt().matches(&entry.origin, binding) {
            return Err(Error::forbidden());
        }
        // There is no original AuthorizedEnvelope, Store read or Core proposal
        // fence across the actual ICE/DTLS/primary-RTP wait. Dropping this wait
        // cannot discard the Backend's original SourceJob or its cleanup join.
        tokio::select! { biased;
            _=self.stop.cancelled()=>return Err(Error::forbidden()),
            _=operation_stop.cancelled()=>return Err(Error::forbidden()),
            _=pending::withdrawn(&entry.origin)=>return Err(Error::forbidden()),
            _=physical.lifetime.cancelled()=>return Err(Error::forbidden()),
            _=attempt.closed()=>return Err(Error::new("closed","Original RTC owner retired during resource preparation")),
            _=tokio::time::sleep_until(deadline)=>return Err(Error::new("timeout","RTC resource deadline")),
            result=adapter.wait_initial_media(id,deadline,physical.lifetime.child_token())=>result.map_err(denied)?,
        }
        let prepared = owned
            .quarantined
            .take()
            .ok_or_else(Error::forbidden)?
            .prepare()
            .await
            .map_err(denied)?;
        let store = self.media.store.clone();
        let origin = entry.origin.clone();
        let lease = owned.lease.clone().ok_or_else(Error::forbidden)?;
        let owner = lease.clone();
        let credential_for_read = credential.to_owned();
        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .min(Duration::from_secs(2));
        // Await this original bounded blocking acquisition; cancellation must
        // not detach a task that could still return a live authority interval.
        let until = deadline.min(Instant::now() + remaining);
        let wait =
            connect_store::AuthorityWait::new(until.saturating_duration_since(Instant::now()));
        let private = matches!(&owner, OfferAttempt::Private(_));
        let observed = loop {
            if Instant::now() >= until {
                break Err(Error::new(
                    "authority-busy",
                    "RTC original observation metadata is busy",
                ));
            }
            let (store, owner, credential, origin, wait) = (
                store.clone(),
                owner.clone(),
                credential_for_read.clone(),
                origin.clone(),
                wait.clone(),
            );
            // One whole attempt per blocking call. A busy refusal returns the
            // exact contended release, armed and rechecked before return.
            let (observed, mut wake) = self
                .owned_store_call(move || {
                    let mut wake = connect_store::NativeRecoveryWait::default();
                    let observed =
                        wake.recording(|| owner.resume(&store, &credential, &origin, &wait));
                    Ok((observed, wake))
                })
                .await?;
            match observed {
                Err(error)
                    if private
                        && error.code == "authority-busy"
                        && wake.blocked()
                        && Instant::now() < until =>
                {
                    // No control effect has started and every failed proof/read
                    // was dropped inside the attempt. Reuse the original wait;
                    // only the release, a stop or that cutoff ends this park.
                    let stops = [&self.stop, operation_stop, &physical.lifetime];
                    if !super::recovery::park(&mut wake, &stops, Some(until)).await {
                        if stops.iter().any(|stop| stop.is_cancelled()) {
                            return Err(Error::forbidden());
                        }
                        break Err(error);
                    }
                }
                result => break result,
            }
        };
        let (proof, read) = observed.map_err(|error| {
            tracing::debug!(code=%error.code, "RTC initial authority observation refused");
            error
        })?;
        if self.stop.is_cancelled()
            || operation_stop.is_cancelled()
            || physical.lifetime.is_cancelled()
        {
            return Err(Error::forbidden());
        }
        let current_plan = crate::canonical_media::offer_plan(
            read.target(),
            &crate::canonical_native::base_profile()?,
            &entry.principal,
        )
        .map_err(denied)?
        .1;
        if current_plan.selected() != entry.plan.selected()
            || current_plan.rejected() != entry.plan.rejected()
        {
            return Err(Error::new(
                "conflict",
                "RTC original negotiated plan is no longer current",
            ));
        }
        let source_remaining = Duration::from_millis(
            proof
                .as_ref()
                .map_or_else(|| lease.expires_at(), |held| held.expires_at())
                .saturating_mul(1000)
                .saturating_sub(chrono::Utc::now().timestamp_millis())
                .max(0) as u64,
        );
        let deadline = deadline
            .min(Instant::now() + source_remaining)
            .min(Instant::now() + Duration::from_secs(5));
        let sid = SessionId::from_string(entry.origin.session_id().to_owned());
        let handoff_preparation = read.target().handoff_preparation;
        let mut invocation = RtcInvocation {
            policy: self.media.clone(),
            connection: entry.clone(),
            proof,
            read,
            peer: peer.clone(),
            operation: if handoff_preparation {
                entry.origin.offer_record_id().into()
            } else {
                lease.operation_id().into()
            },
            correlation: owned.correlation.clone().ok_or_else(Error::forbidden)?,
            participant_revision: self
                .participant_revision_until(&sid, deadline, &physical.lifetime)
                .await?,
            cancel: physical.lifetime.child_token(),
            deadline,
        };
        invocation.check(&self.media).map_err(denied)?;
        if let OfferAttempt::Session(operation) = &lease {
            if handoff_preparation || owned.transport.is_none() {
                return Err(Error::forbidden());
            }
            operation.committing()?;
        }
        if handoff_preparation {
            prepared
                .activate_muted_with_held(Arc::new(invocation.clone()))
                .await
                .map_err(denied)?;
        } else {
            prepared
                .activate_with_held(Arc::new(invocation.clone()))
                .await
                .map_err(denied)?;
        }
        if let Some(offer) = &owned.transport {
            // The host wrote a validated SDP answer on the original socket.
            // Bind the actual activated ports, before participant admission.
            offer.answered(self, &controller.active_bindings())?;
        }
        let mut admitted = None;
        for _ in 0..8 {
            invocation.participant_revision = self
                .participant_revision_until(&sid, deadline, &invocation.cancel)
                .await?;
            let mutation = ParticipantMutation {
                operation_id: invocation.operation.clone(),
                correlation_id: invocation.correlation.clone(),
                expected_revision: invocation.participant_revision,
                participant: ParticipantId::from_string(entry.origin.participant_id().to_owned()),
                change: ParticipantChange::Admit {
                    connection: id.clone(),
                    role_override: Some(crate::canonical_runtime::participant_role(
                        &invocation.read.target().presence_role,
                    )),
                },
            };
            let result = if handoff_preparation {
                self.core
                    .admit_private_peer_session_connection_with_held(
                        peer.clone(),
                        &sid,
                        entry.principal.clone(),
                        mutation,
                        deadline,
                        invocation.cancel.child_token(),
                        &invocation,
                    )
                    .await
            } else {
                self.core
                    .admit_peer_session_connection_with_held(
                        peer.clone(),
                        &sid,
                        entry.principal.clone(),
                        mutation,
                        deadline,
                        invocation.cancel.child_token(),
                        &invocation,
                    )
                    .await
            };
            match result {
                Ok(receipt)=>{admitted=Some(receipt);break;},
                Err(rvoip_core::orchestrator::participant_control::ParticipantControlError::Transition(
                    rvoip_core::participant_transitions::ParticipantTransitionError::Conflict))=>continue,
                Err(error)=>return Err(denied(error)),
            }
        }
        let admitted = admitted
            .ok_or_else(|| Error::new("conflict", "Concurrent RTC admission did not settle"))?;
        if !admitted.admitted.contains(id)
            || admitted.operation_id != invocation.operation
            || admitted.membership_epoch != entry.origin.membership_epoch()
        {
            return Err(Error::forbidden());
        }
        let activation = entry
            .activation()
            .map_err(denied)?
            .ok_or_else(Error::forbidden)?;
        let owner = entry
            .owner(invocation.read.target(), &entry.principal, false)
            .map_err(denied)?;
        let owner = activation.current(owner).map_err(denied)?;
        let bindings = controller.active_bindings();
        let selected = entry.plan.selected();
        if bindings.len() != selected.len()
            || bindings.iter().any(|b| !selected.contains(&b.negotiated))
        {
            return Err(Error::forbidden());
        }
        let ready = Ready {
            activation,
            owner,
            runtime: self.clone(),
            physical,
            peer,
            controller: controller.clone(),
            expected: NativeReadyObservation {
                private_consultation: None,
                handoff_preparation,
                conversation_id: entry.origin.conversation_id().into(),
                session_id: entry.origin.session_id().into(),
                runtime_connection_id: id.as_str().into(),
                participant_id: admitted.participant.as_str().into(),
                membership_epoch: admitted.membership_epoch,
                endpoint_id: invocation.read.target().connection.endpoint_id.clone(),
                device_id: invocation.read.target().device_id.clone(),
                generation: entry.origin.generation(),
                stream_revision: controller.revision(),
                participant_revision: admitted.revision,
                streams: selected
                    .iter()
                    .map(|s| s.requested.logical_id.as_str().into())
                    .collect(),
            },
            bindings,
        };
        ready
            .commit(credential, &invocation, &lease, owned.transport.as_ref())
            .await?;
        // All newly acquired readers disappear here, before idle monitoring.
        drop(invocation);
        let has_rtp = ready.bindings.iter().any(|binding| {
            matches!(
                binding.negotiated.requested.medium,
                Medium::Audio | Medium::Video | Medium::Screen
            )
        });
        if !handoff_preparation && has_rtp {
            // The original SDP and Core admission already ran. A busy
            // metadata read may only retry the installed RTP publication.
            tokio::select! { biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = ready.physical.lifetime.cancelled() => return Err(Error::forbidden()),
                _ = attempt.closed() => return Err(Error::forbidden()),
                result = async {
                    loop {
                        if Instant::now() >= deadline {
                            return Err(Error::new(
                                "authority-busy",
                                "RTC established media publication did not settle",
                            ));
                        }
                        let mut wake = connect_store::NativeRecoveryWait::default();
                        match wake.recording(|| {
                            entry.install_established_unary(&self.media.store, &ready.controller)
                        }) {
                            Ok(true) => return Ok(()),
                            Ok(false) => return Err(Error::forbidden()),
                            // A Store lock refused it: park on exactly that
                            // armed release, bounded by the original deadline.
                            Err(error) if error.code == "authority-busy" && wake.blocked() => {
                                // The enclosing select owns every stop.
                                if !super::recovery::park(&mut wake, &[], Some(deadline)).await {
                                    return Err(error);
                                }
                            }
                            // Core's stream-controller metadata lock has no
                            // release notice; this keeps its bounded retry.
                            Err(error) if error.code == "authority-busy" => {
                                tokio::time::sleep_until(
                                    deadline.min(Instant::now() + Duration::from_millis(5)),
                                ).await;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                } => result?,
            }
        }
        self.enroll_selected_media_routes(&sid, id, &entry.enrollment);
        if !handoff_preparation {
            // Original completion succeeded. Emit only binding metadata.
            crate::canonical_media::source_binding_witness::emit(
                &entry.origin,
                &ready.bindings,
                lease.operation_id(),
                crate::canonical_media::source_binding_witness::Phase::InitialReady,
            );
        }
        if handoff_preparation {
            self.queue_handoff_preparation(entry, ready.physical.lifetime.clone());
        }
        owned
            .resource_source
            .as_ref()
            .ok_or_else(Error::forbidden)?
            .admitted
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(ready)
    }
}
