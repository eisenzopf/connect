//! Actual managed telephone movement, retained capture and independent lifetime.
use super::continuation::{Invocation, Phase};
mod cold;
mod final_current;
mod managed_final;
use super::*;
use crate::{
    canonical_consultation::{retry_metadata, store_call},
    canonical_replacement::PreparedReplacement,
};
use connect_store::{
    TelephoneMediaOrigin, TelephoneReplacementCommitUncertain, TelephoneReplacementCommitted,
};
use rvoip_core::{
    adapter::EndReason,
    ids::{ConnectionId, ParticipantId, SessionId},
    participant_transitions::EndpointConfirmationPolicy,
};
type MovementWork<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
#[derive(Clone)]
pub(crate) enum Capture {
    Known(Arc<KnownCut>),
    Unknown(Arc<TelephoneReplacementCommitUncertain>),
}
pub(crate) struct KnownCut {
    captured: Arc<TelephoneReplacementCommitted>,
    programme: std::sync::Weak<connect_store::TelephoneProgrammePreparation>,
    recorded: tokio::sync::OnceCell<()>,
}
impl KnownCut {
    /// The preparation watcher and movement owner may observe one cut.
    /// Once its immutable receipt is durable, neither reenters the writer.
    pub(crate) async fn record(&self, runtime: &Runtime) -> Result<()> {
        if self.recorded.get().is_some() {
            return Ok(());
        }
        // The preparation watcher checks this same receipt. Only the cold
        // writer future is boxed; the common already-durable path allocates nothing.
        let write: MovementWork<'_> = Box::pin(async {
            self.recorded
                .get_or_try_init(|| async {
                    retry_metadata(&runtime.media.store, &runtime.stop, || {
                        let store = runtime.media.store.clone();
                        let capture = self.captured.clone();
                        let programme = self.programme.clone();
                        store_call(move || {
                            let programme = programme.upgrade().ok_or_else(Error::forbidden)?;
                            store.record_telephone_programme_committed(&capture, &programme)
                        })
                    })
                    .await
                    .map(|_| ())
                })
                .await
                .copied()
        });
        write.await
    }
}
impl Runtime {
    // A handoff is one control action. Keep its future out of both the SIP
    // signaling loop and the preparation watcher’s coroutine type graph.
    pub(super) fn move_telephone_replacement<'a>(
        self: &'a Arc<Self>,
        root: &'a Arc<PreparedReplacement>,
        leg: &'a Arc<allocation::Allocated>,
        started: &'a Arc<media::Started>,
    ) -> MovementWork<'a> {
        Box::pin(async move {
            // A single movement owns this latch from final preparation through
            // durable projection or observed termination of this exact SIP route.
            let _incumbent_projection = started.policy.incumbent_projection.clone().drop_guard();
            let run: MovementWork<'_> =
                Box::pin(self.complete_telephone_movement(root, leg, started));
            let result = run.await;
            if result.is_err()
                && root.handle.is_committed()
                && !started.policy.incumbent_projection.is_cancelled()
            {
                self.retire_unprojected_telephone_cut(root, leg).await;
            }
            result
        })
    }

    async fn retire_unprojected_telephone_cut(
        &self,
        root: &PreparedReplacement,
        leg: &allocation::Allocated,
    ) {
        let candidate = &root.handle.intent().replacement;
        let mut retiring = false;
        loop {
            // The physical codec can stop before the SIP dialog. Check the
            // exact allocated adapter and reserved candidate id on a blocking
            // worker so its cold mapping mutex never parks a media executor.
            let adapter = leg.adapter.clone();
            let id = candidate.clone();
            let live = crate::runtime_retention::spawn_blocking(
                crate::runtime_retention::Kind::NativeRetirement,
                move || adapter.is_connection_live(&id),
            )
            .await;
            if matches!(live, Ok(false)) {
                break;
            }
            if retiring || !matches!(live, Ok(true)) {
                tracing::warn!("Unprojected SIP route absence remains unconfirmed");
                break;
            }
            retiring = true;
            {
                let _ = self
                    .core
                    .end_connection(candidate.clone(), EndReason::Normal)
                    .await;
            }
            tokio::select! {
                _ = self.stop.cancelled() => break,
                _ = leg.context.route_retired(candidate,root.handle.prepared_binding().generation()) => (),
            }
        }
    }

    async fn complete_telephone_movement(
        self: &Arc<Self>,
        root: &Arc<PreparedReplacement>,
        leg: &Arc<allocation::Allocated>,
        started: &Arc<media::Started>,
    ) -> Result<()> {
        let until = self.managed_publication_cutoff(
            root.handle.intent().operation_id.as_str(),
            root.deadline
                .min(tokio::time::Instant::now() + std::time::Duration::from_secs(5)),
        )?;
        let (attempt, outcome, handle, owner, revisions, observed, cleanup) = match self
            .commit_prepared_telephone_cut(root, started, until)
            .await?
        {
            managed_final::Outcome::Uncertain { attempt, error } => {
                let capture = Arc::new(attempt.uncertain());
                *started.commit.lock().map_err(|_| Error::storage())? =
                    Some(Capture::Unknown(capture.clone()));
                root.observation_changed();
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let capture = capture.clone();
                    store_call(move || {
                        store.record_telephone_replacement_commit_uncertain(&capture)
                    })
                })
                .await?;
                return Err(error);
            }
            managed_final::Outcome::Published {
                attempt,
                outcome,
                handle,
                owner,
                revisions,
                observed,
                cleanup,
            } => (
                attempt, outcome, handle, owner, revisions, observed, cleanup,
            ),
        };
        let revisions = match revisions {
            Ok(value) => value,
            Err(error) => {
                let capture = Arc::new(attempt.uncertain());
                *started.commit.lock().map_err(|_| Error::storage())? =
                    Some(Capture::Unknown(capture.clone()));
                root.observation_changed();
                retry_metadata(&self.media.store, &self.stop, || {
                    let store = self.media.store.clone();
                    let capture = capture.clone();
                    store_call(move || {
                        store.record_telephone_replacement_commit_uncertain(&capture)
                    })
                })
                .await?;
                return Err(error);
            }
        };
        let actual = outcome
            .media
            .participant_replacement
            .as_ref()
            .ok_or_else(Error::forbidden)?;
        if !root.handle.is_committed() {
            return Err(Error::forbidden());
        }
        let role = match &actual.role {
            rvoip_core::participant::ParticipantRole::Observer => "observer".into(),
            rvoip_core::participant::ParticipantRole::Custom(role) => role.clone(),
            _ => return Err(Error::forbidden()),
        };
        let confirmation = match &actual.confirmation {
            EndpointConfirmationPolicy::MediaOnly => serde_json::json!({"type":"media-only"}),
            EndpointConfirmationPolicy::AnsweredDtmf { digits } => {
                serde_json::json!({"type":"answered-dtmf","digits":digits})
            }
        };
        let movement = serde_json::json!({"operation_id":actual.operation_id,"session":actual.session.as_str(),"participant":actual.participant.as_str(),"membership_epoch":actual.membership_epoch,"source":actual.replaced.as_str(),"candidate":actual.admitted.as_str(),"retained":actual.retained.as_str(),"endpoint":actual.endpoint.as_str(),"device":actual.device.as_str(),"generation":actual.generation,"participant_revision":actual.revision,"role":role,"confirmation":confirmation});
        let stream_revision = *outcome
            .media
            .receiver_revisions
            .get(&actual.admitted)
            .ok_or_else(Error::forbidden)?;
        let capture = Arc::new(attempt.committed(
            movement,
            outcome.new_stream.logical.as_str(),
            stream_revision,
            revisions,
        )?);
        let prepared_routes = started
            .policy
            .programme
            .load_full()
            .ok_or_else(Error::forbidden)?
            .preparation()
            .clone();
        let known = Arc::new(KnownCut {
            captured: capture.clone(),
            programme: Arc::downgrade(&prepared_routes),
            recorded: tokio::sync::OnceCell::new(),
        });
        *started.commit.lock().map_err(|_| Error::storage())? = Some(Capture::Known(known.clone()));
        root.observation_changed();
        observed.recorded();
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        let retired = leg.context.route_retired(
            &root.handle.intent().replacement,
            root.handle.prepared_binding().generation(),
        );
        tokio::pin!(retired);
        loop {
            events.arm()?;
            match known.record(self).await {
                Ok(()) => break,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) && !self.stop.is_cancelled()
                        && started.policy.physical_current() =>
                {
                    tokio::select! {
                        _ = self.stop.cancelled() => return Err(Error::forbidden()),
                        _ = &mut retired => return Err(Error::forbidden()),
                        _ = events.changed(true) => {},
                    }
                }
                Err(error) => return Err(error),
            }
        }
        // Core already committed this exact route. A temporarily unavailable
        // projection writer must not return custody to pre-commit cleanup.
        let origin = loop {
            events.arm()?;
            let store = self.media.store.clone();
            let original = capture.clone();
            let programme = prepared_routes.clone();
            let result = store_call(move || {
                store.prepare_telephone_programme_publication(&original, &programme)
            })
            .await;
            match result {
                Ok(origin) => break origin,
                Err(error)
                    if matches!(
                        error.code.as_str(),
                        "authority-busy" | "storage-unavailable"
                    ) && !self.stop.is_cancelled()
                        && started.policy.physical_current() =>
                {
                    tokio::select! {
                        _ = self.stop.cancelled() => return Err(Error::forbidden()),
                        _ = &mut retired => return Err(Error::forbidden()),
                        _ = events.changed(true) => {},
                    }
                }
                Err(error) => return Err(error),
            }
        };
        // The successor's durable appearance now exists. The former Native
        // lifetime may settle without publishing a false participant departure.
        started.policy.incumbent_projection.cancel();
        // The packet policy retains these routes until normal enrollment has
        // published. The settled journal witness keeps only a weak reference.
        drop(prepared_routes);
        let mut confirmed = cleanup.is_ok();
        for id in handle.audience().commit().connections() {
            if id != &outcome.replaced
                && id != &outcome.admitted
                && self.native_connection_live(id)
                && self
                    .observe_native_audio_audience_commit(id, handle.audience().commit())
                    .is_err()
            {
                confirmed = false;
            }
        }
        // Upgrade the original cut's selected grants to the established route.
        // Public completion follows enrollment of the enduring packet epochs.
        if !confirmed || !started.policy.physical_current() {
            self.retire_telephone_connection(&origin, leg, &started.policy)
                .await;
            return Err(Error::new(
                "reconciliation-required",
                "Known telephone movement lost target authority",
            ));
        }
        if started.policy.establish(origin.clone(), owner).is_err()
            || leg.writer.established.set(origin.clone()).is_err()
        {
            self.retire_telephone_connection(&origin, leg, &started.policy)
                .await;
            return Err(Error::forbidden());
        }
        let session = SessionId::from_string(origin.snapshot().session_id.clone());
        let id = ConnectionId::from_string(origin.snapshot().runtime_connection_id.clone());
        #[cfg(feature = "test-support")]
        self.media
            .await_replacement_projection_for_test(
                &format!(
                    "telephone-programme-enrollment:{}",
                    root.handle.intent().operation_id.as_str()
                ),
                false,
                tokio::time::Instant::now() + std::time::Duration::from_secs(8),
                &self.stop,
            )
            .await?;
        loop {
            events.arm()?;
            let publication = retry_metadata(&self.media.store, &self.stop, || async {
                if !started.policy.established_signal_current() {
                    return Err(Error::forbidden());
                }
                // Revalidate the original physical owners and selected packet
                // epochs after a failed acknowledgement, even on stable topology.
                let enrollment =
                    crate::canonical_media::route_enrollment::EnrollmentGeneration::default();
                self.try_enroll_selected_media_routes(&session, &id, &enrollment)?;
                // All selected long-lived grants now have real current epochs.
                // An in-flight old packet retains its exact, revocable lease.
                started.policy.programme.store(None);
                let store = self.media.store.clone();
                let original = origin.clone();
                store_call(move || store.complete_telephone_route_publication(&original)).await
            })
            .await;
            match publication {
                Ok(()) => break,
                Err(error)
                    if !self.stop.is_cancelled()
                        && matches!(
                            error.code.as_str(),
                            "authority-busy" | "storage-unavailable"
                        ) =>
                {
                    // The physical cut is irreversible. An unavailable journal
                    // cannot withdraw an established route or authorize redial.
                    tracing::debug!(target:"connect_service::telephone_replacement",code=%error.code,"Original SIP route acknowledgment is pending");
                    tokio::select! {
                        _ = self.stop.cancelled() => return Err(Error::forbidden()),
                        _ = &mut retired => return Err(Error::forbidden()),
                        _ = events.changed(true) => {},
                    }
                }
                Err(error) => {
                    self.retire_telephone_connection(&origin, leg, &started.policy)
                        .await;
                    return Err(error);
                }
            }
        }
        self.media.remove(&outcome.replaced);
        tracing::debug!(target:"connect_service::telephone_replacement",generation=origin.snapshot().generation,"Telephone actual managed movement committed");
        self.watch_telephone_connection(origin, leg, started).await;
        Ok(())
    }
    async fn watch_telephone_connection(
        self: &Arc<Self>,
        origin: Arc<TelephoneMediaOrigin>,
        leg: &Arc<allocation::Allocated>,
        started: &Arc<media::Started>,
    ) {
        let id = ConnectionId::from_string(origin.snapshot().runtime_connection_id.clone());
        let signal_leg = crate::canonical_sip_signal::SipLeg::Established(started.policy.clone());
        let Ok((adapter, _)) = self.telephone_route(&leg.route.policy.route_reference) else {
            return;
        };
        let mut received = None;
        let mut turns = crate::canonical_received_dtmf::Turns::default();
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        let retired = leg.context.route_retired(&id, origin.snapshot().generation);
        tokio::pin!(retired);
        let mut refresh = true;
        let mut expiry = None::<i64>;
        let session = SessionId::from_string(origin.snapshot().session_id.clone());
        let participant = ParticipantId::from_string(origin.snapshot().participant_id.clone());
        let enrollment = crate::canonical_media::route_enrollment::EnrollmentGeneration::default();
        let mut enrolled_role = None;
        loop {
            if self.stop.is_cancelled() || signal_leg.cancelled() {
                break;
            }
            if refresh {
                if events.arm().is_err() {
                    break;
                }
                expiry = None;
                // Existing RTP and each named signal direction are independent.
                // All reads are released before metadata waits or queued inputs.
                let role = match started
                    .policy
                    .installed_routes()
                    .ok()
                    .and_then(|routes| routes.current_publish_lease())
                    .filter(|(_, until)| *until > chrono::Utc::now().timestamp())
                    .map_or_else(
                        || {
                            self.media
                                .store
                                .try_telephone_media_read(origin.clone())
                                .map(|read| {
                                    read.current()
                                        .then(|| (read.role().to_owned(), read.expires_at()))
                                })
                        },
                        |lease| Ok(Some(lease)),
                    ) {
                    Ok(role) => role,
                    Err(error) if matches!(error.code.as_str(), "forbidden" | "unauthorized") => {
                        None
                    }
                    Err(_) => {
                        tokio::select! {biased;
                            _=self.stop.cancelled()=>break,
                            _=&mut retired=>break,
                            _=events.changed(true)=>continue,
                        }
                    }
                };
                if role.is_none() {
                    let mut signal_current = false;
                    let mut busy = false;
                    for direction in [
                        connect_store::TelephoneSignalDirection::FromTelephone,
                        connect_store::TelephoneSignalDirection::ToTelephone,
                    ] {
                        match self
                            .media
                            .store
                            .try_telephone_signal_read(origin.clone(), direction)
                        {
                            Ok(read) if read.current() => {
                                signal_current = true;
                                let deadline = read.expires_at();
                                expiry = Some(expiry.map_or(deadline, |old| old.min(deadline)));
                            }
                            Ok(_) => (),
                            Err(error)
                                if matches!(error.code.as_str(), "forbidden" | "unauthorized") =>
                            {
                                ()
                            }
                            Err(_) => busy = true,
                        }
                    }
                    if !signal_current && !busy {
                        break;
                    }
                    if !signal_current {
                        tokio::select! {biased;
                            _=self.stop.cancelled()=>break,
                            _=&mut retired=>break,
                            _=events.changed(true)=>continue,
                        }
                    }
                }
                if let Some((role, until)) = role {
                    expiry = Some(until);
                    let desired = crate::canonical_runtime::participant_role(&role);
                    let read_role = || {
                        self.core
                            .try_participant_role_snapshot(&session, &participant)
                    };
                    let mut observed = read_role();
                    if observed
                        .as_ref()
                        .is_ok_and(|(_, current)| current.as_ref() != Some(&desired))
                    {
                        self.reconcile_connection_role(&id).await;
                        observed = read_role();
                    }
                    // A promotion changes which audio source edges Core offers for
                    // enrollment without changing a receiver's selection intent.
                    // A sibling attachment can project this shared role first.
                    if let Ok((_, current)) = observed {
                        enrollment.observe_role(&mut enrolled_role, current, &desired);
                    }
                }
                if started
                    .policy
                    .installed_routes()
                    .is_ok_and(|routes| routes.needs_refresh())
                {
                    enrollment.invalidate();
                }
                self.enroll_selected_media_routes(&session, &id, &enrollment);
                refresh = false;
            }
            if received.is_none() {
                if let (Ok(controller), Ok(principal)) =
                    (signal_leg.controller(), signal_leg.principal())
                {
                    if let Ok(subscription) = adapter.subscribe_managed_dtmf_source(
                        &self.core,
                        id.clone(),
                        &controller,
                        principal,
                    ) {
                        received = Some(subscription);
                    }
                }
            }
            let deadline = async {
                if let Some(until) = expiry {
                    let ms = until
                        .saturating_mul(1000)
                        .saturating_sub(chrono::Utc::now().timestamp_millis());
                    tokio::time::sleep(std::time::Duration::from_millis(ms.max(0) as u64)).await;
                } else {
                    std::future::pending::<()>().await
                }
            };
            let input = async {
                match received.as_mut() {
                    Some(subscription) => subscription.recv().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {biased;
                _=self.stop.cancelled()=>break,
                _=&mut retired=>break,
                _=deadline=>refresh=true,
                _=events.changed(false)=>refresh=true,
                item=input=>match item {
                    Some(observed)=>if let Err(error)=self.enqueue_received_dtmf(signal_leg.clone(),observed,&mut turns){
                        tracing::debug!(code=%error.code,"Established SIP received signal refused before journal admission");
                    },
                    None=>received=None,
                }
            }
        }
        drop(received);
        self.retire_telephone_connection(&origin, leg, &started.policy)
            .await;
    }
    async fn retire_telephone_connection(
        &self,
        origin: &Arc<TelephoneMediaOrigin>,
        leg: &allocation::Allocated,
        policy: &Arc<media::Policy>,
    ) {
        let id = ConnectionId::from_string(origin.snapshot().runtime_connection_id.clone());
        let Ok((adapter, _)) = self.telephone_route(&leg.route.policy.route_reference) else {
            return;
        };
        // Whoever stays in the call does not wait for this phone's BYE.
        let session = SessionId::from_string(origin.snapshot().session_id.clone());
        self.core.detach_session_connection(&session, &id);
        if adapter.is_connection_live(&id) {
            let _ = self
                .core
                .end_connection(id.clone(), EndReason::Normal)
                .await;
            tokio::select! {
                _=self.stop.cancelled()=>(),
                _=leg.context.route_retired(&id, origin.snapshot().generation)=>(),
            }
        }
        let mut events = crate::canonical_consultation::MovementWait::new(&self.media.store);
        loop {
            if events.arm().is_err() {
                break;
            }
            let absent = Absent {
                adapter: adapter.clone(),
                id: id.clone(),
                generation: origin.snapshot().generation,
            };
            let store = self.media.store.clone();
            let origin = origin.clone();
            if store_call(move || store.settle_telephone_connection_cleanup(&origin, &absent))
                .await
                .is_ok()
            {
                break;
            }
            if adapter.is_connection_live(&id) {
                tracing::warn!("SIP route retirement still unconfirmed");
                break;
            }
            tokio::select! {
                _=self.stop.cancelled()=>break,
                _=events.changed(true)=>(),
            }
        }
        self.media.remove_telephone_target(&id, policy);
    }
}
struct Absent {
    adapter: Arc<SipAdapter>,
    id: ConnectionId,
    generation: u64,
}
impl connect_store::TelephoneConnectionRuntimeObservation for Absent {
    fn observe_absent(&self, id: &str, generation: u64) -> Result<()> {
        if id != self.id.as_str()
            || generation != self.generation
            || self.adapter.is_connection_live(&self.id)
        {
            return Err(Error::new(
                "reconciliation-required",
                "Telephone route absence is not confirmed",
            ));
        }
        Ok(())
    }
}
