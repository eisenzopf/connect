//! Commands still owned by the Store keep their own proof and effect reservation.
use super::*;

mod apply;
use rvoip_uctp::v2::native::CanonicalNativeAdapter;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Control {
    End,
    Quality,
    Gates,
    Codecs,
    Advertise,
    Selection,
}

impl Control {
    fn from_envelope(e: &Envelope) -> Result<Self> {
        let wire = intent(e)?;
        match wire.command {
            Command::End => Ok(Self::End),
            Command::Subscribe | Command::Unsubscribe => Ok(Self::Selection),
            Command::Update if wire.quality_interval_ms().is_some() => Ok(Self::Quality),
            Command::Update
                if connect_protocol::native_gates::is_gate(&e.original()["payload"]) =>
            {
                Ok(Self::Gates)
            }
            Command::Update => Ok(Self::Codecs),
            Command::Advertise => Ok(Self::Advertise),
            _ => Err(Error::forbidden()),
        }
    }
}

struct Attempt {
    a: Arc<AuthorizedEnvelope>,
    credential: String,
    physical: Arc<Physical>,
    native: Arc<CanonicalNativeAdapter>,
    id: ConnectionId,
    plan: Option<Plan>,
    lease: connect_store::NativeStreamLease,
    started: connect_protocol::transitions::OperationRecord,
    tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    kind: Control,
}

impl Runtime {
    pub(crate) async fn accept_after_managed(
        &self,
        a: &AuthorizedEnvelope,
        physical: &Physical,
        credential: &str,
    ) -> Result<connect_protocol::transitions::OperationRecord> {
        let deadline = Instant::now() + Duration::from_secs(1);
        let cancelled = a.invocation_cancellation();
        let connection = intent(a.envelope())?.connection_id;
        loop {
            if self.stop.is_cancelled()
                || cancelled.is_cancelled()
                || physical.lifetime.is_cancelled()
            {
                return Err(Error::forbidden());
            }
            if Instant::now() >= deadline {
                return Err(Error::new(
                    "busy",
                    "Managed reconciliation has not settled before control admission",
                ));
            }
            physical.validate(
                a,
                a.authority::<StoreInvocationAuthority>()
                    .ok_or_else(Error::forbidden)?,
            )?;
            // None alone proves that this exact intent has made no ledger or
            // engine effect. Accepted records and all errors leave the loop;
            // an uncertain effect is never submitted again here.
            // Arm before checking the parent, including the race between
            // observing a busy managed reconciliation and entering select.
            let released = self.media.store.native_command_progress(&connection)?;
            if let Some(record) = self
                .media
                .store
                .try_accept_native_control_with_peer(credential, proof(a)?)?
            {
                return Ok(record);
            }
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => return Err(Error::forbidden()),
                _ = cancelled.cancelled() => return Err(Error::forbidden()),
                _ = physical.lifetime.cancelled() => return Err(Error::forbidden()),
                _ = tokio::time::sleep_until(deadline) => return Err(Error::new("busy", "Managed reconciliation has not settled before control admission")),
                _ = released => {},
            }
        }
    }
    pub(super) async fn ledger_stream_worker(
        self: Arc<Self>,
        a: Arc<AuthorizedEnvelope>,
        physical: Arc<Physical>,
        credential: String,
        tx: tokio::sync::oneshot::Sender<Result<crate::canonical_native::Reply>>,
    ) {
        let native = match self.native_adapter(physical.binding.transport()) {
            Ok(native) => native,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        let store = &self.media.store;
        match proof(&a).and_then(|p| store.native_stream_record_with_peer(&credential, p)) {
            Ok(Some(record)) if record.state != OperationState::Accepted => {
                let _ = tx.send(Ok(crate::canonical_native::Reply {
                    record,
                    answered: false,
                }));
                return;
            }
            Ok(_) => (),
            Err(e) => {
                crate::peer_authority::observe_unavailable(
                    "native-stream-worker",
                    a.envelope().payload().kind(),
                    "replay-read",
                    &e,
                );
                let _ = tx.send(Err(e));
                return;
            }
        }
        // A foreign physical replay must not fail an already accepted original
        // root. Resolve this exact source before creating/mutating its ledger.
        let physical_source = (|| {
            physical.validate(
                &a,
                a.authority::<StoreInvocationAuthority>()
                    .ok_or_else(Error::forbidden)?,
            )?;
            if physical.lifetime.is_cancelled() {
                return Err(Error::forbidden());
            }
            let source = store.project_native_stream_with_peer(&credential, proof(&a)?)?;
            let id = ConnectionId::from_string(source.connection.runtime_connection_id);
            let bound = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            if !Arc::ptr_eq(&bound, &physical.binding) {
                return Err(Error::forbidden());
            }
            Ok(())
        })();
        if let Err(error) = physical_source {
            crate::peer_authority::observe_unavailable(
                "native-stream-worker",
                a.envelope().payload().kind(),
                "physical-source",
                &error,
            );
            let _ = tx.send(Err(error));
            return;
        }
        let kind = match Control::from_envelope(a.envelope()) {
            Ok(kind) => kind,
            Err(error) => {
                let _ = tx.send(Err(error));
                return;
            }
        };
        let admission = if kind == Control::End {
            self.accept_after_managed(&a, &physical, &credential).await
        } else {
            proof(&a).and_then(|p| store.accept_native_stream_with_peer(&credential, p))
        };
        let accepted = match admission {
            Ok(record) => record,
            Err(e) => {
                crate::peer_authority::observe_unavailable(
                    "native-stream-worker",
                    a.envelope().payload().kind(),
                    "accept",
                    &e,
                );
                let _ = tx.send(Err(e));
                return;
            }
        };
        if accepted.state != OperationState::Accepted {
            let _ = tx.send(Ok(crate::canonical_native::Reply {
                record: accepted,
                answered: false,
            }));
            return;
        }
        // Metadata retries share the accepted operation's absolute cutoff.
        // They cannot create an attempt, park a proposal lock or restart a
        // fresh command budget before the owned engine lease is begun.
        let preflight_remaining = accepted
            .expires_at
            .unwrap_or(0)
            .saturating_mul(1000)
            .saturating_sub(chrono::Utc::now().timestamp_millis())
            .max(0) as u64;
        let preflight_deadline = Instant::now() + Duration::from_millis(preflight_remaining);
        let mut preflight_stage = "source";
        let preflight = self.native_preflight(&a, preflight_deadline, || {
            preflight_stage = "source";
            let p = proof(&a)?;
            let authority = a
                .authority::<StoreInvocationAuthority>()
                .ok_or_else(Error::forbidden)?;
            physical.validate(&a, authority)?;
            if physical.lifetime.is_cancelled() {
                return Err(Error::forbidden());
            }
            let source = store.project_native_stream_with_peer(&credential, p)?;
            let id = ConnectionId::from_string(source.connection.runtime_connection_id.clone());
            let bound = native
                .physical_source(&id)
                .map_err(|_| Error::forbidden())?;
            if !Arc::ptr_eq(&bound, &physical.binding) {
                return Err(Error::forbidden());
            }
            if matches!(kind,Control::End|Control::Quality|Control::Advertise) {
                return Ok((id, None));
            }
            preflight_stage = "engine-plan";
            let plan = if kind == Control::Codecs {
                native
                    .plan_native_codec_update(&id, &a)
                    .map(Plan::Codecs)
            } else if kind == Control::Gates {
                native.plan_native_control(&id, &a).map(Plan::Gates)
            } else {
                native
                    .plan_native_subscriptions(&self.core, &id, &a)
                    .map(Plan::Subscriptions)
            }
            .map_err(|e| {
                tracing::debug!(?e, requested_revision=?a.envelope().expected_revision(), actual_revision=?native.media_controller(&id).ok().map(|c| c.revision()), "Native stream plan refused");
                match e {
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::NegotiationBusy => {
                        Error::new("busy", "Native media negotiation is in progress")
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::RevisionConflict { expected, actual } => {
                        Error::new("conflict", &format!("Native stream revision conflicts (expected {expected}, current {actual})"))
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Conflict => {
                        Error::new("conflict", "Native stream revision or catalog conflicts")
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Dispatch(
                        rvoip_uctp::v2::auth_dispatch::DispatchError::StorageUnavailable,
                    ) => Error::new("authority-busy", "Native subscription catalog is busy"),
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::Unsupported => {
                        if a.envelope().kind() == "stream.subscribe" {
                            return Error::new(
                                "incompatible-capabilities",
                                "Subscription capabilities have no usable intersection",
                            );
                        }
                        Error::new(
                            "unsupported-media-profile",
                            "Native control profile is not supported",
                        )
                    }
                    rvoip_uctp::v2::native_negotiation::NativeOfferError::NotReady
                        if a.envelope().kind() == "stream.subscribe" =>
                    {
                        Error::new("not-found", "Subscription source is unavailable")
                    }
                    _ => Error::forbidden(),
                }
            })?;
            if let Plan::Subscriptions(subscription) = &plan {
                if a.envelope().kind() == "stream.subscribe" {
                    preflight_stage = "source-compatibility";
                    let kinds = subscription
                        .default_media()
                        .iter()
                        .map(|kind| {
                            match kind {
                                rvoip_core::stream_lifecycle::Medium::Audio => "audio",
                                rvoip_core::stream_lifecycle::Medium::Video => "video",
                                rvoip_core::stream_lifecycle::Medium::Screen => "screen",
                                rvoip_core::stream_lifecycle::Medium::Data => "data",
                            }
                            .to_owned()
                        })
                        .collect::<Vec<_>>();
                    store.validate_native_subscription_sources_with_peer(&credential, p, &kinds)?;
                }
            }
            if let Plan::Subscriptions(subscription) = &plan {
                preflight_stage = "source-authorization";
                self.media.preflight_subscription_sources(
                    &self.core, a.clone(), &id, subscription.selection(), preflight_deadline,
                )?;
            }
            if let Some(media) = plan.media() {
                preflight_stage = "bind-plan";
                crate::peer_authority::bind_native_stream_plan(&a, media, physical.binding.transport())?;
            }
            Ok((id, Some(plan)))
        }).await;
        let (id, plan) = match preflight {
            Ok(v) => v,
            Err(e) => {
                tracing::debug!(target: "connect_service::canonical_native_streams", stage=preflight_stage, code=%e.code, "Native stream metadata preflight refused");
                let result = proof(&a)
                    .and_then(|p| {
                        store.refuse_native_stream_before_effect_with_peer(&credential, p, e)
                    })
                    .map(|record| crate::canonical_native::Reply {
                        record,
                        answered: false,
                    });
                let _ = tx.send(result);
                return;
            }
        };
        let (lease, started) =
            match proof(&a).and_then(|p| store.begin_native_stream_with_peer(&credential, p)) {
                Ok(Some(value)) => value,
                Ok(None) => {
                    let result = proof(&a)
                        .and_then(|p| store.accept_native_stream_with_peer(&credential, p))
                        .map(|record| crate::canonical_native::Reply {
                            record,
                            answered: false,
                        });
                    let _ = tx.send(result);
                    return;
                }
                Err(e) => {
                    crate::peer_authority::observe_unavailable(
                        "native-stream-worker",
                        a.envelope().payload().kind(),
                        "begin",
                        &e,
                    );
                    let _ = tx.send(Err(e));
                    return;
                }
            };

        self.apply_ledger_control(Attempt {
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
        })
        .await;
    }
}
