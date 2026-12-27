//! The registered control worker owns the dispatch. The network request
//! waits on one receipt, never on a polling read of the operation table.
use super::{durable as d, terminal, Admission, JournalWriter, Observation, Request, Reservation};
use crate::{canonical_runtime::Runtime, session_runtime::durable_sink::OperationKey};
use connect_protocol::{transitions::OperationState, Error, Result};
use connect_store::{AuthorityWait, PeerAuthorityRequest, RuntimeSessionEnd, Store};
use std::{sync::Arc, time::Duration};
use tokio::{sync::oneshot, time::Instant};

pub(super) fn rejected(error: d::Error) -> Error {
    match error {
        d::Error::Busy => Error::new(
            "authority-busy",
            "Session end writer has no available capacity",
        ),
        d::Error::Conflict(_) => Error::new("conflict", "Session end original conflicts"),
        d::Error::Forbidden(_) => Error::forbidden(),
        _ => Error::storage(),
    }
}

pub(super) struct Dispatch {
    pub key: OperationKey,
    pub credential: String,
    pub request: Request,
    pub peer: Option<PeerAuthorityRequest>,
    pub cutoff: Instant,
}

impl Dispatch {
    async fn reacquire(&self, store: Arc<Store>) -> Result<RuntimeSessionEnd> {
        let peer = self.peer.clone();
        let request = self.request.clone();
        let credential = self.credential.clone();
        let until = self.cutoff;
        tokio::task::spawn_blocking(move || {
            let wait = AuthorityWait::new(
                until
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_secs(2)),
            );
            let proof = peer
                .as_ref()
                .map(|verified| store.admit_peer_authority(verified, &wait))
                .transpose()?;
            let grant = store.session_end_projection(&credential, request, proof.as_ref())?;
            if Instant::now() >= until {
                return Err(Error::forbidden());
            }
            Ok(grant)
        })
        .await
        .map_err(|_| Error::storage())?
    }

    /// A lost physical outcome is never an invitation to dispatch again.
    /// Preserve the exact committing attempt even when its issuer expires.
    async fn uncertain(
        &self,
        runtime: &Runtime,
        handle: Arc<d::Accepted>,
        effect: d::EffectKey,
    ) -> Result<d::OperationRecord> {
        let unit = runtime.media.store.runtime_journal_unit()?;
        let id = runtime.durable.ids().encode(handle.op());
        let actor = self.key.owner.clone();
        let done = runtime
            .durable
            .write_retained(move |tx| {
                let row = tx.close_operation(
                    handle.op(),
                    d::OperationState::Committing,
                    handle.revision(),
                    d::Close::Unknown,
                )?;
                tx.lose_effect_outcome(effect)?;
                tx.append_transition_journal(&[terminal(&row, &id, &actor)?])?;
                Ok((row, unit))
            })
            .await
            .map_err(rejected)?;
        let (row, unit) = done.value;
        drop(unit);
        // The attempted teardown is durably unresolved. Wake readers only
        // after this commit, without claiming a release or another attempt.
        runtime.media.store.announce(
            &self.key.owner,
            &self.key.operation,
            &runtime.durable.ids().encode(row.op),
            OperationState::Unknown,
            row.revision,
        );
        Ok(row)
    }

    async fn execute(
        &self,
        runtime: &Arc<Runtime>,
        grant: RuntimeSessionEnd,
    ) -> Result<d::OperationRecord> {
        let writer = &runtime.durable;
        runtime.require_open_session_turn(&grant.session().id)?;
        runtime.end_turn(&grant)?;
        if self.cutoff <= Instant::now() || runtime.stop.is_cancelled() {
            return Err(Error::forbidden());
        }
        let plan = Admission::from_grant(&grant).map_err(rejected)?;
        let cutoff = self.cutoff;
        let holds = runtime.end_holds.clone();
        let started = plan
            .accept_with(writer, runtime.media.store.clone(), move |tx, handle| {
                grant.verify_original(&handle)?;
                if cutoff <= Instant::now() {
                    return Err(d::Error::Forbidden("expired Session end"));
                }
                let (handle, effect) = tx.begin_effect_kept(
                    &handle,
                    d::EffectIntent {
                        provider: d::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )?;
                let (handle, issued) = holds.prepare(&grant, handle)?;
                Ok((handle, effect, issued, grant))
            })
            .await
            .map_err(rejected)?;
        let (handle, effect, issued, grant) = match started {
            Reservation::Replay(row) => return Ok(row),
            Reservation::New(original) => original,
        };
        // Acceptance and the effect claim committed together. Only the
        // original dispatch has a newly observable Committing status.
        runtime.media.store.announce(
            &self.key.owner,
            &self.key.operation,
            &writer.ids().encode(handle.op()),
            OperationState::Committing,
            handle.revision(),
        );
        let signal = writer.control_signal(&handle, effect).map_err(rejected)?;
        let joined = tokio::time::timeout_at(
            self.cutoff,
            runtime.join_session_end(grant, &handle, &signal, issued),
        )
        .await;
        let Ok(Ok(joined)) = joined else {
            return self.uncertain(runtime, handle, effect).await;
        };
        let Ok(final_grant) = self.reacquire(runtime.media.store.clone()).await else {
            return self.uncertain(runtime, handle, effect).await;
        };
        let projection = Arc::new(final_grant);
        let (row, proof) = loop {
            let recipient = self.key.owner.clone();
            let id = writer.ids().encode(handle.op());
            let released = projection.writer_release();
            let committed = writer
                .finish_session_end(handle.clone(), &signal, projection.clone(), move |row| {
                    terminal(row, &id, &recipient)
                })
                .await;
            match committed {
                Ok(done) => break done,
                Err(d::Error::Busy) if projection.current() && Instant::now() < self.cutoff => {
                    // The worker never waits on an owner of the Store mutex.
                    // Retry this SQL commit only, never the physical dispatch.
                    let wait =
                        AuthorityWait::new(self.cutoff.saturating_duration_since(Instant::now()));
                    let _cancel = wait.cancel_on_drop();
                    if matches!(
                        tokio::task::spawn_blocking(move || released(&wait)).await,
                        Ok(Ok(()))
                    ) {
                        continue;
                    }
                }
                Err(_) => {}
            }
            drop(projection);
            return self.uncertain(runtime, handle, effect).await;
        };
        drop(projection);
        joined.committed(&signal, &row, proof)?;
        runtime
            .consultation_audiences
            .lock()
            .map_err(|_| Error::storage())?
            .retain(|_, a| a.session != self.request.session_id);
        runtime.media.store.announce(
            &self.key.owner,
            &self.key.operation,
            &writer.ids().encode(row.op),
            OperationState::Completed,
            row.revision,
        );
        Ok(row)
    }

    pub(super) async fn submit(
        self,
        runtime: &Arc<Runtime>,
        grant: RuntimeSessionEnd,
    ) -> Result<Box<Observation>> {
        let (tx, rx) = oneshot::channel();
        let worker = runtime.clone();
        runtime.spawn_native_control(async move {
            let result = self.execute(&worker, grant).await.and_then(|row| {
                Observation::stored(
                    &self.key,
                    worker.durable.ids().encode(row.op),
                    &row,
                    worker.durable.ids(),
                )
            });
            let _ = tx.send(result);
        })?;
        rx.await.map_err(|_| Error::storage())?
    }
}
