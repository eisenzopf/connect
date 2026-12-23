//! The first real audio of one installed browser connection. A completed
//! offer, a negotiated answer and a client's own report are never flow.
//! Nothing here can hold up or change media: packet workers only set a bit,
//! and every Store attempt runs away from them.
use super::*;
use crate::{
    back_reference::BackRef,
    canonical_media::{Connection, PhysicalRetirement},
    canonical_native_lifecycle::{flow_fact, flow_is_public},
};
use connect_store::{NativeConnectionFlowFact, NativeConnectionFlowObservation};
use rvoip_core::staged_streams::reliable_data::same_credential;
use rvoip_webrtc::canonical::RtcMediaFlowObservation;
use std::{convert::Infallible, future::Future};

struct Observed(RtcMediaFlowObservation);
impl NativeConnectionFlowObservation for Observed {
    fn observe(&self) -> Result<NativeConnectionFlowFact> {
        flow_fact(
            self.0.connection(),
            self.0.revision(),
            self.0.credential_revision(),
            self.0.observed_at().timestamp_millis(),
            self.0.streams(),
        )
    }
}

enum Recorded {
    Public,
    /// The connection is still private or its Session owner refused it.
    Withheld,
}

fn record(
    host: &Runtime,
    entry: &Connection,
    observed: RtcMediaFlowObservation,
) -> Result<Recorded> {
    let store = &host.media.store;
    let read = store.try_native_media_read(&entry.origin, None)?;
    let view = read.target();
    if !same_credential(observed.principal(), &entry.principal)
        || observed.connection().as_str() != entry.origin.runtime_connection_id()
        || !matches!(view.connection.state.as_str(), "ready" | "active")
    {
        return Err(Error::forbidden());
    }
    let fact = store.record_native_connection_flow(&entry.origin, &read, &Observed(observed))?;
    let accepted = flow_is_public(view)
        && host
            .media
            .project_public_flow(entry, read.expires_at(), fact);
    Ok(if accepted {
        Recorded::Public
    } else {
        Recorded::Withheld
    })
}

async fn optional(future: Option<impl Future<Output = ()>>) {
    match future {
        Some(future) => future.await,
        None => std::future::pending().await,
    }
}

impl Runtime {
    /// Belongs to the custodian of this physical connection and ends only
    /// with it. A credential successor records again under its own lifetime.
    pub(crate) async fn follow_rtc_flow(
        self: &Arc<Self>,
        id: &ConnectionId,
        retirement: &Arc<PhysicalRetirement>,
        physical: &CancellationToken,
    ) -> Infallible {
        loop {
            let replaced = retirement.changed.notified();
            tokio::pin!(replaced);
            replaced.as_mut().enable();
            let entry = self
                .media
                .entry(id)
                .ok()
                .filter(|entry| Arc::ptr_eq(&entry.physical_retirement, retirement));
            if let Some(entry) = entry {
                tokio::select! { biased;
                    _ = &mut replaced => continue,
                    _ = self.record_rtc_flow(id, entry, physical) => {}
                }
            }
            replaced.await;
        }
    }

    async fn record_rtc_flow(
        self: &Arc<Self>,
        id: &ConnectionId,
        entry: Arc<Connection>,
        physical: &CancellationToken,
    ) {
        let mut commits = self.media.commits();
        loop {
            // Every cause of a refusal is armed before the attempt.
            let changed = entry.origin.flow_recording_changes();
            let snapshot = entry.own_snapshot_changes();
            commits.arm();
            let observed = match self.webrtc.get() {
                Some(host) => {
                    host.adapter()
                        .wait_media_flow(id, &entry.principal, physical)
                        .await
                }
                None => return,
            };
            let scope = self.media.store.release_scope();
            let outcome = match observed {
                Ok(observed) => {
                    let host: BackRef<Runtime> = Arc::downgrade(self).into();
                    let owned: BackRef<Connection> = Arc::downgrade(&entry).into();
                    let stopped = physical.child_token();
                    let _stop = stopped.clone().drop_guard();
                    let attempt = scope.clone();
                    tokio::task::spawn_blocking(move || {
                        let (Some(host), Some(entry)) = (host.upgrade(), owned.upgrade()) else {
                            return Err(Error::forbidden());
                        };
                        if stopped.is_cancelled() || host.stop.is_cancelled() {
                            return Err(Error::forbidden());
                        }
                        attempt.enter(|| record(&host, &entry, observed))
                    })
                    .await
                    .unwrap_or_else(|_| Err(Error::storage()))
                }
                Err(_) => Err(Error::forbidden()),
            };
            let (busy, commit) = match outcome {
                Ok(Recorded::Public) => return,
                Ok(Recorded::Withheld) => (None, true),
                Err(error) => {
                    tracing::debug!(target: "connect_service::canonical_flow_ready",
                        connection = entry.origin.connection_id(), code = %error.code,
                        "RTC flow recording deferred or refused");
                    (
                        (error.code == "authority-busy").then(|| scope.busy()),
                        error.code == "storage-unavailable",
                    )
                }
            };
            tokio::select! { biased;
                _ = physical.cancelled() => return,
                _ = optional(changed) => {}
                _ = optional(snapshot) => {}
                _ = optional(busy) => {}
                _ = commits.committed(), if commit => {}
            }
        }
    }
}
