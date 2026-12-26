//! The agent is in the middle of a private sentence when the server gives the
//! call back. This hands the news to the writers of the agent's clients before
//! Core is asked to do it. Neither the restored call nor anybody's audio waits
//! until it is written or read. A client that is away gets it when it is back.
use super::*;
use crate::session_runtime::membership_journal::delivery::Visibility;
use connect_store::NativeMediaOrigin;
use rvoip_uctp::v2::{Envelope, Identifier};
use serde_json::json;
use std::{future::Future, pin::Pin, task::Poll};
use tokio_util::sync::{CancellationToken, DropGuard};

const DELIVERY: Duration = Duration::from_secs(2);

/// One notice. Its delivery ends with it: when the Session is over, or when
/// another notice or another private consultation is newer.
pub(super) struct Told {
    remote_continuing: bool,
    agent_connection: String,
    _delivery: DropGuard,
}

type Sending = Pin<Box<dyn Future<Output = bool> + Send>>;

/// Whether any client took the notice. The first look offers it to all of them.
async fn any_took(mut sends: Vec<Sending>) -> bool {
    let mut taken = false;
    std::future::poll_fn(|cx| {
        sends.retain_mut(|send| match send.as_mut().poll(cx) {
            Poll::Ready(took) => {
                taken |= took;
                false
            }
            Poll::Pending => true,
        });
        match sends.is_empty() {
            true => Poll::Ready(taken),
            false => Poll::Pending,
        }
    })
    .await
}

impl Told {
    /// Whoever consults somebody again from this connection has moved on.
    pub(super) fn concerns(&self, connection: Option<&str>) -> bool {
        connection == Some(self.agent_connection.as_str())
    }
}

impl Runtime {
    /// Tell the agent once, and again only if the remote has come or gone since.
    /// This never fails the restore: a client that can't be told keeps nobody
    /// on hold. A notice that can't be made is tried again with the next step.
    pub(super) async fn tell_agent_of_return(
        self: &Arc<Self>,
        record: &str,
        agent: &NativeMediaOrigin,
        remote_continuing: bool,
    ) {
        let current = CancellationToken::new();
        let told = Told {
            remote_continuing,
            agent_connection: agent.connection_id().to_owned(),
            _delivery: current.clone().drop_guard(),
        };
        {
            let mut audiences = self
                .consultation_audiences
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            // Without its audience the Session has ended, and says so itself.
            let Some(audience) = audiences.get_mut(record) else {
                return;
            };
            let before = audience.told.as_ref().map(|told| told.remote_continuing);
            if before == Some(remote_continuing) {
                return;
            }
            audience.told = Some(told);
        }
        let sent = self
            .send_agent_return(record, agent, remote_continuing, current)
            .await;
        if let Err(error) = sent {
            if let Some(audience) = self
                .consultation_audiences
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get_mut(record)
            {
                audience.told = None;
            }
            tracing::warn!(target: "connect_service::canonical_consultation",
                original = %record, code = %error.code,
                "The agent's client was not told that the call returns");
        }
    }

    async fn send_agent_return(
        self: &Arc<Self>,
        record: &str,
        agent: &NativeMediaOrigin,
        remote_continuing: bool,
        current: CancellationToken,
    ) -> Result<()> {
        let store = self.media.store.clone();
        let consultation = record.to_owned();
        let status = store_call(move || store.ended_consultation(&consultation)).await?;
        let delivery = self.membership_writer()?.delivery.clone();
        let member = delivery
            .consulting_agent(
                agent.session_id(),
                agent.participant_id(),
                agent.membership_epoch(),
            )
            .ok_or_else(Error::forbidden)?;
        let frame = Envelope::from_value(json!({
            "v": 2,
            "type": "operation.updated",
            "id": format!("consultation_return_{}", uuid::Uuid::new_v4().simple()),
            "ts": chrono::Utc::now(),
            "cid": agent.conversation_id(),
            "sid": agent.session_id(),
            "operation_id": status.operation_id,
            "payload": {
                "operation_id": status.operation_id,
                "record_id": status.record_id,
                "state": status.state,
                "revision": status.revision,
                "consultation": {
                    "state": "returning",
                    "connection_id": agent.connection_id(),
                    "remote_continuing": remote_continuing,
                },
            },
        }))
        .map_err(denied)?;
        let identity = Identifier::try_from(member.identity.clone()).map_err(denied)?;
        let owner = rvoip_auth_core::PrincipalOwnershipKey {
            issuer: Some("connect-local".into()),
            tenant: Some(self.media.store.installation_id()?),
            subject: member.identity.clone(),
        };
        let routes = self.routes.get().cloned().ok_or_else(Error::forbidden)?;
        let flight = delivery.flight(
            &member.identity.clone(),
            &frame,
            Visibility::Returning(member),
        )?;
        let media = self.media.clone();
        let (session, connection) = (
            agent.session_id().to_owned(),
            agent.runtime_connection_id().to_owned(),
        );
        // Old news once the agent has left with the connection it is about.
        let connected = move || {
            let origins = media.scene_origins(&session).unwrap_or_default();
            let mut ids = origins.iter().map(|origin| origin.runtime_connection_id());
            ids.any(|id| id == connection)
        };
        let mut delivered = Box::pin(async move {
            let _flight = flight;
            loop {
                // Listen before looking, so that no returning client is missed.
                let next = routes.next_route(&owner, &identity);
                let now = routes.routes_for(&owner, &identity).unwrap_or_default();
                let until = tokio::time::Instant::now() + DELIVERY;
                let sends = now.into_iter().map(|route| {
                    let frame = frame.clone();
                    let send = async move { route.submit(frame, until).await.is_ok() };
                    Box::pin(send) as Sending
                });
                if any_took(sends.collect()).await {
                    return;
                }
                next.await;
                if !connected() {
                    return;
                }
            }
        });
        // The first look puts the notice into the writer of every client that
        // is connected now. The rest happens beside the call.
        let first = std::future::poll_fn(|cx| Poll::Ready(delivered.as_mut().poll(cx)));
        if first.await.is_ready() {
            return Ok(());
        }
        let stop = self.stop.clone();
        let mut work = self.work.lock().map_err(|_| Error::storage())?;
        work.spawn(async move {
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = current.cancelled() => {}
                _ = delivered => {}
            }
        });
        Ok(())
    }
}
