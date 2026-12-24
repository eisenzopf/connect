//! The agent is in the middle of a private sentence when the server gives the
//! call back. This tells the agent's client before Core is asked to do it. The
//! frame is only handed to the client's connection: neither the restored call
//! nor anybody's audio waits until it is written or read.
use super::*;
use crate::session_runtime::membership_journal::delivery::Visibility;
use connect_store::NativeMediaOrigin;
use rvoip_uctp::v2::{Envelope, Identifier};
use serde_json::json;

const DELIVERY: Duration = Duration::from_secs(2);

impl Runtime {
    /// Tell the agent once, and again only if the remote has come or gone since.
    /// This never fails the restore: a client that can't be told keeps nobody
    /// on hold. It is tried again with the next step.
    pub(super) async fn tell_agent_of_return(
        self: &Arc<Self>,
        record: &str,
        agent: &NativeMediaOrigin,
        remote_continuing: bool,
    ) {
        let told = |now: Option<bool>| {
            let mut audiences = self
                .consultation_audiences
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            audiences
                .get_mut(record)
                .map(|audience| std::mem::replace(&mut audience.told, now))
        };
        // Without its audience the Session has ended, and says so itself.
        if !matches!(told(Some(remote_continuing)), Some(before) if before != Some(remote_continuing))
        {
            return;
        }
        let sent = self
            .send_agent_return(record, agent, remote_continuing)
            .await;
        if let Err(error) = sent {
            told(None);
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
        let routes = self
            .routes
            .get()
            .ok_or_else(Error::forbidden)?
            .routes_for(&owner, &identity)
            .map_err(denied)?;
        let flight = Arc::new(delivery.flight(
            &member.identity.clone(),
            &frame,
            Visibility::Returning(member),
        )?);
        let mut work = self.work.lock().map_err(|_| Error::storage())?;
        for route in routes {
            let (frame, flight) = (frame.clone(), flight.clone());
            work.spawn(async move {
                let until = tokio::time::Instant::now() + DELIVERY;
                if let Err(error) = route.submit(frame, until).await {
                    tracing::debug!(target: "connect_service::canonical_consultation", ?error,
                        "One client of the agent did not take the notice");
                }
                drop(flight);
            });
        }
        Ok(())
    }
}
