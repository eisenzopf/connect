//! People who come and go around the assistant, for the tests of its group.
use super::*;

/// A member of the conversation who was not there for its earlier messages.
pub(super) struct Newcomer {
    pub(super) client: CanonicalClient,
    pub(super) participant: String,
}

pub(super) async fn newcomer(r: &Room, alias: &str, device: usize) -> Newcomer {
    let identity = create_identity(&r.f, alias).await;
    let mut host = http(&r.f, &r.f.client.credential).await;
    let revision = host
        .conversation_snapshot(&r.cid, serde_json::from_value(json!({})).unwrap())
        .await
        .unwrap()
        .revision;
    let connect_client::membership::MembershipOutcome::Participant { participant, .. } = host
        .participant_change(
            &r.cid,
            &format!("{alias}-member"),
            Some(revision),
            payload(
                "conversation.participant.add",
                json!({"identity_id":identity,"kind":"external","role":"participant"}),
            ),
        )
        .await
        .unwrap()
    else {
        panic!("participant outcome")
    };
    let config =
        identities::party_with_scope(&r.f, &identity, device, vec!["audio".into()], guest_scope());
    Newcomer {
        client: CanonicalClient::open(config).await.unwrap(),
        participant: participant.participant_id,
    }
}

impl Newcomer {
    pub(super) async fn invited(&self, f: &Fixture, cid: &str) {
        http(f, &f.client.credential)
            .await
            .session_command(invite_request(
                cid,
                &format!("{}-invite", self.participant),
                &self.participant,
                topology(f, cid).await,
            ))
            .await
            .unwrap();
    }
    pub(super) async fn joins(&mut self, f: &Fixture, cid: &str) {
        self.client
            .session_command(accept_request(
                cid,
                &format!("{}-accept", self.participant),
                &self.participant,
                topology(f, cid).await,
            ))
            .await
            .unwrap();
    }
    pub(super) async fn leaves(&mut self, f: &Fixture, cid: &str) {
        leaves(&mut self.client, f, cid, &self.participant).await;
    }
}

pub(super) async fn leaves(client: &mut CanonicalClient, f: &Fixture, cid: &str, participant: &str) {
    client
        .session_command(leave_request(
            cid,
            &format!("{participant}-leave"),
            participant,
            topology(f, cid).await,
        ))
        .await
        .unwrap();
}

pub(super) async fn says(r: &mut Room, id: &str, text: &str) {
    r.host
        .send_message(
            id,
            &r.cid,
            id,
            connect_client::messages::MessageDraft::text_all(text),
        )
        .await
        .unwrap();
}

/// Wait for a status that holds or comes after now.
pub(super) async fn reaches(
    host: &connect_server::assistant_vapi::PublicVapiCoordinator,
    cid: &str,
    a: &Assistant,
    done: impl FnMut(&AssistantVapiStatus) -> bool,
) -> AssistantVapiStatus {
    let mut state = host
        .watch_job(cid, SESSION, &a.identity, a.epoch, "assistant-accept")
        .await
        .unwrap();
    let reached = tokio::time::timeout(Duration::from_secs(15), state.wait_for(done)).await;
    match reached {
        Ok(status) => status.unwrap().clone(),
        Err(_) => panic!(
            "assistant stays {:?} after {} calls",
            host.status(cid, SESSION, &a.identity, a.epoch),
            a.provider.creates()
        ),
    }
}

pub(super) fn ready(status: &AssistantVapiStatus) -> bool {
    *status == AssistantVapiStatus::ContextReady
}

pub(super) async fn finish(r: Room, ai: CanonicalClient) {
    ai.close();
    r.host.close();
    r.guest.close();
    let shutdown = r.f.server.shutdown().await;
    assert!(shutdown.is_ok(), "{shutdown:?}");
}
