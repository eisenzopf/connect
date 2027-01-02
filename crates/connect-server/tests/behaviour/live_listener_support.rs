//! Somebody who only listens to a Conversation's live journal. Nothing but
//! the save of a fact may tell them about it.
#![allow(dead_code)]
use connect_client::canonical::{CanonicalClient, CanonicalClientConfig};
use serde_json::{json, Value};
use std::time::Duration;

/// Far longer than a save takes, far shorter than the lease of 30 seconds.
const SOON: Duration = Duration::from_secs(4);

pub(crate) struct Listener {
    client: CanonicalClient,
    config: CanonicalClientConfig,
    cid: String,
    /// Where the listening began.
    after: String,
    heard: Vec<Value>,
}

impl Listener {
    /// Listens to everything after this moment.
    pub(crate) async fn open(config: &CanonicalClientConfig, cid: &str) -> Self {
        let mut client = CanonicalClient::open(config.clone()).await.unwrap();
        let now = client
            .conversation_snapshot(cid, serde_json::from_value(json!({"limit":100})).unwrap())
            .await
            .unwrap()
            .cursor;
        let live = json!({"live":true,"lease_seconds":30,"limit":100,"after":now});
        let page = client
            .subscribe_conversation(cid, serde_json::from_value(live).unwrap())
            .await
            .unwrap();
        let details = page.ack().unwrap().details.clone().unwrap();
        assert_eq!(details["live"], true, "{details}");
        assert_eq!(details["has_more"], false, "{details}");
        Self {
            client,
            config: config.clone(),
            cid: cid.into(),
            after: now,
            heard: vec![],
        }
    }

    /// Waits for the event of this kind (any kind when empty) that holds every
    /// one of these words.
    /// Otherwise it says what was heard instead.
    pub(crate) async fn hears(&mut self, kind: &str, words: &[&str]) -> Result<(), String> {
        self.hears_within(SOON, kind, words).await
    }

    pub(crate) async fn hears_within(
        &mut self,
        time: Duration,
        kind: &str,
        words: &[&str],
    ) -> Result<(), String> {
        let is_it = |event: &Value| {
            let text = event.to_string();
            (kind.is_empty() || event["kind"] == kind)
                && words.iter().all(|word| text.contains(word))
        };
        let until = tokio::time::Instant::now() + time;
        while !self.heard.iter().any(is_it) {
            match tokio::time::timeout_at(until, self.client.receive()).await {
                Ok(Ok(frame)) if frame.kind() == "conversation.event" => {
                    self.heard.push(frame.original()["payload"]["data"].clone());
                }
                // The client only says that nothing came for a while.
                Ok(Ok(_)) | Ok(Err(connect_client::ClientError::Timeout)) => {}
                Ok(Err(error)) => return Err(format!("{kind} {words:?}: {error:?}")),
                Err(_) => return Err(format!("{kind} {words:?}, heard only {:?}", self.told())),
            }
        }
        Ok(())
    }

    /// Reads the journal afresh from where the listening began, as this same
    /// person, and waits until the listener has heard every one of those
    /// events. Says how many there were, or which are missing.
    pub(crate) async fn heard_all(&mut self) -> Result<usize, String> {
        let mut reader = CanonicalClient::open(self.config.clone()).await.unwrap();
        let fresh = json!({"live":false,"limit":100,"after":self.after});
        let page = reader
            .subscribe_conversation(&self.cid, serde_json::from_value(fresh).unwrap())
            .await
            .unwrap();
        reader.close();
        let saved: Vec<Value> = page
            .frames
            .iter()
            .filter(|frame| frame.kind() == "conversation.event")
            .map(|frame| frame.original()["payload"]["data"].clone())
            .collect();
        let missing = |heard: &[Value]| {
            let lacks = |event: &&Value| !heard.iter().any(|h| h["event_id"] == event["event_id"]);
            let name = |event: &Value| format!("{} {}", event["kind"], event["operation_id"]);
            saved.iter().filter(lacks).map(name).collect::<Vec<_>>()
        };
        let until = tokio::time::Instant::now() + SOON;
        while !missing(&self.heard).is_empty() {
            match tokio::time::timeout_at(until, self.client.receive()).await {
                Ok(Ok(frame)) if frame.kind() == "conversation.event" => {
                    self.heard.push(frame.original()["payload"]["data"].clone());
                }
                Ok(Ok(_)) | Ok(Err(connect_client::ClientError::Timeout)) => {}
                Ok(Err(error)) => return Err(format!("{error:?}")),
                Err(_) => {
                    let lost = missing(&self.heard);
                    return Err(format!("{} of {} saved: {lost:?}", lost.len(), saved.len()));
                }
            }
        }
        Ok(saved.len())
    }

    /// Everything that arrives within this time and arrived before.
    pub(crate) async fn everything(mut self, time: Duration) -> Vec<Value> {
        let _ = self.hears_within(time, "nothing", &[]).await;
        self.client.close();
        self.heard
    }

    fn told(&self) -> Vec<String> {
        let short = |event: &Value| {
            format!(
                "{} {} {} {}",
                event["kind"], event["operation_id"], event["connection_id"], event["data"]
            )
        };
        self.heard.iter().map(short).collect()
    }

    pub(crate) fn close(&self) {
        self.client.close();
    }
}
