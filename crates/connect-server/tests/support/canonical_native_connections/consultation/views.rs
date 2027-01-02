//! What each SDK shows to two participants of one Session while the agent and a
//! consultant have a private connection. The agent sees the whole Session. The
//! customer's view and catch-up never mention the private part.
use super::sdk_controls::{options, Surface, ViewProbe};
use super::*;
use connect_client::sdk;

/// The same steps as the installed consumers, through the Rust SDK.
pub(super) struct RustView {
    client: sdk::Client,
    cid: String,
    cursor: String,
}
impl RustView {
    async fn exchange(
        &self,
        kind: &str,
        payload: Value,
        operation: Option<&str>,
    ) -> sdk::Result<Vec<Value>> {
        let mut envelope = json!({"v":2,"id":"view-attempt","ts":"2026-01-01T00:00:00Z",
            "type":kind,"cid":self.cid,"payload":payload});
        if let Some(operation) = operation {
            envelope["operation_id"] = json!(operation);
        }
        let raw = self.client.raw();
        let frames = raw.request(raw.validate(envelope)?, options()).await?;
        Ok(frames.into_iter().map(|frame| frame.to_json()).collect())
    }
    async fn open(config: CanonicalClientConfig, cid: &str) -> (Self, Value) {
        let client = sdk::Client::connect(config, "tnt_default".parse().unwrap())
            .await
            .unwrap();
        let mut view = Self {
            client,
            cid: cid.into(),
            cursor: String::new(),
        };
        let frames = view
            .exchange("conversation.get", json!({"limit":100}), None)
            .await
            .unwrap();
        let page = &frames
            .iter()
            .find(|frame| frame["type"] == "conversation.snapshot")
            .unwrap()["payload"];
        assert_eq!(page["has_more"], false);
        view.cursor = page["cursor"].as_str().unwrap().into();
        let connections = connections(page);
        (view, connections)
    }
    async fn replay(&self) -> sdk::Result<Vec<Value>> {
        self.exchange(
            "conversation.subscribe",
            json!({"after":self.cursor,"live":false,"limit":100}),
            None,
        )
        .await
    }
    async fn ask(&self, action: &str, detail: Value) -> Value {
        match action {
            "say" => {
                let operation = detail["operation_id"].as_str();
                let frames = self
                    .exchange("message.send", detail["payload"].clone(), operation)
                    .await
                    .unwrap();
                assert_eq!(frames.last().unwrap()["type"], "ack");
                json!({})
            }
            "catch-up" => {
                let frames = self.replay().await.unwrap();
                let details = &frames.last().unwrap()["payload"]["details"];
                for finished in ["live", "has_more", "resync_required"] {
                    assert_eq!(details[finished], false, "{finished}");
                }
                let facts: Vec<_> = frames
                    .iter()
                    .filter(|frame| frame["type"] == "conversation.event")
                    .map(|frame| &frame["payload"])
                    .collect();
                // The typed events resume from the same cursor and tell the
                // same facts.
                let mut events = self
                    .client
                    .conversation_by_id(self.cid.parse().unwrap())
                    .events(Some(self.cursor.parse().unwrap()), options());
                for fact in &facts {
                    let typed = events.next().await.unwrap().unwrap();
                    assert_eq!(fact["event_id"], typed.event_id);
                }
                events.close().await.unwrap();
                let messages: Vec<_> = facts
                    .iter()
                    .filter(|fact| fact["data"]["data"]["kind"] == "message")
                    .map(|fact| &fact["data"]["data"]["data"]["id"])
                    .collect();
                json!({"messages":messages})
            }
            "versions" => {
                let refused = detail["versions"].as_array().unwrap().iter().map(|v| {
                    let refused = self
                        .client
                        .raw()
                        .validate(json!({"v":v,"id":"other-version",
                        "ts":"2026-01-01T00:00:00Z","type":"conversation.get","cid":self.cid,
                        "payload":{"limit":1}}));
                    match refused {
                        Err(error) => {
                            let error = sdk::helper::error_json(&error);
                            json!([v, error["kind"], error["certainty"]])
                        }
                        Ok(_) => json!([v]),
                    }
                });
                json!({"refused":refused.collect::<Vec<_>>()})
            }
            "cut-off" => {
                self.replay().await.unwrap_err();
                json!({"refused":true})
            }
            _ => panic!("unknown step {action}"),
        }
    }
}
pub(super) enum View {
    Rust(RustView),
    Installed(ViewProbe),
}
impl View {
    pub(super) async fn open(
        f: &Fixture,
        surface: Option<Surface>,
        config: CanonicalClientConfig,
        mode: &str,
        cid: &str,
    ) -> (Self, Value) {
        match surface {
            None => {
                let (view, connections) = RustView::open(config, cid).await;
                (Self::Rust(view), connections)
            }
            Some(surface) => {
                let view = ViewProbe::open(f, surface, config, mode, cid).await;
                let connections = view.connections.clone();
                (Self::Installed(view), connections)
            }
        }
    }
    pub(super) async fn ask(&self, action: &str, detail: Value) -> Value {
        match self {
            Self::Rust(view) => view.ask(action, detail).await,
            Self::Installed(view) => view.ask(action, detail).await,
        }
    }
    pub(super) async fn close(self) {
        match self {
            Self::Rust(view) => view.client.close(options()).await.unwrap(),
            Self::Installed(view) => view.close().await,
        }
    }
}

fn connections(page: &Value) -> Value {
    let mut ids: Vec<_> = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "connection")
        .map(|item| item["data"]["connection_id"].as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    json!(ids)
}
/// The connections that the server's own snapshot lists for this credential.
fn recorded(f: &Fixture, credential: &str, cid: &str) -> Value {
    let page = unless_busy(|| {
        f.server
            .store
            .conversation_snapshot(credential, cid, Default::default())
    })
    .unwrap();
    connections(&serde_json::to_value(page).unwrap())
}
fn message(id: &str, to: connect_client::MessageAudience) -> Value {
    let mut draft = connect_client::MessageDraft::text_all("view check");
    draft.msg_id = Some(id.into());
    draft.to = to;
    json!({"payload":draft,"operation_id":format!("send-{id}")})
}

pub(super) async fn every_sdk_shows_only_its_own_view(f: &Fixture, cid: &str, consultant: &str) {
    let private = json!("private-consultant");
    for (index, (name, surface)) in [
        ("rust", None),
        ("node", Some(Surface::Node)),
        ("python", Some(Surface::Python)),
        (
            "browser-webtransport",
            Some(Surface::Browser("webtransport")),
        ),
        ("browser-wss", Some(Surface::Browser("wss-webrtc"))),
    ]
    .into_iter()
    .enumerate()
    {
        let party = |identity: &str, offset| {
            party_with_scope(
                f,
                identity,
                910 + 2 * index + offset,
                vec!["audio".into()],
                Scope::collaboration(vec!["*".into()]),
            )
        };
        let agent = party(&f.client.identity_id, 0);
        let customer = party(&f.peer.identity_id, 1);
        let credential = |config: &CanonicalClientConfig| {
            let actor = f.server.store.authenticate(&config.credential).unwrap();
            actor.credential_id
        };
        let customer_credential = credential(&customer);
        let whole = recorded(f, &credential(&agent), cid);
        let own = recorded(f, &customer_credential, cid);
        assert!(whole.as_array().unwrap().contains(&private));
        assert!(!own.as_array().unwrap().contains(&private));
        assert!(!own.as_array().unwrap().is_empty());

        let (agent, seen) = View::open(f, surface, agent, "view", cid).await;
        assert_eq!(seen, whole, "{name} agent");
        let (customer, seen) = View::open(f, surface, customer, "view-other", cid).await;
        assert_eq!(seen, own, "{name} customer");

        // The private message comes first, so whoever caught up with the
        // public one has passed the place where it was left out.
        let secret = format!("{name}-private");
        let public = format!("{name}-public");
        let pair = connect_client::MessageAudience::Participants(vec![consultant.into()]);
        let everyone = connect_client::MessageDraft::text_all("").to;
        for request in [message(&secret, pair), message(&public, everyone)] {
            agent.ask("say", request).await;
        }
        let (all, some) = tokio::join!(
            agent.ask("catch-up", json!({})),
            customer.ask("catch-up", json!({}))
        );
        assert_eq!(all["messages"], json!([secret, public]), "{name} agent");
        assert_eq!(some["messages"], json!([public]), "{name} customer");

        // A saved cursor is not a permission.
        let operator = f.server.store.authenticate(&f.admin).unwrap();
        f.server
            .store
            .revoke(&operator, &customer_credential)
            .unwrap();
        let refused = customer.ask("cut-off", json!({})).await;
        assert_eq!(refused["refused"], true, "{name} customer");
        customer.close().await;
        agent.close().await;
        eprintln!(
            "participant-view-witness {}",
            json!({"sdk":name,"whole_session":whole,"participant_local":own,
                "private_message_left_out":true,"revoked_catch_up_refused":true})
        );
    }
}

#[tokio::test]
#[ignore = "Requires the installed Node, Python and browser consumers and Chromium"]
async fn every_sdk_shows_a_participant_its_own_view_and_catches_up_after_a_cursor() {
    private_candidate_case_with_auxiliary_checks(
        false,
        false,
        false,
        false,
        false,
        None,
        false,
        false,
        Some(Auxiliary::Views),
    )
    .await;
}
