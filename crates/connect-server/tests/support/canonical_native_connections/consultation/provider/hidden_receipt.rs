//! The receipt of a private assistant's context belongs to the two people of the
//! consultation. The caller on hold may read context and still learns nothing of
//! it: no receipt, item, count, watermark or event (contracts/private-consultation.md).
use super::*;
use connect_client::application::{ApplicationClient, ApplicationOperation};
use connect_protocol::{
    events::EventQuery, ContextDeliveryPurpose, ContextView, Operation, Outcome,
};

/// One member, as a client that may read context and everything around it.
struct Reader {
    api: ApplicationClient,
    credential: String,
    participant: String,
    cid: String,
    cursor: String,
}

impl Reader {
    async fn new(f: &Fixture, identity: &str, cid: &str) -> Self {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("context_view".into());
        let until = chrono::Utc::now().timestamp() + 600;
        let issued = f.server.store.issue(identity, scope, until).unwrap();
        let mut config = canonical_http_config(f);
        config.credential = issued.token;
        let mut http = connect_client::canonical::CanonicalHttpClient::open(config.clone())
            .await
            .unwrap();
        let all = serde_json::from_value(json!({})).unwrap();
        let cursor = http.conversation_snapshot(cid, all).await.unwrap().cursor;
        let rooms = http.list_conversations(Default::default()).await.unwrap();
        let room = rooms.conversations.iter().find(|r| r.id == cid).unwrap();
        let own = room.participants.iter().find(|p| p.identity_id == identity);
        Self {
            participant: own.unwrap().participant_id.clone(),
            api: ApplicationClient::open(config).await.unwrap(),
            credential: issued.id,
            cid: cid.into(),
            cursor,
        }
    }
    async fn ask(&mut self, operation: Operation) -> Outcome {
        let operation = ApplicationOperation::try_from(operation).unwrap();
        self.api.execute(operation).await.unwrap()
    }
    async fn view(&mut self) -> ContextView {
        let (conversation_id, limit) = (self.cid.clone(), 100);
        let asked = Operation::ContextView {
            conversation_id,
            limit,
        };
        let Outcome::ContextView(view) = self.ask(asked).await else {
            panic!("context view");
        };
        view
    }
    async fn receipts(&mut self) -> Vec<connect_protocol::ContextDelivery> {
        let asked = Operation::ContextDeliveries {
            conversation_id: self.cid.clone(),
            before: None,
            limit: 100,
        };
        let Outcome::ContextDeliveries(page) = self.ask(asked).await else {
            panic!("context receipts");
        };
        assert!(page.next.is_none());
        page.deliveries
    }
    /// Every event since this reader was made, as the server sends it.
    async fn events(&self, f: &Fixture) -> Vec<Value> {
        let (store, reader) = (f.server.store.clone(), self.credential.clone());
        let (cid, after) = (self.cid.clone(), self.cursor.clone());
        tokio::task::spawn_blocking(move || {
            let mut query = EventQuery {
                after: Some(after),
                ..Default::default()
            };
            let mut found = vec![];
            loop {
                let page = store.conversation_events(&reader, &cid, query.clone());
                let page = page.unwrap();
                assert!(!page.resync_required);
                found.extend(page.events.iter().map(|e| serde_json::to_value(e).unwrap()));
                if !page.has_more {
                    return found;
                }
                query.after = Some(page.cursor);
            }
        })
        .await
        .unwrap()
    }
}

pub(crate) struct HiddenReceipt {
    caller: Reader,
    agent: Reader,
    before: ContextView,
}

impl HiddenReceipt {
    /// Before the consultation begins.
    pub(crate) async fn watch(f: &Fixture, caller: &str, cid: &str) -> Self {
        let mut caller = Reader::new(f, caller, cid).await;
        let agent = Reader::new(f, &f.client.identity_id, cid).await;
        let before = caller.view().await;
        Self {
            caller,
            agent,
            before,
        }
    }

    pub(super) async fn check(&mut self, f: &Fixture, record: &str, when: &str) {
        // The consulting agent reads the receipt, so there is one to hide.
        let theirs = self.agent.receipts().await;
        let private: Vec<_> = theirs
            .iter()
            .filter(|r| {
                let destination = r.destination.as_ref().unwrap();
                destination.purpose == ContextDeliveryPurpose::PrivateConsultation
            })
            .collect();
        assert_eq!(private.len(), 1, "{when}: the agent's own receipt");
        let receipt = private[0];
        assert_eq!(receipt.state, "delivered", "{when}");
        let shown = self.agent.view().await.deliveries;
        assert!(shown.iter().any(|r| r.id == receipt.id), "{when}");

        assert_eq!(self.caller.receipts().await, [], "{when}");
        // What may be new for the caller is the public Session itself.
        let now = self.caller.view().await;
        let known = self.before.items.len();
        assert_eq!(now.items[..known], self.before.items, "{when}");
        // That, and the message the agent then sent to everybody.
        for item in &now.items[known..] {
            let sent = item.source_id == "private-provider-history";
            assert!(sent || item.kind == "session_control", "{when}: {item:?}");
        }
        assert_eq!(now.watermark, now.items.last().unwrap().sequence, "{when}");
        assert_eq!((now.omitted, now.deliveries_omitted), (0, 0), "{when}");
        assert_eq!(now.deliveries, [], "{when}");
        let now = serde_json::to_string(&now).unwrap();
        let events = serde_json::to_string(&self.caller.events(f).await).unwrap();
        let reference = receipt.provider_ref.as_deref().unwrap();
        let connection = &receipt.destination.as_ref().unwrap().connection_id;
        for secret in [
            &receipt.id,
            reference,
            connection,
            record,
            "context_delivery",
        ] {
            assert!(!events.contains(secret), "{when}: an event names {secret}");
            assert!(!now.contains(secret), "{when}: the context names {secret}");
        }
        self.no_address(f, when);
    }

    /// What the caller is told of the consultation itself: the new revision of
    /// their own public call. As many notices, and the same, whether the
    /// consultant is a person or an assistant.
    pub(crate) async fn public_notices(
        &self,
        f: &Fixture,
        count: usize,
        secrets: &[&str],
        when: &str,
    ) {
        let told = self.caller.events(f).await;
        let (notices, other): (Vec<_>, Vec<_>) = told
            .into_iter()
            .partition(|e| e["kind"] == "session_control");
        // Who spoke for the first time, and what the test itself did in public.
        for event in other {
            let kind = event["kind"].as_str().unwrap();
            let public = match kind {
                "message" | "session_participant_joined" => true,
                "connection_retired" => event["connection_id"] == "public-consultant",
                _ => false,
            };
            assert!(public, "{when}: {event}");
            let text = event.to_string();
            for secret in secrets {
                assert!(!text.contains(secret), "{when}: {kind} names {secret}");
            }
        }
        println!("NOTICES {when} {}", notices.len());
        assert_eq!(notices.len(), count, "{when}: {notices:?}");
        for notice in notices {
            let body = &notice["data"]["data"];
            let revision = body["revision"].as_u64().unwrap();
            let state = body["state"].as_str().unwrap();
            assert!(["accepted", "active"].contains(&state), "{when}: {state}");
            let allowed = json!({
                "event_id": notice["event_id"],
                "cursor": notice["cursor"],
                "conversation_id": self.caller.cid,
                "session_id": "native-session",
                "connection_id": null,
                "participant_id": null,
                "operation_id": null,
                "kind": "session_control",
                "revision": revision,
                "source": {"kind":"connect-session-lifecycle","correlation_id":"native-session"},
                "observed_at": notice["observed_at"],
                "audience": [notice["audience"][0]],
                "data": {"kind":"session_control","data":{
                    "id": "native-session",
                    "conversation_id": self.caller.cid,
                    "state": state,
                    "media": ["audio"],
                    "intent": "conference",
                    "capabilities_offer": {"audio":["g.711-mu","g.711-a"]},
                    "codec_preferences": [],
                    "is_main": true,
                    "revision": revision,
                    "topology_revision": body["topology_revision"].as_u64().unwrap(),
                    "created_at": body["created_at"],
                    "updated_at": body["updated_at"],
                    "ended_reason": null,
                }},
            });
            assert_eq!(notice, allowed, "{when}");
            assert_eq!(
                notice["audience"][0]["participant_id"], self.caller.participant,
                "{when}"
            );
        }
    }

    /// Every row of the private execution is addressed to its issuer or to nobody.
    fn no_address(&self, f: &Fixture, when: &str) {
        // Private consultation, provider effect, assistant lifecycle.
        let kinds = [39, 42, 46];
        let c = rusqlite::Connection::open(&f.config.database).unwrap();
        let mut facts = c
            .prepare(
                "SELECT f.subject_kind, f.actor_k, coalesce(group_concat(d.recipient_k), '')
                 FROM durable_journal_facts f LEFT JOIN durable_journal_deliveries d ON d.seq = f.seq
                 WHERE f.subject_kind IN (?1, ?2, ?3) GROUP BY f.seq ORDER BY f.seq",
            )
            .unwrap();
        let rows: Vec<(i64, i64, String)> = facts
            .query_map(kinds, |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert!(!rows.is_empty(), "{when}: nothing was saved");
        for (kind, issuer, to) in rows {
            let alone = to.is_empty() || to == issuer.to_string();
            assert!(alone, "{when}: subject {kind} of {issuer} went to {to}");
        }
    }
}
