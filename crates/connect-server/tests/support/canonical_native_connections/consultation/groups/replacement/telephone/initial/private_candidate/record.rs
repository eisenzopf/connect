//! The finished record names the phone that was called for a private talk.
use super::*;
use connect_client::canonical::CanonicalRecordSelector;
use connect_protocol::events::RecordAvailability;

/// The connections that this member is told of in the finished record.
async fn named(f: &Fixture, cid: &str, identity: &str) -> Vec<String> {
    let may = Scope::collaboration(vec!["*".into()]);
    let until = chrono::Utc::now().timestamp() + 300;
    let mut config = canonical_http_config(f);
    config.credential = f.server.store.issue(identity, may, until).unwrap().token;
    let mut reader = CanonicalHttpClient::open(config).await.unwrap();
    let uuid = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = reader
                .conversation_records(cid, serde_json::from_value(json!({"limit":100})).unwrap())
                .await
                .unwrap();
            if let Some(uuid) = page.records.into_iter().find_map(|record| match record {
                RecordAvailability::Ready { uuid, .. } => Some(uuid),
                _ => None,
            }) {
                break uuid;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the ended Session never left a record");
    let selector = CanonicalRecordSelector {
        uuid: Some(uuid),
        ..Default::default()
    };
    let record = reader
        .fetch_record(cid, "native-session", selector)
        .await
        .unwrap();
    let body: Value = serde_json::from_str(&record.body).unwrap();
    let mut seen: Vec<String> = body["analysis"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["body"]["connection_id"].as_str())
        .map(str::to_owned)
        .collect();
    seen.sort_unstable();
    seen
}

/// Ends the Session. The person on the phone finds both calls in the record;
/// neither the asker nor the held caller learns of the private one.
pub(super) async fn names_the_private_phone(
    f: &Fixture,
    clients: &mut [Peer],
    cid: &str,
    public: &str,
    private: &str,
) {
    let asker = clients
        .iter_mut()
        .find(|peer| peer.id == "private-primary")
        .unwrap();
    asker
        .client
        .session_command(Request {
            operation_id: "end-after-the-private-phone".into(),
            conversation_id: cid.into(),
            session_id: "native-session".into(),
            by_participant: None,
            expected_revision: Some(revision(f)),
            action: Action::End {
                reason_code: 0,
                reason: "the private talk is over".into(),
            },
        })
        .await
        .unwrap();
    let mut both = vec![public.to_owned(), private.to_owned()];
    both.sort_unstable();
    assert_eq!(named(f, cid, &f.peer.identity_id).await, both, "the phone");
    for peer in clients.iter() {
        assert_eq!(
            named(f, cid, &peer.identity).await,
            [peer.id.as_str()],
            "{}",
            peer.id
        );
    }
}
