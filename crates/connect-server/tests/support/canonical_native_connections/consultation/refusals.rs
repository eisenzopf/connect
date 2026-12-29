//! What each SDK refuses before it does anything: a server that is not the
//! pinned one, another protocol version, and a helper of another release.
use super::sdk_controls::{options, refused_start, Surface};
use super::views::View;
use super::*;
use connect_client::sdk;

#[tokio::test]
#[ignore = "Requires the installed Node, Python and browser consumers and Chromium"]
async fn every_sdk_refuses_an_unpinned_server_another_protocol_version_and_another_helper() {
    let f = Fixture::with_native_end_scope("EdDSA", 12).await;
    let f = sdk_controls::browser_contacts(f).await;
    let owner = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let room = owner
        .create_conversation(
            vec![f.peer.identity_id.parse().unwrap()],
            sdk::ConversationPolicy::Persistent,
            sdk::MutationOptions {
                operation_id: "refusals-room".parse().unwrap(),
                request: options(),
                extensions: None,
            },
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let cid = room.id().as_str().to_owned();
    let other = f.temp.path().join("other-server.der");
    let public = signing(&other, "EdDSA");
    let other = other.with_extension("pub");
    std::fs::write(&other, public).unwrap();
    // Like the other SDKs, Rust reports what it has, not what media would work.
    let report = owner.capabilities().refresh(options()).await.unwrap();
    assert_eq!(report.runtime_role, sdk::RuntimeRole::Rust);
    assert_eq!(report.selected_transport, sdk::Transport::Quic);
    assert_eq!(report.fallback_reason, None);
    assert_eq!(
        report.features,
        [
            sdk::features::DURABLE_EVENTS,
            sdk::features::INCOMING_INVITATIONS,
            sdk::features::NATIVE_PROGRAMMATIC_MEDIA,
            sdk::features::ORIGINAL_ID_OPERATIONS,
            sdk::features::RAW_CANONICAL,
        ]
    );
    // This client has no application configuration, so it has no receipts.
    let missing = owner
        .capabilities()
        .require(sdk::features::MESSAGE_RECEIPTS, options())
        .await;
    assert_eq!(missing.unwrap_err().kind, sdk::ErrorKind::Unsupported);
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
        let party = |offset| {
            party_with_scope(
                &f,
                &f.client.identity_id,
                930 + 3 * index + offset,
                vec!["audio".into()],
                Scope::collaboration(vec!["*".into()]),
            )
        };
        let mut misled = party(0);
        misled.server_public_key = other.clone();
        let unpinned = match surface {
            None => {
                let refused = sdk::Client::connect(misled, "tnt_default".parse().unwrap()).await;
                sdk::helper::error_json(&refused.err().expect("an unpinned server"))
            }
            Some(surface) => refused_start(&f, surface, misled, json!({"cid":cid})).await,
        };
        assert_eq!(unpinned["kind"], "authentication", "{name}");

        let (view, _) = View::open(&f, surface, party(1), "view", &cid).await;
        let refused = view.ask("versions", json!({"versions":[1, 2, 3]})).await;
        assert_eq!(
            refused["refused"],
            json!([
                [1, "validation", "not-submitted"],
                [2],
                [3, "validation", "not-submitted"]
            ]),
            "{name}"
        );
        if surface == Some(Surface::Browser("wss-webrtc")) {
            let refused = view.ask("data-offer", json!({})).await;
            assert_eq!(refused["kind"], "unsupported");
            assert_eq!(refused["certainty"], "not-submitted");
        }
        view.close().await;

        // Only Node and Python run a helper process.
        let mut helper = Value::Null;
        if let Some(surface @ (Surface::Node | Surface::Python)) = surface {
            let detail = json!({"cid":cid,"helper":"other-version"});
            helper = refused_start(&f, surface, party(2), detail).await["kind"].clone();
            assert_eq!(helper, "protocol", "{name}");
        }
        eprintln!(
            "sdk-refusal-witness {}",
            json!({"sdk":name,"unpinned_server":unpinned["kind"],
                "protocol_versions_refused":[1, 3],"other_helper":helper})
        );
    }
    owner.close(options()).await.unwrap();
    sdk_controls::node_drained(&f).await;
    f.server.shutdown().await.unwrap();
}
