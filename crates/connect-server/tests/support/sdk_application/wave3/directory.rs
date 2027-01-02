//! Group `directory`: the transport discovery read of `Client`, against the
//! real server.
use super::*;
use connect_client::sdk::ErrorKind;
use connect_protocol::canonical_discovery::{self, TransportDiscovery};

async fn client(f: &Fixture, control: CanonicalClientConfig, with: bool) -> sdk::Client {
    let application = with.then(|| application(f, &control));
    sdk::Client::connect_configured(sdk::ClientConfig {
        control,
        tenant_id: "tnt_default".parse().unwrap(),
        native_video_feedback: false,
        application,
    })
    .await
    .unwrap()
}

pub(crate) async fn functions_match_http() {
    let mut f = Fixture::with_membership_scope("EdDSA", 16, true).await;
    f.config.bind = f.server.address;
    f.config.http_bind = f.server.http_address;
    f.config.websocket = Some(
        connect_server::canonical_websocket::CanonicalWebSocketConfig {
            bind: "127.0.0.1:0".parse().unwrap(),
            mount_path: "/connect/v2/websocket".into(),
            allowed_origins: vec!["https://app.example".into()],
            advertised_url: None,
        },
    );
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();

    let reader = client(&f, f.client.clone(), true).await;
    let found = reader.discover_transports(options()).await.unwrap();
    assert_eq!(found.profile, "connect/2");
    assert_eq!(found.max_physical_peers, f.config.limits.connections as u32);
    assert!(found.webtransport.is_none());
    let socket = found.websocket.as_ref().expect("the configured WebSocket");
    assert_eq!(Some(socket.url.clone()), f.server.websocket_url);
    assert!(socket.origin_required);
    // The function answers what the route answers.
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let endpoint = format!(
        "http://{}{}",
        f.server.http_address.unwrap(),
        canonical_discovery::PATH
    );
    let direct: TransportDiscovery = http
        .get(&endpoint)
        .bearer_auth(&f.client.credential)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(found, direct);
    // The helper line of Node and Python answers the same.
    same(
        line(
            &reader,
            json!({"type":"application_route","route":"discovery"}),
        )
        .await,
        &found,
    );

    // Without an application part the call is refused before it is sent.
    let bare = client(
        &f,
        party(
            &f,
            &f.peer.identity_id,
            1,
            Scope::collaboration(vec!["*".into()]),
        ),
        false,
    )
    .await;
    assert_not_sent(
        bare.discover_transports(options()).await,
        ErrorKind::Unsupported,
    );
    bare.close(options()).await.unwrap();
    // A time limit of nothing is wrong input; nothing is sent.
    assert_not_sent(
        reader
            .discover_transports(RequestOptions {
                timeout: Duration::ZERO,
                ..options()
            })
            .await,
        ErrorKind::Configuration,
    );

    // Without a valid credential: the route wants a current bearer.
    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let mine = f.server.store.authenticate(&f.client.credential).unwrap();
    f.server.store.revoke(&admin, &mine.credential_id).unwrap();
    assert_refused(
        reader.discover_transports(options()).await,
        401,
        "authentication_failed",
        ErrorKind::Authentication,
        None,
    );
    let _ = reader.close(options()).await;
    f.server.shutdown().await.unwrap();
}
