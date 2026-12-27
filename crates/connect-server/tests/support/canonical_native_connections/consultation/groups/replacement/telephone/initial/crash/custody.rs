//! A telephone call that the server lost in a restart, seen and released
//! through every SDK. Nobody can declare how such a call ended. A person can
//! only attest that it is over, once its phone can no longer ring.
use super::*;
use crate::canonical_native_connections::consultation::sdk_controls::{
    browser_contacts, controller_config, custody, Surface,
};
use connect_client::sdk::{self, CustodyRelease, ReconcileOutcome};

/// The recorded ring limit and two transaction timeouts, from the dial on.
const RELEASABLE_AFTER: Duration = Duration::from_secs(180 + 2 * 32 + 2);
const ATTESTATION: &str = "The trunk console shows no call";

fn options() -> sdk::RequestOptions {
    sdk::RequestOptions::new(Duration::from_secs(5)).unwrap()
}
fn mutation(id: &Value) -> sdk::MutationOptions {
    sdk::MutationOptions {
        operation_id: id.as_str().unwrap().parse().unwrap(),
        request: options(),
        extensions: None,
    }
}
fn refusal(error: sdk::Error) -> Value {
    let encoded = sdk::helper::error_json(&error);
    json!({"kind":encoded["kind"],"certainty":encoded["certainty"],
        "code":error.problem.map(|problem| problem.code)})
}
async fn refused(result: sdk::Result<sdk::Operation<sdk::DecisionReceipt>>) -> Value {
    match result {
        Err(error) => refusal(error),
        Ok(decision) => refusal(decision.wait(options()).await.err().expect("accepted")),
    }
}

/// The same steps as the installed consumers, through the Rust SDK.
async fn rust(config: CanonicalClientConfig, mode: &str, detail: &Value) -> Value {
    let client = sdk::Client::connect(config, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let operation = client
        .restore(
            detail["reference"].clone(),
            client.operation_kinds().connection_offer,
        )
        .unwrap();
    let before = operation.status(options()).await.unwrap();
    let release = CustodyRelease {
        expected_revision: before.revision,
        attestation: ATTESTATION.into(),
        without_ring_limit: false,
    };
    let seen = if mode == "custody" {
        let evidence = operation
            .reconcile(
                ReconcileOutcome::Completed,
                detail["evidence_id"].as_str().unwrap().into(),
                mutation(&detail["evidence_operation"]),
            )
            .await;
        let evidence = refused(evidence).await;
        let early = operation
            .release_lost_call(release, mutation(&detail["early_operation"]))
            .await;
        json!({"phase":"held","state":before.state,"custody":before.custody,
            "revision":before.revision,"record_id":before.record_id,
            "evidence":evidence,"early":refused(early).await})
    } else {
        let decision = operation
            .release_lost_call(release.clone(), mutation(&detail["release_operation"]))
            .await
            .unwrap();
        let done = decision.wait(options()).await.unwrap();
        let after = operation.status(options()).await.unwrap();
        let again = operation
            .release_lost_call(release, mutation(&detail["repeat_operation"]))
            .await;
        let again = refused(again).await;
        let replay = client
            .restore(
                decision.reference_json(),
                client.operation_kinds().operation_reconcile,
            )
            .unwrap()
            .wait(options())
            .await
            .unwrap();
        assert_eq!(replay.snapshot.record_id, done.snapshot.record_id);
        assert_eq!(replay.value.evidence_id, done.value.evidence_id);
        json!({"phase":"released","target":done.value.target,
            "observed_state":done.value.observed_state,"disposition":done.value.disposition,
            "evidence":if done.value.evidence_id.is_some() {"string"} else {"none"},
            "state":after.state,"custody":after.custody,"record_id":after.record_id,"again":again})
    };
    client.close(options()).await.unwrap();
    seen
}

/// One lost call and one SDK. Returns the observations that must not depend on
/// the SDK, without the names of this installation.
async fn lost_call(surface: Option<Surface>) -> Value {
    let Victim {
        temp,
        mut child,
        peer,
        prepared,
        ..
    } = dialled("EdDSA").await;
    let releasable = tokio::time::Instant::now() + RELEASABLE_AFTER;
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    let original = {
        let db = rusqlite::Connection::open_with_flags(
            &prepared.config.database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        journal::attempt(&db).unwrap()
    };
    let server = RunningCanonicalServer::start(prepared.config.clone())
        .await
        .unwrap();
    let mut f = Fixture {
        temp: tempfile::tempdir().unwrap(),
        config: prepared.config,
        server,
        client: prepared.client,
        peer: prepared.peer,
        admin: prepared.admin,
        key_revision: 0,
    };
    if matches!(surface, Some(Surface::Browser(_))) {
        f = browser_contacts(f).await;
    }
    // Somebody who takes part in calls and may also settle a lost one.
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend(
        [
            "connect:control",
            "operation.observe",
            "operation.reconcile",
        ]
        .map(str::to_owned),
    );
    let credential = f
        .server
        .store
        .issue(
            &f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let config = controller_config(&f, &credential.token, 903);
    let detail = json!({
        "reference":{"schema":"connect-operation-reference/1","operation_id":original.operation,
            "command":"connection.offer","scope":{"conversation_id":prepared.invitation.conversation_id,
                "session_id":prepared.invitation.session_id,"connection_id":original.connection}},
        "attestation":ATTESTATION,"evidence_id":"caller-declared-completion",
        "evidence_operation":"declare-lost-call","early_operation":"release-too-early",
        "release_operation":"release-lost-call","repeat_operation":"release-lost-call-again"
    });
    let ask = |mode: &'static str| {
        let (f, config, detail) = (&f, config.clone(), detail.clone());
        async move {
            match surface {
                None => rust(config, mode, &detail).await,
                Some(surface) => custody(f, surface, config, mode, detail).await,
            }
        }
    };
    let mut held = ask("custody").await;
    tokio::time::sleep_until(releasable).await;
    let mut released = ask("release").await;
    // Neither the refusals nor the release reached the phone.
    assert!(!peer.task.is_finished());
    assert_eq!(peer.unique(), 1);
    assert_eq!(peer.count(Method::Cancel) + peer.count(Method::Bye), 0);
    for seen in [&mut held, &mut released] {
        assert_eq!(seen["record_id"], original.record);
        seen.as_object_mut().unwrap().remove("record_id");
    }
    assert_eq!(released["target"], original.operation);
    released.as_object_mut().unwrap().remove("target");
    f.server.shutdown().await.unwrap();
    drop(temp);
    json!({"held":held,"released":released})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "Requires the installed Node, Python and browser consumers and Chromium; waits four minutes for the ring limit"]
async fn every_sdk_releases_a_lost_telephone_call_on_an_attestation_only() {
    let (rust, node, python, webtransport, wss) = tokio::join!(
        lost_call(None),
        lost_call(Some(Surface::Node)),
        lost_call(Some(Surface::Python)),
        lost_call(Some(Surface::Browser("webtransport"))),
        lost_call(Some(Surface::Browser("wss-webrtc"))),
    );
    eprintln!("lost-call-release-witness {rust}");
    assert_eq!(rust["held"]["state"], "unknown");
    assert_eq!(rust["held"]["custody"], "held");
    assert_eq!(rust["released"]["state"], "unknown");
    assert_eq!(rust["released"]["custody"], "released");
    assert_eq!(rust["released"]["disposition"], "custody_released");
    assert_eq!(rust["released"]["evidence"], "string");
    for (name, seen) in [
        ("node", node),
        ("python", python),
        ("browser webtransport", webtransport),
        ("browser wss", wss),
    ] {
        assert_eq!(seen, rust, "{name}");
    }
}
