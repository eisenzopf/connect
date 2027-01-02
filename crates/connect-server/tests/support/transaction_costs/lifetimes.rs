//! TX-024: the life of a signed peer. Nothing of it belongs in the journal.
use super::*;

/// Coming, staying, renewing and going write nothing, and neither do peers
/// that are turned away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_comes_renews_and_goes_without_a_journal_row() {
    let mut meter = Meter::start().await;
    let f = Fixture::with_native_end_scope("EdDSA", 16).await;
    let store = &f.server.store;
    let next = store
        .issue(
            &f.client.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let unbound = store
        .issue(
            &f.client.identity_id,
            Scope::collaboration(vec!["*".into()]),
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    bind(&f, &next.id, f.key_revision, "successor");
    let revoked = device(&f, &f.peer.identity_id, 141);
    let credential = store.authenticate(&revoked.credential).unwrap();
    let admin = store.authenticate(&f.admin).unwrap();
    store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::RevokeCredential {
                operation_id: "gone".into(),
                credential_id: credential.credential_id,
            },
        )
        .unwrap();
    // The first peer of an installation opens four shared readers, and the last
    // one closes them. Somebody else is always connected here.
    let neighbour = device(&f, &f.peer.identity_id, 142);
    let _present = connect(&neighbour).await;
    meter.calibrate(&f.server.store);

    let mut peer = meter
        .step(
            "TX-024/JRN-055 signed handshake",
            &[],
            CanonicalClient::open(f.client.clone()),
        )
        .await
        .unwrap();
    meter
        .step(
            "TX-024/JRN-055 quiet connection",
            &[],
            tokio::time::sleep(Duration::from_secs(2)),
        )
        .await;
    let known = meter
        .step(
            "TX-024/JRN-055 renewed credential",
            &[],
            peer.refresh_credential(next.token.clone()),
        )
        .await;
    known.unwrap_or_else(|e| panic!("{e:?}"));
    // The key belongs to other credentials, so the peer keeps its last one.
    because(
        meter
            .step(
                "TX-024 refusal of a credential without the key",
                &[],
                peer.refresh_credential(unbound.token.clone()),
            )
            .await,
        "forbidden",
    );
    meter
        .step("TX-024/JRN-055 disconnect", &[], async { drop(peer) })
        .await;

    let mut wrong_key = f.client.clone();
    wrong_key.signing_private_key = f.temp.path().join("somebody-else.der");
    signing(&wrong_key.signing_private_key, "EdDSA");
    for (case, config) in [
        ("TX-024 refusal of a wrong signature", wrong_key),
        ("TX-024 refusal of a revoked credential", revoked.clone()),
    ] {
        because(
            meter.step(case, &[], CanonicalClient::open(config)).await,
            "Authentication",
        );
    }

    let config = f.client.clone();
    let f = restart(f).await;
    let _present = connect(&neighbour).await;
    meter
        .step(
            "TX-024 handshake after a restart",
            &[],
            CanonicalClient::open(config),
        )
        .await
        .unwrap();
    because(
        meter
            .step(
                "TX-024 refusal of a revoked credential after a restart",
                &[],
                CanonicalClient::open(revoked),
            )
            .await,
        "Authentication",
    );
    drop(f);
}
