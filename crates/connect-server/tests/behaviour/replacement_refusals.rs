//! A move names a connection, the one that stays beside it, and a device.
//! Only the caller's own connection may move, and only to a device of the
//! caller that is proven, not withdrawn and has sound.
use super::*;
use connect_client::{
    canonical::{CanonicalClient, CanonicalHttpClient, CommandScope},
    ClientError,
};
use connect_protocol::{
    provisioning::{DeviceSpec, EndpointTransport, ProvisioningCommand, ProvisioningOutcome},
    transitions::TransitionIntent,
};

/// A device of the owner that nobody has proven yet.
fn unproven(host: &Host, name: &str) -> String {
    let actor = host.server().store.authenticate(&host.admin).unwrap();
    let ProvisioningOutcome::Endpoint { endpoint_id, .. } = host
        .server()
        .store
        .execute_provisioning(
            &actor.credential_id,
            ProvisioningCommand::Endpoint {
                operation_id: format!("{name}-endpoint"),
                identity_id: host.owner.identity_id.clone(),
                device: DeviceSpec {
                    id: format!("{name}-device"),
                    kind: "desktop".into(),
                    platform: "runtime-test".into(),
                },
                transport: EndpointTransport::Quic,
                address: format!("quic://localhost:{}/{name}", host.server().address.port()),
                capabilities: vec!["audio".into()],
                secret_ref: None,
            },
        )
        .unwrap()
    else {
        panic!("device endpoint")
    };
    endpoint_id
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_of_another_persons_connection_or_to_an_unfit_device_is_refused_and_both_keep_talking(
) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let owner = host.owner.identity_id.clone();
    let peer = host.peer.identity_id.clone();
    let hears_too = &["stream.subscribe"];
    let (reader, _) = host.device(&owner, "refusal-reader", &[]);
    let (_, mine) = host.device(&owner, "refusal-fit", hears_too);
    let (_, theirs) = host.device(&peer, "refusal-theirs", hears_too);
    let (_, silent) = host.device_that_can(&owner, "refusal-silent", hears_too, 600, &["video"]);
    let (_, withdrawn) = host.device(&owner, "refusal-withdrawn", hears_too);
    let admin = host.server().store.authenticate(&host.admin).unwrap();
    host.server()
        .store
        .execute_provisioning(
            &admin.credential_id,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "refusal-withdraw".into(),
                endpoint_id: withdrawn.clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    let unproven = unproven(&host, "refusal-unproven");

    let revision = topology_revision(&reader, &call.cid).await;
    let own = replace_command("fit", &call.cid, revision, &mine);
    let to = |endpoint: &str| replace_command("to", &call.cid, revision, endpoint);
    let moving = |connection: &str, stays: &str, endpoint: &str| {
        let mut command = to(endpoint);
        command.connection_id = Some(connection.into());
        let TransitionIntent::Replace {
            retained_connid, ..
        } = &mut command.intent
        else {
            panic!("a move")
        };
        *retained_connid = stays.into();
        command
    };
    let refusals = [
        ("their connection", moving(REMOTE, OLD, &mine), &owner),
        (
            "their connection and device",
            moving(REMOTE, OLD, &theirs),
            &owner,
        ),
        (
            "a connection of nobody",
            moving("nobodys", REMOTE, &mine),
            &owner,
        ),
        (
            "beside a connection of nobody",
            moving(OLD, "nobodys", &mine),
            &owner,
        ),
        ("beside itself", moving(OLD, OLD, &mine), &owner),
        ("to their device", to(&theirs), &owner),
        ("to an unproven device", to(&unproven), &owner),
        ("to a withdrawn device", to(&withdrawn), &owner),
        ("to a device without sound", to(&silent), &owner),
        // The other person tries the same with the owner's connection.
        ("the owner's connection", own.clone(), &peer),
        ("the owner's connection to their device", to(&theirs), &peer),
    ];
    for (n, (what, mut command, who)) in refusals.into_iter().enumerate() {
        command.operation_id = format!("refused-{n}");
        let key = host.issue(who, REPLACE_OPS).token;
        let mut http = CanonicalHttpClient::open(host.http_config(&key))
            .await
            .unwrap();
        let (config, _) = host.device(who, &format!("refusal-{n}"), REPLACE_OPS);
        let mut signed = CanonicalClient::open(config).await.unwrap();
        for (way, answer) in [
            ("http", http.transition(command.clone()).await),
            ("signed", signed.transition(command.clone()).await),
        ] {
            let Err(ClientError::Application(problem)) = answer else {
                panic!("{what} over {way}: {answer:?}");
            };
            let expected = match what {
                "beside itself" => "invalid-request",
                "to a device without sound" => "unsupported-command",
                _ => "forbidden",
            };
            assert_eq!(problem.code, expected, "{what} over {way}");
        }
        // Nothing is kept of it, for whoever asked.
        let scope = CommandScope {
            connection_id: command.connection_id.clone(),
            ..source_scope(&call.cid)
        };
        let asked = http.operation_get(&command.operation_id, scope).await;
        assert!(
            matches!(&asked, Err(ClientError::Application(p)) if matches!(p.code.as_str(), "not-found" | "forbidden")),
            "{what}: {asked:?}"
        );
        assert_eq!(
            topology_revision(&reader, &call.cid).await,
            revision,
            "{what}"
        );
        let _ = signed.shutdown().await;
    }
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    // The same command with the owner's own connection and a fit device runs.
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    controller.http.transition(own.clone()).await.unwrap();
    wait_preparing(&mut controller, &own).await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
