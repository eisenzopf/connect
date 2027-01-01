//! A call that moves again after it has already moved once.
use super::*;

/// Move A to B, then B to C. B is fully retired, C holds the call, and the
/// other person keeps one unbroken connection through both moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_call_moves_again_and_the_middle_device_is_fully_retired() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let cid = call.cid.clone();
    let mut retired = Vec::new();
    let mut credentials = vec![host.owner.credential.clone()];
    let mut holder = std::mem::replace(
        &mut call.old,
        // Nothing uses the first slot once its party is the current holder.
        Party::new(
            CanonicalClient::open(device(&host, "unused", &[]).config)
                .await
                .unwrap(),
            "unused",
            0,
            0,
        ),
    );
    for (step, name) in ["second", "third"].into_iter().enumerate() {
        let new = device(&host, name, &["stream.subscribe"]);
        credentials.push(new.config.credential.clone());
        let revision = topology_revision(&reader, &cid).await;
        let mut command =
            replace_command(&format!("move-to-{name}"), &cid, revision, &new.endpoint);
        command.connection_id = Some(holder.connection.clone());
        let mut target = Target::open(&new.config).await;
        let (done, during) = while_talking(&mut call.remote, &mut holder, async {
            prepare(&mut controller, &mut target, &command).await;
            target.confirm_ready().await.unwrap();
            wait_terminal(&mut controller, &command).await
        })
        .await;
        assert_eq!(state_of(&done), "completed", "{name}: {done:?}");
        assert!(
            during.max_gap <= MAX_PRE_CUT_GAP,
            "{name}: {:?}",
            during.max_gap
        );
        assert!(topology_revision(&reader, &cid).await > revision);
        let moved = target.party();
        retired.push(std::mem::replace(&mut holder, moved));
        assert_eq!(
            connection_state(&reader, &cid, &holder.connection).await,
            Some(("ready".into(), step as u64 + 2)),
            "{name}"
        );
        talking(&mut call.remote, &mut holder, name).await;
        for old in &mut retired {
            ended(&reader, &cid, &old.connection, true).await;
            silent(&mut call.remote, old, "a retired device hears").await;
            silent(old, &mut call.remote, "a retired device is heard").await;
        }
    }
    assert_ne!(retired[1].connection, holder.connection);
    assert_eq!(
        connection_state(&reader, &cid, REMOTE).await,
        Some(("ready".into(), 1))
    );
    // The access of either earlier device no longer matters to the call.
    for credential in &credentials[..2] {
        host.revoke(credential).await;
    }
    talking(
        &mut call.remote,
        &mut holder,
        "after the earlier are revoked",
    )
    .await;
    for party in retired {
        let _ = party.client.shutdown().await;
    }
    let _ = holder.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

#[path = "replace_changed_start.rs"]
mod replace_changed_start;
