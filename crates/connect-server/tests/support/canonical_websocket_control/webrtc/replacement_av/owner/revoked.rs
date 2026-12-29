//! A Ready that meets a conversation in use, and a real revocation of the new
//! device before the conversation is free again.
//!
//! The conversation's writer is taken as any other writer would take it. The
//! new device then sends its one signed public Ready. While the conversation
//! is still held, an operator revokes the new device's credential through the
//! Store's ordinary call. Only then is the conversation given back.
use super::*;
use connect_client::canonical::CommandScope;
use connect_store::{AuthorityMode, AuthorityScope};

#[allow(clippy::too_many_arguments)]
pub(super) async fn at_a_busy_ready(
    f: &Fixture,
    host: &Arc<SignalingHost>,
    controller: &mut CanonicalHttpClient,
    cid: &str,
    operation: &str,
    record: &str,
    target: &mut Peer,
    target_config: &CanonicalClientConfig,
    first: &mut Peer,
    initiator: &str,
    revision: u64,
    ready: Value,
    a: &mut Received,
    b: &mut Received,
    red: &[u8],
    blue: &[u8],
    directory: &Path,
) {
    let scope = AuthorityScope::conversation(cid, AuthorityMode::Write).unwrap();
    let held = f
        .server
        .store
        .try_acquire_authority(std::slice::from_ref(&scope))
        .expect("the conversation was free before the Ready");
    let request = target.send(ready, true).await;

    let admin = f.server.store.authenticate(&f.admin).unwrap();
    let credential = f
        .server
        .store
        .authenticate(&target_config.credential)
        .unwrap()
        .credential_id;
    let store = f.server.store.clone();
    // The revocation does not wait for the conversation. It may be answered
    // busy (seen once in sixty runs) and is then sent again, as its answer
    // says; it is never refused for good while the conversation is held.
    let revoking = Instant::now();
    loop {
        let (store, admin, credential) = (store.clone(), admin.clone(), credential.clone());
        let answer = tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || store.revoke(&admin, &credential)),
        )
        .await
        .expect("the revocation does not wait for the conversation")
        .unwrap();
        match answer {
            Ok(()) => break,
            Err(error) if error.code == "authority-busy" => {
                eprintln!("the revocation was answered busy once and is sent again");
                assert!(revoking.elapsed() < Duration::from_secs(3), "{error:?}");
                tokio::task::yield_now().await;
            }
            Err(error) => panic!("the revocation was refused: {error:?}"),
        }
    }
    assert!(f
        .server
        .store
        .authenticate(&target_config.credential)
        .is_err());
    // Still held: the new device has its private route and nothing more.
    assert_eq!(host.adapter().route_count(), 3);
    drop(held);

    // Everything the server still says to the new device. It may answer the
    // Ready as busy, as forbidden or as no longer authenticated, or not at
    // all. It never accepts it, and it signs the device off: with a goodbye,
    // or (seen once in about ninety runs) by closing the socket, since the
    // contract does not promise that the goodbye is delivered
    // (connect-uctp.md, "Terminal authentication retirement").
    let until = Instant::now() + Duration::from_secs(5);
    let mut answered = None;
    let mut goodbye = false;
    loop {
        let message = private_marker::until_phase(
            Some(until),
            "the revoked device is signed off",
            target.socket.next(),
        )
        .await;
        let text = match message {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
            other => panic!("unexpected WSS frame: {other:?}"),
        };
        let frame = Envelope::parse(text.as_bytes()).unwrap();
        target
            .verifier
            .verify_with_context(frame.original(), &target.context)
            .await
            .unwrap();
        let frame = frame.original();
        if frame["type"] == "auth.bye" {
            assert_eq!(frame["payload"]["reason"], "authority-retired", "{frame}");
            goodbye = true;
            break;
        }
        if frame["in_reply_to"] == request {
            assert_eq!(frame["type"], "error", "the Ready was taken: {frame}");
            let problem = &frame["payload"];
            assert!(
                problem
                    == &json!({"code":503,"category":"authorization","reason":"authority_unavailable"})
                    || problem == &json!({"code":403,"category":"auth","reason":"forbidden"})
                    // Seen once in about thirty runs: the Ready is answered after
                    // the credential is gone and before the goodbye.
                    || problem
                        == &json!({"code":401,"category":"auth","reason":"authentication_failed"}),
                "{frame}"
            );
            assert!(answered.is_none(), "one Ready, one answer: {frame}");
            answered = Some(problem.clone());
        } else {
            assert!(
                frame["type"] != "ack" && frame["type"] != "connection.ready",
                "{frame}"
            );
        }
    }
    eprintln!(
        "busy Ready answered {answered:?}; the revoked device was signed off, goodbye delivered: {goodbye}"
    );

    // The move ends without a switch: its private route goes, the two
    // original routes stay, and the result is `failed`.
    private_marker::until_phase(Some(until), "only the revoked candidate retired", async {
        while host.adapter().route_count() != 2 || host.available_slots() != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let done = private_marker::until_phase(Some(until), "the move ended", async {
        loop {
            let status = controller
                .operation_get(
                    operation,
                    CommandScope {
                        conversation_id: Some(cid.into()),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            let status = serde_json::to_value(&status).unwrap();
            if status["state"] != "preparing" {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert_eq!(done["state"], "failed", "{done}");
    assert_eq!(done["record_id"], record, "{done}");
    // The move ended because the right was withdrawn, and says so. Without
    // the owner's check of the revocation it would end only when the device's
    // socket is lost, as `refused`.
    assert_eq!(done["problem"]["code"], "credential-revoked", "{done}");
    assert_eq!(
        session_role_snapshot(first, cid, initiator).await.0,
        revision,
        "nothing was switched"
    );
    assert_eq!(host.adapter().total_allocations(), 3);
    // Fresh sound and picture of the old device and of the person who stays.
    original_av(a, b, red, blue, directory, "after-revoked-ready").await;
    eprintln!(
        "after the revoked Ready: OLD decoded 880Hz/blue, retained decoded 440Hz/red, move {done}"
    );
}
