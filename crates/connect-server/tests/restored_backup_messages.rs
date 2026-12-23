//! `connect backup` and `connect restore` with a message still in the queue.
//! The original may send it after the backup, so the restored copy never does.
#![recursion_limit = "256"]
#![allow(clippy::unwrap_used)]
#![cfg(unix)]
use connect_client::ClientConfig;
use connect_protocol::{messages, Operation, Outcome};
use connect_server::{
    cli::{canonical_init, canonical_recovery, init, recovery},
    config::ServerConfig,
    runtime::RunningServer,
};
use connect_store::Route;
use std::{collections::BTreeSet, fs, path::Path};

async fn serve(state: &Path) -> RunningServer {
    let config = ServerConfig::load(&state.join("server.toml")).unwrap();
    RunningServer::start_local(config, None, false)
        .await
        .unwrap()
}
fn send(server: &RunningServer, human: &ClientConfig, conversation: &str, body: &str) {
    server
        .store
        .execute(
            &human.credential_id,
            &Operation::Send {
                request_id: body.into(),
                conversation_id: conversation.into(),
                message: messages::MessageDraft::text_all(body),
            },
        )
        .unwrap();
}
fn states(server: &RunningServer, human: &ClientConfig, conversation: &str) -> Vec<String> {
    let Outcome::ProviderStatus { deliveries, .. } = server
        .store
        .execute(
            &human.credential_id,
            &Operation::ProviderStatus {
                conversation_id: conversation.into(),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    deliveries.into_iter().map(|d| d.state).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn connect_restore_never_sends_what_the_original_had_queued() {
    // Beside the original, and in the place of a deleted original.
    for original_deleted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let backup = dir.path().join("backup");
        let bind = "127.0.0.1:0".parse().unwrap();
        init::initialize(&source, true, bind).unwrap();
        let load = |name: &str| ClientConfig::load(&source.join(name)).unwrap();
        let (human, bot, admin) = (
            load("reviews.toml"),
            load("agent.toml"),
            load("operator.toml"),
        );
        let server = serve(&source).await;
        let Outcome::Conversation(room) = server
            .store
            .execute(
                &human.credential_id,
                &Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![bot
                        .identity_id
                        .clone()]),
                },
            )
            .unwrap()
        else {
            panic!()
        };
        server
            .store
            .configure_route(
                &admin.credential_id,
                &Route {
                    id: "route".into(),
                    identity_id: bot.identity_id.clone(),
                    credential_id: bot.credential_id.clone(),
                    conversation_id: room.id.clone(),
                    connector: "vapi".into(),
                    target: "12345678-1234-1234-1234-123456789012".into(),
                    source: None,
                    enabled: true,
                    incoming_to: messages::MessageAudience::all(),
                },
            )
            .unwrap();
        send(&server, &human, &room.id, "queued-at-backup");
        server.shutdown().await.unwrap();
        recovery::backup(
            &source.join("server.toml"),
            &source.join("operator.toml"),
            &backup,
        )
        .unwrap();

        // An ordinary restart still sends it.
        let server = serve(&source).await;
        let sent = server.store.claim_provider_job().unwrap().unwrap();
        assert_eq!(sent.body, "queued-at-backup");
        server.shutdown().await.unwrap();

        let target = if original_deleted {
            fs::remove_dir_all(&source).unwrap();
            source.clone()
        } else {
            dir.path().join("restored")
        };
        recovery::restore(&backup, &target, bind, None).unwrap();
        let copy = serve(&target).await;
        assert!(!copy.store.takes_incoming_calls());
        assert!(copy.store.claim_provider_job().unwrap().is_none());
        assert_eq!(states(&copy, &human, &room.id), ["uncertain"]);
        send(&copy, &human, &room.id, "queued-in-the-copy");
        let own = copy.store.claim_provider_job().unwrap().unwrap();
        assert_eq!(own.body, "queued-in-the-copy");
        copy.shutdown().await.unwrap();
    }
}

fn copy_id(state: &Path) -> String {
    rusqlite::Connection::open(state.join("state.sqlite3"))
        .unwrap()
        .query_row("SELECT copy_id FROM installation", [], |r| r.get(0))
        .unwrap()
}
#[test]
fn every_canonical_backup_and_restore_is_another_copy_of_the_same_state() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    canonical_init::initialize(&at("source"), false, "127.0.0.1:4744".parse().unwrap()).unwrap();
    for name in ["backup-1", "backup-2"] {
        canonical_recovery::backup(
            &at("source").join("server.toml"),
            &at("source").join("operator.toml"),
            &at(name),
        )
        .unwrap();
    }
    for name in ["restored-1", "restored-2"] {
        canonical_recovery::restore(&at("backup-1"), &at(name)).unwrap();
    }
    let all = ["source", "backup-1", "backup-2", "restored-1", "restored-2"];
    let ids: BTreeSet<_> = all.iter().map(|name| copy_id(&at(name))).collect();
    assert_eq!(ids.len(), all.len());
    assert!(ids.iter().all(|id| id.len() == 32));
    let digests: BTreeSet<_> = all
        .iter()
        .map(|name| {
            connect_store::Store::inspect_snapshot(&at(name).join("state.sqlite3"))
                .unwrap()
                .digest
        })
        .collect();
    assert_eq!(digests.len(), 1);
}
