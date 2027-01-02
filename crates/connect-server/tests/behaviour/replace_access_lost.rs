//! Access that ends during or after `connection.replace`, seen only through
//! what the devices in the call receive and read. These cases stand beside
//! replace_revocation.rs: a credential that runs out instead of being revoked,
//! the access of the person who stays, and what reaches the new device before
//! it holds the call.
#![allow(clippy::unwrap_used)]

#[path = "replace_harness.rs"]
#[allow(dead_code)]
mod replace_harness;
use replace_harness::*;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CommandScope};
use connect_protocol::provisioning::{ProvisioningCommand, SigningAlgorithm};
use connect_protocol::transitions::TransitionCommand;
use rvoip_uctp::v2::payloads::OperationUpdated;
use serde_json::json;
use std::time::Duration;
use tokio::time::Instant;

const REPLACE_OPS: &[&str] = &["connection.replace", "operation.cancel"];
const LISTENS: &[&str] = &["stream.subscribe"];
/// What the owner's first device may do in every call of the harness.
const OWNER_OPS: &[&str] = &["stream.subscribe", "stream.unsubscribe", "connection.end"];

/// One part of a signed device's access that an administrator can withdraw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Access {
    Credential,
    SigningKey,
    Endpoint,
}

impl Access {
    /// The snapshot keeps an ended connection as retired, and leaves it out
    /// once its endpoint is no longer verified.
    fn stays_listed(self) -> bool {
        self != Self::Endpoint
    }
}

async fn withdraw(host: &Host, config: &CanonicalClientConfig, endpoint: &str, access: Access) {
    let operation_id = format!("withdraw-{access:?}-{}", config.device_id);
    let command = match access {
        Access::Credential => return host.revoke(&config.credential).await,
        Access::SigningKey => ProvisioningCommand::RevokeSigningKey {
            operation_id,
            key_id: config.signing_key_id.clone(),
            expected_revision: 0,
        },
        Access::Endpoint => ProvisioningCommand::RevokeEndpoint {
            operation_id,
            endpoint_id: endpoint.to_owned(),
            // The harness verified it once.
            expected_revision: 1,
        },
    };
    let (store, admin) = (host.server().store.clone(), host.admin.clone());
    tokio::task::spawn_blocking(move || {
        let admin = store.authenticate(&admin).unwrap();
        store
            .execute_provisioning(&admin.credential_id, command)
            .unwrap();
    })
    .await
    .unwrap();
}

/// What one connection of the call says about itself in the snapshot its own
/// device reads: its endpoint and the revision its next stream change names.
async fn own_connection(party: &mut Party, cid: &str) -> (String, Option<u64>) {
    use connect_protocol::events::SnapshotItem;
    let limit = serde_json::from_value(json!({"limit":100})).unwrap();
    let page = party.client.conversation_snapshot(cid, limit).await;
    page.unwrap()
        .items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::Connection(c) if c.connection_id == party.connection => {
                Some((c.endpoint_id, c.stream_revision))
            }
            _ => None,
        })
        .expect("this device's own connection")
}

/// Sound that reached a device, without anything being taken away first.
#[derive(Debug, Default)]
struct Got {
    /// Audio packets of any content, silence included.
    packets: usize,
    /// When each packet with sound in it arrived.
    sound: Vec<Instant>,
}

impl Got {
    fn take(&mut self, bytes: &[u8]) {
        if let Some((_, payload, _)) = pcmu_payload(bytes) {
            self.packets += 1;
            if audible(&payload) {
                self.sound.push(Instant::now());
            }
        }
    }
}

/// Everything that reaches this device while `work` runs. A connection that
/// the server closes meanwhile receives nothing more.
async fn receives_while<T>(
    client: &mut CanonicalClient,
    work: impl std::future::Future<Output = T>,
) -> (T, Got) {
    let mut got = Got::default();
    tokio::pin!(work);
    let mut open = true;
    loop {
        tokio::select! {
            done = &mut work => return (done, got),
            received = client.receive_native_media_datagram(), if open => match received {
                Ok(bytes) => got.take(&bytes),
                Err(_) => open = false,
            },
        }
    }
}

/// Everything this device has received and not read yet.
async fn received_so_far(client: &mut CanonicalClient) -> Got {
    let mut got = Got::default();
    for _ in 0..4096 {
        let next = client.receive_native_media_datagram();
        match tokio::time::timeout(Duration::from_millis(5), next).await {
            Ok(Ok(bytes)) => got.take(&bytes),
            _ => break,
        }
    }
    got
}

async fn silent(speaker: &mut Party, listener: &mut Party, case: &str) {
    drain(listener).await;
    assert!(!hears(speaker, listener).await, "{case}");
}

async fn talking(one: &mut Party, other: &mut Party, case: &str) {
    drain(one).await;
    drain(other).await;
    assert!(hears(one, other).await, "{case}: one→other");
    assert!(hears(other, one).await, "{case}: other→one");
}

/// Start one move and prepare it up to decoded readiness.
async fn prepare(
    status: &mut Controller,
    target: &mut Target,
    command: &TransitionCommand,
) -> OperationUpdated {
    status.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(status, command).await;
    target
        .allocate_when_prepared(status, command, &prepared)
        .await;
    target.begin_media(command, &prepared).await;
    target.decode_private_audio().await;
    prepared
}

/// RUST_LOG=warn shows why the server refused a step.
async fn start() -> Host {
    if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_test_writer()
            .try_init();
    }
    Host::start("EdDSA").await
}

async fn close(host: Host, clients: Vec<CanonicalClient>) {
    for client in clients {
        let _ = client.shutdown().await;
    }
    host.finish().await;
}

// ---------------------------------------------------------------------------
// Before the new device holds the call
// ---------------------------------------------------------------------------

/// Until its move completes a new device is played silence and nobody hears
/// what it sends, although it is connected, sends sound and has decoded its
/// preparation. The call stays on the old device meanwhile, and the same
/// device hears and is heard as soon as the move is complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_hears_only_silence_and_is_not_heard_before_its_move_completes() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("silence-first", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;

    // Only the new device sends sound while it prepares; the old one is quiet.
    drain(&mut call.remote).await;
    let (_, at_remote) = receives_while(
        &mut call.remote.client,
        prepare(&mut controller, &mut target, &command),
    )
    .await;
    assert!(
        at_remote.sound.is_empty(),
        "the new device was heard while it prepared: {} packets with sound",
        at_remote.sound.len()
    );

    // The other person talks. The old device hears them, the new one does not.
    let before = received_so_far(&mut target.client).await;
    let (during, old) = while_talking(&mut call.remote, &mut call.old, async {
        let wait = tokio::time::sleep(Duration::from_millis(1200));
        receives_while(&mut target.client, wait).await.1
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION before the move completes the new device got {} + {} audio packets",
        before.packets, during.packets
    );
    assert!(old.heard >= 10, "the old device heard {}", old.heard);
    assert!(
        before.sound.is_empty() && during.sound.is_empty(),
        "the new device heard the call before it held it: {} + {} packets with sound",
        before.sound.len(),
        during.sound.len()
    );
    assert!(
        before.packets + during.packets > 0,
        "the new device was played nothing at all, not even silence"
    );
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );

    target.confirm_ready().await.unwrap();
    let done = wait_terminal(&mut controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    close(
        host,
        vec![moved.client, call.old.client, call.remote.client],
    )
    .await;
}

/// A move that is called off once the new device has everything it needs. The
/// device may not say "ready" afterwards, hears nobody and is heard by nobody,
/// and the old device goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_stays_silent_both_ways_after_its_move_was_cancelled() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("called-off", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    prepare(&mut controller, &mut target, &command).await;
    let (done, old) = while_talking(&mut call.remote, &mut call.old, async {
        let reply = controller
            .http
            .request_value(
                "operation.cancel",
                json!({"operation_id":command.operation_id}),
                CommandScope {
                    operation_id: Some("called-off-cancel".into()),
                    ..source_scope(&call.cid)
                },
            )
            .await
            .unwrap();
        reply.ack().unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "cancelled", "{:?}", done.problem);
    assert!(old.heard >= 10, "the old device heard {}", old.heard);
    assert!(old.max_gap <= MAX_PRE_CUT_GAP, "{:?}", old.max_gap);

    let late = target.confirm_ready().await;
    assert!(late.is_err(), "a late ready word was taken: {late:?}");
    let mut new = target.party();
    let so_far = received_so_far(&mut new.client).await;
    assert!(so_far.sound.is_empty(), "sound reached the new device");
    silent(&mut call.remote, &mut new, "the new device hears").await;
    drain(&mut call.remote).await;
    silent(&mut new, &mut call.remote, "the new device is heard").await;
    talking(&mut call.remote, &mut call.old, "after the late word").await;
    assert_eq!(topology_revision(&reader, &call.cid).await, revision);
    close(host, vec![new.client, call.old.client, call.remote.client]).await;
}

/// The new device loses part of its access while the other person is
/// talking. No sound of the call ever reaches it, neither before nor after,
/// and the old device goes on hearing the other person without a gap.
async fn revoked_new_device_never_receives_sound(access: Access) {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("never-a-sound", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let prepared = prepare(&mut controller, &mut target, &command).await;
    assert!(hears(&mut call.remote, &mut call.old).await, "{access:?}");

    let tail = Duration::from_secs(1);
    let ((done, got), old) =
        while_talking_with_tail(&mut call.remote, &mut call.old, tail, async {
            receives_while(&mut target.client, async {
                // The call is in full flow when the access goes.
                tokio::time::sleep(Duration::from_millis(400)).await;
                withdraw(&host, &new, &endpoint, access).await;
                let done = wait_terminal(&mut controller, &command).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
                done
            })
            .await
        })
        .await;
    assert_eq!(done.record_id, prepared.record_id, "{access:?}");
    assert_ne!(state_of(&done), "completed", "{access:?}");
    assert!(done.result.is_none(), "{access:?}");
    assert!(
        got.sound.is_empty(),
        "{access:?}: {} packets with sound reached the new device",
        got.sound.len()
    );
    assert!(old.heard >= 50, "{access:?}: old heard {}", old.heard);
    assert!(
        old.max_gap <= MAX_PRE_CUT_GAP,
        "{access:?}: the old device lost sound for {:?}",
        old.max_gap
    );
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1)),
        "{access:?}"
    );
    close(
        host,
        vec![target.client, call.old.client, call.remote.client],
    )
    .await;
}

macro_rules! never_a_sound {
    ($($name:ident: $access:ident),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            revoked_new_device_never_receives_sound(Access::$access).await;
        }
    )+};
}
never_a_sound! {
    a_new_device_whose_credential_is_revoked_never_receives_a_sound_of_the_call: Credential,
    a_new_device_whose_signing_key_is_revoked_never_receives_a_sound_of_the_call: SigningKey,
    a_new_device_whose_endpoint_is_revoked_never_receives_a_sound_of_the_call: Endpoint,
}

/// The new device says it is ready, and the move reaches its end, while the
/// other person keeps sending to the old device. "not-ready" asks the device
/// to say it again: the server is still working a change in.
async fn switch_while_talking(
    call: &mut Call,
    target: &mut Target,
    controller: &mut Controller,
    command: &TransitionCommand,
) -> (OperationUpdated, MediaWatch) {
    drain(&mut call.old).await;
    let (done, old) = while_talking(&mut call.remote, &mut call.old, async {
        let asked = Instant::now();
        loop {
            match target.confirm_ready().await {
                Err(connect_client::ClientError::Application(error))
                    if error.code == "not-ready" && asked.elapsed() < Duration::from_secs(5) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                ready => {
                    eprintln!("CONTRACT-OBSERVATION ready: {:?}", ready.err());
                    break;
                }
            }
        }
        wait_terminal(controller, command).await
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION the move ended {} {:?}",
        state_of(&done),
        done.problem
    );
    (done, old)
}

/// A voice that is switched off reaches neither device of the owner, also
/// not what the new device received and has not read yet. When the voice is
/// on again, the device that holds the call hears it and the other does not.
async fn voice_stays_off_until_switched_on(
    call: &mut Call,
    mut new: Party,
    old: MediaWatch,
    end: &str,
) -> Party {
    assert_eq!(old.heard, 0, "the old device heard a voice switched off");
    let at_new = received_so_far(&mut new.client).await;
    assert!(
        at_new.sound.is_empty(),
        "{end}: {} packets of a voice switched off reached the new device",
        at_new.sound.len()
    );
    for device in [&mut new, &mut call.old] {
        let got = while_talking(&mut call.remote, device, async {
            tokio::time::sleep(Duration::from_millis(800)).await;
        })
        .await
        .1;
        assert_eq!(got.heard, 0, "{end}: {} hears it", device.connection);
    }
    voice(&mut call.remote, call.cid.clone(), "remote-voice", "unmute").await;
    let (holds, other) = if end == "completed" {
        (&mut new, &mut call.old)
    } else {
        (&mut call.old, &mut new)
    };
    talking(&mut call.remote, holds, &format!("{end}, voice on again")).await;
    silent(&mut call.remote, other, &format!("{end}, the other device")).await;
    new
}

/// The other person switched their own voice off before the move and goes
/// on sending. The move completes, and nothing of that voice reaches either
/// device of the owner, across the switch as well, until it is on again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voice_switched_off_before_the_move_never_reaches_the_new_device() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    assert!(hears(&mut call.remote, &mut call.old).await, "before");
    voice(&mut call.remote, call.cid.clone(), "remote-voice", "mute").await;
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("voice-off", &call.cid, revision, &endpoint);
    prepare(&mut controller, &mut target, &command).await;
    let (done, old) = switch_while_talking(&mut call, &mut target, &mut controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let new = voice_stays_off_until_switched_on(&mut call, target.party(), old, "completed").await;
    close(host, vec![new.client, call.old.client, call.remote.client]).await;
}

/// The person on this device switches one of their own streams off or on,
/// and the server confirms that it did.
async fn voice(party: &mut Party, cid: String, stream: &str, action: &str) {
    let (_, revision) = own_connection(party, &cid).await;
    let operation = format!("{stream}-{action}");
    let answer = ask_voice(party, &cid, &operation, stream, action, revision).await;
    assert_eq!(answer, Voice::done(), "{stream} {action}");
}

/// What the server made of a voice change. An `ack` only says that the
/// answer is complete, so the state of the operation is what counts.
#[derive(Debug, PartialEq, Eq)]
struct Voice {
    state: String,
    code: Option<String>,
}

impl Voice {
    fn done() -> Self {
        Self {
            state: "completed".into(),
            code: None,
        }
    }
}

async fn ask_voice(
    party: &mut Party,
    cid: &str,
    operation: &str,
    stream: &str,
    action: &str,
    revision: Option<u64>,
) -> Voice {
    let scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(SESSION.into()),
        connection_id: Some(party.connection.clone()),
        operation_id: Some(operation.into()),
        expected_revision: revision,
    };
    let payload = json!({"action":action,"streams":[stream]});
    let answer = party
        .client
        .request_value("connection.update", payload, scope)
        .await;
    // A device that has lost the call can lose its connection with it.
    let answer = match answer {
        Ok(answer) => answer,
        Err(error) => {
            eprintln!("CONTRACT-OBSERVATION {operation} has no answer: {error:?}");
            return Voice {
                state: "no answer".into(),
                code: None,
            };
        }
    };
    let told = answer
        .frames
        .iter()
        .find_map(|frame| match frame.payload() {
            rvoip_uctp::v2::payloads::Payload::OperationUpdated(done) => Some(Voice {
                state: state_of(done),
                code: (done.problem.as_ref())
                    .and_then(|p| p["code"].as_str())
                    .map(Into::into),
            }),
            _ => None,
        });
    match (answer.ack(), told) {
        (Ok(_), Some(told)) => told,
        // Turned away at the door: nothing was accepted or recorded.
        (Err(connect_client::ClientError::Application(error)), None) => Voice {
            state: "not accepted".into(),
            code: Some(error.code),
        },
        (ack, told) => panic!("{operation}: {:?} {told:?}", ack.err()),
    }
}

// ---------------------------------------------------------------------------
// A credential that runs out
// ---------------------------------------------------------------------------

/// The device that took over has a credential that runs out after the move.
/// From then on it neither hears nor is heard, exactly as if the credential
/// had been revoked, and the old device does not get the call back. A new
/// credential for the same device and key does not bring the ended
/// connection back either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_loses_the_call_when_its_credential_runs_out() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let owner = host.owner.identity_id.clone();
    let (reader, _) = host.device(&owner, "replace-reader", &[]);
    let lifetime = Duration::from_secs(20);
    let (new, endpoint) =
        host.device_for(&owner, "replace-short", LISTENS, lifetime.as_secs() as i64);
    let expires = Instant::now() + lifetime + Duration::from_secs(1);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("runs-out-later", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
        prepare(&mut controller, &mut target, &command).await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let connection = target.connection_id();
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    // The binding of the device's key, read while its credential is valid.
    let store = host.server().store.clone();
    let admin = store.authenticate(&host.admin).unwrap();
    let key_revision = store
        .signing_key_revision_for_test(&admin.credential_id, &new.signing_key_id)
        .unwrap();
    let der = std::fs::read(&new.signing_private_key).unwrap();
    let public = rcgen::KeyPair::try_from(der.as_slice())
        .unwrap()
        .public_key_raw()
        .to_vec();
    assert!(
        Instant::now() < expires - Duration::from_secs(2),
        "the move outlived the credential"
    );

    // It holds the call up to the end of its credential, and not beyond.
    let (_, last) = while_talking(&mut call.remote, &mut moved, async {
        tokio::time::sleep_until(expires - Duration::from_secs(3)).await;
    })
    .await;
    assert!(last.heard >= 10, "the call ended early: {}", last.heard);
    tokio::time::sleep_until(expires).await;
    let lost = |what: &str| format!("the device with a credential that ran out {what}");
    silent(&mut call.remote, &mut moved, &lost("still hears")).await;
    silent(&mut moved, &mut call.remote, &lost("is still heard")).await;
    let state = connection_state(&reader, &call.cid, &connection).await;
    assert_ne!(state.map(|s| s.0), Some("ready".into()));
    silent(
        &mut call.remote,
        &mut call.old,
        "the old device hears again",
    )
    .await;
    assert_eq!(
        connection_state(&reader, &call.cid, REMOTE).await,
        Some(("ready".into(), 1))
    );

    // A successor credential, bound to the same key by an administrator.
    let next = host.issue_for(&owner, LISTENS, 600);
    let rebound = store.execute_provisioning(
        &admin.credential_id,
        ProvisioningCommand::SigningKey {
            operation_id: "replace-short-successor".into(),
            identity_id: owner.clone(),
            credential_id: next.id.clone(),
            device_id: new.device_id.clone(),
            key_id: new.signing_key_id.clone(),
            algorithm: SigningAlgorithm::EdDSA,
            public_key: URL_SAFE_NO_PAD.encode(public),
            not_before: chrono::Utc::now().timestamp() - 1,
            expires_at: chrono::Utc::now().timestamp() + 600,
            expected_revision: Some(key_revision),
        },
    );
    let renewed = moved.client.refresh_credential(next.token).await;
    eprintln!(
        "CONTRACT-OBSERVATION successor bound: {:?}; renewal on the ended connection: {:?}",
        rebound.map(drop),
        renewed.map(drop)
    );
    silent(&mut call.remote, &mut moved, &lost("hears after a renewal")).await;
    silent(
        &mut moved,
        &mut call.remote,
        &lost("is heard after a renewal"),
    )
    .await;
    let state = connection_state(&reader, &call.cid, &connection).await;
    assert_ne!(state.map(|s| s.0), Some("ready".into()));
    close(
        host,
        vec![moved.client, call.old.client, call.remote.client],
    )
    .await;
}

/// The old device's own credential runs out while the new device is
/// prepared. The new device never takes the call that the old one lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_device_whose_credential_runs_out_during_the_move_lends_nobody_its_place() {
    let mut host = start().await;
    let owner = host.owner.identity_id.clone();
    let lifetime = Duration::from_secs(30);
    // The owner's first device, with a short credential of the same reach.
    let (short, _) = host.device_for(
        &owner,
        "replace-first",
        OWNER_OPS,
        lifetime.as_secs() as i64,
    );
    let expires = Instant::now() + lifetime + Duration::from_secs(1);
    host.owner = short;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&owner, "replace-reader", &[]);
    let (new, endpoint) = host.device(&owner, "replace-new", LISTENS);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("old-runs-out", &call.cid, revision, &endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    let prepared = prepare(&mut controller, &mut target, &command).await;
    assert!(
        Instant::now() < expires - Duration::from_secs(2),
        "the preparation outlived the credential"
    );
    assert!(hears(&mut call.remote, &mut call.old).await, "before");

    // The old device holds the call up to the end of its credential.
    let (_, old) = while_talking(&mut call.remote, &mut call.old, async {
        tokio::time::sleep_until(expires - Duration::from_secs(3)).await;
    })
    .await;
    assert!(old.heard >= 10, "the call ended early: {}", old.heard);
    tokio::time::sleep_until(expires).await;
    // Readiness is the last thing the switch waits for.
    let ready = target.confirm_ready().await;
    let done = wait_terminal(&mut controller, &command).await;
    eprintln!(
        "CONTRACT-OBSERVATION old device's credential ran out: ready {:?}, {} {:?}",
        ready.err(),
        state_of(&done),
        done.problem
    );
    assert_eq!(done.record_id, prepared.record_id);
    assert_ne!(state_of(&done), "completed");
    assert!(done.result.is_none());
    let candidate = target.connection_id();
    let state = connection_state(&reader, &call.cid, &candidate).await;
    assert_ne!(state.map(|s| s.0), Some("ready".into()));
    let mut never = target.party();
    silent(&mut call.remote, &mut never, "the new device hears").await;
    silent(&mut never, &mut call.remote, "the new device is heard").await;
    silent(&mut call.remote, &mut call.old, "the old device hears").await;
    silent(&mut call.old, &mut call.remote, "the old device is heard").await;
    let state = connection_state(&reader, &call.cid, OLD).await;
    assert_ne!(state.map(|s| s.0), Some("ready".into()));
    close(
        host,
        vec![never.client, call.old.client, call.remote.client],
    )
    .await;
}

// ---------------------------------------------------------------------------
// The person who stays
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Allocated,
    Started,
    Decoded,
}

/// The person who stays on their own device loses their signing key or their
/// endpoint at one step of the move. The move never completes, the new device
/// never hears or sends, and that person is out of the call.
async fn the_person_who_stays_loses(access: Access, step: Step) {
    let case = format!("{access:?} {step:?}");
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let (stays, _) = own_connection(&mut call.remote, &call.cid).await;
    let remote = call.remote_config.clone();
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("stays-and-loses", &call.cid, revision, &endpoint);
    let mut status = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new).await;
    status.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut status, &command).await;
    target
        .allocate_when_prepared(&mut status, &command, &prepared)
        .await;
    if step == Step::Allocated {
        withdraw(&host, &remote, &stays, access).await;
        // It keeps trying to start its media; a refusal is correct.
        let _ = target.try_begin_media(&command, &prepared).await;
    } else {
        target.begin_media(&command, &prepared).await;
        if step == Step::Decoded {
            target.decode_private_audio().await;
        }
        withdraw(&host, &remote, &stays, access).await;
        if step == Step::Decoded {
            let _ = target.confirm_ready().await;
        }
    }
    let done = wait_terminal(&mut status, &command).await;
    assert_eq!(done.record_id, prepared.record_id, "{case}");
    assert_ne!(state_of(&done), "completed", "{case}");
    assert!(done.result.is_none(), "{case}");
    if step != Step::Allocated {
        let candidate = target.connection_id();
        let state = connection_state(&reader, &call.cid, &candidate).await;
        assert_ne!(state.map(|s| s.0), Some("ready".into()), "{case}");
        let mut never = target.party();
        silent(&mut call.remote, &mut never, &format!("{case}: new hears")).await;
        silent(
            &mut never,
            &mut call.remote,
            &format!("{case}: new is heard"),
        )
        .await;
        let _ = never.client.shutdown().await;
    } else {
        let _ = target.client.shutdown().await;
    }
    silent(
        &mut call.remote,
        &mut call.old,
        &format!("{case}: old hears"),
    )
    .await;
    silent(
        &mut call.old,
        &mut call.remote,
        &format!("{case}: old is heard"),
    )
    .await;
    let state = connection_state(&reader, &call.cid, REMOTE).await;
    match state {
        Some((state, _)) if access.stays_listed() => assert_eq!(state, "retired", "{case}"),
        other => assert_eq!(other, None, "{case}"),
    }
    close(host, vec![call.old.client, call.remote.client]).await;
}

macro_rules! the_person_who_stays {
    ($($name:ident: $access:ident),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            for step in [Step::Allocated, Step::Started, Step::Decoded] {
                the_person_who_stays_loses(Access::$access, step).await;
            }
        }
    )+};
}
the_person_who_stays! {
    the_other_persons_signing_key_is_revoked_at_each_step: SigningKey,
    the_other_persons_endpoint_is_revoked_at_each_step: Endpoint,
}

/// The person's credential that asked for the move runs out while the new
/// device is prepared. The move ends without the new device, whose ready
/// word comes too late, and the old device keeps the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_whose_askers_credential_runs_out_before_the_switch_never_completes() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let lifetime = Duration::from_secs(20);
    let short = host.issue_for(
        &host.owner.identity_id,
        REPLACE_OPS,
        lifetime.as_secs() as i64,
    );
    let expires = Instant::now() + lifetime + Duration::from_secs(1);
    let mut asker = Controller::resume(&host, short.token).await;
    let mut watcher = Controller::open(&host, REPLACE_OPS).await;
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let command = replace_command("asker-runs-out", &call.cid, revision, &endpoint);
    let mut target = Target::open(&new).await;
    prepare(&mut asker, &mut target, &command).await;
    assert!(
        Instant::now() < expires,
        "the preparation outlived the credential"
    );
    let (confirmed, old) = while_talking(&mut call.remote, &mut call.old, async {
        tokio::time::sleep_until(expires).await;
        target.confirm_ready().await
    })
    .await;
    eprintln!(
        "CONTRACT-OBSERVATION late ready word: {:?}",
        confirmed.as_ref().err()
    );
    assert!(confirmed.is_err(), "ready word accepted after the expiry");
    assert!(old.heard > 0, "the old device went quiet");
    let done = wait_terminal(&mut watcher, &command).await;
    eprintln!(
        "CONTRACT-OBSERVATION the move ended {} {:?}",
        state_of(&done),
        done.problem
    );
    assert_ne!(state_of(&done), "completed");
    assert!(done.result.is_none());
    let mut never = target.party();
    silent(&mut call.remote, &mut never, "the new device hears").await;
    silent(&mut never, &mut call.remote, "the new device is heard").await;
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    talking(&mut call.remote, &mut call.old, "after the expiry").await;
    let clients = vec![never.client, call.old.client, call.remote.client];
    close(host, clients).await;
}

/// A new device that names a move the server does not hold is given no
/// place. Naming the right move afterwards, the same device takes the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_device_naming_a_move_that_does_not_exist_is_given_no_place() {
    let host = start().await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let (new, endpoint) = host.device(&host.owner.identity_id, "replace-new", LISTENS);
    let command = replace_command("named-move", &call.cid, revision, &endpoint);
    let mut target = Target::open(&new).await;
    controller.http.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut controller, &command).await;
    let mut missing = prepared.clone();
    missing.record_id = Some(serde_json::from_value(json!("missing-original-root")).unwrap());
    let refused = target.allocate(&command, &missing).await;
    eprintln!(
        "CONTRACT-OBSERVATION unknown move: {:?}",
        refused.as_ref().err()
    );
    assert!(refused.is_err(), "a place for a move that does not exist");
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    target
        .allocate_when_prepared(&mut controller, &command, &prepared)
        .await;
    target.begin_media(&command, &prepared).await;
    target.decode_private_audio().await;
    let (done, _) = switch_while_talking(&mut call, &mut target, &mut controller, &command).await;
    assert_eq!(state_of(&done), "completed", "{:?}", done.problem);
    let mut new = target.party();
    talking(&mut call.remote, &mut new, "after the move").await;
    let clients = vec![new.client, call.old.client, call.remote.client];
    close(host, clients).await;
}

#[path = "replace_changes_while_preparing.rs"]
mod changes_while_preparing;
