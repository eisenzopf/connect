//! Withdrawing access during and after `connection.replace`, with real
//! signed native devices and real audio. Like the other behaviour tests these
//! describe only what the people in the call can hear and read.
#![allow(clippy::unwrap_used)]

#[path = "offer_reasons.rs"]
mod offer_reasons;
#[path = "replace_busy_preparation.rs"]
mod replace_busy_preparation;
#[path = "replace_harness.rs"]
#[allow(dead_code)]
mod replace_harness;
#[path = "replace_quiet_streams.rs"]
mod replace_quiet_streams;
#[path = "replace_reserved_name.rs"]
mod replace_reserved_name;
#[path = "replace_third_person.rs"]
mod replace_third_person;
#[path = "replace_twice.rs"]
mod replace_twice;
#[path = "replace_video_call.rs"]
mod replace_video_call;
use replace_harness::*;

use connect_client::canonical::{CanonicalClient, CanonicalClientConfig, CommandScope};
use connect_protocol::provisioning::ProvisioningCommand;
use connect_protocol::transitions::TransitionCommand;
use rvoip_uctp::v2::payloads::OperationUpdated;
use std::time::Duration;
use tokio::time::Instant;

const REPLACE_OPS: &[&str] = &["connection.replace", "operation.cancel"];

/// One part of a signed device's access that an administrator can withdraw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Access {
    Credential,
    SigningKey,
    Device,
    Endpoint,
}

/// One enrolled native device and its verified endpoint.
#[derive(Clone)]
struct Device {
    config: CanonicalClientConfig,
    endpoint: String,
    /// Of the endpoint: a separate verification counts, an enrolment does not.
    revision: u64,
}

fn device(host: &Host, name: &str, operations: &[&str]) -> Device {
    let (config, endpoint) = host.device(&host.owner.identity_id, name, operations);
    Device {
        config,
        endpoint,
        revision: 1,
    }
}

/// The owner lets this person only listen and watch from now on.
async fn only_listens(host: &Host, reader: &CanonicalClientConfig, cid: &str, person: String) {
    give_role(host, reader, cid, person, "observer").await;
}

async fn give_role(
    host: &Host,
    reader: &CanonicalClientConfig,
    cid: &str,
    person: String,
    role: &str,
) {
    let key = host.issue(&host.owner.identity_id, &["session.update"]);
    connect_client::canonical::CanonicalHttpClient::open(host.http_config(&key.token))
        .await
        .unwrap()
        .session_command(connect_client::session_control::Request {
            operation_id: format!("only-{role}"),
            conversation_id: cid.to_owned(),
            session_id: SESSION.into(),
            by_participant: None,
            expected_revision: Some(topology_revision(reader, cid).await),
            action: connect_client::session_control::Action::Role {
                participant_id: person,
                role: role.into(),
            },
        })
        .await
        .unwrap();
}

/// The owner's first device, with the endpoint its own connection names.
async fn first_device(host: &Host, call: &mut Call) -> Device {
    use connect_protocol::events::SnapshotItem;
    let page = call
        .old
        .client
        .conversation_snapshot(
            &call.cid,
            serde_json::from_value(serde_json::json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    let endpoint = page
        .items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::Connection(c) if c.connection_id == OLD => Some(c.endpoint_id),
            _ => None,
        })
        .expect("the owner's own connection");
    Device {
        config: host.owner.clone(),
        endpoint,
        revision: 1,
    }
}

async fn withdraw(host: &Host, device: &Device, access: Access) {
    if access == Access::Credential {
        return host.revoke(&device.config.credential).await;
    }
    let operation_id = format!("withdraw-{access:?}-{}", device.config.device_id);
    let command = match access {
        Access::SigningKey => ProvisioningCommand::RevokeSigningKey {
            operation_id,
            key_id: device.config.signing_key_id.clone(),
            expected_revision: 0,
        },
        Access::Device => ProvisioningCommand::RevokeDevice {
            operation_id,
            device_id: device.config.device_id.clone(),
            expected_revision: 0,
        },
        _ => ProvisioningCommand::RevokeEndpoint {
            operation_id,
            endpoint_id: device.endpoint.clone(),
            expected_revision: device.revision,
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

impl Access {
    /// The snapshot keeps an ended connection as retired, but leaves it out
    /// once its device is revoked or its endpoint is no longer verified.
    fn stays_listed(self) -> bool {
        !matches!(self, Self::Device | Self::Endpoint)
    }
}

/// Wait until a reader sees that this connection has ended.
async fn ended(reader: &CanonicalClientConfig, cid: &str, connection: &str, listed: bool) {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        let state = connection_state(reader, cid, connection).await;
        match &state {
            Some((state, _)) if listed && state == "retired" => return,
            None if !listed => return,
            _ => {}
        }
        assert!(Instant::now() < until, "{connection} stayed {state:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn silent(speaker: &mut Party, listener: &mut Party, case: &str) {
    drain(listener).await;
    assert!(!hears(speaker, listener).await, "{case}");
}

async fn talking(one: &mut Party, other: &mut Party, case: &str) {
    drain(one).await;
    drain(other).await;
    assert!(
        hears(one, other).await,
        "{case}: {}→{}",
        one.connection,
        other.connection
    );
    assert!(
        hears(other, one).await,
        "{case}: {}→{}",
        other.connection,
        one.connection
    );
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

// ---------------------------------------------------------------------------
// After the move
// ---------------------------------------------------------------------------

/// The device that took over loses the call as soon as any one part of its
/// access is withdrawn. It neither hears nor is heard, and the other person
/// stays connected.
async fn moved_device_loses_the_call(access: Access) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("move-then-withdraw", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
        prepare(&mut controller, &mut target, &command).await;
        target.confirm_ready().await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed");
    let connection = target.connection_id();
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;

    withdraw(&host, &new, access).await;
    silent(
        &mut call.remote,
        &mut moved,
        "the withdrawn device still hears",
    )
    .await;
    silent(
        &mut moved,
        &mut call.remote,
        "the withdrawn device is still heard",
    )
    .await;
    ended(&reader, &call.cid, &connection, access.stays_listed()).await;
    // The old device does not get the call back either.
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
    // The other person's own signed connection still answers.
    call.remote
        .client
        .conversation_snapshot(
            &call.cid,
            serde_json::from_value(serde_json::json!({"limit":10})).unwrap(),
        )
        .await
        .unwrap();
    let _ = moved.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_loses_the_call_when_its_credential_is_revoked() {
    moved_device_loses_the_call(Access::Credential).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_loses_the_call_when_its_signing_key_is_revoked() {
    moved_device_loses_the_call(Access::SigningKey).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_loses_the_call_when_the_device_is_revoked() {
    moved_device_loses_the_call(Access::Device).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_moved_device_loses_the_call_when_its_endpoint_is_revoked() {
    moved_device_loses_the_call(Access::Endpoint).await;
}

// ---------------------------------------------------------------------------
// During the move
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    Controller,
    /// Its credential came from an enrolment, which names one endpoint.
    EnrolledController,
    Old,
    New,
    /// The other person in the call, who stays on their own device.
    Remote,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Allocated,
    Started,
    Decoded,
}

/// Withdraw one part of one device's access at one step. The move never
/// completes, the new device never hears or sends, and the old device keeps
/// the call unless the access was its own or the other person's.
async fn withdrawn_during_the_move(who: Who, access: Access, step: Step) {
    let case = format!("{who:?} {access:?} {step:?}");
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let submitter = if who == Who::EnrolledController {
        let (config, endpoint) = host.enrolled_device("replace-controller", REPLACE_OPS);
        Device {
            config,
            endpoint,
            revision: 0,
        }
    } else {
        device(&host, "replace-controller", REPLACE_OPS)
    };
    let old = first_device(&host, &mut call).await;
    // Only this person's credential is withdrawn, which names no endpoint.
    let remote = Device {
        config: call.remote_config.clone(),
        endpoint: String::new(),
        revision: 0,
    };
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("withdrawn-move", &call.cid, revision, &new.endpoint);
    // The controller is a signed device, so it has a key and an endpoint to
    // lose. Another credential of the same person reads the result.
    let mut controller = CanonicalClient::open(submitter.config.clone())
        .await
        .unwrap();
    let mut status = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    controller.transition(command.clone()).await.unwrap();
    let prepared = wait_preparing(&mut status, &command).await;
    let subject = match who {
        Who::Controller | Who::EnrolledController => &submitter,
        Who::Old => &old,
        Who::New => &new,
        Who::Remote => &remote,
    };
    target
        .allocate_when_prepared(&mut status, &command, &prepared)
        .await;
    if step == Step::Allocated {
        withdraw(&host, subject, access).await;
        // It keeps trying to start its media; a refusal is correct.
        let _ = target.try_begin_media(&command, &prepared).await;
    } else {
        target.begin_media(&command, &prepared).await;
        if step == Step::Decoded {
            target.decode_private_audio().await;
        }
        withdraw(&host, subject, access).await;
        if step == Step::Decoded {
            // Readiness is the last thing the cut waits for.
            let _ = target.confirm_ready().await;
        }
    }
    let done = wait_terminal(&mut status, &command).await;
    assert_eq!(done.record_id, prepared.record_id, "{case}");
    assert_ne!(state_of(&done), "completed", "{case}");
    assert!(done.result.is_none(), "{case}");
    if who != Who::Remote {
        assert_eq!(
            connection_state(&reader, &call.cid, REMOTE).await,
            Some(("ready".into(), 1)),
            "{case}"
        );
    }
    if step != Step::Allocated {
        let candidate = target.connection_id();
        assert_ne!(
            connection_state(&reader, &call.cid, &candidate)
                .await
                .map(|s| s.0),
            Some("ready".into()),
            "{case}"
        );
        let mut never = target.party();
        silent(
            &mut call.remote,
            &mut never,
            &format!("{case}: the new device hears"),
        )
        .await;
        silent(
            &mut never,
            &mut call.remote,
            &format!("{case}: the new device is heard"),
        )
        .await;
        let _ = never.client.shutdown().await;
    } else {
        let _ = target.client.shutdown().await;
    }
    if matches!(who, Who::Old | Who::Remote) {
        let gone = if who == Who::Old { OLD } else { REMOTE };
        ended(&reader, &call.cid, gone, access.stays_listed()).await;
        silent(&mut call.remote, &mut call.old, &case).await;
        silent(&mut call.old, &mut call.remote, &case).await;
    } else {
        assert_eq!(
            topology_revision(&reader, &call.cid).await,
            revision,
            "{case}"
        );
        assert_eq!(
            connection_state(&reader, &call.cid, OLD).await,
            Some(("ready".into(), 1)),
            "{case}"
        );
        talking(&mut call.remote, &mut call.old, &case).await;
    }
    let _ = controller.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}

async fn at_each_step(who: Who, access: Access) {
    for step in [Step::Allocated, Step::Started, Step::Decoded] {
        withdrawn_during_the_move(who, access, step).await;
    }
}

macro_rules! during_the_move {
    ($($name:ident: $who:ident $access:ident),+ $(,)?) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            at_each_step(Who::$who, Access::$access).await;
        }
    )+};
}
during_the_move! {
    the_controllers_credential_is_revoked_at_each_step: Controller Credential,
    the_controllers_signing_key_is_revoked_at_each_step: Controller SigningKey,
    the_enrolled_controllers_endpoint_is_revoked_at_each_step: EnrolledController Endpoint,
    the_old_devices_credential_is_revoked_at_each_step: Old Credential,
    the_old_devices_signing_key_is_revoked_at_each_step: Old SigningKey,
    the_old_devices_endpoint_is_revoked_at_each_step: Old Endpoint,
    the_new_devices_credential_is_revoked_at_each_step: New Credential,
    the_new_devices_signing_key_is_revoked_at_each_step: New SigningKey,
    the_new_devices_endpoint_is_revoked_at_each_step: New Endpoint,
    the_other_persons_credential_is_revoked_at_each_step: Remote Credential,
}

/// An ordinary credential is tied to no endpoint. Revoking the endpoint of the
/// device that asked for the move leaves the move alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_completes_when_an_ordinary_controllers_endpoint_is_revoked() {
    for step in [Step::Allocated, Step::Started, Step::Decoded] {
        let host = Host::start("EdDSA").await;
        let mut call = establish_call(&host).await;
        let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
        let new = device(&host, "replace-new", &["stream.subscribe"]);
        let submitter = device(&host, "replace-controller", REPLACE_OPS);
        let revision = topology_revision(&reader, &call.cid).await;
        let command = replace_command("ordinary-move", &call.cid, revision, &new.endpoint);
        let mut controller = CanonicalClient::open(submitter.config.clone())
            .await
            .unwrap();
        let mut status = Controller::open(&host, REPLACE_OPS).await;
        let mut target = Target::open(&new.config).await;
        controller.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut status, &command).await;
        let (done, _) = while_talking(&mut call.remote, &mut call.old, async {
            target
                .allocate_when_prepared(&mut status, &command, &prepared)
                .await;
            if step == Step::Allocated {
                withdraw(&host, &submitter, Access::Endpoint).await;
            }
            target.begin_media(&command, &prepared).await;
            if step == Step::Started {
                withdraw(&host, &submitter, Access::Endpoint).await;
            }
            target.decode_private_audio().await;
            if step == Step::Decoded {
                withdraw(&host, &submitter, Access::Endpoint).await;
            }
            target.confirm_ready().await.unwrap();
            wait_terminal(&mut status, &command).await
        })
        .await;
        assert_eq!(state_of(&done), "completed", "{step:?}");
        let mut moved = target.party();
        talking(&mut call.remote, &mut moved, &format!("{step:?}")).await;
        let _ = controller.shutdown().await;
        let _ = moved.client.shutdown().await;
        let _ = call.old.client.shutdown().await;
        let _ = call.remote.client.shutdown().await;
        host.finish().await;
    }
}

/// A short credential of the new device runs out after it decoded audio and
/// before it says it is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_credential_that_expires_in_the_last_step_never_takes_the_call() {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let revision = topology_revision(&reader, &call.cid).await;
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let lifetime = Duration::from_secs(15);
    let (config, endpoint) = host.device_for(
        &host.owner.identity_id,
        "replace-short",
        &["stream.subscribe"],
        lifetime.as_secs() as i64,
    );
    let expires = Instant::now() + lifetime + Duration::from_secs(1);
    let command = replace_command("expires-last", &call.cid, revision, &endpoint);
    let mut target = Target::open(&config).await;
    prepare(&mut controller, &mut target, &command).await;
    assert!(
        Instant::now() < expires,
        "the preparation outlived the credential"
    );
    let (confirmed, _) = while_talking(&mut call.remote, &mut call.old, async {
        tokio::time::sleep_until(expires).await;
        target.confirm_ready().await
    })
    .await;
    assert!(confirmed.is_err(), "readiness from an expired credential");
    let done = wait_terminal(&mut controller, &command).await;
    assert_ne!(state_of(&done), "completed");
    assert!(done.result.is_none());
    let mut never = target.party();
    silent(&mut call.remote, &mut never, "the expired device hears").await;
    silent(&mut never, &mut call.remote, "the expired device is heard").await;
    assert_eq!(
        connection_state(&reader, &call.cid, OLD).await,
        Some(("ready".into(), 1))
    );
    talking(&mut call.remote, &mut call.old, "after the expiry").await;
    let _ = never.client.shutdown().await;
    let _ = call.old.client.shutdown().await;
    let _ = call.remote.client.shutdown().await;
    host.finish().await;
}
