//! A browser's offer after it was answered and before its media confirms.
//! The signaling handler has gone, so the Session owner must notice every
//! later withdrawal by itself. Synthetic SDP is not media evidence.
use super::*;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait, PeerCommand};
use connect_protocol::native_streams::{Command, Intent};
use std::time::{Duration, Instant};

struct Answered {
    f: Fixture,
    writer: Arc<durable::Durable>,
    endpoint: String,
    request: PeerAuthorityRequest,
    lease: crate::SessionOfferLease,
}

fn wait() -> AuthorityWait {
    AuthorityWait::new(Duration::from_secs(1))
}

async fn answered() -> Answered {
    answered_for(600, 30).await.unwrap()
}

/// `admitted` and `offered` are the seconds left to the admission and offer.
async fn answered_for(admitted: i64, offered: i64) -> crate::Result<Answered> {
    let f = Fixture::new();
    let writer = open(&f);
    let endpoint = extra_endpoint_for_transport(&f, EndpointTransport::Webrtc);
    verify_web_rtc(&f, &endpoint);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let owner = f.durable_principal(&writer, 0).await;
    f.store
        .record_identity_durable_keys(&identity, owner.tenant().get(), owner.get())
        .unwrap();
    let request = web_rtc_request(&f);
    let mut proof = f.admit(&request);
    proof.limit_expiry(crate::now() + admitted).unwrap();
    let plan = f.store.plan_session_offer(&f.keys[0], &proof).unwrap();
    let (handle, effect) = issue_for(&writer, owner, &plan, false, offered)
        .await
        .unwrap()
        .value;
    let signal = writer.claim_offer(&handle, effect).unwrap();
    let lease = f.store.session_offer_lease(&plan, &proof, signal)?;
    drop(proof);
    assert_eq!(
        plan.view().endpoint_transport,
        EndpointTransport::Webrtc,
        "the Session owner took a browser offer"
    );
    Ok(Answered {
        f,
        writer,
        endpoint,
        request,
        lease,
    })
}

impl Answered {
    fn resume(&self, wait: &AuthorityWait) -> crate::Result<crate::NativeMediaRead> {
        self.f
            .store
            .resume_session_offer(&self.f.keys[0], &self.lease, wait)
    }
    fn conversation(&self) -> [AuthorityScope; 1] {
        [AuthorityScope::conversation(&self.f.cid, AuthorityMode::Write).unwrap()]
    }
    fn facts(&self) -> u64 {
        self.f.count("durable_journal_facts")
    }
}

#[tokio::test]
async fn the_same_answered_offer_resumes_without_another_effect_or_an_idle_reader() {
    let a = answered().await;
    let (store, facts) = (&a.f.store, a.facts());
    drop(store.try_acquire_authority(&a.conversation()).unwrap());
    // The command SQL lane is busy throughout and is never needed.
    let sql = store.connection().unwrap();
    for _ in 0..4 {
        let read = a.resume(&wait()).unwrap();
        assert!(read.current() && read.session_activation_for(a.lease.origin()));
        assert_eq!(
            read.target().runtime_connection_id,
            a.lease.origin().runtime_connection_id()
        );
        assert_eq!(read.target().connection.state, "preparing");
        assert!(store.try_acquire_authority(&a.conversation()).is_err());
        drop(read);
        drop(store.try_acquire_authority(&a.conversation()).unwrap());
    }
    drop(sql);
    assert_eq!(a.facts(), facts);
}

#[tokio::test]
async fn a_current_writer_and_a_cancelled_caller_only_postpone_the_answered_offer() {
    let a = answered().await;
    let writer = a.f.store.try_acquire_authority(&a.conversation()).unwrap();
    let short = AuthorityWait::new(Duration::from_millis(20));
    let refused = a.resume(&short).err().unwrap();
    assert_eq!(refused.code, "authority-busy");
    let cancelled = wait();
    cancelled.cancel();
    assert_eq!(a.resume(&cancelled).err().unwrap().code, "cancelled");
    drop(writer);
    assert!(a.lease.current());
    a.resume(&wait()).unwrap();
}

#[tokio::test]
async fn every_withdrawal_ends_the_answered_offer() {
    for kind in ["credential", "key", "device", "endpoint", "member", "offer"] {
        let a = answered().await;
        drop(a.resume(&wait()).unwrap());
        let withdraw = match kind {
            "credential" => ProvisioningCommand::RevokeCredential {
                operation_id: "withdraw".into(),
                credential_id: a.f.keys[0].clone(),
            },
            "key" => ProvisioningCommand::RevokeSigningKey {
                operation_id: "withdraw".into(),
                key_id: "native-key-0".into(),
                expected_revision: 0,
            },
            "device" => ProvisioningCommand::RevokeDevice {
                operation_id: "withdraw".into(),
                device_id: "device-0".into(),
                expected_revision: 0,
            },
            _ => ProvisioningCommand::RevokeEndpoint {
                operation_id: "withdraw".into(),
                endpoint_id: a.endpoint.clone(),
                expected_revision: 1,
            },
        };
        match kind {
            "member" => a.f.leave_session(0),
            "offer" => a.lease.retire(),
            _ => {
                a.f.store
                    .execute_provisioning(&a.f.admin, withdraw)
                    .unwrap();
            }
        }
        assert!(!a.lease.current(), "{kind}");
        assert_eq!(a.resume(&wait()).err().unwrap().code, "forbidden", "{kind}");
        assert!(
            a.f.store
                .try_native_media_read(a.lease.origin(), None)
                .is_err(),
            "{kind}"
        );
    }
}

#[tokio::test]
async fn an_answered_offer_never_outlives_the_admission_it_came_from() {
    let longer = answered_for(6, 30).await.err().unwrap();
    assert_eq!(longer.code, "forbidden");
    let a = answered_for(8, 6).await.unwrap();
    let expires = a.lease.expires_at();
    assert!(expires <= crate::now() + 6);
    drop(a.resume(&wait()).unwrap());
    // A longer wait does not buy more time than the admission had.
    let writer = a.f.store.try_acquire_authority(&a.conversation()).unwrap();
    let started = Instant::now();
    while crate::now() < expires {
        assert!(a
            .resume(&AuthorityWait::new(Duration::from_millis(200)))
            .is_err());
    }
    drop(writer);
    assert!(started.elapsed() < Duration::from_secs(8));
    assert!(!a.lease.current());
    assert_eq!(a.resume(&wait()).err().unwrap().code, "forbidden");
}

#[tokio::test]
async fn a_repeated_browser_offer_must_carry_the_same_sdp_and_credential() {
    let a = answered().await;
    let store = &a.f.store;
    let proof = a.f.admit(&a.request);
    a.lease.check_replay(store, &a.f.keys[0], &proof).unwrap();
    let foreign = a.lease.check_replay(store, &a.f.keys[1], &proof);
    assert_eq!(foreign.unwrap_err().code, "forbidden");
    drop(proof);
    let mut changed = a.request.clone();
    let PeerCommand::NativeConnectionOffer(intent) = &mut changed.command else {
        panic!()
    };
    intent.offer["substrate_setup"]["sdp"] =
        serde_json::json!("v=0\r\ns=changed-under-original-id\r\n");
    let proof = a.f.admit(&changed);
    let other = a.lease.check_replay(store, &a.f.keys[0], &proof);
    assert_eq!(other.unwrap_err().code, "conflict");
}

/// A browser's commands need the confirmed connection, for as long as it is
/// current and from the device that opened it.
#[tokio::test]
async fn a_browser_commands_only_its_own_confirmed_and_current_connection() {
    let a = answered().await;
    let command = |request: &PeerAuthorityRequest, connection: &str| {
        let mut request = request.clone();
        request.command = PeerCommand::NativeStream(Intent {
            command: Command::Update,
            operation_id: format!("mute-{connection}"),
            conversation_id: a.f.cid.clone(),
            session_id: "session".into(),
            connection_id: connection.into(),
            expected_revision: Some(1),
            by_participant: None,
            payload: serde_json::json!({"action":"mute","streams":["audio"]}),
        });
        request
    };
    let granted = |request: &PeerAuthorityRequest| {
        a.f.store
            .admit_session_control_peer(request, &wait(), None)
            .is_ok_and(|grant| grant.is_some())
    };
    let pending = command(&a.request, a.lease.origin().connection_id());
    assert!(!granted(&pending), "answered, but not confirmed");

    a.lease.retire();
    let mut offer = a.f.enrolled_request(0, "confirmed");
    as_web_rtc(&mut offer);
    let principal = a.f.durable_principal(&a.writer, 0).await;
    let lease = role_wake::activate_request(&a.f, &a.writer, principal, 0, &offer).await;
    let ready = command(&offer, lease.origin().connection_id());
    assert!(granted(&ready));
    let mut foreign = ready.clone();
    foreign.device.id = "device-1".into();
    assert!(!granted(&foreign), "another device");
    lease.retire();
    assert!(!granted(&ready), "ended");
}
