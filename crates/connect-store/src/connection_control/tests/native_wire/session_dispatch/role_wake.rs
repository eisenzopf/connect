//! A role change keeps the signed endpoint attached but cannot resurrect
//! an old packet grant. The passive subscriber still needs a real source.
use super::*;
use std::time::Duration;
use tokio::time::timeout;

async fn activate(
    f: &Fixture,
    writer: &durable::Durable,
    principal: durable::PrincipalKey,
    idx: usize,
) -> crate::SessionOfferLease {
    activate_signed(f, writer, principal, idx).await.0
}

pub(super) async fn activate_signed(
    f: &Fixture,
    writer: &durable::Durable,
    principal: durable::PrincipalKey,
    idx: usize,
) -> (crate::SessionOfferLease, crate::PeerAuthorityRequest) {
    f.bind_principal(principal, idx);
    let request = f.native_request_for(idx, 600, &format!("active-{idx}"));
    let lease = activate_request(f, writer, principal, idx, &request).await;
    (lease, request)
}

/// Sign the connection's offer with exactly these streams.
pub(super) async fn activate_offering(
    f: &Fixture,
    writer: &durable::Durable,
    principal: durable::PrincipalKey,
    idx: usize,
    streams: Vec<serde_json::Value>,
) -> (crate::SessionOfferLease, crate::PeerAuthorityRequest) {
    f.bind_principal(principal, idx);
    let mut request = f.native_request_for(idx, 600, &format!("active-{idx}"));
    let crate::PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
        unreachable!()
    };
    offer.offer["streams_offered"] = streams.into();
    let lease = activate_request(f, writer, principal, idx, &request).await;
    (lease, request)
}

impl Fixture {
    pub(super) fn bind_principal(&self, principal: durable::PrincipalKey, idx: usize) {
        let identity = self.store.revalidate(&self.keys[idx]).unwrap().identity_id;
        self.store
            .record_identity_durable_keys(&identity, principal.tenant().get(), principal.get())
            .unwrap();
    }

    pub(in crate::connection_control::tests) async fn signed_consultation_offer(
        &self,
        idx: usize,
        request: &crate::PeerAuthorityRequest,
    ) -> crate::SessionOfferLease {
        let writer = self.store.test_writer().unwrap();
        let principal = self.durable_principal(&writer, idx).await;
        activate_request(self, &writer, principal, idx, request).await
    }

    /// A publisher may already have an enrolled peer key after a prior offer.
    pub(in crate::connection_control::tests) async fn activate_enrolled(
        &self,
        writer: &durable::Durable,
        principal: durable::PrincipalKey,
        idx: usize,
        slot: &str,
    ) -> crate::SessionOfferLease {
        self.bind_principal(principal, idx);
        let request = self.enrolled_request(idx, slot);
        activate_request(self, writer, principal, idx, &request).await
    }
}

pub(super) async fn activate_request(
    f: &Fixture,
    writer: &durable::Durable,
    principal: durable::PrincipalKey,
    idx: usize,
    request: &crate::PeerAuthorityRequest,
) -> crate::SessionOfferLease {
    activate_with(f, writer, principal, idx, request, None).await
}

/// Publish readiness together with the streams that were negotiated.
pub(super) async fn activate_with(
    f: &Fixture,
    writer: &durable::Durable,
    principal: durable::PrincipalKey,
    idx: usize,
    request: &crate::PeerAuthorityRequest,
    bindings: Option<&[connect_protocol::native_streams::CodecBinding]>,
) -> crate::SessionOfferLease {
    let proof = f
        .store
        .admit_session_offer_peer(request, &crate::AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    let plan = f.store.plan_session_offer(&f.keys[idx], &proof).unwrap();
    let (handle, key) = issue(writer, principal, &plan, false).await;
    let signal = writer.claim_offer(&handle, key).unwrap();
    let lease = f.store.session_offer_lease(&plan, &proof, signal).unwrap();
    // The private preparation includes the actual mute step before readiness.
    let mut readiness = serde_json::json!({
        "streams":["audio"], "participant_revision":1, "stream_revision":1,
    });
    if let Some(parent) = plan.view().private_consultation.as_deref() {
        readiness["stream_revision"] = 2.into();
        readiness["private_consultation"] = serde_json::json!({
            "profile":"connect-private-audio-v1", "operation_record_id":parent,
            "prepared_muted":true,
        });
    }
    let payload = serde_json::to_vec(&readiness).unwrap();
    let result = writer
        .write_retained(move |tx| {
            tx.settle_effect(key, durable::Settlement::Confirmed, None)?;
            tx.finish_kept(&handle, durable::Outcome::Succeeded(Some(&payload)))
        })
        .await
        .unwrap()
        .value;
    lease.publish_ready_with(&result, bindings).unwrap();
    lease
}

async fn pair(f: &Fixture, writer: &Arc<durable::Durable>) -> [crate::SessionOfferLease; 2] {
    f.store.bind_session_writer(writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let (host, guest) = (
        f.durable_principal(&writer, 0).await,
        f.durable_principal(&writer, 1).await,
    );
    [
        activate(f, writer, host, 0).await,
        activate(f, writer, guest, 1).await,
    ]
}

#[tokio::test]
async fn role_wake_invalidates_old_packets_but_the_new_observer_can_receive() {
    let mut f = Fixture::new();
    for actor in 0..2 {
        // Receiving requires an explicit stream subscription grant on
        // that original. The default voice-only fixture has no such grant.
        let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        f.keys[actor] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let [host, guest] = pair(&f, &writer).await;
    let publisher = host.origin();
    let listener = guest.origin();
    let read = f.store.try_native_media_read(listener, None).unwrap();
    let rev = read.target().session.session.topology_revision;
    drop(read);
    let bind = |from, to| {
        f.store
            .try_install_native_established_media(to, Some(from), |_| Ok(()))
            .unwrap()
    };
    let original = bind(listener.as_ref(), publisher.as_ref());
    assert!(original.admit().is_ok());
    let old = original.packet_epoch();
    let (_, unrelated) = publisher.session_offer_lifetime().unwrap();
    let (_, unpolled) = listener.session_offer_lifetime().unwrap();
    role(&f, rev, "observer");
    timeout(Duration::from_secs(1), unpolled).await.unwrap();
    assert!(guest.current() && host.current());
    assert!(!old.current());
    let (_, next) = listener.session_offer_lifetime().unwrap();
    tokio::pin!(next);
    tokio::select! {biased;
        _=unrelated=>panic!("the sender retained the same role"),
        _=&mut next=>panic!("the replacement role has not changed"),
        _=tokio::task::yield_now()=>{}
    }
    let outgoing = bind(listener.as_ref(), publisher.as_ref());
    let incoming = bind(publisher.as_ref(), listener.as_ref());
    assert!(outgoing.admit().is_err());
    assert!(incoming.admit().is_ok());
    assert!(incoming.packet_epoch().current());
    {
        let _held = f.store.connection().unwrap();
        let current = f
            .store
            .try_session_role_media_read(
                std::slice::from_ref(listener),
                &[],
                &f.cid,
                "session",
                listener.participant_id(),
                listener.membership_epoch(),
            )
            .unwrap();
        assert!(current.current());
        assert_eq!(
            current
                .native(listener.runtime_connection_id())
                .unwrap()
                .target()
                .presence_role,
            "observer"
        );
        assert_eq!(
            f.store
                .try_native_session_role_hint(listener)
                .unwrap()
                .as_deref(),
            Some("observer")
        );
    }
    role(&f, rev + 1, "speaker");
    timeout(Duration::from_secs(1), next).await.unwrap();
    assert!(
        !old.current() && !outgoing.packet_epoch().current() && !incoming.packet_epoch().current()
    );
    assert!(bind(listener.as_ref(), publisher.as_ref()).admit().is_ok());
    assert!(host.current() && guest.current());
}

#[tokio::test]
async fn role_projection_requires_the_exact_current_roster_with_the_sql_lane_occupied() {
    let f = Fixture::new();
    let writer = open(&f);
    let [host, guest] = pair(&f, &writer).await;
    let source = guest.origin();
    let epoch = source.membership_epoch();
    let read = |sources: &[Arc<crate::NativeMediaOrigin>], epoch| {
        f.store.try_session_role_media_read(
            sources,
            &[],
            &f.cid,
            "session",
            source.participant_id(),
            epoch,
        )
    };
    let one = std::slice::from_ref(source);
    let _held = f.store.connection().unwrap();
    assert!(read(&[], epoch).is_err());
    assert!(read(one, epoch + 1).is_err());
    assert!(read(&[source.clone(), source.clone()], epoch).is_err());
    assert!(read(std::slice::from_ref(host.origin()), epoch).is_err());
    let before = read(one, epoch).unwrap();
    assert!(before.current());
    host.retire();
    assert!(!before.current());
    drop(before);
    let next = read(one, epoch).unwrap();
    assert!(next.current());
    guest.retire();
    assert!(!next.current());
    drop(next);
    assert!(read(one, epoch).is_err());
}

mod same_member;
