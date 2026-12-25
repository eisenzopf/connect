use super::*;
use crate::changed_rows::Changed as _;
use crate::media_authorization::established::Key;
use crate::{EndpointDirectory, VerifiedEndpoint};
use std::{cell::Cell, sync::Arc};
use EndpointTransport::{Quic, Webrtc, Webtransport};

fn select(
    directory: &EndpointDirectory,
    original: &VerifiedEndpoint,
) -> connect_protocol::Result<Arc<VerifiedEndpoint>> {
    directory.native(
        &original.tenant,
        &original.identity,
        &original.device,
        &original.transport,
    )
}

fn refusal(result: connect_protocol::Result<Arc<VerifiedEndpoint>>) -> String {
    result
        .err()
        .expect("endpoint selection must fail closed")
        .code
}

fn verify(f: &Fixture, id: &str) {
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::VerifyEndpoint {
                operation_id: format!("verify-{id}"),
                endpoint_id: id.into(),
                expected_revision: 0,
                evidence_ref: "native-directory-fixture".into(),
            },
        )
        .unwrap();
}

#[test]
fn native_directory_is_scoped_by_exact_device_identity_tenant_and_transport() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let original = directory.verified(&f.endpoints[0]).unwrap();
    let lookup =
        |kind| directory.native(&original.tenant, &original.identity, &original.device, kind);
    assert!(Arc::ptr_eq(&lookup(&Quic).unwrap(), &original));
    assert_eq!(refusal(lookup(&EndpointTransport::Telephone)), "forbidden");
    assert_eq!(refusal(lookup(&Webrtc)), "forbidden");
    let wt = extra_endpoint_for_transport(&f, Webtransport);
    assert_eq!(refusal(lookup(&Webtransport)), "forbidden");
    verify(&f, &wt);
    assert_eq!(lookup(&Webtransport).unwrap().id, wt);
    for (tenant, actor, device) in [
        ("other", original.identity.as_str(), "device-0"),
        (original.tenant.as_str(), "other", "device-0"),
        (
            original.tenant.as_str(),
            original.identity.as_str(),
            "device-1",
        ),
    ] {
        assert_eq!(
            refusal(directory.native(tenant, actor, device, &Quic)),
            "forbidden"
        );
    }
    // Holding the primary writer cannot block the independent directory.
    let c = f.store.connection().unwrap();
    let selected = std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        let id = original.clone();
        let view = directory.clone();
        let worker = scope.spawn(move || tx.send(select(&view, &id)).unwrap());
        let answer = rx.recv_timeout(Duration::from_secs(2));
        drop(c);
        worker.join().unwrap();
        answer.unwrap().unwrap()
    });
    assert!(Arc::ptr_eq(&selected, &original));
}

#[test]
fn a_second_verification_or_revocation_cannot_temporarily_expose_a_unique_sibling() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let original = directory.verified(&f.endpoints[0]).unwrap();
    let independent = directory.verified(&f.endpoints[1]).unwrap();
    let other = extra_endpoint(&f);
    let first = || select(&directory, &original);
    let unchanged = || {
        assert!(Arc::ptr_eq(
            &independent,
            &select(&directory, &independent).unwrap()
        ))
    };
    for commit in [false, true] {
        let mut writer = f.change_fixture();
        let tx = writer.transaction().unwrap();
        tx.execute(
            "UPDATE endpoints SET verification_state='verified', verified_at=1,
             verification_evidence='fixture',revision=revision+1 WHERE id=?1",
            [&other],
        )
        .changed();
        assert!(Arc::ptr_eq(&original, &first().unwrap()));
        if !commit {
            tx.rollback().unwrap();
            drop(writer);
            assert!(Arc::ptr_eq(&original, &first().unwrap()));
            assert!(directory.verified(&other).is_none());
            continue;
        }
        tx.commit().unwrap();
        // The commit hook has run. The SQL unit still holds the writer
        // and has yet to reproject the newly verified ID.
        assert_eq!(refusal(first()), "authority-busy");
        unchanged();
        drop(writer);
    }
    let sibling = directory.verified(&other).unwrap();
    assert_eq!(refusal(first()), "conflict");
    let revoke = |id: &str| {
        let mut writer = f.change_fixture();
        let tx = writer.transaction().unwrap();
        tx.execute(
            "UPDATE endpoints SET verification_state='revoked',revision=revision+1 WHERE id=?1",
            [id],
        )
        .changed();
        tx.commit().unwrap();
        writer
    };
    let writer = revoke(&other);
    assert!(sibling.withdrawn());
    assert_eq!(refusal(first()), "conflict");
    unchanged();
    drop(writer);
    assert!(Arc::ptr_eq(&first().unwrap(), &original));
    let writer = revoke(&original.id);
    assert_eq!(refusal(first()), "not-ready");
    unchanged();
    drop(writer);
    // The revocation is final, so a repeat has nothing to wait for.
    assert_eq!(refusal(first()), "forbidden");
}

/// The directory between a commit and its refresh, as the commit hook leaves
/// it. Endpoints are journal state now, so no SQL row can open that window.
struct Unsettled<'a> {
    f: &'a Fixture,
    pending: crate::endpoint_directory::Suspended,
}

impl<'a> Unsettled<'a> {
    fn after(f: &'a Fixture, keys: impl IntoIterator<Item = Key>) -> Self {
        let mut pending = Default::default();
        f.store
            .media_authorization
            .endpoints
            .suspend(&keys.into_iter().collect(), &mut pending)
            .unwrap();
        Self { f, pending }
    }

    fn settle(self) {
        let c = self.f.store.connection().unwrap();
        let endpoints = &self.f.store.media_authorization.endpoints;
        endpoints.settle(&c, self.pending, true);
    }
}

fn entering(id: &str, owner: &VerifiedEndpoint, transport: &str) -> Key {
    let subject = json!([owner.device, owner.tenant, owner.identity]).to_string();
    Key::new(&format!("native-endpoint:{transport}"), id, Some(&subject))
}

#[test]
fn a_first_verification_that_is_not_yet_readable_answers_busy_and_then_selects() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let own = directory.verified(&f.endpoints[0]).unwrap();
    let id = extra_endpoint_for_transport(&f, Webtransport);
    let lookup = || directory.native(&own.tenant, &own.identity, &own.device, &Webtransport);
    assert_eq!(refusal(lookup()), "forbidden");
    let window = Unsettled::after(&f, [entering(&id, &own, "webtransport")]);
    assert_eq!(refusal(lookup()), "authority-busy");
    // The other transport of the same device has nothing pending.
    assert!(Arc::ptr_eq(&select(&directory, &own).unwrap(), &own));
    // Nothing was verified after all: the answer is final again.
    window.settle();
    assert_eq!(refusal(lookup()), "forbidden");
    let window = Unsettled::after(&f, [entering(&id, &own, "webtransport")]);
    assert_eq!(refusal(lookup()), "authority-busy");
    verify(&f, &id);
    assert_eq!(lookup().unwrap().id, id);
    // A ticket that a later change replaced settles nothing.
    window.settle();
    assert_eq!(lookup().unwrap().id, id);
}

#[test]
fn a_change_of_the_selected_endpoint_that_may_still_fail_answers_not_ready() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let own = directory.verified(&f.endpoints[0]).unwrap();
    let independent = directory.verified(&f.endpoints[1]).unwrap();
    let window = Unsettled::after(&f, [Key::new("endpoint", &own.id, None)]);
    assert!(own.withdrawn());
    assert_eq!(refusal(select(&directory, &own)), "not-ready");
    assert!(select(&directory, &independent).is_ok());
    // The change failed, so the endpoint is selectable again, as a new entry.
    window.settle();
    let restored = select(&directory, &own).unwrap();
    assert_eq!(restored.id, own.id);
    assert!(!restored.withdrawn() && !Arc::ptr_eq(&restored, &own));
}

#[test]
fn either_mark_of_a_changing_endpoint_alone_answers_not_ready() {
    for withdrawn in [true, false] {
        let f = Fixture::new();
        let directory = f.store.endpoint_directory().unwrap();
        let own = directory.verified(&f.endpoints[0]).unwrap();
        let independent = directory.verified(&f.endpoints[1]).unwrap();
        let endpoints = &f.store.media_authorization.endpoints;
        if withdrawn {
            endpoints.withdraw_only_for_test(&own.id);
        } else {
            endpoints.suspend_only_for_test(&own.id);
        }
        assert_eq!(own.withdrawn(), withdrawn);
        assert_eq!(directory.verified(&own.id).is_some(), withdrawn);
        assert_eq!(refusal(select(&directory, &own)), "not-ready");
        assert!(select(&directory, &independent).is_ok());
    }
}

#[test]
fn a_running_verification_is_visible_only_to_the_devices_own_person() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let own = directory.verified(&f.endpoints[0]).unwrap();
    let stranger = directory.verified(&f.endpoints[1]).unwrap();
    let id = extra_endpoint_for_transport(&f, Webtransport);
    let lookup = |tenant: &str, identity: &str| {
        refusal(directory.native(tenant, identity, &own.device, &Webtransport))
    };
    let window = Unsettled::after(&f, [entering(&id, &own, "webtransport")]);
    assert_eq!(lookup(&own.tenant, &own.identity), "authority-busy");
    assert_eq!(lookup("other", &own.identity), "forbidden");
    assert_eq!(lookup(&own.tenant, &stranger.identity), "forbidden");
    window.settle();
    // A verified endpoint with a second one pending tells a stranger no more.
    verify(&f, &id);
    let second = Unsettled::after(&f, [entering("another", &own, "webtransport")]);
    assert_eq!(lookup(&own.tenant, &own.identity), "authority-busy");
    assert_eq!(lookup("other", &own.identity), "forbidden");
    assert_eq!(lookup(&own.tenant, &stranger.identity), "forbidden");
    second.settle();
}

thread_local! {
    static COST: Cell<(u64, u64)> = const {Cell::new((0,0))};
}

fn charge(sql: &str) {
    let text = sql.trim_start();
    let trigger = text.starts_with("-- TRIGGER connect_native_endpoint_");
    let statement = text.starts_with("--") && text.contains("'native-endpoint:'");
    COST.with(|cost| {
        let (programs, bodies) = cost.get();
        cost.set((programs + u64::from(trigger), bodies + u64::from(statement)));
    });
}

#[test]
fn only_verification_executes_the_additional_profile_callback_in_provisioning() {
    let f = Fixture::new();
    let directory = f.store.endpoint_directory().unwrap();
    let original = directory.verified(&f.endpoints[0]).unwrap();
    f.store.connection().unwrap().trace(Some(charge));
    let reset = || COST.with(|cost| cost.replace((0, 0)));
    reset();
    let other = extra_endpoint(&f);
    let create = reset();
    verify(&f, &other);
    let verify = reset();
    assert_eq!(refusal(select(&directory, &original)), "conflict");
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "revoke-sibling".into(),
                endpoint_id: other,
                expected_revision: 1,
            },
        )
        .unwrap();
    let revoke = reset();
    f.store.connection().unwrap().trace(None);
    eprintln!("native endpoint (programs, statements) create={create:?} verify={verify:?} revoke={revoke:?}");
    assert_eq!((create, verify, revoke), ((1, 0), (1, 1), (1, 0)));
    assert!(Arc::ptr_eq(
        &select(&directory, &original).unwrap(),
        &original
    ));
}
