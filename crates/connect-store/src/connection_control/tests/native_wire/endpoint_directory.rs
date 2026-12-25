use super::*;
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
    assert_eq!(refusal(lookup(&Webrtc)), "not-ready");
    let wt = extra_endpoint_for_transport(&f, Webtransport);
    assert_eq!(refusal(lookup(&Webtransport)), "not-ready");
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
            "not-ready"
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
    let change = |command| f.store.execute_provisioning(&f.admin, command);
    let revoke = |id: &str| {
        change(ProvisioningCommand::RevokeEndpoint {
            operation_id: format!("revoke-{id}"),
            endpoint_id: id.into(),
            expected_revision: 1,
        })
    };
    // Neither change is visible when it cannot be recorded.
    let outage = |sql: &str| f.store.connection().unwrap().execute_batch(sql).unwrap();
    outage(
        "CREATE TRIGGER fixture_endpoint_outage BEFORE INSERT ON durable_journal_facts
         BEGIN SELECT RAISE(ABORT,'controlled outage'); END;",
    );
    let refused = change(ProvisioningCommand::VerifyEndpoint {
        operation_id: "refused-verification".into(),
        endpoint_id: other.clone(),
        expected_revision: 0,
        evidence_ref: "native-directory-fixture".into(),
    });
    assert!(refused.is_err());
    assert!(revoke(&original.id).is_err());
    outage("DROP TRIGGER fixture_endpoint_outage");
    assert!(Arc::ptr_eq(&original, &first().unwrap()));
    assert!(directory.verified(&other).is_none());
    // A reader running through each change sees the one endpoint, the
    // pending or completed ambiguity, or nothing after a revocation. It never
    // sees the sibling as the only choice.
    let watched = |run: &dyn Fn(), allowed: &[&str]| {
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            let (started, ready) = std::sync::mpsc::channel();
            let (directory, original, done) = (&directory, &original, &done);
            let reader = scope.spawn(move || {
                let mut last = false;
                loop {
                    match select(directory, original) {
                        Ok(found) => assert!(Arc::ptr_eq(&found, original)),
                        Err(error) => assert!(allowed.contains(&&*error.code), "{}", error.code),
                    }
                    let _ = started.send(());
                    if last {
                        break;
                    }
                    last = done.load(std::sync::atomic::Ordering::Acquire);
                }
            });
            ready.recv().unwrap();
            run();
            done.store(true, std::sync::atomic::Ordering::Release);
            reader.join().unwrap();
        });
        unchanged();
    };
    watched(&|| verify(&f, &other), &["authority-busy", "conflict"]);
    let sibling = directory.verified(&other).unwrap();
    assert_eq!(refusal(first()), "conflict");
    watched(&|| drop(revoke(&other).unwrap()), &["conflict"]);
    assert!(sibling.withdrawn());
    assert!(Arc::ptr_eq(&first().unwrap(), &original));
    watched(&|| drop(revoke(&original.id).unwrap()), &["not-ready"]);
    assert_eq!(refusal(first()), "not-ready");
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
fn provisioning_an_endpoint_runs_no_endpoint_trigger() {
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
    assert_eq!((create, verify, revoke), ((0, 0), (0, 0), (0, 0)));
    assert!(Arc::ptr_eq(
        &select(&directory, &original).unwrap(),
        &original
    ));
}
