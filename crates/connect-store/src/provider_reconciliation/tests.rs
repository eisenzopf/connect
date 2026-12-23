#![allow(clippy::unwrap_used)]
use super::*;
use crate::provider_dispatch::tests::Fixture;
use connect_connector_api::{
    lifecycle::{Apply, MessageReceipt, MessageState, Observation, State, Verification},
    manifest::{ConnectorOperation, Manifest},
    TELNYX, VAPI,
};
fn fixture() -> (Fixture, ProviderJob) {
    attempted(Fixture::new())
}
fn attempted(f: Fixture) -> (Fixture, ProviderJob) {
    let mut manifest = Manifest::messaging(VAPI);
    manifest
        .operations
        .insert(ConnectorOperation::MessageStatus);
    f.store
        .register_connector_manifest(VAPI, &manifest)
        .unwrap();
    let job = f.claim();
    let role = f.store.acquire_provider_worker().unwrap();
    let permit = f.admit(&role, &job).unwrap();
    permit.admit_effect().unwrap();
    drop(permit);
    drop(role);
    f.store
        .finish_provider_job(&job, "uncertain", None, None)
        .unwrap();
    (f, job)
}
fn admit(f: &Fixture, job: &ProviderJob) -> Result<ProviderReconciliation> {
    f.store.admit_provider_reconciliation(
        &job.id,
        "vapi",
        &AuthorityWait::new(Duration::from_secs(1)),
    )
}
#[test]
fn reconciliation_is_read_only_exact_current_and_cannot_be_forwarded_into_creation() {
    let (f, job) = fixture();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let read = admit(&f, &job).unwrap();
    assert_eq!(read.job.id, job.id);
    assert!(read.permit.check().is_ok());
    assert_eq!(
        read.permit.clone().admit_effect(),
        Err(connect_connector_api::Failure::Rejected)
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(
        f.store
            .admit_provider_reconciliation(
                &job.id,
                "unrelated",
                &AuthorityWait::new(Duration::from_millis(10))
            )
            .err()
            .unwrap()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn observation_requires_registered_status_capability_existing_effect_and_runtime_owner() {
    for mode in ["missing", "undeclared", "sending", "administration"] {
        let f = Fixture::new();
        if mode != "missing" {
            let mut manifest = Manifest::messaging(VAPI);
            if mode != "undeclared" {
                manifest
                    .operations
                    .insert(ConnectorOperation::MessageStatus);
            }
            f.store
                .register_connector_manifest(VAPI, &manifest)
                .unwrap();
        }
        let job = f.claim();
        if mode != "sending" {
            f.store
                .finish_provider_job(&job, "uncertain", None, None)
                .unwrap();
        }
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let code = if mode == "administration" {
            let admin =
                Store::open_administration(f.store.path(), connect_protocol::Limits::default())
                    .unwrap();
            admin
                .admit_provider_reconciliation(
                    &job.id,
                    "vapi",
                    &AuthorityWait::new(Duration::from_millis(10)),
                )
                .err()
                .unwrap()
                .code
        } else {
            admit(&f, &job).err().unwrap().code
        };
        assert_eq!(
            code,
            match mode {
                "missing" | "undeclared" => "unsupported-connector-operation",
                "sending" => "conflict",
                _ => "forbidden",
            }
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}
#[test]
fn status_custody_blocks_actual_source_retirement_until_transport_releases_it() {
    let (f, job) = fixture();
    let custody = admit(&f, &job).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let actor = f.store.revalidate(&f.admin).unwrap();
    assert_eq!(
        f.store.revoke(&actor, &f.key).unwrap_err().code,
        "authority-busy"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(custody);
    f.store.revoke(&actor, &f.key).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(admit(&f, &job).err().unwrap().code, "unauthorized");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}
#[test]
fn status_transport_retains_retired_runtime_kernel_ownership_until_cleanup() {
    let (f, job) = fixture();
    let custody = admit(&f, &job).unwrap();
    let path = f.store.path().to_path_buf();
    let ended = custody.permit.ended();
    assert!(!ended.is_cancelled());
    f.store.require_runtime_owner().unwrap().retire();
    assert!(ended.is_cancelled());
    assert!(custody.permit.check().is_err());
    let directory = f.dir;
    drop(f.store);
    assert_eq!(
        InstallationOwnership::acquire(&path).unwrap_err().code,
        "installation-busy"
    );
    drop(custody);
    let fresh = InstallationOwnership::acquire(&path).unwrap();
    drop(fresh);
    drop(directory);
}
#[test]
fn status_deadline_uses_original_source_credential_expiry_without_changing_the_attempt() {
    let mut f = Fixture::new();
    f.expire_sender_after(3);
    let (f, job) = attempted(f);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let read = admit(&f, &job).unwrap();
    assert!(
        read.permit
            .deadline()
            .saturating_duration_since(Instant::now())
            <= Duration::from_secs(3)
    );
    std::thread::sleep(
        read.permit
            .deadline()
            .saturating_duration_since(Instant::now())
            + Duration::from_millis(10),
    );
    assert!(read.permit.check().is_err());
    drop(read);
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(f.state(&job.id), "uncertain");
}
#[test]
fn status_deadline_also_ends_with_the_route_credential() {
    let (f, job) = attempted(Fixture::with_route_credential_lasting(3));
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let read = admit(&f, &job).unwrap();
    let left = read
        .permit
        .deadline()
        .saturating_duration_since(Instant::now());
    assert!(left <= Duration::from_secs(3));
    std::thread::sleep(left + Duration::from_millis(10));
    assert!(read.permit.check().is_err());
    drop(read);
    assert_eq!(admit(&f, &job).err().unwrap().code, "unauthorized");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(f.state(&job.id), "uncertain");
}
#[test]
fn a_disabled_route_or_revoked_route_credential_refuses_a_status_check() {
    let (f, job) = fixture();
    let mut route = job.route.clone();
    route.enabled = false;
    f.store.configure_route(&f.admin, &route).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(admit(&f, &job).err().unwrap().code, "forbidden");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    route.enabled = true;
    f.store.configure_route(&f.admin, &route).unwrap();
    drop(admit(&f, &job).unwrap());

    let actor = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&actor, &route.credential_id).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(admit(&f, &job).err().unwrap().code, "unauthorized");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    assert_eq!(f.state(&job.id), "uncertain");
}
#[test]
fn another_connector_contract_neither_grants_nor_selects_a_status_check() {
    // Telnyx may read status. Vapi is absent, or present without that right.
    for vapi_registered in [false, true] {
        let f = Fixture::new();
        let mut other = Manifest::messaging(TELNYX);
        other.operations.insert(ConnectorOperation::MessageStatus);
        f.store.register_connector_manifest(TELNYX, &other).unwrap();
        if vapi_registered {
            f.store
                .register_connector_manifest(VAPI, &Manifest::messaging(VAPI))
                .unwrap();
        }
        let job = f.claim();
        f.store
            .finish_provider_job(&job, "uncertain", None, None)
            .unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        assert_eq!(
            admit(&f, &job).err().unwrap().code,
            "unsupported-connector-operation"
        );
        assert_eq!(
            f.store
                .admit_provider_reconciliation(
                    &job.id,
                    "telnyx",
                    &AuthorityWait::new(Duration::from_secs(1)),
                )
                .err()
                .unwrap()
                .code,
            "forbidden"
        );
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}
#[test]
fn a_status_answer_must_name_the_recorded_provider_reference() {
    let (f, job) = fixture();
    let answer = |event: &str, external: Option<&str>, state| MessageReceipt {
        observation: Observation {
            mutation_id: job.id.clone(),
            external_id: external.map(str::to_owned),
            event_id: event.into(),
            state: State::Message(state),
            verification: Verification::Reconciliation,
        },
        reply: None,
        reply_sources: vec![],
    };
    let apply = |receipt| f.store.apply_connector_receipt("vapi", &receipt);
    apply(answer("found", Some("sent"), MessageState::Delivered)).unwrap();
    assert_eq!(f.state(&job.id), "delivered");
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    for state in [MessageState::Failed, MessageState::Uncertain] {
        assert_eq!(
            apply(answer("unnamed", None, state)).unwrap_err().code,
            "conflict"
        );
    }
    assert_eq!(f.state(&job.id), "delivered");
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    // The same provider may still correct its own recorded effect.
    assert_eq!(
        apply(answer("corrected", Some("sent"), MessageState::Failed)).unwrap(),
        Apply::Applied
    );
    assert_eq!(f.state(&job.id), "failed");
}
