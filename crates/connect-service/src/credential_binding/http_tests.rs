//! Canonical HTTP admission and delivery must each observe current authority.
#![allow(clippy::unwrap_used)]

use super::*;
use crate::{Service, StoreValidator};
use connect_store::Scope;
use rvoip_auth_core::BearerValidator;

struct Fixture {
    service: Arc<Service>,
    store: Arc<Store>,
    admin: connect_store::Actor,
    binding: StoreCredentialBinding,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Default::default()).unwrap(),
        );
        let identity = store.create_identity("http-owner").unwrap().id;
        let expiry = chrono::Utc::now().timestamp() + 600;
        let admin = store.issue(&identity, Scope::operator(), expiry).unwrap();
        let admin = store.authenticate(&admin.token).unwrap();
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("connection.replace".into());
        let token = store.issue(&identity, scope, expiry).unwrap();
        let bearer = StoreValidator::canonical(store.clone())
            .validate_credential(&token.token)
            .await
            .unwrap();
        let binding = StoreCredentialBinding::from_validated(&store, &bearer).unwrap();
        Self {
            service: Service::new(store.clone()),
            store,
            admin,
            binding,
            _dir: dir,
        }
    }

    async fn check(&self, binding: &StoreCredentialBinding) -> Result<String> {
        self.service
            .authorize_local_principal(
                binding.principal(),
                Some(binding),
                Some(connect_protocol::REQUIRED_SCOPE),
            )
            .await
    }
}

#[tokio::test]
async fn http_admission_binds_the_exact_bearer_and_rejects_a_revoked_verifier() {
    let f = Fixture::new().await;
    let who = &f.admin.identity_id;
    let token = f
        .store
        .issue(
            who,
            Scope::messaging(vec![who.clone()]),
            chrono::Utc::now().timestamp() + 300,
        )
        .unwrap();
    let validated = StoreValidator::canonical(f.store.clone())
        .validate_credential(&token.token)
        .await
        .unwrap();
    let expected = StoreCredentialBinding::from_validated(&f.store, &validated).unwrap();
    let live = StoreValidator::admit_http(f.store.clone(), token.token.clone())
        .await
        .unwrap();
    assert!(live.matches(expected.principal()));
    assert_eq!(live.credential_id(), token.id);
    assert!(!live.may_replace);
    assert_ne!(live.credential_id(), f.binding.credential_id());
    for missing in [String::new(), "x".repeat(64)] {
        assert!(StoreValidator::admit_http(f.store.clone(), missing)
            .await
            .is_err());
    }
    f.store.revoke(&f.admin, &token.id).unwrap();
    assert!(StoreValidator::admit_http(f.store.clone(), token.token)
        .await
        .is_err());
    assert!(f.check(&live).await.is_err());
    assert!(f.check(&f.binding).await.is_ok());
}

#[tokio::test]
async fn http_rechecks_the_original_credential_even_when_the_identity_still_has_access() {
    let f = Fixture::new().await;
    let binding = &f.binding;
    assert_eq!(f.check(binding).await.unwrap(), binding.credential_id());
    for change in 0..9 {
        let mut altered = binding.clone();
        match change {
            0 => altered.issued_at -= 1,
            1 => altered.tenant_id.push_str("-other"),
            2 => altered.principal.tenant = Some("other".into()),
            3 => altered.principal.scopes.push("foreign".into()),
            4 => altered.principal.expires_at = Some(chrono::Utc::now()),
            5 => altered.principal.scopes.clear(),
            6 => altered.principal.subject.push_str("-other"),
            7 => Arc::make_mut(&mut altered.actor).scope.recipients.clear(),
            _ => Arc::make_mut(&mut altered.actor).credential_id = f.admin.credential_id.clone(),
        }
        assert_eq!(f.check(&altered).await.unwrap_err().code, "forbidden");
    }
    f.store.revoke(&f.admin, binding.credential_id()).unwrap();
    assert!(f.store.revalidate(&f.admin.credential_id).is_ok());
    for _ in 0..2 {
        assert_eq!(f.check(binding).await.unwrap_err().code, "unauthorized");
    }
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn http_rejects_a_removed_permission_even_under_the_same_protocol_scopes() {
    let f = Fixture::new().await;
    let b = &f.binding;
    assert!(b.may_replace && f.check(b).await.is_ok());
    f.store
        .set_credential_operations_for_test(
            &f.admin,
            &b.actor.identity_id,
            b.credential_id(),
            &Scope::collaboration(vec!["*".into()]).operations,
        )
        .unwrap();
    let current = f.store.credential_metadata(b.credential_id()).unwrap();
    assert!(!current.actor.permits("connection.replace"));
    assert_eq!(
        crate::authentication::canonical_principal(&current)
            .unwrap()
            .scopes,
        b.principal.scopes
    );
    assert_eq!(f.check(b).await.unwrap_err().code, "forbidden");
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn each_http_check_costs_one_current_metadata_lookup() {
    use connect_store::native_handoff_pilot_for_test::{scope, PilotRun};
    let pilot = PilotRun::start();
    let f = Fixture::new().await;
    let id = f.binding.credential_id();
    f.store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    let admin_reader =
        Store::open_administration(&f._dir.path().join("state.sqlite3"), Default::default())
            .unwrap();
    // A live owner may serve the credential and installation entirely from
    // memory. The separate reader has no authority-fact cache, so the SQL
    // control cannot pass merely because every access hit the same cache.
    let compare = |store: &Store, names: [&'static str; 3]| {
        scope(names[0], || {
            store.revalidate(id).unwrap();
            store.credential_metadata(id).unwrap();
            store.installation_id().unwrap();
        });
        scope(names[1], || store.credential_metadata(id).unwrap());
        for _ in 0..2 {
            scope(names[2], || {
                assert_eq!(
                    f.binding
                        .revalidate_http(store, f.binding.principal())
                        .unwrap(),
                    id
                );
            });
        }
        let report = pilot.report();
        assert!(report.calibrated);
        let [prior, current, two] = names.map(|n| report.scopes[n].inclusive_sql.statements);
        println!(
            "prior HTTP lookup {} {prior}, current metadata {current}, two checks {two}",
            names[0]
        );
        assert_eq!(report.scopes[names[2]].calls, 2);
        assert_eq!(two, 2 * current);
        (prior, current)
    };
    let (prior, current) = compare(&f.store, ["live-prior", "live-current", "live-binding"]);
    assert!(current <= prior);
    let (prior, current) = compare(
        &admin_reader,
        ["uncached-prior", "uncached-current", "uncached-binding"],
    );
    assert!(current > 0 && current < prior);
}
