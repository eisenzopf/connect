//! A live observation route whose credential, member, endpoint and device were
//! all issued by the installed owner, so none of them has a row in main.
//! Every check that the rows made must still refuse.
use super::*;
use crate::SessionObservationSource;
use connect_protocol::events::*;

fn caps() -> ObservationCapabilities {
    ObservationCapabilities {
        transcript: true,
        ..Default::default()
    }
}
fn publisher(f: &Fixture, actor: usize) -> String {
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope
        .operations
        .push("session.observation.publish".to_owned());
    let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
    f.store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id
}
fn bind(
    f: &Fixture,
    credential: &str,
    connection: &str,
) -> crate::Result<SessionObservationSource> {
    f.store.bind_session_observation_source(
        credential,
        connection,
        "generic",
        "owner-issued-route",
        &[f.pids[0].clone(), f.pids[1].clone()],
        caps(),
    )
}
fn publish(f: &Fixture, source: &SessionObservationSource, event: &str) -> crate::Result<String> {
    f.store.publish_session_observation(
        source,
        event,
        ObservationDraft::Transcript {
            text: "owner issued".into(),
            completeness: TranscriptCompleteness::Interim,
            turn_id: None,
            fragment_id: None,
        },
    )
}
/// One route that has published, so a later refusal is the change's doing.
fn live() -> (Fixture, String, String, SessionObservationSource) {
    live_in(Fixture::new())
}
fn live_in(f: Fixture) -> (Fixture, String, String, SessionObservationSource) {
    // Both offers are completed, so their connections are current.
    let connection = f.observed_route(0, "observed");
    f.observed_route(1, "listener");
    let credential = publisher(&f, 0);
    let c = f.store.connection().unwrap();
    for (table, id) in [
        ("credentials", &credential),
        ("endpoints", &f.endpoints[0]),
        ("connections", &connection),
    ] {
        let rows: u64 = c
            .query_row(
                &format!("SELECT COUNT(*) FROM main.{table} WHERE id=?1"),
                [id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(rows, 0, "{table} must be owner-issued for this test");
    }
    drop(c);
    let source = bind(&f, &credential, &connection).unwrap();
    publish(&f, &source, "before").unwrap();
    (f, credential, connection, source)
}
impl Fixture {
    fn observed_route(&self, actor: usize, slot: &str) -> String {
        let request = self.native_request_for(actor, 600, slot);
        let (lease, origin) =
            native_wire::offer_statements::complete_offer(self, actor, &request, &mut |_| {});
        self.offers.lock().unwrap().push(lease);
        origin.connection_id().to_owned()
    }
}
fn refused(f: &Fixture, credential: &str, connection: &str, source: &SessionObservationSource) {
    assert!(publish(f, source, "after").is_err());
    assert!(bind(f, credential, connection).is_err());
}

#[test]
fn owner_observations_use_the_installed_generation_and_audience_without_projection_joins() {
    thread_local! {static PROJECTIONS: std::cell::Cell<usize> = const {std::cell::Cell::new(0)};}
    fn record(sql: &str) {
        if sql.contains("SELECT v.endpoint_id,p.identity_id FROM current_native_connections")
            || sql.contains("SELECT s.conversation_id,v.session_id,v.participant_id,v.membership_epoch,v.generation,v.identity_id")
            || sql.contains("SELECT identity_id FROM participants WHERE participant_id=")
            || sql.contains("SELECT p.identity_id FROM participants p JOIN identities i ON i.id=p.identity_id AND i.revoked=0 WHERE p.participant_id=")
        {
            PROJECTIONS.set(PROJECTIONS.get()+1);
        }
    }
    let f = Fixture::new();
    let connection = f.observed_route(0, "observed");
    f.observed_route(1, "listener");
    let credential = publisher(&f, 0);
    f.store.connection().unwrap().trace(Some(record));
    let source = bind(&f, &credential, &connection).unwrap();
    publish(&f, &source, "before").unwrap();
    f.store.connection().unwrap().trace(None);
    assert_eq!(PROJECTIONS.get(), 0);
    f.retire_connection(&connection);
    refused(&f, &credential, &connection, &source);
}

#[test]
fn owner_issued_observation_route_refuses_a_revoked_credential() {
    let (f, credential, connection, source) = live();
    f.revoke_key(&credential);
    refused(&f, &credential, &connection, &source);
    // Only that credential lost the route.
    let other = publisher(&f, 0);
    bind(&f, &other, &connection).unwrap();
}

#[test]
fn owner_issued_observation_route_refuses_a_withdrawn_endpoint() {
    let (f, credential, connection, source) = live();
    f.store
        .execute_provisioning(
            &f.admin,
            ProvisioningCommand::RevokeEndpoint {
                operation_id: "withdraw-observed-endpoint".into(),
                endpoint_id: f.endpoints[0].clone(),
                expected_revision: 1,
            },
        )
        .unwrap();
    refused(&f, &credential, &connection, &source);
}

#[test]
fn owner_issued_observation_route_refuses_another_tenant() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state.sqlite3");
    // No command opens a second tenant, so it was there before the owner.
    let before = Store::initialize(&path, Limits::default()).unwrap();
    before
        .connection()
        .unwrap()
        .execute_batch(
            "INSERT INTO tenants(id) VALUES('tnt_other');
             INSERT INTO identities(id,alias,capabilities,tenant_id)
             VALUES('id_other','other','[]','tnt_other');",
        )
        .unwrap();
    drop(before);
    let store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let (f, credential, connection, source) = live_in(Fixture::provisioned_in(
        (dir, store),
        vec!["audio".into()],
        [
            IdentityKind::Ai,
            IdentityKind::External,
            IdentityKind::System,
        ],
        None,
        "voice",
        json!({"audio":["opus"]}),
        json!({"audio":["opus"]}),
    ));
    let mut scope = Scope::operator();
    scope.operations.extend([
        "session.observation.publish".into(),
        "session.observation.publish.any".into(),
    ]);
    let foreign = f
        .store
        .issue("id_other", scope, crate::now() + 600)
        .unwrap()
        .id;
    // The other tenant's grant is good, and broad enough in its own tenant.
    assert_eq!(
        f.store.revalidate(&foreign).unwrap().identity_id,
        "id_other"
    );
    assert!(bind(&f, &foreign, &connection).is_err());
    // The original route is untouched.
    publish(&f, &source, "after").unwrap();
    bind(&f, &credential, &connection).unwrap();
}

#[test]
fn owner_issued_observation_route_refuses_a_stale_membership_epoch() {
    let (f, credential, connection, source) = live();
    let member = f.remove_member(0);
    refused(&f, &credential, &connection, &source);
    // The same person in a later epoch does not revive the earlier route.
    f.readmit_member(member);
    refused(&f, &credential, &connection, &source);
}

#[test]
fn owner_observation_publish_and_pages_use_no_sql_and_honor_revocation() {
    use std::cell::Cell;
    thread_local! {
        static STATEMENTS: Cell<usize> = const { Cell::new(0) };
        static STEPS: Cell<usize> = const { Cell::new(0) };
    }
    fn measured(store: &Store, call: impl FnOnce()) {
        STATEMENTS.set(0);
        STEPS.set(0);
        {
            let mut c = store.connection().unwrap();
            c.trace(Some(|_| STATEMENTS.set(STATEMENTS.get() + 1)));
            c.progress_handler(
                1,
                Some(|| {
                    STEPS.set(STEPS.get() + 1);
                    false
                }),
            );
        }
        call();
        let mut c = store.connection().unwrap();
        c.progress_handler(0, None::<fn() -> bool>);
        c.trace(None);
        assert_eq!((STATEMENTS.get(), STEPS.get()), (0, 0));
    }
    let (f, publisher, _, source) = live();
    let page = |after| {
        f.store
            .session_observations(
                &f.keys[1],
                &f.cid,
                "session",
                ObservationQuery {
                    after,
                    limit: Some(1),
                    wait_ms: 0,
                },
            )
            .unwrap()
    };
    measured(&f.store, || {
        let id = publish(&f, &source, "second").unwrap();
        assert_eq!(id, publish(&f, &source, "second").unwrap());
        let first = page(None);
        assert!(first.has_more && !first.resync_required);
        assert_eq!(first.routes.len(), 1);
        assert_ne!(first.observations[0].observation_id, id);
        let second = page(Some(first.cursor));
        assert_eq!(second.observations[0].observation_id, id);
        assert!(!second.has_more && !second.resync_required);
        let hidden = f
            .store
            .session_observations(&f.keys[2], &f.cid, "session", ObservationQuery::default())
            .unwrap();
        assert!(hidden.routes.is_empty() && hidden.observations.is_empty());
    });
    f.revoke_key(&publisher);
    measured(&f.store, || {
        assert_eq!(
            publish(&f, &source, "second").unwrap_err().code,
            "forbidden"
        );
        let withdrawn = page(None);
        assert!(withdrawn.routes.is_empty() && withdrawn.observations.is_empty());
    });
}

impl Store {
    /// Supply a mounted, completed native offer to the event-reader tests.
    /// Keep the real offer and observer leases alive for the whole cursor run.
    pub(crate) fn observation_fixture_for_test() -> (
        Self,
        tempfile::TempDir,
        crate::connection_control::TaskSessionHost,
        Vec<String>,
        String,
        String,
        impl Sized,
    ) {
        let mut f = Fixture::new();
        let connection = f.observed_route(0, "observed");
        f.observed_route(1, "listener");
        // Like the event fixture, the publisher is the room owner's operator.
        // Revoking that grant remains independent of the native offer signer.
        f.keys[0] = f.admin;
        (
            f.store,
            f._dir,
            f._session_host.unwrap(),
            f.keys,
            f.cid,
            connection,
            (f.offers, f.packet_scope),
        )
    }
}
