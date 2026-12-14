//! An unrelated actor may request a name used by an older connection.
//! The original must stay visible and the new physical offer must fail.
use super::*;

pub(super) async fn confirm(
    f: &Fixture,
    writer: &Arc<d::Durable>,
    audience: Arc<OfferAudience>,
    handle: Arc<d::Accepted>,
    effect: d::EffectKey,
    lease: &crate::SessionOfferLease,
) {
    let ids = writer.ids().clone();
    let journal = f.store.runtime_journal_unit(4).unwrap();
    let (row, guard) = writer
        .write_retained(move |tx| {
            tx.settle_effect(effect, d::Settlement::Confirmed, None)?;
            let result = br#"{"streams":["audio"],"participant_revision":2,"stream_revision":5}"#;
            let row = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(result)))?;
            tx.append_transition_journal(&audience.connection_events(&ids, &row, None).unwrap())?;
            Ok((row, journal))
        })
        .await
        .unwrap()
        .value;
    drop(guard);
    lease.publish_ready(&row).unwrap();
}

#[tokio::test]
async fn an_original_connection_row_cannot_be_reused_by_an_independent_signed_offer() {
    let f = Fixture::new();
    let legacy = f.native_request_for(0, 600, "delivery");
    let old = crate::connection_control::tests::consultation_reads::ready_request(&f, 0, legacy);
    assert_eq!(old.connection_id(), "connection-delivery");
    let db = issuer::writer(&f);
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let name = guest.clone();
    let principal = db
        .write(move |tx| {
            let tenant = tx.provision_tenant("tnt_default")?;
            tx.provision_principal(tenant, &name)
        })
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&guest, principal.tenant().get(), principal.get())
        .unwrap();
    f.store.load_runtime_memberships().unwrap();
    let before = f.count("durable_operations");
    let request = f.native_request_for(1, 600, "delivery");
    let proof = f.store.admit_peer_authority(
        &request,
        &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
    );
    assert_eq!(proof.err().unwrap().code, "conflict");
    assert_eq!(before, f.count("durable_operations"));
    let view = observed(&f, &f.keys[1]);
    assert_eq!(view.len(), 1);
    assert_eq!(view[0].participant_id, f.pids[0]);
    assert_eq!(view[0].state, "ready");
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn a_journaled_name_cannot_be_reused_by_a_different_member_after_restart() {
    let mut f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    confirm(&f, &db, audience, handle, effect, &lease).await;
    let path = f.store.path().to_owned();
    drop(lease);
    Arc::try_unwrap(db).ok().unwrap().close();
    drop(f.store);
    f.store = crate::Store::open(&path, crate::Limits::default()).unwrap();
    let db = issuer::writer(&f);
    let before = observed(&f, &f.keys[0]);
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].participant_id, f.pids[1]);
    assert_eq!(before[0].state, "retired");
    let host = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let guest = f.store.credential_metadata(&f.keys[1]).unwrap();
    let tenant = d::TenantKey::new(guest.durable_keys.unwrap().0);
    let name = host.clone();
    let principal = db
        .write(move |tx| tx.provision_principal(tenant, &name))
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&host, tenant.get(), principal.get())
        .unwrap();
    f.store.load_runtime_memberships().unwrap();
    let request = f.native_request_for(0, 600, "delivery");
    let proof = f.admit(&request);
    let plan = f.store.plan_session_offer(&f.keys[0], &proof).unwrap();
    let before = f.count("durable_external_effects");
    let second = super::super::session_dispatch::try_issue(&db, principal, &plan, false).await;
    assert!(matches!(second, Err(d::Error::Conflict(_))));
    assert_eq!(f.count("durable_external_effects"), before);
    drop(proof);
    let state = observed(&f, &f.keys[0]);
    assert_eq!(state.len(), 1);
    assert_eq!(state[0].participant_id, f.pids[1]);
    assert_eq!(state[0].state, "retired");
    Arc::try_unwrap(db).ok().unwrap().close();
}

#[tokio::test]
async fn the_ledger_cannot_reserve_a_session_name_even_if_the_publication_has_not_fired() {
    for ready in [false, true] {
        let f = Fixture::new();
        let (db, audience, handle, effect, lease) = original(&f).await;
        if ready {
            confirm(&f, &db, audience, handle, effect, &lease).await;
        }
        let mut request = f.request(0, "delivery");
        request.intent.operation_id = format!("different-legacy-{ready}");
        let mut request = connect_protocol::connection_control::PrepareRequest::new(
            request.intent,
            request.endpoint_id,
        );
        request.normalize().unwrap();
        let conflicting = f.apply(0, request);
        assert_eq!(
            f.count("connections"),
            0,
            "legacy writer took an accepted Session name, ready={ready}, outcome={conflicting:?}"
        );
        assert_eq!(conflicting.err().unwrap().code, "conflict");
        assert!(lease.current());
        let public = observed(&f, &f.keys[0]);
        assert_eq!(public.len(), usize::from(ready));
        if ready {
            assert_eq!(public[0].participant_id, f.pids[1]);
            assert_eq!(public[0].state, "ready");
        }
        drop(lease);
        Arc::try_unwrap(db).ok().unwrap().close();
    }
}
