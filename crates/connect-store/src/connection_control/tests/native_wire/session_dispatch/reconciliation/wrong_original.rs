//! Even at the same revision and epoch, only the last explicit selection
//! can authorize an internal route change.
use super::*;

#[tokio::test]
async fn same_revision_device_receipt_for_an_earlier_selection_cannot_dispatch() {
    let mut f = Fixture::new();
    let actor = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    if !scope.operations.iter().any(|op| op == "stream.subscribe") {
        scope.operations.push("stream.subscribe".into());
    }
    f.keys[0] = f.store.issue(&actor, scope, crate::now() + 600).unwrap().id;
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let host = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "host")
        })
        .await
        .unwrap()
        .value;
    let (lease, mut signed) = role_wake::activate_signed(&f, &db, host, 0).await;
    let origin = lease.origin();
    let observed = SelectionObservation {
        command_type: Command::Subscribe,
        connection_id: origin.connection_id().into(),
        connection_generation: origin.generation(),
        expected_revision: 1,
        stream_revision: 1,
        resources_changed: false,
        stream_bindings: None,
    };
    let mut receipts = Vec::new();
    for stream in ["remote-audio", "remote-video"] {
        signed.command = crate::PeerCommand::NativeStream(Intent {
            command: Command::Subscribe,
            operation_id: format!("subscribe-{stream}"),
            payload: serde_json::json!({"subscriptions":[{"strm_id":stream}]}),
            conversation_id: origin.conversation_id().into(),
            session_id: origin.session_id().into(),
            connection_id: origin.connection_id().into(),
            by_participant: None,
            expected_revision: Some(1),
        });
        let grant = f
            .store
            .admit_session_control_peer(
                &signed,
                &crate::AuthorityWait::new(Duration::from_secs(1)),
                None,
            )
            .unwrap()
            .unwrap();
        let plan = f.store.prepare_session_control(&grant).unwrap();
        let mut slot = plan.reserve(&f.store, &grant).unwrap();
        let attempt = Attempt::begin(&db, &plan).await;
        attempt.dispatch(&mut slot, &plan).unwrap();
        let (row, mut publication) = attempt.finish(&observed, false).await;
        slot.publish(&plan, &mut publication, &row).unwrap();
        receipts.push(row.op);
    }
    assert_ne!(receipts[0], receipts[1]);
    let current = f.store.try_native_reconciliation_read(origin).unwrap();
    assert_eq!(current.stream_revision(), 1);
    assert_eq!(
        current.subscription_record_id(),
        db.ids().encode(receipts[1])
    );
    let prepare = |op| {
        f.store
            .prepare_session_reconciliation(
                origin,
                &current,
                op,
                serde_json::json!({"streams": [], "sources": [], "resources_changed": false}),
            )
            .unwrap()
    };
    let (plan, mut slot) = prepare("wrong-parent");
    assert_eq!(plan.subscription_key().unwrap(), Some(receipts[1]));
    let (handle, effect) = mismatched_begin(&db, &plan, receipts[0]).await;
    plan.check_reconciliation(&f.store, &current).unwrap();
    assert!(
        slot.dispatch(&plan, &handle, effect).is_err(),
        "a committed device signal borrowed a superseded same-epoch selection"
    );
    // The rejected turn did not consume the signal or authorize a hint.
    let id = db.ids().encode(handle.op());
    db.control_signal(&handle, effect).unwrap();
    db.write_retained(move |tx| {
        tx.finish_kept(&handle, durable::Outcome::Cancelled(None))?;
        tx.settle_effect(effect, durable::Settlement::Failed, None)
    })
    .await
    .unwrap();
    drop(slot);
    assert!(f
        .store
        .try_native_reconciliation_hint_read(origin, &id)
        .is_err());

    // The same live selector still permits a new, correctly bound child.
    let (valid, mut slot) = prepare("current-parent");
    let attempt = Attempt::begin(&db, &valid).await;
    attempt.dispatch(&mut slot, &valid).unwrap();
    let output = SelectionObservation {
        command_type: Command::Reconcile,
        ..observed
    };
    let (row, mut publication) = attempt.finish(&output, false).await;
    slot.publish(&valid, &mut publication, &row).unwrap();
    let (_, hint) = f
        .store
        .try_native_reconciliation_hint_read(origin, &db.ids().encode(row.op))
        .unwrap();
    assert_eq!(
        hint.subscription_record_id,
        current.subscription_record_id()
    );
    lease.retire();
}

/// Seal the current plan unchanged. Substitute only the earlier numeric
/// parent at the writer, where both committed selections are valid history.
async fn mismatched_begin(
    db: &durable::Durable,
    plan: &crate::PreparedControl,
    subscription: durable::OpKey,
) -> (durable::Accepted, durable::EffectKey) {
    let wire = plan.intent().clone();
    let (tenant, principal) = plan.keys();
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    let journal = plan.conversation_key();
    let expires = plan.expires_at() * 1000;
    let digest = plan
        .binding()
        .unwrap()
        .seal(
            wire.command.name(),
            &wire.operation_id,
            plan.audience().recipients(),
            plan.audience().control_memberships(),
        )
        .unwrap();
    let actor = durable::OfferAuthority {
        actor_participant_id: plan.origin().participant_id().into(),
        actor_epoch: plan.origin().membership_epoch(),
        initiator_identity: plan.owner().into(),
    };
    db.write_retained(move |tx| {
        let request = durable::AcceptIntent {
            owner,
            command: durable::Command::StreamReconcile,
            operation_id: wire.operation_id.as_bytes(),
            digest: &digest,
            session: None,
            terminal_reserve: None,
            expires_at: Some(expires),
            journal: Some(journal),
        };
        let source = durable::OperationSource {
            conversation_id: wire.conversation_id,
            session_id: wire.session_id,
            connection_id: Some(wire.connection_id),
            expected_revision: wire.expected_revision,
            authority: Some(durable::OperationAuthority::Reconcile {
                actor,
                subscription,
            }),
        };
        let durable::Accept::New(handle) = tx.accept_with_source(request, Some(&source))? else {
            panic!("expected a new reconciliation")
        };
        tx.begin_effect_kept(
            &handle,
            durable::EffectIntent {
                provider: durable::Provider::DeviceSignal,
                provider_ref: None,
            },
        )
    })
    .await
    .unwrap()
    .value
}
