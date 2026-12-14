//! Store component boundary of an ordinary signed Session offer. Use real
//! admission, durable effects, installed media and journal guards. The
//! adapter observation is supplied here. No transport or SDK is exercised.
use super::*;
use crate::native_handoff_pilot_for_test::{exclusive_unit_test, thread_snapshot, PilotRun};
mod displacement;
mod changes;

#[test]
fn ordinary_offer_reads_during_admission_and_not_during_media_or_publication() {
    let _exclusive = exclusive_unit_test();
    let pilot = PilotRun::start();
    let f = Fixture::new();
    let store = &f.store;
    let writer = open(&f);
    let _watcher = store.start_media_authorization_watcher().unwrap();
    store.bind_session_writer(&writer).unwrap();
    store.load_runtime_memberships().unwrap();
    store.endpoint_directory().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let owner = rt
        .block_on(writer.write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "guest")
        }))
        .unwrap()
        .value;
    let guest = store.revalidate(&f.keys[1]).unwrap().identity_id;
    store
        .record_identity_durable_keys(&guest, owner.tenant().get(), owner.get())
        .unwrap();
    let mut request = f.native_request_for(1, 600, "profile");
    store
        .check_native_handoff_pilot_sql_tracing_for_test()
        .unwrap();
    pilot.reset_after_calibration();
    for name in ["first", "second", "third"] {
        request.command = crate::PeerCommand::NativeConnectionOffer(f.request(1, name).intent);
        let wait = || crate::AuthorityWait::new(std::time::Duration::from_secs(3));
        let mut before = thread_snapshot();
        let mut phase = |label: &str| {
            let now = thread_snapshot();
            let cost = now.since(before);
            eprintln!("Session offer {name} {label} Store={cost:?}");
            before = now;
            assert_eq!(cost.dml, 0);
            cost.statements
        };
        let proof = {
            let _scope = crate::sql_scope("session.offer.admit");
            store.admit_session_offer_peer(&request, &wait()).unwrap()
        };
        let reads = phase("signed grant");
        assert!(reads <= if name == "first" { 6 } else { 1 });
        assert_eq!(proof.native_member(), Some((f.pids[1].as_str(), 1)));
        let plan = store.plan_session_offer(&f.keys[1], &proof).unwrap();
        plan.check_session_admission(store, &proof).unwrap();
        let audience = plan.audience().unwrap();
        assert_eq!(phase("plan"), 0);
        let (handle, signal) = rt.block_on(issue(&writer, owner, &plan, false));
        let lease = store
            .session_offer_lease(&plan, &proof, writer.claim_offer(&handle, signal).unwrap())
            .unwrap();
        let read = store
            .native_media_read_with_peer(lease.origin(), None, &proof)
            .unwrap();
        assert!(read.current());
        drop((read, proof));
        let metadata = phase("dispatch");
        let active = store
            .resume_session_offer(&f.keys[1], &lease, &wait())
            .unwrap();
        assert!(active.session_activation_for(lease.origin()));
        drop(active);
        let activation = phase("activation");
        let guard = store.runtime_journal_unit(plan.recipients().len()).unwrap();
        let ids = writer.ids().clone();
        let done = rt
            .block_on(writer.write_retained(move |tx| {
                let result = tx.finish_kept(
                    &handle,
                    durable::Outcome::Succeeded(Some(
                        br#"{"streams":["audio"],"participant_revision":1,"stream_revision":1}"#,
                    )),
                )?;
                tx.settle_effect(signal, durable::Settlement::Confirmed, None)?;
                let entries = audience.connection_events(&ids, &result, None).unwrap();
                tx.append_transition_journal(&entries)?;
                Ok((result, guard))
            }))
            .unwrap();
        let (row, guard) = done.value;
        drop(guard);
        lease.publish_ready(&row).unwrap();
        assert_eq!(lease.origin().session_offer_live(), Some(true));
        let commit = phase("publication");
        lease.retire();
        let retired = phase("release");
        eprintln!(
            "Session offer {name} durable finish incl Connection deliveries={:?}",
            done.cost
        );
        assert_eq!((metadata, activation, commit, retired), (0, 0, 0, 0));
    }
    let report = pilot.report();
    let shapes: Vec<_> = report
        .step_shapes
        .into_iter()
        .filter(|(scope, _, _)| scope == "session.offer.admit")
        .collect();
    eprintln!("Store offer admission shapes={shapes:?}");
    assert!(!shapes.is_empty());
    for (_, sql, _) in shapes {
        assert!(!sql.contains("FROM participants p"));
        assert!(!sql.contains("FROM devices WHERE"));
        assert!(!sql.contains("AND key_id!="));
    }
}
