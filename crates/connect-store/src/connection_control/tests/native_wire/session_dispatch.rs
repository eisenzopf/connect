//! Real signed grant, same-database writer and device effect. No transport
//! is involved here. This does not prove a physical media activation.
use super::*;
use connect_durable as durable;
use std::sync::Arc;

fn open(f: &Fixture) -> Arc<durable::Durable> {
    let config = durable::Config {
        meter: true,
        owner_epoch: 1,
        installation_id: [3; 16],
        id_secret: [7; 32],
        transition_journal: Some(durable::TransitionJournal::new(
            crate::register_runtime_journal_writer,
            |c, k| crate::conversation_id_in(c, k).map_err(|_| durable::Error::Storage),
            |c, rows| {
                crate::append_runtime_journal_in(c, rows).map_err(|_| durable::Error::Storage)
            },
            crate::RuntimeJournalEntry::bound_bytes,
        )),
        ..Default::default()
    };
    Arc::new(durable::Durable::open(f.store.path(), config).unwrap())
}

async fn issue(
    writer: &durable::Durable,
    owner: durable::PrincipalKey,
    plan: &crate::PreparedOffer,
    changed: bool,
) -> (durable::Accepted, durable::EffectKey) {
    let view = plan.view();
    let intent = plan.intent().clone();
    let member = &view.session.actor;
    let source = durable::OperationSource {
        conversation_id: intent.conversation_id,
        session_id: intent.session_id,
        connection_id: Some(intent.connection_id),
        expected_revision: intent.expected_revision,
        authority: Some(durable::OperationAuthority::Offer(
            durable::OfferAuthority {
                actor_participant_id: member.participant_id.clone(),
                actor_epoch: member.membership_epoch,
                initiator_identity: member.identity_id.clone(),
            },
        )),
    };
    let mut bytes = [0u8; 32];
    hex::decode_to_slice(plan.digest().unwrap(), &mut bytes).unwrap();
    let mut digest = durable::offer_audience_digest(&bytes, plan.recipients());
    if changed {
        digest[0] ^= 1;
    }
    let address = view.session.conversation_k;
    let done = writer
        .write_retained(move |tx| {
            let request = durable::AcceptIntent {
                owner,
                command: durable::Command::ConnectionOffer,
                operation_id: intent.operation_id.as_bytes(),
                digest: &digest,
                session: None,
                terminal_reserve: Some(5),
                expires_at: Some((crate::now() + 30) * 1000),
                journal: Some(address),
            };
            let durable::Accept::New(handle) = tx.accept_with_source(request, Some(&source))?
            else {
                panic!("unexpected replay")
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
        .unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    done.value
}

async fn exercise(changed: bool) {
    let f = Fixture::new();
    let writer = open(&f);
    let foreign = Fixture::new();
    let other = open(&foreign);
    assert!(f.store.bind_session_writer(&other).is_err());
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let guest = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let owner = writer
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            tx.provision_principal(tenant, "guest")
        })
        .await
        .unwrap()
        .value;
    f.store
        .record_identity_durable_keys(&guest, owner.tenant().get(), owner.get())
        .unwrap();
    let request = f.native_request_for(1, 600, "signed");
    let proof = f.admit(&request);
    let plan = f.store.plan_session_offer(&f.keys[1], &proof).unwrap();
    let (handle, effect) = issue(&writer, owner, &plan, changed).await;
    let dispatch = writer.claim_offer(&handle, effect).unwrap();
    let _held = f.store.connection().unwrap();
    let result = f.store.session_offer_lease(&plan, &proof, dispatch);
    if changed {
        assert!(result.is_err());
        return;
    }
    let lease = result.unwrap();
    let origin = lease.origin();
    assert_eq!(origin.offer_record_id(), writer.ids().encode(handle.op()));
    assert_eq!(
        origin.runtime_connection_id(),
        plan.view().runtime_connection_id
    );
    let candidate = lease.candidate().unwrap();
    let read = f
        .store
        .native_media_read_with_peer(origin, None, &proof)
        .unwrap();
    assert!(read.current());
    assert!(candidate.current());
    assert_eq!(read.target().connection.state, "preparing");
    let fresh = f.store.try_native_media_read(origin, None).unwrap();
    assert!(fresh.current());
    lease.retire();
    assert!(!read.current());
    assert!(!fresh.current());
    assert!(!candidate.current());
    assert!(f
        .store
        .native_media_read_with_peer(origin, None, &proof)
        .is_err());
    assert!(f.store.try_native_media_read(origin, None).is_err());
}

#[tokio::test]
async fn only_signed_committed_dispatch_binds_media_and_retirement_fences_reads() {
    exercise(false).await
}
#[tokio::test]
async fn changed_audience_digest_cannot_dispatch_the_signed_offer() {
    exercise(true).await
}
