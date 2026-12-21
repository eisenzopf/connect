//! A mounted replacement owns its original in the movement ledger. Before
//! publication, physical retirement is a separate confirmed offer cleanup.
//! Drive both boundaries against the same installation and the actual held
//! sibling reader. A controlled absence is not a live Core observation.
use super::*;
use connect_durable::{
    self as d,
    movement_ledger::{Setup, Step},
};

struct Retired<'a>(&'a crate::NativeOfferLease);
impl crate::NativeOfferRuntimeObservation for Retired<'_> {
    fn observe(&self) -> connect_protocol::Result<crate::NativeOfferObservation> {
        Ok(crate::NativeOfferObservation::Retired {
            runtime_connection_id: self.0.runtime_connection_id().into(),
            generation: self.0.generation(),
        })
    }
}

pub(super) fn stopped(started: bool) {
    let (f, _controller, endpoint, command, sources) = fixture_with_sources();
    let store = &f.store;
    let db = store.test_writer().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let [sibling, departing] = sources.as_slice() else {
        panic!("native pair")
    };
    let appearance = appearance::Appearance::new(store, departing, true);
    let principal = store.revalidate(&f.keys[0]).unwrap().identity_id;
    let retained = store.revalidate(&f.keys[1]).unwrap().identity_id;
    let (tenant, actor) = store
        .identity_durable_keys(&principal)
        .unwrap()
        .keys
        .unwrap();
    let owner = d::PrincipalKey::new(d::TenantKey::new(tenant), actor);
    let journal = store
        .try_native_media_read(sibling, None)
        .unwrap()
        .target()
        .session
        .conversation_k;
    let source = d::OperationSource {
        conversation_id: f.cid.clone(),
        session_id: sibling.session_id().into(),
        connection_id: Some(sibling.connection_id().into()),
        expected_revision: Some(command.expected_revision),
        authority: Some(d::OperationAuthority::Replacement(
            d::ReplacementAuthority {
                private_consultation: None,
                transport: Some(d::ReplacementTransport::Native),
                actor_participant_id: sibling.participant_id().into(),
                actor_epoch: sibling.membership_epoch(),
                initiator_identity: principal.clone(),
                retained_identity: retained.clone(),
                source_connection_id: sibling.connection_id().into(),
                retained_connection_id: departing.connection_id().into(),
                candidate_connection_id: None,
                video: None,
            },
        )),
    };
    let operation = command.operation_id.clone();
    let digest: [u8; 32] = {
        use sha2::{Digest, Sha256};
        Sha256::digest(serde_json::to_vec(&command).unwrap()).into()
    };
    let accepted = rt
        .block_on(db.write(move |tx| {
            let d::Accept::New(handle) = tx.accept_with_source(
                d::AcceptIntent {
                    owner,
                    operation_id: operation.as_bytes(),
                    command: d::Command::ConnectionReplace,
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(3),
                    expires_at: None,
                    journal: Some(journal),
                },
                Some(&source),
            )?
            else {
                panic!("unexpected replay")
            };
            Ok(handle)
        }))
        .unwrap()
        .value;
    let op = accepted.op();
    let revision = accepted.revision();
    let record = db.ids().encode(op);
    let device = store
        .endpoint_directory()
        .unwrap()
        .verified(&endpoint)
        .unwrap()
        .device
        .clone();
    for step in [Step::Prepare, Step::Allocate, Step::Start] {
        if !started && step == Step::Start {
            break;
        }
        let setup = Setup {
            step,
            target: format!("replacement_{record}"),
            generation: sibling.generation() + 1,
            endpoint: endpoint.clone(),
            device: device.clone(),
            binding: (step != Step::Prepare).then_some(1),
            request: digest,
        };
        let id = record.clone();
        let ticket = rt
            .block_on(db.write(move |tx| tx.begin_setup(&id, revision, setup)))
            .unwrap()
            .value;
        rt.block_on(db.write(move |tx| tx.confirm_setup(ticket)))
            .unwrap();
    }
    // Only the started candidate reaches the durable before-send boundary.
    // The controlled adapter reports the attempt unpublished. Do not begin a
    // second attempt when the captured retirement has to be retried.
    let (handle, effect) = if started {
        let (handle, effect) = rt
            .block_on(db.write(move |tx| {
                tx.begin_effect_kept(
                    &accepted,
                    d::EffectIntent {
                        provider: d::Provider::DeviceSignal,
                        provider_ref: None,
                    },
                )
            }))
            .unwrap()
            .value;
        (handle, Some(effect))
    } else {
        (accepted, None)
    };
    let state = || {
        rt.block_on(db.read(move |r| r.operation_by_key(op)))
            .unwrap()
            .value
            .unwrap()
    };
    let pending = state();
    assert_eq!(
        pending.state,
        if started {
            d::OperationState::Committing
        } else {
            d::OperationState::Accepted
        }
    );
    let settle_departure = || {
        let leases = f.offers.lock().unwrap();
        let lease = leases
            .iter()
            .find(|lease| lease.runtime_connection_id() == departing.runtime_connection_id())
            .unwrap();
        assert_eq!(lease.generation(), departing.generation());
        store.try_settle_native_offer_cleanup(lease, &Retired(lease))
    };
    let held = store.try_native_media_read(sibling, None).unwrap();
    let before = Store::inspect_snapshot(store.path()).unwrap();
    assert_eq!(settle_departure().unwrap_err().code, "authority-busy");
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), before);
    assert!(held.current());
    assert!(appearance.active());
    assert_eq!(state().revision, pending.revision);
    assert_eq!(state().state, pending.state);
    drop(held);
    settle_departure().unwrap();
    appearance.retire(store, departing);
    assert!(!appearance.active());
    assert!(store
        .try_native_media_read(sibling, None)
        .unwrap()
        .current());
    let data = json!({
        "operation_id":command.operation_id,"record_id":record,"command_type":"connection.replace",
        "state":"failed","code":"target-lost","session_id":sibling.session_id(),
        "connection_id":sibling.connection_id(),"replacement_subjects":[principal,retained]
    });
    let membership = (
        sibling.participant_id().to_owned(),
        sibling.membership_epoch(),
    );
    let cid = f.cid.clone();
    let unit = store.runtime_journal_unit().unwrap();
    let result = rt
        .block_on(db.write(move |tx| {
            let failed = tx.finish_kept(
                &handle,
                d::Outcome::Failed {
                    code: d::FailureCode::Refused,
                    payload: Some(br#"{"problem":"target-lost"}"#),
                },
            )?;
            if let Some(key) = effect {
                tx.settle_effect(key, d::Settlement::Failed, None)?;
            }
            tx.append_transition_journal(&[crate::RuntimeJournalEntry::operation(
                format!("rt-{record}-{}-0", failed.revision),
                principal,
                cid,
                "operation_updated".into(),
                data.to_string(),
                failed.revision,
                Some(membership),
            )])?;
            Ok(failed)
        }))
        .unwrap()
        .value;
    drop(unit);
    assert_eq!(result.state, d::OperationState::Failed);
    assert_eq!(result.revision, pending.revision + 1);
    assert_eq!(state().state, d::OperationState::Failed);
    if let Some(key) = effect {
        let saved = rt
            .block_on(db.read(move |r| r.effect(key)))
            .unwrap()
            .value
            .unwrap();
        assert_eq!(saved.state, d::EffectState::Failed);
    }
    let after = Store::inspect_snapshot(store.path()).unwrap();
    settle_departure().unwrap();
    assert_eq!(Store::inspect_snapshot(store.path()).unwrap(), after);
    assert_eq!(state().revision, result.revision);
}
