//! Real signed grant, same-database writer and device effect. No transport
//! is involved here. This does not prove a physical media activation.
use super::*;
use connect_durable as durable;
use std::sync::Arc;

mod end;
mod lifetime_wake;
mod role_wake;
mod quality;
mod selection_review;
mod reconciliation;
mod signing;
mod catalog;
mod sql;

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
    let done = try_issue(writer, owner, plan, changed).await.unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    done.value
}

pub(super) async fn try_issue(
    writer: &durable::Durable,
    owner: durable::PrincipalKey,
    plan: &crate::PreparedOffer,
    changed: bool,
) -> durable::Result<durable::Done<(durable::Accepted, durable::EffectKey)>> {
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
    writer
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
}

async fn exercise(changed: bool, activate: bool) {
    let f = Fixture::new();
    let writer = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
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
    let altered = |rename: bool| {
        let mut other = request.clone();
        let crate::PeerCommand::NativeConnectionOffer(intent) = &mut other.command else {
            panic!()
        };
        if rename {
            intent.connection_id = "other-connection".into();
        } else {
            intent.offer["streams_offered"][0]["id"] = "changed-stream".into();
        }
        f.admit(&other)
    };
    let changed_stream = altered(false);
    let changed_name = altered(true);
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
    lease.check_replay(&f.store, &f.keys[1], &proof).unwrap();
    assert_eq!(
        lease
            .check_replay(&f.store, &f.keys[1], &changed_stream)
            .unwrap_err()
            .code,
        "conflict"
    );
    assert_eq!(
        lease
            .check_replay(&f.store, &f.keys[1], &changed_name)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        lease
            .check_replay(&f.store, &f.keys[0], &changed_stream)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert!(f
        .store
        .native_media_read_with_peer(origin, None, &changed_stream)
        .is_err());
    drop((changed_stream, changed_name));
    let candidate = lease.candidate().unwrap();
    let read = f
        .store
        .native_media_read_with_peer(origin, None, &proof)
        .unwrap();
    assert!(read.current());
    assert!(candidate.current());
    // The service configures an observer for every negotiated offer, even
    // audio-only. It must be possible while the legacy lane is unavailable.
    f.store.native_data_writer(origin).unwrap();
    assert_eq!(read.target().connection.state, "preparing");
    let fresh = f.store.try_native_media_read(origin, None).unwrap();
    assert!(fresh.current());
    assert!(!fresh.session_activation_for(origin));
    assert!(f
        .store
        .try_install_native_established_media(origin, None, |_| Ok(()))
        .is_err());
    if activate {
        drop(fresh);
        drop(read);
        drop(proof);
        let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
        assert!(f
            .store
            .resume_session_offer(&f.keys[0], &lease, &wait)
            .is_err());
        let activation = f
            .store
            .resume_session_offer(&f.keys[1], &lease, &wait)
            .unwrap();
        assert!(activation.session_activation_for(origin));
        let result = writer
            .write_retained(move |tx| {
                tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
                tx.finish_kept(
                    &handle,
                    durable::Outcome::Succeeded(Some(
                        br#"{"streams":["audio"],"participant_revision":1,"stream_revision":1}"#,
                    )),
                )
            })
            .await
            .unwrap()
            .value;
        let mut wrong = result.clone();
        wrong.operation_id.push(0);
        assert!(lease.publish_ready(&wrong).is_err());
        let mut forged = result.clone();
        forged.outcome = Some(b"another body".to_vec());
        assert!(lease.publish_ready(&forged).is_err());
        forged = result.clone();
        forged.revision += 1;
        assert!(lease.publish_ready(&forged).is_err());
        lease.publish_ready(&result).unwrap();
        assert!(!activation.session_activation_for(origin));
        assert!(lease.publish_ready(&result).is_err());
        drop(activation);
        let (live, stamp) = f.store.session_roster(&f.cid, "session").unwrap();
        assert_eq!(live.len(), 1);
        assert!(Arc::ptr_eq(&live[0], origin));
        assert!(f.store.session_roster("foreign", "session").is_err());
        let route = f
            .store
            .try_install_native_established_media(origin, None, |facts| {
                Ok(facts.target().connection.revision)
            })
            .unwrap();
        let packet = route.packet_epoch();
        assert!(packet.current());
        assert_eq!(*route.admit().unwrap(), 1);
        let current = f.store.try_native_media_read(origin, None).unwrap();
        assert_eq!(current.target().connection.state, "ready");
        let revision = current.target().session.session.topology_revision;
        drop(current);
        drop(_held);
        role(&f, revision, "observer");
        assert!(lease.current());
        assert!(!packet.current());
        assert!(route.is_terminal());
        assert!(route.admit().is_err());
        let observer = f
            .store
            .try_install_native_established_media(origin, None, |facts| {
                Ok(facts.target().presence_role.clone())
            })
            .unwrap();
        assert_eq!(observer.selected_binding().unwrap(), "observer");
        assert!(observer.admit().is_err());
        assert!(!observer.packet_epoch().current());
        role(&f, revision + 1, "speaker");
        assert!(lease.current());
        assert!(!packet.current());
        assert!(observer.is_terminal());
        let speaker = f
            .store
            .try_install_native_established_media(origin, None, |_| Ok(()))
            .unwrap();
        let current = f.store.try_native_media_read(origin, None).unwrap();
        assert!(speaker.admit().is_ok());
        let latest = speaker.packet_epoch();
        assert!(latest.current());
        lease.retire();
        assert!(f.store.native_data_writer(origin).is_err());
        assert!(!stamp.current());
        assert!(f
            .store
            .session_origins(&f.cid, "session")
            .unwrap()
            .is_empty());
        assert!(!latest.current());
        assert!(!packet.current());
        assert!(route.is_terminal());
        assert!(!current.current());
        assert!(route.admit().is_err());
        return;
    }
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
    exercise(false, false).await
}
#[tokio::test]
async fn changed_audience_digest_cannot_dispatch_the_signed_offer() {
    exercise(true, false).await
}

#[tokio::test]
async fn activation_and_established_packet_epoch_follow_the_exact_session_attempt() {
    exercise(false, true).await
}

fn role(f: &Fixture, revision: u64, role: &str) {
    use connect_protocol::{
        session_control::{Action, Request},
        Operation,
    };
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: format!("set-{role}"),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(revision),
                    action: Action::Role {
                        participant_id: f.pids[1].clone(),
                        role: role.into(),
                    },
                },
            },
        )
        .unwrap();
}
