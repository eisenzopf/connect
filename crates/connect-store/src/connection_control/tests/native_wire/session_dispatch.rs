//! Real signed grant, same-database writer and device effect. No transport
//! is involved here. This does not prove a physical media activation.
use super::*;
use connect_durable as durable;
use std::sync::Arc;

mod browser;
mod catalog;
mod end;
mod lifetime_wake;
mod negotiated_media;
mod owed;
mod owed_restart;
mod quality;
mod reconciliation;
mod role_wake;
mod selection_review;
mod signing;
mod sql;

pub(in crate::connection_control::tests) fn open(f: &Fixture) -> Arc<durable::Durable> {
    if let Some(writer) = f.store.test_writer() {
        return writer;
    }
    let config = durable::Config {
        meter: true,
        owner_epoch: 1,
        // The fixture's Session host already journals to this installation.
        installation_id: [4; 16],
        id_secret: [3; 32],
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
    issue_for(writer, owner, plan, changed, 30).await
}

async fn issue_for(
    writer: &durable::Durable,
    owner: durable::PrincipalKey,
    plan: &crate::PreparedOffer,
    changed: bool,
    seconds: i64,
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
                expires_at: Some((crate::now() + seconds) * 1000),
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
    let owner = f.durable_principal(&writer, 1).await;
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

/// A Session-held handoff preparation is private to its own target until a
/// handoff is confirmed. An ordinary public offer is the control.
struct Prepared {
    f: Fixture,
    lease: crate::SessionOfferLease,
    other: crate::SessionOfferLease,
}
/// Whether a member may know about the connection, and may observe it.
fn discloses(f: &Fixture, index: usize, id: &str) -> (bool, bool) {
    use crate::connection_control::private_consultation as private;
    let c = f.store.connection().unwrap();
    let actor = crate::identity::actor_from_connection(&c, &f.keys[index]).unwrap();
    (
        private::visible(&c, &actor, id).unwrap(),
        private::observation_allowed(&c, id, &[(f.pids[index].clone(), 1)]).unwrap_or(false),
    )
}
pub(in crate::connection_control::tests) async fn session_ready(
    f: &mut Fixture,
    writer: &Arc<durable::Durable>,
    index: usize,
    handoff: bool,
) -> crate::SessionOfferLease {
    let identity = f.store.revalidate(&f.keys[index]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.extend([
        "session.handoff".into(),
        "stream.subscribe".into(),
        "session.observation.publish".into(),
    ]);
    f.keys[index] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let owner = f.durable_principal(writer, index).await;
    f.store
        .record_identity_durable_keys(&identity, owner.tenant().get(), owner.get())
        .unwrap();
    let mut request = f.native_request_for(index, 600, &format!("audience-{index}"));
    if handoff {
        let crate::PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
            panic!()
        };
        wire.offer["handoff_preparation"] =
            serde_json::json!({"profile":"connect-handoff-preparation-v1"});
    }
    let wait = crate::AuthorityWait::new(std::time::Duration::from_secs(1));
    let proof = f.store.admit_session_offer_peer(&request, &wait).unwrap();
    assert!(proof.admitted_session_offer());
    let plan = f.store.plan_session_offer(&f.keys[index], &proof).unwrap();
    assert_eq!(plan.view().handoff_preparation, handoff);
    assert_eq!(plan.recipients().len() == 1, handoff);
    let (handle, effect) = try_issue(writer, owner, &plan, false).await.unwrap().value;
    let dispatch = writer.claim_offer(&handle, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    // Admitted, not ready: the target signed it as hidden already.
    if handoff {
        assert_eq!(
            discloses(f, index, lease.origin().connection_id()),
            (true, true)
        );
        for other in (0..f.keys.len()).filter(|other| *other != index) {
            let seen = discloses(f, other, lease.origin().connection_id());
            assert_eq!(seen, (false, false), "before readiness");
        }
    }
    drop(proof);
    let activation = f
        .store
        .resume_session_offer(&f.keys[index], &lease, &wait)
        .unwrap();
    let body: &'static [u8] = if handoff {
        br#"{"streams":["audio"],"participant_revision":1,"stream_revision":1,"handoff_preparation":{"profile":"connect-handoff-preparation-v1","prepared_muted":true}}"#
    } else {
        br#"{"streams":["audio"],"participant_revision":1,"stream_revision":1}"#
    };
    let result = writer
        .write_retained(move |tx| {
            tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
            tx.finish_kept(&handle, durable::Outcome::Succeeded(Some(body)))
        })
        .await
        .unwrap()
        .value;
    lease.publish_ready(&result).unwrap();
    drop(activation);
    lease
}
async fn prepared(handoff: bool) -> Prepared {
    let mut f = Fixture::new();
    let writer = open(&f);
    f.store.bind_session_writer(&writer).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let lease = session_ready(&mut f, &writer, 1, handoff).await;
    let other = session_ready(&mut f, &writer, 2, false).await;
    Prepared { f, lease, other }
}

#[tokio::test]
async fn session_held_handoff_preparation_metadata_and_observations_are_target_only() {
    use connect_protocol::events::*;
    for handoff in [false, true] {
        let Prepared { f, lease, .. } = prepared(handoff).await;
        let id = lease.origin().connection_id();
        let publish = |readers: &[String]| {
            let source = f.store.bind_session_observation_source(
                &f.keys[1],
                id,
                "generic",
                "audience-route",
                readers,
                ObservationCapabilities {
                    transcript: true,
                    ..Default::default()
                },
            )?;
            f.store.publish_session_observation(
                &source,
                "audience-event",
                ObservationDraft::Transcript {
                    text: "said while still muted".into(),
                    completeness: TranscriptCompleteness::Interim,
                    turn_id: None,
                    fragment_id: None,
                },
            )
        };
        let seen = |index: usize| {
            let c = f.store.connection().unwrap();
            let actor = crate::identity::actor_from_connection(&c, &f.keys[index]).unwrap();
            let selected = [(f.pids[index].clone(), 1)];
            use crate::connection_control::private_consultation as private;
            (
                private::visible(&c, &actor, id).unwrap(),
                private::observation_allowed(&c, id, &selected).unwrap(),
            )
        };
        assert_eq!(seen(1), (true, true), "the target reads its own");
        let both = publish(&[f.pids[0].clone(), f.pids[1].clone()]);
        let page = f
            .store
            .session_observations(&f.keys[0], &f.cid, "session", Default::default())
            .unwrap();
        println!(
            "handoff={handoff} other member: seen={:?} publish={} reads={}",
            seen(0),
            both.is_ok(),
            page.observations.len()
        );
        assert_eq!(seen(0), (!handoff, !handoff), "handoff={handoff}");
        // The assistant's context keeps only these members of the roster.
        let eligible = crate::connection_control::handoff_preparation::observation_audience(
            &f.store.connection().unwrap(),
            id,
        )
        .unwrap();
        assert_eq!(eligible, handoff.then(|| vec![(f.pids[1].clone(), 1)]));
        assert_eq!(both.is_ok(), !handoff);
        assert_eq!(page.observations.is_empty(), handoff);
    }
}

#[tokio::test]
async fn session_held_handoff_preparation_has_no_media_route_to_another_member() {
    for handoff in [false, true] {
        let Prepared { f, lease, other } = prepared(handoff).await;
        let (target, other) = (lease.origin(), other.origin());
        assert!(f.store.try_native_media_read(target, None).is_ok());
        assert!(f.store.try_native_media_read(other, None).is_ok());
        let out = f.store.try_native_media_read(other, Some(target));
        let back = f.store.try_native_media_read(target, Some(other));
        println!(
            "handoff={handoff} media out={:?} in={:?}",
            out.as_ref().err(),
            back.as_ref().err()
        );
        assert_eq!(out.is_ok(), !handoff);
        assert_eq!(back.is_ok(), !handoff);
    }
}

fn set_role(f: &Fixture, origin: &Arc<crate::NativeMediaOrigin>, name: &str) {
    let read = f.store.try_native_media_read(origin, None).unwrap();
    let revision = read.target().session.session.topology_revision;
    drop(read);
    role(f, revision, name);
}
/// The live publication of one connection, refreshed as on a server.
struct Published {
    snapshot: crate::NativeMediaSnapshot,
    watcher: crate::media_authorization::OwnedWatcher,
}
impl Published {
    fn new(f: &Arc<Fixture>, origin: &Arc<crate::NativeMediaOrigin>) -> Self {
        let (weak, target) = (Arc::downgrade(f), origin.clone());
        let snapshot = f
            .store
            .register_native_media_snapshot_for(origin, None, move || {
                weak.upgrade()
                    .ok_or_else(crate::Error::forbidden)?
                    .store
                    .try_native_media_read(&target, None)
            })
            .unwrap();
        let registry = f.store.media_authorization_registry();
        let watcher = registry
            .start_watcher(std::time::Duration::from_millis(1))
            .unwrap();
        registry.enable_after_writer_boundary().unwrap();
        Self { snapshot, watcher }
    }
    fn read(&self, observer: bool) -> crate::NativeMediaRead {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if let Ok(read) = self.snapshot.admit() {
                if (read.target().presence_role == "observer") == observer {
                    return read;
                }
            }
            assert!(std::time::Instant::now() < until, "never published");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    fn stop(mut self) {
        self.watcher.shutdown().unwrap();
    }
}

/// The person taking over is an observer until the handoff commits. The
/// server's test silence must reach them; their own packets must stay refused.
#[tokio::test]
async fn an_observer_being_prepared_hears_the_servers_silence_but_publishes_nothing() {
    let Prepared { f, lease, .. } = prepared(true).await;
    let f = Arc::new(f);
    set_role(&f, lease.origin(), "observer");
    let live = Published::new(&f, lease.origin());
    let read = live.read(true);
    assert!(!read.packet_epoch().unwrap().current());
    let silence = read.handoff_silence_epoch().unwrap();
    assert!(silence.current());
    drop(read);
    lease.retire();
    assert!(!silence.current(), "it ends with the prepared connection");
    live.stop();
}

/// Silence queued before a role change is not sent under the new role, and
/// a speaker's queued packets stay refused once they are an observer.
#[tokio::test]
async fn demoting_a_prepared_speaker_ends_their_queued_packets_and_queued_silence() {
    let Prepared { f, lease, .. } = prepared(true).await;
    let f = Arc::new(f);
    let live = Published::new(&f, lease.origin());
    let read = live.read(false);
    let queued = read.packet_epoch().unwrap();
    let silence = read.handoff_silence_epoch().unwrap();
    assert!(queued.current() && silence.current());
    drop(read);
    set_role(&f, lease.origin(), "observer");
    assert!(!queued.current());
    assert!(!silence.current());
    let read = live.read(true);
    assert!(read.handoff_silence_epoch().unwrap().current());
    assert!(!read.packet_epoch().unwrap().current());
    assert!(!queued.current(), "a new publication revives nothing");
    drop(read);
    live.stop();
}

/// Silence belongs to one publication of its route. When that publication is
/// taken back, queued silence ends although the connection and Session live on.
#[tokio::test]
async fn queued_silence_ends_with_the_publication_of_its_route() {
    let Prepared { f, lease, .. } = prepared(true).await;
    let f = Arc::new(f);
    set_role(&f, lease.origin(), "observer");
    let live = Published::new(&f, lease.origin());
    let silence = live.read(true).handoff_silence_epoch().unwrap();
    assert!(silence.current());
    live.stop();
    assert_eq!(lease.origin().session_offer_live(), Some(true));
    assert!(!silence.current());
}

#[tokio::test]
async fn an_ordinary_connection_has_no_handoff_silence() {
    let Prepared { f, lease, .. } = prepared(false).await;
    let f = Arc::new(f);
    let live = Published::new(&f, lease.origin());
    let read = live.read(false);
    assert!(read.packet_epoch().unwrap().current());
    let refused = read.handoff_silence_epoch().err().unwrap();
    assert_eq!(refused.code, "forbidden");
    drop(read);
    live.stop();
}

#[tokio::test]
async fn hidden_connection_stays_hidden_after_it_ends() {
    use crate::connection_control::private_consultation as private;
    use connect_protocol::events::*;
    for handoff in [false, true] {
        let Prepared { f, lease, .. } = prepared(handoff).await;
        let id = lease.origin().connection_id().to_owned();
        let source = f
            .store
            .bind_session_observation_source(
                &f.keys[1],
                &id,
                "generic",
                "ended-route",
                &[f.pids[1].clone()],
                ObservationCapabilities {
                    transcript: true,
                    ..Default::default()
                },
            )
            .unwrap();
        f.store
            .publish_session_observation(
                &source,
                "ended-event",
                ObservationDraft::Transcript {
                    text: "said while still muted".into(),
                    completeness: TranscriptCompleteness::Interim,
                    turn_id: None,
                    fragment_id: None,
                },
            )
            .unwrap();
        let seen = |index: usize| {
            let reads = f
                .store
                .session_observations(&f.keys[index], &f.cid, "session", Default::default())
                .map(|p| p.observations.len());
            let c = f.store.connection().unwrap();
            let actor = crate::identity::actor_from_connection(&c, &f.keys[index]).unwrap();
            (
                private::visible(&c, &actor, &id).map_err(|e| e.code),
                private::observation_allowed(&c, &id, &[(f.pids[index].clone(), 1)])
                    .map_err(|e| e.code),
                reads.map_err(|e| e.code),
            )
        };
        println!(
            "handoff={handoff} live  target={:?} other={:?}",
            seen(1),
            seen(0)
        );
        lease.retire();
        let (target, other) = (seen(1), seen(0));
        println!("handoff={handoff} ended target={target:?} other={other:?}");
        if handoff {
            assert_ne!(other.2, Ok(1), "the transcript itself must not leak");
            assert_ne!(
                other.0,
                Ok(true),
                "an ended hidden connection became visible"
            );
            assert_eq!(discloses(&f, 0, &id), (false, false));
            assert_eq!(discloses(&f, 1, &id), (true, true));
        }
    }
}

/// A published name whose owner cannot be resolved is refused, not public.
#[tokio::test]
async fn an_unresolvable_connection_owner_discloses_nothing() {
    let Prepared { f, lease, .. } = prepared(false).await;
    let id = lease.origin().connection_id().to_owned();
    assert_eq!(discloses(&f, 0, &id), (true, true));
    lease.retire();
    let owner = f.store.require_runtime_owner().unwrap();
    owner.session_offers.orphan_for_test(&id);
    for member in 0..f.keys.len() {
        assert_eq!(discloses(&f, member, &id), (false, false));
    }
}
