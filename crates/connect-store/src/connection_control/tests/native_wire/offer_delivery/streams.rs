//! Reading the current streams of connections that the Session owner holds.
//! Signed offers and the real journal, with controlled readiness. No media.
use super::*;
use crate::connection_control::tests::{consultation_audiences, consultation_reads};
use crate::{AuthorityWait, PeerAuthorityRequest, SessionOfferLease};
use connect_durable::{self as durable, device_ledger::EndedStream};
use connect_protocol::{
    events::{ConnectionState, SnapshotItem, SnapshotPage, StreamState},
    native_audience::AudienceStreamState,
    native_streams::CodecBinding,
};
use serde_json::{json, Value};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

mod handover;
mod just_completed;
mod later_pages;

const REVISION: u64 = 5;

struct Offered {
    lease: SessionOfferLease,
    row: durable::OperationRecord,
    audience: Arc<crate::OfferAudience>,
}

fn binding(id: &str) -> CodecBinding {
    CodecBinding {
        stream_id: id.into(),
        medium: "audio".into(),
        direction: "sendrecv".into(),
        codec: json!({"name":"opus","params":{"sample_rate":48000,"channels":2}}),
        stream_local_id: 1,
        stream_generation: 1,
        connection_generation: 1,
    }
}

fn ready_fixture() -> Fixture {
    let f = Fixture::new();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    f
}

/// Everything a snapshot read needs, before or after a restart.
struct Reader<'a> {
    store: &'a crate::Store,
    keys: &'a [String],
    cid: &'a str,
}
fn reader(f: &Fixture) -> Reader<'_> {
    Reader {
        store: &f.store,
        keys: &f.keys,
        cid: &f.cid,
    }
}

/// Read again from another process on the same installation. Nothing live
/// survives.
fn after_restart(f: Fixture, check: impl FnOnce(&Reader<'_>)) {
    let (keys, cid) = (f.keys.clone(), f.cid.clone());
    let previous = f.store.runtime_epoch().to_owned();
    let next = f.restart();
    assert_ne!(next.store.runtime_epoch(), previous);
    check(&Reader {
        store: &next.store,
        keys: &keys,
        cid: &cid,
    });
}

fn allow_handoff(f: &mut Fixture, member: usize) {
    let identity = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.handoff".into());
    f.keys[member] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
}

/// Admit, dispatch and settle one signed offer, then publish its readiness.
async fn offer(
    f: &Fixture,
    member: usize,
    request: &PeerAuthorityRequest,
    details: Value,
    bindings: Option<&[CodecBinding]>,
) -> Offered {
    offer_then(f, member, request, details, bindings, |_| {}).await
}

/// `recorded` runs once the completion is durable and before the connection
/// is listed.
async fn offer_then(
    f: &Fixture,
    member: usize,
    request: &PeerAuthorityRequest,
    details: Value,
    bindings: Option<&[CodecBinding]>,
    recorded: impl FnOnce(&SessionOfferLease),
) -> Offered {
    let writer = issuer::writer(f);
    let wait = AuthorityWait::new(Duration::from_secs(1));
    let proof = f.store.admit_session_offer_peer(request, &wait).unwrap();
    let plan = f.store.plan_session_offer(&f.keys[member], &proof).unwrap();
    let audience = plan.audience().unwrap();
    let recipients = audience.journal_recipients().unwrap();
    let (tenant, principal) = plan.keys().unwrap();
    let owner = durable::PrincipalKey::new(durable::TenantKey::new(tenant), principal);
    let view = plan.view().clone();
    let actor = view.session.actor.clone();
    let intent = plan.intent().clone();
    let names = plan.recipients().to_vec();
    let id = intent.connection_id.clone();
    let mut request_digest = [0; 32];
    hex::decode_to_slice(plan.digest().unwrap(), &mut request_digest).unwrap();
    let digest = durable::offer_audience_digest(&request_digest, &names);
    let source = durable::OperationSource {
        conversation_id: intent.conversation_id.clone(),
        session_id: intent.session_id.clone(),
        connection_id: Some(intent.connection_id.clone()),
        expected_revision: intent.expected_revision,
        authority: Some(durable::OperationAuthority::Offer(
            durable::OfferAuthority {
                actor_participant_id: actor.participant_id.clone(),
                actor_epoch: actor.membership_epoch,
                initiator_identity: actor.identity_id.clone(),
            },
        )),
    };
    let event = move |revision: u64, body: &Value| {
        RuntimeJournalEntry::operation(
            format!("rt-{}-{revision}-0", body["record_id"].as_str().unwrap()),
            actor.identity_id.clone(),
            actor.conversation_id.clone(),
            if revision == 1 {
                "operation_accepted"
            } else {
                "operation_updated"
            }
            .into(),
            body.to_string(),
            revision,
            Some((actor.participant_id.clone(), actor.membership_epoch)),
        )
    };
    let until = proof.expires_at().min(crate::now() + 60) * 1000;
    let ids = writer.ids().clone();
    let accepted = event.clone();
    let unit = f.store.runtime_journal_unit().unwrap();
    let (handle, mut body) = writer
        .write_retained(move |tx| {
            let durable::Accept::New(handle) = tx.accept_device_with_source(
                durable::AcceptIntent {
                    owner,
                    command: durable::Command::ConnectionOffer,
                    operation_id: intent.operation_id.as_bytes(),
                    digest: &digest,
                    session: None,
                    terminal_reserve: Some(1 + names.len() as u16),
                    journal: Some(view.session.conversation_k),
                    expires_at: Some(until),
                },
                &source,
                durable::device_ledger::Scope {
                    target: Some((&view.connection.endpoint_id, &view.device_id)),
                    request_digest: &request_digest,
                    subjects: &names,
                    recipients: Some(&recipients),
                },
            )?
            else {
                panic!("duplicate test offer")
            };
            let body = json!({
                "record_id":ids.encode(handle.op()),"operation_id":intent.operation_id,
                "session_id":intent.session_id,"connection_id":intent.connection_id,
                "command_type":"connection.offer","accepted_revision":handle.revision(),
                "state":"accepted","offer_subjects":names
            });
            tx.append_transition_journal(&[accepted(handle.revision(), &body)])?;
            Ok((handle, body))
        })
        .await
        .unwrap()
        .value;
    drop(unit);
    let (issued, effect) = writer
        .write_retained(move |tx| {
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
        .value;
    let dispatch = writer.claim_offer(&issued, effect).unwrap();
    let lease = f
        .store
        .session_offer_lease(&plan, &proof, dispatch)
        .unwrap();
    drop(proof);
    let wait = AuthorityWait::new(Duration::from_secs(1));
    let activation = f
        .store
        .resume_session_offer(&f.keys[member], &lease, &wait)
        .unwrap();
    let before = streams(&all(&reader(f), member));
    assert!(
        !before.iter().any(|s| s.connection_id.as_ref() == Some(&id)),
        "nothing before Ready"
    );
    let ids = writer.ids().clone();
    let group = audience.clone();
    let mut outcome = details;
    outcome["streams"] = json!(["audio"]);
    if outcome["stream_revision"].is_null() {
        outcome["stream_revision"] = json!(REVISION);
    }
    outcome["participant_revision"] = json!(1);
    body.as_object_mut().unwrap().remove("offer_subjects");
    body["state"] = json!("completed");
    let unit = f.store.runtime_journal_unit().unwrap();
    let row = writer
        .write_retained(move |tx| {
            let bytes = outcome.to_string().into_bytes();
            let row = tx.finish_kept(&issued, durable::Outcome::Succeeded(Some(&bytes)))?;
            tx.settle_effect(effect, durable::Settlement::Confirmed, None)?;
            tx.record_device_registration(&row, 1)?;
            let mut events = vec![event(row.revision, &body)];
            events.extend(group.connection_events(&ids, &row, None).unwrap());
            tx.append_transition_journal(&events)?;
            Ok(row)
        })
        .await
        .unwrap()
        .value;
    drop(unit);
    // The service keeps this until the connection is listed. Without it a
    // test sees which authority its own readers hold.
    drop(activation);
    recorded(&lease);
    if lease.current() {
        lease.publish_ready_with(&row, bindings).unwrap();
    }
    Offered {
        lease,
        row,
        audience,
    }
}

/// End the physical connection and record how its streams ended.
async fn release(f: &Fixture, offered: &Offered) -> Vec<EndedStream> {
    offered.lease.retire();
    let ended = offered.lease.ended_streams().unwrap();
    let writer = issuer::writer(f);
    let events = offered
        .audience
        .connection_events(writer.ids(), &offered.row, Some((2, 2)))
        .unwrap();
    let (row, streams) = (offered.row.clone(), ended.clone());
    let unit = f.store.runtime_journal_unit().unwrap();
    let done = writer
        .write(move |tx| {
            let step = tx.retire_device_with(&row, 2, 2, events.len(), &streams)?;
            assert_eq!(step, durable::device_ledger::Retirement::Append);
            tx.append_transition_journal(&events)
        })
        .await
        .unwrap();
    drop(unit);
    assert_eq!(
        done.cost.data_statements(),
        2,
        "one fact and its deliveries"
    );
    ended
}

fn page(f: &Reader<'_>, key: &str, token: Option<String>, limit: u32) -> SnapshotPage {
    f.store
        .conversation_snapshot(
            key,
            f.cid,
            SnapshotQuery {
                page: token,
                limit: Some(limit),
            },
        )
        .unwrap()
}

/// The same snapshot in one page and one item at a time.
fn snapshot(f: &Reader<'_>, key: &str) -> Vec<SnapshotItem> {
    let whole = page(f, key, None, 100);
    assert!(whole.next.is_none());
    let mut single = Vec::new();
    let mut token = None;
    loop {
        let next = page(f, key, token, 1);
        single.extend(next.items);
        token = next.next;
        if token.is_none() {
            break;
        }
    }
    let text = |items: &[SnapshotItem]| serde_json::to_value(items).unwrap();
    assert_eq!(text(&single), text(&whole.items), "later pages differ");
    whole.items
}
fn all(f: &Reader<'_>, member: usize) -> Vec<SnapshotItem> {
    snapshot(f, &f.keys[member])
}

fn connections(items: &[SnapshotItem]) -> Vec<ConnectionState> {
    items
        .iter()
        .filter_map(|item| match item {
            SnapshotItem::Connection(v) => Some(v.clone()),
            _ => None,
        })
        .collect()
}
fn streams(items: &[SnapshotItem]) -> Vec<StreamState> {
    let mut parent: Option<&ConnectionState> = None;
    let mut found = Vec::new();
    for item in items {
        match item {
            SnapshotItem::Connection(v) => parent = Some(v),
            SnapshotItem::Stream(v) => {
                let owner = parent.expect("a stream follows its connection");
                assert_eq!(v.connection_id.as_ref(), Some(&owner.connection_id));
                assert_eq!(v.participant_id, owner.participant_id);
                assert_eq!(v.session_id, owner.session_id);
                found.push(v.clone());
            }
            _ => parent = None,
        }
    }
    found
}
fn brief(items: &[SnapshotItem]) -> Vec<(String, String, u64)> {
    streams(items)
        .into_iter()
        .map(|s| (s.stream_id, s.state, s.revision))
        .collect()
}
fn row(state: &str, revision: u64) -> Vec<(String, String, u64)> {
    vec![("audio".into(), state.into(), revision)]
}

/// Members whose own credential cannot see the connection's owner, or no
/// Session at all.
fn narrow(f: &Fixture) -> [String; 2] {
    let identity = |n: usize| f.store.revalidate(&f.keys[n]).unwrap().identity_id;
    let mut blind = Scope::collaboration(vec!["*".into()]);
    blind.operations.retain(|action| action != "session_get");
    [Scope::collaboration(vec![identity(0)]), blind].map(|scope| {
        f.store
            .issue(&identity(2), scope, crate::now() + 600)
            .unwrap()
            .id
    })
}

#[tokio::test]
async fn members_read_live_streams_from_the_session_owner_on_every_page() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "streams");
    let offered = offer(&f, 1, &request, json!({}), Some(&[binding("audio")])).await;
    let id = offered.lease.origin().connection_id().to_owned();
    let narrow = narrow(&f);
    for member in 0..f.keys.len() {
        let items = all(&reader(&f), member);
        assert_eq!(brief(&items), row("negotiated", 1), "member {member}");
        assert_eq!(connections(&items)[0].stream_revision, Some(REVISION));
    }
    for key in &narrow {
        assert!(streams(&snapshot(&reader(&f), key)).is_empty());
    }
    // A handoff moved this receiver's gate. Its own revision is separate.
    let owner = f.store.require_runtime_owner().unwrap();
    let paused = [AudienceStreamState {
        stream_id: "audio".into(),
        stream_generation: 1,
        state: "paused".into(),
    }];
    let offers = &owner.session_offers;
    offers.audience_applied("session", &id, REVISION + 1, REVISION + 2, &paused);
    assert_eq!(
        brief(&all(&reader(&f), 0)),
        row("negotiated", 1),
        "a stale change"
    );
    offers.audience_applied("session", &id, REVISION, REVISION + 1, &paused);
    let items = all(&reader(&f), 0);
    assert_eq!(brief(&items), row("paused", 2));
    assert_eq!(connections(&items)[0].stream_revision, Some(REVISION + 1));
    // A page frozen before the end cannot show the stream as still live.
    let mut next = page(&reader(&f), &f.keys[0], None, 1);
    while connections(&next.items).is_empty() {
        next = page(&reader(&f), &f.keys[0], next.next, 1);
    }
    offered.lease.retire();
    assert!(next.has_more);
    let last = page(&reader(&f), &f.keys[0], next.next, 100);
    assert!(!last
        .items
        .iter()
        .any(|item| matches!(item, SnapshotItem::Stream(_))));
    assert!(streams(&all(&reader(&f), 0)).is_empty());
    assert_eq!(f.count("native_stream_snapshots"), 0);
}

#[tokio::test]
async fn a_ready_connection_without_captured_bindings_lists_no_invented_stream() {
    let f = ready_fixture();
    let request = f.native_request_for(1, 600, "bare");
    let offered = offer(&f, 1, &request, json!({}), None).await;
    let items = all(&reader(&f), 0);
    assert_eq!(connections(&items)[0].state, "ready");
    assert!(streams(&items).is_empty());
    assert!(release(&f, &offered).await.is_empty());
    let items = all(&reader(&f), 0);
    assert_eq!(connections(&items)[0].state, "retired");
    assert!(streams(&items).is_empty());
}

#[tokio::test]
async fn ended_streams_keep_their_final_state_after_a_restart() {
    for released in [true, false] {
        let f = ready_fixture();
        let request = f.native_request_for(1, 600, "ended");
        let offered = offer(&f, 1, &request, json!({}), Some(&[binding("audio")])).await;
        let narrow = narrow(&f);
        let expected = if released {
            let ended = release(&f, &offered).await;
            assert_eq!(ended.len(), 1);
            row("ended", 2)
        } else {
            // Nobody saw the end, so nobody may claim how the stream ended.
            vec![]
        };
        let check = |f: &Reader<'_>| {
            for member in 0..f.keys.len() {
                let items = all(f, member);
                let parent = &connections(&items)[0];
                assert_eq!((parent.state.as_str(), parent.revision), ("retired", 2));
                assert_eq!(parent.stream_revision, None);
                assert_eq!(brief(&items), expected, "member {member}");
            }
            for key in &narrow {
                assert!(streams(&snapshot(f, key)).is_empty());
            }
        };
        if released {
            check(&reader(&f));
        }
        drop(offered);
        after_restart(f, check);
    }
}

#[tokio::test]
async fn streams_of_a_hidden_handoff_preparation_are_shown_only_to_its_target() {
    let mut f = ready_fixture();
    allow_handoff(&mut f, 1);
    let mut request = f.native_request_for(1, 600, "muted");
    let crate::PeerCommand::NativeConnectionOffer(wire) = &mut request.command else {
        panic!()
    };
    let profile = "connect-handoff-preparation-v1";
    wire.offer["handoff_preparation"] = json!({ "profile": profile });
    let details = json!({"handoff_preparation":{"profile":profile,"prepared_muted":true}});
    let hidden = offer(&f, 1, &request, details, Some(&[binding("audio")])).await;
    let only_target = |f: &Reader<'_>, expected: &[(String, String, u64)]| {
        for member in 0..f.keys.len() {
            let items = all(f, member);
            if member == 1 {
                assert_eq!(brief(&items), expected);
            } else {
                assert!(connections(&items).is_empty(), "member {member}");
                assert!(streams(&items).is_empty(), "member {member}");
            }
        }
    };
    only_target(&reader(&f), &row("negotiated", 1));
    release(&f, &hidden).await;
    only_target(&reader(&f), &row("ended", 2));
    drop(hidden);
    after_restart(f, |f| only_target(f, &row("ended", 2)));
}

#[test]
fn streams_of_a_private_consultation_are_shown_only_to_its_two_members() {
    let (f, _sources, _, original) = consultation_reads::fixture();
    let request = consultation_audiences::candidate_request(&f, &original, "private", 2);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let details = json!({"private_consultation":{
        "profile":"connect-private-audio-v1",
        "operation_record_id":original.record_id(),
        "prepared_muted":true
    }});
    let private = runtime.block_on(offer(&f, 2, &request, details, Some(&[binding("audio")])));
    let id = private.lease.origin().connection_id().to_owned();
    let seen = |f: &Reader<'_>| {
        [0, 1, 2].map(|member| {
            let items = all(f, member);
            let parent = connections(&items)
                .into_iter()
                .find(|c| c.connection_id == id)
                .map(|c| c.state);
            let state = streams(&items)
                .into_iter()
                .find(|s| s.connection_id.as_ref() == Some(&id))
                .map(|s| s.state);
            (parent, state)
        })
    };
    let shown = |parent: &str, stream: &str| (Some(parent.to_string()), Some(stream.to_string()));
    let live = shown("ready", "negotiated");
    assert_eq!(seen(&reader(&f)), [live.clone(), (None, None), live]);
    a_moved_leg_stays_private(&f, &id);
    runtime.block_on(release(&f, &private));
    let ended = shown("retired", "ended");
    assert_eq!(seen(&reader(&f)), [ended.clone(), (None, None), ended]);
}

/// Twice moved to a new device, live and then ended. The new connections have
/// new names, and the member who was not asked sees none of them.
fn a_moved_leg_stays_private(f: &Fixture, id: &str) {
    let source = connections(&all(&reader(f), 2))
        .into_iter()
        .find(|c| c.connection_id == id)
        .unwrap();
    let owner = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let phase = Arc::new(AtomicUsize::new(1));
    let read = phase.clone();
    let original = id.to_owned();
    f.store
        .install_runtime_publications(
            move |_, _, _| {
                let phase = read.load(Ordering::Acquire);
                let cut = |n: u64, name: &str, old: &str, live: bool| crate::RuntimePublication {
                    topology_revision: 100 + n,
                    target: ConnectionState {
                        connection_id: name.into(),
                        generation: source.generation + n,
                        revision: 2,
                        replaces: Some(old.into()),
                        ..source.clone()
                    },
                    current_identity: live.then(|| owner.clone()),
                    claimed_candidate: false,
                };
                Ok(Some(match phase {
                    0 => vec![],
                    1 => vec![cut(1, "moved", &original, true)],
                    n => vec![
                        cut(1, "moved", &original, false),
                        cut(2, "moved-again", "moved", n == 2),
                    ],
                }))
            },
            |_, _, _| panic!("a live snapshot never reads receipts"),
        )
        .unwrap();
    for (step, name) in [(1, "moved"), (2, "moved-again"), (3, "moved-again")] {
        phase.store(step, Ordering::Release);
        for (member, asked) in [(0, true), (1, false), (2, true)] {
            let items = all(&reader(f), member);
            let shown = connections(&items).iter().any(|c| c.connection_id == name);
            assert_eq!(shown, asked, "step {step}, member {member}");
            if !asked {
                let hidden = [id, "moved", "moved-again"];
                assert!(!connections(&items)
                    .iter()
                    .any(|c| hidden.contains(&c.connection_id.as_str())));
            }
        }
    }
    phase.store(0, Ordering::Release);
}
