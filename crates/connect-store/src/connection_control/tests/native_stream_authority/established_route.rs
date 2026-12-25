//! Store-only authorization controls using the actual signed origin ledger.
use super::*;
use crate::NativeEstablishedMedia;
use rusqlite::TransactionBehavior;

fn installed(
    store: &Store,
    target: &crate::NativeMediaOrigin,
    source: Option<&crate::NativeMediaOrigin>,
) -> NativeEstablishedMedia<String> {
    store
        .try_install_native_established_media(target, source, |facts| {
            assert_eq!(facts.source().is_some(), source.is_some());
            assert!(facts.expires_at() > crate::now());
            Ok(facts.target().connection.connection_id.clone())
        })
        .unwrap()
}

#[test]
fn established_route_keeps_its_epoch_under_sql_and_matching_metadata_writer() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let packet = route.packet_epoch();
    let held = f.controlled_conversation_writer(0);
    assert!(packet.current());
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    for _ in 0..128 {
        assert!(packet.current());
        assert_eq!(route.admit().unwrap(), origin.connection_id());
    }
    tx.commit().unwrap();
    drop(c);
    drop(held);
    assert!(packet.current());
    let mut operations = f.store.revalidate(&f.keys[0]).unwrap().scope.operations;
    f.set_operations(&f.keys[0], &operations);
    assert!(
        packet.current(),
        "a committed change to the same rights never suspends the installed epoch"
    );
    operations.push("session_history".into());
    f.set_operations(&f.keys[0], &operations);
    assert!(
        packet.current(),
        "credential scope expansion does not suspend an existing route"
    );
    route.retire();
    assert!(
        !packet.current(),
        "local direction/owner retirement fences queued packets"
    );
    assert!(route.admit().is_err());
}

#[test]
fn established_route_rollback_preserves_current_rights_and_committed_revoke_fences_synchronously() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let packet = route.packet_epoch();
    let admin = f.store.revalidate(&f.admin).unwrap();
    // A revocation whose facts cannot commit changes no current authority.
    f.store
        .connection()
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER fixture_revoke_outage BEFORE INSERT ON durable_journal_facts
             BEGIN SELECT RAISE(ABORT,'controlled outage'); END;",
        )
        .unwrap();
    assert!(f.store.revoke(&admin, &f.keys[0]).is_err());
    f.store
        .connection()
        .unwrap()
        .execute_batch("DROP TRIGGER fixture_revoke_outage")
        .unwrap();
    assert!(
        packet.current(),
        "a rolled back revocation has not changed current authority"
    );
    assert!(route.admit().is_ok());
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    assert!(
        !packet.current(),
        "affected epoch must stop before the revocation returns"
    );
    // A committed revocation is final, so the watcher may already have closed
    // the route. Either way nothing is admitted and the route ends.
    assert!(route.admit().is_err());
    assert!(route.is_terminal());
}

#[test]
fn established_route_authority_changes_retire_exact_installed_facts() {
    // The slot's runtime is this process's epoch in the signed attempt. Only a
    // successor process can change it, and it holds no installed route.
    for field in ["key", "participant", "connection"] {
        let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let route = installed(&f.store, &origin, None);
        let packet = route.packet_epoch();
        match field {
            "key" => {
                f.store
                    .execute_provisioning(
                        &f.admin,
                        ProvisioningCommand::RevokeSigningKey {
                            operation_id: "retire-route-key".into(),
                            key_id: request.key_id.clone(),
                            expected_revision: 0,
                        },
                    )
                    .unwrap();
            }
            "participant" => drop(f.remove_member(0)),
            _ => f.retire_offer(&origin),
        }
        assert!(!packet.current(), "{field} left queued media current");
        assert!(route.admit().is_err(), "{field} left installed media open");
    }
}

#[test]
fn established_route_retires_on_public_session_role_change() {
    use connect_protocol::session_control::{Action, Request};
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let packet = route.packet_epoch();
    let session = f
        .store
        .session_view(&f.keys[0], &f.cid, origin.session_id())
        .unwrap();
    f.store
        .execute(
            &f.keys[0],
            &connect_protocol::Operation::SessionControl {
                request: Request {
                    operation_id: "established-media-role-change".into(),
                    conversation_id: f.cid.clone(),
                    session_id: origin.session_id().into(),
                    by_participant: None,
                    expected_revision: Some(session.topology_revision),
                    action: Action::Role {
                        participant_id: origin.participant_id().into(),
                        role: "observer".into(),
                    },
                },
            },
        )
        .unwrap();
    assert!(!packet.current());
    assert!(route.admit().is_err());
}

#[test]
fn established_pair_stops_when_its_source_scope_changes_but_disjoint_route_stays_current() {
    let case = super::data_reads::fixture(1, true);
    let _watcher = case.f.store.start_media_authorization_watcher().unwrap();
    let affected = installed(&case.f.store, &case.target, Some(&case.source));
    let unrelated = installed(&case.f.store, &case.target, None);
    // The source loses the right to send this data, not its connection.
    case.f.drop_operation(&case.f.keys[0], "connection.offer");
    assert!(affected.admit().is_err());
    assert!(unrelated.admit().is_ok());
}

#[test]
fn established_route_expires_with_the_captured_credential_while_sql_is_held() {
    let mut f = Fixture::new();
    let identity = f.store.revalidate(&f.keys[0]).unwrap().identity_id;
    let expiry = crate::now() + 8;
    f.keys[0] = f
        .store
        .issue(&identity, Scope::collaboration(vec!["*".into()]), expiry)
        .unwrap()
        .id;
    let origin = f.retained_offer(0, &f.native_request(600));
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    assert_eq!(route.expires_at(), expiry);
    let packet = route.packet_epoch();
    let held = f.store.connection().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(9);
    while packet.current() && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(route.admit().is_err());
    drop(held);
}

#[test]
fn established_route_same_process_admin_uses_the_original_installation_fence() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    // A handle without the installed owner cannot read or change its people.
    let offline = Store::open_administration(f.store.path(), f.store.limits.clone()).unwrap();
    assert!(offline.revalidate(&f.admin).is_err());
    let installation = f.store.require_runtime_owner().unwrap();
    let admin =
        Store::open_with_ownership(f.store.path(), f.store.limits.clone(), &installation).unwrap();
    let actor = admin.revalidate(&f.admin).unwrap();
    admin.revoke(&actor, &f.keys[0]).unwrap();
    assert!(route.admit().is_err());
    let epoch = f.store.require_runtime_owner().unwrap();
    let identity = admin.create_identity("local-admin-pinned").unwrap();
    assert!(!identity.id.is_empty());
    assert!(std::sync::Arc::ptr_eq(
        &epoch,
        &f.store.require_runtime_owner().unwrap()
    ));
}

#[test]
fn established_route_uses_exact_sealed_preflight_without_sql_or_a_new_read() {
    let (f, request, _, target) = parent_permissions_origin(true, true, false, false, true);
    let (_foreign, _, _, other) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let mut proof = admit(&f, &request).unwrap();
    proof.limit_expiry(crate::now() + 5).unwrap();
    f.store
        .accept_native_stream_with_peer(&f.keys[0], &proof)
        .unwrap();
    let (read, _) = f
        .store
        .native_stream_preflight_media_reads_with_peer(&target, &[], &proof)
        .unwrap();
    let unsealed = f.store.try_native_media_read(&target, None).unwrap();
    let sql = f.store.connection().unwrap();
    assert!(f
        .store
        .try_install_native_established_media_with_read(&target, None, &unsealed, |_| Ok(()))
        .is_err());
    assert!(f
        .store
        .try_install_native_established_media_with_read(&other, None, &read, |_| Ok(()))
        .is_err());
    let route = f
        .store
        .try_install_native_established_media_with_read(&target, None, &read, |facts| {
            assert!(facts.expires_at() > read.expires_at());
            Ok(facts.target().connection.connection_id.clone())
        })
        .unwrap();
    assert_eq!(route.admit().unwrap(), target.connection_id());
    drop(sql);
    drop(unsealed);
    drop(read);
    drop(proof);
    let writer = f.controlled_conversation_writer(0);
    assert_eq!(route.admit().unwrap(), target.connection_id());
    drop(writer);
}

/// Adding a medium leaves the current audio connected
/// (`general-sessions.md`: "An additive live upgrade keeps the original audio
/// Connections").
#[test]
fn a_real_additive_upgrade_keeps_the_established_audio() {
    use connect_protocol::session_control::{Action, Request};
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.engage_session();
    let route = installed(&f.store, &origin, None);
    let epoch = route.packet_epoch();
    assert!(epoch.current());
    let upgraded = f.store.execute(
        &f.keys[0],
        &Operation::SessionControl {
            request: Request {
                operation_id: "live-video-upgrade".into(),
                conversation_id: f.cid.clone(),
                session_id: "session".into(),
                expected_revision: Some(f.runtime_session().session.revision),
                by_participant: None,
                action: Action::Upgrade {
                    media: vec!["video".into()],
                },
            },
        },
    );
    upgraded.unwrap();
    assert_eq!(f.runtime_session().session.media, ["audio", "video"]);
    assert!(epoch.current(), "adding video ended the current audio");
    assert_eq!(route.admit().unwrap(), origin.connection_id());
}

/// Both people signed offers for audio only. Adding video to their Session
/// keeps that audio, but neither may send or receive video on it. Receiving
/// needs a subscription whose new offer that person has answered, as in
/// `production_native_video_subscription_negotiates_real_resources_and_routes_vp8`.
#[test]
fn an_audio_only_connection_gains_no_video_from_an_upgrade() {
    use connect_protocol::session_control::{Action, Request};
    let formats = json!({"audio":["opus"],"video":["vp8"]});
    let mut f = Fixture::with_session(
        ["audio", "video"].map(str::to_owned).to_vec(),
        "voice",
        formats.clone(),
        formats,
    );
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    f.keys[1] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let people = [0, 1].map(|actor| {
        let mut request = f.native_request_for(actor, 600, &format!("person-{actor}"));
        let PeerCommand::NativeConnectionOffer(offer) = &mut request.command else {
            panic!()
        };
        offer.offer["streams_offered"] = json!([{"id":"audio","kind":"audio","direction":"sendrecv","codec_preferences":["opus"]}]);
        super::super::consultation_reads::ready_request(&f, actor, request)
    });
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.engage_session();
    let vp8 = || {
        std::collections::BTreeSet::from(
            [crate::EstablishedRtpFormat::new("video", "vp8").unwrap()],
        )
    };
    let install = |format: std::collections::BTreeSet<_>, source: Option<usize>| {
        let target = usize::from(source.is_some());
        f.store.try_install_native_selected_rtp(
            &people[target],
            source.map(|source| &*people[source]),
            &crate::EstablishedRtpFootprint {
                source: source.map(|_| format.clone()),
                target: format,
            },
            |_| Ok(()),
        )
    };
    let audio = [
        install(audio_rtp("opus"), None).unwrap(),
        install(audio_rtp("opus"), Some(0)).unwrap(),
    ];
    let running = || {
        audio
            .each_ref()
            .map(|route| route.admit().is_ok() && route.packet_epoch().current())
    };
    // Both directions are checked before asserting, so a failure names each.
    let video = || {
        [("send", None), ("receive", Some(0))]
            .map(|(name, source)| (name, install(vp8(), source).err()))
    };
    let refused = [("send", Some("forbidden")), ("receive", Some("forbidden"))];
    let codes = |results: [(&'static str, Option<crate::Error>); 2]| {
        results.map(|(name, error)| (name, error.map(|e| e.code)))
    };
    let refused = refused.map(|(name, code)| (name, code.map(Into::into)));
    assert_eq!(codes(video()), refused, "before the upgrade");
    assert_eq!(running(), [true; 2], "before the upgrade");
    f.store
        .execute(
            &f.keys[0],
            &Operation::SessionControl {
                request: Request {
                    operation_id: "live-video-upgrade".into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    expected_revision: Some(f.runtime_session().session.revision),
                    by_participant: None,
                    action: Action::Upgrade {
                        media: vec!["video".into()],
                    },
                },
            },
        )
        .unwrap();
    assert_eq!(f.runtime_session().session.media, ["audio", "video"]);
    assert_eq!(running(), [true; 2], "adding video ended the audio");
    assert_eq!(
        codes(video()),
        refused,
        "video was permitted on a connection that offered only audio"
    );
}

/// Two people send audio on their own connections, and person 1 also hears
/// person 0. Both accepted video too, but their connections use only audio.
struct TwoPeople {
    f: Fixture,
    people: [std::sync::Arc<crate::NativeMediaOrigin>; 2],
    sending: [NativeEstablishedMedia<()>; 2],
    hearing: NativeEstablishedMedia<()>,
    _watcher: crate::MediaAuthorizationWatcher,
}
impl TwoPeople {
    fn new() -> Self {
        let formats = json!({"audio":["opus","pcmu"],"video":["vp8"],"data":["reliable-ordered"]});
        let mut f = Fixture::with_session(
            ["audio", "video", "data"].map(str::to_owned).to_vec(),
            "voice",
            formats.clone(),
            formats,
        );
        let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        f.keys[1] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
        let people = [0, 1].map(|actor| {
            let request = f.native_request_for(actor, 600, &format!("person-{actor}"));
            super::super::consultation_reads::ready_request(&f, actor, request)
        });
        let watcher = f.store.start_media_authorization_watcher().unwrap();
        let install = |target: usize, source: Option<usize>| {
            f.store
                .try_install_native_selected_rtp(
                    &people[target],
                    source.map(|source| &*people[source]),
                    &crate::EstablishedRtpFootprint {
                        target: audio_rtp("opus"),
                        source: source.map(|_| audio_rtp("opus")),
                    },
                    |_| Ok(()),
                )
                .unwrap()
        };
        let sending = [install(0, None), install(1, None)];
        let hearing = install(1, Some(0));
        let call = Self {
            f,
            people,
            sending,
            hearing,
            _watcher: watcher,
        };
        assert_eq!(call.running(), [true; 3]);
        call
    }
    /// Person 0 sends, person 1 sends, person 1 hears person 0.
    fn running(&self) -> [bool; 3] {
        [&self.sending[0], &self.sending[1], &self.hearing].map(|route| {
            let admitted = route.admit().is_ok();
            assert_eq!(admitted, route.packet_epoch().current());
            admitted
        })
    }
    fn answer<'a>(&self, roster: &'a mut crate::RuntimeRoster, person: usize) -> &'a mut Value {
        accepted(roster, self.people[person].participant_id())
    }
    fn member<'a>(
        &self,
        roster: &'a mut crate::RuntimeRoster,
        person: usize,
    ) -> &'a mut crate::RuntimeRosterMember {
        let id = self.people[person].participant_id();
        roster
            .members
            .iter_mut()
            .find(|m| m.member.participant_id == id)
            .unwrap()
    }
}

/// The first real audio is recorded through an upgrade. A reader refused
/// because its format was withdrawn is woken to record again.
#[test]
fn a_first_real_audio_is_recorded_across_changes_that_end_nobody() {
    use super::flow_facts::{observed, ready};
    let (f, _, leases, call) = signal_fixture::signal_pair_roster();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let second = leases[1].origin().participant_id();
    // This room has no command handler, so the test publishes for its owner.
    let publish = |step: u64, media: &[&str], audio: Value| {
        let mut session = call.session.clone();
        session.media = media.iter().map(|medium| medium.to_string()).collect();
        session.revision += step;
        session.topology_revision += step;
        let members = call.members.iter().map(|m| crate::RuntimeRosterMember {
            invitation: m.invitation.clone(),
            member: m.member.clone(),
            state: m.state.clone(),
            role: m.role.clone(),
            accepted: m.accepted.clone(),
        });
        let mut roster = crate::RuntimeRoster {
            closed: call.closed,
            codec_policy: call.codec_policy.clone(),
            record_retention: call.record_retention.clone(),
            terminal_reason_code: call.terminal_reason_code,
            record_connections: call.record_connections.clone(),
            counterpart_identity: call.counterpart_identity.clone(),
            session,
            reconnect_deadline: call.reconnect_deadline,
            initiator_identity: call.initiator_identity.clone(),
            conversation_k: call.conversation_k,
            conversation_revision: call.conversation_revision,
            tenant: call.tenant.clone(),
            members: members.collect(),
        };
        accepted(&mut roster, second)["audio"] = audio;
        f.store.publish_runtime_roster(roster).unwrap();
    };
    publish(1, &["audio"], json!(["opus", "g.711-mu"]));
    let footprint = crate::EstablishedRtpFootprint {
        target: audio_rtp("opus"),
        source: None,
    };
    let sending = [0, 1].map(|person| {
        let origin = leases[person].origin();
        f.store
            .try_install_native_selected_rtp(origin, None, &footprint, |_| Ok(()))
            .unwrap()
    });
    let running = || sending.each_ref().map(|route| route.admit().is_ok());
    assert_eq!(running(), [true; 2]);
    for (person, change) in ["add video", "withdraw an unused codec"].iter().enumerate() {
        let origin = leases[person].origin();
        let changed = origin.flow_recording_changes().unwrap();
        let read = f.store.try_native_media_read(origin, None).unwrap();
        let audio = [json!(["opus", "g.711-mu"]), json!(["opus"])][person].clone();
        publish(person as u64 + 2, &["audio", "video"], audio);
        assert_eq!(running(), [true; 2], "{change}");
        assert_eq!(read.current(), person == 0, "{change}");
        assert_eq!(ready(&f).len(), person, "{change}");
        let record = |read: &crate::NativeMediaRead| {
            f.store
                .record_native_connection_flow(origin, read, &observed(origin))
        };
        if person == 1 {
            assert!(record(&read).is_err());
        }
        drop(read);
        runtime
            .block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(1), changed).await
            })
            .unwrap_or_else(|_| panic!("{change} woke nobody"));
        record(&f.store.try_native_media_read(origin, None).unwrap()).unwrap();
        assert_eq!(ready(&f).len(), person + 1, "{change}");
        assert_eq!(running(), [true; 2], "{change}");
    }
}

/// When someone else moves to another device, this person's streams move on
/// one revision. A first audio waiting for that revision is recorded again.
#[test]
fn another_persons_device_move_wakes_a_waiting_first_audio() {
    use std::{future::Future, pin::Pin};
    fn woken(wait: Pin<&mut impl Future<Output = ()>>) -> bool {
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        wait.poll(&mut cx).is_ready()
    }
    let (_f, _, leases, _call) = signal_fixture::signal_pair_roster();
    let origin = leases[0].origin();
    let before = origin.retained_stream_revision_for_test().unwrap();
    let waiting = || Box::pin(origin.flow_recording_changes().unwrap());

    let mut unchanged = waiting();
    origin
        .observe_replacement_receiver(before, before, &[])
        .unwrap();
    assert!(origin
        .observe_replacement_receiver(before + 1, before + 2, &[])
        .is_err());
    assert!(!woken(unchanged.as_mut()));

    let mut moved = waiting();
    origin
        .observe_replacement_receiver(before, before + 1, &[])
        .unwrap();
    assert_eq!(
        origin.retained_stream_revision_for_test().unwrap(),
        before + 1
    );
    assert!(woken(moved.as_mut()));
}

#[test]
fn a_change_that_takes_nothing_away_keeps_every_route() {
    for change in [
        "add video",
        "add a codec",
        "withdraw an unused codec",
        "add data",
        "withdraw data",
        "add a person",
        "remove another person",
        "that person returns",
    ] {
        let call = TwoPeople::new();
        let third = call.f.pids[2].clone();
        publish_session(&call.f, |r| {
            r.session.media.retain(|medium| medium != "data");
            match change {
                "add video" => r.session.media.push("video".into()),
                "add a codec" => {
                    let offered = r.session.capabilities_offer.as_mut().unwrap();
                    offered["audio"].as_array_mut().unwrap().push(json!("pcma"));
                    for person in [0, 1] {
                        let audio = &mut call.answer(r, person)["audio"];
                        audio.as_array_mut().unwrap().push(json!("PCMA"));
                    }
                }
                "withdraw an unused codec" => {
                    call.answer(r, 0)["audio"] = json!(["opus"]);
                    call.answer(r, 1)["audio"] = json!(["opus"]);
                }
                "add data" | "withdraw data" => r.session.media.push("data".into()),
                "add a person" => {
                    let mut added = r.members.last().unwrap().member.clone();
                    added.participant_id = "participant-added".into();
                    added.identity_id = "identity-added".into();
                    added.membership_epoch = 1;
                    r.members.push(crate::RuntimeRosterMember {
                        invitation: None,
                        member: added,
                        state: "invited".into(),
                        role: "participant".into(),
                        accepted: None,
                    });
                }
                _ => {
                    let gone = r
                        .members
                        .iter_mut()
                        .find(|m| m.member.participant_id == third)
                        .unwrap();
                    gone.member.active = false;
                    gone.state = "removed".into();
                    gone.accepted = None;
                }
            }
        });
        assert_eq!(call.running(), [true; 3], "{change}");
        // The second half of the two changes that need an earlier state.
        match change {
            "withdraw data" => publish_session(&call.f, |r| {
                r.session.media.retain(|medium| medium != "data");
                for person in [0, 1] {
                    let answer = call.answer(r, person).as_object_mut().unwrap();
                    answer.remove("data").unwrap();
                }
            }),
            "that person returns" => publish_session(&call.f, |r| {
                let back = r
                    .members
                    .iter_mut()
                    .find(|m| m.member.participant_id == third)
                    .unwrap();
                back.member.membership_epoch += 1;
            }),
            _ => continue,
        }
        assert_eq!(call.running(), [true; 3], "{change}, second half");
    }
}

/// The old rule ended a person's connection when anyone else's epoch changed.
/// Only the person whose epoch changed loses theirs now.
#[test]
fn a_changed_epoch_ends_only_that_persons_routes() {
    for (person, left) in [(2, [true; 3]), (0, [false, true, false])] {
        let call = TwoPeople::new();
        let changed = call.f.pids[person].clone();
        publish_session(&call.f, |r| {
            let member = r
                .members
                .iter_mut()
                .find(|m| m.member.participant_id == changed)
                .unwrap();
            member.member.membership_epoch += 1;
        });
        assert_eq!(call.running(), left, "person {person}");
    }
}

/// The same identity as a new participant is a new person here. They get no
/// route and no connection from the participant they were before.
#[test]
fn a_returning_person_does_not_inherit_their_old_connection() {
    for leaves_first in [false, true] {
        let call = TwoPeople::new();
        let old = call.people[0].participant_id().to_owned();
        let queued = call.sending[0].packet_epoch();
        if leaves_first {
            publish_session(&call.f, |r| {
                let gone = call.member(r, 0);
                gone.member.active = false;
                gone.state = "left".into();
                gone.accepted = None;
            });
            assert_eq!(call.running(), [false, true, false]);
        }
        publish_session(&call.f, |r| {
            let member = call.member(r, 0);
            let identity = member.member.identity_id.clone();
            member.member.participant_id = "participant-returned".into();
            assert_eq!(member.member.identity_id, identity);
        });
        let returned = crate::runtime_membership::adapters::roster(
            &call.f.store.connection().unwrap(),
            "session",
        )
        .unwrap();
        assert!(returned
            .iter()
            .any(|m| m.participant == "participant-returned"));
        assert!(!returned.iter().any(|m| m.participant == old));
        assert_eq!(call.running(), [false, true, false], "{leaves_first}");
        assert!(!queued.current());
        // Their old signed connection starts nothing new either.
        assert!(call
            .f
            .store
            .try_install_native_selected_rtp(
                &call.people[0],
                None,
                &crate::EstablishedRtpFootprint {
                    target: audio_rtp("opus"),
                    source: None,
                },
                |_| Ok(()),
            )
            .is_err());
    }
}

/// A person's changed answer is judged format by format, as the Session's
/// media are.
#[test]
fn a_persons_own_changed_answer_ends_only_what_it_withdraws() {
    for (answer, left) in [
        // Everything the routes use is still accepted.
        (json!({"audio":["opus"]}), [true; 3]),
        (
            json!({"data":["reliable-ordered"],"video":["h264","vp8"],"audio":["pcmu","OPUS"]}),
            [true; 3],
        ),
        // Person 0's sending needs opus, and so does person 1 hearing it.
        (
            json!({"audio":["pcmu"],"video":["vp8"]}),
            [false, true, false],
        ),
        (json!({"video":["vp8"]}), [false, true, false]),
        (json!({}), [false, true, false]),
    ] {
        let call = TwoPeople::new();
        publish_session(&call.f, |r| *call.answer(r, 0) = answer.clone());
        assert_eq!(call.running(), left, "{answer}");
    }
}

#[test]
fn the_order_of_the_media_and_codecs_changes_nothing() {
    let call = TwoPeople::new();
    publish_session(&call.f, |r| {
        r.session.media = ["audio", "video", "data"].map(str::to_owned).to_vec();
    });
    assert_eq!(call.running(), [true; 3]);
    publish_session(&call.f, |r| {
        r.session.media = ["data", "video", "audio"].map(str::to_owned).to_vec();
        r.session.capabilities_offer.as_mut().unwrap()["audio"] = json!(["pcmu", "opus"]);
        for person in [0, 1] {
            call.answer(r, person)["audio"] = json!(["pcmu", "opus"]);
        }
    });
    assert_eq!(
        call.f.runtime_session().session.media,
        ["data", "video", "audio"]
    );
    assert_eq!(call.running(), [true; 3]);
}

#[test]
fn a_loss_ends_exactly_the_routes_that_use_it_and_nothing_revives_them() {
    // Still running afterwards: person 0 sends, person 1 sends, person 1
    // hears person 0.
    for (loss, left) in [
        ("audio leaves the Session", [false, false, false]),
        ("the Session offer drops the codec", [false, false, false]),
        ("the offer goes missing", [false, false, false]),
        ("the speaker's answer drops the codec", [false, true, false]),
        (
            "the listener's answer drops the codec",
            [true, false, false],
        ),
        ("the speaker's answer goes missing", [false, true, false]),
        ("an unknown right of the speaker goes", [false, true, false]),
        ("the speaker is removed", [false, true, false]),
        ("the listener is removed", [true, false, false]),
        ("the speaker leaves", [false, true, false]),
        ("the speaker rejoins", [false, true, false]),
        ("the speaker becomes an observer", [false, true, false]),
        ("the listener becomes an observer", [true, false, false]),
        ("the Session ends", [false, false, false]),
    ] {
        let call = TwoPeople::new();
        let queued = [
            call.sending[0].packet_epoch(),
            call.sending[1].packet_epoch(),
            call.hearing.packet_epoch(),
        ];
        if loss == "an unknown right of the speaker goes" {
            let call = TwoPeople::new();
            publish_session(&call.f, |r| call.answer(r, 0)["future"] = json!(["right"]));
            assert_eq!(call.running(), [true; 3]);
            publish_session(&call.f, |_| {});
            assert_eq!(call.running(), left, "{loss}");
            continue;
        }
        publish_session(&call.f, |r| match loss {
            "audio leaves the Session" => r.session.media.retain(|medium| medium != "audio"),
            "the Session offer drops the codec" => {
                r.session.capabilities_offer.as_mut().unwrap()["audio"] = json!(["pcmu"]);
            }
            "the offer goes missing" => r.session.capabilities_offer = None,
            "the speaker's answer drops the codec" => {
                call.answer(r, 0)["audio"] = json!(["pcmu"]);
            }
            "the listener's answer drops the codec" => {
                call.answer(r, 1)["audio"] = json!(["pcmu"]);
            }
            "the speaker's answer goes missing" => call.member(r, 0).accepted = None,
            "the speaker is removed" | "the listener is removed" => {
                let gone = call.member(r, usize::from(loss == "the listener is removed"));
                gone.member.active = false;
                gone.state = "removed".into();
                gone.accepted = None;
            }
            "the speaker leaves" => {
                let gone = call.member(r, 0);
                gone.state = "left".into();
                gone.accepted = None;
            }
            "the speaker rejoins" => call.member(r, 0).member.membership_epoch += 1,
            "the speaker becomes an observer" => call.member(r, 0).role = "observer".into(),
            "the listener becomes an observer" => call.member(r, 1).role = "observer".into(),
            "the Session ends" => r.session.state = "ended".into(),
            _ => unreachable!(),
        });
        assert_eq!(call.running(), left, "{loss}");
        assert_eq!(queued.each_ref().map(|q| q.current()), left, "{loss}");
        for (route, left) in [&call.sending[0], &call.sending[1], &call.hearing]
            .into_iter()
            .zip(left)
        {
            assert_eq!(route.is_terminal(), !left, "{loss}");
        }
        if loss == "the Session ends" {
            continue;
        }
        // Giving the right back starts a new grant. It revives no old one.
        publish_session(&call.f, |_| {});
        assert_eq!(call.running(), left, "{loss}, then restored");
        assert_eq!(queued.each_ref().map(|q| q.current()), left, "{loss}");
    }
}

/// A read in progress names no formats, so any withdrawn format ends it. The
/// next read shows the reduced rights.
#[test]
fn a_temporary_read_ends_with_any_withdrawn_format() {
    let call = TwoPeople::new();
    let read = |person: usize| {
        call.f
            .store
            .try_native_media_read(&call.people[person], None)
    };
    let held = [read(0).unwrap(), read(1).unwrap()];
    publish_session(&call.f, |r| call.answer(r, 0)["audio"] = json!(["opus"]));
    assert!(
        !held[0].current(),
        "a read outlived the format it was given"
    );
    assert!(held[1].current(), "another person's read ended");
    assert_eq!(call.running(), [true; 3]);
    let next = read(0).unwrap();
    assert_eq!(
        next.target().accepted_capabilities["audio"],
        json!(["opus"])
    );
}

#[test]
fn established_route_preserves_additive_codec_changes_and_stops_on_effective_loss() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let epoch = route.packet_epoch();
    publish_session(&f, |r| {
        let offered = r.session.capabilities_offer.as_mut().unwrap();
        offered["audio"]
            .as_array_mut()
            .unwrap()
            .push(json!("g.711-mu"));
        let own = accepted(r, origin.participant_id());
        own["audio"].as_array_mut().unwrap().push(json!("PCMU"));
    });
    assert_eq!(
        f.runtime_session()
            .session
            .capabilities_offer
            .as_ref()
            .unwrap()["audio"],
        json!(["opus", "g.711-mu"])
    );
    assert!(
        epoch.current(),
        "pure format expansion must never suspend the incumbent"
    );
    assert!(route.admit().is_ok());

    for fact in ["session-media", "session-offer", "accepted-codec"] {
        let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let route = installed(&f.store, &origin, None);
        let epoch = route.packet_epoch();
        assert!(epoch.current());
        publish_session(&f, |r| match fact {
            "session-media" => r.session.media = vec!["video".into()],
            "session-offer" => {
                let offered = r.session.capabilities_offer.as_mut().unwrap();
                offered.as_object_mut().unwrap().remove("audio").unwrap();
            }
            _ => {
                let own = accepted(r, origin.participant_id());
                own.as_object_mut().unwrap().remove("audio").unwrap();
            }
        });
        assert!(!epoch.current(), "{fact} did not fence the active epoch");
        assert!(
            route.is_terminal(),
            "{fact} did not retire the affected route"
        );
    }
}

#[test]
fn established_audio_video_epoch_remains_current_through_data_only_reduction() {
    let capabilities = json!({"audio":["opus"],"video":["vp8"],"data":["reliable-ordered"]});
    let f = Fixture::with_session(
        ["audio", "video", "data"].map(str::to_owned).to_vec(),
        "mixed",
        capabilities.clone(),
        capabilities,
    );
    let mut request = f.native_request(600);
    let crate::PeerCommand::NativeConnectionOffer(intent) = &mut request.command else {
        panic!("fixture requires a Native connection offer");
    };
    intent.offer["streams_offered"].as_array_mut().unwrap().extend([
        json!({"id":"camera","kind":"video","direction":"sendrecv","codec_preferences":["vp8"]}),
        json!({"id":"application","kind":"data","direction":"sendonly","codec_preferences":["json"]}),
    ]);
    intent.offer["capabilities"]["data_protocols"] = json!(["json"]);
    let origin = super::super::consultation_reads::ready_request(&f, 0, request);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let installed = f
        .store
        .try_install_native_established_media(&origin, None, |facts| {
            let target = facts.target();
            assert_eq!(
                target.session.session.media,
                ["audio", "data", "screen", "video"]
            );
            assert_eq!(target.accepted_capabilities["audio"], json!(["opus"]));
            assert_eq!(target.accepted_capabilities["video"], json!(["vp8"]));
            assert_eq!(
                target.accepted_capabilities["data"],
                json!(["reliable-ordered"])
            );
            for medium in ["audio", "video", "data"] {
                assert!(target.offer["streams_offered"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|stream| stream["kind"] == medium));
            }
            Ok(target.runtime_connection_id.clone())
        })
        .unwrap();
    let epoch = installed.packet_epoch();
    let reduced = next_roster(&f, |r| {
        r.session.media.retain(|medium| medium != "data");
        let offered = r.session.capabilities_offer.as_mut().unwrap();
        offered.as_object_mut().unwrap().remove("data").unwrap();
        let own = accepted(r, origin.participant_id());
        own.as_object_mut().unwrap().remove("data").unwrap();
    });
    let held = f.controlled_conversation_writer(0);
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    for _ in 0..128 {
        assert!(epoch.current());
        assert_eq!(installed.admit().unwrap(), origin.runtime_connection_id());
    }
    f.store.publish_runtime_roster(reduced).unwrap();
    assert!(
        epoch.current(),
        "Data-only reduction must leave the RTP epoch current while SQL and signaling are still held"
    );
    assert_eq!(installed.admit().unwrap(), origin.runtime_connection_id());
    tx.commit().unwrap();
    drop(c);
    drop(held);
    assert_eq!(
        f.runtime_session().session.media,
        ["audio", "screen", "video"]
    );
    assert!(epoch.current());
    assert!(!installed.is_terminal());
}

fn audio_rtp(codec: &str) -> std::collections::BTreeSet<crate::EstablishedRtpFormat> {
    [crate::EstablishedRtpFormat::new("audio", codec).unwrap()].into()
}

#[test]
fn selected_rtp_ignores_an_unused_codec_and_fences_only_transcoded_receiver_codec() {
    let formats = json!({"audio":["opus","pcmu","pcma"]});
    let mut f = Fixture::with_session(
        vec!["audio".into(), "video".into()],
        "voice",
        formats.clone(),
        formats,
    );
    let identity = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    f.keys[1] = f
        .store
        .issue(&identity, scope, crate::now() + 600)
        .unwrap()
        .id;
    let source_request = f.native_request_for(0, 600, "opus-publisher");
    let mut target_request = f.native_request_for(1, 600, "g711-receiver");
    let PeerCommand::NativeConnectionOffer(offer) = &mut target_request.command else {
        panic!("fixture requires a Native connection offer");
    };
    offer.offer["streams_offered"][0]["codec_preferences"] = json!(["pcmu"]);
    let source = super::super::consultation_reads::ready_request(&f, 0, source_request);
    let target = super::super::consultation_reads::ready_request(&f, 1, target_request);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let pair = f
        .store
        .try_install_native_selected_rtp(
            &target,
            Some(&source),
            &crate::EstablishedRtpFootprint {
                target: audio_rtp("g.711-mu"),
                source: Some(audio_rtp("Opus")),
            },
            |facts| Ok(facts.target().runtime_connection_id.clone()),
        )
        .unwrap();
    let unary = f
        .store
        .try_install_native_selected_rtp(
            &source,
            None,
            &crate::EstablishedRtpFootprint {
                target: audio_rtp("opus"),
                source: None,
            },
            |_| Ok(()),
        )
        .unwrap();
    let epoch = pair.packet_epoch();
    let receiver = |audio: serde_json::Value| {
        next_roster(&f, |r| {
            r.session.capabilities_offer = Some(json!({"audio":["opus","g.711-mu"]}));
            *accepted(r, target.participant_id()) = json!({ "audio": audio });
        })
    };
    // PCMA, which no installed route uses, goes from the Session and from the
    // receiver while signaling holds the Conversation and SQL.
    let unused = receiver(json!(["opus", "PCMU"]));
    {
        let writer = f.controlled_conversation_writer(1);
        let mut c = f.store.connection_with_authority(&writer).unwrap();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        f.store.publish_runtime_roster(unused).unwrap();
        for _ in 0..32 {
            assert_eq!(pair.admit().unwrap(), target.runtime_connection_id());
            assert!(unary.admit().is_ok());
        }
        tx.commit().unwrap();
    }
    assert!(
        epoch.current(),
        "unused PCMA loss leaves the selected epoch current during held SQL"
    );
    assert!(unary.admit().is_ok());

    // A publication the owner refuses changes nothing.
    let mut stale = receiver(json!(["opus"]));
    stale.session.topology_revision -= 2;
    assert!(f.store.publish_runtime_roster(stale).is_err());
    assert!(
        epoch.current(),
        "a refused publication preserves the exact original epoch"
    );
    assert_eq!(pair.admit().unwrap(), target.runtime_connection_id());

    f.store
        .publish_runtime_roster(receiver(json!(["opus"])))
        .unwrap();
    assert!(
        !epoch.current(),
        "true loss of the selected receiver codec fences the pair synchronously"
    );
    assert!(
        unary.admit().is_ok(),
        "the distinct publisher codec stays admitted"
    );
    assert!(pair.is_terminal());

    // A different exact grant can replace the retired epoch, and a second
    // loss must fence it as well.
    f.store
        .publish_runtime_roster(receiver(json!(["opus", "PCMU"])))
        .unwrap();
    assert!(!epoch.current(), "a new grant revived the retired epoch");
    let pair = f
        .store
        .try_install_native_selected_rtp(
            &target,
            Some(&source),
            &crate::EstablishedRtpFootprint {
                target: audio_rtp("g.711-mu"),
                source: Some(audio_rtp("opus")),
            },
            |_| Ok(()),
        )
        .unwrap();
    assert!(pair.admit().is_ok());
    f.store
        .publish_runtime_roster(receiver(json!(["opus"])))
        .unwrap();
    assert!(
        pair.admit().is_err(),
        "the second loss fences the replacement grant"
    );
    assert!(unary.admit().is_ok());
}

/// Both offers belong to the Session owner, as every mounted public offer
/// does, so each route carries the live role its media was granted under.
#[test]
fn a_demoted_session_publisher_loses_its_installed_routes() {
    use connect_protocol::session_control::{Action, Request};
    let (f, leases) = signal_fixture::commanded_pair();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let origins = [leases[0].origin(), leases[1].origin()];
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let publish = crate::EstablishedRtpFootprint {
        target: audio,
        source: None,
    };
    let install = |of: usize| {
        f.store
            .try_install_native_selected_rtp(origins[of], None, &publish, |_| Ok(()))
            .unwrap()
    };
    let (demoted, other) = (install(1), install(0));
    assert!(demoted.admit().is_ok() && demoted.packet_epoch().current());
    assert!(other.admit().is_ok() && other.packet_epoch().current());
    let queued = demoted.packet_epoch();
    let set = |id: &str, role: &str| {
        let revision = f
            .store
            .session_view(&f.keys[0], &f.cid, "session")
            .unwrap()
            .topology_revision;
        f.store
            .run_routed_session_command(
                &f.keys[0],
                Request {
                    operation_id: id.into(),
                    conversation_id: f.cid.clone(),
                    session_id: "session".into(),
                    by_participant: None,
                    expected_revision: Some(revision),
                    action: Action::Role {
                        participant_id: origins[1].participant_id().into(),
                        role: role.into(),
                    },
                },
            )
            .unwrap();
    };
    set("demote", "observer");
    assert!(
        !queued.current(),
        "queued media outlived the publisher role"
    );
    assert!(demoted.admit().is_err());
    assert!(
        other.admit().is_ok(),
        "an unchanged publisher lost its route"
    );
    assert!(install(1).admit().is_err(), "an observer may not publish");
    set("restore", "participant");
    assert!(!queued.current(), "a restored role revived queued media");
    assert!(demoted.admit().is_err());
    assert!(install(1).admit().is_ok());
    // The role changes after this installation read the old one.
    let late = f
        .store
        .try_install_native_selected_rtp(origins[1], None, &publish, |_| {
            set("demote-during-installation", "observer");
            Ok(())
        });
    assert!(
        late.map_or(true, |route| route.admit().is_err()),
        "an installation outlived the role it read"
    );
}
