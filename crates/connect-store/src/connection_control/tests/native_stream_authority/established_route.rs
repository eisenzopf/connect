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
    tx.execute(
        "UPDATE conversations SET metadata_json='{}' WHERE id=?1",
        [&f.cid],
    )
    .unwrap();
    tx.execute(
        "UPDATE participants SET active=active WHERE participant_id=?1",
        [&f.pids[0]],
    )
    .unwrap();
    for _ in 0..128 {
        assert!(packet.current());
        assert_eq!(route.admit().unwrap(), origin.connection_id());
    }
    tx.commit().unwrap();
    assert!(
        packet.current(),
        "same-rights commit never suspends the installed epoch"
    );
    drop(c);
    drop(held);
    assert!(packet.current());
    let c = f.change_fixture();
    c.execute("UPDATE credentials SET operations=json_insert(operations,'$[#]','unrelated.read') WHERE id=?1", [&f.keys[0]]).unwrap();
    assert!(
        packet.current(),
        "credential scope expansion does not suspend an existing route"
    );
    drop(c);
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
    {
        let mut c = f.change_fixture();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]])
            .unwrap();
        assert!(
            packet.current(),
            "provisional SQL has not changed current authority"
        );
        tx.rollback().unwrap();
        assert!(packet.current());
    }
    assert!(route.admit().is_ok());
    {
        let mut c = f.change_fixture();
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]])
            .unwrap();
        tx.commit().unwrap();
        assert!(
            !packet.current(),
            "affected epoch must stop before SQL proof is released"
        );
        assert!(
            !route.is_terminal(),
            "reconcile the committed rights before permanent cleanup"
        );
    }
    assert!(route.admit().is_err());
    assert!(route.is_terminal());
}

#[test]
fn established_route_authority_changes_retire_exact_installed_facts() {
    for field in ["key", "participant", "connection", "runtime"] {
        let (f, request, _, origin) = parent_permissions_origin(true, true, false, false, true);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let route = installed(&f.store, &origin, None);
        let packet = route.packet_epoch();
        let (sql, key) = match field {
            "key" => (
                "UPDATE peer_signing_keys SET revoked=1 WHERE key_id=?1",
                request.key_id.as_str(),
            ),
            "participant" => (
                "UPDATE participants SET active=0 WHERE participant_id=?1",
                f.pids[0].as_str(),
            ),
            "connection" => (
                "UPDATE connections SET state='retired' WHERE id=?1",
                origin.connection_id(),
            ),
            "runtime" => (
                "UPDATE connections SET observed_runtime_id='superseded' WHERE id=?1",
                origin.connection_id(),
            ),
            _ => unreachable!(),
        };
        assert_eq!(
            f.change_fixture().execute(sql, [key]).unwrap(),
            1,
            "{field}"
        );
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
    case.f
        .change_fixture()
        .execute(
            "UPDATE credentials SET recipients='[]' WHERE id=?1",
            [&case.f.keys[0]],
        )
        .unwrap();
    assert!(affected.admit().is_err());
    assert!(unrelated.admit().is_ok());
}

#[test]
fn established_route_expires_with_the_captured_credential_while_sql_is_held() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let expiry = crate::now() + 3;
    f.change_fixture()
        .execute(
            "UPDATE credentials SET expires_at=?1 WHERE id=?2",
            params![expiry, f.keys[0]],
        )
        .unwrap();
    let route = installed(&f.store, &origin, None);
    assert_eq!(route.expires_at(), expiry);
    let packet = route.packet_epoch();
    let held = f.store.connection().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(4);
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
    let admin = Store::open_administration(f.store.path(), f.store.limits.clone()).unwrap();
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
    assert!(
        f.store
            .try_install_native_established_media_with_read(&target, None, &unsealed, |_| Ok(()))
            .is_err()
    );
    assert!(
        f.store
            .try_install_native_established_media_with_read(&other, None, &read, |_| Ok(()))
            .is_err()
    );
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

#[test]
fn established_route_preserves_additive_codec_changes_and_stops_on_effective_loss() {
    let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let route = installed(&f.store, &origin, None);
    let epoch = route.packet_epoch();
    let c = f.change_fixture();
    c.execute(
        "UPDATE session_control SET capabilities_json=json_insert(capabilities_json,'$.audio[#]','g.711-mu') WHERE session_id=?1",
        [origin.session_id()],
    ).unwrap();
    c.execute(
        "UPDATE session_presence_capabilities SET capabilities_json=json_insert(capabilities_json,'$.audio[#]','PCMU') WHERE session_id=?1 AND participant_id=?2",
        params![origin.session_id(), origin.participant_id()],
    ).unwrap();
    assert!(
        epoch.current(),
        "pure format expansion must never suspend the incumbent"
    );
    drop(c);
    assert!(route.admit().is_ok());

    for fact in ["session-media", "session-offer", "accepted-codec"] {
        let (f, _, _, origin) = parent_permissions_origin(true, true, false, false, true);
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let route = installed(&f.store, &origin, None);
        let epoch = route.packet_epoch();
        let c = f.change_fixture();
        let rows = match fact {
            "session-media" => c.execute(
                "UPDATE sessions SET media='[\"video\"]' WHERE id=?1",
                [origin.session_id()],
            ),
            "session-offer" => c.execute(
                "UPDATE session_control SET capabilities_json=json_remove(capabilities_json,'$.audio') WHERE session_id=?1",
                [origin.session_id()],
            ),
            "accepted-codec" => c.execute(
                "UPDATE session_presence_capabilities SET capabilities_json=json_remove(capabilities_json,'$.audio') WHERE session_id=?1 AND participant_id=?2",
                params![origin.session_id(), origin.participant_id()],
            ),
            _ => unreachable!(),
        }.unwrap();
        assert_eq!(rows, 1, "{fact}");
        assert!(!epoch.current(), "{fact} did not fence the active epoch");
        drop(c);
        assert!(
            route.is_terminal(),
            "{fact} did not retire the affected route"
        );
    }
}

#[test]
fn established_audio_video_epoch_remains_current_through_data_only_reduction() {
    let f = Fixture::with_endpoint_capabilities(
        ["audio", "video", "data"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
    );
    {
        let c = f.change_fixture();
        let capabilities = json!({"audio":["opus"],"video":["vp8"],"data":["reliable-ordered"]});
        c.execute(
            "UPDATE sessions SET media='[\"audio\",\"video\",\"data\"]' WHERE id='session'",
            [],
        )
        .unwrap();
        c.execute(
            "UPDATE session_control SET capabilities_json=?1 WHERE session_id='session'",
            [capabilities.to_string()],
        )
        .unwrap();
        c.execute(
            "UPDATE session_presence_capabilities SET capabilities_json=?1 WHERE session_id='session' AND participant_id=?2",
            params![capabilities.to_string(), f.pids[0]],
        ).unwrap();
    }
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
            assert_eq!(target.session.session.media, ["audio", "video", "data"]);
            assert_eq!(target.accepted_capabilities["audio"], json!(["opus"]));
            assert_eq!(target.accepted_capabilities["video"], json!(["vp8"]));
            assert_eq!(
                target.accepted_capabilities["data"],
                json!(["reliable-ordered"])
            );
            for medium in ["audio", "video", "data"] {
                assert!(
                    target.offer["streams_offered"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|stream| stream["kind"] == medium)
                );
            }
            Ok(target.runtime_connection_id.clone())
        })
        .unwrap();
    let epoch = installed.packet_epoch();
    let held = f.controlled_conversation_writer(0);
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    assert_eq!(
        tx.execute(
            "UPDATE sessions SET media='[\"audio\",\"video\"]' WHERE id=?1",
            [origin.session_id()],
        )
        .unwrap(),
        1
    );
    assert_eq!(tx.execute(
        "UPDATE session_control SET capabilities_json=json_remove(capabilities_json,'$.data') WHERE session_id=?1",
        [origin.session_id()],
    ).unwrap(), 1);
    assert_eq!(tx.execute(
        "UPDATE session_presence_capabilities SET capabilities_json=json_remove(capabilities_json,'$.data') WHERE session_id=?1 AND participant_id=?2",
        params![origin.session_id(), origin.participant_id()],
    ).unwrap(), 1);
    for _ in 0..128 {
        assert!(epoch.current());
        assert_eq!(installed.admit().unwrap(), origin.runtime_connection_id());
    }
    tx.commit().unwrap();
    assert!(
        epoch.current(),
        "Data-only commit must leave the RTP epoch current while SQL and signaling are still held"
    );
    assert_eq!(installed.admit().unwrap(), origin.runtime_connection_id());
    drop(c);
    drop(held);
    assert!(epoch.current());
    assert!(!installed.is_terminal());
}

fn audio_rtp(codec: &str) -> std::collections::BTreeSet<crate::EstablishedRtpFormat> {
    [crate::EstablishedRtpFormat::new("audio", codec).unwrap()].into()
}

#[test]
fn selected_rtp_ignores_unused_update_and_upsert_and_fences_only_transcoded_receiver_codec() {
    let mut f = Fixture::new();
    let receiver = f.store.revalidate(&f.keys[1]).unwrap().identity_id;
    let mut scope = Scope::collaboration(vec!["*".into()]);
    scope.operations.push("stream.subscribe".into());
    f.keys[1] = f
        .store
        .issue(&receiver, scope, crate::now() + 600)
        .unwrap()
        .id;
    let source_request = f.native_request_for(0, 600, "opus-publisher");
    let mut target_request = f.native_request_for(1, 600, "g711-receiver");
    let PeerCommand::NativeConnectionOffer(offer) = &mut target_request.command else {
        panic!("fixture requires a Native connection offer");
    };
    offer.offer["streams_offered"][0]["codec_preferences"] = json!(["pcmu"]);
    {
        let c = f.change_fixture();
        for table in ["session_control", "session_presence_capabilities"] {
            assert!(c.execute(
                &format!("UPDATE {table} SET capabilities_json='{{\"audio\":[\"opus\",\"pcmu\",\"pcma\"]}}' WHERE session_id='session'"),
                [],
            ).unwrap() > 0);
        }
    }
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
    let writer = f.controlled_conversation_writer(1);
    let mut c = f.store.connection_with_authority(&writer).unwrap();
    let upsert = "INSERT INTO session_presence_capabilities(session_id,participant_id,membership_epoch,capabilities_json)
        SELECT session_id,participant_id,membership_epoch,?3 FROM session_presence_capabilities
        WHERE session_id=?1 AND participant_id=?2
        ON CONFLICT(session_id,participant_id,membership_epoch) DO UPDATE SET capabilities_json=?4";
    let username = target.participant_id();
    let session = target.session_id();
    let replace = "INSERT OR REPLACE INTO session_presence_capabilities(session_id,participant_id,membership_epoch,capabilities_json)
        SELECT session_id,participant_id,membership_epoch,?3 FROM session_presence_capabilities
        WHERE session_id=?1 AND participant_id=?2";
    {
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute("UPDATE session_control SET capabilities_json='{\"audio\":[\"opus\",\"g.711-mu\"]}' WHERE session_id=?1", [session]).unwrap();
        // The INSERT candidate would remove both installed codecs. SQLite
        // takes the UPDATE branch, whose actual replacement only drops PCMA.
        assert_eq!(
            tx.execute(
                upsert,
                params![session, username, "{}", r#"{"audio":["opus","PCMU"]}"#]
            )
            .unwrap(),
            1
        );
        for _ in 0..32 {
            assert_eq!(pair.admit().unwrap(), target.runtime_connection_id());
            assert!(unary.admit().is_ok());
        }
        assert_eq!(tx.execute(
            "INSERT OR IGNORE INTO session_presence_capabilities(session_id,participant_id,membership_epoch,capabilities_json)
             SELECT session_id,participant_id,membership_epoch,'{}' FROM session_presence_capabilities WHERE session_id=?1",
            [session],
        ).unwrap(), 0);
        tx.commit().unwrap();
        assert!(
            epoch.current(),
            "unused PCMA loss leaves the selected epoch current during held SQL"
        );
        assert!(unary.admit().is_ok());
    }
    {
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            upsert,
            params![session, username, "{}", r#"{"audio":["opus"]}"#],
        )
        .unwrap();
        assert!(
            epoch.current(),
            "provisional selected-format loss does not fence the route"
        );
        tx.rollback().unwrap();
        assert!(
            epoch.current(),
            "rollback preserves the exact original epoch"
        );
    }
    {
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            upsert,
            params![session, username, "{}", r#"{"audio":["opus"]}"#],
        )
        .unwrap();
        tx.commit().unwrap();
        assert!(
            !epoch.current(),
            "true loss of the selected receiver codec fences the pair synchronously"
        );
        assert!(
            unary.admit().is_ok(),
            "the distinct publisher codec stays admitted"
        );
    }
    drop(c);
    drop(writer);
    assert!(pair.is_terminal());
    assert!(unary.admit().is_ok());

    // A different exact grant can replace the retired epoch. A real matched
    // REPLACE, with ordinary recursive DELETE triggers disabled, must fence it.
    {
        let c = f.change_fixture();
        c.execute(
            upsert,
            params![session, username, "{}", r#"{"audio":["opus","PCMU"]}"#],
        )
        .unwrap();
    }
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
    let writer = f.controlled_conversation_writer(1);
    let c = f.store.connection_with_authority(&writer).unwrap();
    c.pragma_update(None, "recursive_triggers", false).unwrap();
    assert_eq!(
        c.execute(replace, params![session, username, r#"{"audio":["opus"]}"#])
            .unwrap(),
        1
    );
    assert!(
        pair.admit().is_err(),
        "actual REPLACE confirms the exact removed victim before returning"
    );
    assert!(unary.admit().is_ok());
}
