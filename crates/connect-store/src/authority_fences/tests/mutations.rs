use super::*;
use connect_protocol::{membership::*, tasks::*};

fn conversation(f: &Fixture) -> String {
    let Outcome::Conversation(c) = f
        .store
        .execute(
            &f.admin,
            &Operation::Create {
                request_id: "conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    c.id
}
fn artifact(f: &Fixture, cid: &str) -> String {
    let Outcome::Artifact(a) = f
        .store
        .execute(
            &f.admin,
            &Operation::ArtifactBegin {
                request_id: "artifact".into(),
                conversation_id: cid.into(),
                to: connect_protocol::messages::MessageAudience::all(),
                name: "one.txt".into(),
                media_type: "text/plain".into(),
                size: 1,
                sha256: "2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881".into(),
                expires_at: None,
            },
        )
        .unwrap()
    else {
        panic!()
    };
    f.store
        .execute(
            &f.admin,
            &Operation::ArtifactAppend {
                request_id: "append".into(),
                conversation_id: cid.into(),
                artifact_id: a.id.clone(),
                offset: 0,
                data: "eA==".into(),
            },
        )
        .unwrap();
    f.store
        .execute(
            &f.admin,
            &Operation::ArtifactFinish {
                request_id: "finish".into(),
                conversation_id: cid.into(),
                artifact_id: a.id.clone(),
            },
        )
        .unwrap();
    a.id
}
fn task(f: &Fixture, cid: &str) -> TaskRecord {
    let TaskOutcome::Record(task) = f
        .store
        .execute_task(
            &f.admin,
            &TaskRequest::new(TaskCommand::Create {
                request_id: "task".into(),
                definition: TaskDefinition {
                    conversation_id: cid.into(),
                    scope: TaskScope {
                        operations: vec![TaskPermission::ArtifactDelete, TaskPermission::Send],
                        recipients: vec![f.identity.clone()],
                        sms_enrollments: vec![],
                    },
                    expires_at: crate::now() + 300,
                    initiating_event_id: None,
                },
            }),
        )
        .unwrap()
    else {
        panic!()
    };
    *task
}
fn definition(task: &TaskRecord, external: &str) -> GrantDefinition {
    GrantDefinition {
        task_id: task.id.clone(),
        binding: InvocationBinding {
            kind: InvocationKind::Native,
            adapter: "fixture".into(),
            external_id: external.into(),
        },
        operations: vec![TaskPermission::ArtifactDelete],
        expires_at: crate::now() + 120,
    }
}
fn hold(f: &Fixture, cid: &str) -> Arc<AuthorityGuardSet> {
    f.store
        .read_authority(
            &f.user,
            Some(cid),
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap()
}

#[test]
fn ordinary_close_privacy_and_artifact_deletion_wait_for_current_delivery() {
    for action in ["close", "privacy", "delete"] {
        let f = Fixture::new();
        let cid = conversation(&f);
        // The Conversation owner closes the room. The Store part, which waits
        // for a delivery, is the admission that takes its writer.
        let _host = f.store.session_host_for_test();
        let op = match action {
            "close" => Operation::Close {
                request_id: "close".into(),
                conversation_id: cid.clone(),
                options: Default::default(),
            },
            "privacy" => Operation::ReceiptPreferencesSet {
                request_id: "privacy".into(),
                conversation_id: cid.clone(),
                delivery: false,
                read: false,
            },
            _ => Operation::ArtifactDelete {
                request_id: "delete".into(),
                conversation_id: cid.clone(),
                artifact_id: artifact(&f, &cid),
            },
        };
        let read = hold(&f, &cid);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let peer = f.peer();
        let admin = f.admin.clone();
        let user = f.user.clone();
        let writer = std::thread::spawn(move || {
            if action != "close" {
                return peer.execute(&admin, &op).map(Some);
            }
            let (proof, room, cut) = peer.admit_conversation_close(&admin, &op, None)?;
            assert!(proof.current() && !room.closed);
            // No delivery can start while the owner holds the cut.
            let refused = peer.read_authority(
                &user,
                Some(&room.id),
                &AuthorityWait::new(Duration::from_millis(25)),
            );
            assert_eq!(refused.unwrap_err().code, "authority-busy");
            drop(cut);
            Ok(None)
        });
        waiting(&f.store, &f.scope(AuthorityMode::Write));
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        let Some(outcome) = writer.join().unwrap().unwrap() else {
            assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
            continue;
        };
        match outcome {
            Outcome::ReceiptPreferences(p) => assert!(!p.read && !p.delivery),
            Outcome::Artifact(a) => assert_eq!(a.state, "deleted"),
            _ => panic!("unexpected outcome"),
        }
        assert_ne!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    }
}

#[test]
fn held_write_proof_reuses_exact_scope_and_refuses_read_upgrade_partial_and_foreign_proofs() {
    let f = Fixture::new();
    let cid = conversation(&f);
    let op = Operation::ArtifactDelete {
        request_id: "delete".into(),
        conversation_id: cid.clone(),
        artifact_id: artifact(&f, &cid),
    };
    let read = hold(&f, &cid);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .execute_authority_mutation(&f.admin, &op, &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(read);
    let partial = f
        .store
        .acquire_authority(
            &[f.scope(AuthorityMode::Write)],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_authority_mutation(&f.admin, &op, &partial)
            .unwrap_err()
            .code,
        "forbidden"
    );
    drop(partial);
    let foreign = Fixture::new();
    let wrong = foreign
        .store
        .acquire_authority(
            &[
                f.scope(AuthorityMode::Write),
                AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap(),
            ],
            &AuthorityWait::new(Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(
        f.store
            .execute_authority_mutation(&f.admin, &op, &wrong)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    let write = f.store.operation_authority(&f.admin, &op, None).unwrap();
    let first = f
        .store
        .execute_authority_mutation(&f.admin, &op, &write)
        .unwrap();
    assert_eq!(
        f.store
            .execute_authority_mutation(&f.admin, &op, &write)
            .unwrap(),
        first
    );
    // A sufficient proof is neither a new scope nor a cached principal grant.
    assert_eq!(
        f.store
            .execute_authority_mutation("unknown", &op, &write)
            .unwrap_err()
            .code,
        "unauthorized"
    );
    assert_eq!(
        f.store
            .execute_authority_mutation(&f.admin, &Operation::Health {}, &write)
            .unwrap_err()
            .code,
        "forbidden"
    );
}

#[test]
fn membership_and_provisioning_reuse_sufficient_write_proofs_without_reentering() {
    let f = Fixture::new();
    let cid = conversation(&f);
    let snapshot = f.store.membership_snapshot(&f.admin, &cid).unwrap();
    let request = MembershipRequest {
        operation_id: "role".into(),
        conversation_id: cid.clone(),
        expected_revision: snapshot.revision,
        change: MembershipAction::UpdateRole {
            participant_id: snapshot.participants[0].participant_id.clone(),
            role: "speaker".into(),
        },
    };
    let command = ProvisioningCommand::Endpoint {
        operation_id: "desktop".into(),
        identity_id: f.identity.clone(),
        device: DeviceSpec {
            id: "desktop".into(),
            kind: "desktop".into(),
            platform: "fixture".into(),
        },
        transport: EndpointTransport::Quic,
        address: "quic://localhost:4444".into(),
        capabilities: vec!["data".into()],
        secret_ref: None,
    };
    let read = hold(&f, &cid);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .execute_membership_with_authority(&f.admin, request.clone(), &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(
        f.store
            .execute_provisioning_with_authority(&f.admin, command.clone(), &read)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(read);
    let scopes = {
        let c = f.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, &cid, AuthorityMode::Write).unwrap()
    };
    let write = f
        .store
        .acquire_authority(&scopes, &AuthorityWait::new(Duration::from_secs(1)))
        .unwrap();
    f.store
        .execute_membership_with_authority(&f.admin, request, &write)
        .unwrap();
    assert_eq!(
        f.store
            .membership_snapshot_with_authority(&f.admin, &cid, &write)
            .unwrap()
            .participants[0]
            .role,
        "speaker"
    );
    f.store
        .execute_provisioning_with_authority(&f.admin, command, &write)
        .unwrap();
}

#[test]
fn owner_and_narrow_invocation_artifact_deletion_share_the_ordinary_write_fence() {
    for delegated in [false, true] {
        let f = Fixture::new();
        let cid = conversation(&f);
        let aid = artifact(&f, &cid);
        let task = task(&f, &cid);
        let def = definition(&task, "native");
        let grant = f
            .store
            .issue_local_task_grant(&f.admin, "grant", &def)
            .unwrap();
        let invocation = f
            .store
            .authenticate_local_task_grant(grant.expose_secret())
            .unwrap();
        let request = TaskRequest::new(TaskCommand::Invoke {
            request_id: "delete-task".into(),
            task_id: task.id,
            step_id: "delete".into(),
            operation: Box::new(Operation::ArtifactDelete {
                request_id: "delete-task".into(),
                conversation_id: cid.clone(),
                artifact_id: aid.clone(),
            }),
            reply_to: None,
            wait_for_reply: false,
        });
        let read = hold(&f, &cid);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let peer = f.peer();
        let admin = f.admin.clone();
        let writer = std::thread::spawn(move || {
            if delegated {
                peer.execute_task_invocation(&invocation, &request)
            } else {
                peer.execute_task(&admin, &request)
            }
        });
        waiting(&f.store, &f.scope(AuthorityMode::Write));
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        let TaskOutcome::Tool(TaskToolResult::Completed { outcome, .. }) =
            writer.join().unwrap().unwrap()
        else {
            panic!()
        };
        assert!(matches!(*outcome, Outcome::Artifact(a) if a.id==aid && a.state=="deleted"));
    }
}

#[test]
fn task_cancel_grant_retirement_and_new_issuance_wait_for_current_delivery() {
    for action in ["cancel", "revoke", "issue"] {
        let f = Fixture::new();
        let cid = conversation(&f);
        let task = task(&f, &cid);
        let grant = f
            .store
            .issue_local_task_grant(&f.admin, "grant", &definition(&task, "native"))
            .unwrap();
        let invocation = f
            .store
            .authenticate_local_task_grant(grant.expose_secret())
            .unwrap();
        let read = hold(&f, &cid);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let peer = f.peer();
        let admin = f.admin.clone();
        let tid = task.id.clone();
        let gid = grant.grant.id.clone();
        let new_definition = definition(&task, "native-new");
        let writer = std::thread::spawn(move || match action {
            "cancel" => peer
                .execute_task(
                    &admin,
                    &TaskRequest::new(TaskCommand::Cancel {
                        request_id: "cancel".into(),
                        task_id: tid,
                        reason: None,
                    }),
                )
                .map(|_| ()),
            "revoke" => peer.revoke_task_grant(&admin, &gid),
            _ => peer
                .issue_local_task_grant(&admin, "new-grant", &new_definition)
                .map(|_| ()),
        });
        waiting(&f.store, &f.scope(AuthorityMode::Write));
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        writer.join().unwrap().unwrap();
        let result = f.store.execute_task_invocation(
            &invocation,
            &TaskRequest::new(TaskCommand::Get { task_id: task.id }),
        );
        if action == "issue" {
            assert!(result.is_ok());
        } else {
            assert_eq!(result.unwrap_err().code, "forbidden");
        }
    }
}

#[test]
fn exact_current_grant_replay_is_read_only_during_delivery_and_never_refreshes_denied_authority() {
    let f = Fixture::new();
    let cid = conversation(&f);
    let task = task(&f, &cid);
    let definition = definition(&task, "native");
    let grant = f
        .store
        .issue_local_task_grant(&f.admin, "grant", &definition)
        .unwrap();
    let read = hold(&f, &cid);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let replay = f
        .store
        .issue_local_task_grant(&f.admin, "grant", &definition)
        .unwrap();
    assert_eq!(replay.grant, grant.grant);
    assert_eq!(replay.expose_secret(), grant.expose_secret());
    let mut changed = definition.clone();
    changed.expires_at -= 1;
    assert_eq!(
        f.store
            .issue_local_task_grant(&f.admin, "grant", &changed)
            .unwrap_err()
            .code,
        "request-conflict"
    );
    assert_eq!(
        f.store
            .issue_local_task_grant(&f.admin, "new-grant", &definition)
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(read);
    f.store
        .revoke_task_grant(&f.admin, &grant.grant.id)
        .unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    assert_eq!(
        f.store
            .issue_local_task_grant(&f.admin, "grant", &definition)
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

#[test]
fn shared_engine_refuses_authority_mutation_without_a_current_owned_write_proof() {
    let f = Fixture::new();
    let cid = conversation(&f);
    let op = Operation::Close {
        request_id: "bypass".into(),
        conversation_id: cid,
        options: Default::default(),
    };
    let actor = f.store.revalidate(&f.admin).unwrap();
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    {
        let c = f.store.connection().unwrap();
        let result = crate::operations::execute(
            &c,
            &actor,
            &op,
            &crate::DiscoveryRuntime::default(),
            &f.store,
            None,
        );
        assert_eq!(result.err().unwrap().code, "forbidden");
    }
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
}

/// Two people in one room and an invited Session, with the Session owner that
/// serves its commands.
struct Call {
    _host: crate::connection_control::TaskSessionHost,
    cid: String,
    sid: String,
    guest: String,
}
fn call(f: &Fixture) -> Call {
    let other = f.store.create_identity("other").unwrap().id;
    let guest = f
        .store
        .issue(&other, Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    let Outcome::Conversation(c) = f
        .store
        .execute(
            &f.admin,
            &Operation::Create {
                request_id: "conversation".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    other.clone()
                ]),
            },
        )
        .unwrap()
    else {
        panic!()
    };
    let host = f.store.session_host_for_test();
    let Outcome::Session(session) = f
        .store
        .execute(
            &f.admin,
            &Operation::SessionInvite {
                request_id: "invite".into(),
                conversation_id: c.id.clone(),
                participant_id: other,
                media: vec!["audio".into()],
            },
        )
        .unwrap()
    else {
        panic!()
    };
    Call {
        _host: host,
        cid: c.id,
        sid: session.id,
        guest,
    }
}

/// The Session owner decides a command from the admission it was given. A
/// delivery in progress does not delay that, the Store writes nothing for it,
/// and withdrawing the issuer ends the admission it already gave.
#[test]
fn session_commands_do_not_wait_for_delivery_and_need_a_current_issuer() {
    use connect_protocol::session_control::{Action, Request};
    for action in ["accept", "reject", "cancel", "end"] {
        let f = Fixture::new();
        let call = call(&f);
        let accept = |request_id: &str| Operation::SessionAccept {
            request_id: request_id.into(),
            conversation_id: call.cid.clone(),
            session_id: call.sid.clone(),
        };
        if action == "end" {
            f.store.execute(&call.guest, &accept("accepted")).unwrap();
        }
        let command = Request {
            operation_id: "change".into(),
            conversation_id: call.cid.clone(),
            session_id: call.sid.clone(),
            by_participant: None,
            expected_revision: Some(u64::from(action == "end")),
            action: match action {
                "accept" => Action::Accept {
                    capabilities: serde_json::json!({"audio":["opus"]}),
                },
                "reject" => Action::Reject {
                    reason_code: 0,
                    reason: "busy".into(),
                },
                "cancel" => Action::Cancel {
                    reason_code: 0,
                    reason: "no longer needed".into(),
                },
                _ => Action::End {
                    reason_code: 0,
                    reason: "done".into(),
                },
            },
        };
        let issuer = if matches!(action, "accept" | "reject") {
            &call.guest
        } else {
            &f.admin
        };
        // The same person with exactly these permissions, and without the
        // one this command needs.
        let identity = f.store.revalidate(issuer).unwrap().identity_id;
        let [named, narrow] = [true, false].map(|granted| {
            let mut scope = Scope::operator();
            scope.operations = ["accept", "reject", "cancel", "end"]
                .into_iter()
                .filter(|operation| granted || *operation != action)
                .map(|operation| format!("session.{operation}"))
                .collect();
            f.store
                .issue(&identity, scope, crate::now() + 300)
                .unwrap()
                .id
        });
        let read = hold(&f, &call.cid);
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let peer = f.peer();
        let admitted = peer.admit_runtime_session(issuer, &command, None).unwrap();
        assert!(admitted.current(), "{action}");
        drop(peer.admit_runtime_session(&named, &command, None).unwrap());
        assert!(
            peer.admit_runtime_session(&narrow, &command, None).is_err(),
            "{action}"
        );
        let changed = match action {
            "accept" => Some(peer.execute(issuer, &accept("change"))),
            "end" => Some(peer.execute(
                issuer,
                &Operation::SessionEnd {
                    request_id: "change".into(),
                    conversation_id: call.cid.clone(),
                    session_id: call.sid.clone(),
                    reason: None,
                },
            )),
            // The service owns these two. Its proof is
            // `invitation_delivery` in connect-service.
            _ => None,
        };
        if let Some(changed) = changed {
            let Outcome::Session(updated) = changed.unwrap() else {
                panic!()
            };
            assert_eq!(
                updated.state,
                if action == "end" { "ended" } else { "accepted" }
            );
        }
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        assert!(admitted.current(), "{action}");
        let owner = f.store.revalidate(&f.admin).unwrap();
        if action == "end" {
            // Ending an accepted call keeps no lock on its issuer. The
            // revocation goes through and ends the admission in use.
            f.store.revoke(&owner, issuer).unwrap();
            assert!(!admitted.current());
        } else {
            // Withdrawing the issuer waits for the admission in use, and
            // then nothing admits the command again.
            let credential = issuer.clone();
            let store = f.store.clone();
            let revoked = std::thread::spawn(move || store.revoke(&owner, &credential));
            waiting(
                &f.store,
                &AuthorityScope::identity(&identity, AuthorityMode::Write).unwrap(),
            );
            assert!(!revoked.is_finished(), "{action}");
            drop(admitted);
            revoked.join().unwrap().unwrap();
        }
        assert!(peer.admit_runtime_session(issuer, &command, None).is_err());
    }
}

/// A media socket is an observation of this process. Recording one neither
/// waits for a delivery nor changes the file, and grants nobody a Session.
#[test]
fn trusted_bind_and_unbind_do_not_wait_for_delivery_or_change_the_file() {
    let f = Fixture::new();
    let call = call(&f);
    let stranger = f.store.create_identity("stranger").unwrap().id;
    let stranger = f
        .store
        .issue(&stranger, Scope::operator(), crate::now() + 300)
        .unwrap()
        .id;
    f.store
        .execute(
            &call.guest,
            &Operation::SessionAccept {
                request_id: "accept".into(),
                conversation_id: call.cid.clone(),
                session_id: call.sid.clone(),
            },
        )
        .unwrap();
    let read = hold(&f, &call.cid);
    let before = Store::inspect_snapshot(f.store.path()).unwrap();
    let peer = f.peer();
    let bind = |key: &str| peer.bind_session_connection(key, &call.sid, "physical");
    assert_eq!(bind(&stranger).unwrap_err().code, "forbidden");
    assert_eq!(bind(&f.admin).unwrap().state, "ready");
    assert_eq!(
        peer.unbind_session_connection("physical")
            .unwrap()
            .unwrap()
            .state,
        "accepted"
    );
    assert!(peer
        .unbind_session_connection("physical")
        .unwrap()
        .is_none());
    // Only a Session that a route opened can end through its route.
    assert!(peer
        .end_routed_inbound_session(&call.sid, "fixture-end")
        .is_err());
    assert_eq!(
        f.store
            .authorize_session_binding(&f.admin, &call.sid)
            .unwrap()
            .state,
        "accepted"
    );
    assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
    drop(read);
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &call.guest)
        .unwrap();
    assert!(bind(&call.guest).is_err());
}

#[test]
fn contact_pairing_changes_wait_for_both_current_identity_authorities() {
    use connect_protocol::contacts::OwnershipState;
    for action in ["start", "complete", "revoke"] {
        let f = Fixture::new();
        let other = f.store.create_identity("other").unwrap().id;
        let peer_key = f
            .store
            .issue(&other, Scope::operator(), crate::now() + 300)
            .unwrap();
        let start = Operation::ContactPairingStart {
            request_id: "start".into(),
            peer_identity_id: other.clone(),
            expires_at: crate::now() + 300,
        };
        let op = if action == "start" {
            start
        } else {
            let Outcome::ContactPairing(pair) = f.store.execute(&f.admin, &start).unwrap() else {
                panic!()
            };
            if action == "complete" {
                Operation::ContactPairingComplete {
                    request_id: "complete".into(),
                    pairing_id: pair.id,
                    challenge: pair.challenge.unwrap(),
                }
            } else {
                Operation::ContactPairingRevoke {
                    request_id: "revoke".into(),
                    pairing_id: pair.id,
                }
            }
        };
        let read = f
            .store
            .read_authority(&f.user, None, &AuthorityWait::new(Duration::from_secs(1)))
            .unwrap();
        let before = Store::inspect_snapshot(f.store.path()).unwrap();
        let peer = f.peer();
        let key = if action == "complete" {
            peer_key.id
        } else {
            f.admin.clone()
        };
        let writer = std::thread::spawn(move || peer.execute(&key, &op));
        waiting(&f.store, &f.scope(AuthorityMode::Write));
        assert_eq!(Store::inspect_snapshot(f.store.path()).unwrap(), before);
        drop(read);
        let Outcome::ContactPairing(pair) = writer.join().unwrap().unwrap() else {
            panic!()
        };
        assert_eq!(
            pair.state,
            match action {
                "start" => OwnershipState::Pending,
                "complete" => OwnershipState::VerifiedNative,
                _ => OwnershipState::Revoked,
            }
        );
    }
}
