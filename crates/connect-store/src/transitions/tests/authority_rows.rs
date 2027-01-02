//! Actual current SQL/authorization; no media IO or performance pass is claimed.
use super::*;
use crate::changed_rows::Changed as _;

fn equivalent(f: &Fixture, record: &str) {
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let public = rows::by_record(&c, record).unwrap();
    let current = rows::for_authority(&c, record).unwrap();
    assert_eq!(current.digest(), public.digest);
    assert_eq!(current.request().unwrap(), rows::request(&public).unwrap());
    assert_eq!(current.state(), public.record.state);
    assert_eq!(current.worker(), public.worker.as_deref());
    assert_eq!(current.effects(), public.record.effects.as_slice());
    assert_eq!(current.is_ledger(), public.ledger);
    assert_eq!(current.is_native_replacement(), public.native_replacement);
    assert_eq!(current.tombstoned(), public.tombstoned);
    assert_eq!(current.cancel_requested(), public.record.cancel_requested);
    assert_eq!(current.expires_at(), public.record.expires_at);
    assert_eq!(
        current.require_read(&c, &actor).map_err(|e| e.code),
        authority::read(&c, &actor, &public).map_err(|e| e.code)
    );
    assert_eq!(
        current
            .require_execution(&c, &actor, &f.store)
            .map_err(|e| e.code),
        authority::execution(&c, &actor, &public, &f.store).map_err(|e| e.code)
    );
    // Loading domain facts cannot alter the fully rendered public response.
    assert_eq!(rows::by_record(&c, record).unwrap().record, public.record);
}

#[test]
fn authority_rows_preserve_effects_uncertainty_and_full_public_status() {
    // Only a movement recorded before the owner was mounted is still rendered
    // from this page; a mounted one is folded from its signed facts.
    let (f, request) = authority_tests::prior_consult_with_history();
    let accepted = f.get(&request.operation_id);
    let effect = accepted.effects[0].clone();
    equivalent(&f, &accepted.record_id);
    let observed = f.observe(
        &request.operation_id,
        &effect,
        "original-uncertain",
        EffectState::Unknown,
    );
    assert!(observed
        .effects
        .iter()
        .any(|e| e.state == EffectState::Unknown));
    equivalent(&f, &accepted.record_id);
    let c = f.store.connection().unwrap();
    let current = rows::for_authority(&c, &accepted.record_id).unwrap();
    assert!(current
        .effects()
        .iter()
        .any(|e| e.state == EffectState::Unknown));
    assert_eq!(current.effects().len(), observed.effects.len());
}

#[test]
fn native_journal_append_uses_the_original_member_without_rendering_status() {
    // A SQL ledger row now exists only for a movement recorded before the
    // owner was mounted; mounted ones append a signed fact instead.
    let (f, request) = authority_tests::prior_consult_with_history();
    let original = f.get(&request.operation_id);
    let mut scopes = {
        let c = f.store.connection().unwrap();
        crate::authority_admission::conversation_scopes(&c, &f.cid, crate::AuthorityMode::Write)
            .unwrap()
    };
    scopes.push(
        crate::AuthorityScope::record(&original.record_id, crate::AuthorityMode::Write).unwrap(),
    );
    scopes.push(crate::AuthorityScope::identity(&f.ids[0], crate::AuthorityMode::Write).unwrap());
    let held = f
        .store
        .acquire_authority(
            &scopes,
            &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    let mut c = f.store.connection_with_authority(&held).unwrap();
    let tx = c.transaction().unwrap();
    tx.execute_batch(
        "CREATE TEMP VIEW visible_journal AS SELECT * FROM missing_status_page_source",
    )
    .unwrap();
    // What was read before may still be shown; nothing can be rendered now.
    assert!(tx.prepare(crate::runtime_sql_indexes::CAUSAL_PAGE).is_err());
    native_handoffs::touch(&tx, &original.record_id, &f.store).unwrap();
    tx.execute_batch("DROP VIEW temp.visible_journal").unwrap();
    let (recipient, participant, epoch, body, revision): (String, String, u64, String, u64) = tx.query_row(
        "SELECT recipient,recipient_participant_id,recipient_epoch,data_json,resource_revision
         FROM journal WHERE operation_record_id=?1 AND kind='operation_updated' ORDER BY sequence DESC LIMIT 1",
        [&original.record_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    ).unwrap();
    assert_eq!(recipient, f.ids[0]);
    assert_eq!(participant, f.parts[0]);
    assert_eq!(epoch, 1);
    assert_eq!(revision, original.revision + 1);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({
            "source_kind": "session", "source_id": f.sid,
            "operation_id": original.operation_id, "state": original.state.as_str(),
        })
    );
    tx.commit().unwrap();
    drop(c);
    drop(held);
    let recovered = f.get(&original.operation_id);
    assert_eq!(recovered.revision, revision);
    assert_eq!(
        recovered.causal_event_ids.len(),
        original.causal_event_ids.len() + 1
    );
}

#[test]
fn authority_rows_do_not_render_the_public_journal_page() {
    // Only a movement recorded before the owner was mounted is still rendered
    // from this page; a mounted one is folded from its signed facts.
    let (f, request) = authority_tests::prior_consult_with_history();
    let accepted = f.get(&request.operation_id);
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let before = rows::by_record(&c, &accepted.record_id).unwrap().record;
    assert!(!before.causal_event_ids.is_empty());
    // Poison only this connection's display view. All real identity, intent,
    // member, endpoint, scope, expiry and effect tables remain available.
    c.execute_batch("CREATE TEMP VIEW visible_journal AS SELECT * FROM missing_status_page_source")
        .unwrap();
    let current = rows::for_authority(&c, &accepted.record_id).unwrap();
    current.require_read(&c, &actor).unwrap();
    assert!(
        rows::by_record(&c, &accepted.record_id).is_err(),
        "public display lookup must actually touch its original journal view"
    );
    c.execute_batch("DROP VIEW temp.visible_journal").unwrap();
    assert_eq!(
        rows::by_record(&c, &accepted.record_id).unwrap().record,
        before
    );
    drop(c);
    // A movement that can still run is checked for execution without the page.
    let f = Fixture::new();
    let accepted = f.admit("authority-row-display-independence");
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    c.execute_batch("CREATE TEMP VIEW visible_journal AS SELECT * FROM missing_status_page_source")
        .unwrap();
    let current = rows::for_authority(&c, &accepted.record_id).unwrap();
    current.require_read(&c, &actor).unwrap();
    current.require_execution(&c, &actor, &f.store).unwrap();
}

#[test]
fn authority_rows_still_refuse_current_scope_and_connection_epoch_changes() {
    for change in ["permission", "epoch", "cancel", "expiry"] {
        let f = Fixture::new();
        let accepted = if change == "expiry" {
            // Pin a short original deadline at admission; the immutable record
            // must never be rewritten to manufacture an expiry boundary.
            let mut request = f.request("authority-row-current-loss");
            request.expires_at = crate::now() + 2;
            f.store.admit_transition(&f.keys[0], request).unwrap()
        } else {
            f.admit("authority-row-current-loss")
        };
        {
            let c = f.store.connection().unwrap();
            let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
            rows::for_authority(&c, &accepted.record_id)
                .unwrap()
                .require_execution(&c, &actor, &f.store)
                .unwrap();
        }
        if change == "expiry" {
            let original_deadline = accepted.expires_at.unwrap();
            // No SQL or authority reader is retained while real time advances.
            // The positive read above and fresh refusals below use the same
            // original immutable intent and expiry, without clock injection.
            while crate::now() < original_deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        let mut key = f.keys[0].clone();
        match change {
            "permission" => {
                // The same person with a login that may only look.
                let scope = Scope {
                    operations: vec!["operation.get".into()],
                    recipients: vec!["*".into()],
                };
                key = f
                    .store
                    .issue(&f.ids[0], scope, crate::now() + 600)
                    .unwrap()
                    .id;
            }
            "epoch" => {
                f.offers[1].retire();
            }
            "cancel" => {
                f.cancel("authority-row-cancel", "authority-row-current-loss");
            }
            "expiry" => assert!(crate::now() >= accepted.expires_at.unwrap()),
            _ => unreachable!(),
        }
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &key).unwrap();
        let public = rows::by_record(&c, &accepted.record_id).unwrap();
        let current = rows::for_authority(&c, &accepted.record_id).unwrap();
        let old = authority::execution(&c, &actor, &public, &f.store).map_err(|e| e.code);
        let new = current
            .require_execution(&c, &actor, &f.store)
            .map_err(|e| e.code);
        assert!(new.is_err(), "{change}");
        assert_eq!(new, old, "{change}");
    }
    let f = Fixture::new();
    let accepted = f.admit("authority-row-current-revocation");
    let admin = f.store.revalidate(&f.keys[1]).unwrap();
    f.store.revoke(&admin, &f.keys[0]).unwrap();
    let c = f.store.connection().unwrap();
    assert!(actor_from_connection(&c, &f.keys[0]).is_err());
    assert!(
        rows::for_authority(&c, &accepted.record_id).is_ok(),
        "facts alone are not a current actor grant"
    );
    drop(c);
    assert!(f
        .store
        .execute_operation_action(
            &f.keys[0],
            OperationAction::Get {
                operation_id: "authority-row-current-revocation".into()
            }
        )
        .is_err());
}

#[test]
fn source_scope_admission_does_not_render_status_history_or_relax_claims() {
    // Only a movement recorded before the owner was mounted is still rendered
    // from this page; a mounted one is folded from its signed facts.
    let (f, request) = authority_tests::prior_consult_with_history();
    let accepted = f.get(&request.operation_id);
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let actions = vec![
        OperationAction::Get {
            operation_id: accepted.operation_id.clone(),
        },
        OperationAction::Cancel {
            operation_id: "scope-cancel".into(),
            target_operation_id: accepted.operation_id.clone(),
            reason: None,
        },
        OperationAction::Reconcile {
            operation_id: "scope-reconcile".into(),
            target_operation_id: accepted.operation_id.clone(),
            outcome: ReconcileOutcome::Cancelled,
            evidence_id: "scope-evidence".into(),
            release: None,
        },
    ];
    let claims = actions
        .into_iter()
        .map(|action| crate::PeerOperationClaim {
            action,
            conversation_id: Some(f.cid.clone()),
            session_id: Some(f.sid.clone()),
            connection_id: None,
        })
        .collect::<Vec<_>>();
    let expected = claims
        .iter()
        .map(|claim| peer::operation_source_scopes(&c, &actor, claim, true).unwrap())
        .collect::<Vec<_>>();
    assert!(!rows::by_record(&c, &accepted.record_id)
        .unwrap()
        .record
        .causal_event_ids
        .is_empty());
    c.execute_batch("CREATE TEMP VIEW visible_journal AS SELECT * FROM missing_status_page_source")
        .unwrap();
    assert!(rows::by_record(&c, &accepted.record_id).is_err());
    for (claim, expected) in claims.iter().zip(expected) {
        assert!(peer::operation_source_scopes(&c, &actor, claim, true).unwrap() == expected);
        for field in ["conversation", "session", "connection"] {
            let mut wrong = claim.clone();
            match field {
                "conversation" => wrong.conversation_id = Some("wrong-conversation".into()),
                "session" => wrong.session_id = Some("wrong-session".into()),
                _ => wrong.connection_id = Some("wrong-connection".into()),
            }
            assert!(peer::operation_source_scopes(&c, &actor, &wrong, true).is_err());
        }
        let mut stranger = actor.clone();
        stranger.identity_id = f.ids[1].clone();
        assert!(peer::operation_source_scopes(&c, &stranger, claim, true).is_err());
    }
    c.execute_batch("DROP VIEW temp.visible_journal").unwrap();
    assert!(!rows::by_record(&c, &accepted.record_id)
        .unwrap()
        .record
        .causal_event_ids
        .is_empty());
}

#[test]
fn decision_source_authorization_omits_history_but_preserves_current_permission() {
    // Only a movement recorded before the owner was mounted is still rendered
    // from this page; a mounted one is folded from its signed facts.
    let (f, request) = authority_tests::prior_consult_with_history();
    let target = f.get(&request.operation_id);
    // That installation also recorded the decision.
    let decision = crate::authority_facts::retired_history::import(|| {
        f.store.execute_operation_action(
            &f.keys[0],
            OperationAction::Cancel {
                operation_id: "authority-decision-cancel".into(),
                target_operation_id: target.operation_id,
                reason: None,
            },
        )
    })
    .unwrap();
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let claim = crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: decision.operation_id.clone(),
        },
        conversation_id: Some(f.cid.clone()),
        session_id: Some(f.sid.clone()),
        connection_id: None,
    };
    let before = peer::operation_source_scopes(&c, &actor, &claim, true).unwrap();
    c.execute_batch("CREATE TEMP VIEW visible_journal AS SELECT * FROM missing_status_page_source")
        .unwrap();
    assert!(peer::operation_source_scopes(&c, &actor, &claim, true).unwrap() == before);
    assert!(rows::by_record(&c, &decision.record_id).is_err());
    let mut restricted = actor.clone();
    restricted.scope.operations = vec!["operation.get".into()];
    assert!(
        peer::operation_source_scopes(&c, &restricted, &claim, true).is_err(),
        "original cancel authority is still required"
    );
}

#[derive(Default)]
struct Heard(std::sync::Mutex<Vec<crate::StoreChange>>);
impl crate::StoreChangeSignal for Heard {
    fn changed(&self, change: &crate::StoreChange) {
        self.0.lock().unwrap().push(change.clone());
    }
}

#[test]
fn announced_progress_carries_only_the_committed_routing_facts() {
    let f = Fixture::new();
    let accepted = f.admit("announced-progress");
    let heard = Arc::new(Heard::default());
    let signal: Arc<dyn crate::StoreChangeSignal> = heard.clone();
    f.store.register_store_changes(&signal).unwrap();

    f.store
        .announce_operation_progress(&accepted.record_id)
        .unwrap();
    let changes = std::mem::take(&mut *heard.0.lock().unwrap());
    let [crate::StoreChange::Operation(change)] = &changes[..] else {
        panic!("one announcement: {changes:?}")
    };
    assert_eq!(change.owner_id, f.ids[0]);
    assert_eq!(change.operation_id, accepted.operation_id);
    assert_eq!(change.state, "accepted");
    assert_eq!(change.revision, accepted.revision);
    assert_eq!(change.session_id.as_deref(), Some(f.sid.as_str()));
    assert!(change.progress);

    // It moves nothing, and an unknown operation is never announced.
    assert_eq!(f.get("announced-progress").revision, accepted.revision);
    assert!(f.store.announce_operation_progress("opr_unknown").is_err());
    assert!(heard.0.lock().unwrap().is_empty());
}

#[test]
fn a_remembered_permission_check_ends_with_the_revocation_that_commits() {
    let f = Fixture::new();
    let accepted = f.admit("remembered-check");
    let check = || {
        let c = f.store.connection().unwrap();
        let actor = actor_from_connection(&c, &f.keys[0])?;
        rows::for_authority(&c, &accepted.record_id)?.require_read(&c, &actor)
    };
    check().unwrap();
    check().unwrap();
    // The actor itself is refused once its credential is revoked.
    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    drop(c);
    f.store.revoke(&actor, &f.keys[0]).unwrap();
    assert!(check().is_err());
    // A participant removed under a still valid actor loses the read too.
    let c = f.store.connection().unwrap();
    let row = rows::for_authority(&c, &accepted.record_id).unwrap();
    let mut other = actor.clone();
    other.identity_id = f.ids[1].clone();
    assert!(row.require_read(&c, &other).is_err());
}

#[test]
fn mounted_scope_walk_keeps_the_original_audience_without_sql_members_or_decisions() {
    use crate::{AuthorityMode, AuthorityScope};
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let f = Fixture::new();
    let issued = f.admit("scope-issued");
    let decision = f.cancel("scope-cancelled", &issued.operation_id);
    let send = "scope-sent";
    f.store
        .execute(
            &f.keys[0],
            &Operation::Send {
                request_id: send.into(),
                conversation_id: f.cid.clone(),
                message: connect_protocol::messages::MessageDraft::text_all("scope proof"),
            },
        )
        .unwrap();

    let c = f.store.connection().unwrap();
    let actor = actor_from_connection(&c, &f.keys[0]).unwrap();
    let claim = |name: &str| crate::PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: name.into(),
        },
        conversation_id: Some(f.cid.clone()),
        session_id: None,
        connection_id: None,
    };
    let claims = [
        claim(&issued.operation_id),
        claim(&decision.operation_id),
        claim(send),
    ];
    let scopes = |actor: &Actor, claim: &crate::PeerOperationClaim| {
        peer::operation_source_scopes(&c, actor, claim, true)
    };
    let expected = claims
        .each_ref()
        .map(|request| scopes(&actor, request).unwrap());
    for footprint in &expected {
        for identity in &f.ids[1..] {
            assert!(footprint
                .contains(&AuthorityScope::identity(identity, AuthorityMode::Read).unwrap()));
        }
    }
    // Refuse even a read returning zero rows. Flush prepared statements so
    // a previous lookup cannot bypass the prepare-time SQLite authorizer.
    c.flush_prepared_statement_cache();
    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name: "operation_members" | "operation_decisions",
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }));
    assert!(c
        .prepare("SELECT identity_id FROM operation_members")
        .is_err());
    assert!(c.prepare("SELECT action FROM operation_decisions").is_err());
    for (request, before) in claims.iter().zip(expected) {
        assert_eq!(scopes(&actor, request).unwrap(), before);
    }
    let mut limited = actor.clone();
    limited.scope.operations = vec!["operation.get".into(), "operation.cancel".into()];
    assert_eq!(
        scopes(&limited, &claims[1]).unwrap_err().code,
        "forbidden",
        "the journal edge must still require the original consultation grant"
    );
    // An unindexed record must still consult its historical members.
    assert!(handoff_control::identities(&c, "unindexed-record").is_err());
    c.authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
}
