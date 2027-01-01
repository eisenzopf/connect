//! Shared parsing and execution for the canonical conversation command family.
use crate::{Service, StoreInvocationAuthority};
use connect_protocol::{conversations::*, Error, Operation, Outcome, Result};
use rvoip_uctp::v2::{Envelope, Payload, Scope};
pub(crate) fn operation(e: &Envelope) -> Result<Option<Operation>> {
    if !matches!(
        e.payload(),
        Payload::ConversationCreate(_)
            | Payload::ConversationList(_)
            | Payload::ConversationClose(_)
    ) {
        return Ok(None);
    }
    if [Scope::Session, Scope::Connection, Scope::Reply]
        .iter()
        .any(|s| e.scope(*s).is_some())
    {
        return Err(invalid());
    }
    let id = || {
        e.scope(Scope::Operation)
            .map(str::to_owned)
            .ok_or_else(invalid)
    };
    let result = match e.payload() {
        Payload::ConversationCreate(v) => {
            if e.scope(Scope::Conversation).is_some() || e.expected_revision().is_some() {
                return Err(invalid());
            }
            let mut request = CreateRequest {
                tenant_id: Some(v.tenant_id.as_str().into()),
                policy: serde_json::from_value(
                    serde_json::to_value(v.policy).map_err(|_| invalid())?,
                )
                .map_err(|_| invalid())?,
                idle_close_secs: v.idle_close_secs,
                metadata: v.metadata.clone(),
                initial_participants: v
                    .initial_participants
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|p| InitialParticipant {
                        identity_id: p.identity_id.as_str().into(),
                        role: p.role.clone(),
                    })
                    .collect(),
            };
            request.normalize()?;
            Operation::Create {
                request_id: id()?,
                request,
            }
        }
        Payload::ConversationClose(v) => {
            let options = CloseOptions {
                expected_revision: e.expected_revision(),
                reason_code: v.reason_code,
                reason: v.reason.clone(),
            };
            options.validate()?;
            Operation::Close {
                request_id: id()?,
                conversation_id: e.scope(Scope::Conversation).ok_or_else(invalid)?.into(),
                options,
            }
        }
        Payload::ConversationList(v) => {
            if e.scope(Scope::Operation).is_some()
                || e.scope(Scope::Conversation).is_some()
                || e.expected_revision().is_some()
            {
                return Err(invalid());
            }
            let query = ListQuery {
                filter: match &v.filter {
                    None => Default::default(),
                    Some(v) => serde_json::from_value(v.clone()).map_err(|_| invalid())?,
                },
                cursor: v.cursor.clone(),
                limit: v
                    .limit
                    .map(u32::try_from)
                    .transpose()
                    .map_err(|_| invalid())?,
            };
            query.validate()?;
            Operation::Conversations { query }
        }
        _ => return Ok(None),
    };
    Ok(Some(result))
}
fn invalid() -> Error {
    Error::new(
        "invalid-request",
        "Invalid conversation command or resource assertion",
    )
}
impl Service {
    pub(crate) async fn canonical_conversation_held(
        &self,
        credential: String,
        operation: Operation,
        authority: Option<StoreInvocationAuthority>,
    ) -> Result<Outcome> {
        if matches!(operation, Operation::Close { .. }) && self.canonical_runtime.get().is_some() {
            return self
                .runtime_close_conversation(credential, operation, authority, None)
                .await;
        }
        let store = self.store.clone();
        let outcome = tokio::task::spawn_blocking(move || match authority {
            Some(authority) => store.execute_conversation_with_peer(
                &credential,
                &operation,
                authority.peer_guard().ok_or_else(Error::forbidden)?,
            ),
            None => store.execute(&credential, &operation),
        })
        .await
        .map_err(|_| Error::storage())?;
        if outcome.is_ok() {
            self.notify_changed();
        }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn envelope(kind: &str, payload: serde_json::Value) -> serde_json::Value {
        json!({"v":2,"type":kind,"id":"fixture","ts":chrono::Utc::now(),"payload":payload})
    }
    #[test]
    fn canonical_conversation_assertions_and_unknown_filter_fields_are_not_discarded() {
        let mut create = envelope(
            "conversation.create",
            json!({"tenant_id":"tnt_default","policy":"persistent"}),
        );
        create["operation_id"] = json!("logical");
        create["cid"] = json!("client_selected");
        assert!(operation(&Envelope::from_value(create).unwrap()).is_err());
        for filter in [
            json!({"unknown":"discard-me"}),
            json!({"state":"invalid"}),
            json!({"since":"invalid-time"}),
        ] {
            let e = Envelope::from_value(envelope("conversation.list", json!({"filter":filter})))
                .unwrap();
            assert!(operation(&e).is_err());
        }
        let mut list = envelope("conversation.list", json!({}));
        list["operation_id"] = json!("unused");
        assert!(operation(&Envelope::from_value(list).unwrap()).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn installed_explicit_close_replays_one_verified_terminal_after_restart() {
        use crate::session_runtime::durable_open::TestStore;
        use connect_protocol::{
            events::{EventQuery, JournalData, SnapshotItem, SnapshotQuery},
            messages::{MessageAudience, MessageDraft},
            session_control::{Action, Request},
        };
        let directory = tempfile::tempdir().unwrap();
        for live in [false, true] {
            let path = directory.path().join(format!("close-{live}.sqlite"));
            let world = TestStore::create(&path);
            let cid = world.conversation.clone();
            let key = world.key.clone();
            let service = Service::new(world.store.clone());
            service.install_canonical_runtime().unwrap();
            service.activate_session_journal().await.unwrap();
            let member = world
                .store
                .runtime_session_directory(&cid)
                .unwrap()
                .members
                .iter()
                .find(|p| p.member.identity_id != world.owner)
                .unwrap()
                .member
                .identity_id
                .clone();
            let snapshot = |world: &TestStore| {
                world
                    .store
                    .conversation_snapshot(
                        &key,
                        &cid,
                        SnapshotQuery {
                            page: None,
                            limit: Some(100),
                        },
                    )
                    .unwrap()
            };
            let cursor = snapshot(&world).cursor;
            let invite = |id: &str| Request {
                operation_id: id.into(),
                conversation_id: cid.clone(),
                session_id: id.into(),
                expected_revision: None,
                by_participant: None,
                action: Action::Invite {
                    participants: vec![member.clone()],
                    medium: "voice".into(),
                    intent: "conference".into(),
                    capabilities: json!({"audio":["opus"]}),
                },
            };
            if live {
                service
                    .execute(
                        key.clone(),
                        Operation::SessionControl {
                            request: invite("live"),
                        },
                    )
                    .await
                    .unwrap();
            }
            let close = Operation::Close {
                request_id: "explicit".into(),
                conversation_id: cid.clone(),
                options: CloseOptions {
                    expected_revision: None,
                    reason_code: Some(200),
                    reason: Some("joined".into()),
                },
            };
            let unauthorized = world
                .store
                .issue(
                    &world.owner,
                    connect_store::Scope {
                        operations: vec![close.required_scope().into()],
                        recipients: vec![],
                    },
                    chrono::Utc::now().timestamp() + 600,
                )
                .unwrap();
            assert!(
                matches!(service.execute(unauthorized.id,close.clone()).await,Err(e) if e.code=="forbidden")
            );
            let result = if live {
                let runtime = service.canonical_runtime.get().unwrap();
                let owner = runtime.session_owner.get().unwrap();
                let slot = owner
                    .resolve(&connect_session_runtime::SessionKey {
                        tenant: runtime.session_namespace.clone(),
                        session: connect_session_runtime::SessionId::new("live").unwrap(),
                    })
                    .unwrap();
                let (fenced, release) = owner.hold_recording_for_close_test(slot);
                let work = service.execute(key.clone(), close.clone());
                tokio::pin!(work);
                tokio::select! {
                    _=fenced.cancelled()=>{},
                    _=tokio::time::sleep(std::time::Duration::from_secs(5))=>panic!("No Session fence"),
                    result=&mut work=>panic!("Close returned before its join: {:?}",result.err()),
                }
                // A previously admitted controller cannot reserve new
                // physical work while the original Session is joining.
                assert!(!connect_store::RuntimeSessionMedia::conversation_can_issue(
                    owner.as_ref(),
                    &cid
                ));
                assert!(
                    matches!(world.store.conversation_snapshot(&key,&cid,SnapshotQuery{page:None,limit:Some(100)}),
                    Err(e) if e.code=="unavailable" || e.code=="authority-busy")
                );
                assert!(
                    matches!(service.execute(key.clone(), Operation::Send{request_id:"during-join".into(),
                    conversation_id:cid.clone(),message:MessageDraft::text(MessageAudience::all(),"pending")}).await,
                    Err(e) if e.code=="conversation-closed")
                );
                release.committed();
                tokio::time::timeout(std::time::Duration::from_secs(5), work)
                    .await
                    .unwrap()
            } else {
                service.execute(key.clone(), close.clone()).await
            };
            let Outcome::Conversation(closed) = result.unwrap() else {
                panic!()
            };
            assert!(closed.closed && closed.receipt.is_some());
            service.drain_canonical_runtime().await.unwrap();
            drop(service);
            let world = world.reopen();
            let service = Service::new(world.store.clone());
            service.install_canonical_runtime().unwrap();
            service.activate_session_journal().await.unwrap();
            let Outcome::Conversation(replay) = service
                .canonical_conversation_held(key.clone(), close.clone(), None)
                .await
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(closed, replay);
            let mut changed = close;
            if let Operation::Close { options, .. } = &mut changed {
                options.reason = Some("different".into());
            }
            assert!(
                matches!(service.execute(key.clone(),changed).await,Err(e) if e.code=="conflict")
            );
            let events = world
                .store
                .conversation_events(
                    &key,
                    &cid,
                    EventQuery {
                        after: Some(cursor),
                        limit: Some(100),
                        ..Default::default()
                    },
                )
                .unwrap();
            let facts = events
                .events
                .iter()
                .filter(|e| e.kind == "conversation_closed")
                .collect::<Vec<_>>();
            assert_eq!(facts.len(), 1);
            assert!(facts[0].session_id.is_none());
            assert!(
                matches!(&facts[0].data,JournalData::ConversationClosed(v) if v.reason=="joined" && Some(v.closed_at)==closed.closed_at)
            );
            assert!(snapshot(&world).items.iter().any(|item|matches!(item,SnapshotItem::Conversation(v) if v.closed && v.revision==closed.revision)));
            assert_eq!(
                world
                    .store
                    .membership_snapshot(&key, &cid)
                    .unwrap()
                    .revision,
                closed.revision
            );
            let mut list = ListQuery::default();
            assert!(world
                .store
                .list_conversations(&key, list.clone())
                .unwrap()
                .conversations
                .is_empty());
            list.filter.state = ConversationState::Closed;
            assert_eq!(
                world
                    .store
                    .list_conversations(&key, list)
                    .unwrap()
                    .conversations
                    .len(),
                1
            );
            let late = service
                .execute(
                    key.clone(),
                    Operation::SessionControl {
                        request: invite("new"),
                    },
                )
                .await;
            assert!(
                matches!(&late, Err(e) if e.code == "conversation-closed"),
                "{:?}",
                late.err()
            );
            assert!(
                matches!(service.execute(key.clone(),Operation::Send{request_id:"late".into(),conversation_id:cid.clone(),
                message:MessageDraft::text(MessageAudience::all(),"late")}).await, Err(e) if e.code=="conversation-closed")
            );
            service.drain_canonical_runtime().await.unwrap();
        }
    }
}
