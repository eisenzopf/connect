use crate::{identity::actor_from_connection, Actor, Store};
use connect_protocol::{Error, Operation, Outcome, Result};
pub(crate) struct AuthorizedConversation {
    pub participants: Vec<String>,
    pub closed: bool,
}
use rusqlite::{Connection, TransactionBehavior};

impl Store {
    /// Execute one currently authorized operation and atomically retain its receipt.
    pub fn execute(&self, credential_id: &str, operation: &Operation) -> Result<Outcome> {
        self.execute_with_runtime(
            credential_id,
            operation,
            &crate::DiscoveryRuntime::default(),
        )
    }
    /// Runtime discovery does not change transaction ownership or resource authority.
    pub fn execute_with_runtime(
        &self,
        credential_id: &str,
        operation: &Operation,
        runtime: &crate::DiscoveryRuntime,
    ) -> Result<Outcome> {
        self.execute_runtime_authority(credential_id, operation, runtime, None)
    }
    /// Protected composition for an authority-changing ordinary operation. The
    /// caller retains its owned write proof through effects and actual delivery.
    /// Read proofs and proofs from a different Store fail without reacquisition.
    pub fn execute_authority_mutation(
        &self,
        credential_id: &str,
        operation: &Operation,
        held: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<Outcome> {
        if !crate::authority_admission::operation_writes_authority(operation) {
            return Err(Error::forbidden());
        }
        self.execute_runtime_authority(
            credential_id,
            operation,
            &crate::DiscoveryRuntime::default(),
            Some(held),
        )
    }
    pub(crate) fn execute_runtime_authority(
        &self,
        credential_id: &str,
        operation: &Operation,
        runtime: &crate::DiscoveryRuntime,
        held: Option<&std::sync::Arc<crate::AuthorityGuardSet>>,
    ) -> Result<Outcome> {
        self.execute_runtime_composed(credential_id, operation, runtime, held, None)
    }
    /// Canonical signed commands retain their exact owned proof through SQL.
    pub fn execute_conversation_with_peer(
        &self,
        credential: &str,
        operation: &Operation,
        peer: &crate::PeerAuthorityGuard,
    ) -> Result<Outcome> {
        self.execute_runtime_composed(
            credential,
            operation,
            &crate::DiscoveryRuntime::default(),
            Some(Self::peer_scopes(peer)),
            Some(peer),
        )
    }
    pub(crate) fn execute_runtime_composed(
        &self,
        credential_id: &str,
        operation: &Operation,
        runtime: &crate::DiscoveryRuntime,
        held: Option<&std::sync::Arc<crate::AuthorityGuardSet>>,
        peer: Option<&crate::PeerAuthorityGuard>,
    ) -> Result<Outcome> {
        if peer.is_none() && held.is_none() {
            if let Some(result) = self.runtime_session_operation(credential_id, operation) {
                return result;
            }
        }
        if let Some(peer) = peer {
            let c = self.connection()?;
            self.require_peer_control(&c, peer, credential_id, operation)?;
        }
        match operation {
            Operation::MembershipSnapshot { conversation_id } => {
                return self
                    .membership_snapshot(credential_id, conversation_id)
                    .map(Outcome::MembershipSnapshot)
            }
            Operation::MembershipInvitations { after, limit } => {
                return self
                    .membership_invitations(credential_id, after.as_deref(), *limit)
                    .map(Outcome::MembershipInvitations)
            }
            _ => (),
        }
        if let Operation::SessionObservations {
            conversation_id,
            session_id,
            query,
        } = operation
        {
            return self
                .session_observations_held(
                    credential_id,
                    conversation_id,
                    session_id,
                    query.clone(),
                    held,
                )
                .map(Outcome::SessionObservations);
        }
        if let Operation::ConversationSnapshot {
            conversation_id,
            query,
        } = operation
        {
            return self
                .conversation_snapshot(credential_id, conversation_id, query.clone())
                .map(Outcome::ConversationSnapshot);
        }
        if let Operation::ConversationEvents {
            conversation_id,
            query,
        } = operation
        {
            return self
                .conversation_events(credential_id, conversation_id, query.clone())
                .map(Outcome::ConversationEvents);
        }
        if let Operation::Transition { request } = operation {
            return self
                .admit_transition(credential_id, *request.clone())
                .map(Outcome::DurableOperation);
        }
        if let Operation::DurableOperation { request } = operation {
            return self
                .execute_operation_action(credential_id, request.clone())
                .map(Outcome::DurableOperation);
        }
        if let Operation::Task { request } = operation {
            return self
                .execute_task_with_runtime(credential_id, request, runtime)
                .map(|outcome| Outcome::Task(Box::new(outcome)));
        }
        if let Operation::Conversations { query } = operation {
            return self
                .list_conversations_held(credential_id, query.clone(), held, peer)
                .map(Outcome::Conversations);
        }
        let _upload = self.prepare_artifact_io(operation, None, |c| {
            if let Some(peer) = peer {
                self.require_peer_control(c, peer, credential_id, operation)?;
            }
            let actor = actor_from_connection(c, credential_id)?;
            if let Some(id) = operation.request_id() {
                crate::operations::receipts::valid_id(id)?;
                if crate::operations::receipts::receipt(c, &actor.identity_id, id)?.is_some() {
                    return Ok(None);
                }
                crate::transitions::reject_reserved_id(c, &actor, id)?;
            }
            Ok(Some(actor))
        })?;
        let creation = if let Operation::Create {
            request_id,
            request,
        } = operation
        {
            Some(if let Some(peer) = peer {
                (
                    peer.creation_id.clone().ok_or_else(Error::forbidden)?,
                    Self::peer_scopes(peer).clone(),
                )
            } else {
                self.create_authority(credential_id, request_id, request, held)?
            })
        } else {
            None
        };
        if let Operation::ConnectionPrepare { request } = operation {
            self.make_room_for_call(&request.intent.session_id)?;
        }
        let _authority = if let Some((_, guard)) = &creation {
            Some(guard.clone())
        } else if crate::authority_admission::operation_writes_authority(operation) {
            Some(self.operation_authority(credential_id, operation, held)?)
        } else {
            None
        };
        let mut connection = self.connection()?;
        if matches!(
            operation,
            Operation::Resolve { .. }
                | Operation::History { .. }
                | Operation::Inbox { .. }
                | Operation::ContactState { .. }
        ) && self.has_session_journal()
        {
            // An inbox spans rooms. Contact state also reads the peer's
            // credential. Fence both against changes through disclosure.
            let spans_owners = matches!(
                operation,
                Operation::Inbox { .. } | Operation::ContactState { .. }
            );
            let window = if spans_owners {
                crate::authority_facts::MountedRead::begin(&connection)?
            } else {
                None
            };
            if !spans_owners || window.is_some() {
                let actor = actor_from_connection(&connection, credential_id)?;
                let room = match operation {
                    Operation::History {
                        conversation_id, ..
                    } => Some(conversation_id.as_str()),
                    _ => None,
                };
                let _guard = self.directory_read(&connection, &actor, room, held)?;
                if let Operation::ContactState { peer_identity_id } = operation {
                    actor.require(operation.required_scope())?;
                    let view = crate::contacts::state(&connection, &actor, peer_identity_id)?;
                    crate::operations::current_reader(
                        &connection,
                        &actor,
                        operation.required_scope(),
                    )?;
                    if peer.is_some_and(|proof| !proof.current()) {
                        return Err(Error::forbidden());
                    }
                    let view = window.ok_or_else(Error::storage)?.finish(view)?;
                    let at = crate::now();
                    if at >= actor.expires_at {
                        return Err(Error::forbidden());
                    }
                    return Ok(Outcome::Contact(view.disclose(at)));
                }
                let read = crate::operations::execute(
                    &connection,
                    &actor,
                    operation,
                    runtime,
                    self,
                    None,
                )?;
                if peer.is_some_and(|proof| !proof.current()) {
                    return Err(Error::forbidden());
                }
                return match window {
                    Some(window) => window.finish(read.outcome?),
                    None => read.outcome,
                };
            }
        }
        if let Some(authority) = &_authority {
            connection.bind_available_mutation_authority(self, authority)?;
        }
        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential_id)?;
        if let Some(peer) = peer {
            self.require_peer_control(&tx, peer, credential_id, operation)?;
        }
        if self.local_message(&tx, &actor, operation)? {
            return self.commit_message(tx, &actor, operation, peer);
        }
        let tx = crate::artifacts::Transaction::new(self, tx);
        let result = crate::operations::execute_prepared(
            &tx,
            &actor,
            operation,
            runtime,
            self,
            _authority.as_deref(),
            creation.as_ref().map(|(id, _)| id.as_str()),
        )?;
        if result.new_receipt {
            if let connect_protocol::Operation::ConnectionPrepare { request } = operation {
                if crate::operations::application::installed(&tx).is_some() {
                    self.limit_preparation(peer.map_or(i64::MAX, |p| p.expires_at()))?;
                } else if let Some(parent) = crate::protected_sdp::parent::offer(
                    &tx,
                    &actor.identity_id,
                    &request.intent,
                    &request.preparation_id,
                )? {
                    self.stage_application(
                        parent.fact.clone(),
                        actor
                            .expires_at
                            .min(peer.map_or(i64::MAX, |p| p.expires_at())),
                        move |_| parent.publish(),
                    )?;
                }
            }
        }
        #[cfg(feature = "test-support")]
        if result.new_receipt {
            if let Some(id) = operation.request_id() {
                crate::fault_point("before-commit", id);
            }
        }
        if let Some(peer) = peer {
            self.require_peer_source(&tx, peer, credential_id)?;
        }
        tx.commit()?;
        if result.new_receipt {
            if let Ok(Outcome::Membership(
                connect_protocol::membership::MembershipOutcome::Participant {
                    participant, ..
                },
            )) = &result.outcome
            {
                if !participant.active
                    && participant.kind == connect_protocol::provisioning::IdentityKind::Ai
                {
                    if let Some(owner) = crate::authority_facts::active_owner(&connection) {
                        owner.memberships.withdraw_assistant(participant);
                    }
                }
            }
        }
        #[cfg(feature = "test-support")]
        if result.new_receipt {
            if let Some(id) = operation.request_id() {
                crate::fault_point("after-commit", id);
                self.committed_change_for_test(id);
            }
        }
        result.outcome
    }
}
fn invalid(message: &str) -> Error {
    Error::new("invalid-request", message)
}
pub(crate) fn page_limit(value: u32, max: u32) -> Result<()> {
    if value == 0 || value > max {
        Err(invalid("Page size exceeds configured bounds"))
    } else {
        Ok(())
    }
}
pub(crate) fn authorized_conversation(
    c: &Connection,
    actor: &Actor,
    id: &str,
) -> Result<AuthorizedConversation> {
    crate::audience::member(c, &actor.identity_id, id, true)?;
    if crate::membership::journal::index(c).is_some() {
        let room = crate::membership::journal::room(c, id)?;
        let mut participants = vec![];
        for m in crate::membership::journal::roster(c, id, usize::MAX)? {
            let person = crate::identity::directory::lookup(c, &m.identity_id)?;
            if !person.revoked && person.tenant_id == room.tenant {
                participants.push(m.identity_id);
            }
        }
        if !participants.contains(&actor.identity_id) {
            return Err(Error::forbidden());
        }
        participants.sort_unstable();
        return Ok(AuthorizedConversation {
            participants,
            closed: room.closed || crate::session_media::fenced(c, id)?,
        });
    }
    let closed: Option<bool> = crate::authority_facts::row(
        c,
        "SELECT closed FROM conversations WHERE id=?1",
        rusqlite::params![id],
        |r| r.get(0),
    )?;
    let closed = closed.ok_or_else(Error::forbidden)? || crate::session_media::fenced(c, id)?;
    let participants = crate::authority_facts::all(c, "SELECT p.identity_id FROM participants p JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id WHERE p.conversation_id=?1 AND p.active=1 AND i.revoked=0 ORDER BY p.identity_id", rusqlite::params![id], |r| r.get::<_, String>(0))?;
    if !participants.contains(&actor.identity_id) {
        return Err(Error::forbidden());
    }
    Ok(AuthorizedConversation {
        participants,
        closed,
    })
}
pub(crate) fn capacity(c: &Connection, events: u64, bytes: u64, store: &Store) -> Result<bool> {
    Ok(
        crate::tasks::budget::journal(c, store.limits.journal_events, events)?
            && crate::tasks::budget::message_bytes(c, store.limits.message_storage_bytes, bytes)?,
    )
}
/// Ask as a writer does, so an unrelated test's unowned commit cannot leave
/// the resident count awaiting a rebuild.
#[cfg(test)]
pub(crate) fn writer_capacity(store: &Store, events: u64) -> bool {
    let mut c = store.connection_for_local_mutation().unwrap();
    let tx = c
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    capacity(&tx, events, 0, store).unwrap()
}
#[cfg(test)]
pub(crate) fn insert_event(
    c: &Connection,
    recipient: &str,
    conversation: &str,
    kind: &str,
    message: Option<&str>,
) -> Result<()> {
    insert_events(c, [recipient], conversation, kind, message)
}

pub(crate) fn insert_events<'a>(
    c: &Connection,
    recipients: impl IntoIterator<Item = &'a str>,
    conversation: &str,
    kind: &str,
    message: Option<&str>,
) -> Result<()> {
    let rows = recipients
        .into_iter()
        .map(|recipient| crate::journal_append::JournalRow {
            message_id: message,
            ..crate::journal_append::JournalRow::new(
                uuid::Uuid::new_v4().to_string(),
                recipient,
                conversation,
                kind,
            )
        })
        .collect::<Vec<_>>();
    crate::journal_append::append_all(c, &rows)
}

pub(crate) fn insert_session_events(
    c: &Connection,
    recipients: &[String],
    session: &connect_protocol::Session,
    kind: &str,
) -> Result<()> {
    let body = serde_json::to_string(session).map_err(|_| Error::storage())?;
    let rows = recipients
        .iter()
        .map(|recipient| crate::journal_append::JournalRow {
            session_json: Some(body.clone()),
            ..crate::journal_append::JournalRow::new(
                uuid::Uuid::new_v4().to_string(),
                recipient,
                &session.conversation_id,
                kind,
            )
        })
        .collect::<Vec<_>>();
    crate::journal_append::append_all(c, &rows)
}
pub(crate) fn insert_artifact_events(
    c: &Connection,
    recipients: &[String],
    artifact: &connect_protocol::Artifact,
    kind: &str,
) -> Result<()> {
    let body = serde_json::to_string(artifact).map_err(|_| Error::storage())?;
    let rows = recipients
        .iter()
        .map(|recipient| crate::journal_append::JournalRow {
            artifact_json: Some(body.clone()),
            ..crate::journal_append::JournalRow::new(
                uuid::Uuid::new_v4().to_string(),
                recipient,
                &artifact.conversation_id,
                kind,
            )
        })
        .collect::<Vec<_>>();
    crate::journal_append::append_all(c, &rows)
}
