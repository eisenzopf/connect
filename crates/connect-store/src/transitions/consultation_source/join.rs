//! Configured-participant invitation and consent through the owning journal.
use super::*;
use connect_protocol::{
    membership::MemberView,
    session_control::{Action, Request},
};

pub(crate) fn effective_revision(c: &Connection, row: &rows::Saved) -> Result<u64> {
    let original = rows::request(row)?.expected_revision;
    let revision: Option<u64> = c.query_row(
        "SELECT effective_revision FROM issued_native_consultation_joins WHERE operation_record_id=?1 AND original_digest=?2 AND base_revision=?3",
        params![row.record.record_id,row.digest,original], |r|r.get(0)
    ).optional().map_err(|_|Error::storage())?;
    Ok(revision.unwrap_or(original))
}

pub(crate) fn admission_revision(
    c: &Connection,
    actor: &Actor,
    request: &TransitionRequest,
    store: &Store,
) -> Result<u64> {
    if !matches!(request.intent, TransitionIntent::Consult { .. }) {
        return Ok(request.expected_revision);
    }
    // This runs on current private media reads before completion. Resolve only
    // the causal revision binding, not effects, results and the whole journal.
    // Cache the compiled program; every call still binds the complete original
    // intent and reads current rows under its caller's authority fence.
    let mut value = serde_json::to_value(request).map_err(|_| Error::storage())?;
    value
        .as_object_mut()
        .ok_or_else(Error::storage)?
        .remove("operation_id");
    let (hash, intent) = digest(&value)?;
    let revision:Option<u64>=c.prepare_cached("SELECT j.effective_revision FROM private_execution_operations o
        JOIN issued_native_consultation_joins j ON j.operation_record_id=o.record_id AND j.original_digest=o.digest AND j.base_revision=o.expected_revision
        JOIN identities i ON i.id=o.owner_id AND i.tenant_id=o.tenant_id AND i.revoked=0
        WHERE o.owner_id=?1 AND o.operation_id=?2 AND o.ledger_version=1 AND o.command_type='session.consult'
        AND o.expected_revision=?3 AND o.digest=?4 AND o.intent_json=?5 AND j.runtime_epoch=?6")
        .map_err(|_|Error::storage())?.query_row(params![actor.identity_id,request.operation_id,request.expected_revision,hash,intent,store.runtime_epoch()],|r|r.get(0)).optional().map_err(|_|Error::storage())?;
    Ok(revision.unwrap_or(request.expected_revision))
}

#[derive(PartialEq, Eq)]
struct Join {
    invite: Request,
    accept: Request,
    member: MemberView,
    endpoint_revision: u64,
}

impl NativeConsultationOrigin {
    fn join_plan(
        &self,
        store: &Store,
        c: &Connection,
        delegate: &str,
        endpoint: &str,
    ) -> Result<Option<Join>> {
        let actor = actor_from_connection(c, delegate)?;
        actor.require("session.accept")?;
        let target =
            crate::audience::member(c, &actor.identity_id, &self.request.conversation_id, true)?;
        let TransitionIntent::Consult {
            private_participants,
            ..
        } = &self.request.intent
        else {
            return Err(Error::forbidden());
        };
        let primary: String = crate::authority_facts::row(
            c,
            "SELECT participant_id FROM current_native_connections WHERE id=?1 AND session_id=?2",
            params![
                self.request
                    .connection_id
                    .as_deref()
                    .ok_or_else(Error::forbidden)?,
                self.request.session_id
            ],
            |r| r.get(0),
        )?
        .ok_or_else(Error::forbidden)?;
        if private_participants.len() != 2
            || !private_participants.contains(&target.participant_id)
            || target.participant_id == primary
            || target.kind != connect_protocol::provisioning::IdentityKind::Ai
        {
            return Err(Error::forbidden());
        }
        let endpoint_revision: u64 = if let Some(e) = crate::operations::application::installed(c)
            .map(|o| o.resources.endpoint(endpoint))
            .transpose()?
            .flatten()
        {
            if !e.verified()
                || e.device.identity != actor.identity_id
                || !matches!(e.transport.as_str(), "quic" | "webtransport")
            {
                return Err(Error::forbidden());
            }
            e.revision
        } else {
            crate::authority_facts::row(c,
            "SELECT e.revision FROM endpoints e JOIN devices d ON d.id=e.device_id AND d.identity_id=e.identity_id AND d.tenant_id=e.tenant_id AND d.revoked=0 JOIN identities i ON i.id=e.identity_id AND i.tenant_id=e.tenant_id AND i.kind='ai' AND i.revoked=0 WHERE e.id=?1 AND e.identity_id=?2 AND e.transport IN ('quic','webtransport') AND e.verification_state='verified'",
            params![endpoint,actor.identity_id],|r|r.get(0))?.ok_or_else(Error::forbidden)?
        };
        let sid = &self.request.session_id;
        let current =
            crate::runtime_membership::adapters::ready(c, &self.request.conversation_id, sid)?;
        let present = crate::runtime_membership::adapters::present(
            c,
            sid,
            &target.participant_id,
            target.membership_epoch,
        )?
        .is_some_and(|m| m.identity == actor.identity_id);
        let prior:Option<(String,String,u64)>=crate::authority_facts::row(c,
            "SELECT delegate_credential_id,endpoint_id,endpoint_revision FROM issued_native_consultation_joins WHERE operation_record_id=?1",
            params![self.record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
        if let Some((saved, key, revision)) = prior {
            self.require(store, c)?;
            if saved != delegate || key != endpoint || revision != endpoint_revision || !present {
                return Err(Error::forbidden());
            }
            return Ok(None);
        }
        let session = &current.session;
        let base = self.request.expected_revision;
        let delta = session
            .topology_revision
            .checked_sub(base)
            .ok_or_else(conflict)?;
        if delta == 0 && present {
            self.require(store, c)?;
            return Ok(None);
        }
        if delta > 2 || (delta == 2) != present {
            return Err(conflict());
        }
        if session.media != ["audio"] {
            return Err(Error::new(
                "unsupported-media-profile",
                "Configured consultation join requires a voice Session",
            ));
        }
        let row = rows::by_record(c, &self.record)?;
        if row.record.state != OperationState::Accepted
            || row.native_consultation
            || row.native_provider
            || !row.record.effects.is_empty()
        {
            return Err(conflict());
        }
        // Bind both stable child IDs to the same physical endpoint. A
        // rotation during either journal wait cannot inherit the invitation.
        let (key, _) = digest(&serde_json::json!([
            self.record,
            self.digest,
            delegate,
            endpoint,
            endpoint_revision,
            target.participant_id,
            target.membership_epoch
        ]))?;
        let command = |suffix: &str, expected, action| Request {
            operation_id: format!("pvj_{key}_{suffix}"),
            conversation_id: self.request.conversation_id.clone(),
            session_id: sid.clone(),
            by_participant: None,
            expected_revision: Some(expected),
            action,
        };
        let invite = command(
            "invite",
            base,
            Action::Invite {
                participants: vec![target.participant_id.clone()],
                medium: "voice".into(),
                intent: session.intent.clone().ok_or_else(Error::forbidden)?,
                capabilities: session
                    .capabilities_offer
                    .clone()
                    .ok_or_else(Error::forbidden)?,
            },
        );
        let accept = command(
            "accept",
            base.checked_add(1).ok_or_else(conflict)?,
            Action::Accept {
                capabilities: serde_json::json!({"audio":["g.711-mu"]}),
            },
        );
        let join = if delta != 0 {
            let caller = actor_from_connection(c, &self.credential)?;
            crate::runtime_membership::invitation(
                c,
                &caller,
                &invite,
                Some(&target.participant_id),
            )?;
            Some(session.topology_revision)
        } else {
            None
        };
        let (caller, _) = self.require_at(store, c, join)?;
        caller.require("session.invite")?;
        if !actor.permits_recipient(&caller.identity_id)
            || !caller.permits_recipient(&actor.identity_id)
        {
            return Err(Error::forbidden());
        }
        Ok(Some(Join {
            invite,
            accept,
            member: target,
            endpoint_revision,
        }))
    }
}

impl Store {
    /// Dispatch two independent, issuer-bound commands. Between them the
    /// target is only invited and cannot publish. After interruption retry
    /// the original receipts, then bind the confirmed delta to the adapter.
    pub fn join_configured_native_consultant(
        &self,
        origin: &NativeConsultationOrigin,
        delegate: &str,
        endpoint: &str,
    ) -> Result<bool> {
        let interval = || {
            self.stable_authority(
                &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
                || {
                    let c = self.connection()?;
                    crate::authority_admission::conversation_scopes(
                        &c,
                        &origin.request.conversation_id,
                        crate::AuthorityMode::Write,
                    )
                },
            )
        };
        let plan = || {
            let held = interval()?;
            let c = self.connection_with_authority(&held)?;
            crate::authority_facts::steady(&c, |c| origin.join_plan(self, c, delegate, endpoint))
        };
        let Some(initial) = plan()? else {
            return Ok(false);
        };
        let base = origin.request.expected_revision;
        let run = |credential: &str, request: &Request| -> Result<()> {
            let (record, _) = self.run_routed_receipt(credential, request.clone(), None)?;
            let outcome: connect_protocol::Outcome =
                serde_json::from_value(record.result.ok_or_else(conflict)?)
                    .map_err(|_| Error::storage())?;
            let connect_protocol::Outcome::SessionControl(receipt) = outcome else {
                return Err(conflict());
            };
            if record.state != OperationState::Completed
                || receipt.operation_id != request.operation_id
                || receipt.session.id != request.session_id
                || receipt.session.conversation_id != request.conversation_id
                || receipt.session.topology_revision
                    != request
                        .expected_revision
                        .and_then(|base| base.checked_add(1))
                        .ok_or_else(conflict)?
            {
                return Err(conflict());
            }
            Ok(())
        };
        // During replay the current Session may already include acceptance.
        // Compare the immutable invite receipt, not that later projection.
        run(&origin.credential, &initial.invite)?;
        let Some(again) = plan()? else {
            return Ok(false);
        };
        if again != initial {
            return Err(conflict());
        }
        run(delegate, &initial.accept)?;
        let effective = base.checked_add(2).ok_or_else(conflict)?;

        let held = interval()?;
        let mut c = self.connection_with_authority(&held)?;
        let tx = c
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::storage())?;
        let Some(final_plan) = origin.join_plan(self, &tx, delegate, endpoint)? else {
            return Ok(false);
        };
        let live = crate::runtime_membership::adapters::ready(
            &tx,
            &origin.request.conversation_id,
            &origin.request.session_id,
        )?;
        if initial != final_plan || live.session.topology_revision != effective {
            return Err(conflict());
        }
        if crate::runtime_membership::topology::attempts::control::admission(&tx, &origin.record)?
            .is_some()
        {
            use crate::transitions::private_execution::links::{self, Link};
            let pending = links::stage(
                self,
                &tx,
                &origin.record,
                Link::Joined {
                    participant: initial.member.participant_id,
                    epoch: initial.member.membership_epoch,
                    credential: delegate.into(),
                    endpoint: endpoint.into(),
                    revision: initial.endpoint_revision,
                    base,
                    effective,
                    invite: initial.invite.operation_id,
                    accept: initial.accept.operation_id,
                },
            )?;
            origin.require(self, &tx)?;
            links::commit(tx, Some(pending))?;
            return Ok(true);
        }
        tx.execute("INSERT INTO native_consultation_joins VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
            params![origin.record,origin.runtime,origin.digest,initial.member.participant_id,
                initial.member.membership_epoch,delegate,endpoint,initial.endpoint_revision,base,effective,
                initial.invite.operation_id,initial.accept.operation_id,crate::now()]).map_err(|_|Error::storage())?;
        origin.require(self, &tx)?;
        tx.commit().map_err(|_| Error::storage())?;
        Ok(true)
    }
}
