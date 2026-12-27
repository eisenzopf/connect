//! Configured-participant invitation and consent through the owning journal.
use super::*;
use crate::{
    transitions::private_execution::links::{self, Link},
    RuntimeSessionAdmission,
};
use connect_durable::session_journal::{consultation_join_input, Fact, Phase};
use connect_protocol::{
    membership::MemberView,
    session_control::{Action, Request},
};

pub(crate) fn effective_revision(c: &Connection, row: &rows::Saved) -> Result<u64> {
    let request = rows::request(row)?;
    let original = request.expected_revision;
    if !matches!(request.intent, TransitionIntent::Consult { .. }) {
        return Ok(original);
    }
    if let Some(parent) = native_control::parent(c, &row.record.record_id)? {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        let p = &parent.progress;
        let a = &parent.admission;
        if !row.ledger
            || row.tombstoned
            || p.record != row.record.record_id
            || p.operation != request.operation_id
            || p.command != row.record.command_type
            || p.original_digest != row.digest
            || p.issuer != row.owner
            || a.tenant != row.tenant
            || a.expected != original
            || row.intent.as_ref() != Some(&a.intent)
        {
            return Err(Error::forbidden());
        }
        return links::joined_revision(&owner, &parent);
    }
    if crate::operations::application::history::installed(c)?.is_some_and(|names| {
        names.record(&row.tenant, &row.owner, &request.operation_id)
            != Some(row.record.record_id.as_str())
    }) {
        return Err(Error::forbidden());
    }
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
    // Only the issuer's exact original can absorb the invite/accept delta.
    // Other commands retain their requested revision and fail the caller's
    // topology comparison. Never borrow another controller's approval.
    let mut value = serde_json::to_value(request).map_err(|_| Error::storage())?;
    value
        .as_object_mut()
        .ok_or_else(Error::storage)?
        .remove("operation_id");
    let (hash, intent) = digest(&value)?;
    if let Some(names) = crate::operations::application::history::installed(c)? {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        let issuer = owner
            .identities
            .get()
            .ok_or_else(Error::forbidden)?
            .get(&actor.identity_id)?;
        if issuer.revoked || !Arc::ptr_eq(&owner, &store.require_runtime_owner()?) {
            return Err(Error::forbidden());
        }
        if let Some(record) = native_control::find(
            c,
            &issuer.tenant_id,
            &actor.identity_id,
            &request.operation_id,
        )? {
            let Some(parent) = native_control::parent(c, &record)? else {
                return Ok(request.expected_revision);
            };
            let a = &parent.admission;
            let p = &parent.progress;
            if p.command == "session.consult"
                && p.record == record
                && p.operation == request.operation_id
                && p.issuer == actor.identity_id
                && p.original_digest == hash
                && a.tenant == issuer.tenant_id
                && a.expected == request.expected_revision
                && a.intent == intent
                && a.runtime == store.runtime_epoch()
            {
                return links::joined_revision(&owner, &parent);
            }
            return Ok(request.expected_revision);
        }
        if names
            .record(&issuer.tenant_id, &actor.identity_id, &request.operation_id)
            .is_none()
        {
            return Ok(request.expected_revision);
        }
    }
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
        let primary = crate::peer_authority::connection_participant(
            c,
            &self.request.session_id,
            self.request
                .connection_id
                .as_deref()
                .ok_or_else(Error::forbidden)?,
        )?;
        if private_participants.len() != 2
            || !private_participants.contains(&target.participant_id)
            || target.participant_id == primary
            || target.kind != connect_protocol::provisioning::IdentityKind::Ai
        {
            return Err(Error::forbidden());
        }
        let endpoint_revision: u64 = if let Some(index) =
            crate::operations::application::installed(c)
        {
            let e = index
                .resources
                .endpoint(endpoint)?
                .ok_or_else(Error::forbidden)?;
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
        let prior = if let Some(parent) = native_control::parent(c, &self.record)? {
            let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
            links::joined_endpoint(&owner, &parent)?
        } else {
            if let Some(names) = crate::operations::application::history::installed(c)? {
                let caller = actor_from_connection(c, &self.credential)?;
                let tenant = authority::tenant(c, &caller)?;
                if names.record(&tenant, &caller.identity_id, &self.request.operation_id)
                    != Some(self.record.as_str())
                {
                    return Err(Error::forbidden());
                }
            }
            crate::authority_facts::row(c,
                "SELECT delegate_credential_id,endpoint_id,endpoint_revision FROM issued_native_consultation_joins WHERE operation_record_id=?1",
                params![self.record],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?
        };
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
        if delta != 0 {
            return Err(conflict());
        }
        if session.media != ["audio"]
            || !session
                .capabilities_offer
                .as_ref()
                .and_then(|v| v.get("audio")?.as_array())
                .is_some_and(|codecs| codecs.iter().any(|v| v == "g.711-mu"))
        {
            return Err(Error::new(
                "unsupported-media-profile",
                "Configured consultation join requires a PCMU voice Session",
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
        let (caller, _) = self.require(store, c)?;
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

/// One custody interval. Only the issuing Store can create these requests,
/// the independent credential pins and this private parent reservation.
pub struct RuntimeConsultationJoin {
    commands: [(RuntimeSessionAdmission, Request); 2],
    binding: links::Pending,
}

impl RuntimeConsultationJoin {
    pub fn commands(&self) -> &[(RuntimeSessionAdmission, Request); 2] {
        &self.commands
    }

    pub fn parent(&self) -> &str {
        self.binding.parent()
    }

    pub fn current(&self) -> bool {
        self.binding.current() && self.commands.iter().all(|(proof, _)| proof.current())
    }

    pub fn group(
        &self,
        writer: &connect_durable::Durable,
        children: [Fact; 2],
    ) -> Result<(Vec<Fact>, [u8; 32])> {
        let mut facts = Vec::with_capacity(3);
        for ((proof, request), mut fact) in self.commands.iter().zip(children) {
            if fact.tenant_k != proof.tenant_k
                || fact.conversation_k != Some(proof.conversation_k)
                || fact.actor_k != proof.resolve(&proof.member.identity_id)?.principal_k
                || fact.revision
                    != Some(
                        request
                            .expected_revision
                            .and_then(|n| n.checked_add(1))
                            .and_then(|n| n.try_into().ok())
                            .ok_or_else(conflict)?,
                    )
                || !matches!(&fact.phase, Phase::Immediate { mutation_id, .. } if mutation_id == &request.operation_id)
            {
                return Err(conflict());
            }
            fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
            facts.push(fact);
        }
        facts.push(self.binding.fact(&facts, writer)?);
        let input = consultation_join_input(&facts).map_err(|_| Error::storage())?;
        let witness = writer
            .ids()
            .close_witness(&writer.installation_id(), &input);
        Ok((facts, witness))
    }

    pub fn publish(&self) -> Result<()> {
        self.binding.publish_join()
    }
}

impl Store {
    pub fn join_configured_native_consultant(
        &self,
        origin: &NativeConsultationOrigin,
        delegate: &str,
        endpoint: &str,
    ) -> Result<bool> {
        // Acquire one conversation writer, then derive both independent
        // command grants from that generation. No SQL handle crosses dispatch.
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let (directory, held) =
            self.hold_close_directory(&origin.request.conversation_id, &wait)?;
        let owner = self.require_runtime_owner()?;
        let join = {
            let c = self.connection_with_authority(&held)?;
            crate::authority_facts::steady(&c, |c| {
                let Some(plan) = origin.join_plan(self, c, delegate, endpoint)? else {
                    return Ok(None);
                };
                let admit = |credential: &str, mut request: Request| {
                    request.normalize()?;
                    let metadata = crate::peer_credentials::credential_metadata(c, credential)?;
                    directory.command(&metadata, &request)?;
                    let witness =
                        crate::peer_authority::credential_witness::session_http(&owner, &metadata)?;
                    let proof = RuntimeSessionAdmission::bind(
                        directory.clone(),
                        &metadata,
                        witness,
                        held.clone(),
                        None,
                        Some(&request),
                        None,
                    )?;
                    Ok::<_, Error>((proof, request))
                };
                let invite = admit(&origin.credential, plan.invite)?;
                let accept = admit(delegate, plan.accept)?;
                if accept.0.member != plan.member {
                    return Err(Error::forbidden());
                }
                let base = origin.request.expected_revision;
                let binding = links::stage(
                    self,
                    c,
                    &origin.record,
                    Link::Joined {
                        participant: plan.member.participant_id,
                        epoch: plan.member.membership_epoch,
                        credential: delegate.into(),
                        endpoint: endpoint.into(),
                        revision: plan.endpoint_revision,
                        base,
                        effective: base.checked_add(2).ok_or_else(conflict)?,
                        invite: invite.1.operation_id.clone(),
                        accept: accept.1.operation_id.clone(),
                    },
                )?;
                Ok(Some(RuntimeConsultationJoin {
                    commands: [invite, accept],
                    binding,
                }))
            })?
        };
        let Some(join) = join else { return Ok(false) };
        wait.check()?;
        self.run_consultation_join(join)?;
        Ok(true)
    }
}
