use super::*;
use connect_protocol::provisioning::IdentityKind;

pub(super) fn roster(c: &Connection, cid: &str) -> Result<Vec<Address>> {
    Ok(active(c, cid)?
        .ok_or_else(Error::storage)?
        .into_iter()
        .map(|(m, principal)| Address {
            principal,
            identity: m.identity_id,
            participant: m.participant_id,
            epoch: m.membership_epoch,
        })
        .collect())
}
pub(super) fn appearance(c: &Connection, cid: &str, pid: &str) -> Result<Appearance> {
    if let Some(index) = index(c) {
        let (who, joined) = {
            let state = index.0.read().map_err(storage)?;
            let (_, who) = state
                .participants
                .get(pid)
                .filter(|(id, _)| id == cid)
                .ok_or_else(Error::forbidden)?;
            let member = state
                .rooms
                .get(cid)
                .and_then(|r| r.members.get(who))
                .ok_or_else(Error::forbidden)?;
            (who.clone(), member.joined)
        };
        return Ok(Appearance {
            member: audience::member(c, &who, cid, true)?,
            joined,
            removed: None,
        });
    }
    let (identity,joined):(String,i64)=c.query_row(
        "SELECT identity_id,joined_at FROM participants WHERE conversation_id=?1 AND participant_id=?2 AND active=1",
        params![cid,pid],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(storage)?.ok_or_else(Error::forbidden)?;
    Ok(Appearance {
        member: audience::member(c, &identity, cid, true)?,
        joined,
        removed: None,
    })
}
pub(super) fn invites(c: &Connection, cid: &str, who: &str, issuer: bool) -> Result<Vec<Invite>> {
    crate::authority_facts::all(c,"SELECT sequence,id,identity_id,inviter_id,kind,role,expires_at,created_at,state,joined_epoch
        FROM membership_invitations WHERE conversation_id=?1 AND state='pending'
        AND CASE WHEN ?3 THEN inviter_id=?2 ELSE identity_id=?2 END ORDER BY sequence",params![cid,who,issuer],
        |r|Ok(Invite{sequence:r.get(0)?,id:r.get(1)?,identity:r.get(2)?,inviter:r.get(3)?,kind:r.get(4)?,
            role:r.get(5)?,expires:r.get(6)?,created:r.get(7)?,state:r.get(8)?,joined:r.get(9)?}))
}
fn admit(
    c: &Connection,
    cid: &str,
    who: &str,
    kind: IdentityKind,
    role: &str,
    at: i64,
    addresses: &mut Vec<Address>,
    max: usize,
) -> Result<Appearance> {
    if addresses.len() >= max {
        return Err(Error::new(
            "capacity-exceeded",
            "Conversation participant capacity exceeded",
        ));
    }
    let grants = index(c).ok_or_else(Error::storage)?;
    let existing = grants
        .0
        .read()
        .map_err(storage)?
        .rooms
        .get(cid)
        .and_then(|r| r.members.get(who))
        .map(|a| {
            (
                a.member.participant_id.clone(),
                a.member.membership_epoch,
                a.member.active,
            )
        });
    let (participant, epoch) = match existing {
        Some((pid, epoch, false)) if epoch < 9_007_199_254_740_991 => (pid, epoch + 1),
        Some(_) => return Err(conflict()),
        None => (format!("part_{}", uuid::Uuid::new_v4()), 1),
    };
    let person = crate::identity::directory::lookup(c, who)?;
    if person.kind != kind.as_str() || person.revoked || person.tenant_id != room(c, cid)?.tenant {
        return Err(Error::forbidden());
    }
    let principal = person.keys.ok_or_else(Error::storage)?.1;
    addresses.push(Address {
        principal,
        identity: who.into(),
        participant: participant.clone(),
        epoch,
    });
    Ok(Appearance {
        member: MemberView {
            participant_id: participant,
            conversation_id: cid.into(),
            identity_id: who.into(),
            kind,
            role: role.into(),
            membership_epoch: epoch,
            active: true,
            removal_reason: None,
        },
        joined: at,
        removed: None,
    })
}
fn invitation_result(cid: &str, inv: &Invite, rev: u64) -> MembershipOutcome {
    MembershipOutcome::Invitation {
        invitation: InvitationView {
            invitation_id: inv.id.clone(),
            conversation_id: cid.into(),
            identity_id: inv.identity.clone(),
            expires_at: inv.expires,
            state: inv.state.clone(),
            conversation_revision: rev,
        },
        receipt: None,
    }
}

fn decide(
    c: &Connection,
    store: &Store,
    index: &Index,
    actor: &Actor,
    r: &MembershipRequest,
    at: i64,
) -> Result<(MembershipOutcome, Delta, Vec<Address>)> {
    let cid = r.conversation_id.as_str();
    let expected = crate::membership::revision(c, cid)?;
    if r.expected_revision != expected {
        return Err(conflict());
    }
    let next = expected
        .checked_add(1)
        .filter(|n| *n <= 9_007_199_254_740_991)
        .ok_or_else(conflict)?;
    let closed = room(c, cid)?.closed;
    if (closed || crate::session_media::conversation_close(c, cid)?.is_some())
        && !matches!(
            &r.change,
            MembershipAction::Leave {}
                | MembershipAction::Remove { .. }
                | MembershipAction::RevokeHistoryShare { .. }
        )
    {
        return Err(Error::new("conversation-closed", "Conversation is closed"));
    }
    let mut addresses = roster(c, cid)?;
    let mut delta = Delta::default();
    let own = actor.identity_id.as_str();
    let answer = match &r.change {
        MembershipAction::Invite {
            identity_id,
            kind,
            role,
            expires_at,
        } => {
            if *expires_at <= at || *expires_at > at.saturating_add(604800) {
                return Err(Error::new(
                    "invalid-request",
                    "Invitation lifetime is outside configured bounds",
                ));
            }
            if addresses.iter().any(|a| a.identity == *identity_id) {
                return Err(conflict());
            }
            delta.invites = invites(c, cid, identity_id, false)?;
            for old in &mut delta.invites {
                if old.expires > at {
                    return Err(conflict());
                }
                old.state = "expired".into();
            }
            let seq = index
                .0
                .read()
                .map_err(storage)?
                .invitation_high
                .checked_add(1)
                .ok_or_else(Error::storage)?;
            let new = Invite {
                sequence: seq,
                id: format!("inv_{}", uuid::Uuid::new_v4()),
                identity: identity_id.clone(),
                inviter: own.into(),
                kind: kind.as_str().into(),
                role: role.clone(),
                created: at,
                expires: *expires_at,
                state: "pending".into(),
                joined: None,
            };
            let result = invitation_result(cid, &new, next);
            delta.invites.push(new);
            result
        }
        MembershipAction::Join { invitation_id }
        | MembershipAction::Decline { invitation_id }
        | MembershipAction::CancelInvitation { invitation_id } => {
            let invite = invitation(c, invitation_id, cid)?;
            let mut selected = invites(c, cid, &invite.identity_id, false)?
                .into_iter()
                .find(|row| row.id == *invitation_id)
                .ok_or_else(conflict)?;
            let result = if matches!(r.change, MembershipAction::Join { .. }) {
                if selected.identity != own || selected.expires <= at {
                    return Err(Error::forbidden());
                }
                let kind = serde_json::from_value(serde_json::Value::String(selected.kind.clone()))
                    .map_err(storage)?;
                let new = admit(
                    c,
                    cid,
                    own,
                    kind,
                    &selected.role,
                    at,
                    &mut addresses,
                    store.limits.participants,
                )?;
                selected.joined = Some(new.member.membership_epoch);
                selected.state = "joined".into();
                let participant = new.member.clone();
                delta.member = Some(new);
                MembershipOutcome::Participant {
                    participant,
                    revision: next,
                    receipt: None,
                }
            } else {
                selected.state = if matches!(r.change, MembershipAction::Decline { .. }) {
                    "declined"
                } else {
                    "cancelled"
                }
                .into();
                invitation_result(cid, &selected, next)
            };
            delta.invites.push(selected);
            result
        }
        MembershipAction::Add {
            identity_id,
            kind,
            role,
        } => {
            let new = admit(
                c,
                cid,
                identity_id,
                kind.clone(),
                role,
                at,
                &mut addresses,
                store.limits.participants,
            )?;
            delta.invites = invites(c, cid, identity_id, false)?;
            for old in &mut delta.invites {
                old.state = "cancelled".into();
            }
            let participant = new.member.clone();
            delta.member = Some(new);
            MembershipOutcome::Participant {
                participant,
                revision: next,
                receipt: None,
            }
        }
        MembershipAction::UpdateRole { .. }
        | MembershipAction::Remove { .. }
        | MembershipAction::Leave {} => {
            let pid = match &r.change {
                MembershipAction::UpdateRole { participant_id, .. }
                | MembershipAction::Remove { participant_id, .. } => participant_id,
                _ => {
                    &addresses
                        .iter()
                        .find(|a| a.identity == own)
                        .ok_or_else(Error::forbidden)?
                        .participant
                }
            };
            let mut changed = appearance(c, cid, pid)?;
            let m = &mut changed.member;
            if !actor.permits_recipient(&m.identity_id) {
                return Err(Error::forbidden());
            }
            if let MembershipAction::UpdateRole { role, .. } = &r.change {
                m.role.clone_from(role);
            } else {
                addresses.retain(|a| !a.matches(m));
                delta.invites = invites(c, cid, &m.identity_id, true)?;
                for old in &mut delta.invites {
                    old.state = "cancelled".into();
                }
                m.active = false;
                m.removal_reason = match &r.change {
                    MembershipAction::Remove { reason, .. } => reason.clone(),
                    _ => None,
                };
                changed.removed = Some(at);
            }
            let participant = changed.member.clone();
            delta.member = Some(changed);
            MembershipOutcome::Participant {
                participant,
                revision: next,
                receipt: None,
            }
        }
        MembershipAction::ShareHistory {
            resources,
            participants,
            provenance,
        } => {
            let sources = mutations::shared_sources(c, cid, resources)?;
            let targets = participants
                .iter()
                .map(|p| {
                    addresses
                        .iter()
                        .find(|a| a.participant == *p)
                        .cloned()
                        .ok_or_else(Error::forbidden)
                })
                .collect::<Result<Vec<_>>>()?;
            let sharing_id = format!("share_{}", uuid::Uuid::new_v4());
            delta.share = Some(Share {
                id: sharing_id.clone(),
                owner: own.into(),
                provenance: provenance.clone(),
                created: at,
                revoked: None,
                targets,
                sources,
            });
            MembershipOutcome::Sharing {
                sharing_id,
                conversation_id: cid.into(),
                revision: next,
                receipt: None,
                active: true,
            }
        }
        MembershipAction::RevokeHistoryShare { sharing_id } => {
            let current = index
                .0
                .read()
                .map_err(storage)?
                .rooms
                .get(cid)
                .and_then(|room| room.shares.get(sharing_id))
                .cloned();
            let mut share = match current {
                Some(share) => share,
                None => c
                    .query_row(
                        "SELECT owner_id,provenance,created_at FROM main.history_shares
                    WHERE id=?1 AND conversation_id=?2",
                        params![sharing_id, cid],
                        |row| {
                            Ok(Share {
                                id: sharing_id.clone(),
                                owner: row.get(0)?,
                                provenance: row.get(1)?,
                                created: row.get(2)?,
                                revoked: None,
                                targets: vec![],
                                sources: vec![],
                            })
                        },
                    )
                    .optional()
                    .map_err(storage)?
                    .ok_or_else(Error::forbidden)?,
            };
            if share.owner != own && !actor.permits("admin") {
                return Err(Error::forbidden());
            }
            share.revoked = Some(own.into());
            delta.share = Some(share);
            MembershipOutcome::Sharing {
                sharing_id: sharing_id.clone(),
                conversation_id: cid.into(),
                revision: next,
                receipt: None,
                active: false,
            }
        }
    };
    addresses.sort_by_key(|a| a.principal);
    Ok((answer, delta, addresses))
}

pub(crate) fn stage(
    c: &Connection,
    store: &Store,
    index: Arc<Index>,
    actor: &Actor,
    r: &MembershipRequest,
    origin: &control::Origin,
    resources: Vec<String>,
    digest: &str,
    context: Option<&crate::artifact_links::TaskLinkContext>,
) -> Result<OperationCommit> {
    let owner = store.require_runtime_owner()?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|s| s.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let at = now();
    let info = room(c, &r.conversation_id)?;
    let tenant_id = info.tenant;
    let conversation = info.key;
    let (tenant, principal) = crate::identity::directory::keys(c, &actor.identity_id, &tenant_id)?;
    let (result, delta, addresses) = match decide(c, store, &index, actor, r, at) {
        Ok((mut answer, delta, addresses)) => {
            if context.is_none() {
                answer.set_receipt(Some(
                    connect_protocol::transitions::MutationReceipt::committed(
                        r.operation_id.clone(),
                        r.conversation_id.clone(),
                    ),
                ))
            }
            (Ok(answer), delta, addresses)
        }
        Err(e)
            if matches!(
                e.code.as_str(),
                "conflict" | "conversation-closed" | "invalid-request" | "capacity-exceeded"
            ) =>
        {
            (Err(e), Delta::default(), Vec::new())
        }
        Err(e) => return Err(e),
    };
    let participant = if origin.authority == "invitation" {
        delta
            .member
            .as_ref()
            .map(|a| (a.member.participant_id.clone(), a.member.membership_epoch))
    } else {
        origin.participant.clone()
    };
    let decision = Decision {
        tenant,
        tenant_id,
        principal,
        conversation,
        issuer: actor.identity_id.clone(),
        request: r.clone(),
        at,
        digest: digest.into(),
        resources,
        authority: if participant.is_some() {
            "member"
        } else {
            origin.authority
        }
        .into(),
        origin: participant,
        task: context.map(|t| t.task_id.clone()),
        grant: context.and_then(|t| t.grant_id.clone()),
        result: result.clone(),
        delta,
        addresses,
    };
    let env = Envelope {
        seal: decision.seal(&writer)?,
        decision,
    };
    let fact = env
        .decision
        .fact(serde_json::to_vec(&env).map_err(storage)?)?;
    if result.is_ok() {
        let affected = env
            .decision
            .delta
            .member
            .iter()
            .map(|a| a.member.participant_id.as_str())
            .collect::<Vec<_>>();
        store
            .authority_writer_boundary
            .stage_membership(&r.conversation_id, &affected)?;
    }
    let deadline = match &r.change {
        MembershipAction::Join { .. } if result.is_ok() => env
            .decision
            .delta
            .invites
            .first()
            .map_or(actor.expires_at, |i| i.expires.min(actor.expires_at)),
        _ => actor.expires_at,
    };
    let originals = owner
        .session_writer
        .get()
        .ok_or_else(Error::storage)?
        .originals
        .clone();
    store.stage_application(fact, deadline, move |_| {
        index
            .0
            .write()
            .map_err(storage)?
            .install(env.decision, &originals)
    })?;
    Ok(OperationCommit {
        outcome: result.map(Outcome::Membership),
        new_receipt: true,
    })
}
