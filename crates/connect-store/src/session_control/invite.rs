//! Original and additional invitations share target resolution, capacity and media checks.
use super::*;
use connect_protocol::membership::MemberView;
use connect_protocol::session_control::Target;
mod interrupted;
mod members;

/// Data for one authorized turn. It is consumed inside the same writer
/// transaction and cannot be reconstructed from a caller-supplied roster.
pub(crate) struct Invitation {
    pub(super) request: Request,
    pub(super) issuer: MemberView,
    pub(super) targets: Vec<MemberView>,
    pub(super) new: bool,
}

impl Invitation {
    /// The final writer check already bound the actor to this exact room
    /// membership. An invitation cannot change the issuer's membership.
    pub(crate) fn receipt_origin(&self) -> crate::membership::control::Origin {
        crate::membership::control::Origin {
            authority: "member",
            participant: Some((
                self.issuer.participant_id.clone(),
                self.issuer.membership_epoch,
            )),
        }
    }

    pub(crate) fn apply(
        self,
        c: &Connection,
        actor: &Actor,
        store: &Store,
        publication: &mut Option<Box<crate::session_invitations::publication::Publication>>,
    ) -> Result<Outcome> {
        if self.issuer.identity_id != actor.identity_id {
            return Err(Error::forbidden());
        }
        super::apply_checked(
            c,
            actor,
            &self.request,
            store,
            self.issuer,
            Some((self.targets, self.new)),
            publication,
        )
    }
}

// Resolve only current members of this explicit Conversation. Preserve the
// original requested references in the receipt/digest; resolution grants no join.
pub(super) fn targets(
    c: &Connection,
    store: &Store,
    cid: &str,
    references: &[String],
) -> Result<(Vec<MemberView>, bool)> {
    let ordinary = references
        .iter()
        .all(|name| matches!(Target::parse(name), Ok(Target::Member(_))));
    let mut checked = Vec::with_capacity(references.len());
    let mut seen = BTreeSet::new();
    let mut add = |target: MemberView| -> Result<()> {
        if !seen.insert(target.participant_id.clone()) {
            return Err(Error::new(
                "invalid-request",
                "Repeated Session invitation target",
            ));
        }
        checked.push(target);
        Ok(())
    };
    if ordinary {
        for target in members::resolve(c, cid, references)? {
            add(target.ok_or_else(Error::forbidden)?)?;
        }
    } else {
        for name in references {
            add(crate::session_gateways::resolve(c, store, cid, name)?)?;
        }
    }
    Ok((checked, ordinary))
}
fn current_count(
    c: &Connection,
    store: &Store,
    r: &Request,
    targets: &[MemberView],
) -> Result<(u64, Vec<interrupted::Appearance>)> {
    let mut interrupted = Vec::new();
    let proposed: BTreeSet<_> = targets
        .iter()
        .map(|m| (m.participant_id.as_str(), m.membership_epoch))
        .collect();
    let mut query = c.prepare(
        "SELECT sp.participant_id,sp.membership_epoch FROM session_participants sp
         JOIN participants p ON p.participant_id=sp.participant_id AND p.membership_epoch=sp.membership_epoch
         WHERE sp.session_id=?1 AND p.active=1 AND sp.state NOT IN ('left','removed')",
    ).map_err(|_| Error::storage())?;
    let mut rows = query.query([&r.session_id]).map_err(|_| Error::storage())?;
    let mut live = 0;
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        let member = row
            .get_ref(0)
            .map_err(|_| Error::storage())?
            .as_str()
            .map_err(|_| Error::storage())?;
        let epoch = row.get(1).map_err(|_| Error::storage())?;
        if proposed.contains(&(member, epoch)) {
            interrupted.push(interrupted::original(c, store, r, member, epoch)?);
        } else {
            live += 1;
        }
    }
    Ok((live, interrupted))
}

pub(super) fn apply(
    c: &Connection,
    actor: &Actor,
    r: &Request,
    store: &Store,
    own: &MemberView,
    old: Option<&SessionView>,
    prepared: Option<Vec<MemberView>>,
) -> Result<Option<Box<crate::session_invitations::publication::Publication>>> {
    let Action::Invite {
        participants,
        medium,
        intent,
        capabilities,
    } = &r.action
    else {
        return Err(Error::storage());
    };
    let new = old.is_none();
    let kinds = media(medium)?;
    if !supports(capabilities, capabilities, &kinds) {
        return Err(unsupported());
    }
    let ordinary = prepared.is_some();
    let targets = match prepared {
        Some(targets) => targets,
        None => targets(c, store, &r.conversation_id, participants)?.0,
    };
    let (count, interrupted) = if new {
        (0, Vec::new())
    } else {
        // Each target is already resolved against the current active
        // membership. Count and reject overlapping appearances in one read.
        current_count(c, store, r, &targets)?
    };
    if count + targets.len() as u64 + u64::from(new) > store.limits.participants as u64 {
        return Err(Error::new(
            "capacity-exceeded",
            "Session Participant capacity exceeded",
        ));
    }
    if new {
        let sessions: u64 = c
            .query_row("SELECT COUNT(*) FROM sessions", [], |row| row.get(0))
            .map_err(|_| Error::storage())?;
        if sessions >= store.limits.sessions {
            return Err(Error::new("capacity-exceeded", "Session capacity exceeded"));
        }
        // A solo intent has no pending remote acceptance. Accepted
        // capability intent remains distinct from actual media flow.
        let participant = targets
            .first()
            .map_or(actor.identity_id.as_str(), |t| t.identity_id.as_str());
        let state = if targets.is_empty() {
            "accepted"
        } else {
            "invited"
        };
        c.execute("INSERT INTO sessions(id,conversation_id,initiator_id,participant_id,state,media,created_at,updated_at,audience_mode) VALUES(?1,?2,?3,?4,?7,?5,?6,?6,'explicit')",params![r.session_id,r.conversation_id,actor.identity_id,participant,serde_json::to_string(&kinds).map_err(|_|Error::storage())?,crate::now(),state]).map_err(|error|if matches!(error,rusqlite::Error::SqliteFailure(ref code,_) if code.code==rusqlite::ErrorCode::ConstraintViolation){conflict()}else{Error::storage()})?;
        crate::session_invitations::insert_presence(
            c,
            r,
            std::slice::from_ref(own),
            "present",
            false,
        )?;
        set_caps(
            c,
            &r.session_id,
            &own.participant_id,
            own.membership_epoch,
            capabilities,
        )?;
        c.execute("INSERT INTO session_control(session_id,conversation_id,creator_participant_id,creator_membership_epoch,intent,capabilities_json) VALUES(?1,?2,?3,?4,?5,?6)",params![r.session_id,r.conversation_id,own.participant_id,own.membership_epoch,intent,crate::provisioning::canonical_json(capabilities)?]).map_err(|_|Error::storage())?;
        c.execute("INSERT INTO main_sessions VALUES(?1,?2) ON CONFLICT(conversation_id) DO UPDATE SET session_id=excluded.session_id WHERE EXISTS(SELECT 1 FROM sessions s WHERE s.id=main_sessions.session_id AND s.state IN ('ended','rejected','cancelled','failed'))",params![r.conversation_id,r.session_id]).map_err(|_|Error::storage())?;
    } else {
        let view = old.ok_or_else(unsupported)?;
        if view.intent.as_ref().ok_or_else(unsupported)? != intent
            || view.media != kinds
            || offered(view)? != capabilities
        {
            return Err(conflict());
        }
    }
    if !targets.is_empty() {
        crate::session_invitations::insert_presence(c, r, &targets, "invited", !new)?;
        let (source, created_at) = crate::session_invitations::freeze(
            c,
            store,
            actor,
            r,
            own,
            &targets,
            medium,
            intent,
            capabilities,
        )?;
        for prior in interrupted {
            prior.reserved(&source, &targets)?;
        }
        if ordinary {
            return Ok(Some(
                crate::session_invitations::publication::Publication::issue(
                    source,
                    created_at,
                    own,
                    targets,
                    crate::SessionInvitationOffer {
                        conversation_id: r.conversation_id.clone(),
                        session_id: r.session_id.clone(),
                        from_participant_id: own.participant_id.clone(),
                        medium: medium.clone(),
                        intent: intent.clone(),
                        capabilities_offer: capabilities.clone(),
                    },
                ),
            ));
        }
    }
    Ok(None)
}
