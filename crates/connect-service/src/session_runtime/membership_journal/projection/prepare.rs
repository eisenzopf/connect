//! Convert a checked owner intent into the small delta needed for projection.
//! Membership transitions, endings and target epochs come from the intent.
use super::*;
use connect_protocol::session_control::media;
use connect_session_runtime::{membership::InvitationSource, ParticipantId};

fn supports_kind(kind: &str, name: &str) -> bool {
    match kind {
        "audio" => matches!(name, "opus" | "g.711-mu" | "g.711-a"),
        "video" | "screen" => name == "vp8",
        "data" => name == "reliable-ordered",
        _ => false,
    }
}

fn codecs<'a>(caps: &'a Value, kind: &str) -> impl Iterator<Item = &'a str> {
    caps.get(kind)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
}

fn compatible(kind: &str, offer: &Value, answer: &Value) -> bool {
    codecs(answer, kind).any(|codec| {
        supports_kind(kind, codec) && codecs(offer, kind).any(|offered| offered == codec)
    })
}

fn media_supported(action: &Action, live: Option<&Live>, actor: &Member) -> bool {
    match action {
        Action::Invite {
            medium,
            capabilities,
            ..
        } => media(medium).is_ok_and(|kinds| {
            kinds
                .iter()
                .any(|kind| compatible(kind, capabilities, capabilities))
        }),
        Action::Accept { capabilities } => live.is_some_and(|s| {
            s.session.capabilities_offer.as_ref().is_some_and(|offer| {
                s.session
                    .media
                    .iter()
                    .any(|kind| compatible(kind, offer, capabilities))
            })
        }),
        Action::Upgrade { media } => live.is_some_and(|s| {
            let Some(answer) = s
                .participants
                .get(&actor.participant)
                .filter(|member| {
                    member.member.identity == actor.identity
                        && member.member.epoch == actor.epoch
                        && member.state == "present"
                })
                .and_then(|member| member.accepted.as_ref())
            else {
                return false;
            };
            s.session
                .capabilities_offer
                .as_ref()
                .is_some_and(|offer| media.iter().all(|kind| compatible(kind, offer, answer)))
        }),
        Action::Renegotiate { codec_preferences } => live.is_some_and(|s| {
            s.session.capabilities_offer.as_ref().is_some_and(|offer| {
                codec_preferences.iter().all(|name| {
                    ["audio", "video", "screen", "data"].iter().any(|kind| {
                        supports_kind(kind, name)
                            && codecs(offer, kind).any(|cap| cap == name.as_str())
                    })
                })
            })
        }),
        _ => true,
    }
}

fn issue(source: &InvitationSource) -> (String, Option<(String, u64)>) {
    (
        source.issuer.as_str().into(),
        source
            .issuer_member
            .as_ref()
            .map(|(p, e)| (p.as_str().into(), *e)),
    )
}

impl Appearance {
    fn new(member: &Member, state: &'static str, accepted: Option<Value>) -> Self {
        Self {
            member: member.clone(),
            invitation: None,
            cancelled_pending: false,
            state,
            role: member.role.clone(),
            accepted,
        }
    }

    fn invited(dir: &Directory, participant: &ParticipantId, epoch: u64) -> Result<Self, Refusal> {
        let member = dir.member(participant.as_str())?;
        if member.participant != participant.as_str() || member.epoch != epoch {
            return Err(Refusal::StaleEpoch);
        }
        Ok(Self::new(member, "invited", None))
    }
}

impl Live {
    fn appearance(&self, participant: &ParticipantId, epoch: u64) -> Result<Appearance, Refusal> {
        self.participants
            .get(participant.as_str())
            .filter(|row| row.member.epoch == epoch)
            .cloned()
            .ok_or(Refusal::StaleEpoch)
    }
}

impl Proposal {
    pub(crate) fn session_view(&self) -> &SessionView {
        &self.session
    }

    /// Bind the prepared policy to the same command, issuer, resource and
    /// topology edge as the runtime intent. This witnesses local policy only.
    pub(crate) fn prepared(&self, request: &Request, intent: &Intent) -> bool {
        if self.initial
            || &self.request != request
            || request.operation_id != intent.original.as_str()
            || self.session.id != request.session_id
            || self.session.conversation_id != request.conversation_id
            || request.conversation_id != intent.conversation.as_str()
            || intent.session.as_ref().map(|s| s.as_str()) != Some(request.session_id.as_str())
            || request
                .expected_revision
                .is_some_and(|r| r != intent.base_revision)
            || intent.base_revision.checked_add(1) != Some(intent.revision)
            || intent.revision != self.session.topology_revision
            || terminal(&self.session.state)
        {
            return false;
        }
        let Change::SessionPolicyChanged { by, codec } = &intent.fact else {
            return false;
        };
        if by.as_str() != self.issuer.participant {
            return false;
        }
        match (&request.action, *codec) {
            (Action::Renegotiate { codec_preferences }, true) => {
                self.session.codec_preferences == *codec_preferences
            }
            (Action::Upgrade { media }, false) => {
                !media.is_empty() && media.iter().all(|kind| self.session.media.contains(kind))
            }
            _ => false,
        }
    }
}

impl Views {
    pub(crate) fn validate_media(
        &self,
        a: &Admission,
        request: &Request,
    ) -> connect_protocol::Result<()> {
        use connect_protocol::Error;
        let actor = a
            .directory
            .member(a.actor.identity.as_str())
            .map_err(|_| Error::forbidden())?;
        let state = self.state.read().map_err(|_| Error::storage())?;
        if state
            .receipt(&actor.identity, &request.operation_id)
            .is_some()
        {
            // The exact original must be checked by the owner, even when
            // the current Session or negotiated media has since changed.
            return Ok(());
        }
        let live = state.sessions.get(&(a.directory.tenant_k, a.session_k));
        if live.is_none() && !a.initial {
            return Ok(());
        }
        if media_supported(&request.action, live, actor) {
            Ok(())
        } else {
            Err(Error::new(
                "unsupported-feature",
                "Session media profile is unavailable",
            ))
        }
    }

    pub(crate) fn stage(
        &self,
        a: &Admission,
        request: &Request,
        intent: &Intent,
    ) -> Result<Proposal, Refusal> {
        self.stage_after(a, request, intent, None)
    }

    pub(crate) fn stage_after(
        &self,
        a: &Admission,
        request: &Request,
        intent: &Intent,
        invite: Option<(&Proposal, &connect_store::Actor)>,
    ) -> Result<Proposal, Refusal> {
        let mut request = request.clone();
        request.normalize().map_err(|_| Refusal::InvalidRequest)?;
        let dir = &a.directory;
        let key = (dir.tenant_k, a.session_k);
        let issuer = dir.member(a.actor.identity.as_str())?;
        if issuer.identity != a.actor.identity.as_str()
            || intent.original.as_str() != request.operation_id
            || intent.conversation != dir.conversation
            || request.conversation_id != dir.conversation.as_str()
            || intent.session.as_ref().map(|s| s.as_str()) != Some(request.session_id.as_str())
        {
            return Err(Refusal::WrongScope);
        }
        let state = self.state.read().map_err(|_| Refusal::Unavailable)?;
        let prior = state.sessions.get(&key);
        // A configured acceptance sees the proposed invitation, never a
        // published prefix. Preserve the normal source and recipient checks.
        let mut preview;
        let prior = if let Some((first, _)) = invite {
            if first.key != key
                || first.seq_base != prior.map(|live| live.seq)
                || first.initial != prior.is_none()
                || a.initial
                || !matches!(first.request.action, Action::Invite { .. })
                || !matches!(request.action, Action::Accept { .. })
            {
                return Err(if prior.is_none() && !first.initial {
                    Refusal::WrongState
                } else {
                    Refusal::WrongScope
                });
            }
            // An opening invitation has no published Session to read yet.
            // Its answer is checked against the Session it would open.
            preview = prior.cloned().unwrap_or_else(|| Live::opened(first, 0));
            preview.session = first.session.clone();
            for row in &first.changes {
                preview
                    .participants
                    .insert(row.member.participant.clone(), row.clone());
            }
            Some(&preview)
        } else {
            prior
        };
        if state
            .receipt(&issuer.identity, &request.operation_id)
            .is_some()
        {
            return Err(Refusal::Conflict);
        }
        if !media_supported(&request.action, prior, issuer) {
            return Err(Refusal::InvalidRequest);
        }
        let now = a.occurred_ms / 1000;
        let mut changes = Vec::new();
        let mut source = None;

        let mut session = if a.initial {
            if prior.is_some()
                || intent.base_revision != 0
                || intent.revision != 0
                || request.expected_revision.is_some()
            {
                return Err(Refusal::Conflict);
            }
            let (
                Action::Invite {
                    medium,
                    capabilities,
                    intent: purpose,
                    ..
                },
                Change::SessionOpened {
                    creator,
                    creator_epoch,
                    phase,
                    invited,
                },
            ) = (&request.action, &intent.fact)
            else {
                return Err(Refusal::WrongState);
            };
            if issuer.participant != creator.as_str() || issuer.epoch != *creator_epoch {
                return Err(Refusal::StaleEpoch);
            }
            changes.push(Appearance::new(
                issuer,
                "present",
                Some(capabilities.clone()),
            ));
            for (id, epoch) in invited {
                changes.push(Appearance::invited(dir, id, *epoch)?);
            }
            SessionView {
                id: request.session_id.clone(),
                conversation_id: request.conversation_id.clone(),
                state: match phase {
                    Phase::Invited => "invited",
                    Phase::Accepted => "accepted",
                    _ => return Err(Refusal::WrongState),
                }
                .into(),
                media: media(medium).map_err(|_| Refusal::InvalidRequest)?,
                intent: Some(purpose.clone()),
                capabilities_offer: Some(capabilities.clone()),
                codec_preferences: Vec::new(),
                is_main: false, // selection follows ordered commit
                revision: 0,
                topology_revision: 0,
                created_at: now,
                updated_at: now,
                ended_reason: None,
            }
        } else {
            let prior = prior.ok_or(Refusal::Unavailable)?;
            prior.check(dir, intent)?;
            let mut view = prior.session.clone();
            if terminal(&view.state) {
                return Err(Refusal::Ended);
            }
            match (&request.action, &intent.fact) {
                (
                    Action::Invite {
                        medium,
                        intent: purpose,
                        capabilities,
                        ..
                    },
                    Change::ParticipantsInvited { invited },
                ) => {
                    if view.intent.as_ref() != Some(purpose)
                        || view.media != media(medium).map_err(|_| Refusal::InvalidRequest)?
                        || view.capabilities_offer.as_ref() != Some(capabilities)
                    {
                        return Err(Refusal::Conflict);
                    }
                    for (id, epoch) in invited {
                        changes.push(Appearance::invited(dir, id, *epoch)?);
                    }
                }
                (
                    Action::Accept { capabilities },
                    Change::InvitationAccepted {
                        participant,
                        epoch,
                        session_accepted,
                        source: issue_source,
                    },
                ) => {
                    let mut row = prior.appearance(participant, *epoch)?;
                    if row.member.identity != issuer.identity || issuer.epoch != *epoch {
                        return Err(Refusal::StaleEpoch);
                    }
                    row.state = "present";
                    row.accepted = Some(capabilities.clone());
                    changes.push(row);
                    if *session_accepted {
                        view.state = "accepted".into();
                    }
                    source = Some(issue(issue_source));
                }
                (
                    Action::Reject { .. },
                    Change::InvitationRejected {
                        participant,
                        epoch,
                        source: issue_source,
                        ..
                    },
                ) => {
                    let mut row = prior.appearance(participant, *epoch)?;
                    if row.member.identity != issuer.identity || issuer.epoch != *epoch {
                        return Err(Refusal::StaleEpoch);
                    }
                    row.state = "left";
                    row.accepted = None;
                    changes.push(row);
                    source = Some(issue(issue_source));
                }
                (Action::Cancel { .. }, Change::Cancelled { .. })
                | (Action::End { .. }, Change::SessionEnded { .. }) => {}
                (
                    Action::Leave { participant_id },
                    Change::ParticipantLeft {
                        participant, epoch, ..
                    },
                ) if participant.as_str() == participant_id => {
                    let mut row = prior.appearance(participant, *epoch)?;
                    row.state = "left";
                    row.accepted = None;
                    changes.push(row);
                }
                (
                    Action::Role {
                        participant_id,
                        role,
                    },
                    Change::SessionRoleChanged {
                        participant,
                        epoch,
                        role: actual,
                    },
                ) if participant.as_str() == participant_id && actual.as_str() == role => {
                    let mut row = prior.appearance(participant, *epoch)?;
                    row.role = role.clone();
                    changes.push(row);
                }
                (Action::Upgrade { media }, Change::SessionPolicyChanged { by, codec: false })
                    if by.as_str() == issuer.participant =>
                {
                    view.media.extend(media.iter().cloned());
                    view.media.sort();
                    view.media.dedup();
                }
                (
                    Action::Renegotiate { codec_preferences },
                    Change::SessionPolicyChanged { by, codec: true },
                ) if by.as_str() == issuer.participant => {
                    view.codec_preferences = codec_preferences.clone();
                }
                _ => return Err(Refusal::WrongState),
            }
            view.revision = view.revision.checked_add(1).ok_or(Refusal::Capacity)?;
            view.topology_revision = intent.revision;
            view.updated_at = now;
            view
        };
        if let Some(end) = ending(&intent.fact) {
            finish(&mut session, end);
        }
        let recipients = receipts::resources(dir, issuer, &request, prior)?;
        if let Some((_, actor)) = invite {
            if actor.identity_id != issuer.identity
                || !actor.permits(request.action.required_scope())
                || recipients.iter().any(|id| !actor.permits_recipient(id))
            {
                return Err(Refusal::Forbidden);
            }
        }
        let not_present = matches!(&request.action, Action::End { .. } | Action::Upgrade { .. })
            && !prior
                .and_then(|s| s.participants.get(&issuer.participant))
                .is_some_and(|m| {
                    m.state == "present"
                        && m.member.epoch == issuer.epoch
                        && m.member.identity == issuer.identity
                });
        if matches!(&request.action, Action::Invite { .. }) {
            let invitation = Arc::new(connect_store::RuntimeInvitation {
                gateway_digest: a.gateway_digest.clone(),
                request: a
                    .original_request
                    .clone()
                    .unwrap_or_else(|| request.clone()),
                issuer: issuer.identity.clone(),
                participant: issuer.participant.clone(),
                epoch: issuer.epoch,
                record_id: record_id(dir.tenant.as_str(), &issuer.identity, &request.operation_id),
                resources: recipients.clone(),
                targets: changes
                    .iter()
                    .filter(|m| m.state == "invited")
                    .map(|m| (m.member.participant.clone(), m.member.epoch))
                    .collect(),
            });
            for row in changes.iter_mut().filter(|m| m.state == "invited") {
                row.invitation = Some(invitation.clone());
            }
        }
        // Restoring an older or larger roster must never prevent it
        // shrinking under a smaller configured participant limit. Receipt
        // and Session capacity still apply to every fresh command.
        let participants = match prior {
            Some(_)
                if matches!(
                    &request.action,
                    Action::Leave { .. }
                        | Action::Reject { .. }
                        | Action::Cancel { .. }
                        | Action::End { .. }
                ) =>
            {
                0
            }
            None => changes.len(),
            Some(live) => live
                .participants
                .len()
                .checked_add(
                    changes
                        .iter()
                        .filter(|m| !live.participants.contains_key(&m.member.participant))
                        .count(),
                )
                .ok_or(Refusal::Capacity)?,
        };
        let promised_facts = Live::promised_facts(
            terminal(&session.state),
            prior
                .into_iter()
                .flat_map(|live| live.participants.values())
                .filter(|old| {
                    changes
                        .iter()
                        .all(|new| new.member.participant != old.member.participant)
                })
                .chain(&changes)
                .map(|p| p.state),
        );
        Ok(Proposal {
            promised_before: prior.map(Live::promised).unwrap_or_default(),
            promised_facts,
            width: prior
                .map_or(0, |live| live.width)
                .max(recipients.len() as u64),
            charged: false,
            codec: a.codec.as_ref().map(|p| p.reference()),
            retention: a.record_retention.clone(),
            not_present,
            reservation: self.reserve(a.initial, participants)?,
            recipients,
            key,
            conversation_k: dir.conversation_k,
            tenant: dir.tenant.as_str().into(),
            issuer: issuer.clone(),
            asked_revision: a
                .original_request
                .as_ref()
                .map_or(request.expected_revision, |asked| asked.expected_revision),
            request,
            initial: a.initial,
            seq_base: prior.map(|s| s.seq),
            session,
            changes,
            source,
        })
    }
}
