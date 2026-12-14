//! Live membership, lease generations and target binding for media.
use super::*;

impl<S: DurableSink, M: ReplaceMedia> ReplaceCarriers<S, M> {
    /// The snapshot the media path acts on for `original` (empty for
    /// effects that name no replace).
    pub(crate) fn snapshot(&self, original: Option<&OriginalId>) -> ReplaceLive {
        let Some(original) = original else {
            return ReplaceLive::assemble(OwnerSnapshot::default());
        };
        let held = self.lock().get(original).map(Held::of);
        let Some(held) = held else {
            return ReplaceLive::assemble(OwnerSnapshot {
                original: original.as_str().to_owned(),
                leases: self.lease_snapshot(original),
                ..OwnerSnapshot::default()
            });
        };
        let membership = self.membership(held.slot, &held.participant, &held.old);
        let scope = membership.as_ref().and_then(|m| self.owner_scope(&held, m));
        let side = self
            .targets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(original)
            .map(target::TargetLive::side);
        assemble(
            original,
            &held,
            self.lease_snapshot(original),
            membership,
            scope,
            side,
        )
    }

    fn lease_snapshot(
        &self,
        original: &OriginalId,
    ) -> std::collections::BTreeMap<(connect_media::replace::LeaseKind, String), u64> {
        self.leases
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .for_original(original.as_str())
    }

    /// The owner-held half of the context: the participant's current
    /// membership and the source and retained attachments as the Session
    /// owner and the registry's projection hold them now. None when either
    /// attachment is gone, belongs to someone else, or has no public ID.
    pub(super) fn owner_scope(
        &self,
        held: &Held,
        membership: &CurrentMembership,
    ) -> Option<OwnerScope> {
        let owner = self.owner()?;
        let retained = held.scope.retained.clone()?;
        let (source_generation, retained_generation) = owner
            .read(held.slot, |s| {
                let source = s
                    .attachment(&held.old)
                    .filter(|a| a.participant == held.participant)?;
                let peer = s
                    .attachment(&retained)
                    .filter(|a| a.participant != held.participant)?;
                Some((source.generation, peer.generation))
            })
            .ok()
            .flatten()?;
        Some(OwnerScope {
            operation_record_id: held.record_id.clone()?,
            conversation_id: held.conversation.clone(),
            session_id: held.session.clone(),
            participant_id: membership.participant_id.clone(),
            identity_id: owner.owner_of(&held.old)?.to_string(),
            membership_epoch: membership.membership_epoch,
            role: membership.role.clone(),
            source: OwnerConnection {
                connection_id: owner.public_of(&held.old)?.to_string(),
                runtime_connection_id: held.old.as_str().to_owned(),
                generation: source_generation,
            },
            retained: OwnerConnection {
                connection_id: owner.public_of(&retained)?.to_string(),
                runtime_connection_id: retained.as_str().to_owned(),
                generation: retained_generation,
            },
            candidate_connection_id: held.scope.candidate.clone(),
        })
    }

    /// Record the endpoint the signed target proved at allocation. The first
    /// bind wins; the same endpoint again is accepted, another is refused.
    pub(crate) fn bind_target(&self, original: &OriginalId, target: TargetEndpoint) -> bool {
        let mut live = self.lock();
        let Some(entry) = live.get_mut(original) else {
            return false;
        };
        match &entry.target {
            Some(bound) => *bound == target,
            None => {
                entry.target = Some(target);
                true
            }
        }
    }

    /// Fill the telephone route of a live replace (D2). The caller converts
    /// the configured route and its credential into connect-media's
    /// `LiveRoute` at its own boundary (E-d's `live_route`); the snapshot
    /// holds only that value. The route of an unknown replace is refused.
    pub(crate) fn set_route(
        &self,
        original: &OriginalId,
        route: connect_media::replace::live::LiveRoute,
    ) -> bool {
        match self.lock().get_mut(original) {
            Some(entry) => {
                entry.route = Some(route);
                true
            }
            None => false,
        }
    }

    /// `StartAuthority::current` for a held media invocation: the credential
    /// still holds by the fresh check and no cancel was requested. An
    /// unknown replace has no authority (never a default of true). The fresh
    /// check may read storage, so it runs on the blocking pool: callers are
    /// the per-invocation admission, never the media lane (M1).
    pub(crate) async fn authority(&self, original: &OriginalId) -> Authority {
        let held = self.lock().get(original).map(|l| {
            (
                l.credential.clone(),
                l.cancel_requested || l.finished.is_some(),
            )
        });
        let Some((credential, cancelled)) = held else {
            return Authority {
                credential_current: false,
                cancelled: true,
            };
        };
        let fresh = self.fresh.clone();
        let credential_current =
            tokio::task::spawn_blocking(move || fresh.still_authorized(&credential))
                .await
                .unwrap_or(false);
        Authority {
            credential_current,
            cancelled,
        }
    }

    /// The moving participant's membership as the Session owner holds it
    /// now: its published permit (epoch), its projected Session role and
    /// whether the incumbent attachment is still active. None when the
    /// owner holds no permit or no role.
    /// Requests and command payloads never fill this.
    pub(super) fn membership(
        &self,
        slot: SlotRef,
        participant: &ParticipantId,
        old: &ConnectionId,
    ) -> Option<CurrentMembership> {
        let owner = self.owner()?;
        // The Session role as the owner's projection holds it; without one
        // there is no membership to act on (never a default role).
        let role = owner.role_of(old)?;
        owner
            .read(slot, |s| {
                let permit = s.permit_of(participant)?;
                let present = s.attachment(old).is_some_and(|a| {
                    &a.participant == participant
                        && matches!(a.state, connect_session_runtime::AttachmentState::Active)
                });
                Some(CurrentMembership {
                    participant_id: participant.as_str().to_owned(),
                    membership_epoch: permit.epoch,
                    role: role.to_string(),
                    present,
                    current: true,
                })
            })
            .ok()
            .flatten()
    }
}

/// The media path's snapshot from owner memory ([`Held`]: session-runtime
/// IDs, admission's request, the bound [`TargetEndpoint`] and route), the
/// owner's lease generations, membership, [`OwnerScope`] and target side.
/// `ReplaceLive::assemble` is the only constructor connect-media offers
/// outside its crate (no `Default`, no literal: see its `compile_fail`
/// examples), and connect-media cannot name a Store type, so no Store row
/// can reach the snapshot.
pub(super) fn assemble(
    original: &OriginalId,
    held: &Held,
    leases: std::collections::BTreeMap<(connect_media::replace::LeaseKind, String), u64>,
    membership: Option<CurrentMembership>,
    scope: Option<OwnerScope>,
    target_side: Option<connect_media::replace::TargetSide>,
) -> ReplaceLive {
    ReplaceLive::assemble(OwnerSnapshot {
        original: original.as_str().to_owned(),
        revision: held.revision,
        leases,
        origin: held.scope.request.clone().zip(held.record_id.clone()).map(
            |(request, record_id)| ReplaceOrigin {
                record_id,
                request,
                credential: held.credential.clone(),
                digest: held.digest.clone(),
            },
        ),
        credential: Some(LiveCredential {
            credential_id: held.credential.clone(),
            identity_id: held.identity.clone(),
            tenant_id: held.tenant.clone(),
            scopes: if held.may_replace {
                vec![crate::session_runtime::replace_submit::COMMAND_TYPE.to_owned()]
            } else {
                Vec::new()
            },
            // An unknown expiry is no authority (never "forever").
            expires_at: held.credential_expires_at.unwrap_or(i64::MIN),
        }),
        scope,
        target: held.target.clone(),
        membership,
        route: held.route.clone(),
        target_side,
    })
}
