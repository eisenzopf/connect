//! RT-6 step 4: the Session owner follows each live native device
//! replacement the Store has reserved. Step 4b: at the commit decision point
//! the owner takes the guarded cut decision first (`decide`); the Store's
//! commit begins only on `Cut`. The Store still journals the original and
//! supplies the media read until step 5 replaces it with owner generations.
//! Each Store commit is then checked against the owner's phase and counted;
//! a disagreement or a commit outside the decision point is logged.
use super::{session_key, Admitted, SessionRuntime};
use connect_session_runtime::{
    ConnectionId, CutAttempt, CutOutcome, CutRefusal, Direction, Disposition, DrainPolicy,
    MoveError, MovePhase, MoveRequest, MoveVariant, OriginalId, RoleScope, SlotRef, TrackId,
    TrackKey,
};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, OnceLock,
};

/// Process-wide agreement counters, read by tests and diagnostics.
#[derive(Default)]
pub(crate) struct Agreement {
    pub(crate) followed: AtomicU64,
    pub(crate) not_followed: AtomicU64,
    pub(crate) agreed: AtomicU64,
    pub(crate) disagreed: AtomicU64,
    /// Store commits that did not pass the followed decision point.
    pub(crate) unhooked: AtomicU64,
    /// Packets the Store admitted and the owner's route table fenced.
    pub(crate) fenced: AtomicU64,
}

impl Agreement {
    /// Counted per packet; logged at the first and each power of two.
    pub(crate) fn record_fence(&self, connection: &str, version: u64) {
        let n = self.fenced.fetch_add(1, Ordering::Relaxed) + 1;
        if n.is_power_of_two() {
            tracing::warn!(target: TARGET, connection, version, fenced = n,
                "Owner route view fenced a Store-admitted packet");
        }
    }
}

const TARGET: &str = "connect_service::session_runtime";
/// Shadow preparation outlives any Store replacement deadline; the Store's
/// own terminal outcome settles the move.
const SHADOW_DEADLINE_MS: u64 = 10 * 60 * 1000;

fn audio(direction: Direction) -> TrackKey {
    TrackKey {
        track: TrackId::new("audio").expect("static id"),
        direction,
    }
}

/// The owner's answer at the commit decision point.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    Cut,
    /// Not ready yet; the Store retries the same turn.
    NotYet,
    /// The move cannot cut; the Store must not begin its commit.
    Refused(&'static str),
}

/// Which Store move the owner follows. A replacement moves one participant
/// to a new device; a handoff (RT-7) transfers the speaking role to another
/// participant's live connection.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    Replace,
    Transfer {
        disposition: Disposition,
        scope: RoleScope,
    },
}

/// One followed move. Dropping it without a Store outcome counts as a
/// Store abandonment.
pub(crate) struct ShadowReplace {
    #[cfg(feature = "test-support")]
    pub(crate) linked_admission: Option<&'static str>,
    owner: crate::back_reference::BackRef<SessionRuntime>,
    slot: SlotRef,
    original: OriginalId,
    successor: ConnectionId,
    outgoing: Option<ConnectionId>,
    attempt: OnceLock<CutAttempt>,
    decided: AtomicBool,
    settled: AtomicBool,
}

impl ShadowReplace {
    /// Admit the same move in the owner once the Store has reserved it.
    /// `None` means the owner could not follow it (counted, logged).
    pub(crate) fn follow(
        owner: &Arc<SessionRuntime>,
        tenant: Option<&str>,
        session: &str,
        operation: &str,
        old: &str,
        new: &str,
    ) -> Option<Arc<Self>> {
        Self::follow_move(
            owner,
            tenant,
            session,
            operation,
            old,
            new,
            Kind::Replace,
            None,
        )
    }

    /// RT-7: follow one Store-reserved handoff. The incoming connection is
    /// already live, so its readiness is observed at once.
    #[cfg(test)]
    pub(crate) fn follow_transfer(
        owner: &Arc<SessionRuntime>,
        tenant: Option<&str>,
        session: &str,
        operation: &str,
        outgoing: &str,
        incoming: &str,
        disposition: Disposition,
        scope: RoleScope,
    ) -> Option<Arc<Self>> {
        Self::follow_transfer_with_consultation(
            owner,
            tenant,
            session,
            operation,
            outgoing,
            incoming,
            disposition,
            scope,
            None,
        )
    }

    pub(crate) fn follow_transfer_with_consultation(
        owner: &Arc<SessionRuntime>,
        tenant: Option<&str>,
        session: &str,
        operation: &str,
        outgoing: &str,
        incoming: &str,
        disposition: Disposition,
        scope: RoleScope,
        link: Option<&str>,
    ) -> Option<Arc<Self>> {
        let kind = Kind::Transfer { disposition, scope };
        let shadow = Self::follow_move(
            owner, tenant, session, operation, outgoing, incoming, kind, link,
        )?;
        shadow.ready();
        Some(shadow)
    }

    fn follow_move(
        owner: &Arc<SessionRuntime>,
        tenant: Option<&str>,
        session: &str,
        operation: &str,
        old: &str,
        new: &str,
        kind: Kind,
        link: Option<&str>,
    ) -> Option<Arc<Self>> {
        let followed = Self::try_follow(owner, tenant, session, operation, old, new, kind, link);
        let counter = if followed.is_ok() {
            &owner.agreement.followed
        } else {
            &owner.agreement.not_followed
        };
        counter.fetch_add(1, Ordering::Relaxed);
        match followed {
            Ok(shadow) => {
                owner.status.register(operation, shadow.slot);
                tracing::debug!(target: TARGET, operation, ?kind, "Shadow replace followed");
                Some(Arc::new(shadow))
            }
            Err(reason) => {
                tracing::info!(target: TARGET, operation, ?kind, reason, "Shadow replace not followed");
                None
            }
        }
    }

    fn try_follow(
        owner: &Arc<SessionRuntime>,
        tenant: Option<&str>,
        session: &str,
        operation: &str,
        old: &str,
        new: &str,
        kind: Kind,
        link: Option<&str>,
    ) -> Result<Self, &'static str> {
        let key = session_key(tenant, session).ok_or("invalid-session-key")?;
        let original = OriginalId::new(operation).map_err(|_| "invalid-original")?;
        let old = ConnectionId::new(old).map_err(|_| "invalid-old")?;
        let new = ConnectionId::new(new).map_err(|_| "invalid-new")?;
        let slot = owner.resolve(&key).map_err(|_| "session-not-projected")?;
        // The incumbent is projected from the registry. A replacement's
        // candidate is attached for the same participant if the registry has
        // not yet; a handoff's incoming connection must already be projected.
        let (participant, incoming) = owner
            .read(slot, |s| {
                (
                    s.attachment(&old).map(|a| a.participant.clone()),
                    s.attachment(&new).map(|a| a.participant.clone()),
                )
            })
            .map_err(|_| "stale-slot")?;
        let participant = participant.ok_or("incumbent-not-projected")?;
        let incoming = match kind {
            Kind::Replace => participant.clone(),
            Kind::Transfer { .. } => incoming.ok_or("incoming-not-projected")?,
        };
        // Shadow grant: the incumbent's current sources. Per-pair permission
        // parity is covered by the Store fixture tests, not by this mode.
        let (grant, expected_revision) = owner
            .turn(slot, |s| {
                // No grant here: the candidate attaches only under the
                // participant's current permit (Store authorization or
                // membership). A revoked participant's leftover attachment
                // cannot bring it back; the refusal is reported.
                match s.attach(new.clone(), incoming.clone()) {
                    Ok(_) | Err(MoveError::Conflict) => {}
                    Err(_) => return (Err("candidate-refused"), Vec::new()),
                }
                let grant = s
                    .edges()
                    .filter(|e| e.receiver == old && e.source != new)
                    .map(|e| e.source.clone())
                    .collect();
                (Ok((grant, s.topology_revision())), Vec::new())
            })
            .map_err(|_| "stale-slot")??;
        let request = MoveRequest {
            // This observer follows a move already admitted by its owner.
            engagement: connect_session_runtime::SessionEngagement::Active,
            expected_revision,
            original: original.clone(),
            digest: match kind {
                Kind::Replace => format!("shadow-replace:{old}:{new}"),
                Kind::Transfer { .. } => format!("shadow-handoff:{old}:{new}"),
            },
            variant: match kind {
                Kind::Replace => MoveVariant::ReplaceAttachment {
                    participant,
                    old: old.clone(),
                    new: new.clone(),
                },
                Kind::Transfer { disposition, scope } => MoveVariant::TransferResponsibility {
                    from: participant,
                    from_connection: old.clone(),
                    to: incoming,
                    to_connection: new.clone(),
                    disposition,
                    scope,
                },
            },
            required: vec![audio(Direction::Receive)],
            deadline: owner.now() + SHADOW_DEADLINE_MS,
            // An upper bound of the Store's receiver-overlap drain: the owner
            // starts it at its own completion, after the physical switch.
            drain: matches!(kind, Kind::Replace).then(|| DrainPolicy {
                duration: crate::canonical_receiver_video_release::RECEIVER_OVERLAP_DRAIN
                    .as_millis() as u64,
            }),
            // The Store has already reserved the original; the owner's own
            // durable copy belongs to step 4b.
            durable: false,
            successor_may_receive: grant,
        };
        let admission = if let Some(consultation) = link {
            let consultation = OriginalId::new(consultation).map_err(|_| "invalid-consultation")?;
            owner.admit_linked(slot, request, Some(&consultation))
        } else {
            owner.admit(slot, request)
        };
        let _linked_admission = match admission {
            Ok(Ok(Admitted::Accepted)) => None,
            Ok(Ok(Admitted::Linked(row))) => {
                if let Some(consultation) = link {
                    tracing::debug!(target: "connect_service::canonical_consultation",
                        original = %consultation, row, asked = false, "The Session decided");
                }
                Some(row)
            }
            Ok(Ok(Admitted::Replay(_))) => return Err("replayed"),
            Ok(Err(_)) => return Err("owner-refused-admission"),
            Err(_) => return Err("stale-slot"),
        };
        Ok(Self {
            #[cfg(feature = "test-support")]
            linked_admission: _linked_admission,
            owner: Arc::downgrade(owner).into(),
            slot,
            original,
            successor: new,
            outgoing: matches!(kind, Kind::Transfer { .. }).then_some(old),
            attempt: OnceLock::new(),
            decided: AtomicBool::new(false),
            settled: AtomicBool::new(false),
        })
    }

    /// The Store recorded the candidate's readiness phase.
    pub(crate) fn ready(&self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let generation = owner.read(self.slot, |s| match s.phase(&self.original) {
            Some(MovePhase::Preparing) => s.attachment(&self.successor).map(|a| a.generation),
            _ => None,
        });
        if let Ok(Some(generation)) = generation {
            let _ = owner.observe_ready(
                self.slot,
                &self.original,
                &audio(Direction::Receive),
                generation,
            );
        }
    }

    /// RT-6 step 4b: the owner's guarded cut decision, taken before the
    /// Store's commit begins. Only `Cut` lets the Store commit and publish.
    /// A runnable move the owner worker already cut counts as `Cut`.
    pub(crate) fn decide(&self) -> Decision {
        let Some(owner) = self.owner.upgrade() else {
            return Decision::Refused("owner-stopped");
        };
        let now = owner.now();
        let decision = owner.turn(self.slot, |s| {
            let decision = match s.phase(&self.original) {
                Some(MovePhase::Preparing) => match s.begin_cut(&self.original, now) {
                    Ok(_) | Err(CutRefusal::InFlight) => Decision::Cut,
                    Err(CutRefusal::NotReady) => Decision::NotYet,
                    Err(CutRefusal::Expired) => Decision::Refused("expired"),
                    Err(CutRefusal::Changed) => Decision::Refused("changed"),
                    Err(CutRefusal::NotPreparing) => Decision::Refused("not-preparing"),
                },
                Some(MovePhase::CutInFlight { .. }) => Decision::Cut,
                Some(MovePhase::Reserving) => Decision::NotYet,
                _ => Decision::Refused("terminal"),
            };
            if decision == Decision::Cut {
                let Some(issued) = s.issued_cut(&self.original) else {
                    return (Decision::Refused("missing-attempt"), Vec::new());
                };
                if self.attempt.get_or_init(|| issued.clone()) != issued {
                    return (Decision::Refused("stale-attempt"), Vec::new());
                }
            }
            (decision, Vec::new())
        });
        let decision = decision.unwrap_or(Decision::Refused("stale-slot"));
        if let Decision::Refused(reason) = decision {
            tracing::info!(target: TARGET, original = %self.original, reason,
                "Owner refused the replacement cut");
        }
        decision
    }

    /// The Store admitted and began its commit: the owner must cut too. A
    /// runnable move the owner worker has not reached yet takes its guarded
    /// decision here; the worker's later attempt is then refused as in flight.
    pub(crate) fn store_began_commit(&self) {
        if self.decided.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(owner) = self.owner.upgrade() {
            let now = owner.now();
            let _ = owner.turn(self.slot, |s| {
                if matches!(s.phase(&self.original), Some(MovePhase::Preparing)) {
                    let _ = s.begin_cut(&self.original, now);
                }
                if let Some(issued) = s.issued_cut(&self.original) {
                    let attempt = self.attempt.get_or_init(|| issued.clone());
                    if s.follow_store_cut(attempt).is_err() {
                        return ((), Vec::new());
                    }
                }
                ((), Vec::new())
            });
        }
        self.compare("store-began-commit", |phase| {
            matches!(phase, Some(MovePhase::CutInFlight { .. }))
        });
    }

    /// The Store's terminal outcome. `committed` is the Store's own record.
    pub(crate) fn settle(&self, committed: bool) {
        self.settle_observed(committed, None, None);
    }

    #[cfg(test)]
    pub(crate) fn settle_handoff(&self, roles: [(&str, u64, Option<String>); 2]) {
        self.settle_observed(true, Some(roles), None);
    }

    pub(crate) fn settle_observed(
        &self,
        committed: bool,
        roles: Option<[(&str, u64, Option<String>); 2]>,
        candidate: Option<&crate::canonical_media::Connection>,
    ) {
        if self.settled.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let [agreed, behind, ahead, contradicted, missing] = owner.status.summary();
        tracing::debug!(target: TARGET, original = %self.original, committed,
            decided = self.decided.load(Ordering::Acquire), status_agreed = agreed,
            status_behind = behind, status_ahead = ahead,
            status_contradicted = contradicted, status_missing = missing,
            "Shadow replace settled");
        if committed && !self.decided.load(Ordering::Acquire) {
            // The Store committed without passing the followed decision point:
            // a path this mode does not yet cover. Decide now and count it.
            owner.agreement.unhooked.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: TARGET, original = %self.original,
                "Shadow replace Store commit bypassed the decision point");
            self.store_began_commit();
        }
        if !committed && !self.decided.load(Ordering::Acquire) {
            // The Store never began a commit. The owner may have taken its
            // cut decision on its own readiness, but nothing applied that
            // plan, so it ends unpublished. Only a published owner cut
            // (draining or alone) contradicts an abandoned replacement.
            self.compare("store-abandoned", |phase| {
                !matches!(
                    phase,
                    Some(MovePhase::Draining { .. } | MovePhase::Alone { .. })
                )
            });
        }
        if let Some(attempt) = self.attempt.get() {
            let outcome = if committed {
                CutOutcome::Published
            } else {
                CutOutcome::Unpublished
            };
            let completed = match &self.outgoing {
                Some(outgoing) if committed => owner.complete_transfer(
                    self.slot,
                    attempt,
                    [outgoing, &self.successor],
                    roles,
                    candidate,
                ),
                _ => owner.complete_cut(self.slot, attempt, outcome),
            };
            if !committed && matches!(completed, Ok(Ok(()))) {
                // An unpublished cut may be retried; the Store will not, so
                // the owner's move is withdrawn rather than left preparing.
                let _ = owner.cancel(self.slot, &self.original);
            }
        } else if !committed && !self.decided.load(Ordering::Acquire) {
            // No Store decision or submission exists. Abandon any unclaimed
            // shadow plan and cancel together in one owner turn.
            let _ = owner.turn(self.slot, |s| {
                let mut effects = Vec::new();
                if matches!(s.phase(&self.original), Some(MovePhase::CutInFlight { .. })) {
                    if let Some(unclaimed) = s.issued_cut(&self.original).cloned() {
                        effects.extend(
                            s.complete_cut(&unclaimed, CutOutcome::Unpublished, owner.now())
                                .unwrap_or_default(),
                        );
                    }
                }
                effects.extend(s.cancel(&self.original).unwrap_or_default());
                ((), effects)
            });
        }
    }

    /// A published handoff cut holds the next topology revision for its own
    /// signed commit. Name the Store record that commit will carry. The
    /// worker that saves it keeps the guard: however that worker ends, the
    /// Session can then be changed and ended again.
    pub(crate) fn hold_for_record(self: &Arc<Self>, operation: &str) -> HeldRecord {
        let record = self.original.as_str();
        self.reserve_for_record(record, operation);
        HeldRecord {
            shadow: self.clone(),
            record: record.to_owned(),
            committed: false,
        }
    }

    fn reserve_for_record(&self, record: &str, operation: &str) {
        let (Some(owner), Some(attempt)) = (self.owner.upgrade(), self.attempt.get()) else {
            return;
        };
        let held = owner
            .read(self.slot, |s| s.phase(&self.original).is_some())
            .unwrap_or(false);
        if !held {
            return;
        }
        if let Ok(mut map) = owner.handoff_reservations.lock() {
            map.insert(
                record.to_owned(),
                HandoffReservation {
                    slot: self.slot,
                    attempt: attempt.clone(),
                    operation: operation.to_owned(),
                },
            );
        };
    }

    /// The signed commit happened (`committed`) or the handoff failed after
    /// publication. A failure returns the owner to the journal's revision.
    fn release_record(&self, record: &str, committed: bool) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let held = owner
            .handoff_reservations
            .lock()
            .ok()
            .and_then(|mut map| map.remove(record));
        if let (false, Some(HandoffReservation { slot, attempt, .. })) = (committed, held) {
            let _ = owner.turn(slot, |s| ((), s.release_handoff_reservation(&attempt)));
            tracing::info!(target: TARGET, original = %self.original, record,
                "Released the revision a failed handoff reserved");
        }
    }

    /// The Store's physical publication outcome is unknown. The owner keeps
    /// the cut uncertain (sending fenced, no route applied) until the Store's
    /// reconciliation, which this mode does not yet follow.
    pub(crate) fn settle_uncertain(&self) {
        if self.settled.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        if !self.decided.load(Ordering::Acquire) {
            self.store_began_commit();
        }
        tracing::info!(target: TARGET, original = %self.original,
            "Shadow replace settled uncertain");
        if let Some(attempt) = self.attempt.get() {
            let _ = owner.complete_cut(self.slot, attempt, CutOutcome::Uncertain);
        }
    }

    fn compare(&self, point: &'static str, agrees: impl FnOnce(Option<&MovePhase>) -> bool) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let observed = owner.read(self.slot, |s| {
            let phase = s.phase(&self.original);
            (agrees(phase), format!("{phase:?}"))
        });
        let Ok((agreed, phase)) = observed else {
            return;
        };
        if agreed {
            owner.agreement.agreed.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(target: TARGET, original = %self.original, point, phase,
                "Shadow replace agreed");
        } else {
            owner.agreement.disagreed.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(target: TARGET, original = %self.original, point, phase,
                "Shadow replace disagreed");
        }
    }
}

/// The next topology revision, held for one published handoff.
pub(crate) struct HeldRecord {
    shadow: Arc<ShadowReplace>,
    record: String,
    committed: bool,
}

impl HeldRecord {
    pub(crate) fn committed(mut self) {
        self.committed = true;
    }
}

impl Drop for HeldRecord {
    fn drop(&mut self) {
        self.shadow.release_record(&self.record, self.committed);
    }
}

impl Drop for ShadowReplace {
    fn drop(&mut self) {
        self.settle(false);
    }
}

/// The public operation remains principal-scoped. Only the exact record
/// and operation may consume this published revision in membership.
pub(crate) struct HandoffReservation {
    slot: SlotRef,
    attempt: CutAttempt,
    operation: String,
}

impl HandoffReservation {
    pub(super) fn for_command(&self, record: &str, operation: &str) -> Option<CutAttempt> {
        (self.attempt.original.as_str() == record && self.operation == operation)
            .then(|| self.attempt.clone())
    }
}
