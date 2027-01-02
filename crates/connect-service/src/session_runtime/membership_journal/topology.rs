//! Confirmed movement effects share the Session revision and receipt lane.
//! A movement is identified by its immutable operation record. It cannot be
//! submitted as a client command or used to grant a new participant epoch.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_protocol::{session_control::SessionView, Error};
use connect_store::ConfirmedTopology;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Movement {
    pub(super) effect: ConfirmedTopology,
    pub(super) issuer: Member,
    // The same append is the public Session receipt. A later lifecycle event
    // cannot change the view that this operation actually published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) receipt: Option<SessionView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    shared: Vec<Member>,
}

impl Movement {
    pub(super) fn validate(&self, at: i64) -> Result<(), Refusal> {
        let change = &self.effect;
        match (&change.control, &self.receipt) {
            (None, None) if change.handoff.is_none() && self.shared.is_empty() => Ok(()),
            (Some(control), Some(receipt))
                if !control.operation.is_empty()
                    && control.original_digest.len() == 64
                    && control
                        .original_digest
                        .bytes()
                        .all(|c| c.is_ascii_hexdigit())
                    && control.result["session_revision"].as_u64()
                        == Some(receipt.topology_revision)
                    && control.participant == self.issuer.participant
                    && control.epoch == self.issuer.epoch
                    && matches!(
                        control.action.as_str(),
                        "session.handoff" | "session.consult" | "session.consult.return"
                    )
                    && (control.action == "session.handoff") == change.handoff.is_some()
                    && receipt.id == change.session
                    && receipt.conversation_id == change.conversation
                    && change.base.checked_add(1) == Some(receipt.topology_revision)
                    && receipt.updated_at == at.div_euclid(1000) =>
            {
                Ok(())
            }
            _ => Err(Refusal::WrongScope),
        }
    }

    fn deliveries(
        &self,
        dir: &Directory,
        stamp: &MembershipStamp,
    ) -> Result<Vec<Delivery>, Refusal> {
        let mut deliveries = recipients(dir, stamp)?;
        let mut seen: std::collections::HashSet<_> =
            deliveries.iter().map(|d| d.recipient_k).collect();
        for reader in &self.shared {
            if seen.insert(reader.principal) {
                deliveries.push(Delivery {
                    recipient_k: reader.principal,
                    membership_epoch: Some(
                        reader
                            .epoch
                            .try_into()
                            .map_err(|_| Refusal::InvalidRequest)?,
                    ),
                    projection: 2,
                });
            }
        }
        Ok(deliveries)
    }

    fn stage(
        &self,
        runtime: &Runtime,
        dir: &Directory,
        session_k: i64,
        now: u64,
        at: i64,
        reservation: Option<connect_session_runtime::CutAttempt>,
    ) -> Result<Option<(SlotRef, MembershipStamp, Fact)>, Refusal> {
        self.validate(at)?;
        let change = &self.effect;
        let actor = dir.member(&change.issuer)?;
        if !actor.same_appearance(&self.issuer)
            || change.conversation != dir.conversation.as_str()
            || change.record.is_empty()
        {
            return Err(Refusal::WrongScope);
        }
        let id = SessionId::new(&change.session).map_err(|_| Refusal::WrongScope)?;
        let slot = runtime
            .resolve(&SessionKey {
                tenant: dir.tenant.clone(),
                session: id,
            })
            .map_err(|_| Refusal::Unavailable)?;
        let body = serde_jcs::to_vec(self).map_err(|_| Refusal::InvalidRequest)?;
        let digest: [u8; 32] = Sha256::digest(&body).into();
        let mutation_id = format!(
            "topology_{}",
            hex::encode(Sha256::digest(change.record.as_bytes()))
        );
        let original = Original {
            id: OriginalId::new(&mutation_id).map_err(|_| Refusal::WrongScope)?,
            digest: hex::encode(digest),
        };
        let handoff = change
            .handoff
            .as_ref()
            .map(|h| {
                Ok((
                    ParticipantId::new(&h.incoming).map_err(|_| Refusal::WrongScope)?,
                    h.epoch,
                    Role::new(&h.role).map_err(|_| Refusal::WrongScope)?,
                    ParticipantId::new(&h.outgoing).map_err(|_| Refusal::WrongScope)?,
                    h.prior_epoch,
                    h.leave,
                ))
            })
            .transpose()?;
        let request = MembershipRequest {
            original,
            actor: Actor::member(
                IdentityId::new(&actor.identity).map_err(|_| Refusal::WrongScope)?,
            ),
            expected: Some(change.base),
            action: MembershipAction::ConfirmTopology {
                handoff,
                reservation: reservation.filter(|_| change.handoff.is_some()),
            },
            deadline: u64::MAX,
        };
        let MembershipStage::Write { stamp, intent } =
            runtime.stage_membership(slot, now, request)?
        else {
            return Ok(None);
        };
        let deliveries = self.deliveries(dir, &stamp).inspect_err(|_| {
            let _ = runtime.finish_membership(&stamp, now, MembershipWrite::RolledBack);
        })?;
        Ok(Some((
            slot,
            stamp,
            Fact {
                tenant_k: dir.tenant_k,
                conversation_k: Some(dir.conversation_k),
                session_k: Some(session_k),
                subject_kind: SUBJECT_SESSION,
                subject_k: session_k,
                actor_k: actor.principal,
                revision: Some(intent.revision as i64),
                occurred_ms: at,
                phase: Phase::Immediate {
                    mutation_id,
                    digest,
                },
                body,
                deliveries,
            },
        )))
    }

    pub(super) fn restore(
        &self,
        runtime: &Runtime,
        dir: &Directory,
        k: i64,
        views: &projection::Views,
        entry: &Fact,
        seq: i64,
        now: u64,
    ) -> Result<(), Refusal> {
        if let Some(receipt) = &self.receipt {
            let mut before = views
                .session(&self.effect.session)
                .ok_or(Refusal::Conflict)?;
            // Main-session election spans other slots and is restored separately.
            before.is_main = receipt.is_main;
            before.topology_revision = before
                .topology_revision
                .checked_add(1)
                .ok_or(Refusal::Conflict)?;
            before.revision = before.revision.checked_add(1).ok_or(Refusal::Conflict)?;
            before.updated_at = entry.occurred_ms.div_euclid(1000);
            if before != *receipt {
                return Err(Refusal::Conflict);
            }
        }
        let (_, stamp, mut expected) = self
            .stage(runtime, dir, k, now, entry.occurred_ms, None)?
            .ok_or(Refusal::Conflict)?;
        expected.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        if &expected != entry {
            return Err(Refusal::Conflict);
        }
        runtime.precommit_membership(&stamp, now, true)?;
        runtime
            .finish_membership(&stamp, now, MembershipWrite::Committed)?
            .ok_or(Refusal::Conflict)?;
        views.topology(dir, k, &self.effect, seq, entry.occurred_ms)
    }
}

/// Topology publication runs inside the Store's Durable movement transaction.
/// Receipt writers (withdrawal, close) await the Durable writer while holding
/// receipts, so waiting here would invert receipts -> Durable writer. Only try:
/// a held cut is temporary contention, commits nothing and may be retried.
fn movement_permit(dir: &Arc<Directory>) -> connect_protocol::Result<super::counted::ReceiptsRead> {
    dir.receipts
        .clone()
        .try_read_owned()
        .map_err(|_| Error::new("authority-busy", "Session receipts are changing"))
}

impl Writer {
    fn movement(
        &self,
        effect: ConfirmedTopology,
        server: std::sync::Weak<Server>,
    ) -> connect_protocol::Result<connect_store::MovementPublication> {
        let cell = self.host.room(&effect.conversation)?;
        // This switch already happened and keeps the Session's turn, so a
        // changed conversation can't refuse its record. Someone's removal may
        // wait for that turn with the room locked. Its directory stays the
        // current one while this permit is held.
        let held = self.host.holds_turn(&effect.record);
        let room = match cell.try_lock() {
            Ok(room) => room,
            Err(_) => {
                if held {
                    if let Some(dir) = self.delivery.directory(&effect.session) {
                        let permit = movement_permit(&dir)?;
                        if dir.withdrawing.load(MemoryOrder::Acquire) != 0 {
                            return self.stage_movement(dir, effect, permit, move || {
                                server.upgrade().is_some()
                            });
                        }
                    }
                }
                return Err(Error::new(
                    "authority-busy",
                    "Session directory is changing",
                ));
            }
        };
        let active = room.as_ref().ok_or_else(Error::forbidden)?;
        let dir = active.directory.clone();
        let proof = active.provision.clone();
        let permit = movement_permit(&dir)?;
        drop(room);
        self.stage_movement(dir, effect, permit, move || {
            // A stopping server still records the switches it made.
            server
                .upgrade()
                .is_some_and(|s| held || (proof.current() && !s.stop.is_cancelled()))
        })
    }

    #[cfg(test)]
    pub(super) fn test_movement(
        &self,
        directory: &Arc<Directory>,
        change: ConfirmedTopology,
    ) -> connect_protocol::Result<connect_store::MovementPublication> {
        let permit = movement_permit(directory)?;
        self.stage_movement(directory.clone(), change, permit, || true)
    }

    fn stage_movement(
        &self,
        dir: Arc<Directory>,
        effect: ConfirmedTopology,
        permit: super::counted::ReceiptsRead,
        current: impl Fn() -> bool + Send + 'static,
    ) -> connect_protocol::Result<connect_store::MovementPublication> {
        let generation = dir.generation.load(MemoryOrder::Acquire);
        let held = self.host.holds_turn(&effect.record);
        let pinned = dir.clone();
        let authorized = move || {
            !pinned.propagation_failed.load(MemoryOrder::Acquire)
                && (held
                    || (!pinned.closed
                        && pinned.withdrawing.load(MemoryOrder::Acquire) == 0
                        && pinned.generation.load(MemoryOrder::Acquire) == generation))
                && current()
        };
        // The shared receipt permit excludes a fresh close through commit.
        // A restored fence belongs to the installation, even if the current
        // provisioning generation has a different owner from the archive.
        if !authorized() || self.host.closure(dir.conversation.as_str())?.is_some() {
            return Err(Error::forbidden());
        }
        let issuer = dir.member(&effect.issuer).map_err(host::refused)?.clone();
        // An admitted close keeps its owner fence after releasing the cut.
        // This shared receipt permit excludes a new cut through completion.
        {
            let owner = dir
                .owner
                .try_lock()
                .map_err(|_| Error::new("authority-busy", "Conversation authority is changing"))?;
            let identity = IdentityId::new(&effect.issuer).map_err(|_| Error::forbidden())?;
            let participant = owner
                .participant_of(&identity)
                .ok_or_else(Error::forbidden)?;
            if owner.is_fenced()
                || participant.as_str() != issuer.participant
                || !owner.member(participant).is_some_and(|member| {
                    // Removed after the switch, the requester is accepted for
                    // this record alone.
                    (member.active || held)
                        && member.identity == identity
                        && member.epoch == issuer.epoch
                })
            {
                return Err(Error::forbidden());
            }
        }
        let id = SessionId::new(&effect.session).map_err(|_| Error::forbidden())?;
        let k = self
            .lookup_address(&dir, &id)
            .map_err(host::refused)?
            .ok_or_else(Error::forbidden)?;
        // Already inside the durable writer. Never wait for a competing
        // physical cut or any other mutation of this Session.
        let turn = if held {
            None
        } else {
            Some(
                self.views
                    .session_turn(&dir, k, &effect.session)
                    .map_err(host::refused)?
                    .ok_or_else(Error::forbidden)?
                    .try_lock_owned()
                    .map_err(|_| Error::new("authority-busy", "Session topology is changing"))?,
            )
        };
        let at = chrono::Utc::now().timestamp_millis();
        let grants = grants::Grants::acquire(&dir, &id, &[]).map_err(host::refused)?;
        let mut session = if held {
            // A complete snapshot is refused while somebody's removal waits.
            self.views
                .session(&effect.session)
                .filter(|s| s.conversation_id == dir.conversation.as_str())
                .ok_or_else(Error::forbidden)?
        } else {
            self.views.snapshot(&dir, k).map_err(host::refused)?.session
        };
        if session.topology_revision != effect.base {
            return Err(Error::new("conflict", "Stale movement"));
        }
        session.topology_revision = session
            .topology_revision
            .checked_add(1)
            .ok_or_else(Error::storage)?;
        session.revision = session.revision.checked_add(1).ok_or_else(Error::storage)?;
        session.updated_at = at.div_euclid(1000);
        let revision = session.topology_revision;
        let receipt = effect.control.as_ref().map(|_| session.clone());
        let shared = if receipt.is_some() {
            dir.history
                .get(&effect.session)
                .cloned()
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let reservation = effect
            .control
            .as_ref()
            .filter(|_| effect.handoff.is_some())
            .and_then(|control| {
                self.host
                    .handoff_reservation(&effect.record, &control.operation)
            });
        let movement = Movement {
            effect,
            issuer,
            receipt,
            shared,
        };
        let (slot, stamp, mut fact) = movement
            .stage(&self.runtime, &dir, k, tick(self.clock), at, reservation)
            .map_err(host::refused)?
            .ok_or_else(|| Error::new("conflict", "Movement already published"))?;
        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        // Reserve the owner now, but leave its single approval writable by
        // an urgent withdrawal until Store reaches the real COMMIT boundary.
        let approve = self
            .runtime
            .reserve_membership_commit(&stamp, tick(self.clock))
            .map_err(host::refused)?;
        let clock = self.clock;
        let precommit = Box::new(move || approve(tick(clock), authorized()).map_err(host::refused));
        let owner = self.runtime.clone();
        let delivery = self.delivery.clone();
        let host = self.host.clone();
        let views = self.views.clone();
        // The physical cut comes before this receipt. Whoever may no longer
        // hear the others lost that route already. What is left to lose here
        // is a role, and with it every grant under it.
        let loss = host::Loss::new(
            &host,
            &movement.effect.session,
            views.foresee_topology(&dir, k, &movement.effect, at),
        );
        let finish = Box::new(move |result: connect_protocol::Result<Option<i64>>| {
            let _published = host.publication();
            let _permit = permit;
            // A recorded switch gives its turn back here, once published.
            let _turn = turn.or_else(|| match &result {
                Ok(Some(_)) => host.take_turn(&movement.effect.record),
                _ => None,
            });
            let (sequence, disposition) = match result {
                Ok(Some(seq)) => (Some(seq), MembershipWrite::Committed),
                Ok(None) => (None, MembershipWrite::RolledBack),
                Err(error) => {
                    dir.propagation_failed.store(true, MemoryOrder::Release);
                    dir.receipts.tally().changed();
                    let _ = owner.finish_membership(&stamp, tick(clock), MembershipWrite::Unknown);
                    loss.silence(false);
                    return Err(error);
                }
            };
            let mut unshown = (disposition == MembershipWrite::Committed).then_some(false);
            let result = (|| {
                let settled = owner.finish_membership(&stamp, tick(clock), disposition)?;
                let Some(seq) = sequence else { return Ok(()) };
                let decision = settled.ok_or(Refusal::Unavailable)?;
                grants.committed(&decision.releases);
                let publish = views
                    .topology(&dir, k, &movement.effect, seq, at)
                    .and_then(|_| {
                        unshown = Some(true);
                        #[cfg(test)]
                        loss.assert_foreseen(&views, &dir, k);
                        match host.publish(&views, &dir, k) {
                            // Never show the person whose removal waits as present
                            // again. That removal publishes the next roster.
                            Err(Refusal::StaleEpoch)
                                if held
                                    && views.pending_cut_withdrawal(
                                        &dir,
                                        k,
                                        &movement.effect.session,
                                        revision,
                                    )? =>
                            {
                                Ok(())
                            }
                            published => published,
                        }
                    });
                host.dispatch(slot, decision);
                if publish.is_ok() {
                    unshown = None;
                    delivery.transfer_departure(&movement.effect)?;
                    delivery.signal(&movement.effect.session);
                }
                publish
            })();
            if result.is_err() {
                dir.propagation_failed.store(true, MemoryOrder::Release);
                dir.receipts.tally().changed();
                if let Some(projected) = unshown {
                    loss.silence(projected);
                }
            }
            result.map_err(host::refused)
        });
        Ok(connect_store::MovementPublication {
            session,
            journal: self.journal.clone(),
            fact,
            precommit: Some(precommit),
            finish: Some(finish),
        })
    }
}

impl Server {
    pub(super) fn install_topology_adapter(self: &Arc<Self>) -> connect_protocol::Result<()> {
        let weak = Arc::downgrade(self);
        self.media
            .store
            .install_topology_publication(move |effect| {
                let server = weak.upgrade().ok_or_else(Error::forbidden)?;
                server.membership_writer()?.movement(effect, weak.clone())
            })
    }
}

#[cfg(test)]
mod movement_tests {
    use super::super::tests::{accept, admission, first, ledger, req, room, slot, writer};
    use super::*;
    use connect_session_runtime::membership::{close, Revocation};

    async fn accepted(w: &Writer, d: &Arc<Directory>) {
        first(w, d).await;
        w.execute(
            admission(d, 2, false),
            req("accept", Some(0), accept()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    }

    fn stage(
        w: &Writer,
        d: &Arc<Directory>,
        current: impl Fn() -> bool + Send + 'static,
    ) -> connect_protocol::Result<connect_store::MovementPublication> {
        w.stage_movement(
            d.clone(),
            ConfirmedTopology {
                session: "call".into(),
                conversation: "room".into(),
                issuer: "id1".into(),
                record: "move".into(),
                control: Some(connect_store::ConfirmedControl {
                    cancellation: None,
                    action: "session.consult".into(),
                    operation: "consult-op".into(),
                    participant: "pid1".into(),
                    epoch: 1,
                    previous: 2,
                    original_digest: "a".repeat(64),
                    result: serde_json::json!({"session_revision":2}),
                    preparing: true,
                }),
                base: 1,
                handoff: None,
            },
            d.receipts.clone().try_read_owned().unwrap(),
            current,
        )
    }

    #[tokio::test]
    async fn a_held_receipt_cut_makes_topology_publication_busy_not_forbidden() {
        let d = room();
        let held = d.receipts.clone().write_owned().await;
        let busy = movement_permit(&d).unwrap_err();
        assert_eq!(busy.code, "authority-busy");
        drop(held);
        assert!(movement_permit(&d).is_ok());
    }

    #[tokio::test]
    async fn topology_progress_must_follow_the_same_issuer_and_revision_through_restart() {
        for fault in ["none", "lost", "swapped", "wrong recipient", "wrong epoch"] {
            let tmp = tempfile::tempdir().unwrap();
            let w = writer(&tmp.path().join("movement.sqlite"));
            let d = room();
            accepted(&w, &d).await;
            let mut staged = stage(&w, &d, || true).unwrap();
            let mut movement: Movement = serde_json::from_slice(&staged.fact.body).unwrap();
            assert_eq!(movement.receipt.as_ref(), Some(&staged.session));
            assert!(movement.validate(staged.fact.occurred_ms).is_ok());
            let mut group = vec![staged.fact.clone()];
            group.extend(movement.effect.progress(&staged.fact).unwrap());
            assert_eq!(group.len(), 3);
            assert_eq!(group[1].revision, Some(3));
            assert_eq!(group[2].revision, Some(4));
            movement.effect.control.as_mut().unwrap().preparing = false;
            let recovered = movement.effect.progress(&staged.fact).unwrap();
            assert_eq!(recovered.len(), 1);
            assert_eq!(recovered[0].revision, Some(3));
            match fault {
                "lost" => {
                    group.pop();
                }
                "swapped" => group.swap(1, 2),
                "wrong recipient" => group[2].deliveries[0].recipient_k = 2,
                "wrong epoch" => group[1].deliveries[0].membership_epoch = Some(7),
                _ => {}
            }
            staged.precommit.take().unwrap()().unwrap();
            let seq = w
                .journal
                .write(move |tx| tx.append_session_facts(&group))
                .await
                .unwrap()
                .value[0];
            staged.finish.take().unwrap()(Ok(Some(seq))).unwrap();
            assert_eq!(
                Catalog::load_registered(&w.journal, 3).await.is_ok(),
                fault == "none",
                "{fault}",
            );
        }
    }

    #[tokio::test]
    async fn movement_checks_the_original_pin_and_revocation_at_commit() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("movement.sqlite"));
        let d = room();
        accepted(&w, &d).await;

        let pin = Arc::new(AtomicBool::new(true));
        let retained = pin.clone();
        let mut pending = stage(&w, &d, move || retained.load(MemoryOrder::Acquire)).unwrap();
        assert!(d.receipts.try_write().is_err());
        pin.store(false, MemoryOrder::Release);
        assert!(pending.precommit.take().unwrap()().is_err());
        drop(pending);
        assert!(d.receipts.try_write().is_ok());

        let mut pending = stage(&w, &d, || true).unwrap();
        d.generation.fetch_add(1, MemoryOrder::AcqRel);
        assert!(pending.precommit.take().unwrap()().is_err());
        drop(pending);

        // The urgent media fence must win even before directory withdrawal
        // has propagated. A pre-approved stamp would ignore this revocation.
        let mut pending = stage(&w, &d, || true).unwrap();
        w.runtime
            .fence_membership(
                slot(&w),
                tick(w.clock),
                &Revocation {
                    original: OriginalId::new("revoke").unwrap(),
                    conversation: d.conversation.clone(),
                    participant: ParticipantId::new("pid2").unwrap(),
                    epoch: 1,
                    sessions: vec![SessionId::new("call").unwrap()],
                },
            )
            .unwrap();
        assert!(pending.precommit.take().unwrap()().is_err());
        drop(pending);
        assert_eq!(w.views.session("call").unwrap().topology_revision, 1);
        assert!(!d.propagation_failed.load(MemoryOrder::Acquire));
    }

    #[tokio::test]
    async fn a_joining_conversation_refuses_a_late_movement() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("joining.sqlite"));
        let d = room();
        accepted(&w, &d).await;
        // Before the close acquires its cut, rollback releases the permit.
        let mut pending = stage(&w, &d, || true).unwrap();
        pending.precommit.take().unwrap()().unwrap();
        drop(pending);
        let scope = close::Scope {
            tenant: d.tenant.clone(),
            conversation: d.conversation.clone(),
            conversation_key: d.conversation_k,
            actor: IdentityId::new("id1").unwrap(),
            epoch: 1,
            original: Original {
                id: OriginalId::new("close").unwrap(),
                digest: "close-room".into(),
            },
        };
        w.host.closes.write().unwrap().insert(
            "room".into(),
            close_journal::Record {
                scope: scope.clone(),
                expected_revision: None,
                status: connect_store::RuntimeConversationClose::Closing,
                finalize: None,
            },
        );
        assert!(matches!(stage(&w, &d, || true), Err(e) if e.code == "forbidden"));
        w.host.closes.write().unwrap().clear();
        let child = close::Child {
            session: SessionId::new("call").unwrap(),
            generation: 101,
            operation: OriginalId::new("close-call").unwrap(),
        };
        {
            let _cut = d.receipts.try_write().unwrap();
            let mut owner = d.owner.lock().unwrap();
            let close::Action::Reserve(ticket) = owner
                .start_close(scope, Some(0), true, vec![child], 2)
                .unwrap()
            else {
                panic!("expected a reservation");
            };
            owner
                .observe_close(&ticket, close::Observation::Admitted(3))
                .unwrap();
        }
        assert!(stage(&w, &d, || true).is_err());
        assert_eq!(w.views.session("call").unwrap().topology_revision, 1);
    }

    /// ALIGN-050. An agent who leaves in a handoff no longer holds room for
    /// a departure.
    #[tokio::test]
    async fn an_agent_who_leaves_in_a_handoff_gives_their_room_back() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("session.sqlite"));
        let seen = ledger(&w);
        let d = room();
        accepted(&w, &d).await;
        let before = seen.lock().unwrap().len();
        w.views
            .topology(
                &d,
                101,
                &ConfirmedTopology {
                    session: "call".into(),
                    conversation: "room".into(),
                    issuer: "id1".into(),
                    record: "handoff".into(),
                    control: None,
                    base: 1,
                    handoff: Some(connect_store::ConfirmedHandoff {
                        retirements: Vec::new(),
                        conversation_revision: None,
                        incoming: "pid2".into(),
                        epoch: 1,
                        role: "participant".into(),
                        outgoing: "pid1".into(),
                        prior_epoch: 1,
                        leave: true,
                    }),
                },
                99,
                1_765_432_100_500,
            )
            .unwrap();
        let told = seen.lock().unwrap()[before..].to_vec();
        assert_eq!(told.len(), 1, "{told:?}");
        assert_eq!((told[0].rows, told[0].receipts), (0, 0));
        assert_eq!(told[0].after.receipts + 1, told[0].before.receipts);
        assert!(told[0].after.rows < told[0].before.rows);
    }
}
