//! A replacement already has one durable finish on the movement subject.
//! Apply its topology delta to the resident membership view before releasing
//! the public observation. Recovery advances that same revision in sequence,
//! without reviving a physical connection or submitting another command.
use super::*;
use crate::session_runtime::durable_sink::{DurableRecord, Finish};
use connect_durable::session_journal::Entry;

/// A signed public Ready establishes lineage even when the endpoint goes
/// away before its first post-cut flow. Only the authenticated Finish can
/// supply these fields. Private and stopped outcomes never do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Ready {
    pub connection: String,
    pub generation: u64,
}

fn ready(
    scope: &connect_durable::ReplacementAuthority,
    base: u64,
    payload: Option<&[u8]>,
) -> connect_durable::Result<Option<Ready>> {
    use connect_durable::ReplacementTransport::{Native, Webrtc};
    if scope.private_consultation.is_some() || !matches!(scope.transport, Some(Native | Webrtc)) {
        return Ok(None);
    }
    #[derive(Deserialize)]
    struct Receipt {
        activation_state: String,
        session_revision: u64,
        connection_id: String,
        generation: u64,
        replaces: String,
        participant_id: String,
        membership_epoch: u64,
        admitted_connection_ids: [String; 1],
        retired_connection_ids: Vec<String>,
        retained_connection_ids: [String; 1],
    }
    let invalid = || Storage::Invalid("unbound replacement lineage");
    let receipt: Receipt =
        serde_json::from_slice(payload.ok_or_else(invalid)?).map_err(|_| invalid())?;
    if receipt.activation_state == "stopped" {
        return Ok(None);
    }
    if receipt.activation_state != "ready"
        || base.checked_add(1) != Some(receipt.session_revision)
        || receipt.generation < 2
        || receipt.membership_epoch != scope.actor_epoch
        || receipt.participant_id != scope.actor_participant_id
        || receipt.replaces != scope.source_connection_id
        || !matches!(receipt.retired_connection_ids.as_slice(), [old] if old == &receipt.replaces)
        || receipt.retained_connection_ids[0] != scope.retained_connection_id
        || receipt.admitted_connection_ids[0] != receipt.connection_id
        || receipt.connection_id == scope.source_connection_id
        || receipt.connection_id == scope.retained_connection_id
        || receipt.connection_id.is_empty()
        || scope
            .candidate_connection_id
            .as_ref()
            .is_some_and(|c| *c != receipt.connection_id)
    {
        return Err(invalid());
    }
    Ok(Some(Ready {
        connection: receipt.connection_id,
        generation: receipt.generation,
    }))
}

impl Writer {
    /// Reserve only the affected Session's revision across an irrevocable
    /// external publication. Sample Conversation admission while taking the
    /// turn, then release it before Core. Revocation never needs this turn.
    pub(crate) async fn replacement_turn(
        &self,
        sid: &str,
        slot: SlotRef,
        base: u64,
        expires: Instant,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, Refusal> {
        let dir = self.delivery.directory(sid).ok_or(Refusal::WrongScope)?;
        let generation = dir.generation.load(MemoryOrder::Acquire);
        let id = SessionId::new(sid).map_err(|_| Refusal::WrongScope)?;
        let k = self.lookup_address(&dir, &id)?.ok_or(Refusal::WrongScope)?;
        let turn = self
            .views
            .session_turn(&dir, k, sid)?
            .ok_or(Refusal::WrongScope)?;
        let held = await_receipts(self.host.stop(), expires, turn.lock_owned()).await?;
        let _admission = await_receipts(self.host.stop(), expires, dir.receipts.read()).await?;
        if !dir.publication_current(generation)
            || dir.closed
            || !self
                .delivery
                .directory(sid)
                .is_some_and(|current| Arc::ptr_eq(&dir, &current))
            || self
                .host
                .closure(dir.conversation.as_str())
                .map_err(|_| Refusal::Unavailable)?
                .is_some()
            || self.runtime.membership_address(slot, &dir.owner)?
                != [dir.tenant_k, dir.conversation_k, k]
        {
            return Err(Refusal::Unavailable);
        }
        let view = self.views.session(sid).ok_or(Refusal::WrongScope)?;
        if view.topology_revision != base || crate::canonical_sessions::terminal(&view.state) {
            return Err(Refusal::StaleRevision);
        }
        Ok(held)
    }

    pub(crate) fn publish_replacement(&self, record: &DurableRecord) -> Result<(), Refusal> {
        if !record.applied_cut() {
            return Err(Refusal::WrongState);
        }
        let sid = record.session_id.as_deref().ok_or(Refusal::WrongScope)?;
        let dir = self.delivery.directory(sid).ok_or(Refusal::WrongScope)?;
        let id = SessionId::new(sid).map_err(|_| Refusal::WrongScope)?;
        let k = self.lookup_address(&dir, &id)?.ok_or(Refusal::WrongScope)?;
        let actor = &record.accepted.key;
        let scope = record.authority.as_ref().ok_or(Refusal::WrongScope)?;
        let issuer = dir.member(&scope.actor_participant_id)?;
        if actor.keys.tenant != dir.tenant_k
            || actor.keys.principal != issuer.principal
            || record.conversation_id.as_deref() != Some(dir.conversation.as_str())
            || scope.actor_participant_id != issuer.participant
            || scope.actor_epoch != issuer.epoch
            || actor.owner != issuer.identity
        {
            return Err(Refusal::WrongScope);
        }
        let base = record.expected_revision.ok_or(Refusal::StaleRevision)?;
        let payload = match &record.outcome {
            Some(Finish::Completed { result_json }) => Some(result_json.as_bytes()),
            _ => None,
        };
        let successor = ready(scope, base, payload)
            .map_err(|_| Refusal::Conflict)?
            .map(|target| {
                let registration = self.host.pending_registration(
                    sid,
                    &record.accepted.record_id,
                    &target.connection,
                    target.generation,
                );
                (target, registration)
            });
        self.views.replace_attachment(
            &dir,
            k,
            sid,
            &scope.initiator_identity,
            issuer,
            base,
            record.updated_at,
        )?;
        let revision = base.checked_add(1).ok_or(Refusal::Capacity)?;
        // The cut owns this revision until its receipt is folded. A
        // simultaneous removal has already fenced the old appearance.
        // Never republish it. Its waiting withdrawal publishes the combined
        // roster at the next revision after this turn is released.
        match self.host.publish(&self.views, &dir, k) {
            Err(Refusal::StaleEpoch)
                if self.views.pending_cut_withdrawal(&dir, k, sid, revision)? => {}
            result => result?,
        }
        self.delivery.project_cut(
            sid,
            &scope.source_connection_id,
            &issuer.participant,
            issuer.epoch,
            revision,
            successor,
        );
        Ok(())
    }
}

/// Compact replay information extracted only after the durable fold has
/// authenticated both the original and the matching settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Cut {
    pub(super) successor: Option<Ready>,
    pub(super) seq: i64,
    pub(super) base: u64,
    updated_at: i64,
    initiator: String,
    participant: String,
    principal: i64,
    epoch: u64,
}

impl Cut {
    pub(super) fn read(
        entry: &Entry,
        source: &connect_durable::OperationSource,
    ) -> connect_durable::Result<Option<Self>> {
        let f = &entry.fact;
        // The durable reducer checks the signed Finish against the matching
        // attempt, any paired dial answer, and the frozen delivery. A caller's
        // expiring result cannot erase a physical cut.
        let Some(receipt) = connect_durable::movement_ledger::applied_cut_receipt(f)? else {
            return Ok(None);
        };
        let bad = || Storage::Invalid("missing replacement settlement");
        let scope = source.replacement().ok_or_else(bad)?;
        let base = source.expected_revision.ok_or_else(bad)?;
        Ok(Some(Self {
            successor: ready(scope, base, receipt.payload.as_deref())?,
            seq: entry.seq,
            base,
            updated_at: f.occurred_ms / 1000,
            initiator: scope.initiator_identity.clone(),
            participant: scope.actor_participant_id.clone(),
            principal: f.actor_k,
            epoch: scope.actor_epoch,
        }))
    }

    pub(super) fn restore(
        &self,
        dir: &Directory,
        k: i64,
        key: &SessionKey,
        scratch: &Runtime,
        views: &projection::Views,
    ) -> Result<(), Refusal> {
        let slot = scratch.resolve(key).map_err(|_| Refusal::WrongScope)?;
        let issuer = dir.member(&self.participant)?;
        if issuer.epoch != self.epoch
            || issuer.participant != self.participant
            || issuer.principal != self.principal
        {
            return Err(Refusal::StaleEpoch);
        }
        // Use the Session owner's existing confirmed-topology transition on
        // the isolated replay owner. No public role change or route is granted.
        let digest = hex::encode(Sha256::digest(format!(
            "replacement:{}:{k}:{}",
            dir.tenant_k, self.seq
        )));
        let request = MembershipRequest {
            original: Original {
                id: OriginalId::new(format!("topology_{digest}"))
                    .map_err(|_| Refusal::InvalidRequest)?,
                digest,
            },
            actor: Actor::member(
                IdentityId::new(&issuer.identity).map_err(|_| Refusal::WrongScope)?,
            ),
            expected: Some(self.base),
            action: MembershipAction::ConfirmTopology {
                handoff: None,
                reservation: None,
            },
            deadline: u64::MAX,
        };
        let MembershipStage::Write { stamp, .. } = scratch.stage_membership(slot, 0, request)?
        else {
            return Err(Refusal::Conflict);
        };
        scratch.precommit_membership(&stamp, 0, true)?;
        scratch
            .finish_membership(&stamp, 0, MembershipWrite::Committed)?
            .ok_or(Refusal::Conflict)?;
        views.replace_attachment(
            dir,
            k,
            key.session.as_str(),
            &self.initiator,
            issuer,
            self.base,
            self.updated_at,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_runtime::membership_journal::tests::{
        accept, admission, first, req, room, slot, writer,
    };

    #[test]
    fn only_a_scoped_ready_movement_supplies_public_successor_lineage() {
        let mut scope = connect_durable::ReplacementAuthority {
            private_consultation: None,
            transport: Some(connect_durable::ReplacementTransport::Native),
            actor_participant_id: "pid1".into(),
            actor_epoch: 3,
            initiator_identity: "issuer".into(),
            retained_identity: "peer".into(),
            source_connection_id: "old".into(),
            retained_connection_id: "kept".into(),
            candidate_connection_id: Some("target".into()),
            video: None,
        };
        let mut value = serde_json::json!({
            "activation_state":"ready", "session_revision":6,
            "connection_id":"target", "generation":2, "replaces":"old",
            "participant_id":"pid1", "membership_epoch":3,
            "admitted_connection_ids":["target"], "retired_connection_ids":["old"],
            "retained_connection_ids":["kept"]
        });
        let payload = serde_json::to_vec(&value).unwrap();
        assert_eq!(
            ready(&scope, 5, Some(&payload)).unwrap(),
            Some(Ready {
                connection: "target".into(),
                generation: 2,
            })
        );
        assert!(ready(&scope, 4, Some(&payload)).is_err());
        scope.actor_epoch = 9;
        assert!(ready(&scope, 5, Some(&payload)).is_err());
        scope.actor_epoch = 3;
        scope.private_consultation = Some("private".into());
        assert_eq!(ready(&scope, 5, Some(&payload)).unwrap(), None);
        scope.private_consultation = None;
        value["activation_state"] = serde_json::json!("stopped");
        value["retired_connection_ids"] = serde_json::json!(["old", "target"]);
        let stopped = serde_json::to_vec(&value).unwrap();
        assert_eq!(ready(&scope, 5, Some(&stopped)).unwrap(), None);
    }

    #[tokio::test]
    async fn abandoned_cut_releases_only_its_session_turn_without_advancing_the_roster() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("turn.sqlite"));
        w.delivery.prepare();
        let d = room();
        first(&w, &d).await;
        w.execute(
            admission(&d, 2, false),
            req("accept", Some(0), accept()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        assert!(matches!(
            w.replacement_turn("call", slot(&w), 0, deadline).await,
            Err(Refusal::StaleRevision)
        ));
        let held = w
            .replacement_turn("call", slot(&w), 1, deadline)
            .await
            .unwrap();
        let mut role = w.execute(
            admission(&d, 1, false),
            req(
                "role",
                Some(1),
                Action::Role {
                    participant_id: "pid2".into(),
                    role: "observer".into(),
                },
            ),
            || true,
            |_, _| {},
        );
        tokio::select! {
            biased;
            _ = &mut role => panic!("role consumed an outstanding cut's revision"),
            _ = std::future::ready(()) => {}
        }
        assert!(
            d.receipts.try_write().is_ok(),
            "other Sessions must remain independent"
        );
        assert_eq!(w.views.session("call").unwrap().topology_revision, 1);
        drop(held);
        assert!(matches!(
            tokio::time::timeout_at(deadline, role).await.unwrap(),
            Ok(Outcome::Applied { seq: 3, revision: 2, cost }) if cost.data_statements() == 2
        ));
    }

    #[tokio::test]
    async fn only_a_pending_withdrawal_of_the_affected_original_can_defer_the_cut_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("cut-and-withdrawal.sqlite"));
        let d = room();
        first(&w, &d).await;
        w.execute(
            admission(&d, 2, false),
            req("accept", Some(0), accept()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
        let issuer = d.member("id1").unwrap();
        w.views
            .replace_attachment(&d, 101, "call", "id1", issuer, 1, 1000)
            .unwrap();
        let pending = || w.views.pending_cut_withdrawal(&d, 101, "call", 2);
        assert!(!pending().unwrap());
        d.withdrawing.fetch_add(1, MemoryOrder::AcqRel);
        assert!(!pending().unwrap());
        d.revoked.write().unwrap().insert("id2".into());
        assert!(matches!(
            w.views.snapshot(&d, 101),
            Err(Refusal::StaleEpoch)
        ));
        assert!(pending().unwrap());
        assert!(matches!(
            w.views.pending_cut_withdrawal(&d, 101, "call", 3),
            Err(Refusal::WrongScope)
        ));
        assert!(matches!(d.active_member("id2"), Err(Refusal::StaleEpoch)));
        d.withdrawing.fetch_sub(1, MemoryOrder::AcqRel);
        d.receipts.tally().changed();
        assert!(!pending().unwrap());
        assert!(matches!(
            w.views.snapshot(&d, 101),
            Err(Refusal::StaleEpoch)
        ));
    }

    #[tokio::test]
    async fn non_initiator_cut_precedes_role_and_replays_without_media() {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("replacement.sqlite"));
        let d = room();
        first(&w, &d).await;
        w.execute(
            admission(&d, 2, false),
            req("accept", Some(0), accept()),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
        let key = SessionKey {
            tenant: d.tenant.clone(),
            session: SessionId::new("call").unwrap(),
        };
        let initial = w.views.session("call").unwrap();
        let cut = Cut {
            successor: None,
            seq: 9,
            base: 1,
            updated_at: initial.updated_at + 1,
            initiator: "id1".into(),
            participant: "pid2".into(),
            principal: 2,
            epoch: 1,
        };
        // A foreign principal or an epoch from another appearance cannot
        // install the same topology. The initiator is a separate identity.
        for crossed in [
            Cut {
                principal: 1,
                ..cut.clone()
            },
            Cut {
                epoch: 2,
                ..cut.clone()
            },
        ] {
            assert_eq!(
                crossed.restore(&d, 101, &key, &w.runtime, &w.views),
                Err(Refusal::StaleEpoch)
            );
        }
        let actor = d.member("pid2").unwrap();
        assert_eq!(
            w.views
                .replace_attachment(&d, 101, "call", "id2", actor, 1, cut.updated_at),
            Err(Refusal::WrongScope)
        );
        assert_eq!(w.views.session("call").unwrap(), initial);
        cut.restore(&d, 101, &key, &w.runtime, &w.views).unwrap();
        assert_eq!(
            w.runtime
                .read(slot(&w), |s| (
                    s.topology_revision(),
                    s.public_participants()
                ))
                .unwrap(),
            (2, 0)
        );
        let restored = w.views.session("call").unwrap();
        assert_eq!(restored.topology_revision, 2);
        assert_eq!(restored.revision, initial.revision + 1);
        assert_eq!(restored.updated_at, cut.updated_at);
        let role = |id, base| {
            req(
                id,
                Some(base),
                Action::Role {
                    participant_id: "pid2".into(),
                    role: "observer".into(),
                },
            )
        };
        assert!(matches!(
            w.execute(
                admission(&d, 1, false),
                role("stale", 1),
                || true,
                |_, _| panic!()
            )
            .await,
            Err(Refusal::StaleRevision)
        ));
        assert!(matches!(
            w.execute(admission(&d, 1, false), role("observer", 2), || true, |_, _| {}).await,
            Ok(Outcome::Applied { seq: 3, revision: 3, cost }) if cost.data_statements() == 2
        ));
    }
}
