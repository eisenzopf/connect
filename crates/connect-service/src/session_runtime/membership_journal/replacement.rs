//! A replacement already has one durable finish on the movement subject.
//! Apply its topology delta to the resident membership view before releasing
//! the public observation. Recovery advances that same revision in sequence,
//! without reviving a physical connection or submitting another command.
use super::*;
use crate::session_runtime::durable_sink::{DurableRecord, DurableState};
use connect_durable::session_journal::{Entry, SUBJECT_MOVEMENT};

impl Writer {
    pub(crate) fn publish_replacement(&self, record: &DurableRecord) -> Result<(), Refusal> {
        if record.state != DurableState::Completed {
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
        self.views.replace_attachment(
            &dir,
            k,
            sid,
            &scope.initiator_identity,
            issuer,
            base,
            record.updated_at,
        )?;
        self.host.publish(&self.views, &dir, k)?;
        self.delivery.project_cut(
            sid,
            &scope.source_connection_id,
            &issuer.participant,
            issuer.epoch,
            base.checked_add(1).ok_or(Refusal::Capacity)?,
        );
        Ok(())
    }
}

/// Compact replay information extracted only after the durable fold has
/// authenticated both the original and the matching settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Cut {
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
        if f.subject_kind != SUBJECT_MOVEMENT
            || !matches!(f.phase, Phase::Settlement { terminal: true, .. })
        {
            return Ok(None);
        }
        // The durable reducer verifies this frozen state against the sealed
        // result. Expiring a caller's private result cannot erase the cut.
        let bad = || Storage::Invalid("missing replacement settlement");
        let event = connect_durable::movement_ledger::projection(&f.body)?.ok_or_else(bad)?;
        #[derive(Deserialize)]
        struct State<'a> {
            state: &'a str,
        }
        let status: State<'_> = serde_json::from_str(&event.data_json).map_err(|_| bad())?;
        if status.state != "completed" {
            return Ok(None);
        }
        let scope = source.replacement().ok_or_else(bad)?;
        Ok(Some(Self {
            seq: entry.seq,
            base: source.expected_revision.ok_or_else(bad)?,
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
