//! The fixture's Session owner for confirmed movements. As in the service,
//! the reducer decides, the Store appends the receipt with its own commit,
//! and only a committed movement changes the published roster.
use super::*;
use crate::{ConfirmedTopology, MovementPublication};
use connect_durable::session_journal::{Delivery, Fact, Phase};
use connect_session_runtime::membership::{MembershipAction, MembershipRequest};

pub(super) fn install(store: &Store, reader: &Arc<Store>, owners: &Arc<HostedSessions>) {
    let reader = Arc::downgrade(reader);
    let owners = owners.clone();
    store
        .install_topology_publication(move |change| {
            stage(
                reader.upgrade().ok_or_else(Error::storage)?,
                owners.clone(),
                change,
            )
        })
        .unwrap();
}

fn stage(
    store: Arc<Store>,
    owners: Arc<HostedSessions>,
    change: ConfirmedTopology,
) -> Result<MovementPublication> {
    let journal = crate::transitions::native_streams::witness::writer(&store)?;
    let at = chrono::Utc::now().timestamp_millis();
    let sessions = owners.0.lock().map_err(|_| Error::storage())?;
    let owner = sessions.get(&change.session).ok_or_else(Error::forbidden)?;
    let directory = owner._directory.clone().ok_or_else(Error::forbidden)?;
    // The switch of a handoff keeps the Session's turn until its record. As in
    // the service, whoever changes the conversation meanwhile can't refuse it.
    let held = change.handoff.is_some();
    if !held && !directory.current() {
        return Err(Error::forbidden());
    }
    let issuer = directory.resolve(&change.issuer)?.clone();
    let roster = owner.published(&directory, at.div_euclid(1000))?;
    drop(sessions);
    let mut session = roster.session;
    if session.conversation_id != change.conversation || session.topology_revision != change.base {
        return Err(Error::new("conflict", "Stale movement"));
    }
    session.topology_revision += 1;
    session.revision += 1;
    let request = request(&change)?;
    let mut deliveries = Vec::new();
    for row in &roster.members {
        deliveries.push(Delivery {
            recipient_k: directory.resolve(&row.member.identity_id)?.principal_k,
            membership_epoch: Some(row.member.membership_epoch.try_into().unwrap()),
            projection: 1,
        });
    }
    deliveries.sort_unstable_by_key(|d| d.recipient_k);
    let key = connect_durable::movement_ledger::session_address(
        directory.tenant_k,
        directory.conversation_k,
        &change.session,
    );
    let body = serde_jcs::to_vec(&json!({
        "effect": change,
        "issuer": [issuer.principal_k, issuer.member.membership_epoch],
        "receipt": change.control.as_ref().map(|_| &session),
    }))
    .unwrap();
    let fact = Fact {
        tenant_k: directory.tenant_k,
        conversation_k: Some(directory.conversation_k),
        session_k: Some(key),
        subject_kind: 7,
        subject_k: key,
        actor_k: issuer.principal_k,
        revision: Some(session.topology_revision.try_into().unwrap()),
        occurred_ms: at,
        phase: Phase::Immediate {
            mutation_id: request.original.id.as_str().to_owned(),
            digest: Sha256::digest(&body).into(),
        },
        body,
        deliveries,
    };
    // A movement without a public command is only a change notice.
    use connect_protocol::events::JournalData;
    let committed = CommittedControl {
        body: fact.body.clone(),
        issuer: change.issuer.clone(),
        operation: change.control.as_ref().map(|c| c.operation.clone()),
        data: if change.control.is_some() {
            JournalData::SessionControl(session.clone())
        } else {
            JournalData::Changed {
                resource_kind: Some("session".into()),
                resource_id: Some(change.session.clone()),
            }
        },
    };
    let finish = move |result: Result<Option<i64>>| {
        let Some(_) = result? else { return Ok(()) };
        let mut held = owners.0.lock().map_err(|_| Error::storage())?;
        let owner = held.get_mut(&change.session).ok_or_else(Error::forbidden)?;
        let answer = owner
            .roster
            .decide_for_test(&mut owner.routes, &request)
            .map_err(|_| Error::forbidden())?;
        unobserved(&answer)?;
        owner.committed.push(committed);
        if let Some(h) = change.handoff.as_ref().filter(|h| h.leave) {
            owner.accepted.remove(&h.outgoing);
        }
        // This command still holds its writer, so nothing here may wait for
        // another reader. As in the service, the roster is published from the
        // directory that was pinned before the commit, even when a role change
        // has withdrawn it. The Store confirms the roles only against that.
        if let Some(directory) = owner._directory.as_ref() {
            store.publish_runtime_roster(owner.published(directory, at.div_euclid(1000))?)?;
        }
        Ok(())
    };
    Ok(MovementPublication {
        session,
        journal,
        fact,
        precommit: Some(Box::new(move || {
            (held || directory.current())
                .then_some(())
                .ok_or_else(Error::forbidden)
        })),
        finish: Some(Box::new(finish)),
    })
}

fn request(change: &ConfirmedTopology) -> Result<MembershipRequest> {
    let refused = |_| Error::forbidden();
    let handoff = match &change.handoff {
        None => None,
        Some(h) => Some((
            ParticipantId::new(&h.incoming).map_err(refused)?,
            h.epoch,
            Role::new(&h.role).map_err(refused)?,
            ParticipantId::new(&h.outgoing).map_err(refused)?,
            h.prior_epoch,
            h.leave,
        )),
    };
    Ok(MembershipRequest {
        original: Original {
            id: OriginalId::new(&format!(
                "topology_{}",
                hex::encode(Sha256::digest(change.record.as_bytes()))
            ))
            .map_err(refused)?,
            digest: hex::encode(Sha256::digest(serde_jcs::to_vec(change).unwrap())),
        },
        actor: membership::Actor::member(IdentityId::new(&change.issuer).map_err(refused)?),
        expected: Some(change.base),
        deadline: u64::MAX,
        // This fixture stages the decision directly. There is no published
        // media cut whose reserved revision could be consumed.
        action: MembershipAction::ConfirmTopology {
            handoff,
            reservation: None,
        },
    })
}
