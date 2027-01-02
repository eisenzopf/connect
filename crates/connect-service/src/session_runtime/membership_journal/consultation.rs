//! A configured AI joins an existing voice Session. Build both ordinary
//! commands on the same owner generation and bind exactly their two receipts
//! to the private parent. No dependent work can observe an uncommitted child.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_protocol::Error;
use connect_store::RuntimeConsultationJoin;

impl Writer {
    pub(super) async fn configured_join(
        &self,
        runtime: &Arc<Server>,
        join: RuntimeConsultationJoin,
    ) -> connect_protocol::Result<()> {
        let [(caller, invite), (delegate, accept)] = join.commands();
        let directory = self.activate(runtime, caller.directory()).await?;
        let timeout = runtime.media.store.limits().request_timeout_ms;
        let mut first = self.admission(directory.clone(), caller, invite, None, timeout)?;
        let mut second = self.admission(directory.clone(), delegate, accept, None, timeout)?;
        if first.initial
            || second.initial
            || first.session_k != second.session_k
            || !self
                .views
                .allows(&directory, first.session_k, &caller.actor, invite)
        {
            return Err(Error::forbidden());
        }
        self.views.validate_media(&first, invite)?;
        self.views.validate_media(&second, accept)?;
        first.deadline = first.deadline.min(second.deadline);
        second.deadline = first.deadline;
        let stop = runtime.stop.clone();
        self.join_turn(first, second, Arc::new(join), move || !stop.is_cancelled())
            .await
            .map_err(host::refused)
    }

    async fn join_turn(
        &self,
        first: Admission,
        second: Admission,
        join: Arc<RuntimeConsultationJoin>,
        serving: impl Fn() -> bool + Send + 'static,
    ) -> Result<(), Refusal> {
        let [(_, invite), (delegate, accept)] = join.commands();
        let directory = first.directory.clone();
        let generation = directory.generation.load(MemoryOrder::Acquire);
        let expires = self
            .clock
            .checked_add(std::time::Duration::from_millis(first.deadline))
            .ok_or(Refusal::Deadline)?;
        let turn = self
            .views
            .invitation_turn(&second, accept)?
            .ok_or(Refusal::WrongState)?;
        let invitation_turn = match turn.clone().try_lock_owned() {
            Ok(turn) => turn,
            Err(_) => {
                first.give_way();
                second.give_way();
                await_receipts(self.host.stop(), expires, turn.lock_owned()).await?
            }
        };
        let in_flight = await_receipts(
            self.host.stop(),
            expires,
            directory.receipts.clone().read_owned(),
        )
        .await?;
        if !directory.publication_current(generation)
            || tick(self.clock) >= first.deadline
            || self
                .host
                .closure(directory.conversation.as_str())
                .map_err(|_| Refusal::Unavailable)?
                .is_some()
        {
            return Err(Refusal::Unavailable);
        }
        directory.live_actor(&first, invite)?;
        directory.live_actor(&second, accept)?;
        let address = SessionId::new(&invite.session_id).map_err(|_| Refusal::InvalidRequest)?;
        self.activate_if_cold(&first, &address, generation).await?;
        let Stage::Append(slot, stamp, fact, opening, intent) = self.turn().stage_after(
            &self.runtime,
            first.clone(),
            invite.clone(),
            Some(self),
            None,
            None,
            Some(join.parent().to_owned()),
        )?
        else {
            return Err(Refusal::Conflict);
        };
        let staged = (|| {
            let mut invitation = self.views.stage(&first, &opening.request, &intent)?;
            invitation.widen(fact.deliveries.len());
            let Stage::Append(slot2, consent, accepted, closing, next) = self.turn().stage_after(
                &self.runtime,
                second.clone(),
                accept.clone(),
                Some(self),
                None,
                Some(&stamp),
                Some(join.parent().to_owned()),
            )?
            else {
                return Err(Refusal::Conflict);
            };
            if slot2 != slot || intent.revision.checked_add(1) != Some(next.revision) {
                return Err(Refusal::WrongScope);
            }
            let answer = self.views.stage_after(
                &second,
                &closing.request,
                &next,
                Some((&invitation, &delegate.actor)),
            )?;
            self.runtime.read_membership(slot, |roster| {
                self.delivery.reserve_end(
                    &directory,
                    roster,
                    consent.audience(),
                    answer.session_view(),
                    &[],
                )
            })??;
            let held =
                grants::Grants::acquire(&directory, &address, &grants::introduced(intent.fact))?;
            let group = join
                .group(&self.journal, [fact, accepted])
                .map_err(|_| Refusal::Unavailable)?;
            Ok((invitation, consent, closing, answer, held, group))
        })();
        let (mut invitation, consent, closing, answer, held, (facts, witness)) = staged
            .inspect_err(|_| {
                let _ = self.runtime.finish_membership(
                    &stamp,
                    tick(self.clock),
                    MembershipWrite::RolledBack,
                );
            })?;
        let loss = host::Loss::new(
            &self.host,
            &opening.request.session_id,
            self.views.foresee(&directory, &[&invitation, &answer]),
        );
        let confirmed = stamp.clone();
        let pin = join.clone();
        let admitted = directory.clone();
        let views = self.views.clone();
        let delivery = self.delivery.clone();
        let host = self.host.clone();
        // The private call is a new call too. Its answer follows after the
        // commit and uses what this reserves.
        let admission = invitation.admission();
        receipt::submit_group(
            self,
            slot,
            stamp,
            facts,
            Some(witness),
            loss,
            admission,
            move || serving() && pin.current() && admitted.publication_current(generation),
            move |slot, decision, seq| {
                let _turn = invitation_turn;
                held.committed(&decision.releases);
                let published = (|| {
                    let accepted = consent
                        .confirmed_consultation_accept()
                        .ok_or(Refusal::Unavailable)?;
                    views.commit_consultation(invitation, answer, seq, &confirmed, &consent)?;
                    join.publish().map_err(|_| Refusal::Unavailable)?;
                    host.publish(&views, &directory, first.session_k)?;
                    delivery.apply(&directory, &opening, &decision, &views, first.occurred_ms)?;
                    delivery.apply(&directory, &closing, accepted, &views, second.occurred_ms)?;
                    Ok(())
                })();
                if published.is_err() {
                    directory
                        .propagation_failed
                        .store(true, MemoryOrder::Release);
                }
                drop(in_flight);
                drop(host.publication());
                host.dispatch(slot, decision);
                if let Some(accepted) = consent.confirmed_consultation_accept() {
                    host.dispatch(slot, accepted.clone());
                }
                published
            },
        )
        .await
        .map(|_| ())
    }
}
