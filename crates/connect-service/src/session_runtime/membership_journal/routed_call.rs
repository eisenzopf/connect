//! A routed incoming call opens its Session already answered. The route
//! credential's invitation and the assistant's acceptance are two ordinary
//! commands, each admitted on its own authority, saved by one journal append.
//! Nobody can read the invitation without its answer, and a refusal or a
//! lost save leaves neither.
use super::*;
use crate::canonical_runtime::Runtime as Server;
use connect_protocol::Error;
use connect_store::RuntimeRoutedAdmission;

impl Writer {
    pub(super) async fn routed_call(
        &self,
        runtime: &Arc<Server>,
        call: RuntimeRoutedAdmission,
    ) -> connect_protocol::Result<()> {
        let call = Arc::new(call);
        let [(caller, invite), (assistant, accept)] = call.commands();
        let directory = self.activate(runtime, caller.directory()).await?;
        let timeout = runtime.media.store.limits().request_timeout_ms;
        let first = self.admission(directory.clone(), caller, invite, None, timeout)?;
        if !self
            .views
            .allows(&directory, first.session_k, &caller.actor, invite)
        {
            return Err(Error::forbidden());
        }
        self.views.validate_media(&first, invite)?;
        let stop = runtime.stop.clone();
        let pin = call.clone();
        let answer = call.clone();
        let room = directory.clone();
        self.call_turn(
            first,
            invite.clone(),
            accept.clone(),
            assistant.actor.clone(),
            // The Session has no address before its opening is staged, so
            // the assistant's admission can only be resolved inside the turn.
            move |writer| {
                let [_, (assistant, accept)] = answer.commands();
                let second = writer
                    .admission(room, assistant, accept, None, timeout)
                    .map_err(|_| Refusal::Forbidden)?;
                writer
                    .views
                    .validate_media(&second, accept)
                    .map_err(|_| Refusal::InvalidRequest)?;
                Ok(second)
            },
            move || !stop.is_cancelled() && pin.current(),
        )
        .await
        .map_err(host::refused)
        .and_then(|outcome| {
            // A repeat finds its original. Only a Session that still runs
            // is the call; one that ended is never opened again.
            let running = self.views.session(&invite.session_id).is_some_and(|view| {
                !matches!(
                    view.state.as_str(),
                    "ended" | "rejected" | "cancelled" | "failed"
                )
            });
            match outcome {
                Outcome::Replay { .. } if !running => Err(Error::new("gone", "The call has ended")),
                Outcome::Replay { .. } => Ok(()),
                Outcome::Applied { .. } => {
                    // The assistant's host starts its one leg from the
                    // acceptance, as for an acceptance sent over the wire.
                    // The invitation rang nobody and asks no host to dial.
                    runtime.queue_session_initialization(
                        assistant.actor.credential_id.clone(),
                        accept.clone(),
                    );
                    Ok(())
                }
            }
        })
    }

    /// One writer job for both decisions. A repeated call replays its
    /// original and appends nothing.
    pub(super) async fn call_turn(
        &self,
        first: Admission,
        invite: Request,
        accept: Request,
        delegate: connect_store::Actor,
        second: impl FnOnce(&Writer) -> Result<Admission, Refusal>,
        current: impl Fn() -> bool + Send + 'static,
    ) -> Result<Outcome, Refusal> {
        if !matches!(invite.action, Action::Invite { .. })
            || !matches!(accept.action, Action::Accept { .. })
            || invite.session_id != accept.session_id
            || invite.conversation_id != accept.conversation_id
            || accept.expected_revision != Some(0)
        {
            return Err(Refusal::WrongScope);
        }
        let directory = first.directory.clone();
        let generation = directory.generation.load(MemoryOrder::Acquire);
        if directory.withdrawing.load(MemoryOrder::Acquire) != 0
            || directory.propagation_failed.load(MemoryOrder::Acquire)
        {
            return Err(Refusal::Unavailable);
        }
        let expires = self
            .clock
            .checked_add(std::time::Duration::from_millis(first.deadline))
            .ok_or(Refusal::Deadline)?;
        // Only a repeat of a known call finds a Session turn to wait for.
        let session_turn = match self.views.invitation_turn(&first, &invite)? {
            Some(turn) => Some(await_receipts(self.host.stop(), expires, turn.lock_owned()).await?),
            None => None,
        };
        let in_flight = await_receipts(
            self.host.stop(),
            expires,
            directory.receipts.clone().read_owned(),
        )
        .await?;
        if !directory.publication_current(generation) || tick(self.clock) >= first.deadline {
            return Err(Refusal::Unavailable);
        }
        if self
            .host
            .closure(directory.conversation.as_str())
            .map_err(|_| Refusal::Unavailable)?
            .is_some()
        {
            return Err(Refusal::ConversationClosed);
        }
        directory.live_actor(&first, &invite)?;
        let address = SessionId::new(&invite.session_id).map_err(|_| Refusal::InvalidRequest)?;
        self.activate_if_cold(&first, &address, generation).await?;
        let opens = first.initial;
        let (slot, stamp, mut fact, opening, intent) = match self.turn().stage_after(
            &self.runtime,
            first.clone(),
            invite,
            Some(self),
            None,
            None,
            None,
        )? {
            Stage::Replay(slot, revision) => {
                self.host.retire_if_complete(slot);
                if !current() || !directory.publication_current(generation) {
                    return Err(Refusal::Forbidden);
                }
                return Ok(Outcome::Replay { revision });
            }
            Stage::Append(slot, stamp, fact, opening, intent) => {
                (slot, stamp, fact, opening, intent)
            }
        };
        let staged = (|| {
            // The call's name belongs to one Session. It never invites into
            // a Session that something else opened under the same name.
            if !opens {
                return Err(Refusal::Conflict);
            }
            let mut second = second(self)?;
            if second.initial
                || second.session_k != first.session_k
                || second.deadline < first.deadline
            {
                return Err(Refusal::Forbidden);
            }
            // One job has one cutoff: the earlier one, the invitation's.
            second.deadline = first.deadline;
            directory.live_actor(&second, &accept)?;
            let mut invitation = self.views.stage(&first, &opening.request, &intent)?;
            invitation.widen(fact.deliveries.len());
            let Stage::Append(slot2, consent, mut accepted, closing, next) =
                self.turn().stage_after(
                    &self.runtime,
                    second.clone(),
                    accept,
                    Some(self),
                    None,
                    Some(&stamp),
                    None,
                )?
            else {
                return Err(Refusal::Conflict);
            };
            if slot2 != slot || intent.revision.checked_add(1) != Some(next.revision) {
                return Err(Refusal::WrongScope);
            }
            let mut answer = self.views.stage_after(
                &second,
                &closing.request,
                &next,
                Some((&invitation, &delegate)),
            )?;
            answer.widen(accepted.deliveries.len());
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
            fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
            accepted.deliveries.sort_unstable_by_key(|d| d.recipient_k);
            Ok((
                invitation,
                consent,
                closing,
                answer,
                held,
                vec![fact, accepted],
                second.occurred_ms,
            ))
        })();
        let (mut invitation, consent, closing, answer, held, facts, answered_ms) = staged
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
        let admitted = directory.clone();
        let views = self.views.clone();
        let delivery = self.delivery.clone();
        let host = self.host.clone();
        let session_k = first.session_k;
        let occurred_ms = first.occurred_ms;
        // The call is charged once, as any new invitation is: for itself,
        // its answer and its end. Nothing was counted before this job.
        let admission = invitation.admission();
        receipt::submit_group(
            self,
            slot,
            stamp,
            facts,
            None,
            loss,
            admission,
            move || current() && admitted.publication_current(generation),
            move |slot, decision, seq| {
                let _turn = session_turn;
                held.committed(&decision.releases);
                let published = (|| {
                    let accepted = consent
                        .confirmed_consultation_accept()
                        .ok_or(Refusal::Unavailable)?;
                    views.commit_opening(invitation, answer, seq, &confirmed, &consent, slot)?;
                    host.publish(&views, &directory, session_k)?;
                    delivery.apply(&directory, &opening, &decision, &views, occurred_ms)?;
                    delivery.apply(&directory, &closing, accepted, &views, answered_ms)?;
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
    }
}
