//! Custody of one native switch from the issued Session token through
//! physical publication and installation. No task can send a second cut
//! because it lost an answer to the first.
use super::{owner_move::NativeMove, owner_turn::Outcome, *};
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_session_runtime::{AttachmentState, CutOutcome, CutPlan};
use rvoip_core::adapter::EndReason;
use std::sync::atomic::Ordering;

struct Completion {
    owner: Arc<ServiceReplacer>,
    root: Arc<NativeMove>,
    plan: CutPlan,
    possible: bool,
    answered: bool,
}

impl Drop for Completion {
    fn drop(&mut self) {
        self.root.watch.finish();
        if self.answered {
            return;
        }
        let root = &self.root;
        let owner = self.owner.owner();
        let attempt = &self.plan.attempt;
        if self.possible {
            self.owner
                .complete_cut(root.slot, attempt, CutOutcome::Uncertain);
            return;
        }
        // Definite pre-publication refusal. Close only this issued attempt
        // and abandon the inaccessible preparation in the same owner turn.
        let now = owner.now();
        let _ = owner.turn(root.slot, |session| {
            let Ok(mut effects) = session.complete_cut(attempt, CutOutcome::Unpublished, now)
            else {
                return ((), vec![]);
            };
            effects.extend(session.prepare_refused(&attempt.original));
            ((), effects)
        });
    }
}

impl Completion {
    async fn run(mut self) {
        let root = &self.root;
        let Ok(prepared) = root.prepare_cut(&self.plan).await else {
            return;
        };
        let Ok(successor) = prepared.successor() else {
            return;
        };
        let runtime = prepared.runtime.clone();
        let attempt = &self.plan.attempt;
        let Some((accepted, external)) = self.owner.begin_native(root, attempt).await else {
            return;
        };
        self.possible = true;
        let outcome = prepared
            .commit(
                &self.plan,
                &successor.entry.origin,
                &accepted.record_id,
                &external,
            )
            .await;
        let published = match outcome {
            Ok(Outcome::Moved(moved)) => moved,
            Ok(Outcome::Uncertain) => return,
            Ok(Outcome::Unpublished) | Err(_) => {
                self.possible = false;
                return;
            }
        };

        let Ok(observation) = successor.install(&runtime, root, &published) else {
            // Physical publication is irreversible. Withhold a success
            // receipt if we cannot prove installed devices and programme.
            runtime.retirement_failed.store(true, Ordering::Release);
            self.owner
                .complete_cut(root.slot, attempt, CutOutcome::Published);
            self.answered = true;
            return;
        };
        let mut retire = false;
        let installed = self
            .owner
            .published(root.slot, attempt, observation, |session| {
                retire = session
                    .attachment(&successor.old)
                    .is_some_and(|a| matches!(a.state, AttachmentState::Retired));
                successor.project(self.owner.owner(), root, session, &published)
            });
        self.answered = true;
        if !installed {
            runtime.retirement_failed.store(true, Ordering::Release);
        }
        if retire {
            root.retire_source();
        }
    }
}

impl NativeMove {
    pub(crate) fn dispatch_cut(self: Arc<Self>, owner: Arc<ServiceReplacer>, plan: CutPlan) {
        let task = Completion {
            owner,
            root: self.clone(),
            plan,
            possible: false,
            answered: false,
        };
        if let Ok(runtime) = self.current() {
            // A rejected submission drops the same completion guard.
            if let Err(error) = runtime.spawn_native_control(task.run()) {
                tracing::warn!(code = %error.code, "Native replacement worker refused");
            }
        }
    }

    pub(crate) fn retire_source(self: &Arc<Self>) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let Some(owner) = runtime.session_owner.get().cloned() else {
            return;
        };
        let id = ConnectionId::from_string(self.source.origin.runtime_connection_id());
        let Ok(old) = connect_session_runtime::ConnectionId::new(id.as_str()) else {
            return;
        };
        let slot = self.slot;
        let generation = owner
            .read(slot, |session| {
                session.attachment(&old).and_then(|a| {
                    matches!(a.state, AttachmentState::Retired).then_some(a.generation)
                })
            })
            .ok()
            .flatten();
        let Some(generation) = generation else { return };
        if self.retiring.swap(true, Ordering::AcqRel) {
            return;
        }
        let source = self.source.clone();
        let host = runtime.clone();
        let work = async move {
            if !host
                .media
                .entry(&id)
                .is_ok_and(|live| Arc::ptr_eq(&live, &source))
            {
                return;
            }
            if host.native_connection_live(&id)
                && host
                    .core
                    .end_connection(id.clone(), EndReason::Normal)
                    .await
                    .is_err()
                && host.native_connection_live(&id)
            {
                host.retirement_failed.store(true, Ordering::Release);
                return;
            }
            host.media.remove_incarnation(&id, &source);
            let _ = owner.project_disconnect(slot, &old, generation);
        };
        if runtime.spawn_native_control(work).is_err() {
            self.retiring.store(false, Ordering::Release);
            runtime.retirement_failed.store(true, Ordering::Release);
        } else {
            self.retirement_handed_off.store(true, Ordering::Release);
            if let Some(replacer) = runtime.replacer.get() {
                replacer.source_retirement_started(&self.original);
            }
        }
    }
}
