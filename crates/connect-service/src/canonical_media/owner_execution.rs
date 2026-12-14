//! Custody of one native switch from the issued Session token through
//! physical publication and installation. No task can send a second cut
//! because it lost an answer to the first.
use super::{owner_move::NativeMove, owner_turn::Outcome, *};
use crate::session_runtime::replace_wiring::ServiceReplacer;
use connect_session_runtime::{AttachmentState, CutOutcome, CutPlan};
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
        // Core may close OLD inside commit. Protect only its Session
        // entry until we project the answer, never its physical route.
        let Some(_projection) = root.source.physical_retirement.before_projection() else {
            return;
        };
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
        if let Some(video) = root.video.as_ref().filter(|v| v.requires_public()) {
            // After physical publication this cannot be retried as a new
            // cut. The same verified release remains in the durable receipt.
            if video.publish_release(root, &external.id).is_err() {
                runtime.retirement_failed.store(true, Ordering::Release);
            }
        }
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
}
