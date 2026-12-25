//! End a Session that the server fenced itself: its handoff stopped after the
//! media switch began, or nobody came back in time. The fence is taken by
//! whoever noticed. Joining the media and recording the end have a task of
//! their own, so the end of another call cannot delay them.
use super::{reconcile::Fenced, *};
use crate::session_runtime::terminal::Release;
use crate::{canonical_consultation::MovementWait, canonical_runtime::Runtime as Server};
use connect_protocol::Error;

/// Names the unfinished record of this end for whoever wants it asked again.
pub(super) fn record_key(sid: &str) -> String {
    format!("session-end:{sid}")
}

impl Writer {
    /// `storage-unavailable` if a later try can record this end, and any other
    /// code if only a restart can.
    pub(super) fn end_refused(&self, sid: &str, refusal: Refusal) -> Error {
        let passes = match refusal {
            // A removal in progress, a newer directory, a busy or full Store,
            // or media and hosts that have not confirmed yet.
            Refusal::Forbidden | Refusal::StaleEpoch | Refusal::Unavailable | Refusal::Capacity => {
                self.can_still_end(sid)
            }
            _ => false,
        };
        tracing::warn!(target: "connect_service::membership", session = sid, passes,
            code = refusal.code(), "The end of a fenced Session was refused");
        if passes {
            Error::storage()
        } else {
            Error::new("recovery-required", "Only a restart can record this end")
        }
    }

    /// A lost directory or roster stays lost until the server restarts.
    fn can_still_end(&self, sid: &str) -> bool {
        let Some(directory) = self.delivery.directory(sid) else {
            return true;
        };
        if directory.propagation_failed.load(MemoryOrder::Acquire) {
            return false;
        }
        let Ok(session) = SessionId::new(sid) else {
            return false;
        };
        let key = SessionKey {
            tenant: directory.tenant.clone(),
            session,
        };
        self.runtime.resolve(&key).is_ok_and(|slot| {
            self.runtime
                .turn(slot, tick(self.clock), |s| s.member_roster_current())
                .unwrap_or(false)
        })
    }
}

impl Server {
    /// Nobody can say who hears whom, so nobody is heard once this returns.
    /// Safe to call from a `Drop`.
    pub(crate) fn end_half_switched(self: &Arc<Self>, sid: &str) {
        let Ok(writer) = self.membership_writer() else {
            return;
        };
        let (Some(owner), Some(directory), Ok(session)) = (
            self.session_owner.get(),
            writer.delivery.directory(sid),
            SessionId::new(sid),
        ) else {
            return;
        };
        let Ok(slot) = writer.runtime.resolve(&SessionKey {
            tenant: directory.tenant.clone(),
            session,
        }) else {
            return;
        };
        let fenced = owner.turn(slot, |s| match s.interrupt_member_session() {
            Ok((held, effects)) => (Ok((held, owner.joins.fence(slot))), effects),
            // An end that already began finishes on its own. A roster that
            // must be recovered cannot record one, but its media stops here.
            Err(refusal) => (Err(refusal), s.end()),
        });
        let (held, release) = match fenced {
            Ok(Ok(fenced)) => fenced,
            Ok(Err(refusal)) => {
                tracing::warn!(target: "connect_service::membership", session = sid,
                    code = refusal.code(), "A half switched Session was already fenced or unreadable");
                return;
            }
            Err(_) => return,
        };
        self.record_own_end(sid, Fenced::Interrupted(held), release);
    }

    /// Finish the end of a fenced Session. The first caller owns it.
    pub(super) fn record_own_end(self: &Arc<Self>, sid: &str, held: Fenced, release: Release) {
        let Ok(executor) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if !self
            .membership_writer()
            .is_ok_and(|writer| writer.delivery.claim_own_end(sid))
        {
            return;
        }
        let (server, sid) = (self.clone(), sid.to_owned());
        executor.spawn(async move { server.keep_own_end(sid, held, release).await });
    }

    async fn stop_media(self: &Arc<Self>, sid: &str) {
        let Ok(writer) = self.membership_writer() else {
            return;
        };
        if let Some(view) = writer.views.session(sid) {
            // Recording the end asks again and reports a refusal.
            let _ = writer.end_media(self, &view).await;
        }
    }

    async fn keep_own_end(self: Arc<Self>, sid: String, held: Fenced, release: Release) {
        let joined = tokio::select! { biased;
            _ = self.stop.cancelled() => return,
            joined = async {
                // An offer that outlived its caller may hold the engine's
                // Session until this ends it.
                if matches!(held, Fenced::Grace(_)) {
                    let (_, joined) = tokio::join!(self.stop_media(&sid), release.joined());
                    joined
                } else {
                    release.joined().await
                }
            } => joined,
        };
        if joined.is_err() {
            tracing::error!(target: "connect_service::membership", session = sid,
                "A fenced Session is silent, but its media never confirmed that it stopped");
            return;
        }
        // Each later try waits for a Store release or commit. No timer.
        let key = record_key(&sid);
        let recorded = self
            .recordings
            .keep(
                &key,
                MovementWait::new(&self.media.store),
                &self.stop,
                || async {
                    let writer = self.membership_writer()?;
                    if writer.delivery.directory(&sid).is_none() {
                        return Ok(());
                    }
                    let recorded = writer.record_fenced(&self, &sid, &held).await;
                    recorded.map_err(|refusal| writer.end_refused(&sid, refusal))
                },
            )
            .await;
        if let Err(error) = recorded {
            tracing::error!(target: "connect_service::membership", session = sid,
                code = %error.code, "A fenced Session ended without its record");
        }
    }
}
