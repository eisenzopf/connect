//! Arm the original participant's signed journal stream before allowing
//! Firefox to close. No sleep loop and no new controller or Session.
use super::*;

pub(super) struct Departure {
    events: sdk::EventStream,
    ready: sdk::ConnectionSnapshot,
}

impl Departure {
    pub(super) async fn arm(
        conversation: &sdk::Conversation,
        target: &sdk::Connection,
        source: &sdk::Connection,
        generation: u64,
        until: Instant,
    ) -> Self {
        // EventStream keeps the same per-read timeout. Arming must fit
        // the original media cutoff, but next() has its own loss window.
        let mut events =
            conversation.events(None, RequestOptions::new(Duration::from_secs(12)).unwrap());
        let snapshot = timeout_at(until, events.snapshot())
            .await
            .expect("arm the signed departure before the original media cutoff")
            .unwrap()
            .unwrap();
        let ready = snapshot
            .connections
            .into_iter()
            .find(|c| &c.id == target.id())
            .expect("the replacement is in the conversation before the target disappears");
        assert_eq!(&ready.session_id, target.session_id());
        assert_eq!(ready.replaces.as_ref(), Some(source.id()));
        assert_eq!(ready.generation, generation);
        assert_eq!(ready.state, "ready");
        Self { events, ready }
    }

    pub(super) async fn disconnected(mut self, until: Instant) -> String {
        let departure = timeout_at(until, async {
            loop {
                let event = self
                    .events
                    .next()
                    .await
                    .unwrap()
                    .expect("live signed subscription");
                if event.kind != "session_participant_left"
                    || event.session_id.as_ref() != Some(&self.ready.session_id)
                    || event.participant_id.as_ref() != Some(&self.ready.participant_id)
                {
                    continue;
                }
                assert_eq!(
                    event.data["data"]["membership_epoch"],
                    self.ready.membership_epoch
                );
                assert_eq!(event.data["data"]["reason"], "disconnected");
                break event.event_id;
            }
        })
        .await
        .expect("the server observed the lost published target");
        self.events.close().await.unwrap();
        departure
    }
}

/// A signed snapshot may coincide with the authority fence of the same
/// departure. Only that explicit refusal can wait for the publication hint.
pub(super) async fn read(
    f: &Fixture,
    connection: &sdk::Connection,
    until: Instant,
) -> sdk::ConnectionSnapshot {
    timeout_at(until, async {
        loop {
            let changed = f.server.service.journal_change_for_test();
            match connection.refresh(fresh_until(until)).await {
                Err(e)
                    if e.kind == sdk::ErrorKind::Application
                        && e.certainty == sdk::Certainty::ReadOnly
                        && e.operation.is_none()
                        && e.observation.is_none()
                        && e.problem.as_ref().is_some_and(|p| {
                            p.code == 503
                                && p.category == "authorization"
                                && p.reason == "authority_unavailable"
                        }) =>
                {
                    changed.await
                }
                result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("signed connection snapshot after departure")
}
