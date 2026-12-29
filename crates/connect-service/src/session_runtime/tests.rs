//! Host behaviour: lanes, the effect loop and owner replies. The Store carrier
//! can be held to prove that media work and status never wait behind it.
use super::*;
use connect_session_runtime::{
    ConnectionId, Direction, DrainPolicy, Edge, MoveVariant, ParticipantId, ReceiptState,
    SessionId, TenantId, TrackId,
};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

fn c(s: &str) -> ConnectionId {
    ConnectionId::new(s).unwrap()
}
fn p(s: &str) -> ParticipantId {
    ParticipantId::new(s).unwrap()
}
fn o(s: &str) -> OriginalId {
    OriginalId::new(s).unwrap()
}
fn rx(track: &str) -> TrackKey {
    TrackKey {
        track: TrackId::new(track).unwrap(),
        direction: Direction::Receive,
    }
}
fn tx(track: &str) -> TrackKey {
    TrackKey {
        track: TrackId::new(track).unwrap(),
        direction: Direction::Send,
    }
}
fn key(session: &str) -> SessionKey {
    SessionKey {
        tenant: TenantId::new("tenant").unwrap(),
        session: SessionId::new(session).unwrap(),
    }
}

#[derive(Default)]
struct Fake {
    progress: Arc<connect_durable::WriteProgress>,
    media: Mutex<Vec<Effect>>,
    cuts: Mutex<Vec<(SlotRef, CutPlan)>>,
    durable: Mutex<Vec<Effect>>,
    notices: Mutex<Vec<Effect>>,
    /// While true, every durable write waits (a held Store).
    held: Mutex<bool>,
    writer_entered: tokio::sync::Notify,
    release: Condvar,
    record_intent: Mutex<std::collections::VecDeque<DurableOutcome>>,
}

impl Fake {
    fn hold(&self) {
        *self.held.lock().unwrap() = true;
    }
    fn unhold(&self) {
        *self.held.lock().unwrap() = false;
        self.release.notify_all();
    }
    fn media(&self) -> Vec<Effect> {
        self.media.lock().unwrap().clone()
    }
    fn durable(&self) -> Vec<Effect> {
        self.durable.lock().unwrap().clone()
    }
    fn prepare_generation(&self) -> Option<u64> {
        self.media().iter().find_map(|e| match e {
            Effect::Prepare { generation, .. } => Some(*generation),
            _ => None,
        })
    }
}

impl Carriers for Fake {
    fn progress(&self) -> Option<Arc<connect_durable::WriteProgress>> {
        Some(self.progress.clone())
    }
    fn media(&self, _slot: SlotRef, effect: Effect) {
        self.media.lock().unwrap().push(effect);
    }
    fn cut(&self, slot: SlotRef, plan: CutPlan) {
        self.cuts.lock().unwrap().push((slot, plan));
    }
    fn durable(
        &self,
        _slot: SlotRef,
        effect: &Effect,
        _ticket: &mut Option<super::terminal::Ticket>,
    ) -> DurableOutcome {
        let mut held = self.held.lock().unwrap();
        self.writer_entered.notify_one();
        while *held {
            held = self.release.wait(held).unwrap();
        }
        drop(held);
        self.durable.lock().unwrap().push(effect.clone());
        match effect {
            Effect::RecordIntent { .. } => self
                .record_intent
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(DurableOutcome::Committed),
            _ => DurableOutcome::Committed,
        }
    }
    fn notice(&self, _slot: SlotRef, effect: Effect) {
        self.notices.lock().unwrap().push(effect);
    }
}

async fn eventually(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !ready() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Alice moves from her laptop to her phone while talking to Bob.
fn two_party(owner: &SessionRuntime) -> SlotRef {
    two_party_in(owner, "s1")
}

fn project_pair_with_laptop(s: &mut Session) {
    // Simulate the registry projection after both participants have been
    // authorized. Each fixture then adds just the attachments it exercises.
    s.project_permit(&p("alice"), 1).unwrap();
    s.project_permit(&p("bob"), 1).unwrap();
    s.attach(c("laptop"), p("alice")).unwrap();
}

fn two_party_in(owner: &SessionRuntime, session: &str) -> SlotRef {
    let slot = owner.open(key(session)).unwrap();
    owner
        .turn(slot, |s| {
            project_pair_with_laptop(s);
            s.attach(c("bob"), p("bob")).unwrap();
            s.attach(c("phone"), p("alice")).unwrap();
            for (a, b) in [("laptop", "bob"), ("bob", "laptop")] {
                s.subscribe(Edge {
                    source: c(a),
                    receiver: c(b),
                    track: TrackId::new("audio").unwrap(),
                })
                .unwrap();
            }
            ((), Vec::new())
        })
        .unwrap();
    slot
}

fn replace(original: &str, durable: bool) -> MoveRequest {
    MoveRequest {
        engagement: connect_session_runtime::SessionEngagement::Active,
        expected_revision: 1,
        original: o(original),
        digest: format!("digest-{original}"),
        variant: MoveVariant::ReplaceAttachment {
            participant: p("alice"),
            old: c("laptop"),
            new: c("phone"),
        },
        required: vec![rx("audio"), tx("audio")],
        deadline: 60_000,
        drain: Some(DrainPolicy { duration: 500 }),
        durable,
        successor_may_receive: [c("bob")].into(),
    }
}

fn state(owner: &SessionRuntime, slot: SlotRef, original: &str) -> Option<ReceiptState> {
    owner.receipt(slot, &o(original)).unwrap().map(|r| r.state)
}

async fn ready_all(owner: &SessionRuntime, fake: &Fake, slot: SlotRef, original: &str) {
    eventually("preparation dispatched", || {
        fake.prepare_generation().is_some()
    })
    .await;
    let generation = fake.prepare_generation().unwrap();
    for track in [rx("audio"), tx("audio")] {
        owner
            .observe_ready(slot, &o(original), &track, generation)
            .unwrap();
    }
}

#[tokio::test]
async fn durable_reservation_precedes_preparation_and_the_cut_reaches_the_adapter() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    assert_eq!(
        owner.admit(slot, replace("m1", true)).unwrap(),
        Ok(Admitted::Accepted)
    );
    eventually("intent recorded", || {
        fake.durable()
            .iter()
            .any(|e| matches!(e, Effect::RecordIntent { .. }))
    })
    .await;
    ready_all(&owner, &fake, slot, "m1").await;
    eventually("cut plan handed to the adapter", || {
        !fake.cuts.lock().unwrap().is_empty()
    })
    .await;
    let (cut_slot, plan) = fake.cuts.lock().unwrap()[0].clone();
    assert_eq!(cut_slot, slot);
    assert_eq!(plan.attempt.original, o("m1"));
    assert_eq!(plan.fence_senders, vec![c("laptop")]);
    assert_eq!(state(&owner, slot, "m1"), Some(ReceiptState::Publishing));
    owner
        .complete_cut(slot, &plan.attempt, CutOutcome::Published)
        .unwrap()
        .unwrap();
    assert!(matches!(
        state(&owner, slot, "m1"),
        Some(ReceiptState::Published { .. })
    ));
    eventually("old receiver drain armed", || {
        fake.media()
            .iter()
            .any(|e| matches!(e, Effect::ArmDrain { .. }))
    })
    .await;
    // The same original with the same intent replays its current receipt.
    assert!(matches!(
        owner.admit(slot, replace("m1", true)).unwrap(),
        Ok(Admitted::Replay(_))
    ));
    stop.cancel();
}

#[tokio::test]
async fn a_held_store_delays_neither_preparation_nor_the_cut_nor_status() {
    let fake = Arc::new(Fake::default());
    fake.hold();
    struct Release(Arc<Fake>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.unhold();
        }
    }
    let release = Release(fake.clone());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    // Hold a real reservation in a different Session. The v3 ephemeral
    // move must never submit its own reservation.
    let blocked = two_party_in(&owner, "blocked");
    owner
        .admit(blocked, replace("blocked", true))
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), fake.writer_entered.notified())
        .await
        .expect("the other Session reached the held writer");
    owner.admit(slot, replace("m2", false)).unwrap().unwrap();
    ready_all(&owner, &fake, slot, "m2").await;
    eventually("cut planned while the Store is held", || {
        !fake.cuts.lock().unwrap().is_empty()
    })
    .await;
    let plan = fake.cuts.lock().unwrap()[0].1.clone();
    owner
        .complete_cut(slot, &plan.attempt, CutOutcome::Published)
        .unwrap()
        .unwrap();
    // Status answers from the receipt index while no durable write finished.
    assert!(matches!(
        state(&owner, slot, "m2"),
        Some(ReceiptState::Published { .. })
    ));
    assert!(fake.durable().is_empty(), "the Store is still held");
    // Ending the Session fences every route at once, Store still held.
    owner.close(slot).unwrap();
    eventually("routes fenced", || {
        fake.media()
            .iter()
            .any(|e| matches!(e, Effect::FenceRoutes { .. }))
    })
    .await;
    assert!(fake.durable().is_empty(), "the Store is still held");
    drop(release);
    eventually("sibling intent followed by ephemeral settlement", || {
        let d = fake.durable();
        matches!(d.as_slice(),
            [Effect::RecordIntent { original: sibling, .. },
             Effect::Settle { original: moved, state: ReceiptState::Published { .. } }, ..]
            if sibling == &o("blocked") && moved == &o("m2"))
    })
    .await;
    assert!(!fake
        .durable()
        .iter()
        .any(|e| matches!(e, Effect::RecordIntent { original, .. } if original == &o("m2"))));
    stop.cancel();
}

#[tokio::test]
async fn an_unrecorded_reservation_never_prepares() {
    for outcome in [DurableOutcome::Refused, DurableOutcome::Unknown] {
        let fake = Arc::new(Fake::default());
        {
            let mut replies = fake.record_intent.lock().unwrap();
            if outcome == DurableOutcome::Unknown {
                replies.extend(std::iter::repeat_n(outcome, 3));
            }
            replies.push_back(DurableOutcome::Refused);
        }
        let stop = CancellationToken::new();
        let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
        let slot = two_party(&owner);
        owner.admit(slot, replace("m3", true)).unwrap().unwrap();
        if outcome == DurableOutcome::Unknown {
            // Deliberately race every ambiguous reply. The lane samples
            // progress before entering the writer and must retain each wake.
            for _ in 0..3 {
                tokio::time::timeout(Duration::from_secs(5), fake.writer_entered.notified())
                    .await
                    .expect("writer entered");
                fake.progress.signal_commit_for_test();
            }
        }
        eventually("reservation abandoned", || {
            state(&owner, slot, "m3") == Some(ReceiptState::Refused("reservation"))
        })
        .await;
        let attempts = fake
            .durable()
            .iter()
            .filter(|e| matches!(e, Effect::RecordIntent { .. }))
            .count();
        let expected = match outcome {
            DurableOutcome::Unknown => 3 + 1,
            _ => 1,
        };
        assert_eq!(attempts, expected, "{outcome:?}");
        assert!(fake.prepare_generation().is_none(), "{outcome:?}");
        assert!(fake.cuts.lock().unwrap().is_empty(), "{outcome:?}");
        stop.cancel();
    }
}

#[tokio::test]
async fn the_preparation_deadline_fires_from_the_owner_timer() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    let mut request = replace("m4", false);
    request.deadline = owner.now() + 20;
    owner.admit(slot, request).unwrap().unwrap();
    eventually("preparation expired", || {
        state(&owner, slot, "m4") == Some(ReceiptState::Expired)
    })
    .await;
    eventually("candidate discarded", || {
        fake.media()
            .iter()
            .any(|e| matches!(e, Effect::Discard { .. }))
    })
    .await;
    assert!(fake.cuts.lock().unwrap().is_empty());
    stop.cancel();
}

#[tokio::test]
async fn a_stopped_owner_refuses_turns() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    stop.cancel();
    assert_eq!(
        owner.admit(slot, replace("m5", false)),
        Err(RuntimeError::Stale)
    );
}

#[tokio::test]
async fn a_projection_the_session_gate_refuses_is_reported_not_swallowed() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = owner
        .project_attach(key("s3"), c("laptop"), p("alice"), 1, "cnv", 1)
        .unwrap();
    // The phone's credential binding was fenced before the registry
    // projected it: the gate refuses and the caller hears why.
    owner
        .turn(slot, |s| ((), s.fence_connection(&c("phone"))))
        .unwrap();
    assert_eq!(
        owner.project_attach(key("s3"), c("phone"), p("alice"), 1, "cnv", 1),
        Err(super::ProjectError::Refused(MoveError::NotPermitted))
    );
    // The projected participant holds the Store path's permit; the refused
    // device has no attachment and no route.
    let attached = owner
        .read(slot, |s| {
            (
                s.attachment(&c("laptop")).is_some(),
                s.attachment(&c("phone")).is_some(),
            )
        })
        .unwrap();
    assert_eq!(attached, (true, false));
    stop.cancel();
}

#[tokio::test]
async fn a_participant_membership_revoked_is_not_readmitted_by_a_projection() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = owner
        .project_attach(key("s4"), c("laptop"), p("alice"), 3, "cnv", 1)
        .unwrap();
    // The membership owner revokes Alice.
    owner
        .turn(slot, |s| ((), s.permit_for_test(&p("alice"), None)))
        .unwrap();
    // The registry projects another of her devices, at her old epoch or a
    // higher one: refused either way, never re-granted.
    for epoch in [3, 4] {
        assert_eq!(
            owner.project_attach(key("s4"), c("phone"), p("alice"), epoch, "cnv", 1),
            Err(super::ProjectError::Refused(MoveError::NotPermitted))
        );
    }
    let (permit, phone) = owner
        .read(slot, |s| {
            (
                s.permit_of(&p("alice")),
                s.attachment(&c("phone")).is_some(),
            )
        })
        .unwrap();
    assert_eq!((permit, phone), (None, false));
    // A stale Store authorization below what was projected is refused too.
    owner
        .project_attach(key("s4"), c("bob"), p("bob"), 5, "cnv", 1)
        .unwrap();
    assert_eq!(
        owner.project_attach(key("s4"), c("bob-2"), p("bob"), 4, "cnv", 1),
        Err(super::ProjectError::Refused(MoveError::NotPermitted))
    );
    stop.cancel();
}

#[tokio::test]
async fn registry_projection_attaches_replaces_programmes_and_detaches() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = owner
        .project_attach(key("s2"), c("laptop"), p("alice"), 1, "cnv", 1)
        .unwrap();
    assert_eq!(
        owner
            .project_attach(key("s2"), c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap(),
        slot,
        "one owner per Session"
    );
    assert_eq!(
        owner
            .project_attach(key("s2"), c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap(),
        slot,
        "re-projection is not an error"
    );
    let audio = TrackId::new("audio").unwrap();
    owner
        .project_programme(slot, &c("bob"), &[(c("laptop"), audio.clone())])
        .unwrap()
        .unwrap();
    owner
        .project_programme(slot, &c("laptop"), &[(c("bob"), audio.clone())])
        .unwrap()
        .unwrap();
    assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 2);
    owner.project_detach(slot, &c("laptop")).unwrap();
    eventually("ended connection fenced", || {
        fake.media().iter().any(|e| {
            matches!(e, Effect::FenceRoutes { senders, removed, .. }
                if senders == &vec![c("laptop")] && removed.len() == 2)
        })
    })
    .await;
    assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 0);
    stop.cancel();
}

mod shadow {
    use super::super::shadow_replace::ShadowReplace;
    use super::*;
    use connect_session_runtime::MovePhase;

    fn counts(owner: &SessionRuntime) -> (u64, u64, u64, u64) {
        let a = &owner.agreement;
        (
            a.followed.load(Ordering::Relaxed),
            a.not_followed.load(Ordering::Relaxed),
            a.agreed.load(Ordering::Relaxed),
            a.disagreed.load(Ordering::Relaxed),
        )
    }

    fn projected() -> (Arc<SessionRuntime>, SlotRef) {
        projected_with(Arc::new(ShadowCarriers::default()))
    }

    fn projected_with(carriers: Arc<ShadowCarriers>) -> (Arc<SessionRuntime>, SlotRef) {
        let owner = SessionRuntime::start(4, 64, carriers, CancellationToken::new());
        let slot = owner
            .project_attach(key("s"), c("laptop"), p("alice"), 1, "cnv", 1)
            .unwrap();
        owner
            .project_attach(key("s"), c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap();
        let audio = TrackId::new("audio").unwrap();
        owner
            .project_programme(slot, &c("laptop"), &[(c("bob"), audio.clone())])
            .unwrap()
            .unwrap();
        owner
            .project_programme(slot, &c("bob"), &[(c("laptop"), audio)])
            .unwrap()
            .unwrap();
        (owner, slot)
    }

    fn follow(owner: &Arc<SessionRuntime>) -> Arc<ShadowReplace> {
        ShadowReplace::follow(owner, Some("tenant"), "s", "op1", "laptop", "phone").unwrap()
    }

    #[tokio::test]
    async fn a_committed_replacement_is_followed_to_the_same_cut() {
        let carriers = Arc::new(ShadowCarriers::default());
        let (owner, slot) = projected_with(carriers.clone());
        let shadow = follow(&owner);
        // The followed original already has a Store reservation. The
        // ephemeral chart emits preparation directly, with no second intent.
        eventually("candidate prepared without another reservation", || {
            carriers.media.load(Ordering::Relaxed) >= 1
        })
        .await;
        assert_eq!(carriers.durable.load(Ordering::Relaxed), 0);
        assert_eq!(
            owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
            Some(MovePhase::Preparing)
        );
        assert_eq!(
            owner
                .read(slot, |s| s
                    .attachment(&c("phone"))
                    .map(|a| a.participant.clone()))
                .unwrap(),
            Some(p("alice")),
            "the candidate is attached for the incumbent's participant"
        );
        shadow.ready();
        shadow.store_began_commit();
        shadow.settle(true);
        assert_eq!(counts(&owner), (1, 0, 1, 0));
        // The owner mirrors the Store's receiver-overlap drain as an upper bound.
        assert!(matches!(
            owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
            Some(MovePhase::Draining { .. })
        ));
        let view = owner.route_view(slot).unwrap();
        assert!(view.current().fences_send("laptop") && !view.current().fences_receive("laptop"));
        eventually("drain ends", || {
            matches!(
                owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
                Some(MovePhase::Alone { .. })
            )
        })
        .await;
        assert!(view.current().fences_receive("laptop"));
        assert!(owner
            .read(slot, |s| s
                .edges()
                .any(|e| e.source == c("bob") && e.receiver == c("phone")))
            .unwrap());
    }

    #[tokio::test]
    async fn a_store_commit_before_owner_readiness_is_a_disagreement() {
        let (owner, _) = projected();
        let shadow = follow(&owner);
        shadow.store_began_commit();
        assert_eq!(counts(&owner), (1, 0, 0, 1));
    }

    #[tokio::test]
    async fn an_abandoned_replacement_withdraws_an_unpublished_owner_cut() {
        let (owner, slot) = projected();
        drop(follow(&owner));
        assert_eq!(counts(&owner), (1, 0, 1, 0));
        assert_eq!(
            owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
            Some(MovePhase::Cancelled)
        );

        let (owner, slot) = projected();
        let shadow = follow(&owner);
        shadow.ready();
        eventually("owner cut on its own readiness", || {
            matches!(
                owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
                Some(MovePhase::CutInFlight { .. })
            )
        })
        .await;
        drop(shadow);
        // The owner's unapplied cut ends unpublished and the move is
        // withdrawn: no contradiction with the Store's abandonment.
        assert_eq!(counts(&owner), (1, 0, 1, 0));
        assert_eq!(
            owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap(),
            Some(MovePhase::Cancelled)
        );
    }

    #[tokio::test]
    async fn an_unprojected_session_is_counted_and_not_followed() {
        let (owner, _) = projected();
        assert!(
            ShadowReplace::follow(&owner, Some("tenant"), "other", "op1", "laptop", "phone")
                .is_none()
        );
        assert!(
            ShadowReplace::follow(&owner, Some("tenant"), "s", "op2", "absent", "phone").is_none()
        );
        assert_eq!(counts(&owner), (0, 2, 0, 0));
    }

    #[tokio::test]
    async fn a_store_commit_outside_the_decision_point_is_counted() {
        let (owner, _) = projected();
        let shadow = follow(&owner);
        shadow.ready();
        shadow.settle(true);
        assert_eq!(owner.agreement.unhooked.load(Ordering::Relaxed), 1);
        assert_eq!(counts(&owner), (1, 0, 1, 0));
    }

    #[tokio::test]
    async fn the_owner_decision_gates_the_store_commit() {
        use super::super::shadow_replace::Decision;
        let (owner, _) = projected();
        let shadow = follow(&owner);
        assert_eq!(shadow.decide(), Decision::NotYet, "no readiness yet");
        shadow.ready();
        assert_eq!(shadow.decide(), Decision::Cut);
        assert_eq!(
            shadow.decide(),
            Decision::Cut,
            "a repeated turn keeps the same cut"
        );

        let (owner, slot) = projected();
        let shadow = follow(&owner);
        // The candidate's connection ended while it prepared: the move is
        // revoked and a later readiness report cannot revive it.
        owner.project_detach(slot, &c("phone")).unwrap();
        shadow.ready();
        assert!(matches!(shadow.decide(), Decision::Refused(_)));
    }
}

/// RT-8 first slice: status from the owner's receipt index beside the Store.
mod status {
    use super::super::shadow_replace::ShadowReplace;
    use super::super::shadow_status::{relation, Relation};
    use super::*;
    use connect_protocol::transitions::OperationState as S;
    use connect_session_runtime::ReceiptState as R;

    #[test]
    fn the_relation_allows_settlement_lag_and_rejects_another_outcome() {
        let published = R::Published {
            route_generation: 1,
        };
        assert_eq!(relation(S::Preparing, &R::Preparing), Relation::Agree);
        assert_eq!(relation(S::Committing, &R::Publishing), Relation::Agree);
        assert_eq!(relation(S::Completed, &published), Relation::Agree);
        assert_eq!(relation(S::Cancelled, &R::Cancelled), Relation::Agree);
        assert_eq!(relation(S::Completed, &R::Publishing), Relation::Behind);
        assert_eq!(relation(S::Committing, &R::Preparing), Relation::Behind);
        assert_eq!(relation(S::Committing, &published), Relation::Ahead);
        assert_eq!(relation(S::Completed, &R::Cancelled), Relation::Contradict);
        assert_eq!(relation(S::Failed, &published), Relation::Contradict);
        assert_eq!(relation(S::Preparing, &published), Relation::Contradict);
    }

    #[tokio::test]
    async fn a_shadow_replace_on_a_revoked_participants_leftover_attachment_grants_nothing() {
        let owner = SessionRuntime::start(
            4,
            64,
            Arc::new(ShadowCarriers::default()),
            CancellationToken::new(),
        );
        let slot = owner
            .project_attach(key("s"), c("laptop"), p("alice"), 1, "cnv", 1)
            .unwrap();
        owner
            .project_attach(key("s"), c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap();
        owner
            .turn(slot, |s| ((), s.permit_for_test(&p("alice"), None)))
            .unwrap();
        // The laptop attachment is still known, but Alice is revoked: the
        // replace is not followed and the phone gets no attachment.
        assert!(
            ShadowReplace::follow(&owner, Some("tenant"), "s", "op9", "laptop", "phone").is_none()
        );
        let (permit, phone) = owner
            .read(slot, |s| {
                (
                    s.permit_of(&p("alice")),
                    s.attachment(&c("phone")).is_some(),
                )
            })
            .unwrap();
        assert_eq!((permit, phone), (None, false));
    }

    #[tokio::test]
    async fn status_of_a_followed_replacement_is_answered_by_the_owner_without_sql() {
        let owner = SessionRuntime::start(
            4,
            64,
            Arc::new(ShadowCarriers::default()),
            CancellationToken::new(),
        );
        let slot = owner
            .project_attach(key("s"), c("laptop"), p("alice"), 1, "cnv", 1)
            .unwrap();
        owner
            .project_attach(key("s"), c("bob"), p("bob"), 1, "cnv", 1)
            .unwrap();
        // Not followed: no comparison is counted.
        owner.shadow_status("other", S::Preparing);
        assert_eq!(owner.status.summary(), [0; 5]);
        let shadow =
            ShadowReplace::follow(&owner, Some("tenant"), "s", "op1", "laptop", "phone").unwrap();
        owner.shadow_status("op1", S::Accepted);
        eventually("owner preparing", || {
            owner.read(slot, |s| s.phase(&o("op1")).cloned()).unwrap()
                == Some(connect_session_runtime::MovePhase::Preparing)
        })
        .await;
        shadow.ready();
        assert_eq!(shadow.decide(), super::super::shadow_replace::Decision::Cut);
        shadow.store_began_commit();
        owner.shadow_status("op1", S::Committing);
        shadow.settle(true);
        owner.shadow_status("op1", S::Completed);
        assert_eq!(owner.status.summary(), [3, 0, 0, 0, 0]);
        // A contradicting Store answer is counted, never hidden.
        owner.shadow_status("op1", S::Failed);
        assert_eq!(owner.status.summary(), [3, 0, 0, 1, 0]);
        // Closing the Session drops the receipt; the read is counted missing.
        owner.runtime.close(slot).unwrap();
        owner.shadow_status("op1", S::Completed);
        assert_eq!(owner.status.summary()[4], 1);
    }
}

/// RT-7 first slice: the owner follows a Store-reserved handoff.
mod transfer {
    use super::super::shadow_replace::{Decision, ShadowReplace};
    use super::*;
    use connect_session_runtime::{Disposition, MovePhase, RoleScope};

    fn session() -> (Arc<SessionRuntime>, SlotRef) {
        let owner = SessionRuntime::start(
            4,
            64,
            Arc::new(ShadowCarriers::default()),
            CancellationToken::new(),
        );
        let slot = owner
            .project_attach(key("s"), c("agent"), p("alice"), 1, "cnv", 1)
            .unwrap();
        owner
            .project_attach(key("s"), c("caller"), p("carol"), 1, "cnv", 1)
            .unwrap();
        owner
            .project_attach(key("s"), c("expert"), p("erin"), 1, "cnv", 1)
            .unwrap();
        let audio = TrackId::new("audio").unwrap();
        owner
            .project_programme(slot, &c("agent"), &[(c("caller"), audio.clone())])
            .unwrap()
            .unwrap();
        owner
            .project_programme(slot, &c("caller"), &[(c("agent"), audio)])
            .unwrap()
            .unwrap();
        (owner, slot)
    }

    async fn handoff(disposition: Disposition) -> (Arc<SessionRuntime>, SlotRef) {
        let (owner, slot) = session();
        let shadow = ShadowReplace::follow_transfer(
            &owner,
            Some("tenant"),
            "s",
            "h1",
            "agent",
            "expert",
            disposition,
            RoleScope::Conversation {
                default_revision: 0,
            },
        )
        .expect("followed");
        eventually("owner preparing", || {
            owner.read(slot, |s| s.phase(&o("h1")).cloned()).unwrap() == Some(MovePhase::Preparing)
        })
        .await;
        // The incoming connection is live: readiness was observed at follow.
        eventually("owner cuts", || shadow.decide() == Decision::Cut).await;
        shadow.store_began_commit();
        shadow.settle(true);
        assert_eq!(owner.agreement.disagreed.load(Ordering::Relaxed), 0);
        assert!(owner.agreement.agreed.load(Ordering::Relaxed) >= 1);
        (owner, slot)
    }

    #[tokio::test]
    async fn only_the_published_record_and_its_client_operation_can_consume_the_revision() {
        let (owner, _) = session();
        let shadow = ShadowReplace::follow_transfer(
            &owner,
            Some("tenant"),
            "s",
            "durable-record",
            "agent",
            "expert",
            Disposition::Observe,
            RoleScope::Session,
        )
        .unwrap();
        assert_eq!(shadow.decide(), Decision::Cut);
        shadow.store_began_commit();
        shadow.settle(true);
        let held = shadow.hold_for_record("client-id");
        {
            let reservations = owner.handoff_reservations.lock().unwrap();
            assert!(!reservations.contains_key("client-id"));
            let reservation = &reservations["durable-record"];
            assert!(reservation.for_command("other", "client-id").is_none());
            assert!(reservation.for_command("durable-record", "other").is_none());
            let exact = reservation
                .for_command("durable-record", "client-id")
                .unwrap();
            assert_eq!(exact.original, o("durable-record"));
        }
        held.committed();
        assert!(owner.handoff_reservations.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_observed_handoff_fences_the_old_speaker_and_keeps_it_receiving() {
        let (owner, slot) = handoff(Disposition::Observe).await;
        let table = owner.route_view(slot).unwrap().current();
        assert!(table.fences_send("agent") && !table.fences_receive("agent"));
        assert!(!table.fences_send("expert"));
        assert!(owner
            .read(slot, |s| s
                .edges()
                .any(|e| e.source == c("expert") && e.receiver == c("caller")))
            .unwrap());
    }

    #[tokio::test]
    async fn a_leave_handoff_fences_the_old_speaker_entirely() {
        let (owner, slot) = handoff(Disposition::Leave).await;
        let table = owner.route_view(slot).unwrap().current();
        assert!(table.fences_send("agent") && table.fences_receive("agent"));
    }

    #[tokio::test]
    async fn an_incoming_connection_the_owner_does_not_know_is_not_followed() {
        let (owner, _) = session();
        assert!(ShadowReplace::follow_transfer(
            &owner,
            Some("tenant"),
            "s",
            "h2",
            "agent",
            "ghost",
            Disposition::Observe,
            RoleScope::Session,
        )
        .is_none());
        assert_eq!(owner.agreement.not_followed.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn an_uncertain_handoff_keeps_the_owner_cut_uncertain() {
        let (owner, slot) = session();
        let shadow = ShadowReplace::follow_transfer(
            &owner,
            Some("tenant"),
            "s",
            "h3",
            "agent",
            "expert",
            Disposition::Observe,
            RoleScope::Session,
        )
        .unwrap();
        eventually("owner cuts", || shadow.decide() == Decision::Cut).await;
        shadow.store_began_commit();
        shadow.settle_uncertain();
        drop(shadow);
        let phase = owner.read(slot, |s| s.phase(&o("h3")).cloned()).unwrap();
        assert!(
            matches!(phase, Some(MovePhase::Uncertain { .. })),
            "dropping after an uncertain outcome must not withdraw it: {phase:?}"
        );
    }
}

#[tokio::test]
async fn the_attachment_projection_carries_the_identity_until_detach() {
    let fake = Arc::new(Fake::default());
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = owner
        .project_attach(key("s5"), c("laptop"), p("alice"), 1, "cnv", 1)
        .unwrap();
    owner.project_owner(c("laptop"), "conn-laptop", "idn-alice", slot, "cnv");
    // A switched command reads the identity from memory, not the Store.
    assert_eq!(owner.owner_of(&c("laptop")).as_deref(), Some("idn-alice"));
    assert_eq!(owner.owner_of(&c("phone")), None);
    let attached = owner.attached("conn-laptop").unwrap();
    assert_eq!(attached.runtime, c("laptop"));
    assert_eq!(attached.slot, slot);
    assert!(owner.attached("conn-phone").is_none());
    owner.project_detach(slot, &c("laptop")).unwrap();
    assert_eq!(
        owner.owner_of(&c("laptop")),
        None,
        "gone with the attachment"
    );
    assert!(owner.attached("conn-laptop").is_none(), "public ID too");
    stop.cancel();
}

#[tokio::test(start_paused = true)]
async fn an_earlier_deadline_interrupts_a_sleep_and_stale_timers_cannot_expire_a_reused_slot() {
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), CancellationToken::new());
    let old = two_party(&owner);
    let mut slow = replace("slow", false);
    slow.deadline = 2_000;
    owner.admit(old, slow).unwrap().unwrap();
    tokio::task::yield_now().await;
    owner.close(old).unwrap();
    let slot = two_party(&owner);
    let mut urgent = replace("urgent", false);
    urgent.deadline = 17;
    owner.admit(slot, urgent).unwrap().unwrap();
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(16)).await;
    tokio::task::yield_now().await;
    assert_ne!(state(&owner, slot, "urgent"), Some(ReceiptState::Expired));
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(state(&owner, slot, "urgent"), Some(ReceiptState::Expired));
    assert_eq!(owner.runtime.stats().deadlines_fired, 1);
    tokio::time::advance(Duration::from_secs(10)).await;
    tokio::task::yield_now().await;
    assert_eq!(owner.runtime.stats().deadlines_fired, 1);
    assert!(
        owner
            .shutdown_until(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
    );
}

mod attachments;

mod terminal;

#[tokio::test]
async fn only_the_matching_parked_reservation_can_consume_a_duplicate_wake() {
    let fake = Arc::new(Fake::default());
    fake.record_intent.lock().unwrap().extend([
        DurableOutcome::Unknown,
        DurableOutcome::Committed,
        DurableOutcome::Refused,
    ]);
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    owner.admit(slot, replace("held", true)).unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(5), fake.writer_entered.notified())
        .await
        .expect("writer entered");
    let other = two_party_in(&owner, "first-marker");
    owner.wake_reservation(slot, &o("unrelated"));
    owner.wake_reservation(other, &o("held"));
    owner
        .admit(other, replace("marker", true))
        .unwrap()
        .unwrap();
    eventually("unrelated work passed the parked job", || {
        fake.durable()
            .iter()
            .any(|e| matches!(e, Effect::RecordIntent {original, ..} if *original == o("marker")))
    })
    .await;
    assert_eq!(fake.durable().len(), 2);
    owner.wake_reservation(slot, &o("held"));
    owner.wake_reservation(slot, &o("held"));
    let barrier = two_party_in(&owner, "second-marker");
    owner
        .admit(barrier, replace("barrier", true))
        .unwrap()
        .unwrap();
    eventually("queued barrier proves both hints consumed", || {
        fake.durable()
            .iter()
            .any(|e| matches!(e, Effect::RecordIntent {original, ..} if *original == o("barrier")))
    })
    .await;
    assert_eq!(
        fake.durable()
            .iter()
            .filter(|e| matches!(e, Effect::RecordIntent {original, ..} if *original == o("held")))
            .count(),
        2
    );
    assert_eq!(
        state(&owner, slot, "held"),
        Some(ReceiptState::Refused("reservation"))
    );
    stop.cancel();
}

#[tokio::test]
async fn cancellation_wakes_one_parked_intent_before_settling_without_other_commits() {
    let fake = Arc::new(Fake::default());
    fake.record_intent
        .lock()
        .unwrap()
        .extend([DurableOutcome::Unknown, DurableOutcome::Committed]);
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    owner
        .admit(slot, replace("pending", true))
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), fake.writer_entered.notified())
        .await
        .expect("writer entered");
    owner.cancel(slot, &o("pending")).unwrap().unwrap();
    // ORCH-REPLACE/late-reservation also releases the exact original.
    // The queued release must follow the retained settlement.
    eventually("one confirmation before the cancelled receipt and release", || {
        matches!(fake.durable().as_slice(),
            [Effect::RecordIntent { original: first, .. },
             Effect::RecordIntent { original: same, .. },
             Effect::Settle { original: settled, state: ReceiptState::Cancelled },
             Effect::ReleaseReservation { original: released }]
                if *first == o("pending") && first == same && same == settled && settled == released)
    })
    .await;
    assert!(fake.prepare_generation().is_none());
    stop.cancel();
}

#[tokio::test]
async fn repeated_authorized_retries_queue_one_wake_while_the_writer_is_held() {
    let fake = Arc::new(Fake::default());
    fake.hold();
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(4, 64, fake.clone(), stop.clone());
    let slot = two_party(&owner);
    owner.admit(slot, replace("held", true)).unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(5), fake.writer_entered.notified())
        .await
        .expect("writer entered");
    for _ in 0..1000 {
        owner.wake_reservation(slot, &o("held"));
    }
    let queued = owner.lanes.depths.waking.lock().unwrap().len();
    fake.unhold();
    assert_eq!(queued, 1);
    eventually("stale wake discarded", || {
        owner.lanes.depths.waking.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(fake.durable().len(), 1);
    stop.cancel();
}
