//! A private consultation that ends before it was private, by a cancel or by
//! its own deadline. The consulted person's leg goes with it, a late answer
//! brings nothing back, and the same people can start another one at once.
use super::*;
use replace_support::Call;

/// How long the server may take to close the leg.
const CLOSED: Duration = Duration::from_secs(15);
/// Longer than the eight seconds that the request is given.
const DEADLINE: Duration = Duration::from_secs(12);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Out {
    Cancelled,
    /// The consulted person never answers.
    Expired,
}

/// The Session's own view: the chart name of the state, or `None` when over.
pub(super) fn live(call: &Call, record: &str) -> Option<&'static str> {
    let service = &call.f.server.service;
    let state = service.live_consultation_for_test(replace_support::SESSION, record);
    state.unwrap().map(|(state, _)| state)
}

async fn gone(what: &str, within: Duration, still: impl Fn() -> bool) {
    let until = Instant::now() + within;
    while still() {
        assert!(Instant::now() < until, "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn ends_before_it_is_private(out: Out) {
    let mut call = replace_support::call().await;
    let (mut desk, mut candidate) = Desk::new(&mut call).await;
    let epoch = Instant::now() + Duration::from_millis(20);
    let at_caller = listen(&call.retained);
    let at_agent = listen(&call.old);
    let at_consulted = listen(&candidate);
    let (caller, agent) = (AtomicU8::new(CALLER), AtomicU8::new(PUBLIC));
    let story = async {
        heard_at_least(&at_caller, PUBLIC, 25, SOON, "the agent before it").await;
        let endpoints = || {
            let service = &call.f.server.service;
            service.private_audio_endpoints_for_test().unwrap()
        };
        let before = endpoints();
        if out == Out::Expired {
            desk.limit(&call, "consult-out", 8).await;
        }
        let offered = desk
            .offer(&call, &mut candidate, "consult-out", "consulted-out")
            .await;
        assert_eq!(live(&call, &offered.record), Some("preparing"));
        let ended = match out {
            Out::Cancelled => {
                desk.cancel(&call, "consult-out").await;
                "cancelled"
            }
            Out::Expired => {
                gone("the deadline did not end it", DEADLINE, || {
                    live(&call, &offered.record).is_some()
                })
                .await;
                "failed"
            }
        };
        desk.ended(&call, "consult-out", ended).await;
        gone("the Session still holds it", CLOSED, || {
            live(&call, &offered.record).is_some()
        })
        .await;
        gone("the leg is still open", CLOSED, || endpoints() > before).await;

        if out == Out::Expired {
            // The device was still waiting for the end of its own offer.
            let told = replace_support::control(&mut candidate).await.unwrap();
            assert_eq!(told.kind(), "error", "{:?}", told.original());
        }
        // The consulted person's device answers late. It is refused, and
        // nothing changes for anybody.
        offered.answer(&mut candidate).await.unwrap();
        let refused = replace_support::control(&mut candidate).await.unwrap();
        assert_eq!(refused.kind(), "error", "{:?}", refused.original());
        agent.store(AGAIN, Ordering::Release);
        let from = Instant::now();
        heard_at_least(&at_caller, AGAIN, 50, SOON, "the agent afterwards").await;
        heard_after(&at_agent, CALLER, from, "the caller afterwards").await;
        silent(&at_consulted, &[PUBLIC, AGAIN, CALLER], "never consulted");

        let leg = desk
            .consult(&call, &mut candidate, "consult-next", "consulted-next")
            .await;
        speaking((&candidate, leg.handle, CONSULTED), epoch, async {
            desk.settled(&call, "consult-next").await;
            agent.store(PRIVATE, Ordering::Release);
            heard_at_least(&at_consulted, PRIVATE, 50, SOON, "the agent in private").await;
        })
        .await;
        silent(&at_caller, &[PRIVATE, CONSULTED], "private audio leaked");
    };
    tokio::select! {
        () = story => {}
        () = speaker(&call.retained, call.retained_handle, &caller, epoch) => unreachable!(),
        () = speaker(&call.old, call.old_handle, &agent, epoch) => unreachable!(),
    }
    let _ = candidate.shutdown().await;
    let _ = call.old.shutdown().await;
    let _ = call.retained.shutdown().await;
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_consultation_closes_its_leg_and_the_next_one_works() {
    ends_before_it_is_private(Out::Cancelled).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consultation_nobody_answers_ends_by_its_deadline_and_the_next_one_works() {
    ends_before_it_is_private(Out::Expired).await;
}
