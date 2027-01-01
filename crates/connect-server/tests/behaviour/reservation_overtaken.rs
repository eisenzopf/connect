//! A change is saved, and the live Session is still to hear of it. The database
//! is free in that moment, but the locks of the change are not. Each test holds
//! the server exactly there and shows that another command of these people waits
//! or is refused. ORCH-CONSULT/withdrawn-reserving and
//! ORCH-CONSULT/cancel-reserving would need a second command in that moment, so
//! no client reaches them.
use super::{
    private_support::{self, heard_at_least, listen, of, request, Desk},
    replace_support::{self, Call, SESSION},
    reservation_order::cancel,
    Duration, Instant,
};
use connect_client::{canonical::CanonicalHttpClient, session_control::Action};
use serde_json::json;
use std::sync::atomic::AtomicU8;
use tokio::sync::mpsc::{error::TryRecvError, Receiver};

const SOON: Duration = Duration::from_secs(5);
/// Far longer than a command takes when nobody is in its way.
const HELD: Duration = Duration::from_millis(750);
const NAME: &str = "consult-after-saved-demotion";
const DEMOTION: &str = "consultant-only-listens";
const AGENT: u8 = 0x21;
const CALLER: u8 = 0x32;

async fn next_row(events: &mut Receiver<(String, &'static str)>, record: &str, expected: &str) {
    let (original, row) = tokio::time::timeout(SOON, events.recv())
        .await
        .unwrap_or_else(|_| panic!("missing {expected} for {record}"))
        .expect("consultation events closed");
    assert_eq!((original.as_str(), row), (record, expected));
}

/// The owner changes somebody's role in the call over the public interface.
async fn role(
    owner: &mut CanonicalHttpClient,
    cid: &str,
    operation: &str,
    revision: u64,
    person: &str,
    role: &str,
) {
    let action = Action::Role {
        participant_id: person.into(),
        role: role.into(),
    };
    owner
        .session_command(request(cid, operation, revision, action))
        .await
        .unwrap();
}

async fn role_of(desk: &mut Desk, call: &Call, person: &str) -> String {
    use connect_client::events::SnapshotItem;
    let page = desk
        .controller
        .conversation_snapshot(
            &call.cid,
            serde_json::from_value(json!({"limit":100})).unwrap(),
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.items
        .into_iter()
        .find_map(|item| match serde_json::from_value(item).unwrap() {
            SnapshotItem::SessionParticipant(p)
                if p.session_id == SESSION && p.participant_id == person =>
            {
                Some(p.role)
            }
            _ => None,
        })
        .expect("the person is in the call")
}

/// The consultant may only listen from now on. That is saved, and the Session
/// does not know it yet. `gone`: the owner's request is given up meanwhile.
async fn consults_after_a_saved_demotion(call: &Call, desk: &mut Desk, gone: bool) {
    let service = &call.f.server.service;
    let mut events = service
        .switch_faults_for_test()
        .unwrap()
        .watch_consultations();
    let mut scope = connect_store::Scope::collaboration(vec!["*".into()]);
    scope.operations.push("session.update".into());
    let key = call
        .f
        .server
        .store
        .issue(
            &call.f.client.identity_id,
            scope,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap();
    let mut owner = replace_support::http_as(&call.f, &key.token).await;
    let target = desk.target.clone();
    let before = role_of(desk, call, &target).await;
    assert_ne!(before, "observer");
    // Built first: the consultation is asked for on what everybody can see.
    let consult = desk.request(call, NAME).await;
    let revision = replace_support::topology_revision(call).await;

    let (committed, publish) = service.hold_saved_change_for_test(DEMOTION).unwrap();
    let (cid, person) = (call.cid.clone(), target.clone());
    let demotion = tokio::spawn(async move {
        role(&mut owner, &cid, DEMOTION, revision, &person, "observer").await;
    });
    tokio::time::timeout(SOON, committed)
        .await
        .expect("the role change was not saved")
        .unwrap();
    if gone {
        demotion.abort();
        assert!(demotion.await.unwrap_err().is_cancelled());
        // Long enough for the server to see that the connection is gone.
        tokio::time::sleep(HELD).await;
    } else {
        assert!(!demotion.is_finished());
        // It goes on by itself. Its effect is awaited below.
        drop(demotion);
    }

    // The ordinary command. Nothing is bypassed.
    let asked = desk.controller.transition(consult);
    let refused = tokio::time::timeout(SOON, asked)
        .await
        .expect("the consultation got no answer")
        .expect_err("a consultation was accepted on a right that is gone");
    println!("consultation beside the saved role change: {refused:?}");
    assert!(format!("{refused:?}").contains("busy"), "{refused:?}");
    assert_eq!(events.try_recv(), Err(TryRecvError::Empty));

    publish.send(()).unwrap();
    let told = Instant::now();
    while role_of(desk, call, &target).await != "observer" {
        assert!(told.elapsed() < SOON, "the role change was lost");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(events.try_recv(), Err(TryRecvError::Empty));

    // Nothing stays reserved. With the right given back, the same people can
    // consult.
    let revision = replace_support::topology_revision(call).await;
    let mut owner = replace_support::http_as(&call.f, &key.token).await;
    let cid = call.cid.clone();
    let name = "consultant-may-speak";
    role(&mut owner, &cid, name, revision, &target, &before).await;
    consults_again(call, desk, &mut events).await;
}

/// Nothing stayed reserved: the same people can consult.
async fn consults_again(
    call: &Call,
    desk: &mut Desk,
    events: &mut Receiver<(String, &'static str)>,
) {
    let again = desk.request(call, "consult-again").await;
    let again = desk.controller.transition(again).await.unwrap();
    let again = again.record_id.unwrap().as_str().to_owned();
    next_row(events, &again, "ORCH-CONSULT/session.consult-durable").await;
    next_row(events, &again, "ORCH-CONSULT/consult.reserved").await;
    desk.cancel(call, "consult-again").await;
    desk.ended(call, "consult-again", "cancelled").await;
}

/// Run `story` while the agent and the caller talk. Their call goes on without
/// a hold, and the consultant hears nothing.
async fn beside_a_public_call(story: impl AsyncFnOnce(&Call, &mut Desk)) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut call = replace_support::call().await;
    let (mut desk, candidate) = Desk::new(&mut call).await;
    let (agent, caller) = (listen(&call.old), listen(&call.retained));
    let consultant = listen(&candidate);
    let marks = (AtomicU8::new(AGENT), AtomicU8::new(CALLER));
    let speaking = async {
        tokio::join!(
            private_support::speaker(&call.old, call.old_handle, &marks.0, call.audio_epoch),
            private_support::speaker(
                &call.retained,
                call.retained_handle,
                &marks.1,
                call.audio_epoch
            ),
        );
    };
    let told = async {
        heard_at_least(&caller, AGENT, 10, SOON, "the agent before").await;
        heard_at_least(&agent, CALLER, 10, SOON, "the caller before").await;
        let from = Instant::now();
        story(&call, &mut desk).await;
        let until = Instant::now();
        // The public call goes on, and nobody was put on hold.
        for (heard, mark, who) in [(&caller, AGENT, "agent"), (&agent, CALLER, "caller")] {
            let gap = private_support::longest_gap(&of(heard, mark), from, until);
            println!("longest silence of the {who}: {gap:?}");
            assert!(gap < Duration::from_millis(500), "{who}: {gap:?}");
        }
        assert!(
            consultant.lock().unwrap().is_empty(),
            "the consultant heard sound"
        );
    };
    tokio::select! {
        () = speaking => unreachable!(),
        () = told => {}
    }
    candidate.shutdown().await.unwrap();
    call.old.shutdown().await.unwrap();
    call.retained.shutdown().await.unwrap();
    call.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_consultation_starts_before_the_session_hears_of_a_lost_right() {
    beside_a_public_call(async |call, desk| {
        consults_after_a_saved_demotion(call, desk, false).await;
    })
    .await;
}

/// Whoever asked for the change need not wait for it to protect it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_right_keeps_its_locks_when_its_client_is_gone() {
    beside_a_public_call(async |call, desk| {
        consults_after_a_saved_demotion(call, desk, true).await;
    })
    .await;
}

/// The consultation is saved. Before the Session hears so, the agent cancels.
/// The cancel takes its turn after that and ends a prepared consultation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_waits_until_the_session_hears_of_the_saved_consultation() {
    beside_a_public_call(async |call, desk| {
        let service = &call.f.server.service;
        let mut events = service
            .switch_faults_for_test()
            .unwrap()
            .watch_consultations();
        let mut other = replace_support::http_as(&call.f, &Desk::own_key(call).token).await;
        let consult = desk
            .request(call, NAME)
            .await
            .with_expiry(chrono::Utc::now().timestamp() + 30);
        let (store, key) = (call.f.server.store.clone(), desk.key.clone());
        let (saved, receiver) = tokio::sync::oneshot::channel();
        let (tell, wait) = std::sync::mpsc::channel::<()>();
        let admission = tokio::task::spawn_blocking(move || {
            store.admit_consultation_untold_for_test(&key, consult, move |record| {
                let _ = saved.send(record.to_owned());
                let _ = wait.recv();
            })
        });
        let record = tokio::time::timeout(SOON, receiver).await.unwrap().unwrap();
        let phase = || {
            service
                .live_consultation_for_test(SESSION, &record)
                .unwrap()
                .map(|(state, _)| state)
        };
        next_row(&mut events, &record, "ORCH-CONSULT/session.consult-durable").await;
        assert_eq!(phase(), Some("reserving"));

        // The ordinary signed command. Nothing is bypassed.
        let mut cancel =
            tokio::spawn(async move { cancel(&mut other, NAME, "cancel-before-told").await });
        if let Ok(early) = tokio::time::timeout(HELD, &mut cancel).await {
            panic!("answered before the Session heard of the consultation: {early:?}");
        }
        assert_eq!(phase(), Some("reserving"));
        assert_eq!(events.try_recv(), Err(TryRecvError::Empty));

        tell.send(()).unwrap();
        let answer = tokio::time::timeout(SOON, admission)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(answer.unwrap().record_id, record);
        tokio::time::timeout(SOON, cancel)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        next_row(&mut events, &record, "ORCH-CONSULT/consult.reserved").await;
        next_row(&mut events, &record, "ORCH-CONSULT/cancel-preparing").await;
        assert_eq!(
            desk.ended(call, NAME, "cancelled").await["record_id"],
            record
        );
        assert_eq!(phase(), None);
        assert_eq!(events.try_recv(), Err(TryRecvError::Empty));
        consults_again(call, desk, &mut events).await;
    })
    .await;
}
