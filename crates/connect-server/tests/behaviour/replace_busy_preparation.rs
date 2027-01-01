//! Something else holds what a move needs while its new device is set up.
use super::*;
use std::any::Any;
use tokio::sync::oneshot;

const HELD: Duration = Duration::from_millis(400);

#[derive(Clone, Copy, Debug)]
enum Busy {
    /// The Store's own connection is in an exclusive transaction.
    Store,
    /// Another writer stands in the database file.
    Writer,
    /// A change of the person who stays is under way.
    Member,
}

/// Hold it now, and for `HELD` from now on. The step that follows meets it.
async fn hold(host: &Host, busy: Busy) -> tokio::task::JoinHandle<()> {
    let (holds, begun) = oneshot::channel();
    let store = host.server().store.clone();
    let held = match busy {
        Busy::Store => tokio::task::spawn_blocking(move || {
            store
                .with_exclusive_sql_held_for_test(|| {
                    holds.send(()).unwrap();
                    std::thread::sleep(HELD);
                })
                .unwrap();
        }),
        Busy::Writer => tokio::task::spawn_blocking(move || {
            let database = rusqlite::Connection::open(store.path()).unwrap();
            database.busy_timeout(Duration::from_secs(2)).unwrap();
            database.execute_batch("BEGIN IMMEDIATE").unwrap();
            holds.send(()).unwrap();
            std::thread::sleep(HELD);
            database.execute_batch("ROLLBACK").unwrap();
        }),
        Busy::Member => {
            let service = &host.server().service;
            let asked = Instant::now();
            // The step before may still have it for a moment.
            let held: Box<dyn Any + Send> = loop {
                match service.hold_media_transition_for_test(SESSION, REMOTE) {
                    Err(error)
                        if error.code == "authority-busy"
                            && asked.elapsed() < Duration::from_secs(5) =>
                    {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    held => break Box::new(held.unwrap()),
                }
            };
            holds.send(()).unwrap();
            tokio::spawn(async move {
                tokio::time::sleep(HELD).await;
                drop(held);
            })
        }
    };
    begun.await.unwrap();
    held
}

/// One move. Its new device gets its place, starts its sound and says that it
/// is ready, each time while something holds what the step may need. The
/// listener hears the speaker through all of it, and the move is completed.
async fn nobody_notices(busy: Busy, old_listens: bool) {
    let host = Host::start("EdDSA").await;
    let mut call = establish_call(&host).await;
    let (reader, _) = host.device(&host.owner.identity_id, "replace-reader", &[]);
    let new = device(&host, "replace-new", &["stream.subscribe"]);
    let revision = topology_revision(&reader, &call.cid).await;
    let command = replace_command("busy-set-up", &call.cid, revision, &new.endpoint);
    let mut controller = Controller::open(&host, REPLACE_OPS).await;
    let mut target = Target::open(&new.config).await;
    assert!(hears(&mut call.remote, &mut call.old).await);
    assert!(hears(&mut call.old, &mut call.remote).await);
    let (speaker, listener) = if old_listens {
        (&mut call.remote, &mut call.old)
    } else {
        (&mut call.old, &mut call.remote)
    };
    let (took, heard) = while_talking(speaker, listener, async {
        controller.http.transition(command.clone()).await.unwrap();
        let prepared = wait_preparing(&mut controller, &command).await;
        let mut took = Vec::new();
        let held = hold(&host, busy).await;
        let asked = Instant::now();
        target
            .allocate_when_prepared(&mut controller, &command, &prepared)
            .await;
        took.push(asked.elapsed());
        held.await.unwrap();

        let held = hold(&host, busy).await;
        let asked = Instant::now();
        target.begin_media(&command, &prepared).await;
        took.push(asked.elapsed());
        held.await.unwrap();

        let held = hold(&host, busy).await;
        let asked = Instant::now();
        target.decode_private_audio().await;
        took.push(asked.elapsed());
        held.await.unwrap();
        took
    })
    .await;
    eprintln!("CONTRACT-OBSERVATION {busy:?} held for {HELD:?}: the steps took {took:?}");
    let case = format!("{busy:?}, old device listens: {old_listens}");
    assert!(heard.heard >= 50, "{case}: heard {}", heard.heard);
    assert!(
        heard.max_gap <= MAX_PRE_CUT_GAP,
        "{case}: the sound stopped for {:?}",
        heard.max_gap
    );

    // The word that the device is ready meets it as well.
    let (speaker, listener) = (&mut call.remote, &mut call.old);
    let (done, _) = while_talking(speaker, listener, async {
        let held = hold(&host, busy).await;
        let asked = Instant::now();
        loop {
            match target.confirm_ready().await {
                Err(connect_client::ClientError::Application(error))
                    if matches!(error.code.as_str(), "not-ready" | "authority-busy")
                        && asked.elapsed() < Duration::from_secs(5) =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                ready => {
                    ready.unwrap();
                    break;
                }
            }
        }
        eprintln!(
            "CONTRACT-OBSERVATION {busy:?} held for {HELD:?}: the ready word took {:?}",
            asked.elapsed()
        );
        held.await.unwrap();
        wait_terminal(&mut controller, &command).await
    })
    .await;
    assert_eq!(state_of(&done), "completed", "{case}: {:?}", done.problem);
    let mut moved = target.party();
    talking(&mut call.remote, &mut moved, "after the move").await;
    for party in [moved, call.old, call.remote] {
        let _ = party.client.shutdown().await;
    }
    host.finish().await;
}

/// The Store, the database file or the other person's own part of the call is
/// busy at every step of setting up the new device. Neither of the two people
/// loses sound, and the move is done when it is free.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_database_or_lock_at_any_step_of_the_set_up_interrupts_nobody() {
    for busy in [Busy::Store, Busy::Writer, Busy::Member] {
        for old_listens in [true, false] {
            nobody_notices(busy, old_listens).await;
        }
    }
}
