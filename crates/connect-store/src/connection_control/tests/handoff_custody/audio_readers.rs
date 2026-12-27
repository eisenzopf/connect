//! A handoff's writers only try their locks, and their caller waits to be
//! told about a release. Audio renews its reads all the time, so a refused
//! try must leave audio asked to let go until the next try has ended. Else a
//! second reader takes the lock before the first lets go, and the handoff
//! waits for a moment when nobody reads.
use super::*;
use crate::media_authorization::{Handle, Prepared, SnapshotFacts};
use crate::{AuthorityMode, AuthorityScope, AuthorityWait};
use std::time::{Duration, Instant};

const SOON: Duration = Duration::from_secs(1);

struct Heard;
impl SnapshotFacts for Heard {
    fn current(&self) -> bool {
        true
    }
}

/// An audio read of the conversation. It keeps its lock until it is renewed.
fn audio(f: &Fixture) -> Handle<Heard> {
    let locks = f.store.authority.clone();
    let scope = AuthorityScope::conversation(&f.cid, AuthorityMode::Read).unwrap();
    f.store
        .media_authorization
        .register_with_hints(&[scope.clone()], move || {
            let guards = locks.try_acquire(std::slice::from_ref(&scope))?;
            Prepared::new(
                Arc::new(Heard),
                guards,
                Instant::now() + Duration::from_secs(5),
            )
        })
        .unwrap()
}
#[track_caller]
fn busy<T>(result: Result<T>) {
    assert_eq!(
        result.err().map(|e| e.code).as_deref(),
        Some("authority-busy")
    );
}
/// Audio may read: its next renewal comes into use. The watcher may be
/// renewing the same read at this moment, so ask again for a short while.
#[track_caller]
fn reads(f: &Fixture, handle: &Handle<Heard>) {
    // Generous: a loaded machine gives this loop only a few turns a second.
    let until = Instant::now() + 5 * SOON;
    while f
        .store
        .media_authorization
        .try_prepare_current(handle)
        .is_err()
    {
        assert!(Instant::now() < until, "audio is still kept out");
        std::thread::sleep(Duration::from_millis(5));
    }
}
/// Audio stays asked to let go: no renewal comes into use, however often
/// it tries.
#[track_caller]
fn kept_out(f: &Fixture, handle: &Handle<Heard>) {
    for _ in 0..20 {
        busy(f.store.media_authorization.try_prepare_current(handle));
        assert!(handle.admit().is_err(), "a renewed read came into use");
        std::thread::sleep(Duration::from_millis(5));
    }
}
/// Run `attempt` while somebody outside holds the entry lock of every one
/// of these people.
fn held_people(f: &Fixture, people: &[String], attempt: &mut dyn FnMut()) {
    let Some((person, rest)) = people.split_first() else {
        return attempt();
    };
    let person = AuthorityScope::identity(person, AuthorityMode::Write).unwrap();
    f.store
        .authority
        .with_external_probe_writer_for_test(&person, || held_people(f, rest, attempt));
}
/// The waiting caller's next try, refused. Under load the database can be
/// busy before the try reaches a lock; such a try shows nothing about the
/// locks and keeps every earlier request. Try until a lock stops it.
fn stopped_try(
    f: &Fixture,
    earlier: crate::ReleaseScope,
    attempt: &mut dyn FnMut(&crate::ReleaseScope),
) -> crate::ReleaseScope {
    let mut earlier = earlier;
    let until = Instant::now() + 5 * SOON;
    loop {
        let next = f.store.release_scope();
        attempt(&next);
        f.store.keep_asked(&next, &earlier);
        let stopped = next.refused();
        if !stopped {
            assert!(
                next.asking(),
                "a try that reached no lock ended the request"
            );
            assert!(Instant::now() < until, "no lock stopped the next try");
        }
        earlier = next;
        if stopped {
            return earlier;
        }
    }
}
/// A refused try that got as far as asking for the conversation. The
/// watcher's probe holds that entry lock for a moment now and then, and the
/// database can be busy. A try stopped there has not asked for the
/// conversation, and its caller comes back at once, so try again, as that
/// caller does: each try takes over what the one before it may keep.
/// From the adversarial validator.
fn asks(
    f: &Fixture,
    earlier: Option<crate::ReleaseScope>,
    attempt: &mut dyn FnMut(&crate::ReleaseScope),
) -> crate::ReleaseScope {
    let conversation = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    let mut earlier = earlier;
    let until = Instant::now() + 5 * SOON;
    loop {
        let next = f.store.release_scope();
        attempt(&next);
        if let Some(earlier) = &earlier {
            f.store.keep_asked(&next, earlier);
        }
        let entry = f.store.authority.entry_signal(&conversation);
        let at_entry =
            entry.is_some_and(|entry| next.stopped_at().iter().any(|at| Arc::ptr_eq(at, &entry)));
        if next.refused() && !at_entry {
            return next;
        }
        assert!(Instant::now() < until, "no try reached the conversation");
        earlier = Some(next);
    }
}
fn wait() -> AuthorityWait {
    AuthorityWait::new(SOON)
}

/// `writer` tries once and gives back what it took: `Ok(true)` when it had
/// the lock, `Ok(false)` or busy when it was refused.
pub(in crate::connection_control::tests) async fn overlapping_audio_gives_way(
    f: &Fixture,
    mut writer: impl FnMut(&AuthorityWait) -> Result<bool>,
) {
    // The watcher renews audio reads whenever it may, as on a live server.
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let refused = |result: Result<bool>| match result {
        Ok(admitted) => assert!(!admitted, "the writer shared the lock with audio"),
        Err(error) => assert_eq!(error.code, "authority-busy"),
    };
    let (first, second) = (audio(f), audio(f));
    reads(f, &first);
    let packet = first.admit().unwrap();

    // Outside a waiting attempt nobody would come back, so nothing stays
    // asked for.
    refused(writer(&wait()));
    reads(f, &second);
    let other = second.admit().unwrap();
    drop(other);

    // One audio read holds the lock when the handoff tries.
    let earlier = asks(f, None, &mut |next| refused(next.enter(|| writer(&wait()))));
    assert!(!packet.current(), "the read was not asked to let go");
    // A second audio read comes before the first has let go.
    kept_out(f, &second);
    assert!(earlier.asking(), "the request ended with the try");

    // A cancelled or failed next try ends the wait. Its caller drops the
    // scopes, which withdraws the request, and audio reads again.
    let cancelled = wait();
    cancelled.cancel();
    let next = f.store.release_scope();
    let failed = next.enter(|| writer(&cancelled));
    assert!(failed.is_err_and(|error| error.code != "authority-busy"));
    assert!(!next.asking());
    drop(earlier);
    reads(f, &second);
    drop(next);

    // Again, and now the handoff waits until it is told.
    let mut earlier = asks(f, None, &mut |next| refused(next.enter(|| writer(&wait()))));
    assert!(earlier.asking());
    kept_out(f, &first);
    // The next try can be stopped before it stands in line for the
    // conversation: the watcher's probe, woken by the same release, takes
    // that entry lock for a moment. Such a try has not asked for the
    // conversation, so the request before it must stay.
    let conversation = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    earlier = stopped_try(f, earlier, &mut |next| {
        f.store
            .authority
            .with_external_probe_writer_for_test(&conversation, || {
                refused(next.enter(|| writer(&wait())))
            })
    });
    assert!(earlier.asking());
    kept_out(f, &first);
    kept_out(f, &second);
    // A try that is stopped at an earlier lock, a person's, is another
    // matter. It may wait there for long, and a request switches audio off
    // until it ends. The conversation's request ends, and audio reads again.
    let people = f
        .keys
        .iter()
        .map(|key| f.store.revalidate(key).unwrap().identity_id)
        .collect::<Vec<_>>();
    earlier = stopped_try(f, earlier, &mut |next| {
        held_people(f, &people, &mut || refused(next.enter(|| writer(&wait()))))
    });
    reads(f, &second);
    // The try after that reaches the conversation and asks again.
    earlier = asks(f, Some(earlier), &mut |next| {
        refused(next.enter(|| writer(&wait())))
    });
    assert!(earlier.asking());
    kept_out(f, &first);
    kept_out(f, &second);
    let mut released = Some(earlier.busy());
    drop(packet);
    // As the waiting caller does: wait to be told, try in a new scope, and
    // let the request before it go only when that try has ended. Somebody
    // else may hold the lock for a moment, so a try can be refused once more;
    // it must then be told again. A try that the busy database refused
    // before it reached a lock has nobody to be told by and tries again.
    let until = tokio::time::Instant::now() + 2 * SOON;
    loop {
        if let Some(released) = released.take() {
            tokio::time::timeout_at(until, released)
                .await
                .expect("the refused try was not told of a release");
        }
        // Still asked for: audio that comes now cannot take the lock first.
        kept_out(f, &first);
        kept_out(f, &second);
        let next = f.store.release_scope();
        let admitted = match next.enter(|| writer(&wait())) {
            Ok(admitted) => admitted,
            Err(error) => {
                assert_eq!(error.code, "authority-busy");
                false
            }
        };
        if admitted {
            assert!(!next.asking());
            break;
        }
        // As the waiting caller does when a try has ended.
        f.store.keep_asked(&next, &earlier);
        assert!(next.asking(), "the request ended with the refused next try");
        if next.refused() {
            released = Some(next.busy());
        } else {
            assert!(tokio::time::Instant::now() < until, "no try reached a lock");
        }
        earlier = next;
    }
    // The try has ended, so its caller lets the earlier request go.
    drop(earlier);
    reads(f, &first);
    assert!(first.admit().is_ok());
}

/// The writer of a handoff that has started, with scopes read from SQL.
#[tokio::test]
async fn a_started_handoff_keeps_audio_asked_until_its_next_try() {
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        let (f, sources, origin) = fixture(disposition.clone());
        let attempt = begin(&f, prepare(&f, &sources, &origin, disposition));
        let admission = attempt.admission();
        overlapping_audio_gives_way(&f, |wait| {
            f.store
                .try_native_handoff_started_scene_write(&admission, wait)
                .map(|read| drop(read))
                .map(|()| true)
        })
        .await;
    }
}

/// The same writer on ports that the Session holds. Its scopes are read
/// from SQL too; the Session owner's reservation is covered beside the
/// Session owner's own tests.
#[tokio::test]
async fn a_started_handoff_on_session_held_ports_keeps_audio_asked_until_its_next_try() {
    use native_wire::session_dispatch as held;
    let mut f = Fixture::new();
    let writer = held::open(&f);
    let _ = f.store.bind_session_writer(&writer);
    let _ = f.store.load_runtime_memberships();
    let _ = f.store.endpoint_directory();
    let mut leases = Vec::new();
    for member in 0..3 {
        leases.push(held::session_ready(&mut f, &writer, member, false).await);
    }
    let sources = leases
        .iter()
        .map(|lease| lease.origin().clone())
        .collect::<Vec<_>>();
    f.engage_session();
    let revision = f.runtime_session().session.topology_revision;
    let command = handoff_reads::command(&f, &sources, OutgoingDisposition::Observe, revision);
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let revisions = sources
        .iter()
        .map(|s| (s.runtime_connection_id().to_owned(), 1))
        .collect();
    let observe = OutgoingDisposition::Observe;
    let plan = plan_with(&f, &sources, &origin, observe, revisions, false);
    let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
    let lease = f.store.prepare_native_handoff(read, plan).unwrap().unwrap();
    let attempt = begin(&f, lease);
    let admission = attempt.admission();
    overlapping_audio_gives_way(&f, |wait| {
        f.store
            .try_native_handoff_started_scene_write(&admission, wait)
            .map(|read| drop(read))
            .map(|()| true)
    })
    .await;
}

/// The first writer of a handoff, which starts it.
#[tokio::test]
async fn a_handoff_that_begins_keeps_audio_asked_until_its_next_try() {
    for disposition in [OutgoingDisposition::Observe, OutgoingDisposition::Leave] {
        let (f, sources, origin) = fixture(disposition.clone());
        let lease = prepare(&f, &sources, &origin, disposition);
        overlapping_audio_gives_way(&f, |wait| {
            let planning = f.store.native_handoff_attempt_read(&lease)?;
            let until = planning.expires_at();
            Ok(f.store
                .try_begin_native_handoff_with_wait(&lease, planning, until, wait)?
                .map(|(attempt, read)| drop((read, attempt)))
                .is_some())
        })
        .await;
    }
}

/// A begin waits at most 10 ms for audio to let go. Its abandoned wait can
/// still take the lock for a moment afterwards. Audio that meets that lock is
/// busy and reads again when it is free; the watcher that renews every audio
/// permission of the installation goes on.
#[tokio::test]
async fn a_given_up_wait_for_the_lock_leaves_audio_reading() {
    let (f, _, _) = fixture(OutgoingDisposition::Observe);
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let write = [AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap()];
    let (first, second) = (audio(&f), audio(&f));
    for round in 0..400 {
        for handle in [&first, &second] {
            let until = Instant::now() + 5 * SOON;
            while f
                .store
                .media_authorization
                .try_prepare_current(handle)
                .is_err()
            {
                assert!(
                    !f.store.media_authorization.stopped(),
                    "all audio permissions stopped in round {round}"
                );
                assert!(
                    Instant::now() < until,
                    "one audio read stayed refused in round {round}"
                );
                std::thread::yield_now();
            }
        }
        let packet = first.admit();
        let drain = wait().bounded(Duration::from_millis(10)).on_unlock();
        busy(f.store.acquire_authority(&write, &drain));
        drop(packet);
    }
    assert!(!f.store.media_authorization.stopped());
}

/// A try that is stopped at the conversation's entry first and gets its
/// locks then, inside one attempt, takes no earlier request over: audio
/// reads again as soon as the writer has let go. From the adversarial
/// validator.
#[tokio::test]
async fn a_try_that_got_its_locks_ends_the_earlier_request() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let attempt = begin(
        &f,
        prepare(&f, &sources, &origin, OutgoingDisposition::Observe),
    );
    let admission = attempt.admission();
    let writer = || {
        f.store
            .try_native_handoff_started_scene_write(&admission, &wait())
            .map(drop)
    };
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let first = audio(&f);
    reads(&f, &first);
    let packet = first.admit().unwrap();
    let earlier = asks(&f, None, &mut |next| busy(next.enter(writer)));
    assert!(earlier.asking());
    let conversation = AuthorityScope::conversation(&f.cid, AuthorityMode::Write).unwrap();
    let next = f.store.release_scope();
    f.store
        .authority
        .with_external_probe_writer_for_test(&conversation, || busy(next.enter(writer)));
    drop(packet);
    let until = Instant::now() + 5 * SOON;
    while next.enter(writer).is_err() {
        assert!(Instant::now() < until, "the writer never got its locks");
        std::thread::sleep(Duration::from_millis(2));
    }
    f.store.keep_asked(&next, &earlier);
    drop(earlier);
    assert!(!next.asking(), "a request outlived the try that succeeded");
    reads(&f, &first);
}

/// The next try can be refused before it reaches any lock: this writer
/// reads its locks from the database first, and that reader can be in use.
/// Such a try has asked audio for nothing and shows nothing about the
/// locks, so the earlier request stays, whole. On a loaded machine this
/// happened by itself and let audio back in while the handoff waited.
#[tokio::test]
async fn a_try_refused_before_any_lock_keeps_the_earlier_request() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let attempt = begin(
        &f,
        prepare(&f, &sources, &origin, OutgoingDisposition::Observe),
    );
    let admission = attempt.admission();
    let writer = |wait: &AuthorityWait| {
        f.store
            .try_native_handoff_started_scene_write(&admission, wait)
            .map(drop)
    };
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let first = audio(&f);
    reads(&f, &first);
    let packet = first.admit().unwrap();
    let earlier = asks(&f, None, &mut |next| busy(next.enter(|| writer(&wait()))));
    assert!(earlier.asking());
    kept_out(&f, &first);
    let next = f.store.release_scope();
    f.store
        .with_conversation_readers_held_for_test(|| {
            busy(next.enter(|| writer(&AuthorityWait::new(Duration::from_millis(20)))))
        })
        .unwrap();
    // The same for a try whose wait ran out before it began.
    let late = f.store.release_scope();
    busy(late.enter(|| writer(&AuthorityWait::new(Duration::ZERO))));
    assert!(!late.refused(), "a lock of this Store refused the try");
    f.store.keep_asked(&late, &earlier);
    drop(earlier);
    assert!(
        late.asking(),
        "the request ended with a try that asked nothing"
    );
    kept_out(&f, &first);
    let earlier = late;
    // As the waiting caller does when a try has ended.
    f.store.keep_asked(&next, &earlier);
    drop(earlier);
    assert!(
        next.asking(),
        "the request ended with a try that asked nothing"
    );
    kept_out(&f, &first);
    // The request still ends with its scope.
    drop(packet);
    drop(next);
    reads(&f, &first);
}

/// A begin that was refused keeps audio asked. The next begin gets its
/// locks inside its own short wait, not by the scoped try. It takes the
/// earlier request over no more than any other try that got its locks:
/// audio reads again once the begin has let go. Found by the adversarial
/// validator.
#[tokio::test]
async fn a_begin_that_got_its_locks_ends_the_earlier_request() {
    let (f, sources, origin) = fixture(OutgoingDisposition::Observe);
    let lease = prepare(&f, &sources, &origin, OutgoingDisposition::Observe);
    let begin = |wait: &AuthorityWait| {
        let planning = f.store.native_handoff_attempt_read(&lease)?;
        let until = planning.expires_at();
        f.store
            .try_begin_native_handoff_with_wait(&lease, planning, until, wait)
    };
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let first = audio(&f);
    reads(&f, &first);
    let packet = first.admit().unwrap();
    let earlier = asks(&f, None, &mut |next| {
        assert!(next.enter(|| begin(&wait())).unwrap().is_none())
    });
    assert!(earlier.asking());
    kept_out(&f, &first);
    drop(packet);
    let next = f.store.release_scope();
    let until = Instant::now() + 5 * SOON;
    let begun = loop {
        if let Some(begun) = next.enter(|| begin(&wait())).unwrap() {
            break begun;
        }
        assert!(Instant::now() < until, "the begin never got its locks");
    };
    // As the waiting caller does when a try has ended.
    f.store.keep_asked(&next, &earlier);
    drop(earlier);
    assert!(
        !next.asking(),
        "a request outlived the begin that succeeded"
    );
    drop(begun);
    reads(&f, &first);
}
