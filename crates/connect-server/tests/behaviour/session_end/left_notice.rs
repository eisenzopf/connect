//! A revocation is committed, and the device of that person is gone, before the
//! call's own member list knows of it. Whatever is saved about the call then
//! waits for the list. Otherwise the others read a wrong reason for good, and
//! the person who is out stands among the recipients.
use super::*;
use connect_protocol::membership::{MembershipAction, MembershipRequest};
use connect_store::{AuthorityMode, AuthorityScope};
use std::time::Instant;

const GAP: Duration = Duration::from_secs(2);

/// One saved fact: what it is about, its recipients and its text.
#[derive(Debug)]
struct Saved {
    subject: i64,
    actor: i64,
    to: Vec<i64>,
    body: String,
}

impl Saved {
    fn is(&self, kind: &str) -> bool {
        self.body.contains(&format!("\"kind\":\"{kind}\""))
    }
}

fn saved(database: &Path) -> Vec<Saved> {
    let journal = rusqlite::Connection::open(database).unwrap();
    let mut facts = journal
        .prepare(
            "SELECT f.subject_kind, f.actor_k, CAST(f.body AS TEXT),
               (SELECT coalesce(group_concat(d.recipient_k), '')
                FROM durable_journal_deliveries d WHERE d.seq = f.seq)
             FROM durable_journal_facts f ORDER BY f.seq",
        )
        .unwrap();
    let rows = facts.query_map([], |r| {
        let to: String = r.get(3)?;
        Ok(Saved {
            subject: r.get(0)?,
            actor: r.get(1)?,
            body: r.get(2)?,
            to: to.split(',').filter_map(|k| k.parse().ok()).collect(),
        })
    });
    rows.unwrap().map(Result::unwrap).collect()
}

async fn until(database: &Path, what: &str, limit: u64, seen: impl Fn(&[Saved]) -> bool) {
    let end = Instant::now() + Duration::from_secs(limit);
    while !seen(&saved(database)) {
        let facts = saved(database);
        assert!(
            Instant::now() < end,
            "{what}: {:#?}",
            facts.iter().rev().take(6).collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Both sides hear each other, and that they joined, or started, is saved.
async fn live(r: &mut Room, kind: &str) -> Call {
    let call = establish_call(r).await;
    let (_, heard) = with_audio(&r.guest, call.guest_handle, &mut r.host, 1000, async {}).await;
    assert!(heard.packets > 10, "{heard:?}");
    let (_, heard) = with_audio(&r.host, call.host_handle, &mut r.guest, 1000, async {}).await;
    assert!(heard.packets > 10, "{heard:?}");
    let guest = &r.participants[&r.guest_config.identity_id];
    until(&r.f.config.database, kind, 5, |all| {
        all.iter()
            .any(|f| f.is(kind) && f.body.contains(guest.as_str()))
    })
    .await;
    call
}

async fn revoke(r: &Room) {
    let mut admin = ApplicationClient::open(http_config(&r.f, &r.f.admin))
        .await
        .unwrap();
    admin
        .provision(ProvisioningCommand::RevokeIdentity {
            operation_id: "revoke-guest".into(),
            identity_id: r.guest_config.identity_id.clone(),
            expected_revision: 0,
        })
        .await
        .unwrap();
}

/// The call's list cannot be replaced for `time`, as beside a long command.
async fn gap(r: &Room, time: Duration) -> tokio::task::JoinHandle<()> {
    let (service, cid) = (r.f.server.service.clone(), r.cid.clone());
    let held = tokio::spawn(async move {
        service
            .hold_session_change_for_test(&cid, time)
            .await
            .unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    held
}

/// After the revocation nothing about the call is saved before the withdrawal.
/// Then one notice says that the person was removed, and not to that person.
fn told_correctly(facts: &[Saved], who: &str) -> i64 {
    let revoked = facts
        .iter()
        .position(|f| f.subject == 28 && f.body.contains("identity.revoke"))
        .expect("revoked");
    let after = &facts[revoked + 1..];
    let out = after
        .iter()
        .position(|f| f.subject == 7 && f.body.contains("base_revision"))
        .expect("the withdrawal");
    for early in &after[..out] {
        assert_ne!(early.subject, 8, "saved from an outdated list: {early:?}");
    }
    let person = after[out].actor;
    for later in after[out..].iter().filter(|f| f.subject == 8) {
        assert!(
            !later.to.contains(&person),
            "told the person who is out: {later:?}"
        );
    }
    let left: Vec<_> = after
        .iter()
        .filter(|f| f.is("session_participant_left") && f.body.contains(who))
        .collect();
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].body.contains("\"reason\":\"kicked\""), "{left:?}");
    person
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_device_gone_before_the_list_knows_why_still_leaves_as_removed() {
    let mut r = room(guest_scope(), vec![guest_scope()]).await;
    // The third person is invited and not there yet, so the call has not started.
    let call = live(&mut r, "session_participant_joined").await;
    let (mut third, _, identity) = r.extras.remove(0);
    let pending = begin_offer(
        &mut third,
        &r.cid,
        "third-conn",
        "third-offer",
        "third-voice",
    )
    .await;
    let held = gap(&r, GAP).await;
    let began = Instant::now();
    revoke(&r).await;
    let answered = Instant::now();
    // The sound of the revoked person ends now, not with the list.
    let mut last = None;
    let mut sequence = 5000;
    while answered.elapsed() < Duration::from_millis(900) {
        let _ = r
            .guest
            .send_native_media_datagram(&rtp(call.guest_handle, sequence));
        sequence += 1;
        let next = tokio::time::timeout(
            Duration::from_millis(20),
            r.host.receive_native_media_datagram(),
        );
        if let Ok(Ok(bytes)) = next.await {
            let packet = rvoip_uctp::substrate::unpack_rtp_datagram(&bytes).unwrap();
            if !packet.rtp.payload.iter().all(|v| *v == 0xff || *v == 0x7f) {
                last = Some(answered.elapsed());
            }
        }
    }
    assert!(
        last.is_none_or(|at| at < Duration::from_millis(400)),
        "heard for {last:?}"
    );
    // Another conversation saves meanwhile, and somebody else joins this call.
    let mut input =
        connect_client::conversations::CreateRequest::persistent(vec![identity.clone()]);
    input.tenant_id = Some("tnt_default".into());
    r.host
        .create_conversation("another-room", input)
        .await
        .unwrap();
    assert!(began.elapsed() < GAP, "the other conversation waited");
    assert!(!held.is_finished());
    assert!(!held.is_finished());
    confirm(&mut third, &pending).await;
    println!("the third person confirmed after {:?}", began.elapsed());
    held.await.unwrap();
    let (who, joiner) = (
        &r.participants[&r.guest_config.identity_id],
        &r.participants[&identity],
    );
    until(&r.f.config.database, "the notices", 10, |all| {
        all.iter().any(|f| f.is("session_participant_left"))
            && all
                .iter()
                .any(|f| f.is("session_participant_joined") && f.body.contains(joiner.as_str()))
    })
    .await;
    told_correctly(&saved(&r.f.config.database), who);
    third.close();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}

/// The files of a running server, as its sudden death would leave them.
fn image(f: &Fixture) -> CanonicalServerConfig {
    let mut image = f.config.clone();
    image.bind = "127.0.0.1:0".parse().unwrap();
    let (state, copy) = (
        image.database.parent().unwrap(),
        f.temp.path().join("image"),
    );
    let copied = std::process::Command::new("cp")
        .arg("-Rp")
        .args([state, copy.as_path()])
        .status();
    assert!(copied.unwrap().success());
    image.database = copy.join(image.database.file_name().unwrap());
    image
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_before_the_list_knows_leaves_the_true_notice_to_the_next_start() {
    let mut r = room(guest_scope(), vec![]).await;
    live(&mut r, "session_started").await;
    let held = gap(&r, GAP).await;
    revoke(&r).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!held.is_finished());
    let image = image(&r.f);
    let who = &r.participants[&r.guest_config.identity_id];
    assert!(!saved(&image.database)
        .iter()
        .any(|f| f.is("session_participant_left")));
    let next = RunningCanonicalServer::start(image.clone()).await.unwrap();
    until(&image.database, "the notice after a restart", 10, |all| {
        all.iter().any(|f| f.is("session_participant_left"))
    })
    .await;
    told_correctly(&saved(&image.database), who);
    next.shutdown().await.unwrap();
    held.await.unwrap();
    r.f.server.shutdown().await.unwrap();
}

/// The withdrawal itself is not saved. Nothing wrong is saved in its place,
/// and the next start tells the others.
#[cfg(feature = "fault-injection")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_withdrawal_that_could_not_be_saved_is_told_after_the_next_start() {
    let mut r = room(guest_scope(), vec![]).await;
    live(&mut r, "session_started").await;
    r.f.server.service.fail_next_withdrawal_for_test().unwrap();
    revoke(&r).await;
    let database = r.f.config.database.clone();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let facts = saved(&database);
    let revoked = facts
        .iter()
        .position(|f| f.body.contains("identity.revoke"))
        .unwrap();
    assert!(
        !facts[revoked..]
            .iter()
            .any(|f| f.subject == 7 || f.subject == 8),
        "neither the withdrawal nor a notice is saved: {facts:#?}"
    );
    let who = r.participants[&r.guest_config.identity_id].clone();
    r.host.close();
    r.f.server.shutdown().await.unwrap();
    let next = RunningCanonicalServer::start(r.f.config.clone())
        .await
        .unwrap();
    until(&database, "the notice after a restart", 10, |all| {
        all.iter().any(|f| f.is("session_participant_left"))
    })
    .await;
    told_correctly(&saved(&database), &who);
    next.shutdown().await.unwrap();
}

/// The list cannot be read until the server gives up. By then everybody has
/// left. What the call still owes is saved once the list can be read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_call_that_everybody_left_still_ends_after_its_list_was_unreadable() {
    let mut r = room(guest_scope(), vec![]).await;
    live(&mut r, "session_started").await;
    let held = gap(&r, GAP).await;
    revoke(&r).await;
    // A second change retires the list that the reload has read by now, so it
    // reads again. Then hold the conversation past the limit of the reload.
    let third = create_identity(&r.f, "later").await;
    let (store, cid) = (r.f.server.store.clone(), r.cid.clone());
    let owner = Scope::operator();
    let admin = store
        .issue(
            &r.f.client.identity_id,
            owner,
            chrono::Utc::now().timestamp() + 600,
        )
        .unwrap()
        .id;
    store
        .execute_membership(
            &admin,
            MembershipRequest {
                operation_id: "add-later".into(),
                expected_revision: store.membership_snapshot(&admin, &cid).unwrap().revision,
                conversation_id: cid,
                change: MembershipAction::Add {
                    identity_id: third,
                    kind: IdentityKind::External,
                    role: "participant".into(),
                },
            },
        )
        .unwrap();
    let scope = AuthorityScope::conversation(&r.cid, AuthorityMode::Write).unwrap();
    let mut busy = store.try_acquire_authority(std::slice::from_ref(&scope));
    while busy.is_err() {
        tokio::time::sleep(Duration::from_millis(1)).await;
        busy = store.try_acquire_authority(std::slice::from_ref(&scope));
    }
    assert!(!held.is_finished(), "the list was replaced before");
    held.await.unwrap();
    r.host.close();
    tokio::time::sleep(Duration::from_secs(33)).await;
    let facts = saved(&r.f.config.database);
    let revoked = facts
        .iter()
        .position(|f| f.body.contains("identity.revoke"))
        .unwrap();
    assert!(
        !facts[revoked..]
            .iter()
            .any(|f| f.subject == 7 || f.subject == 8),
        "{facts:#?}"
    );
    drop(busy);
    until(&r.f.config.database, "the end", 40, |all| {
        all.iter().any(|f| f.is("session_ended"))
    })
    .await;
    told_correctly(
        &saved(&r.f.config.database),
        &r.participants[&r.guest_config.identity_id],
    );
    r.f.server.shutdown().await.unwrap();
}

/// Everything `token` can read of the conversation: its snapshot, and the
/// events from the start and from `old`, a place of before the withdrawal.
async fn readable(f: &Fixture, token: &str, cid: &str, old: &str) -> Vec<Value> {
    let Ok(mut client) = CanonicalHttpClient::open(http_config(f, token)).await else {
        return vec![];
    };
    let mut seen = Vec::new();
    for after in [None, Some(old.to_owned())] {
        let mut after = after;
        loop {
            let mut query = json!({"live":false,"limit":64});
            if let Some(after) = &after {
                query["after"] = json!(after);
            }
            let query = serde_json::from_value(query).unwrap();
            let Ok(batch) = client.subscribe_conversation(cid, query).await else {
                break;
            };
            let ack = batch.ack().unwrap().details.clone().unwrap();
            seen.extend(batch.frames.iter().map(|f| f.original().clone()));
            if ack["has_more"] != true {
                break;
            }
            after = Some(ack["cursor"].as_str().unwrap().to_owned());
        }
    }
    let query = serde_json::from_value(json!({"limit":100})).unwrap();
    if let Ok(page) = client.conversation_snapshot(cid, query).await {
        seen.push(serde_json::to_value(page).unwrap());
    }
    seen
}

/// The revision of the members' list as the test reads it from the Store,
/// or nothing while a change of that list keeps the reading out. Every other
/// refusal fails the test.
async fn revision(store: &connect_store::Store, admin: &str, cid: &str) -> Option<u64> {
    match store.membership_snapshot(admin, cid) {
        Ok(list) => Some(list.revision),
        Err(busy) if busy.code == "authority-busy" => None,
        Err(other) => panic!("{other:?}"),
    }
}

/// What tells of a withdrawal: that somebody left, or that a device ended.
fn tells_of_the_withdrawal(frame: &Value) -> bool {
    let text = frame.to_string();
    [
        "session_participant_left",
        "connection_retired",
        "\"kicked\"",
        "\"active\":false",
    ]
    .iter()
    .any(|word| text.contains(word))
}

/// The person who is out, with a live subscription, learns nothing about the
/// withdrawal, neither live nor later with the same login.
async fn out_and_reading(readmitted: bool) {
    let mut r = room(guest_scope(), vec![]).await;
    live(&mut r, "session_started").await;
    let (cid, token) = (r.cid.clone(), r.guest_config.credential.clone());
    let pid = r.participants[&r.guest_config.identity_id].clone();
    let old = position(&r.f, &token, &cid).await;
    let query = json!({"live":true,"lease_seconds":30,"limit":10,"after":old});
    let query = serde_json::from_value(query).unwrap();
    r.guest.subscribe_conversation(&cid, query).await.unwrap();
    let host_position = position(&r.f, &r.f.client.credential, &cid).await;
    let held = gap(&r, GAP).await;
    let mut changes = Vec::new();
    if readmitted {
        let store = r.f.server.store.clone();
        let until = chrono::Utc::now().timestamp() + 600;
        let admin = store
            .issue(&r.f.client.identity_id, Scope::operator(), until)
            .unwrap()
            .id;
        let people = store
            .membership_snapshot(&admin, &cid)
            .unwrap()
            .participants;
        let kind = &people
            .iter()
            .find(|p| p.participant_id == pid)
            .unwrap()
            .kind;
        let steps = [
            MembershipAction::Remove {
                participant_id: pid.clone(),
                reason: None,
            },
            MembershipAction::Add {
                identity_id: r.guest_config.identity_id.clone(),
                kind: kind.clone(),
                role: "guest".into(),
            },
        ];
        for (index, change) in steps.into_iter().enumerate() {
            let asked = Instant::now();
            let before = loop {
                if let Some(before) = revision(&store, &admin, &cid).await {
                    break before;
                }
                assert!(
                    asked.elapsed() < Duration::from_secs(1),
                    "the list stays out"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            };
            let (service, admin_id) = (r.f.server.service.clone(), admin.clone());
            let request = MembershipRequest {
                operation_id: format!("step-{index}"),
                conversation_id: cid.clone(),
                expected_revision: before,
                change,
            };
            changes.push(tokio::spawn(async move {
                let id = request.operation_id.clone();
                let done = service.execute_membership(admin_id, request).await;
                assert!(done.is_ok(), "{id}: {done:?}");
            }));
            let end = Instant::now() + Duration::from_secs(1);
            // While the change is being saved this reading of the test may be
            // told to come again. That is no revision yet.
            while revision(&store, &admin, &cid)
                .await
                .is_none_or(|now| now == before)
            {
                assert!(Instant::now() < end, "the change waits for the call's list");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        println!("readmitted inside the gap: {}", !held.is_finished());
    } else {
        revoke(&r).await;
    }
    let mut frames = Vec::new();
    held.await.unwrap();
    for change in changes {
        change.await.unwrap();
    }
    let database = r.f.config.database.clone();
    until(&database, "the notice", 10, |all| {
        all.iter().any(|f| f.is("session_participant_left"))
    })
    .await;
    while let Ok(Ok(frame)) = tokio::time::timeout(Duration::from_secs(1), r.guest.receive()).await
    {
        frames.push(frame.original().clone());
    }
    println!(
        "live: {:?}",
        frames
            .iter()
            .map(|f| f["type"].to_string())
            .collect::<Vec<_>>()
    );
    let later = readable(&r.f, &token, &cid, &old).await;
    println!("later: {} frames", later.len());
    assert_eq!(later.is_empty(), !readmitted, "{later:#?}");
    for frame in frames.iter().chain(&later) {
        assert!(
            !tells_of_the_withdrawal(frame),
            "read by who is out: {frame:#}"
        );
    }
    // The same search finds the notice for the person who stays.
    let host = readable(&r.f, &r.f.client.credential, &cid, &host_position).await;
    assert!(host.iter().any(tells_of_the_withdrawal));
    r.host.close();
    r.f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_revoked_person_reads_nothing_about_the_withdrawal() {
    out_and_reading(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_readmitted_person_reads_nothing_about_the_earlier_withdrawal() {
    out_and_reading(true).await;
}
