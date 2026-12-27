//! R2 ordinary Session issuance, decline, cancellation and cold replay.
mod common;
#[path = "session_invitations/controls.rs"]
mod controls;
#[path = "session_invitations/epochs.rs"]
mod epochs;
#[path = "session_invitations/lookup.rs"]
mod lookup;
use common::*;
use connect_durable::{
    session_invitations::{
        Action, Member, Offer, Origin, Original, Reason, Record, Request, Target,
    },
    Command, Done, Durable, Error, EventKind, MemberWrite, Outcome, Result, Role,
};

struct Context {
    fx: Fixture,
    people: Vec<Member>,
    revision: u64,
}

impl Context {
    async fn new(d: &Durable, n: usize) -> Self {
        let fx = fixture(d).await;
        let others = principals(d, fx, "peer", n - 1).await;
        let people: Vec<_> = std::iter::once(fx.owner)
            .chain(others)
            .enumerate()
            .map(|(i, principal)| Member {
                principal,
                participant: format!("participant-{i}"),
                epoch: 1,
            })
            .collect();
        let grants = people.clone();
        d.write(move |tx| {
            for (rev, member) in grants.iter().enumerate() {
                tx.member_admit(
                    MemberWrite {
                        conversation: fx.conversation,
                        principal: member.principal,
                        base_revision: rev as u64,
                    },
                    Role::Member,
                    member.epoch,
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
        Self {
            fx,
            people,
            revision: n as u64,
        }
    }

    fn request(
        &self,
        id: &str,
        actor: usize,
        base_revision: Option<u64>,
        action: Action,
    ) -> Request {
        Request {
            original: Original {
                operation_id: id.as_bytes().to_vec(),
                actor: self.people[actor].clone(),
                digest: DIGEST,
                session: self.fx.session,
                conversation: self.fx.conversation,
            },
            conversation_revision: self.revision,
            base_revision,
            audience: self.people.clone(),
            action,
        }
    }

    fn open(&self) -> Request {
        self.request(
            "offer",
            0,
            None,
            issue("sinv_original", self.people[1..].to_vec()),
        )
    }

    fn solo(&self) -> Request {
        let mut request = self.request("solo", 0, None, issue("sinv_solo", Vec::new()));
        request.audience.truncate(1);
        request
    }

    // Reissues need an accepted Session. An initial addressed reservation
    // alone leaves the Session Inviting, even after a partial decline.
    async fn on_accepted_session(&self, d: &Durable) -> Request {
        let accepted = exercise(d, &self.solo(), 2).await;
        let mut request = self.open();
        request.base_revision = Some(accepted.revision);
        request
    }

    // A genuinely pending, independent initial invitation in the same room.
    async fn pending_session(&self, d: &Durable) -> (Self, Vec<Target>) {
        let mut fx = self.fx;
        fx.session = d
            .write(move |tx| tx.new_session(fx.conversation, fx.new_session_key()))
            .await
            .unwrap()
            .value;
        let other = Self {
            fx,
            people: self.people.clone(),
            revision: self.revision,
        };
        let request = other.request(
            "pending",
            0,
            None,
            issue("sinv_pending", other.people[1..].to_vec()),
        );
        let first = exercise(d, &request, 2).await;
        (other, targets(&first))
    }

    fn cancel(&self, revision: u64, pending: Vec<Target>) -> Request {
        self.request(
            "cancel",
            0,
            Some(revision),
            Action::Cancel {
                pending,
                reason: reason(487, "invitation withdrawn"),
            },
        )
    }
}

fn issue(name: &str, targets: Vec<Member>) -> Action {
    Action::Issue {
        invitation_id: name.to_owned(),
        offer: Offer {
            medium: "voice".into(),
            intent: "private".into(),
            capabilities: serde_json::json!({"audio":["PCMU"]}),
            created_at: 1_830_000_000,
        },
        targets,
    }
}
fn reason(code: u16, text: &str) -> Reason {
    Reason {
        code,
        text: text.into(),
        at: 1_830_000_005,
    }
}
fn targets(record: &Record) -> Vec<Target> {
    let Action::Issue {
        invitation_id,
        targets,
        ..
    } = &record.action
    else {
        panic!("issue")
    };
    let source = Origin {
        invitation_id: invitation_id.clone(),
        issuer: record.actor.clone(),
        operation_id: record.operation.operation_id.clone(),
        revision: record.revision,
    };
    targets
        .iter()
        .map(|m| Target {
            member: m.clone(),
            source: source.clone(),
        })
        .collect()
}

async fn submit(d: &Durable, request: &Request) -> Result<Done<Record>> {
    let request = request.clone();
    d.write(move |tx| tx.session_invitation(request)).await
}
async fn read(d: &Durable, request: &Request) -> Result<Option<Record>> {
    let key = request.original.clone();
    Ok(d.read(move |r| r.session_invitation(&key)).await?.value)
}
async fn exercise(d: &Durable, request: &Request, statements: u64) -> Record {
    let done = submit(d, request).await.unwrap();
    println!(
        "R2 {:?} audience={} SQL={} VM={}",
        done.value.operation.command,
        request.audience.len(),
        done.cost.data_statements(),
        done.cost.vm_steps
    );
    assert_eq!(done.cost.data_statements(), statements);
    assert_eq!(done.cost.control_statements, 2);
    assert_eq!(done.value.action, request.action);
    assert_eq!(done.value.actor, request.original.actor);
    assert_eq!(done.value.audience, request.audience);
    assert_eq!(read(d, request).await.unwrap().as_ref(), Some(&done.value));
    done.value
}

#[tokio::test]
async fn solo_accepts_only_the_issuer_and_replays_after_an_additional_issue_and_restart() {
    let path = db("invitation-solo");
    let d = open(&path);
    let f = Context::new(&d, 2).await;
    let solo = f.solo();
    let mut widened = solo.clone();
    widened.audience = f.people.clone();
    assert!(matches!(
        submit(&d, &widened).await,
        Err(Error::Forbidden(_))
    ));
    let first = exercise(&d, &solo, 2).await;
    assert_eq!(first.revision, 0);
    assert!(!first.ended);
    assert!(targets(&first).is_empty());
    assert_eq!(first.audience, [f.people[0].clone()]);
    assert_eq!(count(&path, "durable_journal_deliveries"), 1);
    for member in &f.people {
        let key = connect_durable::session_invitations::TargetKey {
            conversation: f.fx.conversation,
            session: f.fx.session,
            invitation_id: "sinv_solo".to_owned(),
            member: member.clone(),
        };
        assert!(lookup::fetch(&d, &key).await.unwrap().value.is_none());
    }
    let mut empty = f.request("additional", 0, Some(0), issue("sinv_extra", Vec::new()));
    empty.audience.truncate(1);
    assert!(matches!(submit(&d, &empty).await, Err(Error::Invalid(_))));
    assert!(read(&d, &empty).await.unwrap().is_none());
    assert_eq!(invitation_facts(&path), 1);
    assert_eq!(exercise(&d, &solo, 0).await, first);
    d.close();

    let d = open(&path);
    assert_eq!(exercise(&d, &solo, 0).await, first);
    assert!(matches!(submit(&d, &empty).await, Err(Error::Invalid(_))));
    let mut additional = f.open();
    additional.base_revision = Some(0);
    let issued = exercise(&d, &additional, 2).await;
    assert_eq!(issued.revision, 1);
    assert_eq!(targets(&issued).len(), 1);
    assert_eq!(exercise(&d, &solo, 0).await, first);
    d.close();

    let d = open(&path);
    assert_eq!(exercise(&d, &solo, 0).await, first);
    assert_eq!(exercise(&d, &additional, 0).await, issued);
    assert_eq!(invitation_facts(&path), 2);
    assert_eq!(count(&path, "durable_journal_deliveries"), 3);
}

#[tokio::test]
async fn declining_the_last_addition_keeps_solo_open_and_cancel_preserves_the_original() {
    let path = db("solo-addition-decision");
    let d = open(&path);
    let f = Context::new(&d, 2).await;
    let solo = f.solo();
    let accepted = exercise(&d, &solo, 2).await;
    let mut additional = f.open();
    additional.base_revision = Some(accepted.revision);
    let issued = exercise(&d, &additional, 2).await;
    let pending = targets(&issued);
    let key = lookup::key(&f, &pending[0]);
    let cancel = f.cancel(issued.revision, pending.clone());
    assert!(matches!(submit(&d, &cancel).await, Err(Error::Conflict(_))));
    assert!(read(&d, &cancel).await.unwrap().is_none());
    assert_eq!(invitation_facts(&path), 2);
    d.close();

    let d = open(&path);
    assert!(matches!(submit(&d, &cancel).await, Err(Error::Conflict(_))));
    assert!(lookup::fetch(&d, &key)
        .await
        .unwrap()
        .value
        .unwrap()
        .decision
        .is_none());
    assert_eq!(exercise(&d, &additional, 0).await, issued);
    let decline = f.request(
        "decline",
        1,
        Some(issued.revision),
        Action::Decline {
            source: pending[0].source.clone(),
            reason: reason(486, "busy"),
        },
    );
    let rejected = exercise(&d, &decline, 2).await;
    assert!(!rejected.ended);
    assert_eq!(rejected.revision, 2);
    d.close();

    let d = open(&path);
    assert_eq!(exercise(&d, &solo, 0).await, accepted);
    assert_eq!(exercise(&d, &decline, 0).await, rejected);
    assert_eq!(
        lookup::fetch(&d, &key)
            .await
            .unwrap()
            .value
            .unwrap()
            .decision
            .unwrap()
            .command,
        Command::SessionReject
    );
    let again = f.request(
        "reinvite",
        0,
        Some(2),
        issue("sinv_new", vec![f.people[1].clone()]),
    );
    assert_eq!(exercise(&d, &again, 2).await.revision, 3);
    assert_eq!(invitation_facts(&path), 4);
}

#[tokio::test]
async fn an_initial_addressed_invitation_does_not_establish_acceptance() {
    let path = db("invitation-unaccepted");
    let d = open(&path);
    let f = Context::new(&d, 3).await;
    let mut first = f.request(
        "first",
        0,
        None,
        issue("sinv_first", vec![f.people[1].clone()]),
    );
    first.audience.truncate(2);
    let issued = exercise(&d, &first, 2).await;
    let next = f.request(
        "next",
        0,
        Some(0),
        issue("sinv_next", vec![f.people[2].clone()]),
    );
    assert!(matches!(submit(&d, &next).await, Err(Error::Conflict(_))));
    d.close();
    let d = open(&path);
    assert!(matches!(submit(&d, &next).await, Err(Error::Conflict(_))));
    assert!(read(&d, &next).await.unwrap().is_none());
    assert_eq!(exercise(&d, &first, 0).await, issued);
    assert_eq!(invitation_facts(&path), 1);
}

#[tokio::test]
async fn unchanged_digest_does_not_authorize_a_different_directory_revision() {
    let path = db("invitation-original-directory-revision");
    let d = open(&path);
    let f = Context::new(&d, 3).await;
    let request = f.open();
    let first = exercise(&d, &request, 2).await;
    assert_eq!(first.conversation_revision, f.revision);
    let mut altered = request.clone();
    altered.conversation_revision += 1;
    assert!(matches!(
        submit(&d, &altered).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(exercise(&d, &request, 0).await, first);
    d.close();
    let d = open(&path);
    assert!(matches!(
        submit(&d, &altered).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(exercise(&d, &request, 0).await, first);
    assert_eq!(invitation_facts(&path), 1);
}

#[tokio::test]
async fn immutable_invitation_sources_and_recipient_epochs_survive_cancellation_restart_and_purge()
{
    let path = db("invitation-restart");
    let d = open(&path);
    let f = Context::new(&d, 4).await;
    let first = f.open();
    let issued = exercise(&d, &first, 2).await;
    let mut pending = targets(&issued);
    let decline = f.request(
        "decline",
        1,
        Some(0),
        Action::Decline {
            source: pending.remove(0).source,
            reason: reason(486, "busy"),
        },
    );
    let declined = exercise(&d, &decline, 2).await;
    assert!(!declined.ended);
    let cancellation = f.cancel(1, pending);
    let closed = exercise(&d, &cancellation, 2).await;
    assert!(closed.ended);
    assert_eq!(closed.revision, 2);
    for m in &f.people {
        let recipient = m.principal;
        let cid = f.fx.conversation;
        let events = d
            .read(move |r| r.journal_after(recipient, &[cid], 0, 10))
            .await
            .unwrap()
            .value;
        assert_eq!(events.len(), 3);
        assert!(events.iter().all(|e| e.kind == EventKind::SessionControl
            && e.recipient_epoch == Some(m.epoch)
            && e.body.is_none()));
        assert_eq!(events[2].op, Some(closed.operation.op));
        assert_ne!(events[2].correlation, cancellation.original.operation_id);
    }
    let fx = f.fx;
    d.write(move |tx| {
        let mut unrelated = intent(fx, b"unrelated");
        unrelated.command = Command::SessionCancel;
        unrelated.terminal_reserve = None;
        let handle = accepted(tx.accept(unrelated)?);
        tx.finish(handle, Outcome::Succeeded(None))
    })
    .await
    .unwrap();
    d.close_period().await.unwrap();
    d.drop_period(1).await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 8).await.unwrap().removed, 1);
    assert_eq!(invitation_facts(&path), 3);
    d.close();
    let d = open(&path);
    for (request, expected) in [(first, issued), (decline, declined), (cancellation, closed)] {
        assert_eq!(read(&d, &request).await.unwrap().as_ref(), Some(&expected));
        assert_eq!(exercise(&d, &request, 0).await, expected);
    }
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(count(&path, "durable_journal_events_p2"), 0);
}
