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
