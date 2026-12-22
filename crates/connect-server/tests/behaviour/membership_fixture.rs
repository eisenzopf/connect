//! Shared helpers for the B3 Conversation membership behaviour tests.
//!
//! Invite, join, leave and cancel-invitation go through the public named
//! application SDK (`ApplicationClient`, HTTP `/v1/operations`). Participant
//! removal goes through the canonical SDK (`participant_change`), the only
//! public path that accepts it. No test reads a table.
#![allow(dead_code, clippy::unwrap_used)]
use crate::session_fixture::*;
use connect_client::application::ApplicationClient;
pub use connect_client::membership::*;
use connect_protocol::Operation;
use serde_json::{json, Value};

pub fn mreq(id: &str, cid: &str, revision: u64, change: Value) -> MembershipRequest {
    serde_json::from_value(json!({
        "operation_id":id,"conversation_id":cid,"expected_revision":revision,"change":change
    }))
    .unwrap()
}

pub fn invite_change(identity_id: &str) -> Value {
    invite_change_as(identity_id, "guest")
}

pub fn invite_change_as(identity_id: &str, role: &str) -> Value {
    json!({"action":"invite","identity_id":identity_id,"kind":"human","role":role,
        "expires_at":chrono::Utc::now().timestamp() + 600})
}

/// The owner invites `party` with `role` and `party` joins.
pub async fn admit_as(f: &SessionFixture, cid: &str, party: &Party, role: &str, id: &str) {
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, cid).await.unwrap().revision;
    let request = mreq(
        &format!("{id}-invite"),
        cid,
        revision,
        invite_change_as(&party.identity_id, role),
    );
    let MembershipOutcome::Invitation { invitation, .. } =
        change(&mut owner, &request).await.unwrap()
    else {
        panic!("invitation outcome expected")
    };
    join(
        f,
        cid,
        party,
        &invitation.invitation_id,
        &format!("{id}-join"),
    )
    .await;
}

/// One membership mutation; Err carries the public error code.
pub async fn change(
    app: &mut ApplicationClient,
    request: &MembershipRequest,
) -> Result<MembershipOutcome, String> {
    match app_execute(
        app,
        Operation::Membership {
            request: request.clone(),
        },
    )
    .await
    {
        Ok(Outcome::Membership(value)) => Ok(value),
        Ok(other) => panic!("membership outcome expected, got {other:?}"),
        Err(e) => Err(code(&e)),
    }
}

pub async fn snapshot(
    app: &mut ApplicationClient,
    cid: &str,
) -> Result<MembershipSnapshot, String> {
    match app_execute(
        app,
        Operation::MembershipSnapshot {
            conversation_id: cid.into(),
        },
    )
    .await
    {
        Ok(Outcome::MembershipSnapshot(value)) => Ok(value),
        Ok(other) => panic!("membership snapshot expected, got {other:?}"),
        Err(e) => Err(code(&e)),
    }
}

/// Pending and decided invitations addressed to the caller.
pub async fn invitations(app: &mut ApplicationClient) -> Vec<InvitationView> {
    match app_execute(
        app,
        Operation::MembershipInvitations {
            after: None,
            limit: 100,
        },
    )
    .await
    .unwrap()
    {
        Outcome::MembershipInvitations(page) => page.invitations,
        other => panic!("invitation page expected, got {other:?}"),
    }
}

pub fn active(snapshot: &MembershipSnapshot, identity_id: &str) -> bool {
    snapshot
        .participants
        .iter()
        .any(|p| p.identity_id == identity_id && p.active)
}

pub fn participant_id(snapshot: &MembershipSnapshot, identity_id: &str) -> String {
    snapshot
        .participants
        .iter()
        .find(|p| p.identity_id == identity_id)
        .unwrap()
        .participant_id
        .clone()
}

/// A Conversation that holds only the owner.
pub async fn empty_room(f: &SessionFixture, name: &str) -> String {
    f.room_of(name, &[]).await.0
}

/// The owner invites `party`. Returns the request, outcome and invitation ID.
pub async fn invite(
    f: &SessionFixture,
    cid: &str,
    party: &Party,
    id: &str,
) -> (MembershipRequest, MembershipOutcome, String) {
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, cid).await.unwrap().revision;
    let request = mreq(id, cid, revision, invite_change(&party.identity_id));
    let outcome = change(&mut owner, &request).await.unwrap();
    let MembershipOutcome::Invitation { invitation, .. } = &outcome else {
        panic!("invitation outcome expected")
    };
    assert_eq!(invitation.state, "pending");
    let invitation_id = invitation.invitation_id.clone();
    (request, outcome, invitation_id)
}

/// `party` joins through an invitation. Returns the join request and outcome.
pub async fn join(
    f: &SessionFixture,
    cid: &str,
    party: &Party,
    invitation_id: &str,
    id: &str,
) -> (MembershipRequest, MembershipOutcome) {
    let mut owner = f.app(&f.owner).await;
    let revision = snapshot(&mut owner, cid).await.unwrap().revision;
    let request = mreq(
        id,
        cid,
        revision,
        json!({"action":"join","invitation_id":invitation_id}),
    );
    let mut app = f.app(party).await;
    let outcome = change(&mut app, &request).await.unwrap();
    (request, outcome)
}

/// A room where the peer was invited and has joined.
pub async fn joined_room(f: &SessionFixture, name: &str) -> String {
    let cid = empty_room(f, name).await;
    let (_, _, invitation) = invite(f, &cid, &f.peer, &format!("{name}-room-invite")).await;
    join(f, &cid, &f.peer, &invitation, &format!("{name}-room-join")).await;
    cid
}

pub use crate::session_fixture::{membership_revision, remove, remove_at};
