//! One routed incoming call. Its Session is named after the call itself, so
//! the same call arriving again finds the Session it already has, and the
//! route credential's invitation and the assistant's acceptance reach the
//! Session owner as one request that is saved by one append or not at all.
//! Nothing here reads the caller's number: it selects nothing.
use super::*;
use crate::runtime_membership::RouteClaim;
use crate::RuntimeSessionAdmission;
use sha2::{Digest, Sha256};

/// The longest signalling value a name accepts. A Call-ID or a tag beyond it
/// is refused before anything is looked up.
const NAME_PART_MAX: usize = 256;

/// What makes two INVITEs the same call: the trunk they arrived on, the
/// Call-ID with the caller's tag, and the number that was dialled. The
/// caller's own number is no part of it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IncomingCallName {
    session: String,
}

impl IncomingCallName {
    /// `trunk` is the route's trunk reference from protected configuration.
    /// `call_id`, `from_tag` and `dialled` come from the INVITE.
    pub fn new(trunk: &str, call_id: &str, from_tag: &str, dialled: &str) -> Result<Self> {
        let mut digest = Sha256::new();
        digest.update(b"connect/routed-incoming-call/v1");
        for part in [trunk, call_id, from_tag, dialled] {
            if part.is_empty()
                || part.len() > NAME_PART_MAX
                || part.bytes().any(|b| b.is_ascii_control())
            {
                return Err(invalid("An incoming call needs a bounded name"));
            }
            // Length first: no two different names share one input.
            digest.update((part.len() as u64).to_le_bytes());
            digest.update(part.as_bytes());
        }
        Ok(Self {
            session: format!("rin-{}", hex::encode(digest.finalize())),
        })
    }

    /// A leg whose signalling carries no call name is its own call.
    fn unnamed() -> Self {
        Self {
            session: uuid::Uuid::new_v4().to_string(),
        }
    }

    /// The Session this call opens, and nothing else, has this id.
    pub fn session_id(&self) -> &str {
        &self.session
    }
}

/// Both commands of one routed call, each admitted on its own credential
/// under the same directory hold. Only the issuing Store can create one.
pub struct RuntimeRoutedAdmission {
    commands: [(RuntimeSessionAdmission, Request); 2],
}

impl RuntimeRoutedAdmission {
    /// The invitation by the route credential, then the assistant's answer.
    pub fn commands(&self) -> &[(RuntimeSessionAdmission, Request); 2] {
        &self.commands
    }

    pub fn current(&self) -> bool {
        self.commands.iter().all(|(proof, _)| proof.current())
    }
}

/// Gives the claimed place back on every way out that did not settle it.
struct Claimed<'a> {
    store: &'a Store,
    session: &'a str,
}

impl Drop for Claimed<'_> {
    fn drop(&mut self) {
        if let Ok(owner) = self.store.require_runtime_owner() {
            let _ = owner.memberships.settle_route(self.session);
        }
    }
}

impl Store {
    /// Admit one unauthenticated SIP/WebRTC connection through an explicit
    /// administrator-configured route. The route credential remains the
    /// authority; signaling metadata and caller ID never select an identity or
    /// conversation.
    pub fn admit_routed_inbound_session(
        &self,
        route_credential_id: &str,
        conversation_id: &str,
        assistant_identity_id: &str,
    ) -> Result<RoutedInboundSession> {
        self.admit_routed_inbound_call(
            route_credential_id,
            conversation_id,
            assistant_identity_id,
            &IncomingCallName::unnamed(),
        )
    }

    /// The same admission for a call that has a name. Called again with the
    /// same name it returns the Session the first call made and writes
    /// nothing; after that Session has ended it answers `gone`.
    pub fn admit_routed_inbound_call(
        &self,
        route_credential_id: &str,
        conversation_id: &str,
        assistant_identity_id: &str,
        call: &IncomingCallName,
    ) -> Result<RoutedInboundSession> {
        // A restored copy shares the carrier account with its original and
        // takes no call of its own until an operator says so.
        self.require_provider_account()?;
        let (actor, assistant) = {
            let c = self.connection()?;
            crate::authority_facts::steady(&c, |tx| {
                let actor = crate::identity::actor_from_connection(tx, route_credential_id)?;
                actor.require("session_invite")?;
                let room =
                    crate::conversations::authorized_conversation(tx, &actor, conversation_id)?;
                if room.closed
                    || !room
                        .participants
                        .iter()
                        .any(|id| id == assistant_identity_id)
                    || !actor.permits_recipient(assistant_identity_id)
                {
                    return Err(Error::forbidden());
                }
                let assistant = self.routed_assistant(
                    tx,
                    conversation_id,
                    assistant_identity_id,
                    &actor.identity_id,
                )?;
                assistant.require("session.accept")?;
                if !assistant.permits_recipient(&actor.identity_id) {
                    return Err(Error::forbidden());
                }
                Ok((actor, assistant))
            })?
        };
        let sid = call.session_id();
        let admitted = |session: Session| {
            if session.conversation_id != conversation_id
                || session.initiator_id != actor.identity_id
                || session.participant_id != assistant_identity_id
                || !matches!(session.state.as_str(), "accepted" | "ready" | "active")
            {
                return Err(Error::forbidden());
            }
            Ok(RoutedInboundSession {
                session,
                credential_id: actor.credential_id.clone(),
                caller_identity_id: actor.identity_id.clone(),
            })
        };
        let owner = self.require_runtime_owner()?;
        match owner.memberships.claim_route(sid, route_credential_id)? {
            RouteClaim::Admitted(session) => return admitted(session),
            RouteClaim::Reserved => {}
        }
        let _claimed = Claimed {
            store: self,
            session: sid,
        };
        let command = |prefix: &str, action| Request {
            operation_id: format!("{prefix}-{sid}"),
            conversation_id: conversation_id.into(),
            session_id: sid.into(),
            by_participant: None,
            expected_revision: matches!(action, Action::Accept { .. }).then_some(0),
            action,
        };
        let caps = serde_json::json!({"audio":["opus","g.711-mu","g.711-a"]});
        let saved = self
            .routed_admission(
                route_credential_id,
                command(
                    "route-invite",
                    Action::Invite {
                        participants: vec![assistant_identity_id.into()],
                        medium: "voice".into(),
                        intent: "incoming-call".into(),
                        capabilities: caps.clone(),
                    },
                ),
                &assistant.credential_id,
                command("route-accept", Action::Accept { capabilities: caps }),
            )
            .and_then(|pair| self.run_routed_admission(pair));
        // What the Session owner published decides, also after an answer that
        // was lost on the way back: the call is admitted, has ended, or left
        // nothing. A call that left nothing gives its place back.
        let current = owner.memberships.routed_session(sid);
        match (saved, current) {
            (Ok(()), Ok(session)) if terminal(&session.state) => {
                Err(Error::new("gone", "The call has ended"))
            }
            (Ok(()), Ok(session)) => admitted(session),
            (Ok(()), Err(_)) => Err(Error::forbidden()),
            (Err(error), Ok(session)) if !terminal(&session.state) => {
                admitted(session).map_err(|_| error)
            }
            (Err(error), _) => Err(error),
        }
    }

    /// One read hold on the conversation for both commands. No SQL handle
    /// crosses the dispatch to the Session owner.
    fn routed_admission(
        &self,
        route_credential_id: &str,
        invite: Request,
        assistant_credential_id: &str,
        accept: Request,
    ) -> Result<RuntimeRoutedAdmission> {
        let wait = crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT);
        let (directory, held) = self.hold_runtime_directory(&invite.conversation_id, &wait)?;
        let admit = |credential: &str, mut request: Request| {
            request.normalize()?;
            let (metadata, witness) = self.session_credential(credential, &wait)?;
            directory.command(&metadata, &request)?;
            let proof = RuntimeSessionAdmission::bind(
                directory.clone(),
                &metadata,
                witness,
                held.clone(),
                None,
                Some(&request),
                None,
            )?;
            Ok::<_, Error>((proof, request))
        };
        let invite = admit(route_credential_id, invite)?;
        let accept = admit(assistant_credential_id, accept)?;
        wait.check()?;
        Ok(RuntimeRoutedAdmission {
            commands: [invite, accept],
        })
    }
}

fn terminal(state: &str) -> bool {
    matches!(state, "ended" | "rejected" | "cancelled" | "failed")
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn the_same_call_has_one_name_and_every_part_of_it_counts() {
        let name = |parts: [&str; 4]| {
            IncomingCallName::new(parts[0], parts[1], parts[2], parts[3])
                .unwrap()
                .session_id()
                .to_owned()
        };
        let call = ["trunk-a", "a84b4c76e66710@pbx", "1928301774", "+15550100"];
        assert_eq!(name(call), name(call));
        assert!(name(call).starts_with("rin-"));
        connect_protocol::transitions::id(&name(call)).unwrap();
        connect_protocol::transitions::id(&format!("route-invite-{}", name(call))).unwrap();
        let mut seen = std::collections::HashSet::from([name(call)]);
        for part in 0..4 {
            let mut other = call;
            other[part] = "different";
            assert!(seen.insert(name(other)), "part {part} must change the name");
        }
        // Moving a byte from one part to the next is another call.
        assert!(seen.insert(name(["trunk-", "aa84b4c76e66710@pbx", call[2], call[3]])));
    }

    #[test]
    fn a_name_refuses_empty_oversize_and_control_bytes() {
        let long = "x".repeat(NAME_PART_MAX + 1);
        let fits = "x".repeat(NAME_PART_MAX);
        IncomingCallName::new(&fits, &fits, &fits, &fits).unwrap();
        for bad in ["", long.as_str(), "line\r\nbreak", "nul\0"] {
            for part in 0..4 {
                let mut parts = ["trunk", "call", "tag", "+15550100"];
                parts[part] = bad;
                assert_eq!(
                    IncomingCallName::new(parts[0], parts[1], parts[2], parts[3])
                        .unwrap_err()
                        .code,
                    "invalid-request"
                );
            }
        }
    }

    #[test]
    fn a_leg_without_a_call_name_is_its_own_call() {
        assert_ne!(IncomingCallName::unnamed(), IncomingCallName::unnamed());
    }
}
