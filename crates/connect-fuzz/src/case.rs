//! The replay file. A case is everything a driver needs to repeat a run: the
//! room and the ordered steps. A failing case is this one small JSON file.
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const FORMAT: u32 = 1;

/// Steps whose `kind` starts with `@` are driver actions, not wire commands.
pub const CONNECT: &str = "@connect";
/// Like `@connect`, but the connection is offered as a handoff preparation:
/// isolated until a handoff names it.
pub const PREPARE: &str = "@prepare";
pub const REVOKE: &str = "@revoke";
pub const KILL: &str = "@kill";
/// The actors listed under `speakers` send audible audio from every ready
/// connection for `ms` milliseconds while every actor listens. The outcome
/// names who heard something. All speakers at once is how a call starts; one
/// speaker alone is an audience probe (check C6).
pub const TALK: &str = "@talk";
/// The host invites this consultant into the Session and the consultant
/// accepts. Consultants are in the conversation from the start, but outside
/// the Session until this step.
pub const ADMIT: &str = "@admit";
/// The actor moves `connection` to its second device: the move command with
/// `retained_connid` from the payload, then the new device allocates, starts
/// its media, proves that it decodes and confirms. The payload's `as` is the
/// name later steps use for the new connection (the server chooses the real
/// one). The outcome is the move operation's final record.
pub const MOVE: &str = "@move";
/// The host adds data to the Session's media (a data case's first step).
pub const DATA: &str = "@data";
/// The actor's device reads what has arrived so far. The payload's `await`
/// lists message names it waits for, at most `ms`. The outcome lists every
/// message that reached any device of this actor since the case began.
pub const INBOX: &str = "@inbox";
/// The host sends chat messages until the installation answers that its
/// journal is full. Only in a case with `journal`.
pub const FILL: &str = "@fill";
/// The actor's device closes its transport without a word (no command).
pub const DROP: &str = "@drop";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Transport {
    Http,
    Signed,
}

/// Which revision the step sends. `Current` is read by the driver just
/// before sending; the others are deliberate mistakes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Rev {
    None,
    Current,
    Stale,
    Future,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    /// 0 is the host, 1 the guest, 2 and up the extra members.
    pub actor: usize,
    pub transport: Transport,
    /// Wire command name, or a driver action starting with `@`.
    pub kind: String,
    /// Payload as sent. Strings may hold placeholders the driver resolves:
    /// `$p<N>` the participant ID of actor N, `$record:<operation>` the record
    /// ID an earlier operation was answered with.
    #[serde(default)]
    pub payload: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    pub revision: Rev,
    /// Sent together with the next step, without waiting for this answer.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub with_next: bool,
}

impl Step {
    pub fn is_wire(&self) -> bool {
        !self.kind.starts_with('@')
    }
    /// The business intent the contract hashes: all but who and how.
    pub fn same_intent(&self, other: &Step) -> bool {
        self.kind == other.kind
            && self.payload == other.payload
            && self.connection == other.connection
            && self.revision == other.revision
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub format: u32,
    pub seed: u64,
    /// Members beside host and guest.
    pub extras: usize,
    /// People added with the role "consultant" after the room was made; they
    /// are the last actors. Each joins the Session by an `@admit` step.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub consultants: usize,
    /// Actors whose credential lacks the movement commands.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unscoped: Vec<usize>,
    /// Every device can carry data and offers a data stream `<conn>-data`
    /// beside its voice.
    #[serde(default, skip_serializing_if = "is_false")]
    pub data: bool,
    /// The installation is restarted with this journal limit before the
    /// first step (the room and its accepted invitation exist by then).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub journal: Option<u64>,
    pub steps: Vec<Step>,
}

fn is_false(flag: &bool) -> bool {
    !*flag
}
fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Case {
    pub fn actors(&self) -> usize {
        2 + self.extras + self.consultants
    }
    /// True for the actors added as consultants.
    pub fn is_consultant(&self, actor: usize) -> bool {
        actor >= 2 + self.extras
    }
    pub fn to_json(&self) -> String {
        let mut text = serde_json::to_string_pretty(self).unwrap_or_default();
        text.push('\n');
        text
    }
    pub fn from_json(text: &str) -> Result<Self, String> {
        let case: Case = serde_json::from_str(text).map_err(|error| error.to_string())?;
        if case.format != FORMAT {
            return Err(format!("replay format {} is not {FORMAT}", case.format));
        }
        if let Some(step) = case.steps.iter().find(|step| step.actor >= case.actors()) {
            return Err(format!("actor {} is not in the room", step.actor));
        }
        Ok(case)
    }
}

/// The connection and stream names an actor's n-th connection uses.
pub fn connection_name(actor: usize, index: usize) -> String {
    format!("a{actor}-c{index}")
}
pub fn data_stream_name(connection: &str) -> String {
    format!("{connection}-data")
}
pub fn stream_name(connection: &str) -> String {
    format!("{connection}-voice")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_case_survives_its_file() {
        let case = crate::generate(3, &crate::Profile::default());
        assert_eq!(Case::from_json(&case.to_json()).as_ref(), Ok(&case));
    }
    #[test]
    fn another_format_or_a_stranger_is_refused() {
        let mut case = crate::generate(3, &crate::Profile::default());
        case.format = 99;
        assert!(Case::from_json(&case.to_json()).is_err());
        case.format = FORMAT;
        case.steps[0].actor = 40;
        assert!(Case::from_json(&case.to_json()).is_err());
    }
}
