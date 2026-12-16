//! The opaque receipt exposed on the operation record. Replay reconstructs
//! this from the authenticated turn without consulting a second store.
use crate::{
    session_invitations::{Action, Offer, Reason, Request},
    session_invitees::Slots,
    Error, Result,
};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Details {
    Issue(Offer),
    Decision(Reason),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    version: u8,
    revision: u64,
    ended: bool,
    members: Vec<(i64, i64)>,
    details: Details,
}

impl Receipt {
    pub(crate) fn encode(
        request: &Request,
        revision: u64,
        ended: bool,
        slots: &Slots,
    ) -> Result<Vec<u8>> {
        let details = match &request.action {
            Action::Issue { offer, .. } => Details::Issue(offer.clone()),
            Action::Decline { reason, .. } | Action::Cancel { reason, .. } => {
                Details::Decision(reason.clone())
            }
        };
        let members = slots
            .iter()
            .map(|(key, slot)| (key.get(), slot.issue))
            .collect();
        serde_json::to_vec(&Self {
            version: 1,
            revision,
            ended,
            members,
            details,
        })
        .map_err(|_| Error::Storage)
    }
}
