//! What one connection may send and receive over RTP. The Session, its offer,
//! the person's answer and the endpoint set the ceiling. The connection's own
//! negotiation decides which media and directions it has within that ceiling.
use super::*;

#[derive(Clone, PartialEq)]
pub(super) struct NegotiatedRtp {
    sends: BTreeSet<EstablishedRtpFormat>,
    receives: BTreeSet<EstablishedRtpFormat>,
}

impl NegotiatedRtp {
    /// The person's signed offer names every stream they send. They receive
    /// what that offer names, and what a later offer added once they signed
    /// its answer.
    pub(super) fn of(view: &PeerConnectionProjection) -> Self {
        let enabled = session_media_formats(view);
        let offered = |one_way: &str| {
            view.offer["streams_offered"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|s| s["direction"] == one_way || s["direction"] == "sendrecv")
                .filter_map(|s| s["kind"].as_str())
                .collect::<BTreeSet<_>>()
        };
        let added = view.session_lifetime.answered_media();
        let sent = offered("sendonly");
        let received = offered("recvonly");
        let within = |allowed: &dyn Fn(&str) -> bool| {
            enabled
                .iter()
                .filter(|format| allowed(&format.medium))
                .cloned()
                .collect()
        };
        Self {
            sends: within(&|medium| sent.contains(medium)),
            receives: within(&|medium| received.contains(medium) || added.contains(medium)),
        }
    }
    /// Hold only the formats one route uses in its one direction.
    pub(super) fn select(
        &mut self,
        receives: bool,
        formats: &BTreeSet<EstablishedRtpFormat>,
    ) -> Result<()> {
        let (used, other) = if receives {
            (&mut self.receives, &mut self.sends)
        } else {
            (&mut self.sends, &mut self.receives)
        };
        if !formats.is_subset(used) {
            return Err(Error::forbidden());
        }
        used.clone_from(formats);
        other.clear();
        Ok(())
    }
    pub(super) fn covered_by(&self, current: &Self) -> bool {
        self.sends.is_subset(&current.sends) && self.receives.is_subset(&current.receives)
    }
    pub(super) fn contains(&self, format: &EstablishedRtpFormat) -> bool {
        self.sends.contains(format) || self.receives.contains(format)
    }
    pub(super) fn formats(&self) -> impl Iterator<Item = &EstablishedRtpFormat> {
        self.sends.union(&self.receives)
    }
}
