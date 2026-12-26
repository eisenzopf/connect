//! What one connection may send and receive over RTP. The Session, its offer,
//! the person's answer and the endpoint set the ceiling. The connection's own
//! negotiation decides which media and directions it has within that ceiling.
use super::*;

#[derive(Clone, PartialEq)]
pub(super) struct NegotiatedRtp {
    /// The ceiling when this was read.
    enabled: BTreeSet<EstablishedRtpFormat>,
    /// What the person's own signed offer sends and receives, or the formats
    /// one route selected.
    sends: BTreeSet<EstablishedRtpFormat>,
    receives: BTreeSet<EstablishedRtpFormat>,
}

impl NegotiatedRtp {
    pub(super) fn of(view: &PeerConnectionProjection) -> Self {
        let enabled = session_media_formats(view);
        let offered = |one_way: &str| {
            let media = view.offer["streams_offered"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|s| s["direction"] == one_way || s["direction"] == "sendrecv")
                .filter_map(|s| s["kind"].as_str())
                .collect::<BTreeSet<_>>();
            enabled
                .iter()
                .filter(|format| media.contains(&*format.medium))
                .cloned()
                .collect()
        };
        let (sends, receives) = (offered("sendonly"), offered("recvonly"));
        Self {
            enabled,
            sends,
            receives,
        }
    }
    /// The person's own offer, or a later one whose answer they signed. An
    /// answer counts at once, also for a read sealed just before it.
    fn receives(&self, format: &EstablishedRtpFormat, connection: &SessionLifetime) -> bool {
        self.receives.contains(format)
            || self.enabled.contains(format) && connection.answered(&format.medium)
    }
    /// Hold only the formats one route uses in its one direction.
    pub(super) fn select(
        &mut self,
        receives: bool,
        formats: &BTreeSet<EstablishedRtpFormat>,
        connection: &SessionLifetime,
    ) -> Result<()> {
        let allowed = |format| {
            if receives {
                self.receives(format, connection)
            } else {
                self.sends.contains(format)
            }
        };
        if !formats.iter().all(allowed) {
            return Err(Error::forbidden());
        }
        let (used, other) = if receives {
            (&mut self.receives, &mut self.sends)
        } else {
            (&mut self.sends, &mut self.receives)
        };
        used.clone_from(formats);
        other.clear();
        self.enabled.clone_from(formats);
        Ok(())
    }
    pub(super) fn covered_by(&self, current: &Self, connection: &SessionLifetime) -> bool {
        self.sends.is_subset(&current.sends)
            && self
                .receives
                .iter()
                .all(|format| current.receives(format, connection))
    }
    /// Used in either direction, for a peer that names only the format.
    pub(super) fn uses(&self, format: &EstablishedRtpFormat, connection: &SessionLifetime) -> bool {
        self.sends.contains(format) || self.receives(format, connection)
    }
    pub(super) fn formats(&self) -> impl Iterator<Item = &EstablishedRtpFormat> {
        self.sends.union(&self.receives)
    }
}
