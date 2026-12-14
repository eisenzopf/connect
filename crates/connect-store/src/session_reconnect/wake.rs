//! Explicit administrative inspection reads the resident owner only.
//! Normal execution consumes the coalescing deadline queue directly.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reconnect {
    Idle,
    At { millis: i64, claim: bool },
    Ended { conversation: String },
}

impl Store {
    pub fn reconnect_seed(&self, after: &str) -> Result<Vec<String>> {
        Ok(self.session_media()?.subjects(after, 64))
    }
    pub fn session_reconnect_page(&self, after: &str) -> Result<(String, Vec<(String, String)>)> {
        let owner = self.session_media()?;
        let page = owner.subjects(after, 64);
        let next = page.last().cloned().unwrap_or_default();
        let work = page
            .into_iter()
            .filter_map(|sid| {
                let status = owner.status(&sid)?;
                (!status.terminal && !status.connected && status.deadline.is_some_and(expired))
                    .then_some((status.conversation, sid))
            })
            .collect();
        Ok((next, work))
    }
    pub fn reconnect_observation(&self, sid: &str) -> Result<(Reconnect, Option<String>)> {
        let owner = self.session_media()?;
        let Some(status) = owner.status(sid) else {
            return Ok((Reconnect::Idle, None));
        };
        if status.terminal {
            return Ok((
                Reconnect::Ended {
                    conversation: status.conversation.clone(),
                },
                Some(status.conversation),
            ));
        }
        owner.wake(sid);
        Ok((
            status
                .deadline
                .map_or(Reconnect::Idle, |millis| Reconnect::At {
                    millis,
                    claim: false,
                }),
            None,
        ))
    }
    pub fn reconnect_turn(&self, sid: &str) -> Result<Reconnect> {
        self.reconnect_observation(sid).map(|(turn, _)| turn)
    }
    pub fn reconcile_session_reconnect(&self, cid: &str, sid: &str) -> Result<bool> {
        let media = self.session_media()?;
        let status = media
            .status(sid)
            .filter(|v| v.conversation == cid)
            .ok_or_else(Error::forbidden)?;
        media.wake(sid);
        Ok(status.terminal)
    }
}
