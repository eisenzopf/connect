//! An observation may only refine the original operation. Cloned handles
//! share this guard. A fresh handle still requires an authorized status read.
use super::*;
use crate::canonical::ReplyBatch;
use crate::sdk::worker::session_end;

pub(super) enum History {
    Record(Option<OperationRecordId>),
    End(Box<session_end::Receipt>),
}

impl<T> Operation<T> {
    pub(in crate::sdk) fn remember_end(&self, receipt: session_end::Receipt) -> Result<()> {
        let bad = || Error::request(ErrorKind::Protocol, Some(&self.reference.key), false);
        let mut history = self.history.lock().map_err(|_| bad())?;
        match &mut *history {
            History::Record(None) => *history = History::End(Box::new(receipt)),
            History::End(prior) => {
                if !prior.observe(receipt) {
                    return Err(bad());
                }
            }
            History::Record(Some(_)) => return Err(bad()),
        }
        Ok(())
    }

    pub(super) fn remember_status(
        &self,
        batch: &ReplyBatch,
        record: Option<&str>,
    ) -> Result<Option<OperationRecordId>> {
        let key = &self.reference.key;
        if key.command == "session.end" {
            let (receipt, terminal) = session_end::check(key, batch, None)?;
            let record = receipt.record.clone();
            self.remember_end(receipt)?;
            if let Some(terminal) = terminal {
                self.client.shared.retire_session(terminal)?;
            }
            return Ok(Some(record));
        }
        let bad = || Error::request(ErrorKind::Protocol, None, false);
        let record = record
            .map(str::parse::<OperationRecordId>)
            .transpose()
            .map_err(|_| bad())?;
        if let Some(record) = &record {
            let mut history = self.history.lock().map_err(|_| bad())?;
            let History::Record(known) = &mut *history else {
                return Err(bad());
            };
            if known.as_ref().is_some_and(|old| old != record) {
                return Err(bad());
            }
            *known = Some(record.clone());
        }
        Ok(record)
    }
}
