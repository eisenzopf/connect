//! An observation may only refine the original operation. Cloned handles
//! share this guard. A fresh handle still requires an authorized status read.
use super::*;
use crate::canonical::ReplyBatch;
use crate::sdk::conversation_commands::Acknowledged;
use crate::sdk::worker::session_end;

pub(super) enum History {
    Record(Option<OperationRecordId>),
    Completed {
        record: Option<OperationRecordId>,
        fact: Box<Acknowledged>,
    },
    End(Box<session_end::Receipt>),
}

impl Operation<ReceiptAcknowledgement> {
    pub(in crate::sdk) fn helper_acknowledgement(&self) -> Result<Value> {
        let bad = || Error::request(ErrorKind::Protocol, Some(&self.reference.key), true);
        let history = self.history.lock().map_err(|_| bad())?;
        let History::Completed { fact, .. } = &*history else {
            return Err(bad());
        };
        let Acknowledged::Read(receipt) = fact.as_ref() else {
            return Err(bad());
        };
        serde_json::to_value(receipt).map_err(|_| bad())
    }
}

impl<T> Operation<T> {
    /// A live handle already has signed completion evidence. A restored
    /// handle learns it on the first authorized completed observation.
    pub(in crate::sdk) fn acknowledged(
        client: Client,
        reference: OperationReference<T>,
        fact: Acknowledged,
    ) -> Self {
        Self {
            client,
            reference,
            history: Arc::new(std::sync::Mutex::new(History::Completed {
                record: None,
                fact: Box::new(fact),
            })),
        }
    }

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
            History::Record(Some(_)) | History::Completed { .. } => return Err(bad()),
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
        let verify = matches!(key.command.as_str(), "message.read" | "conversation.close");
        if verify || record.is_some() {
            let observed = if verify {
                Acknowledged::from_status(&self.client, key, batch)?
            } else {
                None
            };
            let mut history = self.history.lock().map_err(|_| bad())?;
            let known = match &mut *history {
                History::Record(known) => known,
                History::Completed { record, fact } if observed.as_ref() == Some(fact.as_ref()) => {
                    record
                }
                _ => return Err(bad()),
            };
            if let Some(id) = &record {
                if known.as_ref().is_some_and(|old| old != id) {
                    return Err(bad());
                }
                *known = Some(id.clone());
            }
            if let History::Record(known) = &*history {
                if let Some(fact) = observed {
                    *history = History::Completed {
                        record: known.clone(),
                        fact: Box::new(fact),
                    };
                }
            }
        }
        Ok(record)
    }
}
