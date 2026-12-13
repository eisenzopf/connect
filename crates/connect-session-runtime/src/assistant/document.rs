//! The stored form of a [`Receipt`]: the bytes the durable store keeps as
//! the operation's outcome, which a replay answers with.
//!
//! A compact, versioned binary layout with no dependencies: one version
//! byte, one byte each for state, problem and phase, one flag byte for the
//! lifecycle, the generation, then length-prefixed strings. Decoding refuses
//! any other version, any unknown code, trailing bytes and a truncated
//! document.
use super::{Destination, Lifecycle, Problem, Receipt, ReceiptPhase, ReceiptState};

const VERSION: u8 = 1;

impl Receipt {
    /// The outcome bytes stored at the operation's finish.
    pub fn encode(&self) -> Vec<u8> {
        let l = self.lifecycle;
        let flags = [
            l.creation_admitted,
            l.creation_confirmed,
            l.export_admitted,
            l.delivery_confirmed,
            l.cleanup_admitted,
            l.cleanup_uncertain,
            l.closed,
        ]
        .iter()
        .enumerate()
        .fold(0u8, |bits, (i, set)| bits | (u8::from(*set) << i));
        let d = &self.destination;
        let mut out = Vec::with_capacity(32 + self.delivery.len() + d.conversation.len());
        out.push(VERSION);
        out.push(match self.state {
            ReceiptState::Pending => 0,
            ReceiptState::Delivered => 1,
            ReceiptState::Failed => 2,
            ReceiptState::Uncertain => 3,
        });
        out.push(match self.problem {
            None => 0,
            Some(Problem::Rejected) => 1,
            Some(Problem::Truncated) => 2,
            Some(Problem::Incomplete) => 3,
            Some(Problem::Unknown) => 4,
        });
        out.push(match self.phase {
            ReceiptPhase::Initialization => 0,
            ReceiptPhase::PostCreation => 1,
            ReceiptPhase::Update => 2,
        });
        out.push(flags);
        out.extend_from_slice(&d.generation.to_be_bytes());
        for text in [
            Some(self.delivery.as_str()),
            self.provider_ref.as_deref(),
            self.parent.as_deref(),
            Some(d.conversation.as_str()),
            Some(d.session.as_str()),
            Some(d.connection.as_str()),
        ] {
            match text {
                None => out.extend_from_slice(&u32::MAX.to_be_bytes()),
                Some(text) => {
                    let len = u32::try_from(text.len()).unwrap_or(u32::MAX - 1);
                    out.extend_from_slice(&len.to_be_bytes());
                    out.extend_from_slice(&text.as_bytes()[..len as usize]);
                }
            }
        }
        out
    }

    /// The receipt a stored outcome holds, or `None` if it is not one.
    pub fn decode(bytes: &[u8]) -> Option<Receipt> {
        let mut r = Reader(bytes);
        if r.byte()? != VERSION {
            return None;
        }
        let state = match r.byte()? {
            0 => ReceiptState::Pending,
            1 => ReceiptState::Delivered,
            2 => ReceiptState::Failed,
            3 => ReceiptState::Uncertain,
            _ => return None,
        };
        let problem = match r.byte()? {
            0 => None,
            1 => Some(Problem::Rejected),
            2 => Some(Problem::Truncated),
            3 => Some(Problem::Incomplete),
            4 => Some(Problem::Unknown),
            _ => return None,
        };
        let phase = match r.byte()? {
            0 => ReceiptPhase::Initialization,
            1 => ReceiptPhase::PostCreation,
            2 => ReceiptPhase::Update,
            _ => return None,
        };
        let flags = r.byte()?;
        if flags >> 7 != 0 {
            return None;
        }
        let bit = |i: u8| flags & (1 << i) != 0;
        let generation = u64::from_be_bytes(r.take(8)?.try_into().ok()?);
        let delivery = r.text()??;
        let provider_ref = r.text()?;
        let parent = r.text()?;
        let conversation = r.text()??;
        let session = r.text()??;
        let connection = r.text()??;
        if !r.0.is_empty() {
            return None;
        }
        Some(Receipt {
            delivery,
            state,
            problem,
            provider_ref,
            phase,
            parent,
            destination: Destination {
                conversation,
                session,
                connection,
                generation,
            },
            lifecycle: Lifecycle {
                creation_admitted: bit(0),
                creation_confirmed: bit(1),
                export_admitted: bit(2),
                delivery_confirmed: bit(3),
                cleanup_admitted: bit(4),
                cleanup_uncertain: bit(5),
                closed: bit(6),
            },
        })
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }
    fn byte(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    /// `Some(None)` for an absent string, `None` for a malformed one.
    fn text(&mut self) -> Option<Option<String>> {
        let len = u32::from_be_bytes(self.take(4)?.try_into().ok()?);
        if len == u32::MAX {
            return Some(None);
        }
        let bytes = self.take(len as usize)?;
        Some(Some(String::from_utf8(bytes.to_vec()).ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> Receipt {
        Receipt {
            delivery: "actx_1".into(),
            state: ReceiptState::Delivered,
            problem: None,
            provider_ref: Some("ref-1".into()),
            phase: ReceiptPhase::PostCreation,
            parent: None,
            destination: Destination {
                conversation: "cnv".into(),
                session: "ses".into(),
                connection: "con".into(),
                generation: 7,
            },
            lifecycle: Lifecycle {
                creation_admitted: true,
                creation_confirmed: true,
                export_admitted: true,
                delivery_confirmed: true,
                cleanup_admitted: false,
                cleanup_uncertain: false,
                closed: true,
            },
        }
    }

    #[test]
    fn a_receipt_survives_its_document() {
        let mut r = receipt();
        assert_eq!(Receipt::decode(&r.encode()), Some(r.clone()));
        r.state = ReceiptState::Failed;
        r.problem = Some(Problem::Truncated);
        r.parent = Some("actx_0".into());
        r.provider_ref = None;
        r.phase = ReceiptPhase::Update;
        r.lifecycle.cleanup_uncertain = true;
        assert_eq!(Receipt::decode(&r.encode()), Some(r));
    }

    #[test]
    fn a_document_that_is_not_a_receipt_is_refused() {
        let good = receipt().encode();
        assert_eq!(Receipt::decode(&[]), None);
        let mut other_version = good.clone();
        other_version[0] = 2;
        assert_eq!(Receipt::decode(&other_version), None);
        let mut bad_state = good.clone();
        bad_state[1] = 9;
        assert_eq!(Receipt::decode(&bad_state), None);
        let mut bad_flags = good.clone();
        bad_flags[4] |= 0x80;
        assert_eq!(Receipt::decode(&bad_flags), None);
        assert_eq!(Receipt::decode(&good[..good.len() - 1]), None);
        let mut trailing = good.clone();
        trailing.push(0);
        assert_eq!(Receipt::decode(&trailing), None);
        // A required string marked absent is refused.
        let mut absent = good;
        absent[13..17].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(Receipt::decode(&absent), None);
    }
}
