//! One matching provider INSERT can consume the committed device proof.
//! The SQLite callback takes no locks and performs no database reads.
use connect_protocol::{Error, Result};
use rusqlite::{functions::FunctionFlags, Connection};
use std::cell::RefCell;

pub(super) struct Binding {
    pub sequence: i64,
    pub record: String,
    pub delivery: String,
    pub attempt: String,
    pub connection: String,
    pub generation: u64,
    pub conversation: String,
    pub session: String,
    pub identity: String,
    pub participant: String,
    pub epoch: u64,
    pub endpoint: String,
    pub credential: String,
}

thread_local! {
    static CURRENT: RefCell<Option<Binding>> = const { RefCell::new(None) };
}

struct Clear;
impl Drop for Clear {
    fn drop(&mut self) {
        CURRENT.take();
    }
}

impl Binding {
    pub(super) fn insert(self, write: impl FnOnce() -> Result<usize>) -> Result<usize> {
        if CURRENT.with_borrow(Option::is_some) {
            return Err(Error::forbidden());
        }
        let _clear = Clear;
        CURRENT.set(Some(self));
        let inserted = write()?;
        if CURRENT.with_borrow(Option::is_some) {
            return Err(Error::forbidden());
        }
        Ok(inserted)
    }
}

pub(crate) fn register(c: &Connection) -> Result<()> {
    c.create_scalar_function(
        "connect_assistant_ready_v1",
        13,
        FunctionFlags::SQLITE_UTF8,
        |args| {
            let matched = CURRENT.with_borrow(|bound| -> rusqlite::Result<bool> {
                let Some(b) = bound else {
                    return Ok(false);
                };
                let same =
                    |at: usize, expected: &str| args.get_raw(at).as_str().ok() == Some(expected);
                Ok(args.get::<i64>(0)? == b.sequence
                    && same(1, &b.record)
                    && same(2, &b.delivery)
                    && same(3, &b.attempt)
                    && same(4, &b.connection)
                    && args.get::<u64>(5)? == b.generation
                    && same(6, &b.conversation)
                    && same(7, &b.session)
                    && same(8, &b.identity)
                    && same(9, &b.participant)
                    && args.get::<u64>(10)? == b.epoch
                    && same(11, &b.endpoint)
                    && same(12, &b.credential))
            })?;
            if matched {
                CURRENT.take();
            }
            Ok(matched)
        },
    )
    .map_err(|_| Error::storage())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;

    fn binding() -> Binding {
        Binding {
            sequence: 11,
            record: "offer".into(),
            delivery: "receipt".into(),
            attempt: "attempt".into(),
            connection: "connection".into(),
            generation: 1,
            conversation: "room".into(),
            session: "session".into(),
            identity: "assistant".into(),
            participant: "participant".into(),
            epoch: 2,
            endpoint: "provider".into(),
            credential: "credential".into(),
        }
    }

    #[test]
    fn only_the_exact_ready_delivery_can_consume_the_assistant_reservation_once() {
        let db = Connection::open_in_memory().unwrap();
        register(&db).unwrap();
        let matches = |b: Binding| {
            db.query_row(
                "SELECT connect_assistant_ready_v1(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
                params![
                    b.sequence,
                    b.record,
                    b.delivery,
                    b.attempt,
                    b.connection,
                    b.generation,
                    b.conversation,
                    b.session,
                    b.identity,
                    b.participant,
                    b.epoch,
                    b.endpoint,
                    b.credential
                ],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
        };
        assert!(!matches(binding()));
        binding()
            .insert(|| {
                assert!(!matches(Binding {
                    record: "different".into(),
                    ..binding()
                }));
                assert!(!matches(Binding {
                    identity: "other".into(),
                    ..binding()
                }));
                assert!(!matches(Binding {
                    participant: "replacement".into(),
                    ..binding()
                }));
                assert!(!matches(Binding {
                    generation: 2,
                    ..binding()
                }));
                assert!(!matches(Binding {
                    epoch: 3,
                    ..binding()
                }));
                assert!(!matches(Binding {
                    sequence: 10,
                    ..binding()
                }));
                assert!(!matches(Binding {
                    endpoint: "rerouted".into(),
                    ..binding()
                }));
                assert!(matches(binding()));
                assert!(!matches(binding()));
                Ok(1)
            })
            .unwrap();
        assert!(binding().insert(|| Ok(1)).is_err());
        assert!(binding().insert(|| Err(Error::storage())).is_err());
        assert!(!matches(binding()));
    }
}
