//! Deliberately malformed cold histories for the rank decoder.
use super::Connection;
pub(crate) fn seed(c: &Connection) {
    c.execute_batch(
        "CREATE TABLE journal(sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE);
         INSERT OR IGNORE INTO journal(id) VALUES('a'),('a'),('b'),('b');
         CREATE TABLE journal_retention(singleton INTEGER, floor INTEGER);
         INSERT INTO journal_retention VALUES(1, 1);
         CREATE TABLE durable_journal_facts(seq INTEGER PRIMARY KEY, ordinary_anchor INTEGER);
         INSERT INTO durable_journal_facts VALUES(1,0),(2,0),(3,2),(4,4);",
    )
    .unwrap();
}
pub(crate) fn regress(c: &Connection) {
    c.execute(
        "UPDATE durable_journal_facts SET ordinary_anchor=1 WHERE seq=4",
        [],
    )
    .unwrap();
}
pub(crate) fn gap(c: &Connection) {
    c.execute("DELETE FROM durable_journal_facts WHERE seq=2", [])
        .unwrap();
}
