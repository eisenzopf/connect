//! One row and one row change as the ledger triggers write them.
//!
//! A trigger compares SQLite's encoding of OLD and NEW with the expected text
//! byte for byte. Formatting the expected values touches no table, so it is
//! done here; what only SQLite formats (a REAL, text with a NUL) goes there.
use connect_protocol::{Error, Result};
use rusqlite::{types::Value, Connection};
use std::fmt::Write;

/// The SQL expression for one value, also used for a trigger's columns. TEXT
/// is compared byte for byte, including JSON whitespace and key order. The
/// concatenation strips only SQLite's JSON subtype, never parses TEXT as JSON.
pub(super) fn typed(value: &str) -> String {
    format!(
        "json_array(typeof({value}),CASE typeof({value}) WHEN 'text' THEN {value}||'' WHEN 'blob' THEN hex({value}) ELSE {value} END)"
    )
}

pub(super) fn row(c: &Connection, values: &[Value]) -> Result<String> {
    if let Some(encoded) = plain(values) {
        return Ok(encoded);
    }
    let columns: Vec<_> = (1..=values.len())
        .map(|index| typed(&format!("?{index}")))
        .collect();
    c.prepare_cached(&format!("SELECT json_array({})", columns.join(",")))
        .and_then(|mut statement| {
            statement.query_row(rusqlite::params_from_iter(values), |row| row.get(0))
        })
        .map_err(|_| Error::storage())
}

/// `json_array(json(old),json(new))` of two encoded rows.
pub(super) fn change(old: Option<&str>, new: &str) -> String {
    format!("[{},{new}]", old.unwrap_or("null"))
}

fn plain(values: &[Value]) -> Option<String> {
    let mut out = String::from("[");
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        match value {
            Value::Null => out.push_str("[\"null\",null]"),
            Value::Integer(value) => write!(out, "[\"integer\",{value}]").ok()?,
            Value::Text(value) => {
                out.push_str("[\"text\",\"");
                text(&mut out, value)?;
                out.push_str("\"]");
            }
            Value::Blob(value) => {
                out.push_str("[\"blob\",\"");
                for byte in value {
                    write!(out, "{byte:02X}").ok()?;
                }
                out.push_str("\"]");
            }
            Value::Real(_) => return None,
        }
    }
    out.push(']');
    Some(out)
}
fn text(out: &mut String, value: &str) -> Option<()> {
    for character in value.chars() {
        match character {
            '\0' => return None,
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\u{c}' => out.push_str("\\f"),
            '\r' => out.push_str("\\r"),
            ..='\u{1f}' => write!(out, "\\u{:04x}", character as u32).ok()?,
            _ => out.push(character),
        }
    }
    Some(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn by_sqlite(c: &Connection, values: &[Value]) -> String {
        let columns: Vec<_> = (1..=values.len())
            .map(|index| typed(&format!("?{index}")))
            .collect();
        let sql = format!("SELECT json_array({})", columns.join(","));
        c.query_row(&sql, rusqlite::params_from_iter(values), |row| row.get(0))
            .unwrap()
    }

    #[test]
    fn rows_are_encoded_exactly_as_sqlite_encodes_them() {
        let c = Connection::open_in_memory().unwrap();
        let mut values = vec![
            Value::Null,
            Value::Integer(0),
            Value::Integer(-1),
            Value::Integer(i64::MAX),
            Value::Integer(i64::MIN),
            Value::Real(0.1),
            Value::Real(1e300),
            Value::Blob(Vec::new()),
            Value::Blob((0..=255).collect()),
            Value::Text(String::new()),
            Value::Text("null".into()),
            Value::Text("a\0b".into()),
            Value::Text(r#" {"b":[1, 2.50],"a":"é\/"} "#.into()),
            Value::Text("é \u{7f}\u{80}\u{2028}\u{ffff}\u{1f600}'`/<&".into()),
        ];
        values.extend((1..=0x7f_u8).map(|byte| Value::Text(char::from(byte).into())));
        for value in &values {
            let one = std::slice::from_ref(value);
            assert_eq!(row(&c, one).unwrap(), by_sqlite(&c, one), "{value:?}");
        }
        values.truncate(100);
        let new = row(&c, &values).unwrap();
        assert_eq!(new, by_sqlite(&c, &values));
        // Only a REAL and a NUL need SQLite.
        assert!(plain(&values).is_none());
        values.retain(|value| plain(std::slice::from_ref(value)).is_some());
        assert_eq!(values.len(), 97);

        let old = row(&c, &values[..3]).unwrap();
        for old in [None, Some(old.as_str())] {
            let expected: String = c
                .query_row(
                    "SELECT json_array(json(?1),json(?2))",
                    rusqlite::params![old, new],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(change(old, &new), expected);
        }
    }
}
