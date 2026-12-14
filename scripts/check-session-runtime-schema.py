#!/usr/bin/env python3
"""Compile the fresh Store schema and check its Session cutover invariants."""
import json
from pathlib import Path
import re
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
STORE = ROOT / 'crates/connect-store'
RETIRED = {
    'sessions', 'session_participants', 'session_control', 'main_sessions',
    'session_presence_capabilities', 'session_bindings', 'session_reconnect_boundaries',
    'session_invitation_decisions', 'session_invitation_cancellations',
    'session_invitation_gateway_targets', 'session_invitation_targets',
    'session_invitation_sources', 'session_participant_facts',
    'session_started_facts', 'session_terminal_facts',
    'session_codec_targets', 'session_codec_batches',
    'session_reconnect_policy',
}
VIEWS = {
    'pending_session_invitations', 'session_connected_presence',
    'session_record_terminal_snapshot', 'session_terminal_event_snapshot',
}


def verify():
    lib = (STORE / 'src/lib.rs').read_text()
    migrations = re.findall(r'include_str!\(\s*"\.\./migrations/([^"]+)"', lib)
    version = re.search(r'pub const SCHEMA_VERSION: u32 = (\d+);', lib)
    registry = json.loads((STORE / 'src/authority_writer_boundary/footprints.json').read_text())
    db = sqlite3.connect(':memory:')
    try:
        # EXPLAIN resolves function names without reading an installation.
        # Any evaluation here would be an invalid source-only check.
        def no_live_authority(*_):
            raise RuntimeError("Session authorization evaluated during schema check")
        db.create_function("connect_session_source_v1", 2, no_live_authority)
        db.create_function("connect_session_original_v1", 5, no_live_authority)
        db.execute('PRAGMA foreign_keys=ON')
        for name in migrations:
            db.executescript((STORE / 'migrations' / name).read_text())
        db.executescript((STORE / 'src/runtime_sql_indexes/indexes.sql').read_text())
        actual = db.execute('PRAGMA user_version').fetchone()[0]
        if not version or int(version[1]) != actual or actual < 155:
            raise ValueError(f'Unexpected schema {actual}')
        tables = {name for name, in db.execute(
            "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        delta = tables.symmetric_difference(registry['all_tables'])
        if delta or tables & RETIRED:
            raise ValueError(f'Store table mismatch {delta}, retired {tables & RETIRED}')
        for table in tables:
            columns = {name for name, in db.execute('SELECT name FROM pragma_table_info(?)', (table,))}
            expected = set(registry['all_tables'][table]['columns'])
            if columns != expected:
                raise ValueError(f'{table} column mismatch {columns ^ expected}')
        for name, in db.execute("SELECT name FROM sqlite_schema WHERE type='view'"):
            if name in VIEWS:
                raise ValueError(f'Obsolete view {name}')
            db.execute('EXPLAIN SELECT * FROM "' + name.replace('"', '""') + '"')
        retired = '|'.join(sorted(RETIRED | VIEWS))
        reference = re.compile(r'\b(?:FROM|JOIN|INTO|UPDATE|REFERENCES|ON)\s+(?:main\.)?(?:' + retired + r')\b', re.I)
        for name, sql in db.execute("SELECT name,sql FROM sqlite_schema WHERE sql IS NOT NULL"):
            if reference.search(sql):
                raise ValueError(f'{name} references a retired table or view')
        for table in registry['tables']:
            if table['table'] not in tables or reference.search(json.dumps(table)):
                raise ValueError(f'Invalid authority footprint for {table["table"]}')
        if db.execute('PRAGMA foreign_key_check').fetchone():
            raise ValueError('Invalid foreign key')
        # Resolve the actual history reader against both Store and durable
        # DDL. EXPLAIN compiles the statement without executing a query.
        durable = ROOT / 'crates/connect-durable'
        db.executescript((durable / 'migrations/013_session_journal.sql').read_text())
        inbox = (STORE / 'src/events/session_inbox.rs').read_text()
        statement = re.search(r'"(SELECT f\.seq,f\.subject_kind,[^"]+)"', inbox)
        if not statement:
            raise ValueError('Missing addressed Session event query')
        db.execute('EXPLAIN ' + statement[1], (None,) * 5)
        admission = (STORE / 'src/session_admission.rs').read_text()
        provisioning = re.findall(r'"(SELECT [^"]+)"', admission)
        if not provisioning:
            raise ValueError('Missing provisioning queries')
        for query in provisioning:
            arity = max((int(i) for i in re.findall(r'\?(\d+)', query)), default=0)
            db.execute('EXPLAIN ' + query, (None,) * arity)
        # Validate the two statement templates independently of the runtime
        # cost trace. This does not constitute a measured statement count.
        writer = (durable / 'src/session_journal.rs').read_text()
        templates = re.findall(r'"INSERT INTO (durable_journal_\w+)', writer)
        if templates != ['durable_journal_facts', 'durable_journal_deliveries']:
            raise ValueError(f'Unexpected Session journal inserts {templates}')
        if db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name IN (?,?)",
                      templates).fetchone():
            raise ValueError('Unexpected Session journal trigger')
        print(f'Compiled the Session inbox and {len(provisioning)} provisioning queries. '
              'Found two append templates and no triggers on the journal tables.')
        print(f'Schema {actual}, {len(migrations)} bootstrap scripts, {len(tables)} registered tables, '
              f'{len(RETIRED)} retired Session tables absent. Structural checks only.')
    finally:
        db.close()


if __name__ == '__main__':
    verify()
