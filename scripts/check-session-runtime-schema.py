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


def check_append_sql(writer):
    """Reject mutation clauses even when an UPSERT starts as a valid INSERT."""
    templates = re.findall(r'"INSERT INTO (durable_journal_\w+)', writer)
    if templates != ['durable_journal_facts', 'durable_journal_deliveries']:
        raise ValueError(f'Unexpected Session journal inserts {templates}')
    # This checks the writer source as well as the runtime destination and
    # order check. Bound payloads are never inspected or logged.
    # This module only appends and reads. Disallow the mutation keywords
    # regardless of the spelling or qualification of the destination.
    literals = '\n'.join(re.findall(r'"([^"]*)"', writer))
    sql = re.sub(r'/\*.*?\*/|--[^\n]*', ' ', literals, flags=re.S)
    if re.search(r'\b(?:CONFLICT|REPLACE|UPDATE|DELETE|INSERT\s+OR)\b', sql, re.I):
        raise ValueError('Unexpected mutable Session journal SQL')
    return templates


def check_sdp_custody(db):
    """Exercise the installed predicates in isolation from admission data."""
    sql = dict(db.execute("SELECT name,sql FROM sqlite_schema WHERE type='trigger'"))
    binding = sql.get("native_webrtc_ice_operation_binding", "")
    expected = "json_extract(o.intent_json,'$.payload.details.setup.protected_ref')=NEW.proposed_remote_offer"
    if expected not in binding or "$.payload.details.setup.sdp" in binding:
        raise ValueError("ICE operation must bind the exact protected reference")
    ref = 'sdp1_' + '1' * 64
    invalid = ['v=0', ref[:-1], ref[:-1] + 'g', ref + '0', 4, None]
    with sqlite3.connect(':memory:') as fixture:
        fixture.execute('CREATE TABLE operations(command_type TEXT, intent_json TEXT)')
        fixture.execute('CREATE TABLE connection_offers(offer_json TEXT)')
        fixture.execute('CREATE TABLE operation_effects(provider TEXT, observation_json TEXT)')
        for name in ('protected_initial_offer', 'protected_wire_sdp', 'protected_offer_changed',
                     'protected_replacement_descriptor', 'protected_replacement_changed'):
            if name not in sql:
                raise ValueError(f'Missing {name}')
            fixture.execute(sql[name])

        def attempt(table, args, allowed):
            placeholders = ','.join('?' for _ in args)
            statements = [f'INSERT INTO {table} VALUES ({placeholders})']
            # Install one valid row before testing UPDATE as well as INSERT.
            if table == 'connection_offers':
                statements.append('UPDATE connection_offers SET offer_json=?')
            if table == 'operation_effects':
                statements.append('UPDATE operation_effects SET provider=?, observation_json=?')
            for statement in statements:
                try:
                    changed = fixture.execute(statement, args).rowcount
                except sqlite3.IntegrityError:
                    if allowed:
                        raise
                else:
                    if not allowed or changed < 1:
                        raise ValueError(f'Unexpected protected description result for {statement}')

        def restart(setup, allowed=False):
            body = {'payload': {'action': 'ice-restart', 'details': {'setup': setup}}}
            attempt('operations', ('connection.update', json.dumps(body)), allowed)

        for value in [ref, *invalid]:
            body = {'substrate_setup': {'sdp': value}}
            attempt('connection_offers', (json.dumps(body),), value == ref)
            for provider in ('native-replacement-allocate', 'native-replacement-start'):
                for description, binding in ((value, ref), (ref, value)):
                    offer = {'substrate': 'websocket+webrtc', 'substrate_setup': {'sdp': description}}
                    stored = {'intent': {'offer': offer}, 'sdp_binding': binding}
                    attempt('operation_effects', (provider, json.dumps(stored)), value == ref)
            for command in ('connection.prepare', 'connection.offer'):
                attempt('operations', (command, json.dumps({'payload': body})), value == ref)
            restart({'protected_ref': value}, value == ref)
            restart({'protected_ref': ref, 'sdp': value})
        restart({})


def verify():
    lib = (STORE / 'src/lib.rs').read_text()
    migrations = re.findall(r'include_str!\(\s*"\.\./migrations/([^"]+)"', lib)
    # The final views live in the parent binding modules. Compile their
    # declarations in the same order as Store initialization. Trigger
    # rebinding is exercised by the installed Store tests.
    parents = (STORE / 'src/membership/journal/parent_schema.rs').read_text()
    signing = (STORE / 'src/peer_credentials/bindings.rs').read_text()
    base = re.search(r'const BASE: &str = include_str!\("\.\./\.\./\.\./migrations/([^"]+)"\)', parents)
    view = re.search(r'const VIEW_SQL:\s*&str\s*=\s*"([^"]+)"', signing)
    if not (base and view and 'c.execute_batch(BASE)' in parents
            and 'c.execute_batch(VIEW_SQL)' in signing
            and re.search(r'peer_credentials::bindings::install\(&tx\)\?;\s*'
                          r'membership::journal::parent_schema::install\(&tx\)\?;', lib)):
        raise ValueError('Missing installed parent bindings')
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
        db.create_function("connect_grant_covered", 3, no_live_authority)
        db.create_function("connect_grant_changes", 2, no_live_authority)
        db.create_function("connect_signing_bindings_v161", 1, no_live_authority)
        for name in migrations:
            db.executescript((STORE / 'migrations' / name).read_text())
        db.execute(view[1])
        db.executescript((STORE / 'migrations' / base[1]).read_text())
        db.executescript((STORE / 'src/runtime_sql_indexes/indexes.sql').read_text())
        actual = db.execute('PRAGMA user_version').fetchone()[0]
        if not version or int(version[1]) != actual or actual < 161:
            raise ValueError(f'Unexpected schema {actual}')
        check_sdp_custody(db)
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
        db.executescript((durable / 'migrations/014_installation_order.sql').read_text())
        db.executescript((durable / 'migrations/016_receipt_indexes.sql').read_text())
        for index, expected in [('journal_phases', ['original_seq']),
                                ('journal_conversation', ['tenant_k', 'conversation_k']),
                                ('journal_subject', ['tenant_k', 'subject_kind', 'subject_k'])]:
            keys = [row[2] for row in db.execute(f'PRAGMA index_info({index})')]
            if keys != expected:
                raise ValueError(f'Unexpected keys for {index}: {keys}')
        events = STORE / 'src/events'
        addressed = (events / 'device_inbox.rs').read_text()
        prefix = re.search(r'macro_rules! addressed\s*\{\s*\(\)\s*=>\s*\{\s*"(SELECT f\.seq,f\.subject_kind,[^"]+)"', addressed)
        if not prefix:
            raise ValueError('Missing original-address join for Session deliveries')
        for file, name, arity in [('session_inbox.rs', 'DELIVERY_QUERY', 9),
                                  ('publications/offers/history.rs', 'HISTORY', 3)]:
            suffix = re.search(r'const '+name+r': &str = concat!\(\s*device_inbox::addressed!\(\),\s*"([^"]+)"\s*\);',
                               (events / file).read_text())
            if not suffix:
                raise ValueError('Missing addressed Session event query '+name)
            sql = prefix[1] + suffix[1]
            params = (None,) * arity
            db.execute('EXPLAIN ' + sql, params)
            plan = [row[3] for row in db.execute('EXPLAIN QUERY PLAN '+sql, params)]
            if not any('SEARCH d ' in step and 'journal_inbox' in step for step in plan):
                raise ValueError('Missing recipient index seek for '+name)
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
        templates = check_append_sql(writer)
        for suffix in ('ON CONFLICT(seq) DO UPDATE SET body=excluded.body',
                       'On /* bypass */ Conflict DO NOTHING', 'UPDATE durable_journal_facts SET body=?',
                       '-- audit"\n"ON CONFLICT(seq) DO UPDATE SET body=excluded.body',
                       'UPDATE [durable_journal_facts] SET body=?',
                       'UPDATE main . durable_journal_facts SET body=?',
                       'DELETE FROM `durable_journal_facts`',
                       'INSERT OR REPLACE INTO durable_journal_deliveries VALUES (?)'):
            try:
                check_append_sql(writer + f'\n"{suffix}"')
            except ValueError:
                continue
            raise ValueError('The mutable journal counterexample was accepted')
        if db.execute("SELECT name FROM sqlite_schema WHERE type='trigger' AND tbl_name IN (?,?)",
                      templates).fetchone():
            raise ValueError('Unexpected Session journal trigger')
        print(f'Compiled both addressed Session readers and {len(provisioning)} provisioning queries. '
              'Found two append templates and no triggers on the journal tables.')
        print(f'Schema {actual}, {len(migrations) + 1} bootstrap scripts, {len(tables)} registered tables, '
              f'{len(RETIRED)} retired Session tables absent. Structural checks only.')
    finally:
        db.close()


if __name__ == '__main__':
    verify()
