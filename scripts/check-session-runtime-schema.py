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


def check_offer_history(reader):
    """Resync discloses addressed lifetimes, while cursor paging reads the journal."""
    if re.search(r'\b(?:SELECT|durable_journal_\w+|prepare(?:_cached)?|query(?:_\w+)?)\b|\baddressed\s*!', reader, re.I):
        raise ValueError('SQL lookup in the offer snapshot reader')
    if not all(marker in reader for marker in (
            '.retired_device_offers(', 'bound.previous', 'device_inbox::authorized(',
            'private_consultation::visible(')):
        raise ValueError('Missing addressed lifetime or current offer authority check')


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
    # A third INSERT can use different case, comments, a quoted table or
    # an existing SQL template. Check the execution sites as well as names.
    if len(re.findall(r'\bINSERT\b', sql, re.I)) != len(templates):
        raise ValueError('Additional Session journal INSERT')
    calls = re.findall(r'\bexecute\s*\(\s*sqlite\s*,', writer)
    if len(calls) != 2:
        raise ValueError('Expected exactly two Session journal execute sites')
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


def creator_guards(parents):
    """Read the actual generated guard bodies and pin the four covered events."""
    section = parents.split('fn programs()', 1)[1].split('let mut references', 1)[0]
    flat = re.sub(r'\s+', '', section)
    for expected in (
        'for(suffix,event)in[("insert","INSERT"),("tenant","UPDATEOFtenant_id")]',
        'for(suffix,event,changed)in[("delete","DELETE","1"),("move","UPDATEOFid,tenant_id","(NEW.idISNOTOLD.idORNEW.tenant_idISNOTOLD.tenant_id)")]',
    ):
        if expected not in flat.replace(',]', ']').replace(',)', ')'):
            raise ValueError('Conversation creator guard targets changed')
    if flat.count('format!("connect_parent_v161_creator_{suffix}")') != 2:
        raise ValueError('Missing creator guard registration')
    templates = re.findall(r'format!\(\s*"(CREATE TRIGGER \{name\} BEFORE \{event\} ON [^"]+)"', section)
    if len(templates) != 2:
        raise ValueError('Missing creator trigger templates')
    creation, deletion = templates
    if ' '.join(creation.split()) != (
            'CREATE TRIGGER {name} BEFORE {event} ON conversations '
            'WHEN NEW.creator_identity IS NOT NULL AND NOT COALESCE( '
            'connect_identity_parent_v161(NEW.creator_identity,NEW.tenant_id), '
            'EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.creator_identity AND i.tenant_id=NEW.tenant_id AND i.revoked=0)) '
            "BEGIN SELECT RAISE(ABORT,'conversation creator missing'); END"):
        raise ValueError('Creator guard lost the exact current identity and tenant')
    if ' '.join(deletion.split()) != (
            'CREATE TRIGGER {name} BEFORE {event} ON identities '
            'WHEN {changed} AND EXISTS(SELECT 1 FROM conversations WHERE creator_identity=OLD.id) '
            "BEGIN SELECT RAISE(ABORT,'conversation creator still referenced'); END"):
        raise ValueError('Creator parent may be removed or reassigned')
    for suffix, event, changed, target, template in [
            ('insert', 'INSERT', '', 'conversations', creation),
            ('tenant', 'UPDATE OF tenant_id', '', 'conversations', creation),
            ('delete', 'DELETE', '1', 'identities', deletion),
            ('move', 'UPDATE OF id,tenant_id', '(NEW.id IS NOT OLD.id OR NEW.tenant_id IS NOT OLD.tenant_id)', 'identities', deletion)]:
        name = 'connect_parent_v161_creator_' + suffix
        yield target, name, template, template.format(name=name, event=event, changed=changed)


def media_guards(parents):
    """Extract generated issuer and owner guards and check every replaced FK."""
    section = parents.split('fn sip_issuer(', 1)[1].split('fn programs()', 1)[0]
    templates = re.findall(r'format!\(\s*"([^"]+)"', section)
    normalized = re.sub(r'\s+', '', section).replace(',)', ')').replace(',]', ']')
    def single(prefix):
        matches = [s for s in templates if s.startswith(prefix)]
        if len(matches) != 1:
            raise ValueError('Missing or ambiguous SIP guard ' + prefix)
        return matches[0]
    issuer = single('NOT connect_withdrawn_v1(')
    end = single('CREATE TRIGGER {name} BEFORE INSERT ON media_end_intents')
    sip = single('CREATE TRIGGER {name} BEFORE INSERT ON sip_legs')
    operation = single('CREATE TRIGGER {name} BEFORE INSERT ON operations')
    birth = single('CREATE TRIGGER {name} BEFORE INSERT ON {table}')
    immutable = single('CREATE TRIGGER {name} BEFORE UPDATE OF {columns}')
    protected = single('CREATE TRIGGER {name} BEFORE {event} ON {table}')
    expected = (
        'letvalid=sip_issuer("NEW")',
        'letname="connect_parent_v161_sip_issuer"',
        'letname="connect_parent_v161_media_end_issuer"',
        'letname="connect_parent_v161_operations_identity"',
        'format!("connect_parent_v161_{table}_identity")',
        'format!("connect_parent_v161_{table}_fixed")',
        'format!("connect_parent_v161_{table}_media_{suffix}")',
        '("delete","DELETE".into(),"1".into()),("move",format!("UPDATEOF{columns}"),changed)',
    )
    if ('media_parents(&mut definitions);' not in parents.split('fn programs()', 1)[1]
            or not all(p in normalized for p in expected)
            or normalized.count('format!("NEW.{column}ISNOTOLD.{column}")') != 2
            or normalized.count('.join("OR")') != 2):
        raise ValueError('Missing media parent registration or change guard')
    for text, column, instant in [(issuer, '{row}', '{row}.created_at'), (end, 'NEW', 'unixepoch()')]:
        body = ' '.join(text.split())
        required = (
            f"WITH issued(value) AS MATERIALIZED (SELECT connect_issued_credential_v1({column}.credential_id))",
            f"CASE WHEN value IS NULL THEN EXISTS(SELECT 1 FROM credentials k WHERE k.id={column}.credential_id",
            f"AND k.revoked=0 AND k.issued_at<={instant} AND k.expires_at>{instant})",
            f"ELSE json_extract(value,'$.id')={column}.credential_id",
            f"AND json_extract(value,'$.revoked')=0 AND json_extract(value,'$.issued_at')<={instant} AND json_extract(value,'$.expires_at')>{instant} END)",
        )
        if ' OR ' in body.upper() or not all(p in body for p in required):
            raise ValueError('Missing media credential identity or validity check')
    if not all(p in issuer for p in (
            'NOT connect_withdrawn_v1({row}.actor_id,{row}.credential_id)',
            'AND k.identity_id={row}.actor_id', "AND json_extract(value,'$.identity_id')={row}.actor_id")):
        raise ValueError('SIP dial issuer is not bound to its actor')
    if not all(p in end for p in (
            'WHEN NEW.credential_id IS NOT NULL AND NOT EXISTS(',
            'AND NOT connect_withdrawn_v1(k.identity_id,k.id)',
            "AND NOT connect_withdrawn_v1(json_extract(value,'$.identity_id'),NEW.credential_id)")):
        raise ValueError('Media end issuer may use a revoked credential')
    if ('WHEN NOT ({valid})' not in sip or 'WHEN {changed} BEGIN' not in immutable
            or 'WHEN ({condition}) AND ({refs}) BEGIN' not in protected
            or ('WHEN NOT COALESCE(connect_identity_parent_v161(NEW.{column},{tenant}), '
                'EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.{column} AND i.tenant_id={tenant} AND i.revoked=0)) BEGIN')
            not in ' '.join(birth.split())):
        raise ValueError('Media issuer, owner or immutability checks changed')
    # The standalone issuer can record the completed revocation of its
    # own identity after losing authority. The mounted directory still wins.
    if ' '.join(operation.split()) != (
            'CREATE TRIGGER {name} BEFORE INSERT ON operations '
            'WHEN NOT COALESCE(connect_identity_parent_v161(NEW.owner_id,NEW.tenant_id), '
            'EXISTS(SELECT 1 FROM identities i WHERE i.id=NEW.owner_id AND i.tenant_id=NEW.tenant_id '
            'AND (i.revoked=0 OR ( '
            "NEW.command_type='identity.revoke' AND NEW.ledger_version=0 "
            "AND NEW.state='completed' AND NEW.tombstoned=0 AND NEW.conversation_id IS NULL "
            "AND json_extract(NEW.intent_json,'$.type')='revoke_identity' "
            "AND json_extract(NEW.intent_json,'$.identity_id')=i.id "
            "AND json_extract(NEW.intent_json,'$.expected_revision')=i.revision-1 "
            "AND json_extract(NEW.result_json,'$.kind')='identity' "
            "AND json_extract(NEW.result_json,'$.identity_id')=i.id "
            "AND json_type(NEW.result_json,'$.revoked')='true' "
            "AND json_extract(NEW.result_json,'$.revision')=i.revision "
            "AND NOT EXISTS(SELECT 1 FROM operations o "
            "WHERE o.tenant_id=i.tenant_id AND o.owner_id=i.id "
            "AND o.command_type='identity.revoke' "
            "AND (o.digest=NEW.digest OR json_extract(o.intent_json,'$.identity_id')=i.id)))))) "
            "BEGIN SELECT RAISE(ABORT,'invalid operation owner'); END"):
        raise ValueError('Missing operations owner or exact standalone self-revocation guard')
    def record(table, suffix, template, **values):
        name = 'connect_parent_v161_' + suffix
        if 'BEGIN SELECT RAISE(ABORT,' not in template or template.count(';') != 1:
            raise ValueError('Unexpected guard action ' + name)
        return table, name, template, template.format(name=name, table=table, **values)
    yield record('operations', 'operations_identity', operation)
    yield record('media_end_intents', 'media_end_issuer', end)
    yield record('sip_legs', 'sip_issuer', sip, valid=issuer.format(row='NEW'))
    def targets(pattern, expected):
        rows = re.findall(pattern, section)
        if sorted(rows) != sorted(expected):
            raise ValueError('Unexpected media parent targets ' + repr(rows))
        return rows
    room = '(SELECT tenant_id FROM conversations WHERE id=NEW.conversation_id)'
    def triples(tables):
        return r'\(\s*"(' + tables + r')"\s*,\s*"([\w,]+)"\s*,\s*"([^"]+)"\s*,?\s*\)'
    for table, column, tenant in targets(triples('sip_legs|audience_resources'), [
            ('sip_legs', 'actor_id', room), ('audience_resources', 'owner_id', room)]):
        yield record(table, table+'_identity', birth, column=column, tenant=tenant)
    def changed(columns):
        return ' OR '.join(f'NEW.{col} IS NOT OLD.{col}' for col in columns.split(','))
    for table, columns in targets(r'\(\s*"(sip_legs|media_end_intents|audience_resources)"\s*,\s*"([\w,]+)"\s*,?\s*\)', [
            ('sip_legs', 'actor_id,credential_id,conversation_id,session_id'), ('media_end_intents', 'credential_id'),
            ('audience_resources', 'owner_id,conversation_id')]):
        yield record(table, table+'_fixed', immutable, columns=columns, changed=changed(columns))
    for table, columns, refs in targets(triples('identities|credentials'), [
            ('identities', 'id,tenant_id', 'EXISTS(SELECT 1 FROM sip_legs WHERE actor_id=OLD.id) OR EXISTS(SELECT 1 FROM audience_resources WHERE owner_id=OLD.id) OR EXISTS(SELECT 1 FROM operations WHERE owner_id=OLD.id AND tenant_id=OLD.tenant_id)'),
            ('credentials', 'id,identity_id', 'EXISTS(SELECT 1 FROM sip_legs WHERE credential_id=OLD.id) OR EXISTS(SELECT 1 FROM media_end_intents WHERE credential_id=OLD.id)')]):
        for suffix, event, condition in [('delete', 'DELETE', '1'), ('move', 'UPDATE OF '+columns, changed(columns))]:
            yield record(table, table+'_media_'+suffix, protected, condition=condition, event=event, refs=refs)


def parent_guards(parents):
    yield from creator_guards(parents)
    yield from media_guards(parents)


def installed_declarations(lib, parents):
    """Apply the same fresh-only substitutions to the same migration files."""
    wrapped = set(re.findall(r'parent_schema::declarations\(\s*include_str!\(\s*"\.\./migrations/([^"]+)"', lib))
    body = parents.split('fn declarations(', 1)[1].split('fn bind_reads(', 1)[0]
    clauses = [(json.loads(a), json.loads(b)) for a, b in
               re.findall(r'\.replace\(\s*("[^"]+")\s*,\s*("[^"]*")\s*,?\s*\)', body)]
    if len(clauses) != body.count('.replace(') or '154_conversation_creator.sql' not in wrapped:
        raise ValueError('Missing fresh parent declarations')
    def transform(name, sql):
        if name in wrapped:
            for original, replacement in clauses:
                sql = sql.replace(original, replacement)
        return sql
    return transform


def check_revocation_owner(guard):
    """Exercise each predicate before any prior receipt can block the insert."""
    probe = sqlite3.connect(':memory:')
    try:
        probe.create_function('connect_identity_parent_v161', 2, lambda *_: None)
        probe.executescript("""
            CREATE TABLE identities(id,tenant_id,revoked,revision);
            INSERT INTO identities VALUES('owner','tenant',1,4);
            CREATE TABLE operations(tenant_id,owner_id,command_type,ledger_version,
                state,tombstoned,conversation_id,intent_json,result_json,digest,operation_id);
        """)
        probe.execute(guard)
        intent = dict(type='revoke_identity', identity_id='owner', expected_revision=3)
        result = dict(kind='identity', identity_id='owner', revision=4, revoked=True)
        def insert(subject=intent, outcome=result, state='completed', digest='first', tenant='tenant'):
            probe.execute("""INSERT INTO operations VALUES(?, 'owner', 'identity.revoke',
                              0, ?, 0, NULL, ?, ?, ?, ?)""",
                          (tenant, state, json.dumps(subject), json.dumps(outcome), digest, digest))
        def reject(**fields):
            try:
                insert(**fields)
            except sqlite3.IntegrityError as exc:
                if str(exc) != 'invalid operation owner':
                    raise
            else:
                raise ValueError('Invalid revocation ownership accepted ' + repr(fields))
        reject(tenant='another')
        reject(state='accepted')
        reject(subject=dict(intent, identity_id='another'))
        reject(subject=dict(intent, expected_revision=2))
        reject(outcome=dict(result, identity_id='another'))
        reject(outcome=dict(result, revision=3))
        reject(outcome=dict(result, revoked=False))
        # A mounted denial must override even a structurally valid receipt.
        probe.create_function('connect_identity_parent_v161', 2, lambda *_: 0)
        reject()
        probe.create_function('connect_identity_parent_v161', 2, lambda *_: None)
        insert()
        reject(digest='second')
        probe.execute("UPDATE operations SET intent_json=NULL, result_json=NULL, tombstoned=1")
        reject()
    finally:
        probe.close()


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
        room_source=(STORE / 'src/membership/journal/projections.rs').read_text()
        for name,arity in [('connect_openings_v1',0),('connect_room_column_v1',2)]:
            if not re.search(r'create_scalar_function\(\s*"'+name+r'"\s*,\s*'+str(arity)+r'\s*,',room_source):
                raise ValueError('Missing Conversation callback '+name)
            db.create_function(name,arity,no_live_authority)
        db.create_function("connect_signing_bindings_v161", 1, no_live_authority)
        identity_hooks = [('connect_identity_names_v1', 0), ('connect_identity_column_v1', 2),
                          ('connect_identity_parent_v161', 2), ('connect_identity_ready_v1', 0)]
        projection = (STORE / 'src/identity/directory/projection.rs').read_text()
        for name, arity in identity_hooks:
            if not re.search(r'create_scalar_function\(\s*"' + name + r'"\s*,\s*' + str(arity) + r'\s*,', projection):
                raise ValueError('Missing identity callback ' + name)
            db.create_function(name, arity, no_live_authority)
        for name in ('connect_bootstrap_operations_v1', 'connect_withdrawn_v1'):
            db.create_function(name, 2, no_live_authority)
        transform = installed_declarations(lib, parents)
        for name in migrations:
            if name < base[1]:
                db.executescript(transform(name, (STORE / 'migrations' / name).read_text()))
        db.execute(view[1])
        db.executescript((STORE / 'migrations' / base[1]).read_text())
        for name in migrations:
            if name > base[1]:
                db.executescript((STORE / 'migrations' / name).read_text())
        db.executescript((STORE / 'src/runtime_sql_indexes/indexes.sql').read_text())
        if any(r[3] == 'creator_identity' for r in db.execute('PRAGMA foreign_key_list(conversations)')):
            raise ValueError('Conversation creation still requires the ordinary identity table')
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='conversation_creator_immutable' AND type='trigger'").fetchone():
            raise ValueError('Conversation creator must be immutable')
        keys = set(db.execute("""SELECT t.name,k."from",k."table",k."to"
            FROM sqlite_schema t,pragma_foreign_key_list(t.name,'main') k WHERE t.type='table'"""))
        replaced = {('sip_legs','actor_id'), ('sip_legs','credential_id'), ('media_end_intents','credential_id'),
                    ('operations','owner_id'), ('audience_resources','owner_id')}
        if replaced.intersection((table, column) for table,column,_,_ in keys):
            raise ValueError('Ordinary media or receipt FK still blocks a runtime owner')
        # 61efa376a resolves journal, pairing and mutation-context parents through the
        # installed owner and drops these foreign keys on fresh installs; 3960cd0e1
        # checks journal parents inside the one append and drops the actor trigger.
        # Both are reviewed changes. parent_schema.rs refuses a schema that keeps any.
        owner_resolved = {('agent_observation_contracts','delivery_id'),
                          ('journal','recipient'), ('journal','conversation_id'), ('journal_context','actor'),
                          ('contact_pairings','owner'), ('contact_pairings','peer'),
                          ('contact_pairings','credential'), ('contact_pairings','peer_credential')}
        if owner_resolved.intersection((table, column) for table,column,_,_ in keys):
            raise ValueError('Runtime parent still uses an ordinary FK')
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='journal_context'").fetchone():
            raise ValueError('Missing journal event provenance context')
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='operation_intent_immutable' AND type='trigger'").fetchone():
            raise ValueError('Missing immutable operation ownership')
        births = (STORE / 'src/authority_writer_boundary/schema.rs').read_text()
        if ('parent_schema::sip_issuer("born")' not in births
                or '{PARENT_BIRTH_FUNCTION}(NEW.id,NEW.conversation_id,born.session_id,NEW.participant_id,NEW.membership_epoch)' not in births):
            raise ValueError('Missing SIP birth identity or original Session appearance check')
        for target, name, _, sql in parent_guards(parents):
            if name == 'connect_parent_v161_operations_identity':
                check_revocation_owner(sql)
            db.execute(sql)
            if db.execute("SELECT tbl_name FROM sqlite_schema WHERE type='trigger' AND name=?", (name,)).fetchone() != (target,):
                raise ValueError('Incorrect generated parent guard ' + name)
        actual = db.execute('PRAGMA user_version').fetchone()[0]
        if not version or int(version[1]) != actual or actual < 162:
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
        # Resolve the actual cursor reader against both Store and durable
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
        suffix = re.search(r'const DELIVERY_QUERY: &str = concat!\(\s*device_inbox::addressed!\(\),\s*"([^"]+)"\s*\);',
                           (events / 'session_inbox.rs').read_text())
        if not suffix:
            raise ValueError('Missing addressed Session event query DELIVERY_QUERY')
        sql = prefix[1] + suffix[1]
        params = (None,) * 10
        db.execute('EXPLAIN ' + sql, params)
        plan = [row[3] for row in db.execute('EXPLAIN QUERY PLAN '+sql, params)]
        if not any('SEARCH d ' in step and 'journal_inbox' in step for step in plan):
            raise ValueError('Missing recipient index seek for DELIVERY_QUERY')
        history = (events / 'publications/offers/history.rs').read_text()
        check_offer_history(history)
        for injected in ('"SELECT f.seq FROM durable_journal_facts f"', 'c.prepare_cached(HISTORY)', 'device_inbox::addressed!()'):
            try:
                check_offer_history(history + '\n' + injected)
            except ValueError:
                continue
            raise ValueError('Offer snapshot SQL prohibition not enforced')
        # Compile the mounted projection with exactly the registration arities.
        # Compiling SELECTs does not execute an authority lookup.
        authority = (STORE / 'src/provisioning/resources/authority.sql').read_text()
        db.executescript(authority)
        db.executescript((STORE / 'src/membership/journal/projections.sql').read_text())
        db.execute('EXPLAIN SELECT conversation_k,id,tenant_id,creator_identity,closed,revision,closed_at,reason_code,reason FROM temp.conversations')
        db.execute('EXPLAIN SELECT id,alias,tenant_id,revoked,durable_tenant_k,durable_principal_k FROM temp.identities')
        db.execute('EXPLAIN SELECT id,identity_id,operations,revoked FROM temp.credentials')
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
                       'insert /* third statement */ into [durable_journal_facts] values (?)',
                       'INSERT INTO main.durable_journal_deliveries VALUES (?)',
                       'execute(sqlite, &sql, params_from_iter(fields), deliveries)?',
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
