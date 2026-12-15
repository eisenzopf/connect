#!/usr/bin/env python3
"""Validate or regenerate the current writer and reader inventory for ALIGN-033."""
import argparse
import collections
import hashlib
import html
import json
from pathlib import Path
import re
import sqlite3
import csv

import tree_sitter as ts
import tree_sitter_rust

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
CRATES = ['store', 'durable', 'service', 'session-runtime']
LANG = ts.Language(tree_sitter_rust.language())
PARSER = ts.Parser(LANG)
QUERY = ts.Query(LANG, '''
(mod_item) @mod
(function_item) @fn
(const_item) @const
(string_literal) @string
(raw_string_literal) @string
(call_expression) @call
''')
DML = re.compile(r'\b(INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE(?:\s+OR\s+\w+)?|REPLACE\s+INTO|DELETE\s+FROM)\s+(?:(?:main|temp)\.)?["\x60]?(\w+|\{[^}]*\})', re.I)
# Discover all append delegates, including local imports, typed entries,
# trait calls and the shared flush. A new append name needs no regex edit.
EVENT = re.compile(r'append(?:_\w+)?|write_batch|runtime_transition_journal|stage_confirmed_topology|stage_move|flush_moves|insert_batch')
HOOK = {'create_scalar_function', 'commit_hook', 'rollback_hook', 'update_hook', 'preupdate_hook'}

def attrs(node):
    attr = []
    node = node.prev_named_sibling
    while node and node.type in ('attribute_item', 'line_comment', 'block_comment'):
        if node.type == 'attribute_item':
            attr.append(node.text.decode())
        node = node.prev_named_sibling
    return ' '.join(attr)

def excluded(node):
    while node:
        if node.type in ('mod_item', 'function_item', 'impl_item', 'const_item', 'expression_statement', 'let_declaration'):
            attr = re.sub(r'\s+', '', attrs(node))
            if re.search(r'#\[(?:[^]]*::)?test(?:\(|\])|#\[cfg\((?:test|feature="test-support"|any\(test[,)]|all\(test,)', attr):
                return True
        node = node.parent
    return False

def label(node):
    names = []
    while node:
        if node.type in ('function_item', 'const_item', 'impl_item', 'macro_definition'):
            name = node.child_by_field_name('type' if node.type == 'impl_item' else 'name')
            if name:
                names.append(name.text.decode())
        node = node.parent
    return '::'.join(reversed(names))

def child_module(path, node):
    base = path.parent if path.name in ('mod.rs', 'lib.rs') else path.with_suffix('')
    parent, inline = node.parent, []
    while parent:
        if parent.type == 'mod_item':
            inline.append(parent.child_by_field_name('name').text.decode())
        parent = parent.parent
    name = node.child_by_field_name('name').text.decode()
    direct = re.search(r'#\[path\s*=\s*"([^"]+)"\]', attrs(node))
    if direct:
        return ((base.joinpath(*reversed(inline)) if inline else path.parent) / direct[1]).resolve()
    base = base.joinpath(*reversed(inline)) / name
    return base.with_suffix('.rs') if base.with_suffix('.rs').is_file() else base / 'mod.rs'

def scan():
    todo = [ROOT / f'crates/connect-{crate}/src/lib.rs' for crate in CRATES]
    # These four calls extend temporary collections, charge capacity or
    # transfer attachment data. Match the exact receiver within its module.
    non_journal = {
        (rust('R/membership/conversation'), 'invalid.append'),
        (rust('D/transition_capacity'), 'budget.append'),
        (rust('operations/mutations'), 'crate::artifacts::append'),
        (rust('transitions/native_replacements/allocation/start/commit/scoped_mutation'), 'append'),
    }
    seen, definitions, callbacks, appends, sql = set(), set(), set(), set(), set()
    while todo:
        path = todo.pop()
        if path in seen:
            continue
        seen.add(path)
        source = path.read_bytes()
        file = str(path.relative_to(ROOT))
        # The grammar cannot parse cfg attributes on destructured fields.
        # Erase just the test probe there and keep the original line numbers.
        source = re.sub(rb'#\[cfg\(feature = "test-support"\)\]\n +control_probe,', b'\n', source)
        tree = PARSER.parse(source)
        if tree.root_node.has_error:
            raise ValueError(f'Rust parse failed in {file}')
        sites = ts.QueryCursor(QUERY).captures(tree.root_node)
        for node in sites.get('mod', ()):
            if node.child_by_field_name('body') is None and not excluded(node):
                todo.append(child_module(path, node))
        for node in sites.get('fn', ()):
            if not excluded(node):
                definitions.add((file, label(node), node.start_point.row+1))
        for node in sites.get('call', ()):
            fn = node.child_by_field_name('function')
            if fn.type == 'generic_function':
                fn = fn.child_by_field_name('function')
            triggered = fn.text.decode().splitlines()[-1].strip()
            method = re.split(r'\.|::', triggered)[-1]
            if (file, triggered) in non_journal:
                continue
            if method not in HOOK and not EVENT.fullmatch(method) and not (
                triggered == 'write' and file == rust('journal_append')
            ):
                continue
            if excluded(node):
                continue
            ref = file, label(node), node.child_by_field_name('function').end_point.row+1
            if method in HOOK:
                arg = node.child_by_field_name('arguments').named_children[0].text.decode() if method == 'create_scalar_function' else method
                callbacks.add((arg, *ref))
            else:
                appends.add((method, *ref))
        for node in sites.get('string', ()):
            raw = node.text.decode()
            hits = list(DML.finditer(raw))
            if not hits or excluded(node):
                continue
            for hit in hits:
                action, table = hit[1].split()[0].upper(), hit[2].lower()
                if action == 'UPDATE' and not re.match(r'["`]?\s+(?:SET|AS)\b',raw[hit.end():], re.I):
                    continue
                sql.add((table, action, file, label(node), node.start_point.row+raw[:hit.start()].count('\n')+1))
    return dict(files=len(seen), **{k:sorted(v) for k,v in [('symbols',definitions),('hooks',callbacks),('emitters',appends),('writes',sql)]})

# Callback identities and responsibilities. An unclassified registration is a failure.
HOOKS = {
    'connect_assistant_ready_v1': (25, 'Consume one exact device Ready proof for an assistant reservation.'),
    'connect_store_writer_guard_v1': (1, 'Require the active Store unit and exact row scopes.'),
    'connect_store_message_birth_v1': (14, 'Correlate a message and its initial audience.'),
    'connect_store_parent_birth_v1': (14, 'Correlate artifact, upload, call or SIP parent creation.'),
    'connect_store_history_retention_v1': (9, 'Consume the eligible history or tombstone permit.'),
    'connect_store_native_phase_ledger_v1': (20, 'Match only the sealed native phase or scoped row delta.'),
    'connect_store_established_route_change_v1': (2, 'Record a route dependency change.'),
    'connect_store_established_rtp_change_v1': (2, 'Record a stream and codec dependency change.'),
    'connect_store_pending_insert_route_change_v1': (2, 'Stage a route insertion until the outcome is known.'),
    'connect_store_pending_insert_rtp_change_v1': (2, 'Stage an RTP insertion until the outcome is known.'),
    'connect_store_established_insert_outcome_v1': (2, 'Resolve the actual insertion before notifying readers.'),
    'connect_store_credential_loss_v1': (12, 'Detect credential loss affecting established routes.'),
    'connect_live_session_owners_v1': (2, 'Check for live Session owners on this connection.'),
    'connect_live_session_change_token_v1': (2, 'Correlate the interested owner with a transaction token.'),
    'connect_store_session_lifecycle_v1': (2, 'Schedule affected Session work.'),
    'connect_store_operation_state_v1': (2, 'Stage the exact operation state change.'),
    'connect_store_journal_append_v1': (3, 'Check the active journal append scope.'),
    'connect_session_source_v1': (6, 'Read the source from the current Rust roster.'),
    'connect_session_original_v1': (6, 'Check the original participant and membership epoch.'),
    'connect_handoff_model_supported': (20, 'Validate the recorded orchestration model before replay.'),
    'commit_hook': (1, 'Suspend affected authority before commit.'),
    'rollback_hook': (2, 'Unwind suspended changes without publishing success.'),
    'update_hook': (2, 'Record pending row changes inside the active unit.'),
}

# Entry into the shared append functions. Dynamic SQL and callbacks are handled separately.
EMITTERS = {
    3:('runtime_journal S/session_runtime/durable_open events/journal journal_append journal_append/bound '
       'D/transition D/worker_ending S/session_runtime/durable_binding S/session_runtime/ending '
       'S/session_runtime/ending/dispatch S/session_runtime/replace_recovery '
       'S/session_runtime/replace_recovery_journal S/session_runtime/replace_recovery_lifetimes'),
    4:'D/session_journal D/movement D/movement_ledger/write D/worker_commit',
    5:'S/session_runtime/membership_journal/close_journal/driver S/session_runtime/membership_journal/close_journal/installed',
    6:'S/session_runtime/membership_journal/receipt S/session_runtime/membership_journal/recovery S/session_runtime/membership_journal/withdrawal runtime_membership/topology',
    7:'S/session_runtime/membership_journal/delivery/lifecycle/receipt S/session_runtime/membership_journal/delivery/lifecycle/reconcile',
    8:'S/session_runtime/replace/decisions',
    9:'D/operations',
    10:'S/canonical_session_codecs/aggregate/journal',
    11:'D/movement_ledger/setup S/session_runtime/durable_binding/finish',
    13:'membership/mutations',
    14:'conversations recipient_receipts',
    15:'records/mutations records/outcomes',
    17:'transitions/rows',
    18:'events/session_journal transitions/native_offers transitions/native_offers/observations connection_control session_control',
    19:'peer_authority/connection_media/data_writes',
    20:('transitions/native_handoffs transitions/native_handoffs/owned_journal transitions/native_replacements/allocation/start/commit '
        'peer_authority/connection_media/admission transitions/native_replacements/public_video '
        'transitions/native_replacements/public_video/runtime_observation transitions/native_replacements/public_video/closed_observation'),
    21:'transitions/native_consultations transitions/native_returns/custody',
    22:'transitions/initial_telephone/media transitions/native_replacements/telephone/runtime/media/lifetime voice',
    24:'transitions/provider_sessions/lifecycle provider_context',
    25:'peer_authority/connection_media/assistant/provider private_provider/authority private_provider/observations',
    29:'D/session_invitation_turn',
    30:'D/movement_ledger/device/write S/session_runtime/offer_journal S/session_runtime/offer_journal/delivery S/session_runtime/offer_journal/finish',
    31:'D/movement_ledger/retention',
    32:'session_signal session_signal/cancel session_signal/evidence',
    33:'D/movement_ledger/receipt/write',
}

def require(condition, msg):
    if not condition:
        raise ValueError(msg)

def code(n):
    return f'WR-{n:03}'

def rust(name):
    prefix, _, rest = name.partition('/')
    crate = {'D':'durable', 'S':'service', 'R':'session-runtime'}.get(prefix)
    return f'crates/connect-{crate or "store"}/src/{rest if crate else name}.rs'

def location(file, symbol, line):
    return {'source':f'{file}:{line}', 'symbol':symbol}

def sql_hooks(scan):
    rows = []
    for arg, file, symbol, line in scan['hooks']:
        text = (ROOT / file).read_text()
        if arg in HOOK:
            functions = [arg]
        elif arg.startswith('"'):
            functions = [arg.strip('"')]
        else:
            if arg == 'function':
                keys = re.findall(r'\((\w+), [35], (?:false|true)\)', text)
                require(len(keys)==4, f'Check route callback loop in {file}')
            else:
                if arg == 'crate::authority_writer_boundary::FUNCTION':
                    text = (ROOT / rust('authority_writer_boundary')).read_text()
                keys = [arg.split('::')[-1]]
            functions = [re.search(rf'const {key}: &str = "(\w+)"', text)[1] for key in keys]
        for fn in functions:
            require(fn in HOOKS, f'Unmapped SQL callback {fn} in {file}')
            group, role = HOOKS[fn]
            if symbol == 'register_runtime_journal_writer':
                group, role = 3, 'Restrict the durable connection to active journal bookkeeping.'
            rows.append(dict(name=fn, group=code(group), responsibility=role, **location(file,symbol,line)))
    require(set(HOOKS)=={r['name'] for r in rows}, 'Lost a SQL callback registration')
    return sorted(rows,key=lambda r:(r['group'],r['name'],r['source']))

def emitters(scan):
    groups = {rust(file):code(k) for k,files in EMITTERS.items() for file in files.split()}
    require(len(groups) == sum(len(files.split()) for files in EMITTERS.values()),
            'Conflicting default groups for an append caller')
    rows = []
    for method, file, symbol, line in scan['emitters']:
        require(file in groups, f'Unclassified append caller {file}:{line}')
        group = groups[file]
        if file == rust('conversations') and symbol != 'insert_artifact_events':
            group = code(18 if symbol == 'insert_session_events' else 13)
        if file == rust('D/movement_ledger/write') and symbol.split('::')[-1] in ('accept_move', 'begin_move'):
            group = code(11)
        rows.append(dict(group=group,method=method,**location(file,symbol,line)))
    require(set(groups)=={r['source'].split(':')[0] for r in rows}, 'An append path disappeared')
    return sorted(rows,key=lambda r:(r['group'],r['source']))

def db_schema():
    """Run only the literal schema scripts, in declaration order, in disposable databases."""
    store = ROOT / 'crates/connect-store/src'
    footprint = store / 'authority_writer_boundary/footprints.json'
    mapping = json.loads(footprint.read_text())
    policies = {t['table']:t for t in mapping['tables']}
    require(set(policies)<=set(mapping['all_tables']), 'Stale Store scope table')
    tables = {}
    schema = {}
    for crate, module in [('store','lib'),('durable','schema')]:
        db = sqlite3.connect(':memory:')
        # SQLite resolves these names while ALTER TABLE rewrites views.
        # Never fabricate a grant, column value or authorization.
        def forbid(*args):
            raise AssertionError('A schema fixture unexpectedly called a live SQL callback')
        for name,arity in [('connect_session_source_v1',2),('connect_session_original_v1',5)]:
            db.create_function(name,arity,forbid)
        base = ROOT / f'crates/connect-{crate}'
        binding = (base/f'src/{module}.rs').read_text()
        paths = re.findall(r'"\.\./(migrations/\w+\.sql)"', binding)
        require(len(paths)==len(set(paths)), 'Duplicate migration')
        digest = hashlib.sha256()
        triggers = {}
        for path in paths:
            src = base/path
            sql = src.read_text()
            digest.update(sql.encode())
            db.executescript(sql)
            for decl in re.finditer(r'\bCREATE\s+TRIGGER\s+(?:IF NOT EXISTS\s+)?(\w+)',sql,re.I):
                triggers[decl[1]] = f'{src.relative_to(ROOT)}:{sql.count(chr(10),0,decl.start())+1}'
        version = int(Path(paths[-1]).stem.split('_')[0])
        if crate=='store':
            require(int(re.search(r'const SCHEMA_VERSION: u32 = (\d+)',binding)[1])==version,'Stale Store version')
            expected = set(mapping['all_tables'])
        else:
            expected = set(re.findall(r'"(durable_\w+)"',binding.split('pub const TABLES:')[1].split('];')[0]))
        names = list(db.execute("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"))
        require({r[0] for r in names}==expected, f'{crate} migration and registered table sets disagree')
        for (name,) in names:
            info = list(db.execute(f'PRAGMA table_info("{name}")'))
            if crate=='store':
                require({r[1] for r in info}==set(mapping['all_tables'][name]['columns']), f'Footprint mismatch for {name}')
            fk = db.execute(f'PRAGMA foreign_key_list("{name}")')
            require(all(x[5]==x[6]=='NO ACTION' for x in fk), f'Map SQL cascading changes for {name}')
            policy = policies.get(name,{})
            tables[name] = dict(database=crate, scopes=sorted({
                q['kind']+'/'+q['role'] for q in policy.get('scope_queries_for_each_row',[])
            }), require_base=policy.get('must_resolve_base_scope',False), triggers=[],writes=[])
        for name, target, sql in db.execute("SELECT name,tbl_name,sql FROM sqlite_schema WHERE type='trigger' ORDER BY name"):
            source = triggers[name]
            tables[target]['triggers'].append({'name':name,'source':source})
            body = re.split(r'\bBEGIN\b',sql,maxsplit=1,flags=re.I)[1]
            body = re.sub(r"'(?:''|[^'])*'|--[^\n]*", "", body)
            for m in DML.finditer(body):
                action, dest = m[1].split()[0].upper(), m[2]
                if dest.lower()=='set': # ON CONFLICT DO UPDATE SET
                    continue
                require(dest in tables, f'Unmapped trigger target {dest} in {source}')
                tables[dest]['writes'].append(dict(action=action,source=source,symbol=name,trigger_on=target))
        if crate=='durable':
            require(not db.execute("SELECT 1 FROM sqlite_schema WHERE type IN ('trigger','view')").fetchone(), 'Durable SQL rule added')
            for prefix in re.findall(r'"(durable_\w+)"',binding.split('pub const PERIOD_TABLES:')[1].split('];')[0]):
                tables[prefix+'*']=dict(database='partition',scopes=[],require_base=False,triggers=[],writes=[])
        schema[crate] = dict(version=version, scripts=len(paths), tables=len(names), sha256=digest.hexdigest())
        db.close()
    schema['footprints_sha256']=hashlib.sha256(footprint.read_bytes()).hexdigest()
    return schema, tables

def map_writes(scan, tables):
    temporary = []
    templates = {
        ('D/journal','append'):['durable_journal_events_p*'],
        ('D/journal','deliveries_sql'):['durable_journal_deliveries_p*'],
    }
    dynamic = {(rust(k),v):targets for (k,v),targets in templates.items()}
    for table, action, file, name, line in scan['writes']:
        row = dict(action=action,**location(file,name,line))
        if table in ('connect_owner_stage','connect_owner_committed'):
            require(file==rust('authority_writer_boundary/session_owner_commit'), 'Unexpected temporary owner writer')
            temporary.append(dict(table=table,group=code(2),**row))
            continue
        targets = [table]
        if table.startswith('{'):
            targets = dynamic[(file,name.split('::')[-1])]
            row['template'] = True
        for t in targets:
            require(t in tables, f'Unclassified SQL target {t} at {file}:{line}')
            tables[t]['writes'].append(row)
    for table in ['durable_journal_facts','durable_journal_deliveries']:
        writes = tables[table]['writes']
        require(len(writes)==1 and writes[0]['action']=='INSERT' and writes[0]['symbol']=='append'
                and writes[0]['source'].startswith(rust('D/session_journal')+':'), f'Unexpected journal write for {table}')
    journal = tables['journal']['writes']
    require([w['symbol'] for w in journal if w['action']=='INSERT']==['APPEND_SQL'] and
            all(w['action'] in ('INSERT','DELETE') for w in journal), 'Ordinary journal writer changed')
    tables['tenants']['writes'].append(dict(action='SEED',symbol='default tenant',
        source='crates/connect-store/migrations/019_gate6.sql:7'))
    empty = {k for k,v in tables.items() if not v['writes']}
    # These native signal tables remain at migration 159. New admissions use
    # SUBJECT_SIGNAL exclusively. Reintroducing even one writer requires review.
    retired_signals = {'native_dtmf_recipients','native_dtmf_gateways',
                       'native_dtmf_established_gateways','native_dtmf_sources'}
    require(empty == retired_signals | {'identity_subjects','native_connection_flow_facts','native_replacement_media_steps'},
            f'Review tables lacking a direct SQL write site {empty}')
    return temporary

def historical():
    # Positions do not establish coverage. Bind each original identity explicitly.
    authority = {
        'ordinary-authority-mutations':[5,6,12,13,14,22,23],
        'task-control-and-delegated-effects':[16], 'protected-graph-commits':[6,17,18,20],
        'trusted-session-facades':[6,7,18], 'held-composition':[1,12,13,17],
        'http-retry':[1,14], 'provider-runtime-writers':[24],
        'voice-sip-runtime-writers':[22], 'provider-route-tenant-authority':[12,24],
        'sms-policy-authority':[23], 'runtime-candidate-recheck':[2,18],
        'protected-provider-task-setup':[16,24], 'signed-callback-busy-retry':[1,24],
        'operation-worker-and-bounded-recovery':[8,17,28], 'owned-runtime-startup':[4,26,29],
        'provider-message-dispatch-custody':[24], 'provider-read-only-reconciliation':[24],
        'schema33-conversation-control':[5,13], 'schema34-membership-control':[6,13],
        'schema34-canonical-subscriptions':[2,3,4], 'schema34-canonical-read-receipts':[14],
        'provider and media jobs':[18,19,20,21,22,24,25,30,32],
        'runtime/recovery and operation workers':[4,8,11,17,28,29,30,31,32],
        'retention and natural expiry':[9,15,31], 'production reader/delivery integration':[2,3,4,6,7,11,30,32],
    }
    event = {
        'insert_event':[3,13,14], 'insert_session_event':[6,7,18], 'insert_artifact_event':[14],
        'event membership':[13], 'event history sharing':[13,14,15],
        'voice.rs/event':[22], 'rows.rs/event':[17], 'acknowledge':[14],
        'start':[7], 'append':[7],
    }
    rows = []
    for kind, links in [('authority',authority),('event',event)]:
        file = f'contracts/gate6-{kind}-writers.json'
        source = (ROOT/file).read_text()
        old = json.loads(source)
        require(old['schema']==34, f'Revisit historical scope {file}')
        if kind=='authority':
            entries = [(v['id'],'id') for v in old['qualified_groups']]
            entries += [(v['area'],'area') for v in old['remaining_audit']]
        else:
            entries = [(Path(v['path']).name+'/event' if v['function']=='event' else v['function'],'function')
                       for v in [*old['writers'], old['session_started_writer'],old['session_participant_writer']]]
        require({name for name,_ in entries}==set(links),f'Unmapped historical items in {file}')
        cursor = 0
        for key,field in entries:
            cursor = source.index(f'"{field}": "{key.split("/")[-1] if field=="function" else key}"',cursor)+1
            rows.append(dict(task=old['task'],name=key,category=field,
                             source=f'{file}:{source.count(chr(10),0,cursor)+1}',
                             groups=[code(n) for n in links[key]]))
    return rows

def resolve(owners, symbols):
    definitions = collections.defaultdict(list)
    for file,symbol,line in symbols:
        definitions[file].append((symbol,line))
    with (DOC/'connect-top-down-validation.csv').open(newline='') as f:
        transactions = {row['code']:row['title'] for row in csv.DictReader(f) if row['code'].startswith('TX-')}
    require(set(transactions)=={x for row in owners.values() for x in row['transactions']}, 'Unmapped transaction')
    subject_files = ['D/session_journal','S/session_runtime/membership_journal','S/session_runtime/membership_journal/delivery/lifecycle']
    subjects = {}
    for file in map(rust, subject_files):
        text = (ROOT/file).read_text()
        for match in re.finditer(r'const\s+(SUBJECT_\w+)\s*:\s*i64\s*=\s*(\d+)\s*;',text):
            subjects[match[1]] = dict(kind=int(match[2]), **location(file,match[1],text.count('\n',0,match.start())+1))
    assigned = [v['subject'] for v in owners.values() if 'subject' in v]
    require(sorted(subjects)==sorted(assigned) and len({s['kind'] for s in subjects.values()})==len(assigned),
            'Each registered subject needs exactly one owner')
    for key,row in owners.items():
        require(row['tables'] or row.get('subject') or row['storage']=='SQL callback', f'No store for {key}')
        for side in ('owners','readers'):
            require(row[side], f'Missing {side} on {key}')
            refs = []
            for spec in row[side]:
                path, name = spec.split('#')
                file = rust(path)
                matches = [(symbol,line) for symbol,line in definitions[file] if symbol==name or symbol.endswith('::'+name)]
                require(len(matches)==1, f'Expected one reachable {side} binding for {key} {spec}, found {matches}')
                refs.append(location(file,*matches[0]))
            row[side] = refs
        if 'subject' in row:
            row['subject'] = subjects[row['subject']]
    return transactions

def validate(data):
    owners = data['owners']
    tables = data['tables']
    assignments = [t for o in owners.values() for t in o['tables']]
    require(sorted(assignments)==sorted(tables),'Each schema table needs exactly one owner group')
    for group,owner in owners.items():
        require(owner['owners'] and owner['readers'], f'Unbound writer or reader on {group}')
        for t in owner['tables']:
            require(tables[t]['group']==group, f'Mismatched owner of {t}')
    for item in data['callbacks']+data['emitters']+data['temporary']:
        require(item['group'] in owners, f'Unmapped site {item}')
    # A file can still emit an ordinary event after a required delegated
    # write disappears. Verify the transition, topology and batch routes
    # separately, including library-only invitations and private receipts.
    calls = collections.Counter(
        (site['group'], site['symbol'].split('::')[-1], site['method'])
        for site in data['emitters']
    )
    for group, caller, method in [
        (3, 'append', 'append_all'),
        (3, 'append_new', 'append'),
        (3, 'finish_session_end', 'append_transition_journal'),
        (3, 'append_in', 'append_transition_journal'),
        (3, 'uncertain', 'append_transition_journal'),
        (3, 'write', 'insert_batch'),
        (4, 'run_group', 'flush_moves'),
        (11, 'begin_setup', 'stage_move'),
        (11, 'settle_setup', 'stage_move'),
        (29, 'apply_invitation', 'append'),
        (30, 'flush_admissions', 'stage_move'),
        (30, 'device_public', 'stage_move'),
        (33, 'accept_receipt', 'stage_move'),
        (33, 'receipt_event', 'stage_move'),
        (20, 'complete_native_handoff', 'stage_confirmed_topology'),
        (20, 'project_replacement_metadata_in', 'stage_confirmed_topology'),
        (21, 'complete_native_consultation', 'stage_confirmed_topology'),
        (21, 'complete_native_consultation_return', 'stage_confirmed_topology'),
        (22, 'prepare_telephone_publication', 'stage_confirmed_topology'),
        (6, 'stage_confirmed_topology', 'append_confirmed_movement'),
        (4, 'append_confirmed_movement', 'append'),
        (4, 'append_session_facts', 'append_session_batch'),
        (4, 'append_session_batch', 'write_batch'),
        (4, 'write_batch', 'append'),
    ]:
        require(calls[code(group), caller, method] == 1,
                f'Expected one {code(group)} call from {caller} to {method}')
    require({c['name'] for c in data['callbacks']}==set(HOOKS), 'Unmapped callback')
    require(all(g in owners for entry in data['history'] for g in entry['groups']), 'Historical reference lost')

def build():
    scan_result = scan()
    owners = json.loads((DOC/'connect-writer-owners.json').read_text())
    transactions = resolve(owners,scan_result['symbols'])
    schema,tables = db_schema()
    for key,row in owners.items():
        for name in row['tables']:
            tables[name]['group']=key
    data = dict(format='connect/writer-inventory/1', alignment='ALIGN-033',
                scope='Static source and isolated migration checks only. No behavior or production qualification.',
                schema=schema, modules=scan_result['files'], transactions=transactions,
                owners=owners, callbacks=sql_hooks(scan_result), emitters=emitters(scan_result),
                temporary=map_writes(scan_result,tables), tables=tables, history=historical())
    validate(data)
    return data

def render(data):
    """Use ordinary anchors so the audit also works from a local checkout."""
    esc = html.escape
    owners = data['owners']
    tables = data['tables']
    def anchor(path,text):
        return f'<a href="{esc(path)}">{esc(text)}</a>'
    def source(ref):
        path,_,line=ref['source'].rpartition(':')
        text = ref.get('symbol') or ref.get('name') or path
        if path.endswith('.rs'):
            text = path.split('connect-',1)[1].replace('/src/','/').removesuffix('.rs')+' · '+text
        return anchor(f'../../{path}#L{line}',f'{text} L{line}')
    def group(key):
        return anchor('#'+key,key+' '+owners[key]['title'])
    def links(items):
        return '<br>'.join(items)
    def transaction(tx):
        return anchor(f'validation/storage.html#{tx}',tx)
    def table(name):
        return anchor('#table-'+name,name)
    def section(key,title,columns,rows):
        parts.append(f'<section id="{key}"><h2>{esc(title)}</h2><table><thead><tr>')
        parts.extend(f'<th>{esc(c)}</th>' for c in columns)
        parts.append('</tr></thead><tbody>')
        for entry in rows:
            parts.append('<tr>'+''.join('<td>'+value+'</td>' for value in entry)+'</tr>')
        parts.append('</tbody></table></section>')
    def write(row):
        note = (' on '+table(row['trigger_on']) if 'trigger_on' in row else
                ' template' if row.get('template') else '')
        return row['action']+note+' '+source(row)
    parts=['''<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Connect · Current writer and reader inventory</title><style>
body{font:16px/1.5 system-ui,sans-serif;color:#192f35;background:#f6f8fa;margin:auto;padding:1.4rem;max-width:92rem}
nav{position:sticky;top:0;z-index:2;background:#143e48;padding:.75rem;display:flex;flex-wrap:wrap;gap:.5rem 1.4rem}
nav a{color:#ecfffd}a{color:#086479;text-underline-offset:.18em}h1,h2{line-height:1.2}h2{margin-top:2.2rem}
table{width:100%;border-collapse:collapse;background:white;table-layout:fixed;font-size:.91rem}
th,td{padding:.65rem;vertical-align:top;text-align:left;border-bottom:1px solid #cfdbdd;overflow-wrap:anywhere}
th{background:#dbe8ea}p{max-width:86ch}section,article,tr{scroll-margin-top:6rem}
article{background:white;border-left:4px solid #377f78;padding:.5rem 1.2rem;margin-top:1.1rem;overflow-wrap:anywhere}
article:target,tr:target{background:#fff4c6}small{color:#345c64}summary{cursor:pointer}
@media(max-width:700px){nav{position:static}table,tbody,tr,td,th,thead{display:block}tr{border-bottom:3px solid #809fa2}th{display:inline-block}}
</style><body><nav><a href="connect-top-down-validation.html">Master validation</a>
<a href="validation/proof.html#ALIGN-033">ALIGN-033</a><a href="#transactions">Transactions</a><a href="#owners">Owners</a>
<a href="#callbacks">Callbacks</a><a href="#append">Appends</a><a href="#tables">Tables</a><a href="#history">History</a></nav>
<h1>Current writer and reader inventory</h1>
<p>Start with a transaction, follow its owners to the Rust functions and readers, or start at a table and trace its callers back to the transaction. Use browser search for a callback, table or function.</p>''']
    schema=data['schema']
    parts.append(f'''<p>Store schema {schema['store']['version']} has {schema['store']['tables']} tables. Durable migration {schema['durable']['version']} has {schema['durable']['tables']} fixed tables and two partition families. The map covers {len(owners)} responsibility groups, {len(data['callbacks'])} callback bindings and {len(data['emitters'])} direct append call sites.</p>
<p><strong>Scope</strong> · Static Rust bindings and migrations in isolated memory databases. Runtime behavior, SQL counts, VM budgets and provider recovery need separate evidence. Rows marked Store SQL or Durable SQL expose remaining database responsibilities. A journal event alone cannot prove a grant, delivery or physical release.</p>
<p><a href="connect-writer-inventory.json">Machine-readable inventory</a> · <a href="connect-writer-owners.json">Reviewed owner assignments</a> · <a href="../../scripts/check-runtime-writer-inventory.py">Generator and checks</a> · <a href="../../scripts/validation-requirements.txt">Python dependencies</a></p>
<p>Run <code>python3 scripts/check-runtime-writer-inventory.py --self-test</code> to detect drift. Use <code>--write</code> after reviewing changed ownership. The scanner follows module declarations from the Store, durable, service and Session runtime libraries, excludes test-only declarations and records direct calls and SQL literals. It does not expand Rust macros or infer dispatch through traits. Template targets are explicitly mapped. Links to source include the line number for offline review.</p>''')
    section('transactions','Transaction cross-reference',['Master transaction','Writer and reader groups'],
            ((transaction(tx)+' '+esc(title),links(group(k) for k,r in owners.items() if tx in r['transactions']))
             for tx,title in data['transactions'].items()))
    parts.append('<section id="owners"><h2>Rust owners and supported reads</h2>')
    for key,row in owners.items():
        parts.append(f'<article id="{key}"><h3>{key} · {esc(row["title"])}</h3><small>{esc(row["storage"])} · '+
                     ' '.join(map(transaction,row['transactions']))+'</small>')
        parts.append('<p>'+esc(row['responsibility'])+'</p>')
        if 'subject' in row:
            parts.append(f'<p>Subject {row["subject"]["kind"]} · '+source(row['subject'])+' · '+group('WR-004')+'</p>')
        parts.append('<table><thead><tr><th>Admission, mutation and publication</th><th>Read, replay and delivery</th></tr></thead><tbody><tr>')
        for side in ['owners','readers']:
            parts.append('<td>'+links(map(source,row[side]))+'</td>')
        parts.append('</tr></tbody></table>')
        if row['tables']:
            parts.append('<p>'+' · '.join(map(table,row['tables']))+'</p>')
        parts.append('</article>')
    parts.append('</section>')
    section('callbacks','SQL registrations and Rust recipients',['Callback','Registration','Effect','Responsible group'],
            ((esc(r['name']),source(r),esc(r['responsibility']),group(r['group'])) for r in data['callbacks']))
    parts.append('<p>Each append link identifies a call site in a writer, delegate or batch. Several sites can lead to the same SQL statement. Use measured traces for the number of writes. Calls to append are checked across all four libraries. The scanner excludes unrelated collection, capacity and attachment operations by exact module and function.</p>')
    section('append','Append, staging and delegation calls',['Owner','Caller','Append boundary'],
            ((group(r['group']),source(r),esc(r['method'])) for r in data['emitters']))
    section('temporary','Connection-local change staging',['Temporary table','Write','Recipient'],
            ((esc(r['table']),write(r),group(r['group'])) for r in data['temporary']))
    parts.append('''<section id="tables"><h2>Table ownership and SQL writes</h2>
<p>Store compiles the <a href="../../crates/connect-store/src/authority_writer_boundary/footprints.json">scope footprints</a> into per-row guards in <a href="../../crates/connect-store/src/authority_writer_boundary/schema.rs">schema.rs</a>. A registered unit is required even when no extra scope appears. The trigger list covers the final SQL migration schema. Runtime-generated guards and temporary observers appear in the callback and owner sections. Durable tables have an independent Rust writer.</p>
<table><thead><tr><th>Table and owner</th><th>Authority and migration triggers</th><th>Direct SQL literals and trigger effects</th></tr></thead><tbody>''')
    for name,r in sorted(tables.items()):
        proof = links(esc(s) for s in r['scopes']) or ('Store unit' if r['database']=='store' else 'Durable writer')
        if r['require_base']:
            proof+=' · base required'
        if r['triggers']:
            proof+=f'<details><summary>{len(r["triggers"])} migration triggers</summary>'+links(map(source,r['triggers']))+'</details>'
        writes=links(map(write,r['writes'])) or 'Schema retained. No direct write found in the scanned paths.'
        parts.append(f'<tr id="table-{name}"><td><strong>{name}</strong><br>{group(r["group"])}</td><td>{proof}</td><td>{writes}</td></tr>')
    parts.append('</tbody></table></section>')
    section('history','Historical inventories and current review destinations',
            ['Gate 6 source','Historical item','Current scope'],
            ((esc(r['task'])+' · '+esc(r['category']),source(r),links(group(k) for k in r['groups'])) for r in data['history']))
    parts.append('''<p>The schema 34 inventories retain their historical scope. Their qualifications do not transfer to these destinations. <a href="../../crates/connect-store/migrations/155_runtime_session_owner.sql">Migration 155</a> removed the old Session tables. Follow the Session close, roster and lifecycle subjects for current behavior.</p></body></html>''')
    return '\n'.join(parts)+'\n'

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write',action='store_true')
    parser.add_argument('--self-test',action='store_true')
    args=parser.parse_args()
    data=build()
    if args.self_test:
        import copy
        def remove_call(method, caller=None):
            def remove(data):
                sites = data['emitters']
                sites.remove(next(s for s in sites if s['method'] == method
                                  and (caller is None or s['symbol'].split('::')[-1] == caller)))
            return remove
        for remove in [lambda d:d['owners']['WR-005']['readers'].clear(),
                       lambda d:d['tables'].pop('journal'),
                       lambda d:d['callbacks'].clear(),
                       remove_call('stage_confirmed_topology'),
                       remove_call('append_confirmed_movement'),
                       remove_call('append', 'append_confirmed_movement'),
                       remove_call('append_session_batch'),
                       remove_call('append', 'write_batch'),
                       remove_call('append', 'append_new'),
                       remove_call('append_transition_journal', 'finish_session_end'),
                       remove_call('append_transition_journal', 'append_in'),
                       remove_call('append_transition_journal', 'uncertain'),
                       remove_call('append', 'apply_invitation'),
                       remove_call('flush_moves', 'run_group'),
                       remove_call('stage_move', 'device_public'),
                       remove_call('stage_move', 'receipt_event'),
                       lambda d:d['history'][0]['groups'].append('WR-999')]:
            bad=copy.deepcopy(data)
            remove(bad)
            try:
                validate(bad)
            except ValueError:
                continue
            raise ValueError('Inventory accepted an invalid assignment')
    for ext,content in [('html',render(data)),('json',json.dumps(data,ensure_ascii=False,indent=2)+'\n')]:
        path=DOC/f'connect-writer-inventory.{ext}'
        if args.write:
            path.write_text(content)
        else:
            require(path.read_text()==content, f'Stale inventory in {path}')
    print('Generated' if args.write else 'Validated', len(data['owners']),'groups,',len(data['callbacks']),
          'callback bindings,',len(data['emitters']),'append sites,',len(data['history']),'historical references')
if __name__=='__main__':
    main()
