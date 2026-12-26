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
import runpy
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
EVENT = re.compile(r'append(?:_\w+)?|write_batch|runtime_transition_journal|stage_confirmed_topology(?:_with_custody)?|stage_application|stage_message|stage_directory_fact|stage_move|flush_moves|insert_batch')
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
    # These calls extend temporary collections or charge capacity. Match
    # only the reviewed receiver in its own module.
    non_journal = {
        (rust('R/membership/conversation'), 'invalid.append'),
        (rust('D/transition_capacity'), 'budget.append'),
        (rust('authority_writer_boundary'), 'self.confirmed.append'),  # BTreeSet of withdrawal keys
        (rust('release_wait'), 'requests_of(&self.0).append'),  # Vec of the media readers' requests, in memory
        (rust('D/movement_ledger'), 'fact.append_bytes'),
        (rust('D/session_journal'), 'fact.append_bytes'),
        (rust('S/session_runtime/membership_journal/recovery'), 'repair.append_bytes'),
        (rust('S/session_runtime/membership_journal/delivery/lifecycle'), 'row.append_bytes'),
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
        source = re.sub(rb'#\[cfg\(feature = "fault-injection"\)\]\n +fault_hit,', b'\n', source)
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
                arity = node.child_by_field_name('arguments').named_children[1].text.decode() if arg == 'PARENT_BIRTH_FUNCTION' else ''
                callbacks.add((arg, arity, *ref))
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
    'connect_prior_slot_v1': (1, 'Reflect an imported connection state change or deletion in the mounted slot directory, including rollback.'),
    'connect_topology_at_v1': (34, 'Read the confirmed topology time for this installation.'),
    'connect_topology_state_v1': (34, 'Resolve the settled operation state.'),
    'connect_topology_result_v1': (34, 'Resolve the settled operation result.'),
    'connect_attempt_steps_v1': (50, 'Count authenticated handoff progress steps for this operation.'),
    'connect_connection_parent_v161': (36, 'Match the installed Session to the parent conversation.'),
    'connect_grant_changes': (43, 'Enumerate only journaled membership changes in the requested conversation.'),
    'connect_grant_covered': (43, 'Hide an older row once its grant has a journaled successor.'),
    'connect_handoff_basis_v1': (56, 'Return the original handoff basis for this record.'),
    'connect_handoff_field_v1': (50, 'Read the selected physical attempt field for the current owner.'),
    'connect_handoff_records_v1': (56, 'Locate the handoff controls in the current installation.'),
    'connect_is_task_job': (48, 'Classify jobs already owned by a delegated effect.'),
    'connect_observed_stream_v1': (50, 'Resolve the confirmed receiver revision for the same generation.'),
    'connect_openings_v1': (36, 'Enumerate signed Conversation addresses for historical joins.'),
    'connect_room_column_v1': (36, 'Read one opening or policy field from the mounted Conversation directory.'),
    'connect_participant_binding_v161': (36, 'Verify the participant identity, room and epoch for stored parent references.'),
    'connect_private_execution_v1': (55, 'Read the selected committed private attempt or the issuing transaction’s own stage.'),
    'connect_signing_bindings_v161': (45, 'Resolve the authenticated credential bindings for one public signing key.'),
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
    'connect_bootstrap_operations_v1': (59, 'Resolve the journaled operation scope for the exact bootstrap principal and credential.'),
    'connect_withdrawn_v1': (59, 'Enforce current principal and credential withdrawals on bootstrap readers.'),
    'connect_grant_owner_v1': (59, 'Resolve the sealed credential owner.'),
    'connect_identity_names_v1': (45, 'Enumerate installed identity names for historical joins.'),
    'connect_identity_column_v1': (45, 'Read a field of the installed identity, including signed numeric ownership.'),
    'connect_identity_ready_v1': (45, 'Exclude installation rows when the Rust directory is authoritative.'),
    'connect_identity_parent_v161': (45, 'Require a live, assigned Conversation creator in the same tenant.'),
    # 61efa376a: journal recipients and pairing owners resolve through the installed owner.
    'connect_journal_identity_v1': (45, 'Resolve a journal recipient or pairing owner in the installed identity directory.'),
    'connect_issued_endpoint_v1': (45, 'Check the installed endpoint parent.'),
    'connect_issued_device_v1': (45, 'Check the installed device parent.'),
    'connect_issued_credential_v1': (45, 'Check the installed credential parent.'),
    'connect_issued_signing_key_v1': (45, 'Check the installed signing key parent.'),
    'connect_scoped_capture_v161': (35, 'Find the scoped protected capture.'),
    'connect_protected_start_v1': (54, 'Resolve the protected start record.'),
    'connect_private_links_v1': (55, 'Resolve private linkage.'),
    'connect_private_calls_v1': (55, 'Resolve the current private call.'),
    'connect_private_providers_v1': (55, 'Resolve the private provider parent.'),
    'connect_native_rotations_v1': (57, 'Read current native rotations.'),
    'connect_native_ids_v1': (57, 'Read current native identities.'),
    'connect_native_field_v1': (57, 'Resolve the confirmed native field.'),
    'connect_inbound_v161': (58, 'Resolve inbound provider state.'),
    'connect_prepared_sources_v1': (60, 'Read planned connection sources.'),
    'connect_prepared_field_v1': (60, 'Read one prepared connection field.'),
    'commit_hook': (1, 'Suspend affected authority before commit.'),
    'rollback_hook': (2, 'Unwind suspended changes without publishing success.'),
    'update_hook': (2, 'Record pending row changes inside the active unit.'),
}

# Append callers classified after their owner's last review. Recorded on each row.
UNREVIEWED_CALLERS = {
    'runtime_membership/topology/attempts/control/finished': 'Needs independent review: caller added by 9ba179632.',
    'S/session_runtime/membership_journal/catalog': 'Needs independent review of ordinary and paired Task restart settlements.',
}

# Entry into the shared append functions. Dynamic SQL and callbacks are handled separately.
EMITTERS = {
    27:'D/membership',
    34:'runtime_membership/topology',
    35:'protected_sdp/journal protected_sdp/journal/cancel',
    37:'D/session_invitation_turn',
    38:'messages/journal/command',
    40:'artifacts/command',
    42:'tasks/journal',
    43:'membership/journal/command membership/journal/opening membership/journal/idle',
    45:'provisioning/journal enrollment/journal',
    46:'records/mutations/journal records/retention/policy',
    49:'records/objects/write',
    50:'runtime_membership/topology/attempts',
    51:'messages/journal/providers messages/journal/providers/early',
    52:'messages/journal/task',
    53:'tasks/grants/journal',
    54:'protected_sdp/parent',
    55:'transitions/private_execution transitions/private_execution/links transitions/private_execution/provider transitions/private_execution/sip transitions/private_execution/sip/unanswered',
    # finished: 9ba179632 journals the answer to a late cancel of a finished command (needs independent review).
    56:'runtime_membership/topology/attempts/control runtime_membership/topology/attempts/control/finished',
    57:'transitions/native_command',
    58:'transitions/provider_sessions/journal transitions/provider_sessions/journal/incoming transitions/provider_sessions/journal/routes',
    59:'identity/grants',
    60:'connection_control/preparation',
    61:'runtime_membership/releases',
    62:'assistant_lifecycle assistant_lifecycle/session_context',
    63:'transitions/native_command/writes',
    65:'participant_routes/bindings/journal',
    66:'voice/journal voice/journal/commands sip_legs/journal',
    3:('runtime_journal runtime_journal/ends S/session_runtime/durable_open journal_append journal_append/bound '
       'D/transition D/worker_ending S/session_runtime/durable_binding S/session_runtime/ending '
       'S/session_runtime/ending/dispatch S/session_runtime/replace_recovery '
       'S/session_runtime/replace_recovery_journal S/session_runtime/replace_recovery_lifetimes'),
    4:'D/session_journal D/session_journal/consultation D/movement D/movement_ledger/write D/worker_commit',
    5:'S/session_runtime/membership_journal/close_journal/driver S/session_runtime/membership_journal/close_journal/installed',
    # catalog: 0a4513318 settles an interrupted end at restart (needs independent review).
    6:'S/session_runtime/membership_journal/receipt S/session_runtime/membership_journal/recovery S/session_runtime/membership_journal/withdrawal S/session_runtime/membership_journal/end_attempt S/session_runtime/membership_journal/catalog',
    7:'S/session_runtime/membership_journal/delivery/lifecycle/receipt S/session_runtime/membership_journal/delivery/lifecycle/reconcile',
    8:'S/session_runtime/replace/decisions',
    9:'D/operations',
    10:'S/canonical_session_codecs/aggregate/journal',
    11:'D/movement_ledger/setup S/session_runtime/durable_binding/finish',
    14:'conversations',
    15:'records/mutations records/outcomes',
    17:'transitions/rows',
    18:'events/session_journal transitions/native_offers transitions/native_offers/observations connection_control',
    19:'peer_authority/connection_media/data_writes',
    20:('transitions/native_handoffs transitions/native_handoffs/owned_journal transitions/native_replacements/allocation/start/commit '
        'peer_authority/connection_media/admission transitions/native_replacements/public_video '
        'transitions/native_replacements/public_video/runtime_observation transitions/native_replacements/public_video/closed_observation'),
    21:'transitions/native_consultations transitions/native_returns/custody',
    22:'transitions/initial_telephone/media transitions/native_replacements/telephone/runtime/media/lifetime',
    24:'transitions/provider_sessions/lifecycle provider_context',
    25:'peer_authority/connection_media/assistant/provider private_provider/authority private_provider/observations',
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
    for arg, arity, file, symbol, line in scan['hooks']:
        text = (ROOT / file).read_text()
        if arg in HOOK:
            functions = [arg]
        elif arg.startswith('"'):
            functions = [arg.strip('"')]
        elif arg=='&format!("connect_issued_{kind}_v1")' and file==rust('provisioning/resources'):
            names=re.findall(r'for kind in \[(.*?)\]\s*\{',text,re.S)
            require(len(names)==1,'Review the installed resource callback registry')
            functions=['connect_issued_'+k+'_v1' for k in re.findall(r'"(\w+)"',names[0])]
            require(len(set(functions))==len(functions)==4,'Review the installed parent kinds')
        elif arg=='name' and file==rust('runtime_membership/topology/completed'):
            names=re.findall(r'for name in \[(.*?)\]\s*\{',text,re.S)
            require(len(names)==1, 'Review the topology callback registry')
            functions=re.findall(r'"(\w+)"',names[0])
            require(len(functions)==3, 'Review the topology callback names')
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
            if fn=='connect_store_parent_birth_v1':
                require(arity in ('3','5'), 'Unrecognized parent guard arity')
                if arity=='5':
                    group, role = 22, 'Bind a SIP leg audience to an original Session participant and epoch in the pending birth.'
            row = dict(name=fn, group=code(group), responsibility=role, **location(file,symbol,line))
            if arity:
                row['arity'] = int(arity)
            rows.append(row)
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
        if file == rust('conversations') and method == 'stage_application':
            group = code(54)
        elif file == rust('conversations') and symbol != 'insert_artifact_events':
            group = code(18 if symbol == 'insert_session_events' else 13)
        if file == rust('D/movement_ledger/write') and symbol.split('::')[-1] in ('accept_move', 'begin_move'):
            group = code(11)
        row = dict(group=group,method=method,**location(file,symbol,line))
        review = next((note for path, note in UNREVIEWED_CALLERS.items() if rust(path) == file), None)
        if review:
            row['review'] = review
        rows.append(row)
    require(set(groups)=={r['source'].split(':')[0] for r in rows}, 'An append path disappeared')
    return sorted(rows,key=lambda r:(r['group'],r['source']))

def incoming_delivery_binding(schema, original):
    """Match the Rust substitutions against the actual migration's original proof."""
    proof = schema.split('fn bind_reads(')[1].split('const PID:')[0]
    name = 'incoming_contact_delivery_binding'
    require(original.startswith('CREATE TRIGGER '+name+' ') and
            'signed.starts_with("CREATE TRIGGER '+name+' ")' in proof and
            'expected.insert(delivery.into(),bind_reads(&original))' in re.sub(r'\s+', '', schema),
            'Missing original incoming delivery proof at activation')
    def capture(pattern):
        match = re.findall(pattern,proof)
        require(len(match)==1, 'Review incoming delivery proof substitution')
        return match[0]
    physical = capture(r'let\s+legacy\s*=\s*"([^"]+)"')
    owner = capture(r'\.replace\(\s*"([^"]*NEW.actor_credential_id[^"]*)"\s*,\s*""\s*,?\s*\)')
    combined = capture(r'\.replace\(\s*legacy\s*,\s*&format!\(\s*"([^"]+)"')
    require(original.count(physical)==1 and original.count(owner)==1 and
            owner==' AND EXISTS(SELECT 1 FROM credentials k WHERE k.id=NEW.actor_credential_id AND k.identity_id=r.owner_id)' and
            'r.owner_id=NEW.actor_identity_id' in original and
            'candidate.value)=json(NEW.candidate_json)' in original and
            "v.direction='inbound' AND v.provider_id=r.provider_id" in physical and
            "v.ingress_id=json_extract(NEW.candidate_json,'$.view.route_id')" in physical and
            "json_extract(v.source_json,'$.request.conversation_id')=json_extract(NEW.candidate_json,'$.view.conversation_id')" in physical,
            'Incoming delivery lost its original actor, candidate or call binding')
    pairs = [('provider','r.provider_id'),('route',"json_extract(NEW.candidate_json,'$.view.route_id')"),
             ('room',"json_extract(NEW.candidate_json,'$.view.conversation_id')")]
    scope = ' AND '.join(f"json_extract(connect_inbound_v161(NEW.provider_call_id),'$.{k}')={v}" for k,v in pairs)
    require(combined=='({legacy} OR ('+scope+'))', 'Incoming execution must verify provider, route and room')
    return original.replace(owner,'').replace(physical,combined.format(legacy=physical))


def incoming_parent_guards(db, schema, contact_tables, reference):
    """Compile the same generated trigger bodies, then report them as Rust-owned."""
    actors = schema.split('fn incoming_actors(')[1].split('fn sip_issuer(')[0]
    compact = re.sub(r'\s+', '', actors)
    targets = re.findall(r'"(incoming_contact_\w+)"',actors.split('let resource')[0])
    hold = '(SELECT resource_id FROM incoming_contact_holds WHERE id=NEW.hold_id)'
    require(len(targets)==len(contact_tables) and set(targets)==contact_tables and
            'incoming_actors(&mut definitions)' in schema and
            'iftable=="incoming_contact_deliveries"{"NEW.resource_id"}else{"'+hold.replace(' ','')+'"}' in compact and
            '"connect_parent_v161_{table}_actor"' in actors and
            '"EXISTS(SELECT 1 FROM {table} WHERE actor_credential_id=OLD.id)"' in actors and
            'references.join(" OR ")' in actors,
            'Incoming contact actor guard targets or parent selection changed')
    def template(prefix, source):
        options = [s for s in re.findall(r'format!\(\s*"([^"]+)"',source) if s.startswith(prefix)]
        require(len(options)==1, 'Missing incoming trigger template '+prefix)
        return options[0]
    insert = template('CREATE TRIGGER {name} BEFORE INSERT ON {table}',actors)
    delete = template('CREATE TRIGGER {name} BEFORE DELETE ON credentials',actors)
    call = template('CREATE TRIGGER {name} BEFORE INSERT ON incoming_contact_deliveries',schema)
    # Check each side of the credential lookup. A stale journal credential
    # cannot fall through to a bootstrap row with the same identifier.
    normalized = ' '.join(insert.split())
    require(normalized.count(' OR ')==2 and all(s in normalized for s in (
        'WHEN NOT EXISTS(SELECT 1 FROM incoming_contact_resources r JOIN identities i ON i.id=r.owner_id AND i.tenant_id=r.tenant_id AND i.revoked=0 WHERE r.id={resource} AND r.owner_id=NEW.actor_identity_id)',
        'OR connect_withdrawn_v1(NEW.actor_identity_id,NEW.actor_credential_id) OR NOT EXISTS(',
        'connect_issued_credential_v1(NEW.actor_credential_id)',
        'CASE WHEN value IS NULL THEN EXISTS(SELECT 1 FROM credentials k WHERE k.id=NEW.actor_credential_id AND k.identity_id=NEW.actor_identity_id AND k.revoked=0 AND k.issued_at<=NEW.created_at AND k.expires_at>NEW.created_at)',
        "ELSE json_extract(value,'$.id')=NEW.actor_credential_id AND json_extract(value,'$.identity_id')=NEW.actor_identity_id AND json_extract(value,'$.revoked')=0 AND json_extract(value,'$.issued_at')<=NEW.created_at AND json_extract(value,'$.expires_at')>NEW.created_at END)",
    )), 'Incoming credential guard lost owner, tenant, withdrawal or validity checks')
    require('WHEN {refs} BEGIN SELECT RAISE(ABORT,' in delete and
            'WHEN NEW.provider_call_id IS NOT NULL AND (NEW.hold_id IS NULL OR (NOT EXISTS(SELECT 1 FROM provider_session_voice WHERE id=NEW.provider_call_id) AND connect_inbound_v161(NEW.provider_call_id) IS NULL))' in call,
            'Missing incoming parent deletion or provider-call proof')
    result = []
    def record(table, name, sql, **values):
        require('BEGIN SELECT RAISE(ABORT,' in sql and sql.count(';')==1 and
                (name in schema or name==f'connect_parent_v161_{table}_actor'),
                'Unexpected incoming trigger '+name)
        db.execute(sql.format(name=name,table=table,**values))
        require(db.execute("SELECT tbl_name FROM sqlite_schema WHERE type='trigger' AND name=?",(name,)).fetchone()==(table,),
                'Incorrect incoming trigger table '+name)
        result.append(reference(table,name,sql))
    # db_schema enumerates literal migration triggers separately. Roll back
    # generated DDL after SQLite validates the templates, before enumeration.
    db.execute('SAVEPOINT incoming_guards')
    for table in targets:
        record(table, f'connect_parent_v161_{table}_actor', insert,
               resource='NEW.resource_id' if table=='incoming_contact_deliveries' else hold)
    refs = ' OR '.join(f'EXISTS(SELECT 1 FROM {t} WHERE actor_credential_id=OLD.id)' for t in targets)
    record('credentials','connect_parent_v161_incoming_credential',delete,refs=refs)
    record('incoming_contact_deliveries','connect_parent_v161_incoming_call',call)
    db.execute('ROLLBACK TO incoming_guards')
    db.execute('RELEASE incoming_guards')
    return result


def participant_schema(store, binding, digest):
    """Follow the fresh-only parent DDL adapter without invoking a live owner."""
    path = store/'membership/journal/parent_schema.rs'
    source = path.read_text()
    schema = source.split('#[cfg(test)]')[0]
    digest.update(schema.encode())
    require('membership::journal::parent_schema::require_empty(&tx)?' in binding and
            binding.index('peer_credentials::bindings::install(&tx)?') <
            binding.index('membership::journal::parent_schema::install(&tx)?') <
            binding.index('authority_writer_boundary::schema::install(&tx)?'), 'Store installation order changed')
    adapter = re.search(r'const BASE: &str = include_str!\("\.\./\.\./\.\./(migrations/\w+\.sql)"\)',schema)[1]
    append = re.search(r'const APPEND: &str = include_str!\("\.\./\.\./\.\./(migrations/\w+\.sql)"\)',schema)[1]
    adapted = set(re.findall(r'parent_schema::declarations\(\s*include_str!\(\s*"\.\./(migrations/\w+\.sql)"',binding))
    declarations = schema.split('fn declarations(')[1].split('fn bind_reads(')[0]
    clauses = [(json.loads(a), json.loads(b)) for a,b in
               re.findall(r'\.replace\(\s*("[^"]+")\s*,\s*("[^"]*")\s*,?\s*\)',declarations)]
    contact_tables = {'incoming_contact_deliveries','incoming_contact_audit','incoming_contact_rejections'}
    incoming = 'migrations/073_incoming_contact_routing.sql'
    creator = 'migrations/154_conversation_creator.sql'
    parent_pairs = {
        (' delivery_id TEXT NOT NULL REFERENCES context_deliveries(id),\n memory_kind',
         ' delivery_id TEXT NOT NULL,\n memory_kind'): 'migrations/064_agent_observation_contracts.sql',
        ('provider_call_id TEXT REFERENCES provider_session_voice(id)','provider_call_id TEXT'): incoming,
        ('actor_credential_id TEXT NOT NULL REFERENCES credentials(id)','actor_credential_id TEXT NOT NULL'): incoming,
        ('creator_identity TEXT REFERENCES identities(id)','creator_identity TEXT'): creator,
        (' credential_id TEXT NOT NULL REFERENCES credentials(id),\n actor_id TEXT NOT NULL REFERENCES identities(id),\n destination TEXT NOT NULL,',
         ' credential_id TEXT NOT NULL,\n actor_id TEXT NOT NULL,\n destination TEXT NOT NULL,'): 'migrations/009_sip_legs.sql',
        (' credential_id TEXT REFERENCES credentials(id),\n wire_request_id TEXT,',
         ' credential_id TEXT,\n wire_request_id TEXT,'): 'migrations/014_media_end_authority.sql',
        (' FOREIGN KEY(owner_id,tenant_id) REFERENCES identities(id,tenant_id),\n FOREIGN KEY(conversation_id,tenant_id)',
         ' FOREIGN KEY(conversation_id,tenant_id)'): 'migrations/019_gate6.sql',
        (' owner_id TEXT NOT NULL REFERENCES identities(id),\n PRIMARY KEY(kind,id), UNIQUE(kind,id,conversation_id)',
         ' owner_id TEXT NOT NULL,\n PRIMARY KEY(kind,id), UNIQUE(kind,id,conversation_id)'): 'migrations/021_membership_audiences.sql',
        # 61efa376a resolves journal, pairing and mutation-context parents through
        # the installed owner, so these four foreign keys are dropped on fresh
        # installs. 3960cd0e1 then checks journal parents inside the one append
        # and drops the pairing and actor triggers. Both are reviewed changes.
        ('    recipient TEXT NOT NULL REFERENCES identities(id),\n    conversation_id TEXT NOT NULL REFERENCES conversations(id),\n    kind TEXT NOT NULL,',
         '    recipient TEXT NOT NULL,\n    conversation_id TEXT NOT NULL,\n    kind TEXT NOT NULL,'): 'migrations/002_conversations.sql',
        (' id TEXT PRIMARY KEY, owner TEXT NOT NULL REFERENCES identities(id),\n peer TEXT NOT NULL REFERENCES identities(id), credential TEXT NOT NULL REFERENCES credentials(id),',
         ' id TEXT PRIMARY KEY, owner TEXT NOT NULL,\n peer TEXT NOT NULL, credential TEXT NOT NULL,'): 'migrations/017_contacts.sql',
        (' peer_credential TEXT REFERENCES credentials(id)\n',' peer_credential TEXT\n'): 'migrations/017_contacts.sql',
        ('actor TEXT NOT NULL REFERENCES identities(id),operation_id TEXT NOT NULL);',
         'actor TEXT NOT NULL,operation_id TEXT NOT NULL);'): 'migrations/027_event_provenance.sql',
    }
    # Three removed participant references plus the exact mapped parent clauses.
    require(set(parent_pairs.values()) <= adapted and len(clauses)==declarations.count('.replace(')==len(parent_pairs)+3 and
            set((a,b) for a,b in clauses if b)==set(parent_pairs) and
            all(' REFERENCES participants(' in a for a,b in clauses if not b),
            'Review parent declaration transformation')
    def prepare(file,sql):
        if file in adapted:
            for clause,replacement in clauses:
                if replacement and clause in sql:
                    expected = parent_pairs[clause,replacement]
                    require(file==expected, f'Unexpected parent declaration in {file}')
                sql=sql.replace(clause,replacement)
        return sql

    def install(db, prior):
        # Compare the actual old FK pairs with the generated guard destinations.
        def keys(c):
            return list(c.execute("""SELECT t.name,fk."from",fk."table",fk."to",fk.on_update,fk.on_delete
                FROM sqlite_schema t,pragma_foreign_key_list(t.name,'main') fk WHERE t.type='table'"""))
        old = keys(prior)
        direct = {(t,field) for t,field,parent,col,_,_ in old
                  if parent=='participants' and col=='participant_id'}
        contacts = {(t,'actor_credential_id','credentials','id','NO ACTION','NO ACTION') for t in contact_tables}
        contacts.add(('incoming_contact_deliveries','provider_call_id','provider_session_voice','id','NO ACTION','NO ACTION'))
        replacements = contacts | {('conversations','creator_identity','identities','id','NO ACTION','NO ACTION')}
        replacements.update((table, column, parent, key, 'NO ACTION', 'NO ACTION')
                            for table,column,parent,key in (
                                ('agent_observation_contracts','delivery_id','context_deliveries','id'),
                                ('sip_legs','actor_id','identities','id'),
                                ('sip_legs','credential_id','credentials','id'),
                                ('media_end_intents','credential_id','credentials','id'),
                                ('audience_resources','owner_id','identities','id'),
                                ('operations','owner_id','identities','id'),
                                ('operations','tenant_id','identities','tenant_id'),
                                # 61efa376a: owner-resolved journal, pairing and
                                # mutation-context parents (see parent_pairs).
                                ('journal','recipient','identities','id'),
                                ('journal','conversation_id','conversations','id'),
                                ('contact_pairings','owner','identities','id'),
                                ('contact_pairings','peer','identities','id'),
                                ('contact_pairings','credential','credentials','id'),
                                ('contact_pairings','peer_credential','credentials','id'),
                                ('journal_context','actor','identities','id')))
        require(replacements.issubset(old) and
                sorted(keys(db))==sorted(row for row in old if row[2]!='participants' and row not in replacements),
                'Unexpected foreign key change during participant, creator, media or contact binding')
        links = schema.split('const LINKS:')[1].split('= &[')[1].split('];')[0]
        targets = re.findall(r'\(\s*"(\w+)"\s*,\s*(PID|"\w+")\s*,',links)
        mapped = {(name,'participant_id' if col=='PID' else col.strip('"')) for name,col in targets}
        require(len(targets)==len(direct) and mapped==direct, f'Participant references and guards differ {direct^mapped}')
        require('CREATE TRIGGER {name} BEFORE {kind} ON {table}' in schema and
                '"INSERT".into()' in schema and 'UPDATE OF {columns}' in schema and
                'connect_parent_v161_referenced' in schema and 'connect_parent_v161_owned' in schema,
                'Review the participant guard generator')
        signing = (store/'peer_credentials/bindings.rs').read_text()
        view = re.search(r'const VIEW_SQL\s*:\s*&str\s*=\s*"([^"]+)"',signing)[1]
        digest.update(view.encode())
        previous = db.execute("SELECT type,name,sql FROM sqlite_schema WHERE type IN ('trigger','view') ORDER BY rowid").fetchall()
        db.execute(view)
        require(any(name=='incoming_contact_delivery_binding' and kind=='trigger' for kind,name,_ in previous),
                'Missing incoming delivery binding')
        # Match the stored program read substitutions, preserving all DML.
        for kind,name,sql in previous:
            changed = re.sub(r'\b(FROM|JOIN)\s+participants\b',
                             r'\1 connect_current_participants_v161', sql)
            changed = re.sub(r'\b(FROM|JOIN) credential_signing_keys ',
                             r'\1 issued_signing_bindings ', changed)
            if name=='incoming_contact_delivery_binding':
                changed=incoming_delivery_binding(schema,changed)
            if changed!=sql:
                require(re.fullmatch(r'\w+',name),f'Invalid schema name {name}')
                db.execute(f'DROP {kind} main."{name}"')
                db.execute(changed)
        require(db.execute('PRAGMA main.user_version').fetchone()==(162,), 'Unexpected participant schema version')
        # Record the runtime-generated guards distinctly from migration SQL.
        # Their registration and query boundaries are audited under WR-036.
        def reference(target, name, marker):
            line=schema.count('\n',0,schema.index(marker))+1
            return target,dict(name=name,source=f'{path.relative_to(ROOT)}:{line}',generated=True)
        require('if table == "journal" && action == "insert" {' in schema and
                'c.execute_batch(APPEND)' in schema.split('programs().values()')[1],
                'Review the journal guard and the final migration')
        result=[reference(target, f'connect_parent_v161_{target}_{action}', f'"{target}"')
                for target,_ in sorted(mapped) for action in ['insert','update']
                # The journal append states this check itself.
                if (target,action)!=('journal','insert')]
        result.extend(reference('participants',name,name) for name in
                      ('connect_parent_v161_referenced','connect_parent_v161_owned'))
        # Compile the same creator, issuer and media owner guards as the Session checker.
        # Only the generated references survive this fixture savepoint.
        guards = runpy.run_path(str(ROOT/'scripts/check-session-runtime-schema.py'))['parent_guards']
        db.execute('SAVEPOINT creator_guards')
        for target,name,marker,sql in guards(schema):
            db.execute(sql)
            require(db.execute("SELECT tbl_name FROM sqlite_schema WHERE type='trigger' AND name=?", (name,)).fetchone()==(target,),
                    'Incorrect generated parent trigger '+name)
            result.append(reference(target,name,marker))
        db.execute('ROLLBACK TO creator_guards')
        db.execute('RELEASE creator_guards')
        result.extend(incoming_parent_guards(db,schema,contact_tables,reference))
        return result
    return adapter,append,prepare,install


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
        triggers,generated = {},[]
        if crate=='store':
            final,append,prepare,install=participant_schema(store,binding,digest)
            # Later migrations run after the parent bindings and the append.
            paths = ([p for p in paths if p < final] + [final,append]
                     + [p for p in paths if p > final])
            prior=sqlite3.connect(':memory:')
            for name,arity in [('connect_session_source_v1',2),('connect_session_original_v1',5)]:
                prior.create_function(name,arity,forbid)
        for path in paths:
            src = base/path
            sql = src.read_text()
            digest.update(sql.encode())
            if crate=='store' and path not in (final,append):
                prior.executescript(sql)
                sql=prepare(path,sql)
            if crate=='store' and path==append:
                # It replaces two programs, so it follows the generated guards.
                generated=install(db,prior)
            db.executescript(sql)
            for decl in re.finditer(r'\bCREATE\s+TRIGGER\s+(?:IF NOT EXISTS\s+)?(\w+)',sql,re.I):
                triggers[decl[1]] = f'{src.relative_to(ROOT)}:{sql.count(chr(10),0,decl.start())+1}'
        version = int(Path(paths[-1]).stem.split('_')[0])
        if crate=='store':
            require(int(re.search(r'const SCHEMA_VERSION: u32 = (\d+)',binding)[1])==version,'Stale Store version')
            prior.close()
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
        for target,trigger in generated:
            tables[target]['triggers'].append(trigger)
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
    return temporary

# Replacements are explicitly named in WR-013/014/019/038/039/043/047/048.
# Even a single direct mutation on a historical relation is a regression.
RETIRED_RUNTIME_WRITERS = {
    'native_consultation_joins', 'native_consultation_attempts', 'native_consultation_returns',
    'agent_observation_contracts', 'connector_incoming', 'conversation_closure_facts', 'history_shares',
    'membership_invitations', 'message_attachments', 'native_data_messages',
    'native_data_recipients', 'receipt_preferences', 'task_claims',
    'task_effect_authority', 'task_effects', 'task_events', 'task_replies', 'task_requests',
}

def retired_writers(tables):
    empty = {k for k,v in tables.items() if not v['writes']}
    # Historical declarations remain in schema 163. Their replacements own
    # journal facts. Reintroducing a writer or losing one elsewhere requires
    # a new ownership review.
    retired_signals = {'native_dtmf_recipients','native_dtmf_gateways',
                       'native_dtmf_established_gateways','native_dtmf_sources'}
    retired_media = {'native_private_lifetimes','native_webrtc_ice_operations','native_webrtc_ice_state',
                     'native_connection_flow_facts','native_replacement_media_steps'}
    retired_contacts = {'contact_pairings','incoming_contact_receipts','incoming_contact_resources','incoming_contact_holds',
                        'incoming_contact_deliveries','incoming_contact_audit','incoming_contact_rejections'}
    retired_voice = {'voice_ingress','connector_voice_observations','provider_voice_ingress'}
    retired_admissions = {'media_end_intents', 'media_start_admissions', 'vapi_session_setups'}
    # Each old call table still has one self-trigger. No Rust path can restart it.
    for table, trigger in [('voice_calls', 'call_state_revision'), ('sip_legs', 'sip_state_revision')]:
        require([(r.get('trigger_on'),r['symbol'],r['action']) for r in tables[table]['writes']]
                == [(table,trigger,'UPDATE')], f'Unexpected historical writer for {table}')
    retired = retired_signals | retired_media | retired_contacts | retired_voice | retired_admissions | {'identity_subjects'} | RETIRED_RUNTIME_WRITERS
    require(empty == retired, f'Review changed SQL writer coverage {sorted(empty ^ retired)}')

def historical():
    # Positions do not establish coverage. Bind each original identity explicitly.
    authority = {
        'ordinary-authority-mutations':[5,6,12,13,14,22,23,45,64,65,66],
        'task-control-and-delegated-effects':[16], 'protected-graph-commits':[6,17,18,20],
        'trusted-session-facades':[6,7,18], 'held-composition':[1,12,13,17],
        'http-retry':[1,14], 'provider-runtime-writers':[24],
        'voice-sip-runtime-writers':[22,66], 'provider-route-tenant-authority':[12,24,45,65],
        'sms-policy-authority':[23,64,65], 'runtime-candidate-recheck':[2,18],
        'protected-provider-task-setup':[16,24], 'signed-callback-busy-retry':[1,24],
        'operation-worker-and-bounded-recovery':[8,17,28], 'owned-runtime-startup':[4,26,29,45,64,65,66],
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
        'voice.rs/event':[22,66], 'rows.rs/event':[17], 'acknowledge':[14],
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

EXACT_APPEND_PATHS = {
    (4, 'append_consultation_join', 'append_session_batch'): ['D/session_journal/consultation'],
    (4, 'append_task_session', 'append_session_batch'): ['D/session_journal'],
    (6, 'submit_group', 'append_consultation_join'): ['S/session_runtime/membership_journal/receipt'],
    (6, 'submit_group', 'append_task_session'): ['S/session_runtime/membership_journal/receipt'],
    (6, 'submit_group', 'append_session_facts'): ['S/session_runtime/membership_journal/receipt'],
    # 0a4513318: restart settlement of an interrupted end (needs independent review).
    (6, 'load_installed_with', 'append_session_facts'): ['S/session_runtime/membership_journal/catalog'],
    (6, 'load_installed_with', 'append_task_session'): ['S/session_runtime/membership_journal/catalog'],
    (6, 'issue_bound', 'append_session_facts'): ['S/session_runtime/membership_journal/end_attempt'],
    (43, 'commit', 'append_application'): ['membership/journal/idle'],
    (55, 'commit_if', 'append_application'): ['transitions/private_execution', 'transitions/private_execution/sip'],
    (66, 'commit', 'append_application'): ['voice/journal', 'sip_legs/journal'],
    (66, 'stage', 'stage_application'): ['voice/journal/commands', 'sip_legs/journal'],
}

def validate(data):
    owners = data['owners']
    tables = data['tables']
    assignments = [t for o in owners.values() for t in o['tables']]
    require(sorted(assignments)==sorted(tables),'Each schema table needs exactly one owner group')
    retired_writers(tables)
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
        (3, 'append_runtime_end', 'append_transition_journal'),
        (3, 'append_end_in', 'append_runtime_end'),
        (3, 'append_in', 'append_transition_journal'),
        (3, 'uncertain', 'append_transition_journal'),
        (3, 'write', 'insert_batch'),
        (4, 'run_started', 'flush_moves'),
        (11, 'begin_setup', 'stage_move'),
        (11, 'settle_setup', 'stage_move'),
        (27, 'directory_change', 'stage_directory_fact'),
        (27, 'stage_directory_fact', 'write_batch'),
        (27, 'next_directory_seq', 'write_batch'),
        (37, 'invitation_turn', 'stage_directory_fact'),
        (30, 'flush_admissions', 'stage_move'),
        (30, 'device_public', 'stage_move'),
        (33, 'accept_receipt', 'stage_move'),
        (33, 'receipt_event', 'stage_move'),
        (20, 'complete_native_handoff', 'stage_confirmed_topology'),
        (20, 'project_replacement_metadata_in', 'stage_confirmed_topology_with_custody'),
        (21, 'complete_native_consultation', 'stage_confirmed_topology'),
        (21, 'complete_native_consultation_return', 'stage_confirmed_topology'),
        (22, 'prepare_telephone_publication', 'stage_confirmed_topology'),
        (34, 'stage_confirmed_topology', 'stage_confirmed_topology_with_custody'),
        (34, 'stage_confirmed_topology_with_custody', 'append_confirmed_movement_group'),
        (4, 'append_confirmed_movement', 'append_confirmed_movement_group'),
        (4, 'append_confirmed_movement_group', 'append_store_group'),
        (4, 'append_application', 'append_application_group'),
        (4, 'append_application_group', 'append_store_group'),
        (4, 'append_store_group', 'append'),
        (35, 'append', 'append_session_facts'),
        (38, 'commit_message', 'append_application'),
        # c60c0b525 stages a message with its body bytes through stage_message,
        # the staging primitive stage_application now delegates to.
        (38, 'stage_send', 'stage_message'),
        (40, 'stage_application', 'stage_message'),
        (40, 'commit', 'append_application_group'),
        (42, 'stage', 'stage_application'),
        (43, 'stage', 'stage_application'),
        (43, 'open', 'stage_application'),
        (43, 'commit', 'append_application'),
        (45, 'register', 'append_application'),
        (45, 'append', 'append_application'),
        (45, 'commit', 'append_application_group'),
        (46, 'stage', 'stage_application'),
        (46, 'configure', 'append_application'),
        (49, 'stage', 'stage_application'),
        (50, 'commit_with_issue', 'append_application'),
        (51, 'stage', 'stage_application'),
        (51, 'admit', 'stage_application'),
        (52, 'assign_reply', 'stage_application'),
        (53, 'stage', 'stage_application'),
        (54, 'commit', 'append_application'),
        (55, 'commit_if', 'append_application'),
        (56, 'commit', 'append_application'),
        (57, 'commit_with_history', 'append_application_group'),
        (58, 'commit', 'append_application'),
        (58, 'commit', 'append_application_group'),
        (59, 'commit', 'append_application'),
        (60, 'stage', 'stage_application'),
        (61, 'commit_provider_release', 'append_application'),
        (62, 'append', 'append_application'),
        (63, 'commit', 'append_application'),
        (65, 'commit', 'append_application'),
        (65, 'stage_availability', 'stage_application'),
        (66, 'commit', 'append_application'),
        (66, 'stage', 'stage_application'),
        (6, 'submit_group', 'append_consultation_join'),
        (6, 'submit_group', 'append_session_facts'),
        (6, 'load_installed_with', 'append_session_facts'),
        (6, 'load_installed_with', 'append_task_session'),
        (6, 'issue_bound', 'append_session_facts'),
        (6, 'submit_group', 'append_task_session'),
        (4, 'append_consultation_join', 'append_session_batch'),
        (4, 'append_task_session', 'append_session_batch'),
        (4, 'append_session_facts', 'append_session_batch'),
        (4, 'append_session_batch', 'write_batch'),
        (4, 'write_batch', 'append'),
    ]:
        # The voice and SIP writers share a subject but require distinct
        # paths. Two occurrences in one file cannot replace the other writer.
        expected = EXACT_APPEND_PATHS.get((group, caller, method))
        if expected:
            paths = [site['source'].split(':')[0] for site in data['emitters']
                     if site['group'] == code(group) and site['symbol'].split('::')[-1] == caller
                     and site['method'] == method]
            require(sorted(paths) == sorted(map(rust, expected)),
                    f'Review {code(group)} paths from {caller} to {method}: {paths}')
        else:
            require(calls[code(group), caller, method] == 1,
                    f'Expected one {code(group)} call from {caller} to {method}')
    require({c['name'] for c in data['callbacks']}==set(HOOKS), 'Unmapped callback')
    require(sorted((c.get('arity',0), c['group']) for c in data['callbacks']
                   if c['name']=='connect_store_parent_birth_v1')==[(3,code(14)),(5,code(22))],
            'Missing parent or Session appearance guard')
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
            ((esc(r['name'] + (f"/{r['arity']}" if 'arity' in r else '')),source(r),esc(r['responsibility']),group(r['group'])) for r in data['callbacks']))
    parts.append('<p>Each append link identifies a call site in a writer, delegate or batch. Several sites can lead to the same SQL statement. Use measured traces for the number of writes. Calls to append are checked across all four libraries. The scanner excludes unrelated collection, capacity and attachment operations by exact module and function.</p>')
    section('append','Append, staging and delegation calls',['Owner','Caller','Append boundary'],
            ((group(r['group']),source(r),esc(r['method'] + (' · ' + r['review'] if 'review' in r else ''))) for r in data['emitters']))
    section('temporary','Connection-local change staging',['Temporary table','Write','Recipient'],
            ((esc(r['table']),write(r),group(r['group'])) for r in data['temporary']))
    parts.append('''<section id="tables"><h2>Table ownership and SQL writes</h2>
<p>Store compiles the <a href="../../crates/connect-store/src/authority_writer_boundary/footprints.json">scope footprints</a> into per-row guards in <a href="../../crates/connect-store/src/authority_writer_boundary/schema.rs">schema.rs</a>. A registered unit is required even when no extra scope appears. The trigger list includes migration declarations and the generated participant references from WR-036. Other runtime guards and temporary observers appear in the callback and owner sections. Durable tables have an independent Rust writer.</p>
<table><thead><tr><th>Table and owner</th><th>Authority and migration triggers</th><th>Direct SQL literals and trigger effects</th></tr></thead><tbody>''')
    for name,r in sorted(tables.items()):
        proof = links(esc(s) for s in r['scopes']) or ('Store unit' if r['database']=='store' else 'Durable writer')
        if r['require_base']:
            proof+=' · base required'
        if r['triggers']:
            proof+=f'<details><summary>{len(r["triggers"])} schema triggers</summary>'+links(map(source,r['triggers']))+'</details>'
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
        def remove_call(method, caller=None, group=None, path=None):
            def remove(data):
                sites = data['emitters']
                sites.remove(next(s for s in sites if s['method'] == method
                                  and (caller is None or s['symbol'].split('::')[-1] == caller)
                                  and (group is None or s['group'] == code(group))
                                  and (path is None or s['source'].split(':')[0] == rust(path))))
            return remove
        for remove in [lambda d:d['owners']['WR-005']['readers'].clear(),
                       lambda d:d['tables'].pop('journal'),
                       lambda d:d['callbacks'].clear(),
                       lambda d:d['callbacks'].remove(next(s for s in d['callbacks'] if s.get('arity')==5)),
                       remove_call('stage_confirmed_topology'),
                       remove_call('append_confirmed_movement_group', 'stage_confirmed_topology_with_custody'),
                       remove_call('append_store_group', 'append_confirmed_movement_group'),
                       remove_call('append_store_group', 'append_application_group'),
                       remove_call('append', 'append_store_group'),
                       remove_call('append_application','register',45),
                       remove_call('append_application','commit',65),
                       remove_call('stage_application','stage_availability',65),
                       *(remove_call(method, caller, group, path)
                         for (group, caller, method), paths in EXACT_APPEND_PATHS.items()
                         for path in paths),
                       *(lambda d, t=t: d['tables'][t]['writes'].append(dict(action='INSERT',symbol='unreviewed'))
                         for t in ('voice_calls','sip_legs','media_end_intents','media_start_admissions','vapi_session_setups',*sorted(RETIRED_RUNTIME_WRITERS))),
                       remove_call('append_application_group','commit',58),
                       remove_call('stage_application','open'),
                       remove_call('stage_directory_fact','invitation_turn'),
                       remove_call('append_application','commit_if'),
                       remove_call('append_application_group','append_application'),
                       remove_call('append_session_batch','append_consultation_join',4),
                       remove_call('append_session_batch','append_session_facts',4),
                       remove_call('append', 'write_batch'),
                       remove_call('append', 'append_new'),
                       remove_call('append_transition_journal', 'finish_session_end'),
                       remove_call('append_transition_journal', 'append_in'),
                       remove_call('append_transition_journal', 'uncertain'),
                       remove_call('stage_directory_fact', 'directory_change'),
                       remove_call('flush_moves', 'run_started'),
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
