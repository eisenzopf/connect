#!/usr/bin/env python3
"""Check the edit plan against the numbered validation graph and checkpoint inventory."""
import argparse
from runtime_validation_receipts import LOWER_LEVEL_REVIEWS, log_result, references, regression_batches, validate_receipts, verify_log
import copy
import hashlib
import html
import json
import re
import subprocess
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
OUTPUT = DOC / 'connect-runtime-edit-plan.html'
TEMPLATE = ROOT / 'scripts/runtime-edit-plan-template.html'
esc = html.escape

# Freeze the original request. A newly discovered finding has a new stable
# number and cannot silently replace one of the original 50.
ORIGINAL = frozenset(f'ALIGN-{i:03d}' for i in range(1, 51))


# Preserve the reviewed implementation scope independently of its live status.
ACTIVE_BATCH = frozenset(f'ALIGN-{i:03d}' for i in (
    4, 8, 11, 12, 13, 15, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29,
    30, 34, 35, 36, 37, 41, 49, 50, 51, 52,
))


def tracker_counts(gaps):
    rows = list(gaps)
    open_items = [g for g in rows if not g.get('source_corrected')]
    return len(rows), len(rows) - len(open_items), len(open_items), sum(g['priority'] == 1 for g in open_items)


def tracker_summary(gaps, active):
    total, corrected, remaining, _ = tracker_counts(gaps)
    pending = {code for code, row in active.items() if row.get('coding') != 'Verified'}
    p1 = sum(g['id'] in pending and g['priority'] == 1 for g in gaps)
    if not pending and not remaining:
        priorities = sum(g['id'] in active and g['priority'] == 1 for g in gaps)
        return (f'{corrected} of {total} findings have source corrections. '
                f'Both reviewers approved all {len(active)} batch items, including {priorities} P1s.')
    return (f'{corrected} of {total} findings have source corrections. '
            f'{remaining} await source changes. {len(pending)} batch items await sign-off, including {p1} P1s.')


def check_batch_scope(active):
    require(active.keys() == ACTIVE_BATCH, 'Unexpected or missing finding in the 28-item implementation batch')
    # Preserve cross-cutting edges as well as the union of passing case IDs.
    cases = {code: sorted(row['checks']) for code, row in active.items()}
    digest = hashlib.sha256(json.dumps(cases, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    require(digest == read('action-expectations')['batch_checks_sha256'],
            'Review changed finding-to-regression links against the master index')


def batch_results(active, index):
    # Shared case IDs count once, even if several findings rely on them.
    cases = {case for row in active.values() for case in row['checks']}
    require(all(index.get(case, {}).get('kind') == 'Regression reference' for case in cases),
            'Missing active batch regression')
    tally = Counter(index[case]['status'] for case in cases)
    return cases, (f'<strong>{len(cases)} distinct regression checks</strong> · '
                   + ' · '.join(f'{n} {state.lower()}' for state, n in sorted(tally.items())))


def check_batch_closure(workstreams, active, gaps, index):
    check_batch_scope(active)
    # Validate individual sign-offs even while other workstreams are open.
    # Identifying reviewers and linking evidence makes the decision auditable.
    # The reviewer still judges the evidence and its coverage.
    corrected = {g['id'] for g in gaps if g.get('source_corrected')}
    verified = set()
    for code, row in active.items():
        if row.get('coding') != 'Verified':
            require('verification' not in row, f'Unexpected sign-off on unfinished {code}')
            continue
        require(code in corrected and row.get('next') is None, f'Work still pending on {code}')
        require(row['checks'], f'Missing batch checks for {code}')
        pending = [case for case in row['checks'] if index.get(case, {}).get('status') != 'Passed']
        require(not pending, f'Pending batch checks for {code} ' + ', '.join(pending))
        record = row.get('verification')
        require(isinstance(record, dict), f'Missing sign-off for {code}')
        reviewers = record.get('reviewers')
        require(isinstance(reviewers, list) and all(isinstance(r, str) and r.strip() for r in reviewers),
                f'Missing reviewers for {code}')
        names = {r.strip().casefold() for r in reviewers}
        authors = {r.strip().casefold() for r in row['implementation'].split(',')}
        require(len(names) >= 2 and names.isdisjoint(authors), f'Independent reviewers required for {code}')
        evidence = record.get('evidence')
        require(isinstance(evidence, list) and evidence and all(
            isinstance(ref, str) and ref.startswith('docs/') and '..' not in Path(ref).parts
            for ref in evidence), f'Missing behavior evidence for {code}')
        for ref in evidence:
            source(ref)
        verified.add(code)
    if all(state == 'done' for state in workstreams.values()):
        require(verified == ACTIVE_BATCH, 'Migration cannot close before sign-off on '
                + ', '.join(sorted(ACTIVE_BATCH - verified)))


def check_tracker_links(gaps, index, write):
    """Keep the plans and the status page in sync with the checked data."""
    status_page = 'session-runtime-migration-status.html'
    active = read('runtime-active-batch')
    check_batch_scope(active)
    _, checks = batch_results(active, index)
    verified = sum(row.get('coding') == 'Verified' for row in active.values())
    require(f'{status_page}#batch-dependency' in TEMPLATE.read_text(),
            'The active batch must link to the migration completion criteria')
    for page in ('session-runtime-migration-plan.html', 'session-runtime-migration-status.html',
                 'connect-journal-validation-plan.md'):
        file = DOC / page
        before = file.read_text()
        if page.endswith('.html'):
            require('id="batch-dependency"' in before
                    and 'connect-runtime-edit-plan.html#active-batch' in before,
                    f'Missing implementation prerequisite in {page}')
            for finding in ('ALIGN-020', 'ALIGN-027', 'ALIGN-029'):
                require(f'connect-runtime-edit-plan.html#batch-{finding}' in before,
                        f'Missing storage dependency {finding} in {page}')
        if page == status_page:
            states = re.findall(r'^\["(RT-\d+)",\s*"[^"]+",\s*"([^"]+)"', before, re.M)
            workstreams = dict(states)
            require(len(states) == len(workstreams) and set(workstreams.values()) <= {'done', 'idle', 'prog'},
                    'Duplicate workstream or invalid state')
            require(set(workstreams) == {f'RT-{i}' for i in range(14)}, 'Missing migration workstream')
            targets = set(re.findall(r'#row-(RT-\d+)', before))
            require(targets <= workstreams.keys(), 'Unknown linked workstream')
            check_batch_closure(workstreams, active, gaps, index)
        summary = tracker_summary(gaps, active)
        summary_pattern = (r'\d+ of \d+ findings have source corrections\. '
                           r'(?:\d+ remain open|\d+ await source changes\. \d+ batch items await sign-off|'
                           r'Both reviewers approved all \d+ batch items), including \d+ P1s\.')
        after, count = re.subn(summary_pattern, summary, before)
        require(count == 1 and 'connect-runtime-edit-plan.html#gaps' in after,
                'Missing migration tracker link or summary in ' + str(file))
        if page.endswith('.html'):
            line = (f'<p id="batch-checks">{checks}. Shared checks count once across the 28 changes. '
                    f'{verified} of 28 have final behavior sign-off.</p>')
            after, count = re.subn(r'<p id="batch-checks">.*?</p>', line, after)
            require(count == 1, 'Missing active batch regression summary in ' + page)
        if page == status_page:
            pending = len(active) - verified
            after, count = re.subn(r'\["\d+","Items awaiting sign-off"\]',
                                   f'["{pending}","Items awaiting sign-off"]', after)
            require(count == 1, 'Missing active batch sign-off counter')
        if write and after != before:
            file.write_text(after)
        require(after == file.read_text(), f'Stale {page} tracker summary. Run --write.')



def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'Duplicate input key')
    return result


def read(stem):
    return json.loads((DOC / f'connect-{stem}.json').read_text(), object_pairs_hook=unique)


def inputs():
    source = (DOC / 'validation/items.js').read_text()
    index = json.loads(source[source.index('{'):-2], object_pairs_hook=unique)
    return dict(index=index, changes=read('runtime-change-review'), edits=read('runtime-edits'), review=read('transaction-review')['groups'],
                audit=read('runtime-contract-audit')['transactions'], gaps=read('contract-gaps'),
                journal=read('journal-checkpoints')['flows'], ids=read('validation-ids')['JRN'])


@lru_cache(None)
def length(path):
    file = (ROOT / path).resolve()
    require(ROOT in file.parents and file.is_file(), f'Unknown source {path}')
    return len(file.read_text().splitlines())


def source(ref):
    path, _, number = ref.partition(':')
    require(0 < int(number or '1') <= length(path), f'Stale reference {ref}')
    fragment = '#L' + number if number else ''
    return f'<a href="../../{esc(path)}{fragment}">{esc(ref)}</a>'


def files(refs):
    return '<div class="files">' + ' · '.join(source(r) for r in dict.fromkeys(refs)) + '</div>'


def table(head, rows):
    return ('<table><thead><tr>' + ''.join(f'<th scope="col">{h}</th>' for h in head)
            + '</tr></thead><tbody>' + '\n'.join(rows) + '</tbody></table>')


def row(*cells, attrs=''):
    return f'<tr{attrs}>' + ''.join(f'<td>{c}</td>' for c in cells) + '</tr>'


def details(title, body):
    return f'<details><summary>{esc(title)}</summary>{body}</details>'


def link(code, label=''):
    return f'<a class="ref" href="#{code}">{esc(label or code)}</a>'


def codes(index, kind):
    return {k for k, v in index.items() if v['kind'] == kind}


def complete(obj, fields, where):
    for key in fields.split():
        require(isinstance(obj.get(key), str) and obj[key].strip(), f'{where} missing {key}')


# This is a review baseline, independent of the proposed changes in the JSON.
STAGES = {
    'EDIT-04': 'identity recovery read',
    'EDIT-05': 'transport notice',
    'EDIT-06': 'invite reply end room member history',
    'EDIT-07': 'decision change control offer repair signal replace consult handoff select external',
    'EDIT-08': 'message receipt file chunk admin',
}
REQUIRED_WAITS = {
    'Operation status', 'Native authority and media', 'Assistant adapter', 'Managed Rust reader',
    'Browser catch-up', 'Node readers', 'Python readers', 'Native media admission',
    'Browser operation status', 'Managed incoming and cancellation', 'Idle conversation',
    'Provider calls and jobs',
}


def reverse_links(index, owners, relation, kinds):
    reverse = defaultdict(set)
    for code, item in index.items():
        if item['kind'] in kinds:
            for owner in item['links'].get(relation, []):
                reverse[owner, item['kind']].add(code)
    for owner in owners:
        for kind in kinds:
            entries = index[owner]['links'].get(kind, [])
            require(len(entries) == len(set(entries)) and set(entries) == reverse[owner, kind],
                    f'{owner} inconsistent {kind} reverse links')


PRODUCT_ROOTS = ('contracts', 'orchestration', 'crates', 'sdk', 'Cargo.toml', 'Cargo.lock', 'dependencies', 'patches')


REVIEW_SPEC_PATHS = ('docs/developer/connect-session-fixture-ports.json',
                     'docs/developer/connect-preparation-bindings.json')


def product_diff(base):
    def names(*args):
        return set(subprocess.check_output(['git', *args, '-z', '--', *PRODUCT_ROOTS, *REVIEW_SPEC_PATHS],
                                          cwd=ROOT, text=True).rstrip('\0').split('\0')) - {''}
    return names('diff', '--name-only', '--no-renames', base) | names('ls-files', '--others', '--exclude-standard')


def check_locked_patches(hashes, patches):
    for path, digest in hashes.items():
        if not path.startswith('patches/rvoip/'):
            continue
        matches = [entry.get('sha256') for entry in patches
                   if entry.get('path') == path and entry.get('target', 'rvoip') == 'rvoip']
        require(matches == [digest], 'Missing, duplicate or stale dependency patch ' + path)


def route_successor(index, rust_ids):
    """Keep CHANGE-55 on its original ID. Check live scope through the documented rename."""
    path = 'crates/connect-store/src/runtime_membership/bindings.rs'
    former = index.get('RS-1472', {})
    current = index.get('RS-1618', {})
    require(former.get('kind') == 'Former function name' and former.get('status') == 'Historical'
            and former.get('title') == 'Index::reserve_route'
            and former.get('links', {}).get('Replacement') == ['RS-1618']
            and current.get('kind') == 'Rust function' and current.get('title') == 'Index::claim_route'
            and current.get('links', {}).get('Former name') == ['RS-1472']
            and 'TX-025' in current['links'].get('Transaction', [])
            and 'RS-1618' in index.get('TX-025', {}).get('links', {}).get('Source function', [])
            and len(rust_ids) >= 1618 and rust_ids[1471] == path + '#' + former['title']
            and rust_ids[1617] == path + '#' + current['title'],
            'CHANGE-55 requires the numbered RS-1472 to RS-1618 rename')
    file, _, line = current.get('source', '').partition(':')
    require(file == path and former.get('source') == current['source']
            and line.isdecimal() and 0 < int(line) <= length(path)
            and re.search(r'\bfn claim_route\(', (ROOT / path).read_text().splitlines()[int(line) - 1]),
            'CHANGE-55 stale route successor declaration')
    return current


def check_changes(index, changes, changed=None):
    """Validate reviewed content and reverse applicability. Never infer behavior from an anchor."""
    baseline = changes['baseline']
    require(re.fullmatch('[a-f0-9]{40}', baseline), 'Missing integration baseline')
    # Regression evidence often depends on unchanged adapters or fixtures.
    # Keep their digests in the receipt without inflating the product diff.
    unchanged = changes.get('unchanged_inputs', {})
    require(not unchanged.keys() & changes['sha256'].keys(), 'A changed input cannot be historical')
    hashes = changes['sha256'] | unchanged
    check_locked_patches(hashes, json.loads((ROOT / 'dependencies/source-lock.json').read_text())['patches'])
    ids = read('validation-ids')
    outcomes = validate_receipts(changes, ids)
    for case, (status, scope) in outcomes.items():
        require(index.get(case, {}).get('status') == status and index[case]['note'].startswith(scope + '.'),
                'Stale or inconsistent test outcome ' + case)
    reviewed = set()
    expected_reverse = defaultdict(set)
    # All transactions inherit the ten obligations. Review the specific
    # decision here so a broad transaction union cannot authorize drift.
    if 'CHANGE-45' in changes['reviews']:
        require({'Cargo.lock', 'dependencies/source-lock.json',
                 'patches/rvoip/connect-webrtc-transport-wakes.patch',
                 'patches/rvoip/connect-ice-transport-progress.patch'}
                <= set(changes['reviews']['CHANGE-45']['files']),
                'Media checks must bind their upstream transport and locks')
        require({'Cargo.lock', 'dependencies/source-lock.json',
                 'patches/rvoip/connect-sip-registration-wakes.patch'}
                <= set(changes['reviews']['CHANGE-55']['files']),
                'Registration checks must bind the committed SIP change source')
        require({'Cargo.lock', 'dependencies/source-lock.json',
                 'patches/rvoip/connect-handoff-duplex-wake.patch',
                 'patches/rvoip/connect-test-subscription-validation.patch'}
                <= set(changes['reviews']['CHANGE-56']['files']),
                'Handoff checks must bind the exact Core duplex wake source and test harness')
        require(set(REVIEW_SPEC_PATHS) <= set(changes['reviews']['CHANGE-51']['files']),
                'SDK checks must bind fixture and preparation manifests')
    if 'CHANGE-03' in changes['reviews']:
        receipts = changes['reviews']['CHANGE-03']
        require(set(receipts['methods']) == {'SDK-026', 'SDK-027', 'SDK-028'} and
                set(receipts['functions']) == {fn for k in receipts['methods']
                    for fn in index[k]['links']['SDK implementation']}, 'Shared method coverage changed')
    for group, selected in {
        'CHANGE-01': 'OPS-002 OPS-003 OPS-007',
        'CHANGE-02': 'OPS-001 OPS-006',
        'CHANGE-03': 'OPS-003 OPS-006',
        'CHANGE-04': 'OPS-003 OPS-006 OPS-007',
        'CHANGE-05': 'OPS-003 OPS-004 OPS-007',
        'CHANGE-06': 'OPS-001 OPS-010',
        'CHANGE-07': 'OPS-001 OPS-006 OPS-010',
        'CHANGE-08': 'OPS-001 OPS-003 OPS-004 OPS-010',
        'CHANGE-09': 'OPS-001 OPS-006 OPS-010',
        'CHANGE-10': 'OPS-003 OPS-007 OPS-010',
        'CHANGE-11': 'OPS-001 OPS-002 OPS-003 OPS-006 OPS-007',
        'CHANGE-12': 'OPS-003 OPS-006 OPS-010',
        'CHANGE-13': 'OPS-001 OPS-002 OPS-003 OPS-007 OPS-009',
        'CHANGE-14': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-006 OPS-007 OPS-010',
        'CHANGE-15': 'OPS-002 OPS-005 OPS-006 OPS-008',
        'CHANGE-16': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-17': 'OPS-001 OPS-003 OPS-006 OPS-007',
        'CHANGE-18': 'OPS-001 OPS-002 OPS-006 OPS-007',
        'CHANGE-19': 'OPS-002 OPS-005 OPS-006 OPS-007 OPS-008',
        'CHANGE-20': 'OPS-001 OPS-006 OPS-007',
        'CHANGE-21': 'OPS-001 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-22': 'OPS-001 OPS-003 OPS-006 OPS-007',
        'CHANGE-23': 'OPS-001 OPS-004 OPS-005 OPS-006 OPS-007',
        'CHANGE-24': 'OPS-001 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-25': 'OPS-001 OPS-003 OPS-006 OPS-007',
        'CHANGE-26': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-008 OPS-009 OPS-010',
        'CHANGE-27': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-008 OPS-009 OPS-010',
        'CHANGE-28': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-29': 'OPS-001 OPS-002 OPS-003 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-30': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-31': 'OPS-001 OPS-002 OPS-003 OPS-006 OPS-007',
        'CHANGE-32': 'OPS-001 OPS-003 OPS-006 OPS-007',
        'CHANGE-33': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-34': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-35': 'OPS-001 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-36': 'OPS-001 OPS-002 OPS-003 OPS-007 OPS-009',
        'CHANGE-37': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-008 OPS-009 OPS-010',
        'CHANGE-38': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-006 OPS-007 OPS-009',
        'CHANGE-39': 'OPS-001 OPS-006',
        'CHANGE-40': 'OPS-001 OPS-003 OPS-006 OPS-010',
        'CHANGE-41': 'OPS-001 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-010',
        'CHANGE-42': 'OPS-001 OPS-002 OPS-003 OPS-004 OPS-005 OPS-006 OPS-007 OPS-008 OPS-009 OPS-010',
    }.items():
        require(changes['reviews'].get(group, {}).get('obligations') == selected.split(),
                group + ' review selected runtime obligations')
    invite = changes['reviews']['CHANGE-32']
    require(invite['methods'] == ['SDK-007'] and invite['transactions'] == ['TX-001']
            and invite['findings'] == ['ALIGN-014']
            and set(invite['functions']) == {'RS-041'} | {
                function for variant in ('VAR-004', 'VAR-005')
                for function in index[variant]['links']['Variant implementations']
            }, 'Check both Session invitation entry points and their admission receipts')
    for number, tests in [(9, (16, 298, 300)), (13, (272, 273)), (15, (289, 290, 291)), (16, (292, 293, 294)),
                          (22, (102, 297)), (27, (287, 288)), (28, (299,)), (32, (*range(274, 287), 295, 296)),
                          (33, (101, 149, 182, *range(303, 312), 317)),
                          (34, (7, 187, 312, 313, 318, 319, 320, 321)),
                          (35, (102, 292, 293, 294, 314, 315)), (36, (42, 272, 273, 316)),
                          (37, (148, *range(322, 326), 363, 364)),
                          (38, (*range(326, 330), 359)), (39, (330, 331)),
                          (40, (*range(332, 348), 366)), (41, range(348, 359)),
                          (42, (19, 291, 360, 361, 362, 365))]:
        group = f'CHANGE-{number:02}'
        require({f'RTEST-{i:03}' for i in tests} <=
                set(index[group]['links'].get('Regression references', [])),
                f'{group} dropped an expiry, public server or SDK check')
    # A reviewer needs both the public entry point and the writing and
    # recovery ends. A writer-only trace cannot qualify the server route.
    for group, anchors in {
        'CHANGE-33': (919, 937, 938, 939, 940, 941, 942, 943, 944, 945, 946, 950, 955, 956, 957),
        'CHANGE-34': (65, 73, 920, 921, 922, 923, 924, 925, 926, 934, 958, 959),
        'CHANGE-35': (927, 928, 929, 930, 931, 932, 933),
        'CHANGE-36': (596, 597, 696),
        'CHANGE-37': (185, 960, 973, 974, 978, 981, 982, 1608, 986, 987, 1024, 1025, 1026),
        'CHANGE-38': (968, 969, 990, 1009, 1012, 1013, 1027),
        'CHANGE-39': (30, 126, 130, 478, 513, 963, 964),
        'CHANGE-40': (336, 337, 667, 1017, 1018),
        'CHANGE-41': (322, 346, 915, 916, 998, 1005, 1021, 1022),
        'CHANGE-42': (256, 260, 665, 992, 993, 994, 995, 996, 1029, 1030, 1031),
    }.items():
        require({f'RS-{n:03}' for n in anchors} <= set(changes['reviews'][group]['functions']),
                f'{group} lost a required runtime or journal function')
    switch = changes['reviews']['CHANGE-21']
    guards = {'CO-R040', 'CO-R041', 'CO-R042', 'CO-R043', 'CO-R044', 'CO-R045', 'CO-R046'}
    require(switch['transactions'] == ['TX-009', 'TX-011']
            and switch['methods'] == ['SDK-018', 'SDK-013']
            and guards <= set(switch['requirements']),
            'Keep replacement and handoff under the same readiness review')
    for tx, sdk, family, selectors in [
        ('TX-009', 'SDK-018', 'REPLACE', {52: 'begin', 179: 'begin-ephemeral', 57: 'request-publish'}),
        ('TX-011', 'SDK-013', 'HANDOFF', {53: 'begin', 180: 'begin-ephemeral',
                                          288: 'begin-linked-heard', 289: 'begin-linked-ephemeral-heard'}),
    ]:
        for number, row_name in selectors.items():
            rule = f'YAML-{number:03}'
            require(index[rule]['original'] == f'ORCH-{family}/{row_name}'
                    and rule in index[tx]['links']['YAML v3']
                    and tx in index[rule]['links']['Transaction scope']
                    and sdk in index[tx]['links']['SDK method'],
                    f'{tx} missing engagement or publication rule {rule}')
    # Both commands drive the same reservation, publication and rollback
    # rows. Draining a replaced receiver belongs to device replacement.
    for number in (54, 55, 57, 58, 61, 62, 63, 118, 129, *range(167, 178), 231, 232, 233):
        rule = f'YAML-{number:03}'
        for tx, sdk in [('TX-009', 'SDK-018'), ('TX-011', 'SDK-013')]:
            require(rule in index[tx]['links']['YAML v3']
                    and tx in index[rule]['links']['Transaction scope']
                    and rule in index[sdk]['links']['YAML v3']
                    and sdk in index[rule]['links']['SDK scope'],
                    f'Missing shared movement edges for {rule} and {tx}')
    for number in (200, 204, 205, 273, 274):
        rule = f'YAML-{number:03}'
        require(rule in index['TX-011']['links']['YAML v3']
                and rule in index['TX-010']['links']['YAML v3']
                and 'SDK-013' in index[rule]['links']['SDK scope'],
                f'Missing consultation outcome for {rule}')
    for number in (60, 64, 65, 66, 178):
        rule = f'YAML-{number:03}'
        require(rule in index['TX-009']['links']['YAML v3']
                and rule not in index['TX-011']['links']['YAML v3'],
                f'Unexpected handoff receiver drain for {rule}')
    # RTEST-265 checks a function that the server does not call.
    require({f'RTEST-{n}' for n in (262, 263, 264, *range(266,272), 301, 302)} <=
            set(index['CHANGE-21']['links']['Regression references']),
            'Missing engagement checks across Store, server and Rust owners')
    for group, required in [('CHANGE-07', 'SDK-025'), ('CHANGE-08', 'SDK-020 SDK-021'),
                            ('CHANGE-09', 'SDK-016 SDK-022')]:
        require(set(required.split()) <= set(changes['reviews'][group]['methods']),
                group + ' required methods missing')
    require(codes(index, 'Change review') == set(changes['reviews']), 'Changes differ from master')
    relation = {'requirements': 'Requirement', 'findings': 'Gap',
                'obligations': 'Review applicability', 'methods': 'SDK method'}
    require(changes['reviews'], 'Missing change review')
    for code, item in changes['reviews'].items():
        require(re.fullmatch('CHANGE-[0-9]{2,}', code), 'Invalid change number')
        complete(item, 'title remaining', code)
        tx = item['transactions']
        require(tx and all(index.get(t, {}).get('kind') == 'Transaction' for t in tx), code + ' transaction')
        for t in tx:
            reasons = set(index[t]['links'].get('Gap', []) + index[t]['links'].get('Requirement', []))
            require(reasons.intersection(item['findings'] + item['requirements']),
                    f'{code} transaction {t} has no specific finding or requirement')
        profile = code in LOWER_LEVEL_REVIEWS
        if profile:
            require((tx, item.get('profile')) == LOWER_LEVEL_REVIEWS[code] and not item['methods'],
                    'Check the exact application and wire bindings for ' + code)
            rules = {rule for t in tx for rule in index[t]['links'].get('YAML v3', [])}
            require(all(rule in rules for rule in item['profile'] if rule.startswith('YAML-')),
                    'Check the profile rules for ' + code)
        if code == 'CHANGE-15':
            require(tx == ['TX-019'] and not item['methods'] and
                    item.get('profile') == ['C123', 'WIRE-039', 'YAML-107', 'YAML-109'] and
                    all(rule in index['TX-019']['links']['YAML v3'] for rule in item['profile'][2:]) and
                    'WIRE-039' in index['TX-019']['links']['Wire'] and
                    index['C123']['source'] == 'contracts/native-signals-profile.md',
                    'Signal review needs the exact wire, profile and YAML bindings')
        elif not profile:
            require('profile' not in item, code + ' unexpected shared method substitution')
        for key, label in relation.items():
            eligible = {v for t in tx for v in index[t]['links'].get(label, [])}
            if profile and key == 'methods':
                require(not eligible, 'Review new shared signal SDK method')
                continue
            require(item[key] and set(item[key]) <= eligible, f'{code} out-of-scope {label}')
        node = index[code]
        require(node['title'] == item['title'] and node['source'].endswith('#' + code),
                f'{code} wrong review target')
        links = node['links']
        for field in (*relation, 'functions', 'transactions', 'profile'):
            if not item.get(field):
                require('Reviewed ' + field not in links, code + ' spurious link ' + field)
                continue
            for ref in item[field]:
                expected_reverse[ref].add(code)
            require(links.get('Reviewed ' + field) == item[field] and
                    all(code in index[k]['links'].get('Change reviews', []) for k in item[field]),
                    f'{code} missing forward or return link for {field}')
        require([[index[k]['source'].split(':')[0], index[k]['title']]
                 for k in links.get('Regression references', [])] == item['checks'], f'{code} wrong test references')
        paths = set(item['files'])
        require(paths and len(paths) == len(item['files']), code + ' duplicate or absent source')
        require(item['functions'] and item['checks'], code + ' missing function or behavioral case')
        if code == 'CHANGE-55':
            require('RS-1472' in item['functions'] and 'TX-025' in tx, 'CHANGE-55 missing original route review')
        for key in item['functions']:
            fn = index.get(key, {})
            if (code, key) == ('CHANGE-55', 'RS-1472'):
                fn = route_successor(index, ids['RS'])
            require(fn.get('kind') in {'Rust function', 'TypeScript function', 'Python function'}
                    and fn['source'].split(':')[0] in paths, f'{code} wrong function or file {key}')
            for edge, scope in [('Transaction', 'transactions'), ('SDK method', 'methods')]:
                bound = fn['links'].get(edge)
                require(not bound or set(bound).intersection(item[scope]), f'{code} unrelated function {key}')
        for ref, (path, case) in zip(links['Regression references'], item['checks']):
            expected_reverse[ref].add(code)
            require(path in paths and path in hashes and len(case) > 15 and
                    index[ref]['kind'] == 'Regression reference', f'{code} missing test {case}')
            lines = (ROOT / path).read_text().splitlines()
            declaration = {'rs': r'^\s*(?:async )?fn ' + re.escape(case) + r'\(',
                           'py': r'^\s*(?:async )?def ' + re.escape(case) + r'\(',
                           'mjs': r'''\btest\((['"`])''' + re.escape(case) + r'\1,'}
            pattern = re.compile(declaration[path.rsplit('.', 1)[1]])
            positions = [f'{path}:{n}' for n, line in enumerate(lines, 1) if pattern.search(line)]
            require(positions == [index[ref]['source']], f'{code} incorrect test declaration {case}')
        reviewed |= paths
    for key, entry in index.items():
        back = entry['links'].get('Change reviews', [])
        require(len(back) == len(set(back)) and set(back) == expected_reverse.get(key, set()),
                f'{key} extra or missing change review link')
        if entry['kind'] == 'Regression reference':
            require(back or entry['links'].get('Function under test'), 'Orphan test ' + key)
    require(reviewed == set(hashes), f'Source inventory differs from change review {sorted(reviewed ^ set(hashes))}')
    if changed is not None:
        require(changed == set(changes['sha256']), f'Unmapped edit or stale baseline {sorted(changed ^ set(changes['sha256']))}')
    removed = changes.get('removed_fixtures', {})
    retired = changes.get('retired_sources', {})
    require(not set(removed) & set(retired), 'Ambiguous removal')
    moved = 'crates/connect-service/src/canonical_replacement/movement/'
    # The old timer loop was eliminated. The live Commit owner takes over.
    # Only the exact migration may use this exception to the fixture rule.
    if retired:
        prior = moved + 'commit_admission.rs'
        successor = moved + 'managed_final.rs'
        require(set(retired) == {prior} and retired[prior]['owner'] == successor and
                'fn commit_prepared_native_cut(' in (ROOT / successor).read_text() and
                'mod commit_admission' not in (ROOT / (moved[:-1] + '.rs')).read_text(),
                'Unexpected production retirement or missing Commit owner')
    removed = removed | retired
    require(set(removed) <= set(changes['sha256']), 'Missing deletion in the product review')
    for path, digest in hashes.items():
        if path in removed:
            # A deletion must name the original fixture content and a reviewed
            # replacement. It may never be disguised as an empty source file.
            prior = removed[path]
            require((path in retired or (path.startswith('crates/connect-store/src/') and
                    ('/tests/' in path or '_tests/' in path))) and '..' not in Path(path).parts and path.endswith('.rs')
                    and not (ROOT / path).exists() and not (ROOT / path).is_symlink()
                    and re.fullmatch('[a-f0-9]{64}', prior['original'])
                    and prior['owner'] in reviewed and prior['owner'] not in removed
                    and length(prior['owner']) > 0, f'Invalid migrated fixture {path}')
            if changed is not None:
                original = subprocess.check_output(['git', 'show', baseline + ':' + path], cwd=ROOT)
                require(hashlib.sha256(original).hexdigest() == prior['original'], f'Wrong original for {path}')
            require(hashlib.sha256(('removed\0' + prior['original'] + '\0' + prior['owner']).encode()).hexdigest() == digest,
                    'Stale fixture migration ' + path)
            continue
        require((path.split('/')[0] in PRODUCT_ROOTS or path in REVIEW_SPEC_PATHS) and length(path) > 0 and
                hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == digest,
                f'Review modified source, tests or generated output before recording its digest {path}')




def stale(changes, changed):
    """Everything the change review no longer describes, in one pass."""
    hashes = changes['sha256'] | changes.get('unchanged_inputs', {})
    removed = changes.get('removed_fixtures', {}).keys() | changes.get('retired_sources', {}).keys()
    found = []
    for path, digest in sorted(hashes.items()):
        file = ROOT / path
        if path in removed:
            if file.exists():
                found.append(('recorded as removed but present', path))
        elif not file.is_file():
            found.append(('missing file', path))
        elif hashlib.sha256(file.read_bytes()).hexdigest() != digest:
            found.append(('stale digest', path))
    found += [('in no change group', path) for path in sorted(changed - changes['sha256'].keys())]
    found += [('no longer differs from the baseline', path)
              for path in sorted(changes['sha256'].keys() - changed)]
    return found


def validate(index, edits, review, audit, gaps, journal, ids, changes):
    tx = {v['original'].removeprefix('TX/'): k for k, v in index.items() if v['kind'] == 'Transaction'}
    require(edits['version'] == 1 and len(tx) == 27 and len(ids) == len(set(ids)) == 67,
            'Review transaction and checkpoint inventory')
    require(set(tx) == set(edits['transactions']) == set(review) == set(audit) == set(journal),
            'Transaction coverage differs from master')
    checkpoint_file = read('journal-checkpoints')
    checkpoint_file['flows'] = journal
    digest = hashlib.sha256(json.dumps(checkpoint_file, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    require(digest == read('action-expectations')['journal_sha256'], 'Checkpoint ordering or facts changed')
    require(edits['limits'] == dict(resident_sql_reads=0, transient_writes=0, replay_writes=0, idle_probes=0,
                                   max_data_writes_per_append=2, max_fresh_precommit_checks=1)
            and all(type(v) is int for v in edits['limits'].values())
            and checkpoint_file['max_writes_per_append'] == 2, 'Live or durable budget changed')
    require(set(edits['journal_reads']) == {'history', 'catch-up', 'recovery', 'cold original',
                                           'uncertain original', 'append integrity'}, 'Review SQL read exceptions')
    reverse_links(index, tx.values(), 'Transaction scope',
                  {'Action', 'Requirement', 'Contract section', 'YAML v3', 'Wire', 'Gap',
                   'SQL table', 'UCTP clause', 'OpenAPI operation'})
    reverse_links(index, codes(index, 'SDK method'), 'SDK scope', {'YAML v3'})
    for movement, method in [('TX-009','SDK-018'), ('TX-011','SDK-013')]:
        require(set(index[movement]['links']['YAML v3']) == set(index[method]['links']['YAML v3']),
                f'{movement} selectors differ from {method}')
    reverse_links(index, codes(index, 'SDK method'), 'SDK route',
                  {v['kind'] for v in index.values() if v['kind'].startswith('Call · ')})
    prior = set()
    for code, step in edits['steps'].items():
        complete(step, 'title change proof', code)
        require(set(step['after']) <= prior and step['sources'], f'{code} depends on a later or missing edit')
        require(step['after'] or not prior, f'Disconnected edit {code}')
        prior.add(code)
    require(prior == {f'EDIT-{i:02}' for i in range(1, 10)}, 'Missing edit stage')
    needed = {'EDIT-09'}
    for code, step in reversed(list(edits['steps'].items())):
        if code in needed:
            needed.update(step['after'])
    require(needed == prior, 'Cutover bypasses a prerequisite')
    require({'EDIT-03', 'EDIT-04', 'EDIT-05'} <= set(edits['steps']['EDIT-06']['after'])
            and 'EDIT-06' in edits['steps']['EDIT-07']['after']
            and 'EDIT-07' in edits['steps']['EDIT-08']['after'], 'Missing cutover prerequisite')
    areas = {w['area'] for w in edits['waits']}
    require(len(areas) == len(edits['waits']) and REQUIRED_WAITS <= areas, 'Missing wait inventory')
    for wait in edits['waits']:
        complete(wait, 'area edit', 'wait')
        require(wait['sources'], 'Wait needs a concrete source')
    seen = set()
    cases = set()
    for key, code in tx.items():
        task = edits['transactions'][key]
        complete(task, 'stage owner edit retire positive negative recovery', code)
        require(key in STAGES.get(task['stage'], '').split(), f'Review owner dependencies for {key}')
        for label in ('positive', 'negative', 'recovery'):
            name = task[label].split()[0]
            require(name not in cases and re.fullmatch(r'[a-z][a-z0-9_]+', name), f'Invalid test name {name}')
            cases.add(name)
        links = index[code]['links']
        require(links.get('Requirement') and set(links['Review applicability']) == codes(index, 'Runtime obligation'),
                f'Incomplete obligations for {key}')
        complete(review[key]['authority'], 'model contract yaml', key)
        require(review[key]['authority']['contracts'] and audit[key]['refs'], f'Incomplete sources for {key}')
        expected = []
        for n, branch in enumerate(journal[key]['variants']):
            complete(branch, 'id branch why', code)
            original = 'Journal/' + key + '/' + branch['id']
            jcode = f'JRN-{ids.index(original) + 1:03}'
            require(jcode not in seen and index[jcode]['links']['Transaction'] == [code],
                    f'Wrong reverse checkpoint {original}')
            require(index[jcode]['source'].endswith(f'/flows/{key}/variants/{n}'), f'Wrong variant {original}')
            seen.add(jcode)
            expected.append(jcode)
            for check in branch['checkpoints']:
                complete(check, 'phase fact', original)
                require(type(check['addressed']) is bool and set(check) == {'phase', 'fact', 'addressed'},
                        f'Unexpected write or addressing rule {original}')
            require(branch['scope'] in {'command', 'profile', 'segment', 'child', 'event'},
                    f'Invalid scope for {original}')
            require(index[jcode]['status'] == cost(branch), f'Master checkpoint mismatch {jcode}')
        require(expected == links['Journal paths'], f'Missing or reordered journal path {code}')
    require(seen == codes(index, 'Journal path'), 'Missing checkpoint')
    for kind, relation in [('Action', 'Action'), ('Wire', 'Wire'), ('SDK method', 'SDK method'),
                           ('YAML v3', 'YAML v3'), ('Gap', 'Gap')]:
        mapped = [k for code in tx.values() for k in index[code]['links'].get(relation, [])]
        require(set(mapped) == codes(index, kind), f'Incomplete {relation} coverage')
        if kind == 'SDK method':
            require(len(mapped) == 28, 'A shared SDK method needs exactly one primary transaction')
    for key, code in tx.items():
        for sdk in index[code]['links'].get('SDK method', []):
            links = index[sdk]['links']
            require(links['Primary transaction'] == [code], f'Wrong reverse method {sdk}')
            require(all(index[k]['links'].get('SDK method') == [sdk] for k in links['SDK implementation']),
                    f'Binding points to the wrong method {sdk}')
            require(links.get('Call · service') and links.get('Call · client'), f'Incomplete SDK chain {sdk}')
            bindings = [index[k]['source'].split(':')[0] for k in links['SDK implementation']]
            require(len(bindings) == 4 and all(sum(token in ref for ref in bindings) == 1
                    for token in ['crates/connect-client/', 'sdk/typescript/src/node_', 'sdk/typescript/src/browser_', 'sdk/python/']),
                    f'Missing binding for {sdk}')
    require(len(gaps) == len(codes(index, 'Gap')) and {g['id'] for g in gaps} == codes(index, 'Gap'),
            'Findings differ from the master register')
    require(ORIGINAL <= {g['id'] for g in gaps}, 'Missing original migration finding')
    for g in gaps:
        complete(g, 'first alignment review title observation', g['id'])
        require(type(g['priority']) is int and g['priority'] in (1, 2)
                and type(g.get('source_corrected', False)) is bool,
                f'Invalid tracker state {g["id"]}')
        disposition = 'Source corrected' if g.get('source_corrected') else 'Open'
        require(index[g['id']]['status'] == f'P{g["priority"]} · {disposition}',
                f'Stale master tracker entry {g["id"]}')
        expected = {tx[key] for key in g['flows']}
        require(expected and expected == set(index[g['id']]['links']['Transaction scope']),
                f'Finding scope mismatch {g["id"]}')
    proofs = set()
    for req in codes(index, 'Requirement'):
        pair = index[req]['links']['Test cases']
        require(set(pair) == {req + '-P', req + '-N'} and all(index[k]['links']['Requirement'] == [req]
                for k in pair), f'Incomplete counterexample pair {req}')
        proofs.update(pair)
    require(proofs == codes(index, 'Positive') | codes(index, 'Counterexample'), 'Orphan proof')
    check_changes(index, changes)
    return tx


def writes(branch):
    return sum(1 + int(check['addressed']) for check in branch['checkpoints'])


def cost(branch):
    return f'{len(branch["checkpoints"])} appends · {writes(branch)} writes planned'


def spread(values):
    lo, hi = min(values), max(values)
    return str(lo) if lo == hi else f'{lo}–{hi}'


def reviewed_sources(paths, changes):
    removed = changes.get('removed_fixtures', {}) | changes.get('retired_sources', {})
    current = files([path for path in paths if path not in removed])
    migrations = ''.join('<p>Removed <code>' + esc(path) + '</code>. See ' + source(removed[path]['owner']) + '.</p>'
                         for path in paths if path in removed)
    return current + migrations


def verify_original_fixtures(changes):
    ledger = read('session-fixture-ports')
    require(ledger['baseline']=='22e9ac8d6','Unexpected Session fixture baseline')
    targets = defaultdict(set)
    for port in ledger['ports']:
        path, symbol = port['prior'].split('#')
        require(path.startswith('crates/connect-store/src/') and '..' not in Path(path).parts and
                re.fullmatch(r'\w+', symbol), 'Invalid original test name')
        targets[path].add(symbol)
    removed = changes.get('removed_fixtures', {})
    require(set(removed) <= set(targets),'Removed Session fixture has no assertion map')
    for path,names in targets.items():
        original = subprocess.check_output(['git','show',ledger['baseline']+':'+path],cwd=ROOT,text=True)
        cases = set(re.findall(r'(?m)^\s*#\[(?:tokio::)?test(?:\([^\]]*\))?\]\s*(?:#\[[^\]]*\]\s*)*(?:async )?fn\s+(\w+)\s*\(',original))
        require(names <= cases, f'Unknown prior cases in {path} {names - cases}')
        if path in removed:
            require(names == cases, f'Unmapped removed tests in {path} {cases - names}')

def fixture_regressions(ledger, active, register):
    by_name = {path + '#' + case: code for code, (path, case) in references(register).items()}
    assigned = set(active['ALIGN-034']['checks'])
    owners = {name for port in ledger['ports'] for name in port['owners']}
    missing = sorted(name for name in owners if by_name.get(name) not in assigned)
    require(not missing, f'Unverified fixture replacement outside ALIGN-034 {missing}')
    return {name: by_name[name] for name in owners}


def session_fixture_ports():

    ledger = read('session-fixture-ports')
    owners = fixture_regressions(ledger, read('runtime-active-batch'), read('validation-ids'))
    require(ledger['finding'] == 'ALIGN-034' and ledger['baseline'] == '22e9ac8d6',
            'Session fixture migration needs its original scope')
    rows = []
    seen = set()
    for port in ledger['ports']:
        before = port['prior']
        path, symbol = before.split('#')
        require(path.startswith('crates/connect-store/src/') and before not in seen,
                f'Invalid prior fixture {before}')
        seen.add(before)
        destinations = []
        for target in port['owners']:
            owner, name = target.split('#')
            require(owner.startswith('crates/') and owner.endswith('.rs') and length(owner),
                    f'Unknown fixture owner {owner}')
            source_text = (ROOT / owner).read_text()
            matches = list(re.finditer(r'(?m)^\s*#\[(?:tokio::)?test(?:\([^\]]*\))?\]\s*(?:async )?fn\s+('
                                       + re.escape(name) + r')\s*\(', source_text))
            require(len(matches) == 1, f'Expected a single executable test in {target}')
            line = source_text.count('\n', 0, matches[0].start(1)) + 1
            code = owners[target]
            destinations.append(f'<a href="validation/proof.html#{code}">{code}</a> · '
                                f'<a href="../../{esc(owner)}#L{line}">{esc(name)}</a>')
        require(destinations and len(set(destinations)) == len(destinations), f'Missing or repeated owner for {before}')
        rows.append(row(f'<code>{esc(symbol)}</code><br>{esc(path)}', '<br>'.join(destinations)))
    require(len(rows) == 77, 'Review the complete invitation and native fixture inventory')
    return ('<details id="fixture-ports"><summary>Review ' + str(len(rows)) +
            ' Session test migrations for ALIGN-034</summary>'
            '<p>Original names refer to commit <code>22e9ac8d6</code>. Several SQL-specific assertions now share '
            f'an owner scenario. All {len(owners)} distinct replacements are required by ALIGN-034. '
            'Check each execution result and the independent reviews before accepting equivalence.</p>' +
            table(['Original Store test', 'Current checks'], rows) + '</details>')


def active_batch(gaps, index):
    entries = read('runtime-active-batch')
    check_batch_scope(entries)
    by_id = {item['id']: item for item in gaps}
    require(set(entries) <= set(by_id), 'Unknown finding in the active batch')
    require(all(v.get('coding') in ('Editing','In review','Verified') for v in entries.values()), 'Missing implementation status')
    ready = [k for k,v in entries.items() if v['coding'] in ('In review', 'Verified')]
    p1 = sum(by_id[k]['priority']==1 for k in ready)
    corrected = sum(bool(by_id[k].get('source_corrected')) for k in entries)
    outstanding = [k for k in entries if not by_id[k].get('source_corrected')]
    require(all(entries[k].get('next') in ('Implementation', 'Verification') for k in outstanding),
            'Every open finding must identify its next step')
    progress = f'<p><strong>{len(ready)} of {len(entries)} have code changes, including {p1} P1s.</strong> {corrected} have source corrections recorded. {len(outstanding)} source corrections remain open.</p>'
    verified = sum(item['coding'] == 'Verified' for item in entries.values())
    progress += f'<p><strong>{verified} of 28 have final behavior sign-off.</strong> Source review and focused regression results are tracked separately.</p>'
    for category, title in [('Implementation', 'More code or mapping needed'), ('Verification', 'Evidence or review needed')]:
        pending = [k for k in outstanding if entries[k]['next'] == category]
        if pending:
            progress += f'<p><strong>{title} ({len(pending)})</strong> ' + ' '.join(
                f'<a class="ref" href="#batch-{k}">{k} · {esc(entries[k]["title"])}</a>'
                for k in pending) + '</p>'
    unique, checks = batch_results(entries, index)
    progress += (f'<p>{checks}. Shared checks count once. '
                 + '<a href="connect-runtime-change-review.json">Review the test receipts</a>.</p>')
    for state in ('Failed', 'Unrun'):
        missing = sorted(test for test in unique if index[test]['status'] == state)
        if missing:
            progress += details(f'{state} checks ({len(missing)})',
                '<ul>' + ''.join(
                    f'<li><a href="validation/proof.html#{test}">{test}</a> '
                    + esc(index[test]['title']) + ' · '
                    + ' '.join(f'<a href="#batch-{key}">{key}</a>'
                               for key, entry in entries.items() if test in entry['checks'])
                    + '</li>' for test in missing) + '</ul>')
    rows = []
    for code, item in entries.items():
        require(item['sources'] and item['remaining'] and item['edits'], f'Untracked work for {code}')
        priority = by_id[code]['priority']
        scope = index[code]['links']['Transaction scope']
        mapping = ' '.join(f'<a class="ref" href="validation/storage.html#{tx}">{tx}</a>' for tx in scope)
        tests = item['checks']
        require(len(tests) == len(set(tests)), 'Duplicate regression on ' + code)
        measures = []
        for t in tests:
            require(index.get(t, {}).get('kind') == 'Regression reference', 'Unknown regression on ' + code)
            labels = index[t]
            measures.append(f'<a class="ref" href="validation/proof.html#{t}">{t}</a> '
                            + esc(labels['title']) + ' · ' + esc(labels['status']))
        if tests:
            counts = Counter(index[t]['status'] for t in tests)
            evidence = details(' · '.join(f'{n} {state.lower()}' for state, n in sorted(counts.items())),
                               '<p>' + '</p><p>'.join(measures) + '</p>')
        else:
            require(code == 'ALIGN-035', 'Missing linked checks on ' + code)
            evidence = ('<a href="../../scripts/check-session-runtime-transactions.py">Transaction checks</a>'
                        ' · <a href="../../scripts/check-session-runtime-schema.py">Schema checks</a>'
                        ' · <a href="session-runtime-transactions.html">27 mappings</a>')
        disposition = 'Source corrected' if by_id[code].get('source_corrected') else item['next'] + ' pending'
        if item['coding'] == 'Verified':
            disposition = 'Verified'
            signoff = item['verification']
            evidence += details('Independent review', esc(', '.join(signoff['reviewers'])) + files(signoff['evidence']))
        lead, separator, history = item['edits'].partition('. ')
        description = esc(lead + ('.' if separator else ''))
        if history:
            paragraphs = re.split(r'(?<=\.) (?=[A-Z])', history)
            description += details('Implementation history',
                                   ''.join('<p>' + esc(part) + '</p>' for part in paragraphs))
        rows.append(row(f'<span id="batch-{code}">P{priority}</span> ' + link(code) + '<br>' + esc(item['title']) + '<br>' + mapping + f'<br><a href="connect-runtime-batch-reviews.html#{code}">Both reviews</a>',
                        '<strong>' + esc(disposition) + '</strong><br>' + description + details('Review source', '<p>Implementation by ' + esc(item['implementation']) + '</p>' + files(item['sources'])),
                        evidence, esc(item['remaining'])))
    return progress + table(['Finding', 'Changes in this batch', 'Checks by ID', 'Further qualification'], rows) + session_fixture_ports()


def render(index, edits, review, audit, gaps, journal, ids, changes):
    tx = validate(index, edits, review, audit, gaps, journal, ids, changes)

    def ref(code, long=False):
        item = index[code]
        label = ' ' + esc(item['title']) if long else ''
        return (f'<a class="ref" href="validation/{item["page"]}.html#{code}" title="{esc(item["title"])}">'
                f'<code>{code}</code>{label}</a>')

    def refs(keys, long=False):
        return ''.join(ref(code, long) for code in dict.fromkeys(keys))

    def group(label, keys, long=False):
        return f'<h4>{esc(label)}</h4>' + refs(keys, long) if keys else ''

    def requirements(keys):
        return ''.join('<p>' + ref(req, True) + ' ' + ''.join(
            ref(c) + ' ' + esc(index[c]['status']) + ' ' for c in index[req]['links']['Test cases'])
            + '</p>' for req in sorted(keys))

    reviews, by_tx = [], defaultdict(list)
    for code, change in changes['reviews'].items():
        for t in change['transactions']:
            by_tx[t].append(code)
        cases = []
        for test in index[code]['links']['Regression references']:
            case = index[test]
            cases.append(f'<li>{ref(test)} <b>{esc(case["status"])}</b> · {esc(case["title"])} '
                         f'{source(case["source"])}</li>')
        reviews.append(
            f'<article id="{code}"><div class="line">{ref(code)}</div><h3>{esc(change["title"])}</h3>'
            + '<p>' + ''.join(link(t, t + ' · ' + index[t]['title']) for t in change['transactions']) + '</p>'
            + group('Requirements and runtime obligations', change['requirements'] + change['obligations'])
            + group('Profile, wire and YAML rules' if 'profile' in change else 'Shared SDK',
                    change.get('profile', change['methods']))
            + group('Indexed functions', change['functions'])
            + group('Findings to review', change['findings'])
            + '<p><b>Remaining verification</b> · ' + esc(change['remaining']) + '</p>'
            + details('Behavior checks and counterexamples', '<ul>' + ''.join(cases) + '</ul>')
            + details(f'{len(change["files"])} reviewed files', reviewed_sources(change['files'], changes)) + '</article>')
    baseline = changes['baseline']
    counts = Counter(index[key]['status'] for key in codes(index, 'Regression reference'))
    result = f'{counts["Passed"]} passed · {counts["Failed"]} failed · {counts["Unrun"]} unrun'
    def batch_progress(group):
        tests = index[group]['links']['Regression references']
        outcomes = Counter(index[key]['status'] for key in tests)
        failures = refs(key for key in tests if index[key]['status'] == 'Failed')
        return (f'<div class="line">{link(group)} · {outcomes["Passed"]} passed · '
                f'{outcomes["Failed"]} failed · {outcomes["Unrun"]} awaiting a current run {failures}</div>')

    batch = {f'checks{n}': batch_progress(f'CHANGE-{n}') for n in range(33,43)}
    coverage = f'{len(reviews)} change groups · {len(changes["sha256"])} changed files since {baseline[:9]} · {len(changes.get("unchanged_inputs", {}))} unchanged dependencies'
    common = codes(index, 'Requirement').difference(*(index[code]['links']['Requirement'] for code in tx.values()))
    shared = details('Shared requirements for cross-cutting review', requirements(common))
    shared += details('Runtime obligations for all transactions', refs(sorted(codes(index, 'Runtime obligation')), True))
    stages = []
    for code, step in edits['steps'].items():
        family = [tx[k] for k, v in edits['transactions'].items() if v['stage'] == code]
        after = ' '.join(link(a) for a in step['after'])
        scope = ''.join(link(k) for k in family) or 'All transaction groups'
        stages.append(f'<article id="{code}"><div class="line">{code}</div><h3>{esc(step["title"])}</h3>'
                      f'<p>Depends on {after or "the approved model and contracts"} · {scope}</p>'
                      f'<p>{esc(step["change"])}</p><p><b>Verify</b> · {esc(step["proof"])}</p>'
                      f'{files(step["sources"])}</article>')
    waiting = table(['Wait site', 'Required replacement'], [
        row(esc(w['area']), esc(w['edit']) + files(w['sources'])) for w in edits['waits']])
    gap_rows = []
    active = {g['id']: g['priority'] for g in gaps if not g.get('source_corrected')}
    for g in sorted(gaps, key=lambda g: (g['id'] not in active, g['priority'], g['id'])):
        c = g['id']
        tag = 'p1' if active.get(c) == 1 else ''
        changes_for_gap = index[c]['links'].get('Change reviews', [])
        tests = sorted({test for k in changes_for_gap for test in index[k]['links']['Regression references']})
        outcomes = Counter(index[key]['status'] for key in tests)
        evidence = ''.join(link(k) for k in changes_for_gap)
        if not tests:
            state, evidence = 'unmapped', 'No linked change tests'
        else:
            state = 'failed' if outcomes['Failed'] else 'unrun' if outcomes['Unrun'] else 'passed'
            evidence += (f'<p>{outcomes["Passed"]} passed · {outcomes["Failed"]} failed · '
                         f'{outcomes["Unrun"]} unrun</p>')
            pending = [t for t in tests if index[t]['status'] != 'Passed']
            if pending:
                evidence += details('Failed or unrun references', refs(pending))
        if c == 'ALIGN-033':
            evidence = ('<a href="connect-writer-inventory.html">Current writer and reader inventory</a>'
                        '<p>Structural check · <code>check-runtime-writer-inventory.py --self-test</code>. '
                        'Behavior checks belong to each transaction.</p>')
        scope_key = 'original' if c in ORIGINAL else 'added'
        lane = f'P{g["priority"]}' if c in active else 'corrected'
        gap_rows.append(row(ref(c) + f'<small class="{tag}">{esc(index[c]["status"])}</small>'
                            + ('<small>Original scope</small>' if scope_key == 'original' else '<small>Added in review</small>'),
                            f'<b>{esc(g["title"])}</b><p>{esc(g["observation"])}</p>'
                            + details('Authority and acceptance check',
                                      f'<p>{esc(g["first"])} · {esc(g["alignment"])}</p>{esc(g["review"])}'),
                            ''.join(link(tx[k]) for k in g['flows']), evidence,
                            attrs=f' id="{c}" data-scope="{scope_key}" data-stage="{lane}" data-test="{state}"'))
    summaries = []
    for name, selected in [('Original scope', [g for g in gaps if g['id'] in ORIGINAL]),
                           ('Added during review', [g for g in gaps if g['id'] not in ORIGINAL]),
                           ('Combined scope', gaps)]:
        total, done, left, urgent = tracker_counts(selected)
        summaries.append(f'<article><b>{name} · {total}</b><div class="cost">{left} open</div>'
                         f'{urgent} open P1 · {done} source corrected</article>')
    priority = ' '.join(link(g['id']) for g in sorted(gaps, key=lambda g: g['id'])
                        if active.get(g['id']) == 1) or 'None'
    rows, cards = [], []
    for key, code in sorted(tx.items(), key=lambda t: t[1]):
        item = index[code]
        links = item['links']
        task = edits['transactions'][key]
        rev = review[key]
        auth = rev['authority']
        branches = journal[key]['variants']
        title = item['title']
        p1 = [g for g in links.get('Gap', []) if active.get(g) == 1]
        marker = f'<small class="p1">{len(p1)} open P1</small>' if p1 else ''
        search = ' '.join([code, key, title, task['stage'], task['owner'],
                           *(c for group_ids in links.values() for c in group_ids),
                           *(index[k]['original'] for k in links.get('SDK method', []))]).lower()
        commands = [b for b in branches if b['scope'] == 'command']
        extra = len(branches) - len(commands)
        extra_note = f'<small>+ {extra} related paths below</small>' if extra else ''
        rows.append(row(link(code, code + ' · ' + title) + marker, link(task['stage']),
                        f'{spread([len(b["checkpoints"]) for b in commands])} appends'
                        f'<small>{spread([writes(b) for b in commands])} data writes</small>' + extra_note,
                        esc(rev['saving']), attrs=f' data-search="{esc(search)}"'))
        actions = links.get('Action', [])
        scope = (group('Nouns', [n for a in actions for n in index[a]['links']['Noun']], True)
                 + group('Actions', actions, True) + group('UCTP clauses', links.get('UCTP clause', []))
                 + group('Wire types', links.get('Wire', [])) + group('OpenAPI', links.get('OpenAPI operation', []))
                 + group('Contract sections', links.get('Contract section', []))
                 + files(auth['contracts']) + '<h4>YAML v3 boundary</h4><p>' + esc(auth['yaml']) + '</p>'
                 + refs(links.get('YAML v3', []), True) + requirements(links['Requirement']))
        methods = []
        for sdk in links.get('SDK method', []):
            name = index[sdk]['original'].removeprefix('SDK/')
            methods.append('<p>' + ref(sdk, True) + f' <a href="connect-contract-master.html#route={esc(name)}">'
                           'Walk the call path</a></p>' + refs(index[sdk]['links']['SDK implementation'], True))
        routes = ''.join(methods) or '<p>Supporting or lower-level path. No primary shared SDK method.</p>'
        routes += (group('Reviewed source functions', links.get('Source function', []), True)
                   + group('SQL inventory to inspect', links.get('SQL table', []), True)
                   + files(rev['refs'] + audit[key]['refs']))
        paths = []
        for branch, jid in zip(branches, links['Journal paths']):
            checks = branch['checkpoints']
            steps = ''.join(f'<li><b>{esc(c["phase"])} · {1 + int(c["addressed"])} INSERT'
                            + ('s' if c['addressed'] else '') + '</b> · ' + esc(c['fact']) + '</li>' for c in checks)
            body = (f'<p>{ref(jid)} {esc(branch["why"])}</p>'
                    + (f'<ol>{steps}</ol>' if steps else '<p>Zero appends and zero data writes.</p>'))
            label = 'checkpoint' if len(checks) == 1 else 'checkpoints'
            unit = 'write' if writes(branch) == 1 else 'writes'
            paths.append(details(f'{branch["scope"].capitalize()} · {branch["branch"]} · '
                                 f'{len(checks)} {label} · {writes(branch)} data {unit}', body))
        tests = ''.join(f'<li><b>{label}</b> · <code>{esc(task[field].split()[0])}</code> '
                        + esc(task[field].split(maxsplit=1)[1]) + '</li>' for field, label in [
                            ('positive', 'Positive'), ('negative', 'Counterexample'), ('recovery', 'Recovery')])
        findings = ''.join(link(g) for g in sorted(links.get('Gap', []), key=lambda g: active.get(g, 9)))
        related = ''.join(link(tx[k], tx[k] + ' · ' + index[tx[k]]['title']) for k in journal[key]['related'])
        cards.append(f'''<article id="{code}">
<div class="meta">{ref(code)} {link(task["stage"])} {marker} <a href="connect-contract-master.html#review={key}">Review the steps</a> · <a href="#transactions">Map</a></div>
<h2>{esc(title)}</h2>
<p><b>{esc(auth["model"])}</b> · {esc(auth["contract"])}</p>
<p><b>Current path</b> · {esc(audit[key]["runtime"])}</p>
<p><b>Rust owner</b> · {esc(task["owner"])}</p>
<p><b>Edits</b> · {esc(task["edit"])}</p>
<p><b>Remove or combine</b> · {esc(task["retire"])}</p>
<p><b>Preserve</b> · {esc(rev["guard"])}</p>
<p>{findings}</p>
<p>{"".join(link(c) for c in by_tx[code])}</p>
{details("Model, contracts, selectors and verification cases", scope)}
{details("SDK bindings, crate functions and current SQL", routes)}
<h3>Durable decisions</h3><p>{esc(journal[key]["live"])}</p>
{''.join(paths)}
<p>Related paths · {related}</p>\n<h3>Proposed regression tests</h3><ul>{tests}</ul>
</article>''')
    status = (f'{len(active)} open findings, including {Counter(active.values())[1]} P1. '
              f'{len(gaps) - len(active)} have source corrections. '
              f'{sum(v["status"] == "Unbound" for v in index.values() if v["kind"] in ("Positive", "Counterexample"))}'
              ' verification cases still lack bindings.')
    fields = dict(**batch, status=status, results=result, changes='\n'.join(reviews), coverage=coverage, map=table(['Transaction', 'Stage', 'Command only', 'Work to remove or reduce'], rows),
                  common=shared, steps='\n'.join(stages), waits=waiting,
                  tracker=''.join(summaries), priority=priority, active_batch=active_batch(gaps, index),
                  gaps=table(['Finding', 'Current work and acceptance', 'Transactions', 'Linked change tests'], gap_rows),
                  cards='\n'.join(cards))
    text = TEMPLATE.read_text()
    require(set(re.findall(r'@@(\w+)@@', text)) == set(fields), 'Edit template does not match generator')
    return re.sub(r'@@(\w+)@@', lambda m: fields[m[1]], text)


def self_test(data):
    name = 'patches/rvoip/connect-webrtc-transport-wakes.patch'
    patch = {'path': name, 'sha256': 'a' * 64}
    check_locked_patches({name: patch['sha256']}, [patch])
    for bad in ([], [patch, patch], [dict(patch, sha256='b' * 64)], [dict(patch, target='other')]):
        try:
            check_locked_patches({name: patch['sha256']}, bad)
        except ValueError:
            pass
        else:
            raise ValueError('Accepted an unapplied or misbound media patch')
    ledger = read('session-fixture-ports')
    selected = read('runtime-active-batch')
    register = read('validation-ids')
    owners = fixture_regressions(ledger, selected, register)
    selected['ALIGN-034']['checks'].remove(next(iter(owners.values())))
    try:
        fixture_regressions(ledger, selected, register)
    except ValueError:
        pass
    else:
        raise ValueError('Accepted a migrated fixture without its named regression')
    active = read('runtime-active-batch')
    closed = {f'RT-{i}': 'done' for i in range(14)}
    gaps = [dict(id=code, source_corrected=True) for code in sorted(ACTIVE_BATCH)]
    passed = {case: {'status': 'Passed'} for row in active.values() for case in row['checks']}
    record = dict(reviewers=['first reviewer', 'second reviewer'],
                  evidence=['docs/developer/connect-journal-validation-plan.md'])
    ready = {code: dict(row, coding='Verified', next=None, verification=record) for code, row in active.items()}
    check_batch_closure(closed, ready, gaps, passed)
    without_row = dict(ready)
    del without_row['ALIGN-020']
    unfinished = copy.deepcopy(ready)
    unfinished['ALIGN-020'].pop('verification')
    unfinished['ALIGN-020']['coding'] = 'In review'
    case = ready['ALIGN-029']['checks'][0]
    checks = ready['ALIGN-029']['checks']
    substitute = next(key for key in passed if key not in checks)
    for changed, findings, results in (
        ({**ready, 'ALIGN-029': dict(ready['ALIGN-029'], checks=checks[1:])}, gaps, passed),
        ({**ready, 'ALIGN-029': dict(ready['ALIGN-029'], checks=checks[1:] + [substitute])}, gaps, passed),
        (without_row, gaps, passed),
        (unfinished, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], verification=None)}, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], verification=dict(record, evidence=[]))}, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], verification=dict(record, evidence=[
            'docs/missing-batch-evidence.md']))}, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], verification=dict(record, reviewers=['a', ' A ']))}, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], verification=dict(record, reviewers=[
            ready['ALIGN-035']['implementation'].split(',')[0], 'second reviewer']))}, gaps, passed),
        ({**ready, 'ALIGN-035': dict(ready['ALIGN-035'], next='Verification')}, gaps, passed),
        ({**ready, 'ALIGN-027': dict(ready['ALIGN-027'], coding='Editing')}, gaps, passed),
        ({**ready, 'ALIGN-020': dict(ready['ALIGN-020'], next='Implementation')}, gaps, passed),
        (ready, gaps[:-1], passed),
        (ready, gaps, {**passed, case: {'status': 'Failed'}}),
        (ready, gaps, {**passed, case: {'status': 'Unrun'}}),
    ):
        try:
            check_batch_closure(closed, changed, findings, results)
        except ValueError:
            continue
        raise ValueError('Accepted migration closure with incomplete batch evidence')
    check_batch_closure({'RT-5': 'prog'}, active, data['gaps'], data['index'])
    print('Rejected premature migration closure with missing rows, unfinished changes or missing evidence.')

    # A captured total, a different test or a re-used log cannot stand in
    # for any named behavior. Exercise both fingerprint and content checks.
    register = read('validation-ids')
    reviews = data['changes']['reviews']
    all_cases = list(regression_batches(data['changes'], register, reviews))
    scheduled = [key for keys, _ in all_cases for key in keys]
    require(sorted(scheduled) == sorted(references(register)), 'Incomplete batch coverage')
    example = list(regression_batches(data['changes'], register, ['CHANGE-21']))
    require(example == list(regression_batches(data['changes'], register, ['CHANGE-21'] * 2)),
            'Overlapping review groups must not repeat a regression')
    require(any('--exact' in command and 'session_owner' in command for _, command in example),
            'Lost focused handoff coverage')
    for output, replace_digest in [(b'test result: ok. 15 passed', True),
                                    (b'test other ... ok', True), (b'wrong log', False)]:
        sample = copy.deepcopy(data['changes']['runs']['client'])
        # Exercise a concrete pass even while the next client run is pending.
        sample['cases']['RTEST-004'] = 'Passed'
        sample['log_sha256'] = '0' * 64
        if replace_digest:
            sample['log_sha256'] = hashlib.sha256(output).hexdigest()
        try:
            verify_log(sample, register, output)
        except ValueError:
            continue
        raise ValueError('Accepted unrelated test output')
    print('Rejected a suite total, unrelated case and mismatched log digest.')
    tests = references(register)
    for group, key, line, wrong in [
        ('client', 'RTEST-004',
         'Running unittests src/lib.rs (/tmp/connect_client-abcdef)\n'
         'test canonical::tests::sdk_worker::conversation::{0} ... ok\n',
         [('::conversation::', '::unrelated::'), ('connect_client-', 'connect_store-')]),
        ('python', 'RTEST-005',
         '{0} (test_python_sdk.TypedConversationCommands.{0}) ... ok\n',
         [('test_python_sdk.', 'other.'), ('.TypedConversationCommands.', '.OtherClass.')]),
        ('journal', 'RTEST-001',
         'Running tests/decision_journal.rs (decision_journal-abcdef)\ntest {0} ... ok\n',
         [('decision_journal', 'other')]),
    ]:
        run = data['changes']['runs'][group]
        valid = line.format(tests[key][1])
        require(log_result(run, key, tests[key], valid) == 'Passed', f'Rejected expected identity {key}')
        for old, new in wrong:
            require(log_result(run, key, tests[key], valid.replace(old, new)) == 'Unrun',
                    f'Accepted a namesake for {key}')
    print('Rejected five matching test names from other modules, classes or targets.')
    run = data['changes']['runs']['journal']
    key = 'RTEST-001'
    name = tests[key][1]
    split = (f'Running tests/decision_journal.rs (decision_journal-abcdef)\ntest {name} ... \n'
             f'running 1 test\nInitialized local installation: /tmp/test\nok\n\nsuccesses:\n    {name}\n')
    signed_child = split.replace("Initialized", f"test {name} ... Initialized").replace(
        "\nok\n", "\n2026-12-20 DEBUG consultation\ninterruption-before-kill {}\nok\n")
    child_failed = (f'FAILED\n\nfailures:\n\nfailures:\n    {name}\n\n'
                    'test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured\n\n')
    both_failed = signed_child.replace('\nok\n', '\n' + child_failed + 'FAILED\n').replace(
        'successes:', 'failures:')
    for log, expected in (
        (both_failed, 'Failed'),
        (both_failed.replace(child_failed, child_failed + child_failed), 'Unrun'),
        (both_failed.replace(child_failed + 'FAILED', child_failed + 'ok'), 'Unrun'),
        (both_failed.split(child_failed)[0] + child_failed + 'FAILED\n', 'Unrun'),
        (signed_child, 'Passed'),
        (signed_child.replace(f'test {name} ... Initialized', 'test other ... Initialized'), 'Unrun'),
        (signed_child.replace('\nok\n', '\n'), 'Unrun'),
        (signed_child.replace('\nok\n', '\nok\nok\n'), 'Unrun'),
        (signed_child.replace('\nok\n', '\nFAILED\nok\n'), 'Unrun'),
        (signed_child.replace('\nok\n', '\ntest other ... ok\nok\n'), 'Unrun'),
        (split, 'Passed'),
        (split.replace('ok\n', 'FAILED\n').replace('successes:', 'failures:'), 'Failed'),
        (split.replace('successes:', 'failures:'), 'Unrun'),
        (split.split('successes:')[0], 'Unrun'),
        (split + split, 'Unrun'),
        (split.replace('ok\n', f'test {name} ... ok\n'), 'Unrun'),
        (split + f'failures:\n    {name}\n', 'Unrun'),
        (split.replace('decision_journal-', 'other-'), 'Unrun'),
    ):
        require(log_result(run, key, tests[key], log) == expected, 'Ambiguous nested Cargo result')
    print('Checked split parent results, conflicting lists, duplicate and nested child output.')
    run = data['changes']['runs']['private_continuation']
    key = 'RTEST-973'
    name = run['modules'][key] + '::' + tests[key][1]
    paused = ('Running tests/gate6_canonical_runtime.rs (gate6_canonical_runtime-abc123)\n'
              f'test {name} ... G6_PAUSED_AUDIO_DIAGNOSTIC ' + '{"armed":true}\n'
              f'ok\n\nsuccesses:\n    {name}\n')
    for output, expected in (
        (paused, 'Passed'),
        (paused.replace('\nok\n', '\nFAILED\n').replace('successes:', 'failures:'), 'Failed'),
        (paused.replace('successes:', 'failures:'), 'Unrun'),
        (paused.replace('{"armed":true}', 'invalid'), 'Unrun'),
        (paused.replace('\nok\n', '\ntest other ... ok\n'), 'Unrun'),
        (paused.split('successes:')[0], 'Unrun'),
        (paused + paused, 'Unrun'),
        (paused + f'    {name}\n', 'Unrun'),
        (paused.replace('\nok\n', '\nok\nFAILED\n'), 'Unrun'),
        (paused + f'test {name} ... ok\n', 'Unrun'),
        (paused + f'test {name} ... \nrunning 1 test\n', 'Unrun'),
    ):
        require(log_result(run, key, tests[key], output) == expected, 'Ambiguous paused audio result')
    print('Checked paused audio evidence against the exact libtest verdict and named list.')
    browser = data['changes']['runs']['codec_node']
    key = next(k for k in browser['cases'] if '${path}' in tests[k][1])
    def variant(transport, mark='✔'):
        return mark + ' ' + tests[key][1].replace('${path}', transport) + ' (1 ms)\n'
    wt, ws = variant('webtransport'), variant('wss-webrtc')
    for output, status in [(wt, 'Unrun'), (wt + wt, 'Unrun'), (wt + ws, 'Passed'),
                           (wt + ws + ws, 'Unrun'), (variant('webtransport', '✖') + ws, 'Failed')]:
        require(log_result(browser, key, tests[key], output) == status,
                'Require one result for each browser codec transport')
    print('Checked paired, missing, duplicate and failed browser codec observations.')
    # A source change may invalidate the client run before other suites.
    # Remove evidence from an actual reported run, regardless of runner.
    def missing_log(d):
        runs = d['changes']['runs']
        for run in runs.values():
            if run.get('log_sha256'):
                del run['log_sha256']
                return
        # With no receipts at all, introduce an unsupported success.
        runs['client']['cases']['RTEST-004'] = 'Passed'

    faults = [
        lambda d: d['gaps'][0].update(source_corrected="yes"),
        lambda d: d['gaps'][0].update(priority=0),
        lambda d: d['index']['ALIGN-001'].update(status='Verified'),
        lambda d: d['gaps'][0].update(observation=''),
        lambda d: d['changes']['reviews']['CHANGE-32']['functions'].remove('PY-028'),
        lambda d: d['changes']['reviews']['CHANGE-33']['functions'].remove('RS-941'),
        lambda d: d['index']['CHANGE-33']['links']['Regression references'].remove('RTEST-149'),
        lambda d: d['changes']['reviews']['CHANGE-34']['functions'].remove('RS-958'),
        lambda d: d['index']['CHANGE-35']['links']['Regression references'].remove('RTEST-314'),
        lambda d: d['index']['CHANGE-36']['links']['Regression references'].remove('RTEST-042'),
        lambda d: d['index']['RS-1472']['links'].update(Replacement=['RS-1471']),
        lambda d: d['index']['RS-1618']['links']['Former name'].clear(),
        lambda d: d['index']['RS-1618']['links']['Transaction'].remove('TX-025'),
        lambda d: d['index']['TX-025']['links']['Source function'].remove('RS-1618'),
        lambda d: d['index']['RS-1618'].update(source=d['index']['RS-1471']['source']),
        lambda d: d['changes']['reviews']['CHANGE-21']['requirements'].remove('CO-R040'),
        lambda d: d['index']['TX-009']['links']['YAML v3'].remove('YAML-057'),
        lambda d: d['index']['TX-011']['links']['YAML v3'].remove('YAML-199'),
        lambda d: d['index']['YAML-057']['links']['SDK scope'].remove('SDK-013'),
        lambda d: d['index']['TX-011']['links']['YAML v3'].remove('YAML-057'),
        lambda d: d['index']['TX-011']['links']['YAML v3'].append('YAML-060'),
        lambda d: d['index']['TX-011']['links']['YAML v3'].remove('YAML-201'),
        lambda d: d['index']['YAML-179']['links']['Transaction scope'].remove('TX-009'),
        lambda d: d['index']['CHANGE-15']['links']['Regression references'].remove('RTEST-289'),
        lambda d: d['index']['CHANGE-32']['links']['Regression references'].remove('RTEST-285'),
        lambda d: d['index']['CHANGE-21']['links']['Regression references'].remove('RTEST-264'),
        lambda d: d['changes']['unchanged_inputs'].update({next(iter(d['changes']['sha256'])): '0'*64}),
        lambda d: d['edits']['transactions'].pop('invite'),
        lambda d: d['edits']['transactions']['reply'].pop('negative'),
        lambda d: d['edits']['transactions']['read'].update(stage='EDIT-99'),
        lambda d: d['edits']['steps']['EDIT-02'].update(after=['EDIT-09']),
        lambda d: d['journal']['invite']['variants'][0]['checkpoints'][0].update(extra_write=True),
        lambda d: d['index']['TX-001']['links']['Journal paths'].pop(),
        lambda d: d['index']['SDK-001']['links']['SDK implementation'].pop(),
        lambda d: d['index']['CO-R001']['links']['Test cases'].pop(),
        lambda d: d['index']['ALIGN-006']['links']['Transaction scope'].clear(),
        lambda d: d['edits']['waits'].remove(next(w for w in d['edits']['waits'] if w['area'] == 'Node readers')),
        lambda d: d['journal']['room']['variants'][1]['checkpoints'].reverse(),
        lambda d: d['edits']['transactions']['room'].update(stage='EDIT-01'),
        lambda d: d['edits']['steps']['EDIT-08'].update(after=['EDIT-06']),
        lambda d: d['index']['TX-018']['links']['Gap'].remove('ALIGN-006'),
        lambda d: d['index']['SDK-001']['links'].update(
            {'SDK implementation': d['index']['SDK-002']['links']['SDK implementation']}),
        lambda d: d['index']['TX-001']['links'].pop('Contract section'),
        lambda d: d['index']['SDK-001']['links'].pop('Call · service'),
        lambda d: d['edits']['limits'].update(resident_sql_reads=1),
        lambda d: d['edits']['limits'].update(idle_probes=1),
        lambda d: d['edits']['journal_reads'].append('live authority'),
        lambda d: d['changes']['runs']['client'].update(runner='unittest'),
        lambda d: d['changes']['runs']['python']['modules'].clear(),
        lambda d: d['changes']['runs']['client']['cases'].pop('RTEST-004'),
        lambda d: d['index']['RTEST-004'].update(status='Unverified'),
        missing_log,
        lambda d: d['changes']['runs']['client'].update(inputs_sha256='0'*64),
        lambda d: d['index']['RTEST-001']['links'].pop('Change reviews'),
        lambda d: d['index']['RTEST-001'].update(kind='Positive'),
        lambda d: d['index']['RTEST-001'].update(source='crates/connect-store/tests/decision_journal.rs:1'),
        lambda d: d['index']['SDK-001']['links'].update({'Change reviews': ['CHANGE-01']}),
        lambda d: d['changes']['reviews']['CHANGE-03']['functions'].remove('RS-623'),
        lambda d: d['changes']['reviews']['CHANGE-09']['obligations'].remove('OPS-006'),
        lambda d: d['changes']['reviews']['CHANGE-07']['methods'].clear(),
        lambda d: d['changes']['reviews']['CHANGE-15']['profile'].remove('YAML-109'),
        lambda d: d['changes']['reviews']['CHANGE-15']['methods'].append('SDK-014'),
        lambda d: d['changes']['reviews']['CHANGE-48']['profile'].remove('HTTP-002'),
        lambda d: d['changes']['reviews']['CHANGE-49']['profile'].remove('C135-024'),
        lambda d: d['changes']['reviews']['CHANGE-12']['methods'].clear(),
        lambda d: d['index']['C123']['links'].pop('Change reviews'),
        lambda d: d['changes']['reviews']['CHANGE-01']['transactions'].append('TX-014'),
        lambda d: d['index']['RS-667']['links'].pop('Change reviews'),
        lambda d: d['index']['CHANGE-09']['links'].pop('Regression references'),
        lambda d: d['changes']['reviews']['CHANGE-01']['checks'].clear(),
        lambda d: d['changes']['reviews']['CHANGE-01'].update(methods=['SDK-001']),
        lambda d: d['changes']['reviews']['CHANGE-01'].update(findings=['ALIGN-016']),
        lambda d: d['changes']['reviews']['CHANGE-01'].update(functions=['TS-123']),
        lambda d: d['changes']['reviews']['CHANGE-01'].update(requirements=['CO-R001']),
        lambda d: d['changes']['sha256'].update({'contracts/connect-operations.md': '0'*64}),
        lambda d: d['changes']['reviews']['CHANGE-01']['files'].append('crates/extra.rs'),
    ]
    for n, fault in enumerate(faults, 1):
        damaged = copy.deepcopy(data)
        fault(damaged)
        try:
            validate(**damaged)
        except ValueError:
            continue
        raise ValueError(f'Accepted broken relationship {n}')
    print(f'Rejected {len(faults)} broken edit and evidence mappings.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true')
    parser.add_argument('--batch', nargs='+', metavar='CHANGE-ID',
                        help='Print grouped test commands for the selected change reviews')
    parser.add_argument('--self-test', action='store_true')
    parser.add_argument('--diff', action='store_true', help='Require every changed or new product file since the reviewed baseline')
    parser.add_argument('--stale', action='store_true',
                        help='List every recorded file that needs a new review, then stop')
    parser.add_argument('--log', nargs=2, action='append', metavar=('RUN', 'FILE'), default=[],
                        help='Compare a local private log to both the receipt digest and every listed test')
    args = parser.parse_args()
    data = inputs()
    if args.stale:
        found = stale(data['changes'], product_diff(data['changes']['baseline']))
        for reason, path in found:
            print(f'{reason}: {path}')
        for reason in sorted({reason for reason, _ in found}):
            print(f'{sum(r == reason for r, _ in found)} {reason}')
        raise SystemExit(1 if found else 0)
    for name, path in args.log:
        require(name in data['changes']['runs'], 'Unknown run ' + name)
        run = data['changes']['runs'][name]
        verify_log(run, read('validation-ids'), Path(path).read_bytes())
        print(f'Confirmed log and {len(run["cases"])} references for {name}.')
    if args.diff:
        changes = data['changes']
        verify_original_fixtures(changes)
        changed = product_diff(changes['baseline'])
        check_changes(data['index'], changes, changed)
        print(f'{len(changed)} changed product files mapped against {changes["baseline"][:9]}.')
        if args.self_test:
            try:
                check_changes(data['index'], changes, changed | {'crates/missing.rs'})
            except ValueError:
                print('Rejected unmapped source in the product diff.')
            else:
                raise ValueError('Accepted an unmapped edit')
    rendered = render(**data)
    if args.self_test:
        self_test(data)
    check_tracker_links(data['gaps'], data['index'], args.write)
    if args.write:
        OUTPUT.write_text(rendered)
    require(OUTPUT.read_text() == rendered, 'Refresh the edit plan with --write after review')
    print('27 transactions, 67 paths, 28 shared SDK routes, 81 proposed tests. Structural checks only.')
    if args.batch:
        print('Selected commands only. No behavior tests executed by this check.')
        print('bash scripts/prepare-dependencies.sh')
        for keys, command in regression_batches(data['changes'], read('validation-ids'), args.batch):
            print('# ' + ' '.join(keys))
            print(command)
