#!/usr/bin/env python3
"""Validate design traceability and render its offline dashboard; never run product tests."""
import argparse
import hashlib
import html
import json
from pathlib import Path
import re
import sys
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
LEDGER = 'docs/developer/connect-orchestration-state-machine-plan.json'
STATES = ('specified', 'implemented', 'wired', 'verified')
HANDOFF_PACKETS = {
    'COS-04-session-authority-fence': 'COS-04',
    'COS-05-rust-session-handoff': 'COS-05',
    'COS-07A-media-continuity': 'COS-07A',
    'COS-08-selective-session-views': 'COS-08',
    'COS-09-runtime-comparison': 'COS-09',
    'COS-10-runtime-rollout': 'COS-10',
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sections(path):
    return dict(re.findall(r'<section id="([^"]+)"[^>]*>(.*?)</section>', path.read_text(), re.S))


def safe_file(root, name):
    path = (root / name).resolve()
    if not path.is_relative_to(root.resolve()) or not path.is_file():
        raise ValueError('Missing or non-repository file: ' + str(name))
    return path


def fingerprints(root, data, req):
    """Exact relevant inputs. Evidence records must explicitly include the model inputs too."""
    folder = root / Path(LEDGER).parent
    body = sections(folder / data['verification']['design'])[req['design_section']]
    result = {'design-section:' + req['design_section']: hashlib.sha256(body.encode()).hexdigest()}
    paths = set(req['contract_refs']) | {'dependencies/source-lock.json'}
    paths.update(b['path'] for b in req['production_bindings'])
    paths.update(t['binding']['path'] for t in req['test_cases'] if t['binding'])
    for path in sorted(paths):
        result[path] = digest(safe_file(root, path))
    return result


def failure_binding_error(requirement, record, patterns):
    """A historical diagnosis must belong to a task assigned to this requirement."""
    if 'failure_id' not in record and 'diagnosed_cause' not in record:
        return None
    failure = record.get('failure_id')
    cause = record.get('diagnosed_cause')
    if (not isinstance(failure, str) or failure not in patterns
            or not isinstance(cause, str) or not cause.strip()):
        return 'Missing diagnosis or unknown failure for ' + record['id']
    if set(requirement['tasks']).isdisjoint(patterns[failure]):
        return f"No shared task for {requirement['id']} and {failure} in {record['id']}"
    return None


def failure_coverage(data):
    """Check causal RA-F coverage after validating the evidence and its independent reviews.

    Each underlying CO-R evidence record names one failure_id and diagnosed_cause.
    CO-R062's own inventory check cannot serve as its own behavioral evidence.
    """
    proof = data['verification']
    patterns = data['failure_task_map']
    pairs = {}
    errors = []
    for requirement in proof['requirements']:
        if requirement['id'] == 'CO-R062' or requirement['status'] != 'verified':
            continue
        for record in proof['evidence_records']:
            if record['id'] not in requirement['evidence'] or record['requirement_id'] != requirement['id']:
                continue
            error = failure_binding_error(requirement, record, patterns)
            if error:
                errors.append(error)
                continue
            failure = record.get('failure_id')
            if not failure:
                continue
            if record['level'] != 'integrated-normal-entry':
                continue
            key = (failure, record['diagnosed_cause'], requirement['id'], record['source_commit'],
                   record['model_digest'], record['dependency_digest'], record['profile'])
            pairs.setdefault(key, set()).add(record['outcome'])
    resolved = {key[0] for key, outcomes in pairs.items() if outcomes == {'pass', 'expected-failure'}}
    for failure in sorted(patterns):
        if failure not in resolved:
            errors.append('Missing reviewed causal pair for ' + failure)
    for cause in data['known_unresolved_causes']:
        errors.append('Unresolved diagnosis for ' + cause)
    return errors


def validate(root, data):
    errors = []
    def need(ok, message):
        if not ok:
            errors.append(message)
    def unique(items, label):
        ids = [v['id'] for v in items]
        need(len(ids) == len(set(ids)), 'Duplicate ' + label)
        return set(ids)
    v = data['verification']
    tasks = unique(data['tasks'] + data['subtasks'], 'task ID')
    proofs = unique(data['proof_specs'] + data['vision_proofs'], 'proof ID')
    requirements = unique(v['requirements'], 'requirement ID')
    loop = data['delivery_loop']
    safe_file(root, str(Path(LEDGER).parent / loop['document']))
    stages = unique(loop['stages'], 'delivery stage')
    need(stages == {'specify', 'reproduce', 'implement', 'wire', 'challenge', 'review', 'qualify'}, 'Incomplete delivery stages')
    task_defs = {t['id']: t for t in data['tasks'] + data['subtasks']}
    primary_tasks = {t['id'] for t in data['tasks']}
    cards = loop['task_execution']
    need(len(cards) == len(tasks) and {c['task_id'] for c in cards} == tasks, 'Missing/duplicate task execution card')
    for card in cards:
        tid = card['task_id']; task = task_defs.get(tid)
        if not task:
            errors.append('Unknown execution task: ' + tid); continue
        need(card['owner'] == task['owner'] and card['reviewer'] == task['reviewer'], 'Execution owner drift: ' + tid)
        need(card['depends_on'] == task['depends_on'], 'Execution dependency drift: ' + tid)
        need(card['stage'] in stages | {'not-started'}, 'Unknown execution stage: ' + tid)
        need(bool(card['exit_milestone']) and bool(card['deliverables']) and bool(card['verification_method']), 'Missing execution exit/proof: ' + tid)
        need(bool(card['requirement_ids']) and set(card['requirement_ids']) <= requirements, 'Unmapped execution requirements: ' + tid)
        # The primary cards mirror the CO-R task links used by failure_coverage.
        # Subtasks may select inherited requirements from their parent.
        if tid in primary_tasks:
            assigned = {r['id'] for r in v['requirements'] if tid in r['tasks']}
            need(set(card['requirement_ids']) == assigned, 'Task/requirement mismatch: ' + tid)
    visiting, visited = set(), set()
    def visit(tid):
        if tid in visiting:
            errors.append('Task dependency cycle: ' + tid); return
        if tid in visited:
            return
        visiting.add(tid)
        for dep in task_defs[tid]['depends_on']:
            if dep not in tasks:
                errors.append('Unknown task dependency: ' + dep)
            else:
                visit(dep)
        visiting.remove(tid); visited.add(tid)
    for tid in tasks:
        visit(tid)
    packets = unique(loop['work_packets'], 'work packet ID')
    need(HANDOFF_PACKETS.keys() <= packets, 'Missing selected handoff strategy work packet')
    decision = data.get('runtime_strategy', {})
    planned = decision.get('work_packet_ids', [])
    need(len(planned) == len(set(planned)) and set(planned) == HANDOFF_PACKETS.keys(),
         'Runtime strategy index must list the six assigned handoff verification packets')
    requirement_cases = {r['id']: {case['id'] for case in r['test_cases']}
                         for r in v['requirements']}
    for packet in loop['work_packets']:
        need(set(loop['work_packet_fields']) <= packet.keys(), 'Incomplete work packet: ' + packet['id'])
        need(packet.get('task_id') in tasks and bool(packet.get('requirement_ids')) and set(packet.get('requirement_ids', [])) <= requirements, 'Unmapped work packet: ' + packet['id'])
        need(packet.get('stage') in stages, 'Unknown packet stage: ' + packet['id'])
        need(bool(packet.get('owner')) and bool(packet.get('reviewer')) and packet.get('owner') != packet.get('reviewer'), 'Independent packet reviewer required: ' + packet['id'])
        if packet['id'] in HANDOFF_PACKETS:
            strategy = packet.get('strategy_verification') or {}
            expected_task = HANDOFF_PACKETS[packet['id']]
            need(packet['task_id'] == expected_task and
                 (packet['owner'], packet['reviewer']) ==
                 (task_defs[expected_task]['owner'], task_defs[expected_task]['reviewer']),
                 'Handoff packet owner or task drift: ' + packet['id'])
            cases = strategy.get('case_ids', [])
            mapped = set().union(*(requirement_cases.get(r, set()) for r in packet['requirement_ids']))
            need(bool(cases) and len(cases) == len(set(cases)) and set(cases) == mapped,
                 'Handoff packet must map its exact positive and counterexample cases: ' + packet['id'])
            proof_ids = strategy.get('proof_ids', [])
            need(bool(proof_ids) and len(proof_ids) == len(set(proof_ids)) and set(proof_ids) <= proofs,
                 'Unknown or duplicate handoff proof: ' + packet['id'])
            for field in ('counterexample', 'restored', 'receipt', 'promotion'):
                need(isinstance(strategy.get(field), str) and bool(strategy[field].strip()),
                     'Missing handoff verification instruction ' + field + ': ' + packet['id'])
        attempts = packet.get('attempts', [])
        attempt_ids = unique(attempts, 'attempt ID')
        for a in attempts:
            need(a.get('outcome') in ('pass', 'intended-failure', 'unexpected-failure', 'blocked', 'skipped'), 'Unknown attempt outcome: ' + a['id'])
            need(bool(a.get('evidence_reference')) and bool(a.get('source_identity')), 'Attempt has no attributable evidence: ' + a['id'])
        run = packet.get('scenario_run')
        if run:
            corpus = root / Path(LEDGER).parent / 'orchestration-readiness' / 'model-traces.json'
            chart = corpus.with_name('model.yaml')
            need(run.get('model_sha256') == digest(chart) and run.get('corpus_sha256') == digest(corpus),
                 'Stale component scenario inputs')
            cases = json.loads(corpus.read_text())['cases']
            rows = run['scenarios']
            need([row['id'] for row in rows] == [case['id'] for case in cases],
                 'Incomplete or duplicate component scenarios')
            need(any(a['source_identity'] == run.get('source_identity') and a['outcome'] == 'pass'
                     and a.get('command') == run.get('command') for a in attempts),
                 'Scenario run has no matching successful attempt')
            for row, case in zip(rows, cases):
                results = [step['result'] for step in case['steps']]
                accepted = sum(result.startswith('ORCH-') for result in results)
                outside = results.count('out-of-state')
                counts = (len(results), accepted, len(results) - accepted - outside, outside,
                          sum(len(step['effects']) for step in case['steps']))
                fields = ('steps', 'accepted', 'guard_refusals', 'out_of_state', 'effects')
                need(row['title'] == case['title'] and row['outcome'] == 'pass'
                     and row['test'].startswith(case['id'].lower() + '_')
                     and tuple(row[field] for field in fields) == counts,
                     'Invalid component scenario receipt ' + case['id'])
        for experiment in packet.get('causal_experiments', []):
            triple = experiment.get('attempt_ids', [])
            need(len(triple) == 3 and len(set(triple)) == 3 and set(triple) <= attempt_ids and bool(experiment.get('perturbation_reference')), 'Incomplete causal experiment: ' + packet['id'])
            by_attempt = {a['id']: a for a in attempts}
            if len(triple) == 3 and set(triple) <= attempt_ids:
                need([by_attempt[i]['outcome'] for i in triple] == ['pass', 'intended-failure', 'pass'], 'Invalid positive/negative/restored-positive sequence: ' + packet['id'])
    records = {e['id']: e for e in v['evidence_records']}
    unique(v['evidence_records'], 'evidence ID')
    folder = root / Path(LEDGER).parent
    source_sections = sections(folder / v['design'])
    coverage = v['section_coverage']
    need(len({c['section'] for c in coverage}) == len(coverage), 'Duplicate section coverage')
    need(set(source_sections) == {c['section'] for c in coverage}, 'Unmapped or removed design section')
    by_id = {r['id']: r for r in v['requirements']}
    for c in coverage:
        sid = c['section']
        need(c['sha256'] == hashlib.sha256(source_sections.get(sid, '').encode()).hexdigest(), 'Design section changed; review mapping: ' + sid)
        need(set(c['requirements']) <= requirements, 'Unknown section requirement: ' + sid)
        expected = {r['id'] for r in v['requirements'] if r['design_section'] == sid}
        need(set(c['requirements']) == expected, 'Section/requirement mismatch: ' + sid)
        need(bool(expected) or c['classification'] == 'source-provenance', 'Uncovered normative section: ' + sid)
    need(data['html_sha256'] == digest(folder / data['html']), 'Stale workplan HTML digest')
    for a in data['design_artifacts']:
        need(a['sha256'] == digest(folder / a['path']), 'Stale artifact digest: ' + a['path'])
    all_cases = []
    for d in v['readiness_decisions']:
        if d['status'] == 'approved':
            need(bool(d.get('approval_reference')) and bool(d.get('approved_at')) and d.get('approved_by') == 'owner', 'Approved decision lacks owner record: ' + d['id'])
            if d.get('approval_reference'):
                safe_file(root, d['approval_reference'])
        need(d.get('specification_status') in ('pending-cos-01', 'drafted-awaiting-review', 'complete'), 'Invalid specification status: ' + d['id'])
        if d.get('specification_status') == 'drafted-awaiting-review':
            need(bool(d.get('specification_reference')), 'Missing drafted specification: ' + d['id'])
            if d.get('specification_reference'):
                safe_file(root, d['specification_reference'])
        if d.get('specification_status') == 'complete':
            review = d.get('specification_review') or {}
            need(bool(d.get('specification_reference')), 'Missing specification reference: ' + d['id'])
            if d.get('specification_reference'):
                safe_file(root, d['specification_reference'])
            need(bool(review.get('author')) and bool(review.get('reviewer')) and review.get('author') != review.get('reviewer') and review.get('decision') == 'accepted' and bool(review.get('reviewed_at')), 'Missing independent specification review: ' + d['id'])
    for r in v['requirements']:
        rid = r['id']; all_cases.extend(r['test_cases'])
        need(r['status'] in STATES, 'Invalid status: ' + rid)
        need(bool(r['tasks']) and set(r['tasks']) <= tasks, 'Missing/unknown task: ' + rid)
        need(bool(r['proof_ids']) and set(r['proof_ids']) <= proofs, 'Missing/unknown proof: ' + rid)
        need(r['design_section'] in source_sections, 'Missing design section: ' + rid)
        need(bool(r['contract_refs']), 'Missing contract reference: ' + rid)
        need(bool(r['owner']) and bool(r['reviewer']) and r['owner'] != r['reviewer'], 'Independent reviewer required: ' + rid)
        need({t['kind'] for t in r['test_cases']} >= {'positive', 'counterexample'}, 'Positive and counterexample required: ' + rid)
        for path in r['contract_refs']:
            safe_file(root, path)
        for b in r['production_bindings']:
            text = safe_file(root, b['path']).read_text()
            need(bool(b.get('symbol')) and b.get('symbol', '') in text, 'Missing production binding: ' + rid)
            need(b.get('boundary') and b.get('entry_point'), 'Production boundary/entry point required: ' + rid)
        for t in r['test_cases']:
            need(bool(t['expectation']), 'Missing expected behavior: ' + t['id'])
            b = t['binding']
            if b:
                text = safe_file(root, b['path']).read_text()
                need(bool(b.get('selector')) and b.get('selector', '') in text, 'Missing executable selector: ' + t['id'])
                need(bool(b.get('assertion_id')) and b.get('assertion_id', '') in text, 'Missing causal assertion binding: ' + t['id'])
                need(bool(b.get('command')), 'Missing local invocation: ' + t['id'])
        if r['status'] in ('implemented', 'wired', 'verified'):
            need(bool(r['production_bindings']), 'Implementation has no production binding: ' + rid)
        if r['status'] in ('wired', 'verified'):
            need(all(t['binding'] for t in r['test_cases']), 'Wired requirement has unbound tests: ' + rid)
        need(set(r['evidence']) <= records.keys(), 'Unknown evidence reference: ' + rid)
        if r['status'] == 'verified':
            evs = [records[e] for e in r['evidence'] if e in records]
            need(all(any(e['case_id'] == t['id'] and e['requirement_id'] == rid for e in evs) for t in r['test_cases']), 'Missing case evidence: ' + rid)
            review = r.get('review') or {}
            need(review.get('reviewer') == r['reviewer'] and review.get('decision') == 'accepted' and bool(review.get('reviewed_at')), 'Missing independent acceptance: ' + rid)
            need(set(review.get('evidence_ids', [])) == set(r['evidence']), 'Review not tied to exact evidence: ' + rid)
            if r['decision_dependency']:
                need(any(d['id'] == r['decision_dependency'] and d['status'] == 'approved' and d.get('approval_reference') for d in v['readiness_decisions']), 'Open contract decision: ' + rid)
                need(any(d['id'] == r['decision_dependency'] and d.get('specification_status') == 'complete' for d in v['readiness_decisions']), 'Contract specification incomplete: ' + rid)
    unique(all_cases, 'case ID')
    referenced = {e for r in v['requirements'] for e in r['evidence']}
    need(referenced == records.keys(), 'Orphan evidence record')
    for e in v['evidence_records']:
        r = by_id.get(e['requirement_id'])
        if not r:
            errors.append('Evidence has unknown requirement: ' + e['id']); continue
        error = failure_binding_error(r, e, data['failure_task_map'])
        if error:
            errors.append(error)
        case = next((t for t in r['test_cases'] if t['id'] == e['case_id']), None)
        need(bool(case and case['binding']), 'Evidence has no executable case binding: ' + e['id'])
        for field in ('source_commit', 'model_digest', 'binary_identity', 'dependency_digest', 'profile', 'executed_at', 'summary_path', 'summary_sha256', 'input_sha256', 'observed_assertion'):
            need(bool(e.get(field)), 'Evidence missing ' + field + ': ' + e['id'])
        need(bool(re.fullmatch('[0-9a-f]{40}', e.get('source_commit', ''))), 'Invalid evidence source commit: ' + e['id'])
        need(e.get('level') == 'integrated-normal-entry', 'Component evidence cannot close design requirement: ' + e['id'])
        if case:
            expected = 'pass' if case['kind'] == 'positive' else 'expected-failure'
            need(e.get('outcome') == expected, 'Wrong evidence outcome: ' + e['id'])
            if case['binding']:
                need(e.get('observed_assertion') == case['binding']['assertion_id'], 'Wrong causal assertion: ' + e['id'])
        actual = fingerprints(root, data, r)
        recorded = e.get('input_sha256', {})
        need(all(recorded.get(k) == value for k, value in actual.items()), 'Stale relevant evidence inputs: ' + e['id'])
        model_paths = e.get('model_paths', [])
        need(bool(model_paths), 'Missing executable model inputs: ' + e['id'])
        for path in model_paths:
            need(recorded.get(path) == digest(safe_file(root, path)), 'Stale model input: ' + e['id'])
        model_inputs = {path: digest(safe_file(root, path)) for path in sorted(model_paths)}
        need(e.get('model_digest') == hashlib.sha256(json.dumps(model_inputs, sort_keys=True).encode()).hexdigest(), 'Stale aggregate model digest: ' + e['id'])
        for path, value in recorded.items():
            if not path.startswith('design-section:'):
                need(value == digest(safe_file(root, path)), 'Changed recorded dependency: ' + path)
        need(e.get('dependency_digest') == actual['dependencies/source-lock.json'], 'Stale dependency digest: ' + e['id'])
        if e.get('summary_path'):
            need(e.get('summary_sha256') == digest(safe_file(root, e['summary_path'])), 'Evidence summary changed: ' + e['id'])
    for fid, tids in data['failure_task_map'].items():
        need(bool(tids) and set(tids) <= tasks, 'Orphan failure task: ' + fid)
    need(set(data['failure_task_map']) == {f'RA-F{i:02}' for i in range(1, 13)}, 'Missing historical failure pattern')
    if by_id.get('CO-R062', {}).get('status') == 'verified':
        errors.extend(error for error in failure_coverage(data) if error not in errors)
    need({g['gate'] for g in v['gate_impact']} == set(range(1, 7)) and len(v['gate_impact']) == 6, 'Gate impact must cover 1–6')
    for g in v['gate_impact']:
        safe_file(root, g['contract'])
        acceptance_path = safe_file(root, g['acceptance_source'])
        need(g['acceptance_source_sha256'] == digest(acceptance_path), 'Changed gate acceptance source; review impact mapping')
        if g['gate'] == 1:
            body = acceptance_path.read_text().split('<section id="acceptance">', 1)[1].split('</section>', 1)[0]
            actual_ids = re.findall(r'<tr><td>(A\d+)</td>', body)
        else:
            actual_ids = [a['id'] for a in json.loads(acceptance_path.read_text())['acceptance']]
        need(g['acceptance_ids'] == actual_ids, 'Gate acceptance inventory incomplete')
        need([a['id'] for a in g['acceptance_items']] == actual_ids, 'Gate acceptance items incomplete')
        for item in g['acceptance_items']:
            need(bool(item['requirement_ids']) and set(item['requirement_ids']) <= requirements, 'Unmapped acceptance item: ' + item['id'])
            if item['disposition'] != 'impact-review-required':
                need(bool(item['review']) and bool(item['rationale']), 'Acceptance disposition needs review: ' + item['id'])
            if item['disposition'] == 'requalified-with-evidence':
                need(bool(item['test_bindings']) and bool(item['evidence']), 'Acceptance has no requalification evidence: ' + item['id'])
        need(set(g['requirement_ids']) <= requirements and bool(g['requirement_ids']), 'Unknown gate requirement')
        if g['assessment_status'] != 'impact-review-required':
            need(bool(g['acceptance_ids']) and bool(g['review']), 'Gate impact needs exact acceptance IDs and review')
    return errors


def render_handoff_packets(packets):
    esc = html.escape
    articles = []
    for packet in packets:
        spec = packet.get('strategy_verification')
        if not spec:
            continue
        fields = [
            ('Planned fixture', packet['test_plan']),
            ('Positive observation', packet['oracle']),
            ('Causal negative', spec['counterexample']),
            ('Restored positive', spec['restored']),
            ('Receipt', spec['receipt']),
            ('Promotion condition', spec['promotion']),
        ]
        checks = ''.join('<dt>' + label + '</dt><dd>' + esc(value) + '</dd>' for label, value in fields)
        obligations = ' · '.join('<a href="#' + esc(rid, quote=True) + '">' + esc(rid) + '</a>'
                                 for rid in packet['requirement_ids'])
        articles.append('<article id="packet-' + esc(packet['id'], quote=True) + '"><h3>' +
                        esc(packet['id']) + '</h3><p>' + esc(packet['stage']) + ' · ' +
                        esc(packet['owner']) + ' · independent review by ' + esc(packet['reviewer']) +
                        '</p><p>' + obligations + '</p><details><summary>Show test design and evidence boundaries</summary>' +
                        '<p>' + esc(', '.join(spec['proof_ids'])) + '</p><p>' + esc(', '.join(spec['case_ids'])) +
                        '</p><dl>' + checks + '</dl></details></article>')
    return ('<section id="handoff-strategy-verification"><h2>Signed handoff strategy verification</h2>'
            '<p><a href="connect-session-runtime-proposal.html#selected-handoff-strategy">Selected design and rollout scope</a> · '
            '<a href="connect-orchestration-verification-guide.md#verifying-the-selected-handoff-strategy">Verification procedure</a></p>'
            '<p>These packet designs scope future evidence. Their recorded attempts supply execution history.</p>' +
            ''.join(articles) + '</section>')


def render_attempt_receipt(reference):
    if not reference:
        return ''
    filename, _, fragment = reference.partition('#')
    folder = Path(LEDGER).parent
    try:
        relative = Path(filename).relative_to(folder)
        safe_file(ROOT / folder, relative)
    except ValueError:
        return ' · ' + html.escape(reference)
    href = quote(relative.as_posix())
    if fragment:
        href += '#' + quote(fragment, safe='')
    return ' · <a href="' + html.escape(href, quote=True) + '">Receipt</a>'


def render_case(case):
    esc = html.escape
    label = f"<strong>{esc(case['id'])} · {esc(case['kind'])}</strong> {esc(case['expectation'])}"
    binding = case['binding']
    if binding:
        href = '../../' + quote(binding['path'])
        prereq = ('<dt>Setup</dt><dd>' + esc(binding['prerequisites']) + '</dd>'
                  if binding.get('prerequisites') else '')
        details = (f'<details><summary>Executable binding · {esc(binding.get("coverage", "See the assertion scope in source."))}</summary>'
                   f'<a href="{href}">{esc(binding["path"])}</a>'
                   f'<dl><dt>Selector</dt><dd><code>{esc(binding["selector"])}</code></dd>'
                   f'<dt>Assertion</dt><dd><code>{esc(binding["assertion_id"])}</code></dd>'
                   f'{prereq}<dt>Local command</dt><dd><code>{esc(binding["command"])}</code></dd></dl></details>')
    else:
        details = '<p>Open · ' + esc(case.get('gap', 'Executable binding pending.')) + '</p>'
    return f'<li id="{esc(case["id"])}">{label}{details}</li>'


def render(data):
    v = data['verification']; esc = html.escape
    link = lambda p, title: '<a href="' + esc(p, quote=True) + '">' + esc(title) + '</a>'
    counts = {s: sum(r['status'] == s for r in v['requirements']) for s in STATES}
    cases = [case for r in v['requirements'] for case in r['test_cases']]
    missing = [case['id'] for case in cases if not case['binding']]
    status = (f'<p>{len(cases) - len(missing)} of {len(cases)} cases have executable selectors. '
              'Expand each case for its exact scope. Component checks cannot qualify integrated behavior.</p>')
    if missing:
        status += '<p>Unbound cases · ' + ' · '.join(link('#'+case, case) for case in missing) + '</p>'
    cards = []
    for r in v['requirements']:
        tests = ''.join(render_case(t) for t in r['test_cases'])
        cards.append('<article id="'+r['id']+'" data-status="'+r['status']+'"><h3>'+r['id']+' · '+esc(r['title'])+'</h3><p><strong>'+r['status']+'</strong> · '+esc(r['enforcement_boundary'])+'</p><p>'+link(v['design']+'#'+r['design_section'],'Design obligation')+' · '+esc(' / '.join(r['tasks']))+' · '+esc(', '.join(r['proof_ids']))+'</p><p>Owner: '+esc(r['owner'])+'; independent reviewer: '+esc(r['reviewer'])+'</p><p>Production bindings: '+str(len(r['production_bindings']))+'; evidence records: '+str(len(r['evidence']))+'</p>'+('<p>Contract decision: '+esc(r['decision_dependency'])+'</p>' if r['decision_dependency'] else '')+'<ul>'+tests+'</ul></article>')
    gates=''.join('<article id="gate-'+str(g['gate'])+'"><h3>Gate '+str(g['gate'])+' · '+esc(g['scope'])+'</h3><p><strong>'+esc(g['assessment_status'])+'</strong></p><p>'+esc(g['historical_evidence'])+'</p><p>'+esc(g['requalification_plan'])+'</p><p>'+esc(g['gap'])+'</p>'+link('../'+g['contract'][5:],'Existing gate contract')+'<details><summary>'+str(len(g['acceptance_items']))+' original acceptance items</summary><ul>'+''.join('<li><strong>'+esc(a['id']+' · '+a['title'])+'</strong><br>'+esc(a['disposition'])+' · '+esc(', '.join(a['requirement_ids']))+'</li>' for a in g['acceptance_items'])+'</ul></details></article>' for g in v['gate_impact'])
    decisions=''.join('<li>'+link(v['design']+'#'+d['id'],d['id'])+': '+esc(d['reason'])+' <strong>'+esc(d['status'])+'</strong>'+(' · '+link('../'+d['approval_reference'][5:],'Owner decision record') if d.get('approval_reference') else '')+'<p>Detailed specification: <strong>'+esc(d.get('specification_status','pending-cos-01'))+'</strong>. '+esc(d.get('remaining_specification',''))+'</p></li>' for d in v['readiness_decisions'])
    loop = data['delivery_loop']
    scenarios = [row for packet in loop['work_packets'] for row in packet.get('scenario_run', {}).get('scenarios', [])]
    scenario_view = ''
    if scenarios:
        scenario_view = '<details open><summary>Local Rust scenario results</summary><ul>' + ''.join(
            '<li><strong>' + esc(row['id'] + ' · ' + row['outcome']) + '</strong> ' + esc(row['title']) + ' (' + str(row['steps']) + ' steps)</li>'
            for row in scenarios
        ) + '</ul></details>'
    packet_results = []
    for packet in loop['work_packets']:
        attempts = packet.get('attempts', [])
        if attempts:
            rows = ''.join(
                '<li><strong>' + esc(a['outcome']) + '</strong> · ' +
                esc(a.get('observed') or a['id']) + ' <small>(' + esc(a['id']) + ')' +
                render_attempt_receipt(a.get('evidence_reference')) + '</small></li>'
                for a in reversed(attempts)
            )
            packet_results.append(
                '<details id="results-' + esc(packet['id']) + '"><summary>' +
                esc(packet['task_id']) + ' verification history (' + str(len(attempts)) +
                ')</summary><ul>' + rows + '</ul></details>'
            )
    execution_cards = ''.join('<article id="execution-'+c['task_id']+'"><h3>'+link(data['html']+'#'+c['task_id'],c['task_id'])+' · '+esc(c['exit_milestone'])+'</h3><p>Stage: <strong>'+esc(c['stage'])+'</strong>. Owner: '+esc(c['owner'])+'; reviewer: '+esc(c['reviewer'])+'.</p><p>Dependencies: '+esc(', '.join(c['depends_on']) or 'None')+'</p><ul>'+''.join('<li>'+esc(item)+'</li>' for item in c['deliverables'])+'</ul><p><strong>Verify:</strong> '+esc(c['verification_method'])+'</p></article>' for c in loop['task_execution'])
    delivery = '<section id="delivery-loop"><h2>Implementation, test and verification loop</h2><p>'+link(loop['document'],'Read the complete loop and media-proof example')+'</p><p>'+esc(' → '.join(s['title'] for s in loop['stages']))+'</p><p>Component milestones unblock dependent work; they do not close integrated requirements. '+str(len(loop['work_packets']))+' work packets registered. The current work packet records attempts and their evidence.</p>'+execution_cards+'</section>'
    taskrows=''.join('<tr><td>'+link(data['html']+'#'+t['id'],t['id'])+'</td><td>'+esc(t['title'])+'</td><td>'+esc(t['status'])+'</td><td>'+esc(t['owner'])+' / '+esc(t.get('reviewer',''))+'</td></tr>' for t in data['tasks'])
    return '''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connect orchestration verification ledger</title><style>
:root{color-scheme:light dark;--bg:#f4f7fc;--fg:#16263b;--panel:white;--border:#cbd6e5;--link:#164e9e}*{box-sizing:border-box}body{margin:0;overflow-wrap:anywhere;background:var(--bg);color:var(--fg);font:16px/1.6 system-ui}main{max-width:76rem;padding:1rem;margin:auto}header,article,.notice{background:var(--panel);border:1px solid var(--border);border-radius:9px;padding:1rem;margin:1rem 0}h1{font-size:clamp(1.8rem,6vw,3rem);line-height:1.15}h2,h3{line-height:1.3}a{color:var(--link)}code,a{overflow-wrap:anywhere}nav{display:flex;gap:1rem;flex-wrap:wrap}input,select{font:inherit;max-width:100%;padding:.5rem;margin:.3rem}table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:.6rem;border-bottom:1px solid var(--border);vertical-align:top}.scroll{overflow:auto}article{scroll-margin-top:1rem}small{opacity:.8}li{margin:.6rem 0}@media(prefers-color-scheme:dark){:root{--bg:#101722;--fg:#edf2f9;--panel:#192434;--border:#42526a;--link:#a5caff}}@media print{input,select{display:none}article{break-inside:avoid}}
</style></head><body><main><header><p>Repository verification ledger · Updated ''' + esc(data['updated_at']) + ' · Revision ' + esc(str(data['revision'])) + '''</p><h1>Make every design obligation testable.</h1><p>''' + esc(v['scope']) + '''</p><nav>''' + link('connect-orchestration-readiness.html','Implementation entry')+' '+link(v['design'],'Architecture design')+' '+link(data['html'],'Implementation workplan')+' '+link(Path(LEDGER).name,'Structured ledger')+' '+link('connect-orchestration-verification-guide.md','Maintainer workflow')+'''<a href="#handoff-strategy-verification">Selected handoff tests</a><a href="#gates">Gate reassessment</a><a href="#requirements">Requirements</a></nav></header><section id="progress"><h2>Progress and authorization</h2><p>''' + esc(' · '.join(f'{counts[s]} {s}' for s in STATES)) + '''</p><p>''' + str(len(v['requirements']))+' requirements; '+str(sum(len(r['test_cases']) for r in v['requirements']))+''' specified positive/counter-tests. These counts are design coverage, not executed tests or matrix passes.</p><p>''' + esc(data['implementation_status']) + ' ' + esc(data['authorization_scope']) + ''' <a href="cos-02-progress.md">COS-02 scenario results</a> · <a href="cos-03-progress.md">COS-03 owner and effects results</a> · <a href="orchestration-readiness/native-session-wiring-verification.json">Rust Session and SQLite receipts</a>.</p>''' + ''.join(packet_results) + scenario_view + '''</section><section id="decisions"><h2>Approved directions and remaining specifications</h2><ul>'''+decisions+'''</ul><p>The implementation entry package records the contract bindings, independent reviews and the gate acceptance porting map.</p></section><section id="tasks"><h2>Existing tasks and owners</h2><div class="scroll"><table><thead><tr><th>ID</th><th>Task</th><th>Status</th><th>Owner / reviewer</th></tr></thead><tbody>'''+taskrows+'''</tbody></table></div></section>'''+delivery+render_handoff_packets(loop['work_packets'])+'''<section id="gates"><h2>Gate 6 remains valid; affected evidence must be requalified.</h2><p>Review the impact on every gate. Preserve historical results against their exact release/source/profile. Re-run affected behavior on the redesigned runtime using current interfaces; do not recreate obsolete APIs. No gate is silently reset, passed or waived. If dependencies are unknown, broaden qualification before closure. Existing gate IDs, criteria and G6-094 dependencies remain intact.</p>'''+gates+'''<p><strong>Carrier deployment remains separately unqualified:</strong> capacity/latency SLOs, soak, independent interoperability, failure/failover, durable recovery, security and operations need declared profiles and evidence. A local matrix pass alone cannot establish these.</p></section><section id="requirements"><h2>Requirement-level proofs</h2>''' + status + '''<label>Find <input id="query" type="search" placeholder="Requirement, task, boundary…"></label><label>Status <select id="status"><option value="">All</option>'''+''.join('<option>'+s+'</option>' for s in STATES)+'''</select></label><p id="visible" aria-live="polite"></p><div id="cards">'''+''.join(cards)+'''</div></section><footer>Generated by scripts/check-orchestration-verification.py --write. Evidence is accepted only with exact input identities, real test bindings and independent review. No runtime test is executed by this page or checker.</footer></main><script>const q=document.getElementById('query'),s=document.getElementById('status');function filter(){let n=0;document.querySelectorAll('#cards article').forEach(c=>{c.hidden=!(c.textContent.toLowerCase().includes(q.value.toLowerCase())&&(!s.value||c.dataset.status===s.value));if(!c.hidden)n++});document.getElementById('visible').textContent=n+' requirements shown'}q.addEventListener('input',filter);s.addEventListener('change',filter);filter();</script></body></html>\n'''


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--write', action='store_true', help='Regenerate dashboard after validation')
    p.add_argument('--ready', action='store_true', help='Also require complete verified readiness (does not run tests)')
    p.add_argument('--failure-coverage', action='store_true',
                   help='Require independently reviewed integrated causal pairs for RA-F01 through RA-F12')
    args = p.parse_args()
    try:
        data = json.loads((ROOT / LEDGER).read_text())
        errors = validate(ROOT, data)
        target = ROOT / Path(LEDGER).parent / data['verification']['dashboard']
        output = render(data)
        if not errors and args.write:
            target.write_text(output)
        if not target.is_file() or target.read_text() != output:
            errors.append('Dashboard stale; run with --write')
        if args.failure_coverage and not errors:
            errors.extend(failure_coverage(data))
        if args.ready:
            errors.extend('Not verified: ' + r['id'] for r in data['verification']['requirements'] if r['status'] != 'verified')
            errors.extend('Contract specification incomplete: ' + d['id'] for d in data['verification']['readiness_decisions'] if d.get('specification_status') != 'complete')
            errors.extend('Open contract decision: ' + d['id'] for d in data['verification']['readiness_decisions'] if d['status'] != 'approved')
            errors.extend('Gate impact incomplete: ' + str(g['gate']) for g in data['verification']['gate_impact'] if g['assessment_status'] == 'impact-review-required')
            errors.extend('Acceptance impact incomplete: ' + str(g['gate']) + '/' + a['id'] for g in data['verification']['gate_impact'] for a in g['acceptance_items'] if a['disposition'] == 'impact-review-required')
            errors.extend('Coverage review pending: ' + c['section'] for c in data['verification']['section_coverage'] if c['review_status'] != 'independently-reviewed')
            errors.extend('Task not verified: ' + t['id'] for t in data['tasks'] if t['status'] != 'verified')
        if errors:
            print('\n'.join(errors), file=sys.stderr)
            return 1
        print(f"PASS: {len(data['verification']['requirements'])} requirements, document mappings and evidence integrity; no product tests run")
        return 0
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print('Invalid verification ledger: ' + str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
