"""Current Linux wire receipts. Never rewrite historical migration dispositions.

The compact receipt is a reviewed input. The raw exact-selector reports and
libtest output stay in .local/. Recheck them with check-session-runtime-transactions.py
--wire-logs DIR. Only named Linux tests can supply the current media proofs.
"""
import hashlib
import json
from pathlib import Path
import re
import subprocess

from runtime_validation_receipts import require, test_identity

ROOT = Path(__file__).resolve().parents[1]
RECEIPT = ROOT / 'docs/developer/connect-wire-linux-receipt.json'
ARGS = ['--exact', '--include-ignored', '--show-output', '--test-threads=1', '--color=never']
SDK_BINARY = 'gate6_canonical_runtime'
SDK_CONTROLS = 'crates/connect-server/tests/support/canonical_native_connections/consultation/sdk_controls.rs'
CONFORMANCE = 'crates/connect-installation-conformance/tests/orchestration_qualification.rs'


def unique(pairs):
    value = dict(pairs)
    require(len(value) == len(pairs), 'Duplicate wire evidence key')
    return value


def sha(data):
    return hashlib.sha256(data).hexdigest()


def assignments(checks, media, manifest, refs):
    """Resolve names from the reviewed module aliases, never the run report."""
    cases = {}
    for key in sorted({key for ids in checks.values() for key in ids}):
        [run] = [v for v in manifest['runs'].values() if key in v['cases']]
        symbol, (_, binary) = test_identity(run, key, refs[key])
        cases[key] = (binary, symbol, refs[key][0])
    for binary, selectors in media.values():
        for name in sorted(selectors):
            if binary == SDK_BINARY:
                cases[name] = (binary, 'canonical_native_connections::consultation::sdk_controls::' + name, SDK_CONTROLS)
            else:
                require(binary == 'orchestration_qualification', 'Unknown wire media owner')
                cases[name] = (binary, name, CONFORMANCE)
    return cases


# Each crash supervisor launches the same named test as a child and kills it.
# The child writes directly into the parent's libtest line. It must never
# contribute a pass of its own or replace the supervisor's signed-off result.
RECORDED = 'applied-recorded-pending-completion'
CRASHES = {
    'RTEST-1009': ('before-effect', 'successive-interruption-receipt'),
    'RTEST-1010': ('physical-cut-before-ledger', 'successive-interruption-receipt'),
    'RTEST-1011': (RECORDED, 'successive-interruption-receipt'),
    'RTEST-1012': (RECORDED, 'native-reconnect-receipt'),
    'RTEST-1013': (RECORDED, 'native-sendrecv-reconnect-receipt'),
    'RTEST-1014': (RECORDED, 'native-committed-observer-receipt'),
}


def supervisor(lines, prefix, key):
    point, label = CRASHES[key]
    require(len(lines) >= 12 and lines[1:3] == [prefix, 'running 1 test']
            and lines[3].startswith(prefix + 'Initialized local installation: '),
            'Wrong interruption child ' + key)
    end = lines.index('successes:')
    require(lines[end - 1] == 'ok'
            and not any(re.match(r'\s*(?:ok$|FAILED|ignored|running |test |---- |failures:|'
                                 r'Initialized local installation:|skip)', line, re.I)
                        for line in lines[4:end - 1]), 'Conflicting child output ' + key)
    [before] = [line for line in lines[4:end - 1] if line.startswith('interruption-before-kill ')]
    marker = 'interruption-before-kill ' + point + ' '
    require(before.startswith(marker), 'Different interruption point ' + key)
    media = json.loads(before[len(marker):], object_pairs_hook=unique)
    [after] = [line for line in lines[end + 1:-3] if line.startswith(label + ' ')]
    receipt = json.loads(after[len(label) + 1:], object_pairs_hook=unique)
    model = receipt['model_recovery']
    require(receipt['interruption'] == point and receipt['exit_signal'] == 9
            and receipt['fresh_runtime'] is True and receipt['same_listener_address'] is True
            and receipt['prior_owner_reinstalled'] is False
            and receipt['prekill_routes'] == media and media
            and model['expected'] == 'same-build' and model['writer'] == model['reader'],
            'Different interruption receipt ' + key)
    lines[1:end] = [prefix + 'ok']


def verdict(text, name, key=None):
    """A diagnostic can split one exact test line. It cannot replace the verdict."""
    lines = [line for line in text.splitlines() if line]
    prefix = f'test {name} ... '
    split = len(lines) > 2 and lines[1].startswith(prefix + 'G6_PAUSED_AUDIO_DIAGNOSTIC ')
    if key in CRASHES:
        supervisor(lines, prefix, key)
        split = True
    elif split:
        diagnostic = json.loads(lines[1].split(prefix + 'G6_PAUSED_AUDIO_DIAGNOSTIC ', 1)[1],
                                object_pairs_hook=unique)
        require(isinstance(diagnostic, dict) and set(diagnostic) == {'armed', 'observation'}
                and diagnostic['armed'] is True and isinstance(diagnostic['observation'], dict)
                and lines[2] == 'ok', 'Invalid paused audio diagnostic')
        lines[1:3] = [prefix + 'ok']
    require(len(lines) >= 6 and lines[:3] == ['running 1 test', prefix + 'ok', 'successes:']
            and lines[-3:-1] == ['successes:', '    ' + name]
            and re.fullmatch(r'test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; '
                             r'\d+ filtered out; finished in [\d.]+s', lines[-1]),
            'Missing exact, unskipped wire pass for ' + name)
    captured = lines[3:-3]
    require((not captured and not split or captured and captured[0] == f'---- {name} stdout ----')
            and not any(re.match(r'\s*(?:\[?skip(?:ped|ping)?\b|running |test |successes:|failures:|'
                                 r'---- .* stdout ----)', line, re.I) for line in captured[1:]),
            'Unexpected wire output for ' + name)
    return split


def build(binary, package, source):
    if binary == SDK_BINARY and source is not None:
        return ['G6-070', source[:9]]
    return (['cargo', 'test', '--offline', '--locked', '-p', package]
            + (['--lib'] if binary == 'connect_client' else ['--test', binary])
            + (['--features', 'test-support'] if package == 'connect-server' else [])
            + ['--message-format=json', '--no-run'])


def selectors(cases):
    return ''.join(f'{Path(path).parts[1]}\t{binary}\t{name}\t{key if key.startswith("RTEST-") else "MEDIA"}\n'
                   for key, (binary, name, path) in cases.items())


def verify(receipt, cases, raw=None):
    """Check public bindings always and exact raw outputs when provided."""
    require(receipt['schema'] == 'connect/linux-wire/1'
            and re.fullmatch('Linux-.+-aarch64-.+', receipt['platform'])
            and re.fullmatch('[0-9a-f]{40}', receipt['source'])
            and re.fullmatch('[0-9a-f]{40}', receipt['tree']), 'Wrong wire revision or platform')
    # Bind to the complete tree actually tested. A later branch can review
    # this proof without implying that its own binaries were run.
    original = subprocess.run(['git', 'rev-parse', '--verify', receipt['source'] + '^{tree}'],
                              cwd=ROOT, text=True, capture_output=True)
    if raw:
        require(original.returncode == 0, 'Cannot review logs without the tested Git revision')
    if original.returncode == 0:
        require(original.stdout.strip() == receipt['tree'], 'Wrong wire source tree')
    installed = receipt['mode'] == 'installed'
    require(receipt['mode'] in ('installed', 'cargo')
            and installed == (receipt['sdk_program_sha256'] is not None), 'Invalid wire proof mode')
    groups = receipt['groups']
    require(set(groups) == {v[0] for v in cases.values()}, 'Missing or extra wire test binary')
    if raw:
        for file in ('wire.py', 'wire-selectors.tsv'):
            require(sha((raw / file).read_bytes()) == receipt['runner'][file], 'Changed runner input ' + file)
        require({p.name for p in raw.glob('*.json')} == {b + '.json' for b in groups}, 'Unexpected wire reports')
        require(sorted((raw / 'wire-selectors.tsv').read_text().splitlines()) ==
                sorted(selectors(cases).splitlines()), 'Changed reviewed wire selectors')
    logs = set()
    results = {}
    for binary, group in groups.items():
        expected = {k: v for k, v in cases.items() if v[0] == binary}
        require(len(group['checks']) == len(expected), 'Incomplete wire checks for ' + binary)
        require(group['sources'] == {p: sha((ROOT / p).read_bytes()) for _, _, p in expected.values()},
                'Changed wire test source for ' + binary)
        if raw:
            for path, digest in group['sources'].items():
                tested = subprocess.check_output(['git', 'show', receipt['source'] + ':' + path], cwd=ROOT)
                require(sha(tested) == digest, 'Changed source in tested wire revision ' + path)
        package = Path(next(iter(expected.values()))[2]).parts[1]
        require(group['build'] == build(binary, package, receipt['source'] if installed else None), 'Wrong wire build for ' + binary)
        if installed and binary == SDK_BINARY:
            require(group['executable_sha256'] == receipt['sdk_program_sha256'], 'Different SDK program')
        for field in ('sha256', 'executable_sha256'):
            require(re.fullmatch('[0-9a-f]{64}', group[field]), 'Missing hash for ' + binary)
        if raw:
            report = (raw / (binary + '.json')).read_bytes()
            require(sha(report) == group['sha256'], 'Changed wire report ' + binary)
            job = json.loads(report, object_pairs_hook=unique)
            executable = Path(job['binary']).name
            require((executable == binary if installed and binary == SDK_BINARY else
                     re.fullmatch(re.escape(binary) + '-[0-9a-f]+', executable)), 'Wrong executable name')
            require(all(job[k] == receipt[k] for k in ('source', 'tree', 'platform'))
                    and job['sha256'] == group['executable_sha256'] and job['build'] == group['build']
                    and len(job['results']) == len(expected), 'Wrong build or result count for ' + binary)
        for i, entry in enumerate(group['checks']):
            key = entry['id']
            require(key in expected and key not in results and entry['binary'] == binary
                    and (binary, entry['symbol'], entry['path']) == expected[key],
                    'Unknown, duplicate or misplaced wire check ' + key)
            tag = key if key.startswith('RTEST-') else 'MEDIA'
            log = (key if tag != 'MEDIA' else f'{binary}-{i}') + '.log'
            require(entry['log'] == log and log not in logs and re.fullmatch('[0-9a-f]{64}', entry['sha256'])
                    and entry['result'] in ('Passed', 'Failed'), 'Invalid wire result ' + key)
            logs.add(log)
            results[key] = entry['result']
            if raw:
                row = job['results'][i]
                data = (raw / log).read_bytes()
                require(row['log'] == log and row['name'] == tag and row['selector'] == entry['symbol']
                        and row['command'] == [job['binary'], entry['symbol'], *ARGS]
                        and row['sha256'] == entry['sha256'] == sha(data), 'Wrong wire execution ' + key)
                passed = entry['result'] == 'Passed'
                require((type(row['code']) is int and row['code'] == 0) == passed,
                        'Conflicting wire verdict ' + key)
                if passed:
                    split = verdict(data.decode(), entry['symbol'], key)
                    require((not split or key == 'RTEST-973' or key in CRASHES)
                            and split == entry.get('split_diagnostic', False)
                            and (row['passed'] is True or split and row['passed'] is False),
                            'Unexpected discrepancy with wrapper for ' + key)
    if raw:
        require({p.name for p in raw.glob('*.log')} == logs, 'Missing or extra wire log')
    return results


def project(raw, cases, sdk):
    """Prepare a review copy, with no log contents, guest paths or credentials."""
    suites = sorted({b for b, _, _ in cases.values()})
    groups = {}
    for binary in suites:
        report = (raw / (binary + '.json')).read_bytes()
        job = json.loads(report, object_pairs_hook=unique)
        if sdk is not None:
            require(sdk['passed'] is True and sdk['source_unchanged'] is True and
                    sdk['commit'] == job['source'] and sdk['platform'] == 'Linux aarch64',
                    'Require matching installed Linux SDK proof')
        checks, sources = [], {}
        for result in job['results']:
            name = result['selector']
            key = result['name'] if result['name'] != 'MEDIA' else name.split('::')[-1]
            path = cases[key][2]
            sources[path] = sha((ROOT / path).read_bytes())
            entry = dict(id=key, binary=binary, symbol=name, path=path, log=result['log'],
                         sha256=result['sha256'], result='Passed' if result['code'] == 0 else 'Failed')
            if entry['result'] == 'Passed':
                log = (raw / entry['log'])
                require(log.parent == raw, 'Unexpected log path')
                if verdict(log.read_text(), name, key):
                    entry['split_diagnostic'] = True
            checks.append(entry)
        groups[binary] = dict(build=job['build'], executable_sha256=job['sha256'], sha256=sha(report),
                              sources=sources, checks=checks)
    receipt = dict(schema='connect/linux-wire/1', source=job['source'], tree=job['tree'], platform=job['platform'],
                   mode='installed' if sdk is not None else 'cargo',
                   sdk_program_sha256=sdk['programs'][SDK_BINARY] if sdk is not None else None,
                   runner={f: sha((raw / f).read_bytes()) for f in ('wire.py', 'wire-selectors.tsv')},
                   groups=groups)
    verify(receipt, cases, raw)
    return receipt
