"""Check regression references and, when supplied, their private execution logs."""
import hashlib
import re
from pathlib import PurePosixPath


def require(ok, message):
    if not ok:
        raise ValueError(message)


def references(register):
    return {f'RTEST-{i:03}': tuple(key.removeprefix('Regression/').split('#', 1))
            for i, key in enumerate(register['RTEST'], 1)}


def review_digest(cases, register, manifest):
    tests = references(register)
    selected = {tests[key] for key in cases}
    hashes = manifest['sha256'] | manifest.get('unchanged_inputs', {})
    paths = sorted({path for change in manifest['reviews'].values()
                    if any(tuple(case) in selected for case in change['checks'])
                    for path in change['files']})
    require(paths and set(paths) <= hashes.keys(), 'Unknown files in associated change group')
    return hashlib.sha256(''.join(f'{path} {hashes[path]}\n' for path in paths).encode()).hexdigest()


def test_identity(run, key, ref):
    """Use the reviewed module, including Rust #[path] aliases and Python class."""
    path, name = ref
    src = PurePosixPath(path)
    runner = run['runner']
    expected = {'.rs': 'cargo', '.mjs': 'node', '.py': 'unittest'}.get(src.suffix)
    require(runner == expected, f'Wrong runner for {key} in {path}')
    if runner == 'node':
        return name, None
    module = run.get('modules', {}).get(key)
    if runner == 'unittest':
        require(isinstance(module, str) and re.fullmatch(re.escape(src.stem) + r'\.\w+', module),
                f'Expected Python module and class for {key}')
        return f'{name} ({module}.{name})', None
    _, crate, area, *rest = src.parts
    if area == 'src':
        target = crate.replace('-', '_')
        header = 'unittests src/lib.rs'
    else:
        require(area == 'tests', f'Unexpected Cargo source for {key}')
        target = src.stem if len(rest) == 1 else run.get('integration_target', '')
        require(re.fullmatch(r'\w+', target), f'Missing integration target for {key}')
        header = f'tests/{target}.rs'
    require((module == '' and area == 'tests' and len(rest) == 1)
            or (isinstance(module, str) and re.fullmatch(r'\w+(?:::\w+)*', module)),
            f'Expected Rust module for {key}')
    return (f'{module}::{name}' if module else name), (header, target)


def validate_receipts(manifest, register):
    """Each test must have an outcome or an explicit missing run."""
    tests, outcomes = references(register), {}
    for label, run in manifest['runs'].items():
        require(re.fullmatch('[a-z_]+', label) and run['scope'].strip(), 'Missing execution scope')
        require(run['runner'] in {'cargo', 'node', 'unittest'}, f'Unknown runner for {label}')
        cases = run['cases']
        require(cases and set(cases) <= set(tests) and not set(cases).intersection(outcomes),
                f'Unknown or repeated case in {label}')
        require(set(run.get('modules', {})) == (set() if run['runner'] == 'node' else set(cases)),
                f'Unexpected or missing case modules in {label}')
        for key in cases:
            test_identity(run, key, tests[key])
        require(set(cases.values()) <= {'Passed', 'Failed', 'Unrun'}, 'Unknown case disposition')
        if set(cases.values()) == {'Unrun'}:
            require(not run.get('log_sha256'), 'Unrun cases cannot claim verified execution')
        else:
            require(re.fullmatch('[0-9a-f]{64}', run.get('log_sha256', '')), 'Missing log fingerprint')
        require(review_digest(cases, register, manifest) == run['inputs_sha256'],
                f'Review changed implementation or test inputs for {label}')
        for key, status in cases.items():
            outcomes[key] = (status, run['scope'])
    require(outcomes.keys() == tests.keys(), 'A referenced case has no disposition')
    return outcomes


def log_result(run, key, ref, log):
    """Match the actual runner identity. A summary or a namesake cannot qualify a case."""
    runner = run['runner']
    name, cargo = test_identity(run, key, ref)
    if runner == 'cargo':
        header, target = cargo
        # A cargo invocation can include multiple integration binaries.
        blocks = re.split(r'^[ \t]*Running +', log, flags=re.M)[1:]
        prefix = re.compile(re.escape(header) + r' \((?:[^\n]*/)?' + re.escape(target) + r'-[a-f0-9]+\)\s')
        pattern = re.compile(r'^test ' + re.escape(name) + r' \.\.\. (ok|FAILED|ignored)\b', re.M)
        hits = [hit for block in blocks if prefix.match(block) for hit in pattern.findall(block)]
    elif runner == 'node':
        matrix = ' ${path}/${algorithm}'
        names = [name.removesuffix(matrix) + f' {transport}/{algorithm}'
                 for transport in ('webtransport', 'wss-webrtc') for algorithm in ('EdDSA', 'ES256')
                 ] if name.endswith(matrix) else [name]
        hits = []
        for variant in names:
            found = re.findall(r'^([✔✖]) ' + re.escape(variant) + r' \(', log, re.M)
            if len(found) != 1:
                return 'Unrun'
            hits.append('ok' if found[0] == '✔' else 'FAILED')
    else:
        hits = re.findall(r'^' + re.escape(name) + r' \.\.\. (ok|FAIL|ERROR)\b', log, re.M)
    if not hits or 'ignored' in hits or (runner != 'node' and len(hits) != 1):
        return 'Unrun'
    return 'Passed' if all(hit == 'ok' for hit in hits) else 'Failed'


def verify_log(run, register, data):
    require(hashlib.sha256(data).hexdigest() == run['log_sha256'], 'Wrong test log')
    log = data.decode('utf-8', errors='strict')
    tests = references(register)
    for key, status in run['cases'].items():
        require(status == log_result(run, key, tests[key], log), f'Log mismatch for {key}')
