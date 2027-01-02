"""Counterexamples for exact Linux wire reports. No server or guest required."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import runtime_wire_receipts as proof

SUMMARY = 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 13 filtered out; finished in 3.4s'
DIAGNOSTIC = 'G6_PAUSED_AUDIO_DIAGNOSTIC {"armed":true,"observation":{}}'
CAPTURE = '''running 1 test
test module::name ... ok

successes:

---- module::name stdout ----
sample

successes:
    module::name

''' + SUMMARY


class WireProof(unittest.TestCase):
    def test_requires_exact_test_name_and_unique_positive_summary(self):
        self.assertFalse(proof.verdict(CAPTURE, 'module::name'))
        for changed in (CAPTURE.replace('    module::name', '    other'),
                        CAPTURE.replace('name stdout', 'other stdout'),
                        CAPTURE.replace('sample', 'skipped fixture'),
                        CAPTURE.replace('0 ignored', '1 ignored'),
                        CAPTURE.replace('sample', 'test other ... ok'),
                        CAPTURE + '\n' + SUMMARY, CAPTURE.replace('... ok', '... FAILED')):
            with self.subTest(log=changed), self.assertRaises(ValueError):
                proof.verdict(changed, 'module::name')

    def test_empty_stdout_has_a_named_footer(self):
        text = CAPTURE.replace('---- module::name stdout ----\nsample', '')
        self.assertFalse(proof.verdict(text, 'module::name'))

    def test_a_split_diagnostic_cannot_substitute_for_success(self):
        split = CAPTURE.replace('... ok', '... ' + DIAGNOSTIC + '\nok')
        self.assertTrue(proof.verdict(split, 'module::name'))
        for changed in (split.replace('\nok\n', '\nfailed\n'), split.replace('true', 'false'),
                        split.replace('G6_PAUSED_AUDIO_DIAGNOSTIC', 'anything'),
                        split.replace('---- module::name stdout ----\nsample', ''),
                        split.replace('sample', 'test result: FAILED.')):
            with self.assertRaises(ValueError):
                proof.verdict(changed, 'module::name')

    def test_builds_are_distinct_and_installation_has_no_server_features(self):
        self.assertEqual(proof.build(proof.SDK_BINARY, 'connect-server', 'a' * 40),
                         ['G6-070', 'a' * 9])
        cargo = proof.build(proof.SDK_BINARY, 'connect-server', None)
        self.assertIn('test-support', cargo)
        self.assertIn(proof.SDK_BINARY, cargo)
        self.assertNotIn('test-support', proof.build('orchestration_qualification',
                                                   'connect-installation-conformance', None))

    def test_requires_the_exact_successful_cargo_artifact(self):
        import runpy
        import tempfile

        check = runpy.run_path(str(proof.ROOT / 'scripts/check-session-runtime-transactions.py'))['verify_build_reports']
        name = proof.SDK_BINARY
        build = proof.build(name, 'connect-server', None)
        receipt = {'mode': 'cargo', 'groups': {name: {'build': build}}}
        exe = '/target/gate6_canonical_runtime-0123'
        artifact = dict(reason='compiler-artifact', executable=exe, profile={'test': True},
                        features=['cli', 'default', 'test-support'], target={'name': name, 'kind': ['test']})
        done = dict(reason='build-finished', success=True)
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp)
            (raw / (name + '.json')).write_text(json.dumps(dict(binary=exe)))

            def verify(*rows):
                (raw / (name + '.cargo')).write_text('\n'.join(map(json.dumps, rows)))
                check(receipt, raw)

            verify(artifact, done)
            for bad in ([artifact], [done], [artifact, artifact, done], [artifact, done, done],
                        [artifact, dict(done, success=False)], [dict(artifact, executable='other'), done],
                        [dict(artifact, features=['test-support']), done],
                        [dict(artifact, target={'kind': ['test'], 'name': 'other'}), done]):
                with self.subTest(report=bad), self.assertRaises(ValueError):
                    verify(*bad)

    def test_interrupted_child_requires_independent_supervisor_receipt(self):
        name = 'module::name'
        point = 'before-effect'
        sample = {'live': True}
        receipt = dict(exit_signal=9, interruption=point, fresh_runtime=True,
                       same_listener_address=True, prior_owner_reinstalled=False,
                       model_recovery=dict(expected='same-build', writer={'rev': 1}, reader={'rev': 1}),
                       prekill_routes=sample)
        child = ('running 1 test\ntest module::name ... Initialized local installation: /tmp/fixture\n'
                 f'interruption-before-kill {point} {json.dumps(sample)}\nok')
        output = CAPTURE.replace('... ok', '... \n' + child).replace(
            'sample', 'successive-interruption-receipt ' + json.dumps(receipt))
        self.assertTrue(proof.verdict(output, name, 'RTEST-1009'))
        for changed in (output.replace(child, child.replace(name, 'wrong')),
                        output.replace('before-effect', 'other', 1),
                        output.replace('"exit_signal": 9', '"exit_signal": 0'),
                        output.replace('same-build', 'unsupported'),
                        output.replace('\nok\n', '\nFAILED\nok\n'),
                        output.replace('\nok\n', '\nok\nok\n'),
                        output.replace('successive-interruption-receipt', 'unrelated-receipt')):
            with self.subTest(log=changed), self.assertRaises(ValueError):
                proof.verdict(changed, name, 'RTEST-1009')
        with self.assertRaises(ValueError):
            proof.verdict(output, name, 'RTEST-1011')

    def test_raw_report_rejects_mixed_source_conflicting_command_or_digest(self):
        import hashlib
        import subprocess
        import tempfile

        def git(revision):
            return subprocess.check_output(['git', 'rev-parse', revision], cwd=proof.ROOT, text=True).strip()

        binary = 'connect_client'
        name = 'module::name'
        cases = {'RTEST-001': (binary, name, 'crates/connect-client/src/lib.rs')}
        exe = '/target/connect_client-0123'
        log = 'RTEST-001.log'
        job = dict(source=git('HEAD'), tree=git('HEAD^{tree}'), platform='Linux-test-aarch64-gnu',
                   build=proof.build(binary, 'connect-client', None), binary=exe, sha256='1' * 64)
        row = dict(name='RTEST-001', selector=name, code=0, passed=True, log=log,
                   command=[exe, name, *proof.ARGS], sha256=hashlib.sha256(CAPTURE.encode()).hexdigest())
        with tempfile.TemporaryDirectory() as tmp:
            raw = Path(tmp)
            (raw / 'wire.py').write_text('synthetic')
            (raw / 'wire-selectors.tsv').write_text(proof.selectors(cases))
            (raw / log).write_text(CAPTURE)
            path = raw / (binary + '.json')

            def read(report, result):
                path.write_text(json.dumps({**report, 'results': [result]}))
                return proof.project(raw, cases, None)

            self.assertEqual(read(job, row)['mode'], 'cargo')
            for edits in ({'tree': 'a' * 40}, {'build': ['G6-070', 'a' * 9]}):
                with self.subTest(edits=edits), self.assertRaises(ValueError):
                    read({**job, **edits}, row)
            for edits in ({'passed': False}, {'sha256': '1' * 64}, {'command': [exe, name]},
                          {'command': [exe, 'other::name', *proof.ARGS]}, {'log': 'other.log'}):
                with self.subTest(edits=edits), self.assertRaises((ValueError, FileNotFoundError)):
                    read(job, {**row, **edits})

    def test_cannot_relabel_a_case_change_platform_or_swap_binary(self):
        receipt = json.loads(proof.RECEIPT.read_bytes())
        cases = {row['id']: (binary, row['symbol'], row['path'])
                 for binary, group in receipt['groups'].items() for row in group['checks']}
        self.assertEqual(len(cases), 29)
        proof.verify(receipt, cases)
        for field, changed in [('platform', 'Darwin-arm64'), ('sdk_program_sha256', 'c' * 64)]:
            with self.assertRaises(ValueError):
                proof.verify({**receipt, field: changed}, cases)
        for mode in ['mixed', 'installed' if receipt['mode'] == 'cargo' else 'cargo']:
            changed = {**receipt, 'mode': mode, 'sdk_program_sha256': None if mode == 'cargo' else
                       receipt['groups'][proof.SDK_BINARY]['executable_sha256']}
            with self.assertRaises(ValueError):
                proof.verify(changed, cases)
        rows = receipt['groups'][proof.SDK_BINARY]['checks']
        rows[0] = rows[1]
        with self.assertRaises(ValueError):
            proof.verify(receipt, cases)


if __name__ == '__main__':
    unittest.main()
