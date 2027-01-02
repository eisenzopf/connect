from collections import Counter
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('check_gate_6_sdks', ROOT / 'scripts/check-gate-6-sdks.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
parity = runner.parity


def results(failed=()):
    return [{'lane': key, 'function': function, 'passed': function not in failed} for key, function in parity.functions()]


class Table(unittest.TestCase):
    def test_clean_wss_call_has_the_observer_to_itself_without_losing_any_case(self):
        chosen = list(parity.functions())
        isolated, remaining = runner.execution_batches(chosen, 3)
        self.assertEqual(len(isolated), 1)
        self.assertEqual(isolated[0][0], "browser-media-wss")
        self.assertCountEqual(isolated + remaining, chosen)
        self.assertEqual(runner.execution_batches(chosen, 1), [chosen])
        for selection in (isolated, remaining):
            self.assertEqual(runner.execution_batches(selection, 2), [selection])

    def test_the_table_agrees_with_the_contract_and_the_sources(self):
        self.assertEqual(parity.problems(ROOT), [])

    def test_a_method_missing_from_the_table_or_one_surface_is_a_problem(self):
        name, line = next(iter(parity.METHODS.items()))
        with mock.patch.dict(parity.METHODS):
            del parity.METHODS[name]
            self.assertTrue(any('differ from the contract' in problem for problem in parity.problems(ROOT)))
        with mock.patch.dict(line, {'browser-wss': ()}):
            self.assertIn(f'{name}/browser-wss: unknown or no evidence ()', parity.problems(ROOT))

    def test_exclusions_and_empty_lanes_cannot_satisfy_a_method(self):
        with mock.patch.dict(parity.METHODS['session.end'], {'rust': parity.Excluded('local only')}):
            self.assertIn('session.end/rust: a promised method requires a test', parity.problems(ROOT))
        with mock.patch.dict(parity.METHODS['session.end']):
            del parity.METHODS['session.end']['python']
            self.assertIn('session.end/python: unknown or no evidence ()', parity.problems(ROOT))

    def test_another_handle_or_surface_cannot_supply_a_missing_call(self):
        # These Rust lanes share sdk_handles.rs and both have an update method.
        with mock.patch.dict(parity.METHODS['session.update'], {'rust': ('rust-members',)}):
            self.assertTrue(any(problem.startswith('session.update/rust:') for problem in parity.problems(ROOT)))
        # The browser calls consult too, but cannot show the installed Node SDK does.
        with mock.patch.dict(parity.METHODS['session.consult'], {'node': ('consult-webtransport',)}):
            self.assertTrue(any(problem.startswith('session.consult/node:') for problem in parity.problems(ROOT)))

    def test_a_lane_that_never_calls_the_method_is_a_problem(self):
        with mock.patch.dict(parity.METHODS['session.consult'], {'node': ('node-typed',)}):
            self.assertTrue(any(problem.startswith('session.consult/node:') for problem in parity.problems(ROOT)))


class Verdict(unittest.TestCase):
    def test_a_full_run_leaves_only_declared_gaps_unresolved(self):
        open_cells = {(name, surface) for name, line in runner.table(results()).items()
                      for surface, state in line.items() if state['state'] == 'unresolved'}
        self.assertEqual(open_cells, {(name, surface) for name, surface, _ in parity.gaps()})

    def test_an_unsupported_cell_needs_the_test_of_its_refusal(self):
        cell = lambda observed: runner.table(observed)['reliable data']['browser-wss']['state']
        self.assertEqual(cell(results()), 'refused as unsupported')
        self.assertEqual(cell(results(set(parity.TESTS['refusals'].functions))), 'unresolved')

    def test_one_failed_or_absent_test_leaves_its_cells_unresolved(self):
        function = parity.TESTS['node-consult'].functions[1]
        absent = [result for result in results() if result['function'] != function]
        duplicate = next(item for item in absent if item['lane'] == 'node-consult')
        for observed in (results({function}), absent, absent + [duplicate]):
            line = runner.table(observed)['session.consult']
            self.assertEqual(line['node'], {'state': 'unresolved', 'reason': 'not passed: node-consult'})
            self.assertEqual(line['python']['state'], 'shown')

    def test_a_run_on_changed_source_never_passes(self):
        whole = Counter({'shown': 1})
        self.assertTrue(runner.verdict(whole, True))
        self.assertFalse(runner.verdict(whole, False))
        self.assertFalse(runner.verdict(Counter({'shown': 1, 'unresolved': 1}), True))

    def test_a_test_that_did_not_run_or_was_not_built_is_not_passed(self):
        test = parity.TESTS['views']
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder)
            (output / 'logs').mkdir()
            program = output / 'program'
            program.write_text('#!/bin/sh\necho "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out"\n')
            program.chmod(0o700)
            programs, function = {test.binary: str(program)}, test.functions[0]
            built = {(test.binary, function): ['scene::' + function]}
            for paths in (built, {}):
                self.assertFalse(runner.run_one(programs, paths, {}, output, 'views', function)['passed'])

    def test_cargo_must_report_the_cli_and_each_integration_test(self):
        def artifact(name, kind, test, executable):
            return json.dumps(dict(reason='compiler-artifact', target=dict(name=name, kind=[kind]),
                                   profile=dict(test=test), executable=executable))

        expected = {name: f'build/{name}' for name in runner.PROGRAMS}
        tests = [artifact(name, 'test', True, expected[name]) for name in runner.BINARIES]
        cli = artifact('connect', 'bin', False, expected['connect'])
        harness = artifact('connect', 'bin', True, 'build/deps/connect-harness')
        for order in ([cli, harness], [harness, cli]):
            self.assertEqual(runner.cargo_programs('\n'.join(tests + order)), expected)
        for bad in (tests + [harness], tests[1:] + [cli], tests + [cli, artifact('connect', 'bin', False, 'other')]):
            with self.assertRaises(ValueError):
                runner.cargo_programs('\n'.join(bad))

    def refusal(self, verify, tests, changed, **fields):
        with self.assertRaises(ValueError) as refused:
            verify(tests=[dict(item, **fields) if item is changed else item for item in tests])
        return refused.exception

    def test_strict_sdk_evidence_is_bound_to_the_candidate_and_every_log(self):
        with tempfile.TemporaryDirectory() as work:
            directory = Path(work)
            (directory / 'logs').mkdir()
            dist = directory / 'node/project/node_modules/@rudeless/connect/dist'
            dist.mkdir(parents=True)
            (dist / 'index.js').write_text('export {}')
            proof = directory / 'proof'
            proof.mkdir()

            def keep(name):
                original = directory / name
                original.write_text(f'original {name}')
                sha = runner.retain(directory, name, original)
                original.unlink()
                return sha

            packages = {key: keep(name) for key, name in runner.PACKAGES.items()}
            packages['installed_node_sha256'] = runner.installed_node_manifest(directory)
            programs = {name: keep(name) for name in runner.PROGRAMS}
            tests = results()
            for item in tests:
                function = item['function']
                log = directory / 'logs' / f"{item['lane']}-{function}.log"
                log.write_text(f"test example::{function} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n")
                item.update(exit=0, log_sha256=runner.digest(log))
                if (item['lane'], function) == runner.repeat.TEST:
                    repeated = item
                    folder = directory / 'artifacts' / f"{item['lane']}-{function}"
                    folder.mkdir(parents=True)
                    (folder / 'runner.log').write_text('')
                    item.update(seconds=70, starts=[dict(
                        start=1, verdict=runner.repeat.PASSED, reason='every check passed', exit=0, seconds=70,
                        log_sha256=item['log_sha256'], artifacts=runner.kept(folder))])
            table = runner.table(tests)
            report = dict(schema='connect-gate6-sdk-parity/1', task='G6-070', platform='Linux aarch64',
                          preparation_only=False, source_unchanged=True, commit='test-commit', passed=True,
                          packages=packages, programs=programs, table=table, tests=tests,
                          cells=Counter(c['state'] for row in table.values() for c in row.values()))

            def verify(**overrides):
                (directory / 'result.json').write_text(json.dumps(report | overrides))
                with mock.patch.object(runner, 'git', side_effect=['test-commit', '']):
                    return runner.verify_evidence(directory)

            self.assertEqual(verify(), len(tests))
            for changes in (dict(commit='old'), dict(platform='Linux x86_64'), dict(source_unchanged=False),
                            dict(preparation_only=True), dict(tests=tests[1:] + [tests[1]]), dict(table={}),
                            dict(packages={}), dict(programs={}), dict(passed=False)):
                with self.subTest(fields=list(changes)), self.assertRaises(ValueError):
                    verify(**changes)
            for name in [*runner.PACKAGES.values(), 'connect', runner.BINARIES[0]]:
                path = proof / name
                original = path.read_bytes()
                path.write_bytes(b'changed')
                with self.subTest(changed=name), self.assertRaisesRegex(ValueError, 'artifact'):
                    verify()
                path.unlink()
                with self.subTest(missing=name), self.assertRaisesRegex(ValueError, 'artifact'):
                    verify()
                path.write_bytes(original)
            self.assertEqual(verify(), len(tests))
            # The one repeatable test lists its starts; no other test has any, and nothing unlisted may lie there.
            self.assertIn('wrong number of starts', str(self.refusal(verify, tests, repeated, starts=None)))
            self.assertIn('may not be started again',
                          str(self.refusal(verify, tests, tests[0], starts=repeated['starts'])))
            for path in (directory / 'logs' / f'{"-".join(runner.repeat.TEST)}.start-2.log', directory / 'logs/other.log',
                         directory / 'artifacts' / f'{"-".join(runner.repeat.TEST)}.start-2'):
                path.write_text('a start that the report does not list')
                with self.subTest(unlisted=path.name), self.assertRaisesRegex(ValueError, 'listed test'):
                    verify()
                path.unlink()
            self.assertEqual(verify(), len(tests))
            (dist / 'extra.js').write_text('export {}')
            with self.assertRaisesRegex(ValueError, 'installed Node'):
                verify()
            (dist / 'extra.js').unlink()
            log.write_text("test other ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored;\n")
            with self.assertRaisesRegex(ValueError, 'changed log'):
                verify()
            tests[-1]['log_sha256'] = runner.digest(log)
            with self.assertRaisesRegex(ValueError, 'named test'):
                verify()


if __name__ == '__main__':
    unittest.main()
