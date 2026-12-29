from collections import Counter
import importlib.util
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


if __name__ == '__main__':
    unittest.main()
