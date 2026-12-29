"""The incoming-call gate checks judge a run correctly; no server is started."""
import copy
import importlib.util
import re
import sys
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import incoming_calls as ic

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('requalified', ROOT / 'scripts/check-gate6-incoming-calls-requalified.py')
requalified = importlib.util.module_from_spec(spec)
spec.loader.exec_module(requalified)


def log(document, state='ok', overrides=None):
    names = list(document['harness_proof'])
    for clause in document['clauses']:
        names += clause['tests']
    lines = []
    for name in dict.fromkeys(names):
        lines.append('test %s ... %s' % (name, (overrides or {}).get(name, state)))
    return '\n'.join(lines) + '\n'


def complete(document):
    """The clause file as it is once nothing is owed any more."""
    document = copy.deepcopy(document)
    for clause in document['clauses']:
        if clause.pop('owed', None):
            clause['tests'] = ['inbound_calls::' + clause['id'].lower().replace('-', '_')]
    return document


class Judging(unittest.TestCase):
    def setUp(self):
        self.document = ic.load_clauses()

    def test_every_clause_has_a_test_a_debt_or_a_rehearsal_and_names_a_criterion(self):
        ids = [c['id'] for c in self.document['clauses']]
        self.assertEqual(len(ids), len(set(ids)))
        criteria = {x for c in self.document['clauses'] for x in c['criteria']}
        self.assertTrue({'A2-10', 'A3-04', 'A3-05', 'A6-23'} <= criteria)

    @unittest.skipUnless(ic.program_present(), 'the test program lands with the product path')
    def test_named_tests_exist_in_the_program(self):
        text = ''.join(p.read_text() for p in ic.program_sources())
        for clause in self.document['clauses']:
            for name in clause['tests']:
                if name.startswith('inbound_calls::'):
                    self.assertIn('fn %s(' % name.rsplit('::', 1)[1], text, name)
        named = {name for run in self.document.get('also_run', []) for name in run['names']}
        outside = {name for clause in self.document['clauses'] for name in clause['tests']
                   if not name.startswith('inbound_calls::')}
        self.assertEqual(outside, named, 'a test of another program must be in also_run')
        for name in self.document['harness_proof']:
            self.assertIn('fn %s(' % name.rsplit('::', 1)[1], text, name)

    def test_a_server_that_takes_no_call_fails(self):
        first = self.document['clauses'][0]['tests'][0]
        report = ic.evaluate(self.document, ic.results(log(self.document, overrides={first: 'FAILED'})))
        self.assertEqual(report['status'], 'failed')
        self.assertIn('IC-01', report['not_shown'])

    def test_an_owed_clause_fails_even_when_every_test_passes(self):
        report = ic.evaluate(self.document, ic.results(log(self.document)))
        self.assertEqual(report['status'], 'failed')
        self.assertTrue(report['not_shown'])
        self.assertTrue(all(c['state'] == 'owed' for c in report['clauses'] if c['id'] in report['not_shown']))

    def test_a_missing_or_ignored_test_is_not_a_pass(self):
        document = complete(self.document)
        name = 'inbound_calls::the_assistant_ends_the_call_and_the_same_caller_can_call_again'
        for state in ('ignored', None):
            text = log(document, overrides={name: state} if state else None)
            if state is None:
                text = '\n'.join(l for l in text.splitlines() if name not in l)
            report = ic.evaluate(document, ic.results(text))
            self.assertEqual(report['status'], 'failed', state)
            self.assertIn('IC-03', report['not_shown'])

    def test_a_red_harness_proof_voids_the_run(self):
        document = complete(self.document)
        report = ic.evaluate(document, ic.results(log(document, overrides={document['harness_proof'][0]: 'FAILED'})))
        self.assertEqual(report['status'], 'harness-not-proved')

    def test_server_tests_alone_are_never_a_carrier_pass(self):
        document = complete(self.document)
        found = ic.results(log(document))
        self.assertEqual(ic.evaluate(document, found)['status'], 'server-tests-passed-carrier-call-not-shown')
        record = dict(path='x', sha256='y')
        one = ic.evaluate(document, found, {'IC-12': record})
        self.assertEqual(one['status'], 'server-tests-passed-carrier-call-not-shown')
        self.assertEqual(one['needs_rehearsal'], ['IC-32'])
        self.assertEqual(ic.evaluate(document, found, {'IC-12': record, 'IC-32': record})['status'], 'passed')

    def test_the_two_approved_paths_are_kept_apart(self):
        carried = {c['id'] for c in self.document['clauses'] if 'A2-10' in c['criteria']}
        self.assertEqual(carried, {'IC-30', 'IC-31', 'IC-32'})
        for clause in self.document['clauses']:
            if 'A2-10' in clause['criteria']:
                self.assertFalse(any(name.startswith('inbound_calls::') for name in clause['tests']), clause['id'])

    def test_the_answer_time_a_test_printed_is_read(self):
        text = 'x\nCONTRACT-OBSERVATION inbound-answered-after 412.5ms\nCONTRACT-OBSERVATION inbound-sound y\n'
        self.assertEqual(ic.answer_times(text), ['412.5ms'])

    def test_an_absent_program_is_a_fault_of_the_a6_23_check(self):
        faults = requalified.judge(dict(check='gate6-incoming-calls', commit='c', sources={}, criteria={}), 'c', {}, [], False, present=False)
        self.assertIn('not in this tree', faults[0])
        self.assertFalse(any('does not start' in fault for fault in faults))

    def test_a_retried_test_keeps_its_failure(self):
        found = ic.results('test a::b ... FAILED\ntest a::b ... ok\n')
        self.assertEqual(found, {'a::b': 'FAILED'})

    @unittest.skipUnless(ic.program_present(), 'the test program lands with the product path')
    def test_the_program_does_not_use_the_older_server_and_starts_the_shipped_one(self):
        self.assertEqual(ic.older_path_uses(), [])
        self.assertTrue(ic.starts_shipped_server())

    def test_an_older_path_word_is_found_in_code_and_not_in_a_comment(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'x.rs'
            path.write_text('// media_ingress is the older path\nlet s = RunningServer::start();\n')
            self.assertEqual(ic.older_path_uses([path]), ['x.rs:2 uses RunningServer::'])


class OneBuild(unittest.TestCase):
    def test_the_check_builds_its_programs_with_the_features_of_the_named_evidence_runner(self):
        # Another feature set would build the server a second time in the
        # confirming run, and show the tests on a build nothing else uses.
        source = (ROOT / 'scripts/run-named-evidence.py').read_text()
        table = dict(re.findall(r'^    "([a-z-]+)": "([a-z,-]+)",$', source, re.M))
        document = ic.load_clauses()
        runs = [document['test_program']] + document.get('also_run', [])
        self.assertTrue(runs)
        for run in runs:
            self.assertEqual(run['features'], table[run['package']], run['test'])


class Refusal(unittest.TestCase):
    def setUp(self):
        self.document = ic.load_clauses()
        self.names = ic.refusal_names(self.document)

    def lines(self, state, **other):
        return ''.join('test %s ... %s\n' % (name, other.get(name, state)) for name in self.names)

    def test_two_tests_are_named_and_they_exist_marked_ignored_in_their_program(self):
        self.assertEqual(len(self.names), 2)
        source = (ROOT / 'crates/connect-server/tests/behaviour/telephone.rs').read_text()
        for name in self.names:
            position = source.index('async fn %s(' % name.rsplit('::', 1)[1])
            self.assertIn('#[ignore', source[position - 200:position])

    def test_both_passed_is_a_pass_and_shows_the_refusal_clause(self):
        report = ic.evaluate_refusal(self.document, ic.results(self.lines('ok')))
        self.assertEqual(report['status'], 'passed')
        self.assertEqual([(c['id'], c['state']) for c in report['clauses']], [('IC-13', 'shown')])

    def test_a_test_that_stayed_ignored_failed_or_is_absent_fails(self):
        for log in (self.lines('ignored'), self.lines('ok', **{self.names[1]: 'FAILED'}),
                    'test %s ... ok\n' % self.names[0], ''):
            report = ic.evaluate_refusal(self.document, ic.results(log))
            self.assertEqual(report['status'], 'failed', log)
        self.assertEqual(ic.evaluate_refusal(self.document, ic.results(self.lines('ignored')))['not_run'],
                         sorted(self.names))

    def test_the_dedicated_log_names_its_commit_and_holds_each_tests_own_passing_line(self):
        text = ic.refusal_log_text('c0ffee', 'beef', [['cargo', 'test']], self.lines('ok'))
        self.assertTrue(text.startswith('# gate6-incoming-calls refusal tests commit c0ffee tree beef\n# command cargo test\n'))
        self.assertTrue(ic.refusal_log_shows(text, self.document, 'c0ffee'))
        self.assertFalse(ic.refusal_log_shows(text, self.document, 'another'))
        for output in (self.lines('ignored'), self.lines('ok', **{self.names[0]: 'FAILED'}),
                       'test %s ... ok\n' % self.names[1]):
            self.assertFalse(ic.refusal_log_shows(ic.refusal_log_text('c0ffee', 'beef', [], output), self.document, 'c0ffee'))

    def test_live_refusal_does_not_publish_passing_lines_after_bad_exit_or_summary(self):
        spec = importlib.util.spec_from_file_location('hook', ROOT / 'scripts/check-gate6-incoming-calls.py')
        hook = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(hook)
        ok = 'test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out\n'

        def run(args, **kwargs):
            if args[0] == 'git':
                return hook.subprocess.CompletedProcess(args, 0, stdout='abc')
            self.assertEqual(args[0], 'cargo')
            kwargs['stdout'].write(self.lines('ok') + summary)
            return hook.subprocess.CompletedProcess(args, code)

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            clauses = root / 'clauses.json'
            clauses.write_bytes(ic.CLAUSES.read_bytes())
            with patch.object(hook, 'ROOT', root), patch.object(ic, 'CLAUSES', clauses), \
                    patch.object(ic, 'program_sources', return_value=[]), \
                    patch.object(ic, 'outside_address_present', return_value=True), \
                    patch.object(hook.platform, 'system', return_value='Linux'), \
                    patch.object(hook.subprocess, 'run', side_effect=run), patch('builtins.print'), \
                    patch.dict(hook.os.environ, {}, clear=True), \
                    patch.object(sys, 'argv', ['hook', '--carried-by', 'G6-100', '--refusal-only']):
                for code, summary in [(0, ok), (1, ok), (-9, ok), (0, ''), (0, ok * 2), (0, ok.replace('2 passed', '1 passed'))]:
                    passed = code == 0 and summary == ok
                    with self.subTest(exit_code=code, summary=summary):
                        self.assertEqual(hook.main(), 0 if passed else 1)
                        text = (root / ic.REFUSAL_LOG).read_text()
                        self.assertEqual(ic.refusal_log_shows(text, self.document, 'abc'), passed)

    def test_the_command_names_the_tests_exactly_and_asks_for_the_ignored_ones(self):
        source = (ROOT / 'scripts/check-gate6-incoming-calls.py').read_text()
        self.assertIn("['--ignored', '--exact'] if run['ignored']", source)
        self.assertTrue(all(run['ignored'] for run in self.document['also_run']))


class Requalified(unittest.TestCase):
    def report(self, document, **changes):
        report = ic.evaluate(document, ic.results(log(document)))
        report.update(check='gate6-incoming-calls', commit='c1', sources={'a': 'b'},
                      criteria=ic.criteria_view(report['clauses']), tests=dict(passed=[]))
        report.update(changes)
        return report

    def test_shown_through_the_gate_6_interface_without_the_rehearsal(self):
        report = self.report(complete(ic.load_clauses()))
        self.assertEqual(requalified.judge(report, 'c1', {'a': 'b'}, [], True), [])

    def test_owed_clauses_another_commit_changed_sources_and_the_older_path_fail(self):
        report = self.report(ic.load_clauses())
        faults = requalified.judge(report, 'c2', {'a': 'changed'}, ['x.rs:2 uses RunningServer::'], False)
        text = ' | '.join(faults)
        for part in ('commit c1', 'changed since', 'RunningServer::', 'does not start', 'A6-23 is not shown', 'A3-05 is not shown'):
            self.assertIn(part, text)


if __name__ == '__main__':
    unittest.main()
