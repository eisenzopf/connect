"""The component step of a matrix run and the receipt of its programs, without a guest or a compiler."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import system_component_step as step  # noqa: E402


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


sealer = load('sealer', 'seal-gate6-system-components.py')
runner = load('final_components_for_step', 'verify-gate6-final-system-components.py')
REVISION = 'a' * 40


class Guest:
    """Answers the three guest commands of the step from prepared values."""

    def __init__(self, receipt, summary, *, seal=0, run=0, banner='/workspace/.local/gate-6/x\n'):
        self.receipt, self.summary = receipt, summary
        self.seal, self.run, self.banner = seal, run, banner
        self.commands = []

    def __call__(self, arguments, timeout):
        self.commands.append(arguments)
        if arguments[0] == 'cat':
            body = self.receipt if arguments[1].endswith('receipt.json') else self.summary
            return (1, b'') if body is None else (0, json.dumps(body).encode())
        if any(word.endswith('seal-gate6-system-components.py') for word in arguments):
            return self.seal, b'sealed'
        return self.run, self.banner.encode()


def receipt(source=REVISION):
    return {'source': source, 'tree': 't' * 40, 'source_lock_sha256': 'l' * 64, 'cargo_lock_sha256': 'c' * 64,
            'command': ['cargo'], 'binaries': {'gate6_canonical_runtime': {'path': '/p', 'sha256': 's' * 64}}}


def summary(passed=True, cases=(('a::one', True),), source=REVISION, resolved=None, host=('Linux', 'aarch64')):
    resolved = [name for name, _ in cases] if resolved is None else resolved
    return {'source': source, 'source_lock_sha256': 'l' * 64, 'passed': passed, 'host': list(host),
            'excluded': [{'target': 'gate6_enrollment', 'case': 'browser_case'}],
            'targets': {'gate6_canonical_runtime': {
                'resolved': [{'test': name, 'ignored': False} for name in resolved],
                'cases': [{'test': name, 'passed': ok} for name, ok in cases]}}}


def run(guest, fixture='/fixture/vp8', ffmpeg='/usr/bin/ffmpeg'):
    lines = []
    record = step.run_step(REVISION, '/workspace/.local/run', fixture, ffmpeg, guest=guest,
                           say=lambda line, flush=False: lines.append(line))
    return record, lines


class ComponentStepTests(unittest.TestCase):
    def test_component_staging_preserves_exclusive_worker_and_storage_directories(self):
        worker = Path('/workspace/.local') / ('g6-058-' + '1' * 32)
        control = worker.with_name(worker.name + '-storage-control')
        env = {'CONNECT_MATRIX_STORAGE_CONTROL': str(control),
               'CONNECT_MATRIX_STORAGE_TOKEN': 'test-token'}
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            (root / control.name).mkdir()
            marker = root / control.name / 'config.json'
            marker.write_bytes(b'original-coordinator-storage')
            # Include a red run: the coordinator still starts its worker.
            for ok in (False, True):
                guest = Guest(receipt(), summary(passed=ok), run=int(not ok))

                def staged(arguments, timeout):
                    if '--output' in arguments:
                        archive = Path(arguments[arguments.index('--output') + 1])
                        local = root / archive.relative_to(worker.parent)
                        # The real sealer creates missing parents as well.
                        local.mkdir(parents=True, exist_ok=False)
                    return guest(arguments, timeout)

                record = step.run_step(REVISION, worker, '/fixture/vp8', '/usr/bin/ffmpeg',
                                       environment=env, guest=staged, say=lambda *a, **kw: None)
                self.assertEqual(record['status'], 'passed' if ok else 'failed')
                seal, read, verify, _ = guest.commands
                archive = Path(seal[seal.index('--output') + 1])
                self.assertEqual(archive.parent, worker.parent)
                self.assertNotIn(archive, (worker, control))
                self.assertIn(worker.name, archive.name)
                expected = str(archive / 'receipt.json')
                self.assertEqual(read, ['cat', expected])
                self.assertEqual(verify[verify.index('--sealed') + 1], expected)
                for command in (seal, verify):
                    for key, value in env.items():
                        self.assertIn(f'{key}={value}', command)
                self.assertEqual(marker.read_bytes(), b'original-coordinator-storage')
                self.assertFalse((root / worker.name).exists())
            self.assertEqual(len(list(root.glob('system-components-*'))), 2)
            (root / worker.name).mkdir(parents=True, exist_ok=False)

    def test_staging_cannot_escape_the_guest_run_parent(self):
        for path in ('/tmp/run', '/workspace/.local', '/workspace/.local/..',
                     '/workspace/.local/../run', 'relative/run'):
            guest = Guest(receipt(), summary())
            record = step.run_step(REVISION, path, '/fixture/vp8', '/usr/bin/ffmpeg', guest=guest)
            self.assertEqual(record['reason'], 'component-output-outside-run-parent')
            self.assertEqual(guest.commands, [])

    def test_green_step_records_both_digests_and_prints_each_case(self):
        guest = Guest(receipt(), summary())
        record, lines = run(guest)
        self.assertEqual(record['status'], 'passed')
        self.assertEqual(len(record['receipt_sha256']), 64)
        self.assertEqual(len(record['summary_sha256']), 64)
        self.assertEqual(lines, ['system component gate6_canonical_runtime a::one passed',
                                 'system component gate6_enrollment browser_case runs-elsewhere'])
        self.assertIn('--expected-revision', guest.commands[0])
        self.assertTrue(step.verdict(record, {'source_revision': REVISION, 'cells': []}))

    def test_missing_inputs_fail_and_run_nothing(self):
        for fixture, ffmpeg in ((None, '/usr/bin/ffmpeg'), ('/fixture/vp8', None)):
            guest = Guest(receipt(), summary())
            record, _ = run(guest, fixture, ffmpeg)
            self.assertEqual((record['status'], record['reason']), ('failed', 'component-inputs-not-named'))
            self.assertEqual(guest.commands, [])

    def test_every_way_of_not_being_green_is_a_failure(self):
        cases = {
            'component-programs-not-sealed': Guest(receipt(), summary(), seal=1),
            'component-receipt-unreadable': Guest(None, summary()),
            'component-receipt-for-another-commit': Guest(receipt('b' * 40), summary()),
            'component-run-did-not-start': Guest(receipt(), summary(), run=2, banner='usage: refused\n'),
            'component-summary-unreadable': Guest(receipt(), None),
            'component-summary-for-another-source': Guest(receipt(), summary(source='b' * 40)),
            'component-run-selected-no-case': Guest(receipt(), summary(cases=())),
            'component-run-not-on-the-gate-host': Guest(receipt(), summary(host=('Darwin', 'arm64'))),
            'component-cases-red': Guest(receipt(), summary(passed=False, cases=(('a::one', False),)), run=1),
        }
        for reason, guest in cases.items():
            record, _ = run(guest)
            self.assertEqual((record['status'], record['reason']), ('failed', reason))
            self.assertFalse(step.verdict(record, {'source_revision': REVISION, 'cells': []}))

    def test_a_case_that_did_not_run_is_red_even_if_the_script_says_passed(self):
        guest = Guest(receipt(), summary(cases=(('a::one', True),), resolved=['a::one', 'a::two']))
        record, lines = run(guest)
        self.assertEqual((record['status'], record['reason']), ('failed', 'component-cases-red'))
        self.assertIn('system component gate6_canonical_runtime a::two not-run', lines)

    def test_the_record_carries_the_host_and_a_mac_never_qualifies(self):
        record, _ = run(Guest(receipt(), summary()))
        self.assertEqual(record['host'], ['Linux', 'aarch64'])
        merged = {'source_revision': REVISION, 'cells': []}
        self.assertTrue(step.verdict(record, merged))
        # Not even a record that somebody marked passed by hand.
        self.assertFalse(step.verdict(dict(record, host=['Darwin', 'arm64']), merged))
        self.assertFalse(step.verdict({k: v for k, v in record.items() if k != 'host'}, merged))
        legacy = summary()
        del legacy['host']
        self.assertEqual(run(Guest(receipt(), legacy))[0]['reason'], 'component-run-not-on-the-gate-host')

    def test_a_green_script_with_a_failing_exit_is_red(self):
        record, _ = run(Guest(receipt(), summary(), run=1))
        self.assertEqual(record['status'], 'failed')

    def test_a_guest_that_cannot_be_reached_is_a_failure(self):
        def guest(arguments, timeout):
            raise subprocess.TimeoutExpired(arguments, timeout)
        record, _ = run(guest)
        self.assertEqual((record['status'], record['reason']), ('failed', 'component-step-fault'))

    def test_a_cell_of_another_commit_or_lock_fails_the_run(self):
        record, _ = run(Guest(receipt(), summary()))
        same = {'id': 'one', 'source_revision': REVISION, 'source_lock_sha256': 'l' * 64}
        self.assertTrue(step.verdict(record, {'source_revision': REVISION, 'cells': [same]}))
        for wrong in ({'id': 'two', 'source_revision': 'b' * 40}, {'id': 'two', 'source_lock_sha256': 'x' * 64}):
            self.assertFalse(step.verdict(record, {'source_revision': REVISION, 'cells': [same, wrong]}))
        self.assertFalse(step.verdict(record, {'source_revision': 'b' * 40, 'cells': []}))


class RunVerdictTests(unittest.TestCase):
    def merged(self):
        return {'source_revision': REVISION, 'cells': [], 'matrix_qualified': True,
                'task_complete': True, 'whole_gate_qualified': True}

    def test_a_full_run_qualifies_only_with_green_components(self):
        from lib.transport_matrix_coordinator import component_verdict
        green, _ = run(Guest(receipt(), summary()))
        merged = self.merged()
        component_verdict(merged, green, None)
        self.assertTrue(merged['matrix_qualified'])
        self.assertEqual(merged['system_components']['status'], 'passed')
        self.assertEqual(len(merged['system_components']['cases']), 1)
        red, _ = run(Guest(receipt(), summary(), seal=1))
        for components in (red, {'status': step.FOCUSED}, {'status': 'running'}):
            merged = self.merged()
            component_verdict(merged, components, None)
            self.assertFalse(merged['matrix_qualified'] or merged['task_complete']
                             or merged['whole_gate_qualified'])

    def test_a_focused_run_says_that_the_components_did_not_run(self):
        from lib.transport_matrix_coordinator import component_verdict
        merged = dict(self.merged(), matrix_qualified=False)
        component_verdict(merged, {'status': step.FOCUSED}, 'G6-058/x')
        self.assertEqual(merged['system_components']['status'], step.FOCUSED)


class HostTests(unittest.TestCase):
    def test_only_the_gate_guest_and_the_builders_mac_are_accepted(self):
        self.assertTrue(runner.accepted_host('Linux', 'aarch64'))
        self.assertTrue(runner.accepted_host('Darwin', 'arm64'))
        for host in (('Linux', 'x86_64'), ('Darwin', 'x86_64'), ('Windows', 'ARM64'), ('Linux', 'arm64')):
            self.assertFalse(runner.accepted_host(*host))
        self.assertEqual(runner.scratch_parent('Darwin'), '/private/tmp')
        self.assertEqual(runner.scratch_parent('Linux'), tempfile.gettempdir())

    def test_a_program_changed_after_its_receipt_is_not_run(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            program = root / 'libtest'
            program.write_text(f'#!{sys.executable}\nraise SystemExit("ran")\n')
            program.chmod(0o700)
            identity = {'source': 's', 'target': 'gate6_canonical_runtime', 'binary_sha256': runner.digest(program)}
            program.write_text(f'#!{sys.executable}\nprint("another")\n')
            with self.assertRaisesRegex(ValueError, 'changed before proof::case'):
                runner.run_case(program, identity, 'proof::case', False, root / 'archive', root / 'scratch',
                                10, {}, root)
            self.assertFalse((root / 'scratch/original.log').exists())


class CasesLogTests(unittest.TestCase):
    def test_the_log_proves_exactly_the_cases_that_ran_and_passed(self):
        from lib import named_evidence
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            git = lambda *arguments: subprocess.run(['git', *arguments], cwd=root, check=True, capture_output=True)
            git('init', '-q')
            git('config', 'user.email', 'test@example.invalid')
            git('config', 'user.name', 'test')
            (root / 'file').write_text('x\n')
            git('add', '-A')
            git('commit', '-q', '-m', 'candidate')
            commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()
            tree = subprocess.check_output(['git', 'rev-parse', 'HEAD^{tree}'], cwd=root, text=True).strip()
            case = lambda name, passed: {'test': name, 'passed': passed, 'archive_log_sha256': 'd' * 64}
            summary = {'scratch': '/tmp/s', 'targets': {'gate6_canonical_webtransport': {
                'resolved': [{'test': name, 'ignored': True} for name in ('a::green', 'a::red', 'a::never')],
                'cases': [case('a::green', True), case('a::red', False)]}}}
            log = runner.write_cases_log(root, commit, summary)
            self.assertEqual(log, root / runner.CASES_LOG)
            text = log.read_text()
            self.assertIsNone(named_evidence.dedicated_log_shows(text, 'a::green', commit, tree))
            self.assertIn('failing line', named_evidence.dedicated_log_shows(text, 'a::red', commit, tree))
            self.assertIn('passing line', named_evidence.dedicated_log_shows(text, 'a::never', commit, tree))
            self.assertIn('commit and tree', named_evidence.dedicated_log_shows(text, 'a::green', 'b' * 40, tree))
            # A name that only ends like a green one proves nothing.
            self.assertIn('passing line', named_evidence.dedicated_log_shows(text, 'green', commit, tree))


class ReceiptTests(unittest.TestCase):
    def checkout(self, root):
        git = lambda *arguments: subprocess.run(['git', *arguments], cwd=root, check=True, capture_output=True)
        git('init', '-q')
        git('config', 'user.email', 'test@example.invalid')
        git('config', 'user.name', 'test')
        (root / 'dependencies').mkdir()
        (root / 'dependencies/source-lock.json').write_text('{}\n')
        (root / 'Cargo.lock').write_text('lock\n')
        git('add', '-A')
        git('commit', '-q', '-m', 'candidate')
        return subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=root, text=True).strip()

    def builder(self, built):
        asked = []

        def build(arguments):
            asked.append(arguments)
            self.assertEqual(arguments, sealer.command()[len(asked) - 1])
            lines = ['   Compiling noise']
            for target in sealer.TARGETS:
                if arguments[-2:] != ['--test', target]:
                    continue
                program = built / (target + '-0123')
                program.write_text(target)
                lines.append(json.dumps({'reason': 'compiler-artifact', 'executable': str(program),
                                         'target': {'kind': ['test'], 'name': target}}))
            lines.append(json.dumps({'reason': 'compiler-artifact', 'executable': None,
                                     'target': {'kind': ['lib'], 'name': 'connect_server'}}))
            return '\n'.join(lines)
        return build

    def test_receipt_names_commit_tree_locks_command_and_each_program(self):
        with tempfile.TemporaryDirectory() as path, tempfile.TemporaryDirectory() as built:
            root = Path(path)
            revision = self.checkout(root)
            output = Path(built) / 'sealed'
            file, receipt = sealer.seal(root, output, revision, self.builder(Path(built)))
            self.assertEqual(json.loads(file.read_text()), receipt)
            self.assertEqual(receipt['source'], revision)
            self.assertEqual(len(receipt['tree']), 40)
            self.assertEqual(receipt['source_lock_sha256'], sealer.digest(root / 'dependencies/source-lock.json'))
            self.assertEqual(receipt['cargo_lock_sha256'], sealer.digest(root / 'Cargo.lock'))
            self.assertEqual(receipt['command'], sealer.command())
            for step in receipt['command']:
                for flag in ('--locked', '--offline', sealer.FEATURES):
                    self.assertIn(flag, step)
            self.assertEqual(set(receipt['binaries']), set(runner.TARGETS))
            for target, entry in receipt['binaries'].items():
                copy = Path(entry['path'])
                self.assertEqual(copy.stat().st_mode & 0o777, 0o400)
                self.assertEqual(entry['sha256'], sealer.digest(copy))
            self.assertEqual(file.stat().st_mode & 0o777, 0o400)

    def test_an_unclean_checkout_and_another_commit_are_refused_before_any_build(self):
        with tempfile.TemporaryDirectory() as path, tempfile.TemporaryDirectory() as built:
            root = Path(path)
            revision = self.checkout(root)
            never = lambda arguments: self.fail('built')
            with self.assertRaisesRegex(ValueError, 'the run is for'):
                sealer.seal(root, Path(built) / 'one', 'b' * 40, never)
            (root / 'Cargo.lock').write_text('changed\n')
            with self.assertRaisesRegex(ValueError, 'Commit the complete candidate'):
                sealer.seal(root, Path(built) / 'two', revision, never)

    def test_a_missing_or_doubled_program_is_refused(self):
        line = lambda name: json.dumps({'reason': 'compiler-artifact', 'executable': '/x/' + name,
                                        'target': {'kind': ['test'], 'name': name}})
        with self.assertRaisesRegex(ValueError, 'No program was built for gate6_canonical_webtransport'):
            sealer.built_programs('\n'.join(map(line, sealer.TARGETS[:2])))
        with self.assertRaisesRegex(ValueError, 'built twice'):
            sealer.built_programs('\n'.join(map(line, sealer.TARGETS + sealer.TARGETS[:1])))

    def test_the_component_script_refuses_a_receipt_of_another_commit(self):
        # The script compares the receipt with the checkout before anything runs.
        text = (SCRIPTS / 'verify-gate6-final-system-components.py').read_text()
        self.assertIn("if (manifest['source'], manifest['source_lock_sha256']) != (sources, lock):", text)
        self.assertEqual(tuple(runner.TARGETS), tuple(sealer.TARGETS))


class EnvironmentTests(unittest.TestCase):
    def test_both_scripts_run_with_the_named_environment_and_cat_without(self):
        guest = Guest(receipt(), summary())
        record = step.run_step(REVISION, '/workspace/.local/run', '/fixture/vp8', '/usr/bin/ffmpeg',
                               environment={'PATH': '/opt/cargo/bin:/usr/bin', 'CARGO_HOME': '/opt/cargo'},
                               guest=guest, say=lambda line, flush=False: None)
        self.assertEqual(record['status'], 'passed')
        scripts = [command for command in guest.commands if command[0] != 'cat']
        self.assertEqual(len(scripts), 2)
        for command in scripts:
            self.assertEqual(command[:4], ['env', 'CARGO_HOME=/opt/cargo', 'PATH=/opt/cargo/bin:/usr/bin', 'python3'])

    def test_a_build_that_cannot_start_leaves_no_folder(self):
        sealer = load('sealer_no_folder', 'seal-gate6-system-components.py')
        with tempfile.TemporaryDirectory() as path:
            output = Path(path) / 'system-components'
            sealer.identity = lambda root, expected=None: {'source': REVISION}

            def no_cargo(arguments):
                raise FileNotFoundError('cargo')
            with self.assertRaises(FileNotFoundError):
                sealer.seal(Path(path), output, build=no_cargo)
            self.assertFalse(output.exists())
            output.mkdir()
            with self.assertRaises(FileExistsError):
                sealer.seal(Path(path), output, build=no_cargo)


class BuildCommandTests(unittest.TestCase):
    def test_the_programs_are_built_without_debug_information_by_the_command_itself(self):
        sealer = load('sealer_command', 'seal-gate6-system-components.py')
        for command in sealer.command():
            settings = [command[index + 1] for index, word in enumerate(command) if word == '--config']
            self.assertEqual(settings, ['profile.dev.debug=0', 'profile.test.debug=0'])
            self.assertLess(command.index('--config'), command.index('-p'))

    def test_only_the_first_build_has_many_jobs_and_it_links_no_test_program(self):
        sealer = load('sealer_steps', 'seal-gate6-system-components.py')
        steps = sealer.command()
        self.assertEqual(steps[0][-1], '--lib')
        self.assertNotIn('--test', steps[0])
        self.assertNotIn('--jobs', steps[0])
        self.assertEqual([step[-4:] for step in steps[1:]],
                         [['--jobs', '1', '--test', target] for target in sealer.TARGETS])
        for step in steps:
            self.assertIn('--no-run', step)
            self.assertEqual(step[:step.index(sealer.FEATURES) + 1], steps[0][:-1])


class FixtureReceiptTests(unittest.TestCase):
    """The decoder here is a stand-in that paints by the payload's last byte."""

    DECODER = """#!{python}
import sys
arguments = sys.argv[1:]
payload = open(arguments[arguments.index('-i') + 1], 'rb').read()[44:]
colour = {{82: (254, 0, 0), 71: (0, 128, 1), 66: (0, 0, 254), 76: (0, 254, 0)}}[payload[-1]]
open(arguments[-1], 'wb').write(bytes(colour) * (64 * 64))
"""

    def setUp(self):
        self.maker = load('fixture_receipt', 'make-gate6-vp8-fixture-receipt.py')
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.root = Path(self.scratch.name)
        self.fixture = self.root / 'vp8'
        self.fixture.mkdir()
        self.decoder = self.root / 'decoder'
        self.decoder.write_text(self.DECODER.format(python=sys.executable))
        self.decoder.chmod(0o500)
        for name, letter in (('red.vp8', b'R'), ('green.vp8', b'G'), ('blue.vp8', b'B')):
            self.payload(name, letter)

    def payload(self, name, letter):
        key_frame = bytes([0x10, 0, 0]) + b'\x9d\x01\x2a' + (64).to_bytes(2, 'little') * 2
        (self.fixture / name).write_bytes(key_frame + letter)

    def test_the_receipt_is_what_the_component_script_accepts(self):
        runner = load('runner_for_receipt', 'verify-gate6-final-system-components.py')
        receipt_path, manifest = self.maker.write(self.fixture, self.decoder)
        self.assertEqual(receipt_path, self.root / 'vp8-sha256.json')
        self.assertEqual(receipt_path.stat().st_mode & 0o777, 0o400)
        self.assertEqual(runner.check_fixture_inputs(self.fixture, receipt_path, self.decoder)['vp8'], manifest)

    def test_an_existing_receipt_is_never_replaced(self):
        self.maker.write(self.fixture, self.decoder)
        with self.assertRaises(FileExistsError):
            self.maker.write(self.fixture, self.decoder)

    def test_a_file_of_another_colour_gets_no_receipt(self):
        self.payload('red.vp8', b'B')
        with self.assertRaisesRegex(ValueError, 'red.vp8: decodes to another colour'):
            self.maker.write(self.fixture, self.decoder)
        self.assertFalse((self.root / 'vp8-sha256.json').exists())

    def test_a_bright_green_file_gets_no_receipt_because_the_tests_refuse_it(self):
        frame = (self.fixture / 'green.vp8').read_bytes()
        (self.fixture / 'green.vp8').write_bytes(frame[:-1] + b'L')
        with self.assertRaisesRegex(ValueError, r'green\.vp8: decodes to another colour.*\[0, 254, 0\]'):
            self.maker.write(self.fixture, self.decoder)
        self.assertFalse((self.fixture.parent / self.maker.RECEIPT).exists())

    def test_the_rule_is_the_one_of_the_server_tests(self):
        accepted = {0: [254, 0, 0], 1: [0, 128, 1], 2: [0, 0, 254]}
        for channel, mean in accepted.items():
            self.assertTrue(self.maker.is_colour(channel, mean))
        for channel, mean in ((0, [200, 0, 0]), (0, [254, 40, 0]), (1, [5, 128, 1]), (1, [0, 133, 1]),
                              (1, [0, 123, 1]), (1, [0, 128, 6]), (1, [0, 254, 0]), (2, [40, 0, 254])):
            self.assertFalse(self.maker.is_colour(channel, mean), (channel, mean))

    def test_a_file_that_is_no_key_frame_gets_no_receipt(self):
        (self.fixture / 'blue.vp8').write_bytes(b'not a picture at all')
        with self.assertRaisesRegex(ValueError, 'blue.vp8: not one VP8 key frame'):
            self.maker.write(self.fixture, self.decoder)

    def test_a_missing_file_gets_no_receipt(self):
        (self.fixture / 'green.vp8').unlink()
        with self.assertRaisesRegex(ValueError, 'green.vp8'):
            self.maker.write(self.fixture, self.decoder)


if __name__ == '__main__':
    unittest.main()
