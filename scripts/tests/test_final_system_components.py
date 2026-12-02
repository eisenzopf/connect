"""Runner policy and inert subprocess custody, without any live media."""

import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sys

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location('final_components', SCRIPTS / 'verify-gate6-final-system-components.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class FinalComponentRunnerTests(unittest.TestCase):
    def test_inventory_keeps_exact_component_targets_and_excludes_other_lanes(self):
        groups = [{'target': target, 'cases': [target + '_case']} for target in runner.TARGETS]
        groups += [{'target': runner.TARGETS[0], 'cases': [runner.FIREFOX]},
                   {'target': 'gate6_enrollment', 'cases': ['browser_case']},
                   {'target': 'ephemeral_canonical', 'cases': ['cli_case']}]
        included, excluded = runner.scheduled_cases({'serial_system_checks': groups})
        self.assertEqual(list(included), list(runner.TARGETS))
        self.assertEqual(sum(map(len, included.values())), 3)
        self.assertEqual([row['case'] for row in excluded], [runner.FIREFOX, 'browser_case', 'cli_case'])

    def test_exact_selection_records_ignored_and_refuses_ambiguous_suffix(self):
        items = {'first::nested::run', 'second::nested::run', 'third::runner', 'third::run_only'}
        with patch.object(runner, 'list_cases', side_effect=[items, {'third::run_only'}]):
            self.assertEqual(runner.resolve_cases('binary', 'root', ['run_only'], Path('.')), [('third::run_only', True)])
        with patch.object(runner, 'list_cases', side_effect=[items, set()]):
            with self.assertRaisesRegex(ValueError, 'one exact libtest name'):
                runner.resolve_cases('binary', 'root', ['nested::run'], Path('.'))
        with patch.object(runner, 'list_cases', side_effect=[items, set()]):
            with self.assertRaisesRegex(ValueError, 'one exact libtest name'):
                runner.resolve_cases('binary', 'root', ['runn'], Path('.'))

    def test_fully_qualified_firefox_stays_in_dedicated_lane(self):
        groups = [{'target': target, 'cases': ['case']} for target in runner.TARGETS]
        groups[0]['cases'].append('readiness::representative::' + runner.FIREFOX)
        included, excluded = runner.scheduled_cases({'serial_system_checks': groups})
        self.assertEqual(included[runner.TARGETS[0]], ['case'])
        self.assertEqual(len(excluded), 1)
        with self.assertRaisesRegex(ValueError, 'Unhandled'):
            runner.scheduled_cases({'serial_system_checks': groups + [
                {'target': 'unreviewed', 'cases': ['x']}]})

    def test_firefox_needs_matching_exact_natural_group_evidence(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            fixture = root / 'fixture'
            fixture.mkdir()
            owner = dict(profile='connect/original-firefox-owner/1', pid=4242, pgid=4242,
                         observed_while_original_child_live=True, pgid_inferred=False)
            closure = dict(profile='connect/original-firefox-closure/1', pid=4242, pgid=4242,
                           separate_from_rust_group=True, original_cleanup_seconds=5,
                           deadline_renewed=False, qualified=True, child_wait_returned=True,
                           owning_drop_disarmed_at_reap=True, exit_success=True, exit_code=0,
                           forced=False, group_absent=True, absence_observed_within_original_cutoff=True)
            entries = []
            for name, row in (('original-browser-owner.json', owner),
                              ('original-browser-closure.json', closure)):
                file = fixture / name
                file.write_text(json.dumps(row))
                entries.append(dict(name=name, bytes=file.stat().st_size, sha256=runner.digest(file)))
            receipt = dict(profile='connect/private-public-b-evidence-archive/1', complete=True,
                           stage='after-original-cleanup-attempts', closure_claim=False, files=entries)
            (fixture / 'capture.json').write_text(json.dumps(receipt))
            with patch.object(runner, 'group_drained', return_value=True) as drained:
                self.assertTrue(runner.firefox_group_joined(root))
                drained.assert_called_once_with(4242)
                (fixture / 'original-browser-closure.json').write_text(json.dumps(dict(closure, forced=True)))
                self.assertFalse(runner.firefox_group_joined(root))

    def test_selector_listing_has_exact_owned_child_receipt(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            fake = self.fake_test(root, 'libtest', """import subprocess, sys
assert sys.argv[1:] == ['--list', '--ignored']
subprocess.run([sys.executable, '-c', 'pass'], check=True)
print('actual::fully_qualified_case: test')
""")
            self.assertEqual(runner.list_cases(fake, root, root / 'list', ignored=True),
                             {'actual::fully_qualified_case'})
            receipt = json.loads((root / 'list/owner/owner.json').read_text())
            self.assertTrue(runner.group_drained(receipt['pid']))

    def test_seal_requires_the_archived_digest_and_a_distinct_private_copy(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            archive = root / 'archive'
            archive.write_bytes(b'complete exact binary')
            record = {'path': str(archive), 'sha256': runner.digest(archive)}
            sealed = runner.seal_binary(record, 'target', root)
            self.assertNotEqual(archive, sealed)
            self.assertEqual(sealed.read_bytes(), archive.read_bytes())
            self.assertEqual(sealed.stat().st_mode & 0o777, 0o500)
            archive.write_bytes(b'drift')
            with self.assertRaisesRegex(ValueError, 'compiler receipt digest'):
                runner.seal_binary(record, 'changed', root)
            self.assertFalse((root / 'changed').exists())

    def test_fixture_receipt_rejects_changed_vp8_payloads(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            manifest = {}
            for name in ('red.vp8', 'blue.vp8', 'green.vp8'):
                file = root / name
                file.write_bytes(name.encode())
                manifest[name] = {'sha256': runner.digest(file), 'bytes': file.stat().st_size}
            receipt = root / 'vp8-sha256.json'
            receipt.write_text(json.dumps(manifest))
            self.assertEqual(runner.check_fixture_inputs(root, receipt, Path(sys.executable))['vp8'], manifest)
            (root / 'green.vp8').write_bytes(b'changed')
            with self.assertRaisesRegex(ValueError, 'prior local verification receipt'):
                runner.check_fixture_inputs(root, receipt, Path(sys.executable))

    @staticmethod
    def fake_test(directory, name, body):
        file = directory / name
        file.write_text(f'#!{sys.executable}\n' + body)
        file.chmod(0o500)
        return file

    def test_pass_requires_group_join_and_archives_exact_log(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            fake = self.fake_test(root, 'libtest', '''import os, subprocess, sys
assert os.environ['RUST_MIN_STACK'] == '8388608'
assert sys.argv[1:] == ['--exact', '--test-threads=1', '--nocapture', 'proof::case', '--ignored']
subprocess.run([sys.executable, '-c', 'pass'], check=True)
print('test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out')
''')
            identity = {'source': 'test-source', 'binary_sha256': runner.digest(fake)}
            result = runner.run_case(fake, identity, 'proof::case', True,
                                     root / 'archive', root / 'scratch', 10, os.environ, root)
            self.assertTrue(result['passed'], (result, (root / 'archive/test.log').read_text()))
            self.assertTrue(result['outer_group_drained'])
            self.assertEqual(result['source'], identity['source'])
            self.assertEqual(result['archive_log_sha256'], runner.digest(root / 'archive/test.log'))

    def test_timeout_signals_only_original_owner_and_reaps_its_inherited_worker(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            fake = self.fake_test(root, 'libtest', '''import subprocess
subprocess.run(['/bin/sleep', '30'], check=True)
''')
            identity = {'source': 'test-source', 'binary_sha256': runner.digest(fake)}
            result = runner.run_case(fake, identity, 'proof::case', False,
                                     root / 'archive', root / 'scratch', 1, os.environ, root)
            self.assertFalse(result['passed'])
            self.assertTrue(result['timed_out'])
            self.assertTrue(result['custody']['original_supervisor_joined'])
            self.assertTrue(result['outer_group_drained'])
            self.assertTrue(result['custody']['forced'])


if __name__ == '__main__':
    unittest.main()
