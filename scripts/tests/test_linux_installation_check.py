"""The installation check may move aside only what its own recorded run left."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    'check_linux_installation', ROOT / 'scripts/check-linux-installation.py')
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)


class ArchivePrevious(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.host = [self.root / 'opt/connect', self.root / 'etc/connect']
        for path in self.host:
            path.mkdir(parents=True)
            (path / 'content').write_text(path.parent.name)
        self.run_directory = self.root / 'gate6-installation'
        self.owned = self.run_directory / 'private/started.json'
        self.owned.parent.mkdir(parents=True)

    def record(self, paths):
        self.owned.write_text(json.dumps({'host_paths': [str(path) for path in paths]}))

    def archive(self, state='inactive'):
        return CHECK.archive_previous(self.run_directory, self.owned, self.host, 'stamp', state)

    def assert_refused(self, reason, **options):
        with self.assertRaisesRegex(ValueError, reason):
            self.archive(**options)
        self.assertEqual(CHECK.present(self.host), self.host)
        self.assertEqual(CHECK.archived_runs(self.run_directory), [])

    def test_a_recorded_run_moves_as_a_whole(self):
        self.record(self.host)
        archive = self.archive()
        self.assertEqual(CHECK.present([*self.host, self.run_directory]), [])
        for path in self.host:
            moved = archive / 'host' / path.relative_to('/') / 'content'
            self.assertEqual(moved.read_text(), path.parent.name)
        self.assertTrue((archive / 'run/private/started.json').is_file())

    def test_an_installation_without_a_record_stays(self):
        self.assert_refused('No recorded run')

    def test_a_record_for_other_paths_moves_nothing(self):
        self.record(self.host[:1])
        self.assert_refused('other paths')

    def test_a_service_that_is_not_stopped_keeps_its_files(self):
        self.record(self.host)
        for state in ('active', 'activating', 'deactivating', 'reloading', ''):
            self.assert_refused('Stop connect.service', state=state)
        self.archive(state='failed')

    def test_a_named_pipe_moves_and_another_filesystem_is_refused(self):
        self.record(self.host)
        os.mkfifo(self.host[0] / 'media-intent-v1')
        original = Path.lstat

        def elsewhere(path):
            real = original(path)
            return mock.Mock(st_dev=real.st_dev + 1) if path == self.host[1] else real

        with mock.patch.object(Path, 'lstat', elsewhere):
            self.assert_refused('another filesystem')
        archive = self.archive()
        moved = archive / 'host' / self.host[0].relative_to('/') / 'media-intent-v1'
        self.assertTrue(moved.is_fifo())

    def test_the_next_report_names_archived_runs_and_their_result(self):
        self.record(self.host)
        evidence = self.run_directory / 'evidence'
        evidence.mkdir()
        (evidence / 'installation.json').write_text(json.dumps({'passed': False}))
        self.archive()
        (self.root / 'gate6-installation-unfinished').mkdir()
        self.assertEqual(CHECK.archived_runs(self.run_directory), [
            {'folder': 'gate6-installation-stamp', 'passed': False},
            {'folder': 'gate6-installation-unfinished', 'passed': None}])
        self.assertTrue(CHECK.user_exists('root'))
        self.assertFalse(CHECK.user_exists('no-such-connect-user'))


if __name__ == '__main__':
    unittest.main()
