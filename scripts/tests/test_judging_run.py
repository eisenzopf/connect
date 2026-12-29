import io
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
from lib.judging_run import refuse_recording  # noqa: E402

SWITCH = 'CONNECT_TEST_RECORDS_SILENCE'


class RefusalTests(unittest.TestCase):
    def test_a_set_switch_stops_whatever_its_value(self):
        for value in ('1', '0', ''):
            with self.assertRaises(SystemExit) as stopped:
                refuse_recording({SWITCH: value}, io.StringIO())
            self.assertIn(SWITCH + ' is set', str(stopped.exception))

    def test_an_unset_switch_is_printed(self):
        stream = io.StringIO()
        refuse_recording({}, stream)
        self.assertEqual(stream.getvalue(), SWITCH + ' is unset\n')

    def run_script(self, arguments, switch):
        environment = {key: value for key, value in os.environ.items() if key != SWITCH}
        if switch:
            environment[SWITCH] = '1'
        return subprocess.run([sys.executable, *arguments], cwd=ROOT, env=environment,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    def test_each_judging_runner_stops_before_it_does_anything(self):
        runners = (['scripts/run-gate6-transport-matrix.py'],
                   ['scripts/verify-gate6-final-system-components.py'],
                   ['scripts/run-named-evidence.py'],
                   ['scripts/check-named-evidence-ran.py', '--final', '--results', '/nonexistent'])
        for arguments in runners:
            with self.subTest(arguments[0]):
                refused = self.run_script(arguments, True)
                self.assertNotEqual(refused.returncode, 0)
                self.assertIn(SWITCH + ' is set', refused.stderr)
                self.assertNotIn('usage:', refused.stderr)
                started = self.run_script(arguments, False)
                self.assertIn(SWITCH + ' is unset', started.stderr)
                self.assertNotIn(SWITCH + ' is set', started.stderr)


if __name__ == '__main__':
    unittest.main()
