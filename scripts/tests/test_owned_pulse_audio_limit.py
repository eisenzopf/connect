"""The time limit of scripts/video/owned_pulse_audio.py: 1200 seconds unless the caller names another."""
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / 'scripts/video/owned_pulse_audio.py'
# Stands in for the sound daemon: makes the socket its configuration names and waits to be ended.
FAKE = """#!/usr/bin/env python3
import re, signal, sys, time
if '--version' in sys.argv:
    print('pulseaudio 0 (stand-in)'); sys.exit(0)
config = next(a.split('=', 1)[1] for a in sys.argv if a.startswith('--file='))
text = open(config).read()
open(re.search(r'socket=(\\S+)', text).group(1), 'w').close()
open(re.search(r'auth-cookie=(\\S+)', text).group(1), 'w').close()
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
while True:
    time.sleep(.05)
"""


@unittest.skipUnless(sys.platform == 'linux', 'the wrapper runs on Linux only')
class Limit(unittest.TestCase):
    def run_wrapper(self, *arguments):
        local = ROOT / '.local'
        local.mkdir(exist_ok=True)
        work = Path(tempfile.mkdtemp(prefix='pulse-limit-', dir=local))
        self.addCleanup(shutil.rmtree, work, True)
        fake = work / 'bin' / 'pulseaudio'
        fake.parent.mkdir()
        fake.write_text(FAKE)
        fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
        environment = dict(os.environ, CONNECT_GATE6_OWNED_BROWSER_CONTAINER='1',
                           PATH=f"{fake.parent}{os.pathsep}{os.environ['PATH']}")
        done = subprocess.run([sys.executable, str(SCRIPT), '--output', str(work / 'audio'), *arguments],
                              env=environment, capture_output=True, text=True, timeout=60)
        summary = work / 'audio' / 'summary.json'
        return done, json.loads(summary.read_text()) if summary.is_file() else None

    def test_the_default_limit_is_1200_seconds_and_a_short_command_passes(self):
        done, summary = self.run_wrapper('--', sys.executable, '-c', 'pass')
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual((summary['command_limit_seconds'], summary['passed'], summary['command_exit_code']), (1200, True, 0))

    def test_a_named_limit_ends_a_command_that_runs_longer_and_the_run_does_not_pass(self):
        done, summary = self.run_wrapper('--limit-seconds', '1', '--', sys.executable, '-c', 'import time; time.sleep(30)')
        self.assertNotEqual(done.returncode, 0)
        self.assertIn('TimeoutExpired', done.stderr)
        self.assertEqual((summary['command_limit_seconds'], summary['passed']), (1, False))
        self.assertNotIn('command_exit_code', summary)

    def test_a_named_limit_lets_a_command_run_that_the_limit_covers(self):
        done, summary = self.run_wrapper('--limit-seconds', '20', '--', sys.executable, '-c', 'import time; time.sleep(2)')
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual((summary['command_limit_seconds'], summary['passed']), (20, True))

    def test_a_limit_outside_1_to_21600_is_refused_before_anything_starts(self):
        for value in ('0', '21601', '-5'):
            done, summary = self.run_wrapper(f'--limit-seconds={value}', '--', sys.executable, '-c', 'pass')
            self.assertNotEqual(done.returncode, 0, value)
            self.assertIsNone(summary, value)


if __name__ == '__main__':
    unittest.main()
