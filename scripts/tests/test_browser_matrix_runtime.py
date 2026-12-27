"""Browser pins share the approved platform contract; preserve original failures."""
import copy
import contextlib
import io
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'scripts'))
from lib.matrix_browser_capture import BROWSER_CAPTURE_PATH, BrowserCapture

RUNNER = runpy.run_path(str(ROOT / 'scripts/rehearse-gate6-browser-matrix.py'))
runtime_spec = RUNNER['runtime_spec']
read_observation = RUNNER['read_browser_observation']
local_linux_browser_command = RUNNER['local_linux_browser_command']


class BrowserMatrixRuntime(unittest.TestCase):
    def test_created_mac_browser_scratch_matches_normal_fixture_private_root(self):
        from lib.transport_fixture import owned_path
        with tempfile.TemporaryDirectory() as tmp:
            workspace = RUNNER['create_mac_browser_scratch'](Path(tmp))
            runtime = workspace / '.local'
            self.assertTrue(workspace.name.startswith('g6058-browser-'))
            self.assertEqual(workspace.stat().st_mode & 0o777, 0o700)
            self.assertEqual(owned_path(ROOT, runtime / 'seed', private_root=runtime),
                             runtime / 'seed')

    def test_remote_or_linux_browser_refuses_alternate_mac_scratch_before_output(self):
        for system, machine, network in (
            ('Darwin', 'arm64', 'remote-profile-fixture'),
            ('Linux', 'aarch64', 'local'),
        ):
            with self.subTest(system=system, network=network), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / 'original-output'
                with patch('platform.system', return_value=system), \
                        patch('platform.machine', return_value=machine), \
                        patch.object(sys, 'argv', ['browser', '--stage', 'quality', '--network', network,
                            '--transport', 'chrome-wss-webrtc', '--signing', 'EdDSA',
                            '--output', str(output), '--mac-local-scratch-parent', str(Path(tmp))]), \
                        contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as refused:
                        RUNNER['main']()
                self.assertEqual(refused.exception.code, 2)
                self.assertFalse(output.exists())

    def test_remote_firefox_witness_uses_the_guest_capture_layout(self):
        with tempfile.TemporaryDirectory() as directory:
            browser_output = Path(directory) / 'private/browser'
            browser_output.mkdir(parents=True)
            capture = BrowserCapture(browser_output / BROWSER_CAPTURE_PATH.parent,
                interface='fixture', server_ip='192.0.2.1', native=4433, wss=4443,
                media_start=40000, transport='firefox-wss-webrtc', env={})
            def announce_ready(*args, stderr, **kwargs):
                stderr.write(b'listening on fixture\n')
                stderr.flush()
            with patch('lib.matrix_browser_capture.digest', return_value='fixture-binary'), \
                    patch('lib.matrix_browser_capture.subprocess.Popen', side_effect=announce_ready) as spawn:
                capture.start()
            self.addCleanup(capture.stream.close)
            self.assertEqual(capture.path, browser_output / RUNNER['BROWSER_CAPTURE_PATH'])
            argv = spawn.call_args.args[0]
            self.assertEqual(Path(argv[argv.index('-w') + 1]), capture.path)
            self.assertEqual(capture.path.relative_to(browser_output), Path('packet-capture/browser.pcap'))

    def test_approved_mac_chrome157_and_linux_chrome156_use_client_platform_pins(self):
        contract = json.loads((ROOT / 'contracts/gate6-transport-matrix.json').read_text())
        for linux, platform, product, expected in [
            (False, 'macos-arm64', 'Google Chrome', '159.0.8154.113'),
            (True, 'ubuntu24-arm64', 'Google Chrome for Testing', '156.0.8078.4'),
        ]:
            for transport in ['chrome-webtransport', 'chrome-wss-webrtc']:
                with self.subTest(platform=platform, transport=transport):
                    args = SimpleNamespace(transport=transport, chrome=Path('/exact/pinned/chrome'), firefox=None)
                    spec = runtime_spec(args, linux)
                    self.assertEqual(contract['expected_browsers_by_client_platform'][platform]['chrome'], expected)
                    self.assertEqual(spec['expectedBrowserVersion'], product + ' ' + expected)
                    self.assertEqual(spec['browserBinary'], '/exact/pinned/chrome')
        for linux in [False, True]:
            spec = runtime_spec(SimpleNamespace(transport='firefox-wss-webrtc', chrome=None,
                                               firefox=Path('/exact/pinned/firefox')), linux)
            self.assertEqual(spec['expectedBrowserVersion'], 'Mozilla Firefox 158.0.1')
            self.assertEqual(spec['browserBinary'], '/exact/pinned/firefox')

    def test_runtime_uses_the_actual_contract_table_instead_of_a_second_literal(self):
        contract = copy.deepcopy(json.loads((ROOT / 'contracts/gate6-transport-matrix.json').read_text()))
        contract['expected_browsers_by_client_platform']['macos-arm64']['chrome'] = '157.0.8103.40'
        contract['expected_browsers_by_client_platform']['ubuntu24-arm64']['chrome'] = '156.0.8078.5'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'contracts').mkdir()
            (root / 'contracts/gate6-transport-matrix.json').write_text(json.dumps(contract))
            args = SimpleNamespace(transport='chrome-webtransport', chrome=None, firefox=None)
            with patch.dict(runtime_spec.__globals__, ROOT=root):
                self.assertEqual(runtime_spec(args, False)['expectedBrowserVersion'], 'Google Chrome 157.0.8103.40')
                self.assertEqual(runtime_spec(args, True)['expectedBrowserVersion'], 'Google Chrome for Testing 156.0.8078.5')

    def test_local_linux_pulse_output_is_inside_the_same_nested_checkout_as_the_browser(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / 'workspace/.local/candidate/source'
            output = root / '.local/run/private/browser'
            output.mkdir(parents=True)
            for network in [None, 'private-test-network']:
                with self.subTest(network=network):
                    command = local_linux_browser_command(root, output, output / 'input.json',
                        output / 'container.cid', 'test-image', network, '192.0.2.1')
                    alias = root / '.local/matrix-browser'
                    self.assertTrue(alias.is_dir())
                    self.assertIn(f'type=bind,source={output},target={alias}', command)
                    self.assertEqual(Path(command[command.index('--output') + 1]), alias / 'audio')
                    self.assertEqual(command[command.index('--network') + 1], network or 'host')
                    if network is None:
                        self.assertNotIn('--ip', command)
                    else:
                        self.assertEqual(command[command.index('--ip') + 1], '192.0.2.1')

    def test_missing_observation_preserves_original_nonzero_exit_and_private_error(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            log = output / 'browser.log'
            message = 'AssertionError: actual Chrome157 differs from original expected Chrome156'
            log.write_text(message)
            command = ['node', 'browser_matrix_admission.mjs', 'original-input.json']
            with self.assertRaises(subprocess.CalledProcessError) as caught:
                read_observation(output, 1, command, log)
            self.assertEqual(caught.exception.returncode, 1)
            self.assertEqual(caught.exception.cmd, command)
            self.assertTrue(any(message in note for note in caught.exception.__notes__))
            self.assertFalse((output / 'browser-observation.json').exists())

    def test_successful_owner_without_observation_still_fails_and_existing_failure_is_retained(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            with self.assertRaises(FileNotFoundError):
                read_observation(output, 0, ['original'], output / 'browser.log')
            observed = {'passed': False, 'failure': {'name': 'AssertionError', 'stage': 'actual-browser'}}
            (output / 'browser-observation.json').write_text(json.dumps(observed))
            self.assertEqual(read_observation(output, 1, ['original'], output / 'browser.log'), observed)

    def test_missing_or_large_private_log_never_masks_exit_or_loads_an_unbounded_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            log = output / 'guest-job.log'
            for exists in [False, True]:
                with self.subTest(exists=exists):
                    if exists:
                        log.write_text('excluded-prefix' + 'x' * 20000 + 'original-terminal-error')
                    with self.assertRaises(subprocess.CalledProcessError) as caught:
                        read_observation(output, -6, ['original-guest-browser'], log)
                    self.assertEqual(caught.exception.returncode, -6)
                    notes = '\n'.join(caught.exception.__notes__)
                    if exists:
                        self.assertIn('original-terminal-error', notes)
                        self.assertNotIn('excluded-prefix', notes)
                        self.assertLessEqual(len(notes), 8250)
                    else:
                        self.assertIn('Original browser log unavailable: FileNotFoundError', notes)


if __name__ == '__main__':
    unittest.main()
