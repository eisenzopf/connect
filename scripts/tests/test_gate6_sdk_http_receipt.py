"""The pure checks of scripts/check-gate6-sdk-http.py (the receipt of the four SDK-HTTP programs)."""
import importlib.util
import pathlib
import re
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('check_gate6_sdk_http', ROOT / 'scripts/check-gate6-sdk-http.py')
tool = importlib.util.module_from_spec(spec)
spec.loader.exec_module(tool)

# Two logs of the guest's rehearsal of 2 January 2027 (sdk-reh9), whole and as the tool wrote them. With --nocapture
# the test's own output follows the header and "ok" stands alone; only a test that prints nothing has both on one line.
GOOD = (ROOT / 'scripts/fixtures/gate6-sdk-http-log-output.txt').read_text()
NAME = 'sdk_http_browser::files::browser_sdk_files_functions_match_http'
QUIET = (ROOT / 'scripts/fixtures/gate6-sdk-http-log-quiet.txt').read_text()
QUIET_NAME = 'sdk_http_browser::event_pages::browser_sdk_files_use_nothing_that_only_node_has'
COMMIT, TREE = 'a' * 40, 'b' * 40


class Receipt(unittest.TestCase):
    def test_a_planted_fault_switch_is_seen_in_the_environment_and_in_a_log(self):
        self.assertEqual(tool.planted({'PATH': '/bin', 'CONNECT_GATE6_NODE': 'node'}), [])
        for name in ('CONNECT_GATE6_NODE_PLANT_FAULT', 'CONNECT_SDK_HTTP_PLANT', 'CONNECT_SDK_HTTP_PLANT_ON',
                     'CONNECT_GATE6_PYTHON_APPLICATION_PLANT'):
            self.assertEqual(tool.planted({name: ''}), [name])
            self.assertIn('planted-fault switch', tool.test_problem(NAME, GOOD + f'{name} knows one fault\n'))
        self.assertIn('PLANTED FAULT', tool.test_problem(NAME, 'PLANTED FAULT "x" in y\n' + GOOD))
        # Every switch the four programs read is of this form.
        sources = [ROOT / 'crates/connect-server/tests/gate6_sdk_http_node.rs',
                   ROOT / 'crates/connect-server/tests/support/sdk_http_python.rs',
                   ROOT / 'crates/connect-server/tests/support/sdk_http_browser/mod.rs']
        read = {name for source in sources for name in re.findall(r'"(CONNECT_[A-Z0-9_]+)"', source.read_text())}
        switches = {name for name in read if 'PLANT' in name}
        self.assertEqual(switches, {'CONNECT_GATE6_NODE_PLANT_FAULT', 'CONNECT_SDK_HTTP_PLANT', 'CONNECT_SDK_HTTP_PLANT_ON',
                                    'CONNECT_GATE6_PYTHON_APPLICATION_PLANT'})
        self.assertEqual(tool.planted(dict.fromkeys(switches, '1')), sorted(switches))

    def test_one_tests_log_counts_only_with_its_own_header_one_ok_and_one_passed(self):
        header = f'test {NAME} ... Initialized'
        self.assertEqual(GOOD.count(header), 1)
        self.assertEqual(GOOD.count('\nok\n'), 1)
        self.assertIn(f'\ntest {QUIET_NAME} ... ok\n', QUIET)
        self.assertIsNone(tool.test_problem(NAME, GOOD))
        self.assertIsNone(tool.test_problem(QUIET_NAME, QUIET))
        bare = NAME.rsplit('::', 1)[-1]
        refused = {
            'another name': (NAME, QUIET),
            'not the full name': (NAME, GOOD.replace(f'test {NAME}', f'test {bare}')),
            'no ok': (NAME, GOOD.replace('\nok\n', '\n')),
            'no ok on the header': (QUIET_NAME, QUIET.replace('... ok', '...')),
            'FAILED instead of ok': (NAME, GOOD.replace('\nok\n', '\nFAILED\n')),
            'FAILED on the header': (QUIET_NAME, QUIET.replace('... ok', '... FAILED')),
            'FAILED beside ok': (NAME, GOOD.replace('\nok\n', '\nok\nFAILED\n')),
            'two ok lines': (NAME, GOOD.replace('\nok\n', '\nok\nok\n')),
            'ok on the header and alone': (QUIET_NAME, QUIET.replace('... ok\n', '... ok\nok\n')),
            'ok before the header': (NAME, 'ok\n' + GOOD.replace('\nok\n', '\n')),
            'ok after the result': (NAME, GOOD.replace('\nok\n', '\n') + 'ok\n'),
            'ok only inside a line': (NAME, GOOD.replace('\nok\n', '\nall ok\n')),
            'a doubled header': (NAME, GOOD.replace(header, f'test {NAME} ... \n{header}')),
            'another test beside it': (NAME, GOOD.replace('\nok\n', '\nok\ntest other ... ok\n')),
            'two runs in one log': (NAME, GOOD + GOOD),
            'a failing line behind the result': (NAME, GOOD + f'test {NAME} ... FAILED\n'),
            '--exact met nothing': (NAME, GOOD.replace('1 passed', '0 passed')),
            'ignored': (NAME, GOOD.replace('0 ignored', '1 ignored')),
            'a failed result': (NAME, GOOD.replace('test result: ok. 1 passed; 0 failed', 'test result: FAILED. 0 passed; 1 failed')),
            'a planted fault': (NAME, GOOD.replace('\nok\n', '\nPLANTED FAULT "x"\nok\n')),
            'a planted-fault switch': (NAME, GOOD.replace('\nok\n', '\nCONNECT_SDK_HTTP_PLANT=x\nok\n')),
            'nothing': (NAME, ''),
        }
        for what, (name, text) in refused.items():
            with self.subTest(what):
                self.assertIsNotNone(tool.test_problem(name, text))

    def test_the_final_check_accepts_what_the_receipt_writes_for_every_test(self):
        import sys
        sys.path.insert(0, str(ROOT / 'scripts'))
        from lib import named_evidence
        names = tool.committed((ROOT / tool.REQUIRED).read_text(), (ROOT / tool.EXCEPTIONS).read_text())
        report = {'programs': dict.fromkeys(tool.PROGRAMS, 'c' * 64),
                  'packages': {'npm_archive_sha256': 'd' * 64, 'python_wheel_sha256': 'e' * 64}}
        for program, tests in names.items():
            entries = [(name, {'lane': 'lane', 'log_sha256': 'f' * 64}, GOOD.replace(NAME, name)) for name in tests]
            for name, _, text in entries:
                self.assertIsNone(tool.test_problem(name, text))
            written = tool.receipt(program, 'sdk-011', COMMIT, TREE, report, '0' * 64, '156.0.8078.4', entries)
            for name in tests:
                self.assertIsNone(named_evidence.dedicated_log_shows(written, name, COMMIT, TREE), name)
                # It is the receipt's own line that counts: the tool's log alone does not show it.
                self.assertIn('passing line', named_evidence.dedicated_log_shows(
                    written.replace(f'\nok {name}\n', '\n'), name, COMMIT, TREE))
            self.assertIn('passing line', named_evidence.dedicated_log_shows(written, 'never_ran', COMMIT, TREE))
            self.assertIn('commit and tree', named_evidence.dedicated_log_shows(written, tests[0], TREE[:-1] + 'c', TREE))

    def test_a_browser_test_shows_both_transports_and_one_chrome(self):
        self.assertIsNone(tool.browser_problem(GOOD))
        self.assertEqual(tool.chrome_version(GOOD), ['156.0.8078.4'])
        only = '\n'.join(line for line in GOOD.splitlines() if 'wss-webrtc' not in line)
        self.assertIn('wss-webrtc', tool.browser_problem(only))
        self.assertIn('webtransport and wss-webrtc', tool.browser_problem('test x ... ok\n'))
        self.assertIn('more than one', tool.browser_problem(GOOD.replace('wss-webrtc chrome 156', 'wss-webrtc chrome 159')))
        self.assertIn('unknown transport', tool.browser_problem(GOOD + 'SDK-HTTP-BROWSER x quic chrome 156.0.8078.4 ok\n'))

    def test_the_sound_wrapper_must_show_the_committed_limit(self):
        self.assertIsNone(tool.sound_problem({'command_limit_seconds': 10800, 'passed': True}))
        self.assertIn('limit', tool.sound_problem({'command_limit_seconds': 21600, 'passed': True}))
        self.assertIn('limit', tool.sound_problem({'passed': True}))
        self.assertIn('passed', tool.sound_problem({'command_limit_seconds': 10800, 'passed': False}))
        script = (ROOT / 'scripts/gate6-sdk-step-19.sh').read_text()
        self.assertEqual(re.findall(r'(?m)^LIMIT_SECONDS=(\d+)$', script), [str(tool.LIMIT_SECONDS)])
        self.assertIn('--limit-seconds "$LIMIT_SECONDS"', script)
        # The run's only network is one this script makes as internal, checks, and removes again; no other
        # network option and no published port can stand in the script.
        code = '\n'.join(line for line in script.splitlines() if not line.lstrip().startswith('#'))
        self.assertEqual(re.findall(r'--network\b[ =]*(\S*)', code), ['"$NETWORK"', '"$NETWORK"'])
        self.assertEqual(re.findall(r'(?m)^docker network create (.*)$', code), ['--internal "$NETWORK" > /dev/null'])
        self.assertIn("trap 'docker network rm \"$NETWORK\" > /dev/null 2>&1 || true' EXIT", code)
        self.assertIn("""test "$(docker network inspect --format '{{.Internal}}' "$NETWORK")" = true || {""", code)
        # Proved in the run: a connection to an outside address from this network must fail, else the run stops.
        probe = code.index("""'import socket; socket.create_connection(("1.1.1.1", 443), timeout=5)' > /dev/null 2>&1; then""")
        self.assertIn('echo "FAIL: the network $NETWORK reaches an outside address"; exit 1', code)
        order = [code.index('docker network create'), code.index("trap 'docker network rm"), code.index('docker network inspect'),
                 probe, code.index('scripts/video/owned_pulse_audio.py')]
        self.assertEqual(order, sorted(order))
        self.assertEqual(code.count('docker run'), 2)  # the proof and the run
        self.assertIn('set -eu', code)
        for forbidden in ('--publish', '--expose', '--network host', '--net=', '--net ', '--add-host', '--dns', '--link'):
            self.assertNotIn(forbidden, code)
        # The image's own Playwright, under the same path as the committed matrix rehearsal uses inside the image.
        module = '/opt/connect-browser-tools/node_modules/playwright/index.mjs'
        self.assertIn(f'PLAYWRIGHT_MODULE={module}\n', script)
        self.assertIn('--env CONNECT_PLAYWRIGHT_MODULE="$PLAYWRIGHT_MODULE"', script)
        self.assertIn(f'playwright = "{module}"', (ROOT / 'scripts/rehearse-gate6-browser-matrix.py').read_text())
        commands = (ROOT / 'scripts/fixtures/confirming-run-commands.txt').read_text().splitlines()
        step = commands.index('sh scripts/gate6-sdk-step-19.sh sdk-011')
        last, = [n for n, line in enumerate(commands) if line.startswith('python3 scripts/run-named-evidence.py --place guest')]
        self.assertLess(step, last)
        self.assertIn("--before-final 'python3 scripts/check-gate6-sdk-http.py --sdk-results .local/gate-6/sdk-011'", commands[last])
        self.assertIn('--limit-seconds 10800', '\n'.join(commands))

    def test_the_committed_names_are_the_tests_in_the_sources_and_in_the_tools_table(self):
        required = (ROOT / tool.REQUIRED).read_text()
        exceptions = (ROOT / tool.EXCEPTIONS).read_text()
        names = tool.committed(required, exceptions)
        self.assertEqual({program: len(found) for program, found in names.items()}, tool.PROGRAMS)
        self.assertEqual(sum(tool.PROGRAMS.values()), 76)
        import sys
        sys.path[:0] = [str(ROOT / 'scripts/lib'), str(ROOT / 'sdk/tests')]
        import sdk_parity as parity
        table = {program: set() for program in tool.PROGRAMS}
        for lane, function in parity.functions():
            if parity.TESTS[lane].binary in table:
                table[parity.TESTS[lane].binary].add(function)
        for program, found in names.items():
            self.assertEqual({name.rsplit('::', 1)[-1] for name in found}, table[program], program)
        self.assertTrue(tool.NO_CHROME <= set(names['gate6_sdk_http_browser']))
        # One name less, one name twice, or a line that is not ignored-by-design with this receipt's log: refused.
        line = next(l for l in exceptions.splitlines() if '\tgate6_sdk_http_node\t' in l)
        for changed in (exceptions.replace(line + '\n', ''), exceptions + line + '\n',
                        exceptions.replace(line, line.replace('ignored-by-design', 'ignored-not-evidence')),
                        exceptions.replace(line, line.replace('sdk-http/gate6_sdk_http_node.log', 'elsewhere.log'))):
            with self.assertRaises(tool.Refused):
                tool.committed(required, changed)

    def test_the_run_must_hold_every_committed_name_once_and_nothing_else(self):
        names = {program: [] for program in tool.PROGRAMS} | {'gate6_sdk_http_rust': ['a::rust_sdk_x', 'rust_sdk_y']}
        binaries = {'http-rust-x': 'gate6_sdk_http_rust', 'http-rust-y': 'gate6_sdk_http_rust', 'other': 'gate6_canonical_runtime'}
        x, y = ({'lane': 'http-rust-x', 'function': 'rust_sdk_x'}, {'lane': 'http-rust-y', 'function': 'rust_sdk_y'})
        other = {'lane': 'other', 'function': 'rust_sdk_z'}
        self.assertEqual(tool.select([x, y, other], binaries, names)['gate6_sdk_http_rust'], {'a::rust_sdk_x': x, 'rust_sdk_y': y})
        for tests in ([x], [x, y, y], [x, y, {'lane': 'http-rust-x', 'function': 'rust_sdk_unknown'}]):
            with self.assertRaises(tool.Refused):
                tool.select(tests, binaries, names)

    def test_installed_files_are_compared_one_by_one(self):
        with tempfile.TemporaryDirectory() as folder:
            here, there = pathlib.Path(folder, 'here'), pathlib.Path(folder, 'there')
            for base in (here, there):
                (base / 'sub').mkdir(parents=True)
                (base / 'sub/a.js').write_text('a')
                (base / 'b.js').write_text('b')
            (there / '__pycache__').mkdir()
            (there / '__pycache__/x.pyc').write_text('x')
            self.assertEqual(tool.same_files(there, here), [])
            (there / 'b.js').write_text('B')
            (there / 'c.js').write_text('c')
            (here / 'sub/d.js').write_text('d')
            self.assertEqual(tool.same_files(there, here), ['only installed: c.js', 'not installed: sub/d.js', 'differs: b.js'])

    def test_an_installed_package_inside_the_checkout_is_compared_with_the_tracked_files(self):
        # As in the real run: the installation lies under .local of the checkout, where git tracks nothing.
        import subprocess
        with tempfile.TemporaryDirectory() as folder:
            root = pathlib.Path(folder)
            source = root / 'sdk/python/connect_sdk'
            installed = root / '.local/gate-6/run/python-run/venv/lib/python3.12/site-packages/connect_sdk'
            for base in (source, installed):
                (base / 'sub').mkdir(parents=True)
                (base / 'client.py').write_text('client')
                (base / 'sub/types.py').write_text('types')
            (root / '.gitignore').write_text('.local/\n')
            git = ['git', '-c', 'user.name=t', '-c', 'user.email=t@example.invalid']
            subprocess.run([*git, 'init', '-q'], cwd=root, check=True)
            subprocess.run([*git, 'add', '-A'], cwd=root, check=True)
            subprocess.run([*git, 'commit', '-qm', 'x'], cwd=root, check=True)
            self.assertEqual(tool.tracked_under(root, source), {'client.py', 'sub/types.py'})
            self.assertIsNone(tool.package_problem(root, 'Python package', installed, source))
            (source / 'scratch.txt').write_text('untracked beside the sources')  # not demanded of the installation
            (installed / '__pycache__').mkdir()
            (installed / '__pycache__/client.pyc').write_text('compiled')
            self.assertIsNone(tool.package_problem(root, 'Python package', installed, source))
            (installed / 'extra.py').write_text('planted')
            self.assertIn('only installed: extra.py', tool.package_problem(root, 'Python package', installed, source))
            (installed / 'extra.py').unlink()
            (installed / 'sub/types.py').write_text('changed')
            self.assertIn('differs: sub/types.py', tool.package_problem(root, 'Python package', installed, source))
            (installed / 'sub/types.py').write_text('types')
            (installed / 'client.py').unlink()
            self.assertIn('not installed: client.py', tool.package_problem(root, 'Python package', installed, source))
            (installed / 'client.py').write_text('client')
            self.assertIsNone(tool.package_problem(root, 'Python package', installed, source))
            self.assertIn('holds no tracked file', tool.package_problem(root, 'x', installed, root / '.local/gate-6'))

    def test_the_listing_of_a_program_is_read_by_full_name(self):
        self.assertEqual(tool.listed('b::t2: test\na::t1: test\nbench: benchmark\n\n2 tests, 0 benchmarks\n'), ['a::t1', 'b::t2'])

    def test_the_chrome_wrapper_is_the_reviewed_file(self):
        wrapper = ROOT / tool.WRAPPER
        self.assertEqual(tool.digest(wrapper), '74949129bd5064ad595d82210bb9e3250c8313340f6a7b2113ec1e426174c845')
        self.assertTrue(wrapper.stat().st_mode & 0o111)


if __name__ == '__main__':
    unittest.main()
