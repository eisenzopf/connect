import importlib.util
from pathlib import Path
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location('unnamed', ROOT / 'scripts/list-unnamed-test-files.py')
unnamed = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(unnamed)


class NamedTestFiles(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        for name, text in {
            'sdk/tests/all.test.mjs': "import './part.test.mjs';\nawait import('./later.test.mjs');\n",
            'sdk/tests/part.test.mjs': '', 'sdk/tests/later.test.mjs': '',
            'sdk/tests/alone.test.mjs': '', 'sdk/tests/test_wire.py': '',
            'scripts/tests/test_gate.py': '', 'scripts/tests/helper.py': '',
            'crates/server/tests/moves.rs': '', 'crates/server/tests/calls.rs': '',
            'crates/store/tests/moves.rs': '',
        }.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        subprocess.run(['git', 'init', '-q'], cwd=self.root, check=True)
        subprocess.run(['git', 'add', '-A'], cwd=self.root, check=True)

    def compare(self, *rows):
        index = self.root / 'index.tsv'
        index.write_text(''.join(f'{log}\t0\t1\t{"0" * 64}\t2026-01-01T00:00:00Z\t{command}\n'
                                 for log, command in rows))
        return unnamed.compare(self.root, index)

    def test_only_files_that_a_command_runs_count_as_named(self):
        (self.root / 'node.log').write_text('ℹ tests 7\nℹ pass 7\n')
        (self.root / 'rust.log').write_text('running 3 tests\ntest result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 397 filtered out; finished in 1s\nrunning 1 test\n')
        (self.root / 'gate.log').write_text('Ran 5 tests in 0.1s\n')
        result = self.compare(
            ('node.log', 'node --test sdk/tests/all.test.mjs'),
            ('rust.log', 'cargo test -p server --test moves -- --exact moves::calls'),
            ('gate.log', "python3 -m unittest discover -s scripts/tests -p 'test_*.py'"),
            ('missing.log', 'python3 -B -m unittest -v test_wire'),
        )
        self.assertEqual(result['unnamed'], [
            'crates/server/tests/calls.rs', 'crates/store/tests/moves.rs', 'sdk/tests/alone.test.mjs'])
        self.assertEqual(result['files'], 9)
        self.assertEqual([c['tests_run'] for c in result['commands']], [7, 4, 5, None])
        self.assertEqual([c['tests_filtered_out'] for c in result['commands']], [0, 397, 0, None])

    def test_a_folder_pattern_names_each_file(self):
        result = self.compare(('node.log', 'node --test sdk/tests/*.test.mjs'))
        self.assertFalse([f for f in result['unnamed'] if f.endswith('.mjs')])

    def test_a_package_without_a_selection_runs_every_program(self):
        result = self.compare(('rust.log', 'cargo test --no-fail-fast -p server -- --test-threads=1'))
        self.assertNotIn('crates/server/tests/calls.rs', result['unnamed'])
        self.assertIn('crates/store/tests/moves.rs', result['unnamed'])
        result = self.compare(('rust.log', 'cargo test -p server --lib'))
        self.assertIn('crates/server/tests/calls.rs', result['unnamed'])

    def test_a_command_that_only_a_shell_understands_is_refused(self):
        for command in ('node --test $(ls sdk/tests/*.test.mjs | grep -v alone)', 'a && b'):
            with self.assertRaises(ValueError):
                self.compare(('node.log', command))


if __name__ == '__main__':
    unittest.main()
