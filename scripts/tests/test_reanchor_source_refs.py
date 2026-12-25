"""Reviewed references follow an unchanged line and stop at an edited one."""
import importlib.util
from pathlib import Path
import unittest
from unittest import mock

SOURCE = Path(__file__).resolve().parents[1] / 'reanchor-source-refs.py'
SPEC = importlib.util.spec_from_file_location('reanchor_source_refs', SOURCE)
TOOL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(TOOL)

# Two lines added after line 10, line 20 edited, lines 30 and 31 removed.
HUNKS = [(10, 0, 11, 2), (20, 1, 22, 1), (30, 2, 31, 0)]


class Reanchor(unittest.TestCase):
    def setUp(self):
        patch = mock.patch.object(TOOL, 'hunks', lambda base, path: HUNKS)
        patch.start()
        self.addCleanup(patch.stop)

    def test_only_unchanged_lines_move(self):
        expected = {1: 1, 10: 10, 11: 13, 19: 21, 20: None, 21: 23, 30: None, 31: None, 32: 32}
        self.assertEqual({line: TOOL.moved('base', 'a', line) for line in expected}, expected)

    def test_every_written_form_moves_and_an_edited_line_is_reported(self):
        text = ('CRATES = \'crates/\'\nSERVICE = CRATES + \'service/\'\n'
                'crates/a/b.rs:11 crates/a/b.rs#L12 {"path": "crates/a/b.rs", "line": 13}\n'
                "SERVICE+'lib.rs:14'\ncrates/a/b.rs:20\n")
        moved, count, lost = TOOL.rewrite('base', text)
        self.assertEqual(moved, text.replace(':11', ':13').replace('#L12', '#L14')
                         .replace('"line": 13', '"line": 15').replace(':14\'', ':16\''))
        self.assertEqual((count, lost), (4, [('crates/a/b.rs', 20, 5)]))


if __name__ == '__main__':
    unittest.main()
