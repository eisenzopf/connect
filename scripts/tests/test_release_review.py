import json
from pathlib import Path
import runpy
import unittest

review = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-release-review.py'))


class CandidateReview(unittest.TestCase):
    def setUp(self):
        self.snapshot = json.loads(review['SOURCE'].read_text())
        self.rows = [row for row in review['read']('connect-top-down-validation.csv')
                     if row['status'] in review['UNRESOLVED']]

    def test_no_duplicate_or_removed_item(self):
        items = self.snapshot['items']
        items[-1] = items[0]
        with self.assertRaisesRegex(ValueError, 'inventory'):
            review['assess'](self.snapshot, self.rows)

    def test_no_substitute_transaction(self):
        self.snapshot['items'][0]['original'] = self.snapshot['items'][1]['original']
        with self.assertRaisesRegex(ValueError, 'mismatched'):
            review['assess'](self.snapshot, self.rows)

    def test_no_substitute_line(self):
        from unittest.mock import patch
        with patch.dict(review['assess'].__globals__, lines_at_revision=lambda path: [b'unrelated']):
            with self.assertRaisesRegex(ValueError, 'reference'):
                review['assess'](self.snapshot, self.rows, verify=True)

    def test_no_silent_closure(self):
        self.snapshot['items'][0]['status'] = 'Passed'
        with self.assertRaisesRegex(ValueError, 'mismatched'):
            review['assess'](self.snapshot, self.rows)
