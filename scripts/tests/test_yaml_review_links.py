import json
from pathlib import Path
import runpy
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
review = runpy.run_path(str(SCRIPTS / 'check-yaml-review-links.py'))


class ReviewLinks(unittest.TestCase):
    def setUp(self):
        self.chart = (SCRIPTS.parent / 'orchestration/connect.yaml').read_text()
        self.expected = json.loads(review['BINDINGS'].read_text())
        self.docs = {p: json.loads((review['DOC'] / p).read_text()) for p in review['FILES']}
        self.audit = self.docs['connect-runtime-contract-audit.json']['transactions']
        self.retired = runpy.run_path(str(SCRIPTS / 'check-contract-master.py'))['retired_rules']()

    def check(self):
        review['validate'](self.chart, self.expected, self.docs, self.retired)

    def test_current(self):
        self.check()

    def test_swapping_two_valid_anchors_fails(self):
        def rule(flow):
            links = self.audit[flow]['refs']
            return links, next(i for i, ref in enumerate(links) if ref.startswith('orchestration/'))
        a, i = rule('offer')
        b, j = rule('handoff')
        a[i], b[j] = b[j], a[i]
        with self.assertRaisesRegex(ValueError, 'changed YAML targets'):
            self.check()

    def test_line_inside_a_valid_rule_cannot_replace_an_id(self):
        self.audit['control']['refs'].append('orchestration/connect.yaml:5568')
        with self.assertRaisesRegex(ValueError, 'must link'):
            self.check()

    def test_historical_rule_cannot_be_promoted_by_a_changed_binding(self):
        self.retired.add('ORCH-REPLACE/request-publish')
        with self.assertRaisesRegex(ValueError, 'historical'):
            self.check()

    def test_lost_journal_owner_is_detected(self):
        del self.docs['connect-journal-checkpoints.json']['flows']['invite']
        with self.assertRaisesRegex(ValueError, 'invite'):
            self.check()
