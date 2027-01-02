"""Negative checks for the Gate 6 review page, with no product execution."""
from copy import deepcopy
from pathlib import Path
import re
import runpy
import unittest

REVIEW = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-gate6-linux-coverage.py'))


class Gate6Coverage(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs = REVIEW["load"]()

    def test_review_is_current_and_internal_links_resolve(self):
        html = REVIEW["render"](*self.inputs)
        self.assertTrue(REVIEW["OUTPUT"].read_text() == html, "Regenerate Gate 6 coverage")
        ids = re.findall(r' id="([^"]+)"', html)
        self.assertEqual(len(ids), len(set(ids)))
        self.assertFalse(set(re.findall(r'href="#([^"]+)"', html)) - set(ids))
        for path in set(re.findall(r'href="([^"#]+)', html)):
            self.assertTrue((REVIEW["OUTPUT"].parent / path).is_file(), path)

    def test_all_id_sets_required(self):
        for scope in ('requirements', 'acceptance', 'tasks', 'transactions'):
            gate, tasks, register = deepcopy(self.inputs)
            if scope == 'transactions':
                register[scope].pop('TX-027')
            else:
                rows = tasks if scope == 'tasks' else gate[scope]
                rows[-1]['id'] = rows[0]['id']
            with self.subTest(scope=scope), self.assertRaises(ValueError):
                REVIEW["render"](gate, tasks, register)

    def test_reverse_joins_required(self):
        for field in ('requirements', 'implementation_items'):
            gate, tasks, register = deepcopy(self.inputs)
            gate['acceptance'][0][field].pop()
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, "Mismatch"):
                REVIEW["render"](gate, tasks, register)

    def test_unchanged_phone_section_and_original_assignment_are_required(self):
        proof = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-linux-transaction-proof.py'))
        evidence = proof['evidence']
        source = (evidence.ROOT / evidence.PHONE).read_bytes()
        for mutation in (source[:-1], source + b'\n'):
            with self.assertRaises(ValueError):
                evidence.phone_tests(mutation)
        cases = self.inputs[2]['transactions']['TX-009']['linux_cases']
        case = next(c for c in cases if c['path'] == evidence.PHONE)
        binding = dict(transaction='TX-009', sha256=case['source_sha256'], **case)
        evidence.phone_review(binding, source)
        for change in (dict(run='W'), dict(selector='strict_unanswered_transfer_fails_expired_and_status_reads_never_fail'),
                       dict(sha256=evidence.PHONE_AFTER)):
            with self.assertRaises(ValueError):
                evidence.phone_review({**binding, **change}, source)

    def test_recorded_tests_of_changed_files_are_bound_one_by_one(self):
        proof = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-linux-transaction-proof.py'))
        evidence = proof['evidence']
        edited = set()
        for path, kept in evidence.KEPT.items():
            source = (evidence.ROOT / path).read_bytes()
            for name, (ran, now) in kept['tests'].items():
                item = dict(path=path, program=kept['program'], run=kept['run'], sha256=kept['before'],
                            selector='any::' + name)
                drift = evidence.kept_review(item, source)
                self.assertEqual('current_test_sha256' in drift, now is not None)
                edited |= {name} if now else set()
                for change in (dict(run='W'), dict(selector='any::another_test'), dict(sha256=kept['after'])):
                    with self.subTest(name=name, change=change), self.assertRaises(ValueError):
                        evidence.kept_review({**item, **change}, source)
                with self.assertRaises(ValueError):
                    evidence.kept_review(item, source + b'\n')
                text = evidence.test_text(source, name)
                self.assertTrue(text.lstrip().startswith((b'#[', b'//')) and text.endswith(b'}\n'))
                with self.assertRaises(ValueError):
                    evidence.test_text(source + text, name)
        self.assertEqual(edited, {
            'validator_a_pin_lost_at_any_check_never_strands_the_close',
            'align004_committed_child_joins_from_the_journal',
            'busy_cancel_rolls_back_then_retries_once_and_denies_crossed_replay',
            'rolled_back_phone_attempt_retries_only_the_original_frame_before_io'})

    def test_revocation_source_must_recover_the_reviewed_file_exactly(self):
        proof = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-linux-transaction-proof.py'))
        evidence = proof['evidence']
        source = (evidence.ROOT / evidence.REVOCATION).read_bytes()
        original = evidence.revocation_tests(source)
        self.assertEqual(evidence.sha(original), evidence.REVOCATION_BEFORE)
        for variant in (original + b'\n', source + b'\n', source.replace(b'pre_cut_', b'post_cut_')):
            with self.assertRaises(ValueError):
                evidence.revocation_tests(variant)

    def test_steady_playback_cannot_replace_switch_evidence(self):
        run = {"observations": {"cut": {"gap": 139}, "reply": {"state": None}}}
        cut = {"name": "cut", "facts": {"gap": 139}}
        reply = {"name": "reply", "facts": {"state": None}}
        REVIEW["verify_observations"](run, [cut, reply])
        for checks in ([cut], [cut, cut, reply], [cut, {"name": "reply"}],
                       [{"name": "cut", "facts": {"gap": 43}}, reply]):
            with self.assertRaises(ValueError):
                REVIEW["verify_observations"](run, checks)
