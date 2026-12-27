"""Counter-tests of the documentation ledger checker; no product code is executed."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('verification', REPO / 'scripts/check-orchestration-verification.py')
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class VerificationChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.base = json.loads((REPO / checker.LEDGER).read_text())
        cls.temp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temp.name)
        paths = {'dependencies/source-lock.json'}
        folder = Path(checker.LEDGER).parent
        paths.add(str(folder / cls.base['html']))
        paths.update(str(folder / a['path']) for a in cls.base['design_artifacts'])
        for requirement in cls.base['verification']['requirements']:
            paths.update(requirement['contract_refs'])
            paths.update(binding['path'] for binding in requirement['production_bindings'])
            paths.update(case['binding']['path'] for case in requirement['test_cases'] if case['binding'])
        paths.update(g['contract'] for g in cls.base['verification']['gate_impact'])
        paths.update(g['acceptance_source'] for g in cls.base['verification']['gate_impact'])
        for name in paths:
            p = cls.root / name
            p.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(REPO / name, p)
        for path, content in {
            'fixtures/owner.rs': 'fn orchestrate_normal_entry() {}',
            'fixtures/positive.rs': 'fn normal_entry_positive() { assert_media_progress(); }',
            'fixtures/negative.rs': 'fn held_control_negative() { assert_media_progress(); }',
            'fixtures/model.yaml': 'model: test-only-stand-in',
            'fixtures/evidence.json': '{"scope":"checker fixture, not runtime evidence"}',
        }.items():
            p = cls.root / path
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(content)

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def setUp(self):
        self.data = copy.deepcopy(self.base)

    def test_strategy_index_cannot_omit_a_planned_proof_packet(self):
        self.data['runtime_strategy']['work_packet_ids'].pop()
        self.assertIn('Runtime strategy index must list the six assigned handoff verification packets',
                      self.errors())

    def errors(self):
        return checker.validate(self.root, self.data)

    def assert_rejected(self, text):
        self.assertTrue(any(text in error for error in self.errors()), self.errors())

    def test_missing_rust_scenario_is_rejected(self):
        self.data['delivery_loop']['work_packets'][0]['scenario_run']['scenarios'].pop()
        self.assert_rejected('Incomplete or duplicate component scenarios')

    def test_rust_scenario_counts_must_match_reviewed_trace(self):
        self.data['delivery_loop']['work_packets'][0]['scenario_run']['scenarios'][0]['guard_refusals'] += 1
        self.assert_rejected('Invalid component scenario receipt')

    def test_rust_scenario_source_must_have_successful_attempt(self):
        self.data['delivery_loop']['work_packets'][0]['scenario_run']['source_identity'] = '0' * 40
        self.assert_rejected('Scenario run has no matching successful attempt')

    def seed_verified_fixture(self, requirement_id='CO-R001'):
        # Synthetic metadata exists only to test validator acceptance/rejection.
        # It is never written to the repository ledger.
        r = next(r for r in self.data['verification']['requirements'] if r['id'] == requirement_id)
        r['status'] = 'verified'
        r['production_bindings'] = [{'path': 'fixtures/owner.rs', 'symbol': 'orchestrate_normal_entry', 'boundary': 'test fixture', 'entry_point': 'normal_entry'}]
        for t, path, selector in zip(r['test_cases'], ['fixtures/positive.rs', 'fixtures/negative.rs'], ['normal_entry_positive', 'held_control_negative']):
            t['binding'] = {'path': path, 'selector': selector, 'command': 'fixture only; never executed', 'assertion_id': 'assert_media_progress'}
        inputs = checker.fingerprints(self.root, self.data, r)
        model_inputs = {'fixtures/model.yaml': checker.digest(self.root / 'fixtures/model.yaml')}
        inputs.update(model_inputs)
        records = []
        for t in r['test_cases']:
            records.append({'id': t['id']+'-E', 'requirement_id': r['id'], 'case_id': t['id'], 'level': 'integrated-normal-entry', 'outcome': 'pass' if t['kind']=='positive' else 'expected-failure', 'source_commit': 'a'*40, 'model_digest': hashlib.sha256(json.dumps(model_inputs, sort_keys=True).encode()).hexdigest(), 'model_paths': list(model_inputs), 'binary_identity': 'checker-fixture-only', 'dependency_digest': inputs['dependencies/source-lock.json'], 'profile': 'checker-fixture', 'executed_at': '2026-12-02T00:00:00Z', 'summary_path': 'fixtures/evidence.json', 'summary_sha256': checker.digest(self.root/'fixtures/evidence.json'), 'input_sha256': dict(inputs), 'observed_assertion': 'assert_media_progress'})
        self.data['verification']['evidence_records'] = records
        r['evidence'] = [e['id'] for e in records]
        r['review'] = {'reviewer': r['reviewer'], 'decision': 'accepted', 'reviewed_at': '2026-12-02T00:00:00Z', 'evidence_ids': r['evidence'][:]}
        return r, records

    def test_initial_specification_is_valid_but_unverified(self):
        self.assertEqual(self.errors(), [])
        self.assertTrue(all(r['status']=='specified' for r in self.data['verification']['requirements']))
        self.assertEqual(self.data['verification']['evidence_records'], [])

    def test_dashboard_shows_recorded_attempt_outcomes_and_escapes_observations(self):
        packet = self.data['delivery_loop']['work_packets'][-1]
        packet['attempts'] = [dict(id='held-scope', outcome='intended-failure',
                                   observed='original <scope> held',
                                   evidence_reference='docs/developer/cos-03-progress.md#held-handoff-proof')]
        page = checker.render(self.data)
        self.assertIn('id="results-' + packet['id'] + '"', page)
        self.assertIn('intended-failure</strong> · original &lt;scope&gt; held', page)
        self.assertNotIn('original <scope> held', page)
        self.assertIn('(held-scope) · <a href="cos-03-progress.md#held-handoff-proof">Receipt</a>', page)

    def test_receipts_leave_external_missing_and_nonfile_references_as_plain_text(self):
        for reference in ('fixture <log>', 'https://example.org/log', 'docs/developer',
                          'docs/developer/../connect-gate-6-plan.html', 'docs/developer/missing.json'):
            with self.subTest(reference=reference):
                rendered = checker.render_attempt_receipt(reference)
                self.assertNotIn('<a ', rendered)
                self.assertIn(checker.html.escape(reference), rendered)

    def test_strategy_packet_requires_both_existing_case_ids_for_every_obligation(self):
        packets = self.data['delivery_loop']['work_packets']
        sample = next(packet for packet in packets if packet['id'] in checker.HANDOFF_PACKETS)
        sample['strategy_verification']['case_ids'].pop()
        self.assert_rejected('map its exact positive and counterexample cases')

    def test_strategy_packet_requires_real_proof_and_restoration_plan(self):
        packets = self.data['delivery_loop']['work_packets']
        sample = next(packet for packet in packets if packet['id'] in checker.HANDOFF_PACKETS)
        sample['strategy_verification']['proof_ids'] = ['COS-UNDEFINED']
        sample['strategy_verification']['restored'] = ''
        self.assert_rejected('Unknown or duplicate handoff proof')
        self.assert_rejected('Missing handoff verification instruction restored')

    def test_dashboard_displays_strategy_verification_without_reporting_a_pass(self):
        packets = self.data['delivery_loop']['work_packets']
        sample = next(packet for packet in packets if packet['id'] in checker.HANDOFF_PACKETS)
        sample['strategy_verification']['counterexample'] = 'Hold <control> until release'
        section = checker.render_handoff_packets([sample])
        self.assertIn('packet-' + sample['id'], section)
        self.assertIn(sample['strategy_verification']['case_ids'][0], section)
        self.assertIn('Hold &lt;control&gt; until release', section)
        self.assertNotIn('Hold <control> until release', section)
        self.assertIn('Restored positive', section)

    def test_complete_synthetic_provenance_is_structurally_accepted(self):
        self.seed_verified_fixture()
        self.assertEqual(self.errors(), [])

    def test_duplicate_requirement_rejected(self):
        self.data['verification']['requirements'].append(copy.deepcopy(self.data['verification']['requirements'][0]))
        self.assert_rejected('Duplicate requirement')

    def test_unmapped_section_rejected(self):
        self.data['verification']['section_coverage'].pop()
        self.assert_rejected('Unmapped or removed design section')

    def test_changed_design_mapping_rejected(self):
        self.data['verification']['section_coverage'][0]['sha256'] = '0'*64
        self.assert_rejected('Design section changed')

    def test_unknown_task_rejected(self):
        self.data['verification']['requirements'][0]['tasks'] = ['COS-999']
        self.assert_rejected('unknown task')

    def test_missing_counterexample_rejected(self):
        self.data['verification']['requirements'][0]['test_cases'].pop()
        self.assert_rejected('Positive and counterexample required')

    def test_false_verified_without_bindings_rejected(self):
        r = self.data['verification']['requirements'][0]
        r['status'] = 'verified'
        r['production_bindings'] = []
        for case in r['test_cases']:
            case['binding'] = None
        self.assert_rejected('no production binding')
        self.assert_rejected('unbound tests')
        self.assert_rejected('Missing case evidence')

    def test_missing_actual_selector_rejected(self):
        r, _ = self.seed_verified_fixture()
        r['test_cases'][0]['binding']['selector'] = 'nonexistent_test'
        self.assert_rejected('Missing executable selector')

    def test_unrelated_failure_cannot_satisfy_counterexample(self):
        _, records = self.seed_verified_fixture()
        records[1]['observed_assertion'] = 'startup_failed'
        self.assert_rejected('Wrong causal assertion')

    def test_component_pass_cannot_close_requirement(self):
        _, records = self.seed_verified_fixture()
        records[0]['level'] = 'unit'
        self.assert_rejected('Component evidence cannot close')

    def test_stale_input_rejected(self):
        _, records = self.seed_verified_fixture()
        records[0]['input_sha256']['fixtures/owner.rs'] = '0'*64
        self.assert_rejected('Stale relevant evidence inputs')

    def test_stale_model_digest_rejected(self):
        _, records = self.seed_verified_fixture()
        records[0]['model_digest'] = '0'*64
        self.assert_rejected('Stale aggregate model digest')

    def test_changed_summary_rejected(self):
        _, records = self.seed_verified_fixture()
        records[0]['summary_sha256'] = '0'*64
        self.assert_rejected('Evidence summary changed')

    def test_self_review_rejected(self):
        r, _ = self.seed_verified_fixture()
        r['review']['reviewer'] = r['owner']
        self.assert_rejected('Missing independent acceptance')

    def test_approval_without_exact_evidence_rejected(self):
        r, _ = self.seed_verified_fixture()
        r['review']['evidence_ids'] = []
        self.assert_rejected('Review not tied to exact evidence')

    def test_open_contract_decision_cannot_be_verified(self):
        r, _ = self.seed_verified_fixture()
        r['decision_dependency'] = 'VC-D03'
        self.data['verification']['readiness_decisions'][0]['status'] = 'open-contract-review'
        self.assert_rejected('Open contract decision')

    def test_owner_approval_does_not_complete_specification(self):
        r, _ = self.seed_verified_fixture()
        r['decision_dependency'] = 'VC-D03'
        self.data['verification']['readiness_decisions'][0]['specification_status'] = 'drafted-awaiting-review'
        self.assert_rejected('Contract specification incomplete')

    def test_approval_requires_owner_record(self):
        self.data['verification']['readiness_decisions'][0]['approval_reference'] = None
        self.assert_rejected('Approved decision lacks owner record')

    def test_specification_completion_requires_review_and_reference(self):
        self.data['verification']['readiness_decisions'][0]['specification_status'] = 'complete'
        self.data['verification']['readiness_decisions'][0]['specification_reference'] = None
        self.data['verification']['readiness_decisions'][0]['specification_review'] = None
        self.assert_rejected('Missing specification reference')
        self.assert_rejected('Missing independent specification review')

    def test_draft_requires_real_specification(self):
        self.data['verification']['readiness_decisions'][0]['specification_status'] = 'drafted-awaiting-review'
        self.data['verification']['readiness_decisions'][0]['specification_reference'] = None
        self.assert_rejected('Missing drafted specification')

    def test_orphan_evidence_rejected(self):
        r, _ = self.seed_verified_fixture()
        r['evidence'] = []
        self.assert_rejected('Orphan evidence record')

    def test_failure_pair_needs_both_outcomes_on_the_same_profile(self):
        _, records = self.seed_verified_fixture('CO-R048')
        for record in records:
            record.update(failure_id='RA-F01', diagnosed_cause='fixture mismatch')
        self.assertEqual(self.errors(), [])
        missing = 'Missing reviewed causal pair for RA-F01'
        self.assertNotIn(missing, checker.failure_coverage(self.data))
        self.assertIn('Missing reviewed causal pair for RA-F02', checker.failure_coverage(self.data))
        records[1]['profile'] = 'another-profile'
        self.assertIn(missing, checker.failure_coverage(self.data))
        records[1]['profile'] = records[0]['profile']
        records[1]['level'] = 'component'
        self.assertIn(missing, checker.failure_coverage(self.data))

    def test_failure_pair_cannot_borrow_a_disjoint_requirement(self):
        _, records = self.seed_verified_fixture('CO-R001')
        for record in records:
            record.update(failure_id='RA-F01', diagnosed_cause='fixture mismatch')
        self.assert_rejected('No shared task for CO-R001 and RA-F01')
        self.assertIn('Missing reviewed causal pair for RA-F01', checker.failure_coverage(self.data))

    def test_unilateral_requirement_reassignment_cannot_supply_a_shared_task(self):
        requirement, records = self.seed_verified_fixture('CO-R001')
        for record in records:
            record.update(failure_id='RA-F01', diagnosed_cause='fixture mismatch')
        requirement['tasks'].append('COS-08')
        self.assert_rejected('Task/requirement mismatch: COS-08')

    def test_failure_pair_cannot_mix_failures_or_diagnoses_in_the_same_task(self):
        _, records = self.seed_verified_fixture('CO-R048')
        records[0].update(failure_id='RA-F01', diagnosed_cause='fixture mismatch')
        records[1].update(failure_id='RA-F08', diagnosed_cause='fixture mismatch')
        self.assertEqual(self.errors(), [])
        missing = 'Missing reviewed causal pair for '
        errors = checker.failure_coverage(self.data)
        self.assertIn(missing + 'RA-F01', errors)
        self.assertIn(missing + 'RA-F08', errors)
        records[1].update(failure_id='RA-F01', diagnosed_cause='different fixture')
        self.assertIn(missing + 'RA-F01', checker.failure_coverage(self.data))

    def test_incomplete_historical_diagnosis_is_rejected_before_promotion(self):
        _, records = self.seed_verified_fixture('CO-R048')
        records[0].update(failure_id='RA-F01')
        self.assert_rejected('Missing diagnosis or unknown failure')
        records[0].update(failure_id='RA-F99', diagnosed_cause='fixture mismatch')
        self.assert_rejected('Missing diagnosis or unknown failure')

    def test_case_view_names_assertion_and_outstanding_scope_safely(self):
        case = self.data['verification']['requirements'][0]['test_cases'][0]
        case['binding'] = None
        case['gap'] = 'Missing <adversarial> probe'
        self.assertIn('Missing &lt;adversarial&gt; probe', checker.render_case(case))
        self.seed_verified_fixture()
        case['binding'].update(coverage='A & B', assertion_id='a < b')
        view = checker.render_case(case)
        self.assertIn('a &lt; b', view)
        self.assertIn('A &amp; B', view)

    def test_missing_failure_mapping_rejected(self):
        del self.data['failure_task_map']['RA-F12']
        self.assert_rejected('Missing historical failure pattern')

    def test_missing_gate_impact_rejected(self):
        self.data['verification']['gate_impact'].pop()
        self.assert_rejected('Gate impact must cover 1–6')

    def test_false_gate_completion_rejected(self):
        self.data['verification']['gate_impact'][0]['assessment_status'] = 'complete'
        self.data['verification']['gate_impact'][0]['review'] = None
        self.assert_rejected('Gate impact needs exact acceptance IDs and review')

    def test_missing_gate_acceptance_rejected(self):
        self.data['verification']['gate_impact'][0]['acceptance_items'].pop()
        self.assert_rejected('Gate acceptance items incomplete')

    def test_unmapped_gate_acceptance_rejected(self):
        self.data['verification']['gate_impact'][0]['acceptance_items'][0]['requirement_ids'] = []
        self.assert_rejected('Unmapped acceptance item')

    def test_all_task_execution_cards_required(self):
        self.data['delivery_loop']['task_execution'].pop()
        self.assert_rejected('Missing/duplicate task execution card')

    def test_task_dependency_cycles_rejected(self):
        self.data['tasks'][0]['depends_on'] = ['COS-02']
        self.assert_rejected('Task dependency cycle')

    def test_task_milestone_requires_concrete_outputs(self):
        self.data['delivery_loop']['task_execution'][0]['deliverables'] = []
        self.assert_rejected('Missing execution exit/proof')

    def test_delivery_stage_cannot_disappear(self):
        self.data['delivery_loop']['stages'].pop()
        self.assert_rejected('Incomplete delivery stages')

    def test_wrong_causal_sequence_rejected(self):
        packet = {field: None for field in self.data['delivery_loop']['work_packet_fields']}
        packet.update(id='TEST-PACKET', task_id='COS-05', requirement_ids=['CO-R040'], stage='challenge', owner='author', reviewer='reviewer', attempts=[{'id':str(i), 'outcome':outcome, 'source_identity':'fixture', 'evidence_reference':'fixture'} for i,outcome in enumerate(['pass','unexpected-failure','pass'])], causal_experiments=[{'attempt_ids':['0','1','2'],'perturbation_reference':'fixture'}])
        self.data['delivery_loop']['work_packets'] = [packet]
        self.assert_rejected('Invalid positive/negative/restored-positive sequence')

    def test_render_is_deterministic_and_keeps_all_requirements(self):
        result = checker.render(self.data)
        self.assertEqual(result, checker.render(copy.deepcopy(self.data)))
        for r in self.data['verification']['requirements']:
            self.assertIn('id="'+r['id']+'"', result)
        self.assertIn('0 verified', result)
        self.assertIn('not executed tests or matrix passes', result)

    def test_evidence_path_cannot_escape_repository(self):
        with self.assertRaises(ValueError):
            checker.safe_file(self.root, '../outside.json')


if __name__ == '__main__':
    unittest.main()
