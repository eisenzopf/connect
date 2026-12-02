"""Counterchecks for audit completeness/provenance. No product tests."""
import copy
import importlib.util
import json
from pathlib import Path
import unittest
ROOT=Path(__file__).resolve().parents[2]
loader=importlib.util.spec_from_file_location('audit',ROOT/'scripts/check-orchestration-contract-audit.py')
audit=importlib.util.module_from_spec(loader);loader.loader.exec_module(audit)
class AuditChecks(unittest.TestCase):
 def setUp(self):
  d=ROOT/'docs/developer'
  self.a=json.loads((d/'connect-orchestration-contract-audit.json').read_text())
  self.s=json.loads((d/'connect-orchestration-implementation-details.json').read_text())
  self.p=json.loads((d/'connect-orchestration-state-machine-plan.json').read_text())
 def errors(self):return audit.validate(self.a,self.s,self.p)
 def reject(self,text):self.assertTrue(any(text in e for e in self.errors()),self.errors())
 def test_current_draft(self):self.assertEqual(self.errors(),[])
 def test_missing_artifact(self):self.a['artifacts'].pop();self.reject('count drift')
 def test_missing_clause(self):self.a['uctp_clauses'].pop();self.reject('Missing source clause')
 def test_unmapped_command(self):
  e=next(x for x in self.a['envelopes']if x['type']=='session.update');e['transition_refs']=[];self.reject('Unmapped command')
 def test_bad_rule(self):self.a['uctp_clauses'][0]['boundary_refs']=['BOUND-FAKE'];self.reject('Unknown clause rule')
 def test_excerpt_change(self):self.a['prose_sections'][0]['text']+='altered';self.reject('Prose excerpt drift')
 def test_task_dependency_drift(self):self.s['implementation_slices'][1]['depends_on']=[];self.reject('dependency drift')
 def test_missing_slice(self):self.s['implementation_slices'].pop();self.reject('Missing implementation task')
 def test_false_runtime_credit(self):self.a['uctp_clauses'][0]['runtime_status']='pass';self.reject('runtime evidence')
 def test_false_executable_model(self):self.a['proposed_transition_rows'][0]['status']='implemented';self.reject('incorrectly marked executable')
 def test_unknown_profile_transition(self):self.s['contract_profiles'][0]['validation']=['ORCH-NOT-REAL'];self.reject('Unknown profile proof row')
if __name__=='__main__':unittest.main()
