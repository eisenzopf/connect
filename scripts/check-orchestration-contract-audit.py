#!/usr/bin/env python3
"""Static audit integrity only. Never compiles code, runs media, or qualifies runtime behavior."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
D=ROOT/'docs/developer'
def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def validate(a,s,p,source=None):
 errors=[]
 def need(ok,msg):
  if not ok:errors.append(msg)
 def ids(rows,key):
  values=[x[key]for x in rows];need(len(values)==len(set(values)),'Duplicate '+key);return set(values)
 artifacts=ids(a['artifacts'],'path');transitions=ids(a['proposed_transition_rows'],'id');bounds=ids(a['boundary_rules'],'id');findings=ids(a['findings'],'id')
 need(s['audited_product_commit']==a['audited_product_commit'],'Source baseline mismatch')
 counts={'artifacts':len(a['artifacts']),'branch_differences':sum(x['main_comparison']!='identical'for x in a['artifacts']),'prose_sections':len(a['prose_sections']),'uctp_clauses':len(a['uctp_clauses']),'envelope_families':len(a['envelopes']),'openapi_operations':len(a['openapi_operations']),'application_cases':len(a['application_cases']),'sdk_methods':len(a['sdk_methods']),'http_routes':len(a['http_routes'])}
 need(counts==a['counts'],'Inventory count drift')
 need(ids(a['uctp_clauses'],'id')=={'U6-REQ-'+str(i).zfill(4)for i in range(1,208)},'Missing source clause ID')
 for x in a['artifacts']:
  need(bool(x['target_owner']) and bool(x['required_action']) and bool(x['baseline_action']),'Unclassified artifact: '+x['path'])
  need(set(x['finding_ids'])<=findings,'Unknown finding: '+x['path'])
 for x in a['uctp_clauses']:
  need(bool(x['transition_refs'] or x.get('boundary_refs')),'Unmapped clause: '+x['id'])
  need(set(x['transition_refs'])<=transitions and set(x.get('boundary_refs',[]))<=bounds,'Unknown clause rule: '+x['id'])
  need(x['runtime_status']=='not-run','Audit must not claim new runtime evidence: '+x['id'])
 for x in a['prose_sections']:
  need(x['source']in artifacts,'Unknown prose source: '+x['id'])
  need(set(x['transition_refs'])<=transitions,'Unknown prose candidate transition: '+x['id'])
  need(hashlib.sha256(x['text'].encode()).hexdigest()==x['sha256'],'Prose excerpt drift: '+x['id'])
 for x in a['envelopes']:
  need(set(x['transition_refs'])<=transitions,'Unknown envelope transition: '+x['type'])
  if x['entry_role']=='typed-command-or-native-readiness':need(bool(x['transition_refs']),'Unmapped command: '+x['type'])
  need(bool(x['mapping_note']),'Missing envelope boundary rationale: '+x['type'])
 for x in a['proposed_transition_rows']:
  need(x['chart']in a['proposed_charts'],'Unknown chart: '+x['id'])
  need(all(x.get(k)for k in ['events','from','next','guard_obligations','effects','outcome_rules','proof_obligation','current_code']),'Incomplete transition: '+x['id'])
  need(x['status']=='design-row-not-executable','Audit transition incorrectly marked executable: '+x['id'])
 tasks={x['id']:x for x in p['tasks']+p['subtasks']}
 need(ids(s['implementation_slices'],'task_id')==set(tasks),'Missing implementation task')
 for x in s['implementation_slices']:
  t=tasks.get(x['task_id'])
  if t:
   need(x['depends_on']==t['depends_on'] and x['owner']==t['owner'] and x['reviewer']==t['reviewer'],'Task identity/dependency drift: '+x['task_id'])
  need(all(x.get(k)for k in ['current_files','proposed_changes','retire_or_preserve','focused_verification']),'Incomplete slice: '+x['task_id'])
 need(ids(s['contract_profiles'],'id')==set(s['approved_decisions']),'Decision profile coverage drift')
 for x in s['contract_profiles']:need(set(x['validation'])<=transitions,'Unknown profile proof row: '+x['id'])
 ids(s['fault_cases'],'id')
 need(all(x['verification']=='planned-not-run'for x in s['fault_cases']),'Audit fault cases cannot claim runtime qualification')
 scan=a['independent_source_scan'];need(scan['candidate_count']==sum(len(x['candidates'])for x in scan['files']),'Source candidate count drift')
 if source:
  cache={}
  def source_digest(path):
   if path not in cache:cache[path]=digest(source/path)
   return cache[path]
  receipts=a['artifacts']+[x for group in a['code_groups'].values()for x in group]+scan['files']
  for x in receipts:
   need((source/x['path']).is_file(),'Missing source: '+x['path'])
   if (source/x['path']).is_file():need(source_digest(x['path'])==x['sha256'],'Changed audited source: '+x['path'])
  for f in a['findings']:
   for x in f['receipts']:
    need(source_digest(x['path'])==x['file_sha256'],'Changed receipt source: '+x['path'])
    lo,hi=x['source_lines'];need('\n'.join((source/x['path']).read_text().splitlines()[lo-1:hi])==x['excerpt'],'Changed receipt excerpt: '+f['id'])
 return errors

def main():
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--source',type=Path);args=parser.parse_args()
 a=json.loads((D/'connect-orchestration-contract-audit.json').read_text());s=json.loads((D/'connect-orchestration-implementation-details.json').read_text());p=json.loads((D/'connect-orchestration-state-machine-plan.json').read_text());errors=validate(a,s,p,args.source)
 spec=importlib.util.spec_from_file_location('renderer',ROOT/'scripts/render-orchestration-contract-audit.py');r=importlib.util.module_from_spec(spec);spec.loader.exec_module(r)
 for name,expected in [('connect-orchestration-contract-audit.html',r.render_audit(a)),('connect-orchestration-implementation-details.html',r.render_details(s,a))]:
  if (D/name).read_text()!=expected+'\n':errors.append('Stale rendered document: '+name)
 if errors:raise SystemExit('\n'.join(errors))
 print('Audit mappings, task identities, source receipts and rendered documents valid. No runtime tests or readiness claim.')
if __name__=='__main__':main()
