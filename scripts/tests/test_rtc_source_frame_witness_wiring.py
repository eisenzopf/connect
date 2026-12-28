"""Exercise actual source argv branches only; never import/run a producer."""
import ast
import copy
from pathlib import Path
from types import SimpleNamespace
import unittest
ROOT=Path(__file__).resolve().parents[2]
def tree(path):return ast.parse((ROOT/path).read_text())
def execute(nodes,values):
 module=ast.fix_missing_locations(ast.Module(body=copy.deepcopy(nodes),type_ignores=[]))
 exec(compile(module,'<actual-source-frame-wiring>','exec'),values)
 return values
class Wiring(unittest.TestCase):
 def test_both_host_worker_argv_explicitly_record_the_prospective_profile(self):
  run=next(n for n in tree('scripts/lib/transport_matrix_coordinator.py').body if isinstance(n,ast.FunctionDef)and n.name=='run')
  declared=next(n for n in run.body if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='worker' for t in n.targets))
  forwarded=next(n for n in run.body if isinstance(n,ast.AugAssign)and ast.unparse(n.target)=='worker'and '--rtc-source-frame-witness' in ast.unparse(n.value))
  values=execute([declared,forwarded],{'revision':'original-source'})
  self.assertEqual(values['worker'],['--phase','worker','--stage','full','--expected-revision','original-source','--rtc-source-frame-witness'])
 def test_actual_direct_executor_selects_native_video_and_witness_for_every_firefox_quality_cell(self):
  build=next(n for n in tree('scripts/run-gate6-transport-matrix.py').body
   if isinstance(n,ast.FunctionDef)and n.name=='browser_fixture_arguments')
  arguments=execute([build],{'browser_runtime_arguments':lambda cell,args:[]})['browser_fixture_arguments']
  args=SimpleNamespace(rtc_audio_facts=False,stage='quality',browser_image=None)
  for transport in ['native-quic','chrome-webtransport','chrome-wss-webrtc','firefox-wss-webrtc']:
   for stage in ['admission','programme','quality']:
    for network in ['local','remote-profile-fixture']:
     for host in ['macos-arm64','ubuntu24-arm64']:
      cell={'id':'original','server':host,'transport':transport,'network':network,'signing':'EdDSA','execution':{'stage':stage}}
      argv=arguments(cell,args,Path('/original'),None)
      expected=['--rtc-source-frame-witness','--firefox-native-source'] if transport=='firefox-wss-webrtc' and stage=='quality' else []
      self.assertEqual(argv,['--stage',stage,'--transport',transport,'--signing','EdDSA',
       '--network',network,'--output','/original']+expected)
 def test_frame_witness_opts_into_failure_only_refusal_targets_without_audio_fact_buffers(self):
  main=next(n for n in tree('scripts/rehearse-gate6-browser-matrix.py').body if isinstance(n,ast.FunctionDef)and n.name=='main')
  branch=next(n for n in main.body if isinstance(n,ast.If)and ast.unparse(n.test)=='args.rtc_source_frame_witness'
   and 'RUST_LOG' in ast.unparse(n))
  targets=('rvoip_webrtc::canonical::media=debug','rvoip_webrtc_stack::owned_rtp_refusal=debug')
  for enabled in (False,True):
   env={'RUST_LOG':'warn'}
   execute([branch],{'args':SimpleNamespace(rtc_source_frame_witness=enabled),'env':env})
   for target in targets:self.assertEqual(env['RUST_LOG'].count(target),int(enabled))
   self.assertNotIn('audio_facts',env['RUST_LOG'])
   self.assertNotIn('video_pending',env['RUST_LOG'])
   if not enabled:self.assertEqual(env['RUST_LOG'],'warn')
if __name__=='__main__':unittest.main()
