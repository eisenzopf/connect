"""Pure actual-source parser/propagation controls; never import a workload producer."""
import argparse
import ast
import copy
import io
import mmap
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[2]


def tree(relative):
    return ast.parse((ROOT / relative).read_text())


def execute(nodes, values):
    module = ast.fix_missing_locations(ast.Module(body=copy.deepcopy(nodes), type_ignores=[]))
    exec(compile(module, '<actual-fixture-wiring>', 'exec'), values)
    return values


def flag_test(node):
    return isinstance(node, ast.If) and 'rtc_audio_facts' in ast.unparse(node.test)


class RtcAudioFactsFixture(unittest.TestCase):
    def test_managed_audio_cut_diagnostic_requires_both_events_in_the_release(self):
        module = tree('scripts/rehearse-gate6-browser-matrix.py')
        probe = next(n for n in module.body if isinstance(n, ast.FunctionDef)
                     and n.name == 'verify_managed_audio_cut_trace')
        check = execute([probe], dict(mmap=mmap, Path=Path))[probe.name]
        reservation = b"Managed WebRTC audio original cut timing"
        selected = b"Managed WebRTC audio selected a current successor original"
        with TemporaryDirectory() as tmp:
            release = Path(tmp) / 'connect'
            for partial in (b'no managed trace', reservation, selected):
                release.write_bytes(partial)
                with self.assertRaisesRegex(RuntimeError, "lacks managed audio cut tracing"):
                    check(release)
            release.write_bytes(reservation + b'\x00' + selected)
            check(release)

        main = next(n for n in module.body if isinstance(n, ast.FunctionDef) and n.name == 'main')
        body = next(node.body for node in ast.walk(main) if isinstance(node, ast.Try)
                    and any(ast.unparse(item).startswith('seal_executable(') for item in node.body))
        position = next(i for i, node in enumerate(body)
                        if ast.unparse(node).startswith('seal_executable('))
        guard = body[position + 1]
        for enabled in (False, True):
            calls = []
            execute([guard], dict(args=SimpleNamespace(trace_managed_audio_cut=enabled),
                                  executable='sealed release',
                                  verify_managed_audio_cut_trace=calls.append))
            self.assertEqual(calls, ['sealed release'] if enabled else [])

    def test_actual_two_parsers_default_off_and_accept_only_explicit_flag(self):
        for relative, required in [
            ('scripts/run-gate6-transport-matrix.py', ['--phase', 'worker', '--output', '/unused']),
            ('scripts/rehearse-gate6-browser-matrix.py', ['--stage', 'quality', '--transport', 'chrome-wss-webrtc', '--signing', 'EdDSA', '--output', '/unused']),
        ]:
            main = next(n for n in tree(relative).body if isinstance(n, ast.FunctionDef) and n.name == 'main')
            declarations = [n for n in main.body if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call)
                            and isinstance(n.value.func, ast.Attribute) and isinstance(n.value.func.value, ast.Name)
                            and n.value.func.value.id == 'parser' and n.value.func.attr == 'add_argument']
            parser = argparse.ArgumentParser()
            execute(declarations, dict(parser=parser, Path=Path))
            self.assertFalse(parser.parse_args(required).rtc_audio_facts)
            self.assertTrue(parser.parse_args(required + ['--rtc-audio-facts']).rtc_audio_facts)
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                parser.parse_args(required + ['--rtc-audio-facts=false'])

    def test_actual_coordinator_and_worker_forward_option_without_selecting_cells(self):
        coordinator = next(n for n in tree('scripts/lib/transport_matrix_coordinator.py').body
                           if isinstance(n, ast.FunctionDef) and n.name == 'run')
        declaration = next(n for n in coordinator.body if isinstance(n, ast.Assign)
                           and any(isinstance(t, ast.Name) and t.id == 'worker' for t in n.targets))
        enabled = next(n for n in coordinator.body if flag_test(n))
        build = next(n for n in tree('scripts/run-gate6-transport-matrix.py').body
                     if isinstance(n, ast.FunctionDef) and n.name == 'browser_fixture_arguments')
        arguments = execute([build], dict(browser_runtime_arguments=lambda cell, args: []))['browser_fixture_arguments']
        for value in (False, True):
            state = execute([declaration, enabled], dict(args=SimpleNamespace(rtc_audio_facts=value), revision='original-source'))
            self.assertEqual(state['worker'].count('--rtc-audio-facts'), int(value))
            self.assertEqual(state['worker'][:6], ['--phase', 'worker', '--stage', 'full', '--expected-revision', 'original-source'])
            for transport in ('chrome-webtransport', 'native-quic', 'chrome-wss-webrtc', 'firefox-wss-webrtc'):
                cell = dict(id='original', transport=transport, signing='EdDSA', network='local', execution=dict(stage='programme'))
                argv = arguments(cell, SimpleNamespace(rtc_audio_facts=value, stage='programme', browser_image=None),
                                 Path('/original'), None)
                self.assertEqual(argv, ['--stage', 'programme', '--transport', transport, '--signing', 'EdDSA',
                                        '--network', 'local', '--output', '/original'] +
                                 (['--rtc-audio-facts'] if value and transport.endswith('wss-webrtc') else []))

    def test_actual_rehearsal_binds_same_boolean_to_private_input_and_original_server_targets(self):
        main = next(n for n in tree('scripts/rehearse-gate6-browser-matrix.py').body if isinstance(n, ast.FunctionDef) and n.name == 'main')
        option = next(n for n in main.body if isinstance(n, ast.Assign)
                      and any(isinstance(t, ast.Name) and t.id == 'rtc_audio_facts' for t in n.targets))
        log = next(n for n in main.body if isinstance(n, ast.Assign) and any(isinstance(t, ast.Subscript)
                   and isinstance(t.value, ast.Name) and t.value.id == 'env' and isinstance(t.slice, ast.Constant)
                   and t.slice.value == 'RUST_LOG' for t in n.targets))
        enabled = next(n for n in main.body if isinstance(n, ast.If) and isinstance(n.test, ast.Name) and n.test.id == 'rtc_audio_facts')
        counter_log = next(n for n in main.body if isinstance(n, ast.If)
                           and 'original_completion_deferral_ms' in ast.unparse(n.test)
                           and 'RUST_LOG' in ast.unparse(n))
        keyword = next(n for n in ast.walk(main) if isinstance(n, ast.keyword) and n.arg == 'rtcAudioFacts')
        self.assertIsInstance(keyword.value, ast.Name)
        self.assertEqual(keyword.value.id, 'rtc_browser_audio_facts')
        base_log = ('warn,connect_service::read_wait=info,connect_store::read_refusal=info,connect_service::canonical_replacement=debug,rvoip_core::replacement_commit=debug,'
                    'rvoip_core::audio_summary=debug,connect_service::packet_refusal=debug,'
                    'connect_service::runtime_retention=debug,connect_service::session_runtime::replacement=debug,'
                    'quinn_proto::datagram_queue=debug')
        private_targets = ('rvoip_webrtc_stack::audio_facts=debug', 'rvoip_webrtc::audio_facts=debug',
                           'rvoip_webrtc::canonical::media=debug')
        for requested in (False, True):
            for transport in ('chrome-webtransport', 'chrome-wss-webrtc', 'firefox-wss-webrtc'):
                env = {'PATH': 'unchanged', 'RUST_LOG': 'trace,foreign_target=trace'}
                values = execute([option, log, enabled], dict(args=SimpleNamespace(rtc_audio_facts=requested, transport=transport), env=env, rtc_outbound_audio_facts=False))
                expected = requested and transport.endswith('wss-webrtc')
                self.assertEqual(values['rtc_audio_facts'], expected)
                self.assertEqual(env['RUST_LOG'].count('rvoip_webrtc_stack::audio_facts=debug'), int(expected))
                self.assertEqual(env['RUST_LOG'].count('rvoip_webrtc::audio_facts=debug'), int(expected))
                self.assertEqual(env['RUST_LOG'].count('rvoip_webrtc::canonical::media=debug'), int(expected))
                self.assertEqual(env['RUST_LOG'], base_log + (',' + ','.join(private_targets) if expected else ''))
                self.assertNotIn('trace', env['RUST_LOG'])
                self.assertEqual(env['PATH'], 'unchanged')
                for hold in (None, 0, 250, -1, 500):
                    for stage, cycles, network in [('quality', 1, 'local'), ('admission', 1, 'local'),
                                                   ('quality', 3, 'local'), ('quality', 1, 'remote-profile-fixture')]:
                        counter_env = {'PATH': 'unchanged', 'RUST_LOG': 'trace,foreign_target=trace'}
                        counter_args = SimpleNamespace(rtc_audio_facts=requested, transport=transport,
                            original_completion_deferral_ms=hold, stage=stage, resource_cycles=cycles, network=network)
                        execute([option, log, enabled, counter_log], dict(args=counter_args, env=counter_env, rtc_outbound_audio_facts=False))
                        counter = hold in (0, 250) and stage == 'quality' and cycles == 1 and network == 'local' and transport.endswith('wss-webrtc')
                        wanted = base_log + (',' + ','.join(private_targets) if expected else '')
                        wanted += ',rvoip_webrtc_stack::owned_rtp_refusal=debug' if counter else ''
                        self.assertEqual(counter_env['RUST_LOG'], wanted)
                        self.assertNotIn('trace', counter_env['RUST_LOG'])
                        self.assertEqual(counter_env['PATH'], 'unchanged')
        node = (ROOT / 'scripts/video/browser_matrix_admission.mjs').read_text()
        self.assertIn('page.addInitScript(installPeerDiagnostics,{peerBound:16,rtcAudioFacts,rtcSourceFrameWitness})', node)
        self.assertLess(node.index('page.addInitScript(installPeerDiagnostics'), node.index('await page.goto(spec.origin'))
        self.assertIn("assert.equal(typeof rtcAudioFacts,'boolean')", node)


    def test_browser_and_terminal_outbound_facts_are_independently_selectable(self):
        main = next(n for n in tree('scripts/rehearse-gate6-browser-matrix.py').body
                    if isinstance(n, ast.FunctionDef) and n.name == 'main')
        server_assignment = next(n for n in main.body if isinstance(n, ast.Assign)
                                 and any(isinstance(t, ast.Name) and t.id == 'rtc_audio_facts'
                                         for t in n.targets))
        browser_assignment = next(n for n in main.body if isinstance(n, ast.Assign)
                                  and any(isinstance(t, ast.Name) and t.id == 'rtc_browser_audio_facts'
                                          for t in n.targets))
        outbound_assignment = next(n for n in main.body if isinstance(n, ast.Assign)
                                   and any(isinstance(t, ast.Name) and t.id == 'rtc_outbound_audio_facts'
                                           for t in n.targets))
        browser_check = next(n for n in main.body if isinstance(n, ast.If)
                             and 'args.rtc_browser_audio_facts' in ast.unparse(n.test))
        server_logging = next(n for n in main.body if isinstance(n, ast.If)
                              and isinstance(n.test, ast.Name) and n.test.id == 'rtc_audio_facts')
        parser = argparse.ArgumentParser()
        for n in main.body:
            if (isinstance(n, ast.Expr) and isinstance(n.value, ast.Call)
                    and any(isinstance(arg, ast.Constant)
                            and arg.value in ('--rtc-browser-audio-facts', '--rtc-outbound-audio-facts')
                            for arg in n.value.args)):
                execute([n], dict(parser=parser))
        self.assertFalse(parser.parse_args([]).rtc_browser_audio_facts)
        self.assertFalse(parser.parse_args([]).rtc_outbound_audio_facts)
        self.assertTrue(parser.parse_args(['--rtc-browser-audio-facts']).rtc_browser_audio_facts)
        self.assertTrue(parser.parse_args(['--rtc-outbound-audio-facts']).rtc_outbound_audio_facts)
        for browser_requested, outbound_requested, server_requested in [
            (False, False, False), (True, False, False), (False, True, False),
            (True, True, False), (False, False, True), (True, True, True),
        ]:
            args = SimpleNamespace(rtc_browser_audio_facts=browser_requested,
                                   rtc_outbound_audio_facts=outbound_requested,
                                   rtc_audio_facts=server_requested, stage='quality',
                                   network='local', transport='firefox-wss-webrtc')
            env = dict(RUST_LOG='standard')
            state = execute([server_assignment, browser_check, browser_assignment,
                             outbound_assignment, server_logging], dict(args=args, env=env, parser=parser))
            self.assertEqual(state['rtc_browser_audio_facts'], browser_requested or server_requested)
            self.assertEqual(state['rtc_outbound_audio_facts'], outbound_requested or server_requested)
            if not server_requested:
                suffix = ',rvoip_webrtc_stack::audio_facts=debug' if outbound_requested else ''
                self.assertEqual(env['RUST_LOG'], 'standard' + suffix)
            else:
                self.assertEqual(env['RUST_LOG'].count('rvoip_webrtc_stack::audio_facts=debug'), 1)
        for stage, network, transport in [('admission', 'local', 'firefox-wss-webrtc'),
                                          ('quality', 'remote-profile-fixture', 'firefox-wss-webrtc'),
                                          ('quality', 'local', 'chrome-webtransport')]:
            for browser_requested, outbound_requested in [(True, False), (False, True), (True, True)]:
                args = SimpleNamespace(rtc_browser_audio_facts=browser_requested,
                                       rtc_outbound_audio_facts=outbound_requested,
                                       stage=stage, network=network, transport=transport)
                if network != 'local' and not outbound_requested:
                    # Only the browser keeps samples, and the server's log stays as it is.
                    env = dict(RUST_LOG='standard')
                    args.rtc_audio_facts = False
                    state = execute([server_assignment, browser_check, browser_assignment,
                                     outbound_assignment, server_logging],
                                    dict(args=args, env=env, parser=parser))
                    self.assertTrue(state['rtc_browser_audio_facts'])
                    self.assertFalse(state['rtc_outbound_audio_facts'])
                    self.assertEqual(env['RUST_LOG'], 'standard')
                    continue
                with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                    execute([browser_check], dict(args=args, parser=parser))

    def test_browser_facts_reach_the_rehearsal_only_when_asked(self):
        coordinator = next(n for n in tree('scripts/lib/transport_matrix_coordinator.py').body
                           if isinstance(n, ast.FunctionDef) and n.name == 'run')
        declaration = next(n for n in coordinator.body if isinstance(n, ast.Assign)
                           and any(isinstance(t, ast.Name) and t.id == 'worker' for t in n.targets))
        enabled = next(n for n in coordinator.body if isinstance(n, ast.If)
                       and 'rtc_browser_audio_facts' in ast.unparse(n.test))
        build = next(n for n in tree('scripts/run-gate6-transport-matrix.py').body
                     if isinstance(n, ast.FunctionDef) and n.name == 'browser_fixture_arguments')
        arguments = execute([build], dict(browser_runtime_arguments=lambda cell, args: []))['browser_fixture_arguments']
        for value in (False, True):
            args = SimpleNamespace(rtc_audio_facts=False, rtc_browser_audio_facts=value, stage='quality', browser_image=None)
            state = execute([declaration, enabled], dict(args=args, revision='original-source'))
            self.assertEqual(state['worker'].count('--rtc-browser-audio-facts'), int(value))
            for transport in ('chrome-webtransport', 'firefox-wss-webrtc'):
                for stage in ('quality', 'programme'):
                    cell = dict(id='original', transport=transport, signing='ES256', network='remote',
                                execution=dict(stage=stage))
                    argv = arguments(cell, args, Path('/original'), None)
                    self.assertEqual(argv.count('--rtc-browser-audio-facts'),
                                     int(value and transport.endswith('wss-webrtc') and stage == 'quality'))
                    self.assertNotIn('--rtc-audio-facts', argv)


    def test_managed_cut_trace_stays_in_explicit_local_wss_audio_workload(self):
        main = next(n for n in tree('scripts/rehearse-gate6-browser-matrix.py').body
                    if isinstance(n, ast.FunctionDef) and n.name == 'main')
        parser = argparse.ArgumentParser()
        declaration = next(n for n in main.body if isinstance(n, ast.Expr)
                           and isinstance(n.value, ast.Call) and n.value.args
                           and isinstance(n.value.args[0], ast.Constant)
                           and n.value.args[0].value == '--trace-managed-audio-cut')
        execute([declaration], dict(parser=parser))
        self.assertFalse(parser.parse_args([]).trace_managed_audio_cut)
        self.assertTrue(parser.parse_args(['--trace-managed-audio-cut']).trace_managed_audio_cut)
        allowed = next(n for n in main.body if isinstance(n, ast.If)
                       and isinstance(n.test, ast.BoolOp)
                       and ast.unparse(n.test.values[0]) == 'args.trace_managed_audio_cut')
        logging = next(n for n in main.body if isinstance(n, ast.If)
                       and ast.unparse(n.test) == 'args.trace_managed_audio_cut')
        source = next(n for n in ast.walk(main) if isinstance(n, ast.keyword)
                      and n.arg == 'managed_audio_cut_trace')
        self.assertEqual(ast.unparse(source.value), 'args.trace_managed_audio_cut')
        directive = ',rvoip_core::managed_audio_cut_timing=trace'
        for stage, network, facts in [
            ('quality', 'local', True),
            ('quality', 'local', False),
            ('quality', 'remote-profile-fixture', True),
            ('programme', 'local', True),
        ]:
            for trace in (False, True):
                env = {'RUST_LOG': 'standard'}
                values = dict(args=SimpleNamespace(stage=stage, network=network,
                              trace_managed_audio_cut=trace), rtc_audio_facts=facts,
                              parser=parser, env=env)
                if trace and not (stage == 'quality' and network == 'local' and facts):
                    with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                        execute([allowed, logging], values)
                    self.assertEqual(env['RUST_LOG'], 'standard')
                else:
                    execute([allowed, logging], values)
                    self.assertEqual(env['RUST_LOG'], 'standard' + (directive if trace else ''))


if __name__ == '__main__':
    unittest.main()
