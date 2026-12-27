"""Small local archive custody controls, with original SSH replaced by fakes."""
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import stat
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from lib import matrix_archive, matrix_archive_drain as drain


def joined_report(joined=True,forced=False):
    return dict(format='connect/transport-fixture-rehearsal/1',passed=False,
                servers=[dict(original_joined=True)],native_programme_started=True,
                native_process_profile=dict(original_supervisor_joined=joined,original_workers_joined=joined,forced=forced),
                packet_capture=dict(owner_created=False), conversation_control=dict(all_observed_helpers_joined=True))


def build_abort_report(phase='compile-independent-physical-media-peer'):
    report = dict(passed=False, servers=[], source_revision='a'*40, source_inputs_unchanged=True,
                  compile_exit_code=0, failure=dict(phase=phase, name='AssertionError'))
    if phase == 'production-build':
        report.update(format='connect/browser-matrix-component/1', browser_owner_started=False, compile_exit_code=101)
    else:
        report.update(format='connect/transport-fixture-rehearsal/1', native_programme_started=False)
        report['compile_exit_code' if phase == 'compile' else 'peer_compile_exit_code'] = 101
    return report


class WakePipeCustody(unittest.TestCase):
    AUTHORITY = '.connect-authority-' + 'a1' * 32

    def cell(self, temp, name='media-intent-v1', parent=AUTHORITY, mode=0o600):
        root = Path(temp) / 'EdDSA'
        directory = root / 'state' / parent
        directory.mkdir(parents=True, mode=0o700)
        (root / 'report.json').write_text('{}')
        pipe = directory / name
        os.mkfifo(pipe)
        pipe.chmod(mode)
        return root, pipe

    def test_stopped_server_wake_pipe_is_recorded_as_skipped_and_the_rest_archived(self):
        with tempfile.TemporaryDirectory() as temp, patch('lib.matrix_archive.preflight'):
            root, pipe = self.cell(temp)
            name = pipe.relative_to(root).as_posix()
            result = matrix_archive.archive_joined(root, joined_report())
            receipt = json.loads((Path(temp) / 'EdDSA.archive.json').read_text())
            self.assertEqual(receipt['entries'][name], dict(kind='skipped-media-wake-pipe', mode=0o600))
            with tarfile.open(result['path']) as packed:
                names = packed.getnames()
            self.assertNotIn(name, names)
            self.assertEqual(set(names), set(receipt['entries']) - {name})
            self.assertFalse(root.exists())

    def test_every_other_special_file_still_refuses_and_keeps_the_original(self):
        for change in (dict(name='media-intent-v2'), dict(parent='state'), dict(parent='.connect-authority-short'),
                       dict(parent=self.AUTHORITY + '/nested'), dict(mode=0o640)):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as temp, \
                 patch('lib.matrix_archive.preflight'):
                root, pipe = self.cell(temp, **change)
                with self.assertRaisesRegex(ValueError, 'live or special resource: .*' + pipe.name):
                    matrix_archive.archive_joined(root, joined_report())
                self.assertTrue(pipe.exists())
        with tempfile.TemporaryDirectory() as temp, patch('lib.matrix_archive.preflight'):
            root, pipe = self.cell(temp)
            os.link(pipe, Path(temp) / 'second-name')
            with self.assertRaisesRegex(ValueError, 'live or special resource'):
                matrix_archive.archive_joined(root, joined_report())
        with tempfile.TemporaryDirectory(dir='/tmp') as temp:
            root, pipe = self.cell(temp)
            pipe.unlink()
            with socket.socket(socket.AF_UNIX) as server:
                # A Unix socket path is limited to 104 bytes on macOS.
                original = os.getcwd()
                os.chdir(pipe.parent)
                try:
                    server.bind(pipe.name)
                    os.chmod(pipe.name, 0o600)
                finally:
                    os.chdir(original)
                with self.assertRaisesRegex(ValueError, 'live or special resource'):
                    matrix_archive.inventory(root)

    def test_wake_pipe_with_a_live_reader_or_writer_refuses(self):
        with tempfile.TemporaryDirectory() as temp:
            root, pipe = self.cell(temp)
            reader = os.open(pipe, os.O_RDONLY | os.O_NONBLOCK)
            writer = os.open(pipe, os.O_WRONLY | os.O_NONBLOCK)
            os.close(reader)
            with self.assertRaisesRegex(ValueError, 'live or special resource'):
                matrix_archive.inventory(root)
            reader = os.open(pipe, os.O_RDONLY | os.O_NONBLOCK)
            os.close(writer)
            with self.assertRaisesRegex(ValueError, 'live or special resource'):
                matrix_archive.inventory(root)
            os.close(reader)
            self.assertEqual(len(matrix_archive.inventory(root)), 4)

    def test_wake_pipe_of_another_user_refuses(self):
        with tempfile.TemporaryDirectory() as temp:
            root, pipe = self.cell(temp)
            with patch.object(matrix_archive.os, 'getuid', return_value=os.getuid() + 1), \
                 self.assertRaisesRegex(ValueError, 'live or special resource'):
                matrix_archive.inventory(root)
            self.assertEqual(len(matrix_archive.inventory(root)), 4)

    def test_wake_pipe_never_replaces_the_owner_join(self):
        with tempfile.TemporaryDirectory() as temp:
            root, pipe = self.cell(temp)
            self.assertIsNone(matrix_archive.archive_joined(root, joined_report(joined=False)))
            self.assertTrue(pipe.exists())


class BuildAbortCustody(unittest.TestCase):
    def test_each_exited_build_is_joined_before_any_owner(self):
        for phase in ('compile', 'compile-independent-physical-media-peer', 'production-build'):
            with self.subTest(phase=phase):
                self.assertTrue(drain.original_owners_joined(build_abort_report(phase)))
        report = build_abort_report('production-build')
        report.update(client_network_removed=True,
                      cleanup_failures=[dict(stage='idle-resource-evidence', name='TypeError')])
        self.assertTrue(drain.original_owners_joined(report))

    def test_unproven_or_later_failures_still_stop_the_queue(self):
        native, browser = 'compile-independent-physical-media-peer', 'production-build'
        for phase, change in [
                (native, dict(peer_compile_exit_code='timeout')),
                (native, dict(peer_compile_exit_code=-9)),
                (native, dict(peer_compile_exit_code=None)),
                (native, dict(peer_compile_exit_code=True)),
                (native, dict(failure=dict(phase='seed-server'))),
                (native, dict(failure=None)),
                (native, dict(format='unknown')),
                (native, dict(passed=True)),
                (native, dict(servers=[dict(original_joined=False)])),
                (native, dict(native_programme_started=True)),
                (native, dict(source_inputs_unchanged=False)),
                (native, dict(native_process_profile={})),
                (native, dict(packet_capture=dict(owner_created=False))),
                (native, dict(network_namespace={})),
                (native, dict(remote_client_owner={})),
                (native, dict(failure_cleanup={})),
                (native, dict(physical_peer_startup={})),
                (browser, dict(compile_exit_code='timeout')),
                (browser, dict(compile_exit_code=-9)),
                (browser, dict(browser_owner_started=True)),
                (browser, dict(remote_client_owner={})),
                (browser, dict(host_packet_capture={})),
                (browser, dict(client_network_removed=False)),
                (browser, dict(cleanup_failures=[dict(stage='server', name='OSError')]))]:
            with self.subTest(phase=phase, change=change):
                report = build_abort_report(phase)
                report.update(change)
                self.assertFalse(drain.original_owners_joined(report))


def pre_programme_report():
    """The shape of the first post-migration run that stopped at materialize."""
    return dict(format='connect/transport-fixture-rehearsal/1', passed=False, source_inputs_unchanged=True,
                servers=[dict(name='seed-server', original_joined=True, original_pid=42, original_exit_code=0,
                              original_process_group_joined=True, original_forced=False)],
                native_programme_started=False, current_authority_started=False,
                public_control_owner_cleanup=dict(confirmed=True, owners_started=6, owners_joined=6),
                physical_peer_startup=dict(passed=True, exit_code=0, original_joined=True),
                failure=dict(phase='materialize', name='FixtureError', code='fixture-seed-asset'))


class PreProgrammeCustody(unittest.TestCase):
    def test_failure_before_the_programme_is_joined_by_its_servers_and_commands(self):
        self.assertTrue(drain.original_owners_joined(pre_programme_report()))
        for capture in (dict(owner_created=False), dict(owner_created=True, original_joined=True)):
            self.assertTrue(drain.original_owners_joined(dict(pre_programme_report(), packet_capture=capture)))

    def test_any_started_or_unrecorded_owner_still_stops_the_queue(self):
        unjoined = dict(name='seed-server', original_joined=False, original_pid=42, original_exit_code=None,
                        original_process_group_joined=False)
        for change in [
                dict(passed=True), dict(native_programme_started=True), dict(native_programme_started=None),
                dict(current_authority_started=True), dict(current_authority_started=None),
                dict(source_inputs_unchanged=False), dict(servers=[unjoined]), dict(servers=[]),
                dict(public_control_owner_cleanup=None),
                dict(public_control_owner_cleanup=dict(confirmed=False, owners_started=2, owners_joined=1)),
                dict(public_control_owner_cleanup=dict(confirmed=True, owners_started=2, owners_joined=1)),
                dict(failure_cleanup=dict(original_group_retired=False)),
                dict(failure_cleanup=dict(original_group_retired=True, forced=True)),
                dict(packet_capture=dict(owner_created=True, original_joined=False)),
                dict(native_process_profile={}), dict(conversation_control={}),
                dict(current_authority={}), dict(remote_client_owner={}), dict(network_namespace={})]:
            with self.subTest(change=change):
                self.assertFalse(drain.original_owners_joined(dict(pre_programme_report(), **change)))
        for field in ('current_authority_started', 'public_control_owner_cleanup'):
            missing = pre_programme_report()
            del missing[field]
            self.assertFalse(drain.original_owners_joined(missing), field)

    def test_joined_server_error_is_custody_but_never_a_build_abort(self):
        report = pre_programme_report()
        report['servers'][0].update(original_exit_code=1, original_joined=False)
        self.assertTrue(drain.original_owners_joined(report))
        self.assertFalse(report['passed'])
        # The runner asks this directly before it skips the guest payload.
        for phase in ('compile', 'production-build'):
            report = build_abort_report(phase)
            self.assertTrue(drain.build_abort_joined(report))
            report['servers'] = pre_programme_report()['servers']
            self.assertFalse(drain.build_abort_joined(report))


class DurableArchiveCustody(unittest.TestCase):
    def fixture(self,root,*,owners=True,stream_status=0,corrupt=False,forced=False,report=None):
        body=json.dumps(joined_report(owners,forced) if report is None else report).encode();report_sha=hashlib.sha256(body).hexdigest()
        packed=io.BytesIO()
        with tarfile.open(fileobj=packed,mode='w:gz') as archive:
            member=tarfile.TarInfo('evidence/media/rehearsal.json');member.size=len(body);archive.addfile(member,io.BytesIO(body))
        data=packed.getvalue();sha=hashlib.sha256(data).hexdigest()
        original=dict(device=1,inode=2,bytes=len(data),mode=0o600,mtime_ns=1000000000,ctime_ns=1000000000)
        receipt=dict(archive_sha256=sha,archive_bytes=len(data))
        calls=[]
        class Process:
            pid=2147483647
            returncode=stream_status
            def __init__(self,command,**kwargs):
                kwargs['stdout'].write(data+b'bad' if corrupt else data)
            def communicate(self,raw,timeout):return None,b''
        owner=drain.ArchiveDrain(root/'spool','/workspace/.local/g6-058-original','a'*40,popen=Process)
        def command(action,payload):
            calls.append(action)
            if action=='inspect':return dict(signature=original,receipt=receipt,member='evidence/media/rehearsal.json')
            self.assertEqual(action,'unlink');self.assertTrue((root/'spool/ubuntu24-arm64/local/native-quic/EdDSA.tar.durable.json').exists())
            return dict(original_archive_absent=True)
        owner.json_command=command
        payload=dict(run_directory=owner.run_directory,source_revision=owner.revision,archive_signature=original,
                     cell=dict(id='G6-058/ubuntu24-arm64/local/native-quic/EdDSA',execution=dict(component=dict(report_sha256=report_sha))))
        return owner,payload,calls,data

    def test_failed_media_with_real_joined_owners_is_retained_before_original_unlink(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);owner,payload,calls,data=self.fixture(root)
            result=owner.drain(payload);self.assertEqual(calls,['inspect','unlink'])
            copy=Path(result['host_archive']);self.assertEqual(copy.read_bytes(),data)
            self.assertEqual(copy.stat().st_mtime_ns,1000000000);self.assertEqual(stat.S_IMODE(copy.stat().st_mode),0o600)
            self.assertTrue(result['host_ack']['all_original_owners_joined']);self.assertEqual(len(owner.completed),1)
            # The functional failure is still the original report's value.
            with tarfile.open(copy,'r:gz') as archive:self.assertFalse(json.load(archive.extractfile('evidence/media/rehearsal.json'))['passed'])

    def test_stream_failure_keeps_vm_original_and_partial_host_copy(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp),stream_status=1)
            with self.assertRaises(RuntimeError):owner.drain(payload)
            self.assertEqual(calls,['inspect']);self.assertEqual(owner.completed,[])

    def test_wrong_archive_hash_never_acknowledges_or_unlinks(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp),corrupt=True)
            with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,['inspect'])

    def test_unjoined_original_owner_never_acknowledges_or_unlinks(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp),owners=False)
            with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,['inspect'])

    def test_forced_original_cleanup_is_not_natural_join_qualification(self):
        report=joined_report();report['servers']=[dict(original_joined=False,original_process_group_joined=True,
            original_exit_code=1,original_pid=42)]
        self.assertTrue(drain.original_owners_joined(report))
        report['servers'][0]['original_process_group_joined']=False
        self.assertFalse(drain.original_owners_joined(report))
        for field,value in [('browser_forced_cleanup',True),('client_network_removed',False),
                            ('owned_audio',dict(original_process_joined=False))]:
            report=joined_report();report[field]=value
            self.assertFalse(drain.original_owners_joined(report),field)
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp),forced=True)
            with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,['inspect'])

    def test_failed_nested_helper_is_archived_only_after_its_natural_original_anchor_physically_joins(self):
        report = joined_report()
        report['conversation_control']['all_observed_helpers_joined'] = False
        report['conversation_control']['capture_interpreter'] = dict(
            joined=True, forced=True, exit_code=None, signal='SIGKILL')
        report['native_process_profile'].update(
            format='connect/native-workload-process-profile/1',
            exit_code=1, failure=None, collection_complete=True)
        self.assertTrue(drain.original_owners_joined(report))
        with tempfile.TemporaryDirectory() as temp:
            owner, payload, calls, _ = self.fixture(Path(temp), report=report)
            result = owner.drain(payload)
            self.assertEqual(calls, ['inspect', 'unlink'])
            self.assertTrue(result['original_archive_absent'])
            with tarfile.open(result['host_archive'], 'r:gz') as archive:
                stored = json.load(archive.extractfile('evidence/media/rehearsal.json'))
            self.assertEqual(stored, report)
            self.assertFalse(stored['passed'])
            self.assertFalse(stored['conversation_control']['all_observed_helpers_joined'])
            self.assertTrue(stored['conversation_control']['capture_interpreter']['forced'])

    def test_failed_logical_helper_without_complete_physical_anchor_never_acknowledges(self):
        for field, value in [
                ('format', 'unknown'),
                ('original_supervisor_joined', False),
                ('original_workers_joined', False),
                ('forced', True),
                ('collection_complete', False),
                ('failure', 'unavailable'),
                ('exit_code', None),
                ('exit_code', True)]:
            with self.subTest(field=field, value=value):
                report = joined_report()
                report['conversation_control']['all_observed_helpers_joined'] = False
                report['native_process_profile'].update(
                    format='connect/native-workload-process-profile/1',
                    exit_code=1, failure=None, collection_complete=True)
                report['native_process_profile'][field] = value
                self.assertFalse(drain.original_owners_joined(report))
                with tempfile.TemporaryDirectory() as temp:
                    owner, payload, calls, _ = self.fixture(Path(temp), report=report)
                    with self.assertRaises(ValueError):
                        owner.drain(payload)
                    self.assertEqual(calls, ['inspect'])

    def test_failed_exact_destination_mtime_never_unlinks(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp))
            with patch.object(drain.os,'utime'):
                with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,['inspect'])

    def test_bounded_pending_queue_rejects_oversized_original(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp));payload['archive_signature']['bytes']=drain.MAX_PENDING_BYTES+1
            with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,['inspect'])

    def test_wrong_source_or_run_cannot_enter_drain(self):
        with tempfile.TemporaryDirectory() as temp:
            owner,payload,calls,_=self.fixture(Path(temp));payload['source_revision']='b'*40
            with self.assertRaises(ValueError):owner.drain(payload)
            self.assertEqual(calls,[])


class ExactRemoteRetirement(unittest.TestCase):
    def test_missing_durable_ack_keeps_original_even_when_report_is_closed(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp).resolve();path=root/'EdDSA.tar.gz';path.write_bytes(b'original');sidecar=root/'EdDSA.archive.json';sidecar.write_text('{}')
            observed=drain.signature(path);receipt=dict(archive_sha256=drain.digest(path))
            payload=dict(archive_signature=observed,sidecar_sha256=drain.digest(sidecar),durable_ack={},cell=dict(execution=dict(component=dict(report_sha256='a'*64))))
            with patch.object(drain,'validate_remote',return_value=(path,sidecar,receipt,'member',observed)):
                with self.assertRaises((KeyError,ValueError)):drain.remote_action('unlink',payload)
            self.assertEqual(path.read_bytes(),b'original');self.assertTrue(sidecar.exists())

    def test_changed_original_inode_never_uses_previous_custody_ack(self):
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp).resolve();path=root/'archive';path.write_bytes(b'original');sidecar=root/'receipt';sidecar.write_text('{}')
            observed=drain.signature(path);old=dict(observed,inode=observed['inode']+1)
            with patch.object(drain,'validate_remote',return_value=(path,sidecar,{},'member',observed)):
                with self.assertRaises(ValueError):drain.remote_action('unlink',dict(archive_signature=old,sidecar_sha256=drain.digest(sidecar)))
            self.assertTrue(path.exists())


class ActualRemoteReceiptGuards(unittest.TestCase):
    def original(self,temp):
        parent=Path(temp).resolve();root=parent/('g6-058-'+'c'*32);root.mkdir()
        directory=root/'cells/ubuntu24-arm64/local/native-quic';directory.mkdir(parents=True)
        archive=directory/'EdDSA.tar.gz';archive.write_bytes(b'small-original-archive')
        sha=drain.digest(archive);report_sha='d'*64
        cell=dict(id='G6-058/ubuntu24-arm64/local/native-quic/EdDSA',server='ubuntu24-arm64',network='local',
                  transport='native-quic',signing='EdDSA',status='failed',
                  verifier=dict(integrity=True,report_sha256=report_sha),
                  execution=dict(component=dict(report_sha256=report_sha),evidence_archive=dict(path=str(archive),
                      sha256=sha,bytes=archive.stat().st_size,verified_before_removal=True)))
        sidecar=directory/'EdDSA.archive.json';sidecar.write_text(json.dumps(dict(archive_sha256=sha,
            archive_bytes=archive.stat().st_size,verified_before_removal=True,
            entries={'evidence/media/rehearsal.json':dict(sha256=report_sha)})))
        (root/'matrix.json').write_text(json.dumps(dict(source_revision='a'*40,cells=[cell])))
        payload=dict(run_directory=str(root),source_revision='a'*40,cell=cell,
                     archive_signature=drain.signature(archive),sidecar_sha256=drain.digest(sidecar))
        ack=dict(sha256=sha,bytes=archive.stat().st_size,mode=payload['archive_signature']['mode'],
                 mtime_ns=payload['archive_signature']['mtime_ns'],host_file_synchronized=True,
                 host_directory_synchronized=True,original_stream_joined=True,all_original_owners_joined=True,
                 host_report_sha256=report_sha)
        return parent,root,archive,sidecar,payload,ack

    def test_actual_guard_preserves_sidecar_and_terminal_failed_cell_after_exact_unlink(self):
        with tempfile.TemporaryDirectory() as temp:
            parent,root,archive,sidecar,payload,ack=self.original(temp);matrix=(root/'matrix.json').read_bytes()
            with patch.object(drain,'RUN_PARENT',parent):result=drain.remote_action('unlink',dict(payload,durable_ack=ack))
            self.assertTrue(result['original_archive_absent']);self.assertFalse(archive.exists())
            self.assertTrue(sidecar.exists());self.assertEqual((root/'matrix.json').read_bytes(),matrix)
            self.assertTrue(sidecar.with_name('EdDSA.archive.custody-pre.json').exists())

        # A dangling replacement is present even though Path.exists is false.
        with tempfile.TemporaryDirectory() as temp:
            parent,root,archive,sidecar,payload,ack=self.original(temp)
            original_unlink=Path.unlink;replacement=root/'replacement-target-missing'
            def replace_after_unlink(path,*args,**kwargs):
                original_unlink(path,*args,**kwargs)
                if path==archive:path.symlink_to(replacement)
            with patch.object(drain,'RUN_PARENT',parent),patch.object(Path,'unlink',new=replace_after_unlink),self.assertRaises(ValueError):
                drain.remote_action('unlink',dict(payload,durable_ack=ack))
            self.assertTrue(archive.is_symlink());self.assertFalse(archive.exists())
            self.assertEqual(os.readlink(archive),str(replacement))
            post=json.loads(sidecar.with_name('EdDSA.archive.custody-post.json').read_text())
            self.assertFalse(post['original_archive_absent']);self.assertTrue(post['original_replacement_preserved'])

    def test_changed_terminal_dictionary_or_receipt_blocks_exact_retirement(self):
        for changed in ('cell','sidecar','owner-ack','raw-replacement'):
            with self.subTest(changed=changed),tempfile.TemporaryDirectory() as temp:
                parent,root,archive,sidecar,payload,ack=self.original(temp)
                if changed=='cell':payload['cell']['status']='passed'
                elif changed=='sidecar':sidecar.write_text('{}')
                elif changed=='owner-ack':ack['all_original_owners_joined']=False
                else:(archive.parent/'EdDSA').symlink_to(root/'missing-raw-target')
                with patch.object(drain,'RUN_PARENT',parent),self.assertRaises((ValueError,KeyError)):
                    drain.remote_action('unlink',dict(payload,durable_ack=ack))
                self.assertTrue(archive.exists())


class OriginalArchiveCreation(unittest.TestCase):
    def test_mac_browser_scratch_preserves_unjoined_original_then_archives_exact_joined_tree(self):
        from lib import matrix_archive
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp).resolve()
            scratch = root / 'g6058-browser-run'
            scratch.mkdir(mode=0o700)
            spool = root / 'durable' / '.local' / 'private'
            spool.mkdir(parents=True)
            runtime = scratch / '.local'
            cycle = runtime / 'browser' / 'cycles' / 'cycle-1'
            cycle.mkdir(mode=0o700, parents=True)
            (runtime / 'connect').write_bytes(b'release executable')
            (runtime / 'sqlite3').write_bytes(b'closed fixture state')
            (cycle / 'authority-1-request.json').write_bytes(b'original authority marker')
            (cycle / 'resources-baseline.json').write_bytes(b'original resource marker')
            report = dict(format='connect/browser-matrix-component/1', server_platform='macos-arm64',
                          network_profile='local', mac_local_scratch={'directory': str(scratch)},
                          browser_owner_started=True, browser_owner_joined=False,
                          packet_capture={'original_joined': True}, servers=[{'original_joined': True}])
            with self.assertRaisesRegex(ValueError, 'Separate durable'):
                matrix_archive.archive_browser_scratch(scratch, spool, report)
            with patch.object(matrix_archive, 'volume', return_value={'device': scratch.stat().st_dev + 1}), \
                    patch.object(matrix_archive, 'local_spool_admission') as preflight:
                self.assertIsNone(matrix_archive.archive_browser_scratch(scratch, spool, report))
                preflight.assert_not_called()
                self.assertTrue(scratch.exists())
                self.assertFalse((spool / 'runtime-scratch.tar.gz').exists())
                report['browser_owner_joined'] = True
                saved = matrix_archive.archive_browser_scratch(scratch, spool, report)
                preflight.assert_called_once()
                self.assertEqual(preflight.call_args.args[0], spool)
            self.assertTrue(saved['verified_before_removal'])
            self.assertFalse(scratch.exists())
            with tarfile.open(saved['path'], 'r:gz') as packed:
                self.assertEqual(packed.extractfile('.local/connect').read(), b'release executable')
                self.assertEqual(packed.extractfile('.local/sqlite3').read(), b'closed fixture state')
                for name, expected in [
                    ('authority-1-request.json', b'original authority marker'),
                    ('resources-baseline.json', b'original resource marker'),
                ]:
                    member = '.local/browser/cycles/cycle-1/' + name
                    self.assertEqual(packed.extractfile(member).read(), expected)
            receipt = json.loads((spool / 'runtime-scratch.archive.json').read_text())
            self.assertEqual(receipt['archive_sha256'], saved['sha256'])

    def test_joined_nonzero_exit_and_hardlink_contents_are_durable_without_changing_failure(self):
        from lib import matrix_archive
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp).resolve();directory=root/'cell';(directory/'evidence/media').mkdir(parents=True)
            report=joined_report();report['servers']=[dict(original_joined=False,original_process_group_joined=True,
                original_exit_code=1,original_pid=42)]
            report_path=directory/'evidence/media/rehearsal.json';report_path.write_text(json.dumps(report))
            first=directory/'sealed-a';first.write_bytes(b'exact-original-binary');os.link(first,directory/'sealed-b')
            def before_archive(path,required):
                self.assertEqual(path,directory);self.assertTrue(directory.exists())
                self.assertFalse((root/'cell.tar.gz').exists());self.assertGreater(required,0)
            with patch.object(matrix_archive,'preflight',side_effect=before_archive) as admission:
                result=matrix_archive.archive_joined(directory,report)
            self.assertFalse(directory.exists());self.assertTrue(result['verified_before_removal'])
            admission.assert_called_once()
            with tarfile.open(result['path'],'r:gz') as archive:
                self.assertTrue(archive.getmember('sealed-a').isfile());self.assertTrue(archive.getmember('sealed-b').isfile())
                self.assertEqual(archive.extractfile('sealed-a').read(),archive.extractfile('sealed-b').read())
                saved=json.load(archive.extractfile('evidence/media/rehearsal.json'))
            self.assertFalse(saved['passed']);self.assertEqual(saved['servers'][0]['original_exit_code'],1)
            self.assertTrue((root/'cell.archive.json').exists())

    def scratch(self, temporary, joined=True):
        root = Path(temporary).resolve()
        directory = root / 'g6058-native-run' / '.local'
        directory.mkdir(mode=0o700, parents=True)
        path = directory / 'evidence/media/rehearsal.json'
        path.parent.mkdir(parents=True)
        report = dict(joined_report(joined), source_revision='a'*40, network_profile='local',
                      host={'platform': 'macos-arm64'}, mac_local_scratch={'directory': str(directory)})
        report['conversation_control']['all_observed_helpers_joined'] = joined
        body = json.dumps(report).encode()
        path.write_bytes(body)
        path.chmod(0o600)
        spool = root / 'external' / '.local'
        spool.mkdir(parents=True)
        return directory, spool / 'native-es256', body

    def test_native_scratch_is_retired_after_verified_external_archive_and_sidecar(self):
        from lib import matrix_archive
        with tempfile.TemporaryDirectory() as temp:
            directory, destination, body = self.scratch(temp)
            payload = directory / 'wire.bin'
            payload.write_bytes(b'original owner capture')
            spool = dict(device=directory.stat().st_dev+1, free_bytes=50*1024**3, available_inodes=10000)
            with patch.object(matrix_archive, 'volume', return_value=spool) as observe:
                receipt = matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
            observe.assert_called_once_with(destination.parent)
            self.assertFalse(directory.exists())
            with tarfile.open(receipt['path'], 'r:gz') as archive:
                self.assertEqual(archive.extractfile('evidence/media/rehearsal.json').read(), body)
                self.assertEqual(archive.extractfile('wire.bin').read(), b'original owner capture')
            sidecar = json.loads(destination.with_suffix('.archive.json').read_text())
            self.assertEqual(sidecar['archive_sha256'], receipt['sha256'])

    def test_slow_archive_flush_preserves_original_until_durable_receipt(self):
        from lib import matrix_archive
        with tempfile.TemporaryDirectory() as temp:
            directory, destination, body = self.scratch(temp)
            entered, release = threading.Event(), threading.Event()
            result, failures = [], []
            actual_sync = matrix_archive.sync_file

            def delayed_sync(fd):
                entered.set()
                if not release.wait(5):
                    raise TimeoutError('test did not release delayed archive flush')
                return actual_sync(fd)

            def archive():
                try:
                    result.append(matrix_archive.archive_native_scratch(directory, destination, 'a'*40))
                except BaseException as error:
                    failures.append(error)

            spool = dict(device=directory.stat().st_dev+1, free_bytes=50*1024**3, available_inodes=10000)
            with patch.object(matrix_archive, 'volume', return_value=spool), \
                    patch.object(matrix_archive, 'sync_file', side_effect=delayed_sync):
                worker = threading.Thread(target=archive)
                worker.start()
                try:
                    self.assertTrue(entered.wait(5))
                    self.assertEqual((directory / 'evidence/media/rehearsal.json').read_bytes(), body)
                    self.assertFalse(destination.with_suffix('.archive.json').exists())
                    self.assertEqual(result, [])
                finally:
                    release.set()
                    worker.join(timeout=5)
            self.assertFalse(worker.is_alive())
            self.assertEqual(failures, [])
            self.assertEqual(len(result), 1)
            self.assertFalse(directory.exists())
            with tarfile.open(result[0]['path'], 'r:gz') as archive:
                self.assertEqual(archive.extractfile('evidence/media/rehearsal.json').read(), body)

    def test_native_scratch_archives_enrollment_abort_only_after_original_server_joins(self):
        from lib import matrix_archive
        for outcome in ('joined', 'started-programme', 'started-capture', 'forced-server',
                        'missing-server-join', 'late-failure'):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as temp:
                directory, destination, original = self.scratch(temp)
                report = json.loads(original)
                del report['conversation_control'], report['native_process_profile']
                if outcome != 'started-capture':
                    report.pop('packet_capture', None)
                report.update(passed=False, native_programme_started=outcome == 'started-programme',
                              source_inputs_unchanged=True, executables_unchanged=True,
                              failure=dict(phase='public-sdk-conversation-control' if outcome == 'late-failure'
                                           else 'actor-enrollment'))
                report['servers'] = [dict(original_pid=40+i, original_exit_code=0, original_forced=False,
                                          original_process_group_joined=True) for i in range(2)]
                if outcome == 'forced-server':
                    report['servers'][1]['original_forced'] = True
                if outcome == 'missing-server-join':
                    report['servers'][1]['original_process_group_joined'] = False
                path = directory / 'evidence/media/rehearsal.json'
                path.write_text(json.dumps(report))
                spool = dict(device=directory.stat().st_dev+1, free_bytes=50*1024**3, available_inodes=10000)
                with patch.object(matrix_archive, 'volume', return_value=spool):
                    if outcome == 'joined':
                        receipt = matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(receipt['verified_before_removal'])
                        self.assertFalse(directory.exists())
                    else:
                        with self.assertRaisesRegex(ValueError, 'original owner joins required'):
                            matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(path.exists())

    def test_native_scratch_accepts_only_a_joined_startup_probe_before_any_media_owners(self):
        from lib import matrix_archive
        for state in ('joined', 'unjoined', 'server-present', 'capture-present'):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as temp:
                directory, destination, original = self.scratch(temp)
                report = json.loads(original)
                for key in ('packet_capture', 'conversation_control', 'native_process_profile'):
                    report.pop(key, None)
                report.update(passed=False, native_programme_started=False,
                              source_inputs_unchanged=True, executables_unchanged=True,
                              failure=dict(phase='mac-native-physical-peer-startup'),
                              servers=[] if state != 'server-present' else [{}],
                              physical_peer_startup=dict(passed=False, exit_code='timeout',
                                                         original_joined=state != 'unjoined'))
                if state == 'capture-present':
                    report['packet_capture'] = {'owner_created': True}
                path = directory / 'evidence/media/rehearsal.json'
                path.write_text(json.dumps(report))
                spool = dict(device=directory.stat().st_dev + 1, free_bytes=50 * 1024**3,
                             available_inodes=10000)
                with patch.object(matrix_archive, 'volume', return_value=spool):
                    if state == 'joined':
                        receipt = matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(receipt['verified_before_removal'])
                    else:
                        with self.assertRaisesRegex(ValueError, 'original owner joins required'):
                            matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(path.exists())

    def test_native_scratch_archives_an_exited_build_but_keeps_a_timed_out_one(self):
        from lib import matrix_archive
        for exit_code in (101, 'timeout'):
            with self.subTest(exit_code=exit_code), tempfile.TemporaryDirectory() as temp:
                directory, destination, original = self.scratch(temp)
                scratch = json.loads(original)
                report = build_abort_report()
                report.update({key: scratch[key] for key in ('host', 'network_profile', 'mac_local_scratch')},
                              peer_compile_exit_code=exit_code)
                path = directory / 'evidence/media/rehearsal.json'
                path.write_text(json.dumps(report))
                spool = dict(device=directory.stat().st_dev + 1, free_bytes=50 * 1024**3,
                             available_inodes=10000)
                with patch.object(matrix_archive, 'volume', return_value=spool):
                    if exit_code == 101:
                        receipt = matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(receipt['verified_before_removal'])
                        self.assertFalse(directory.exists())
                    else:
                        with self.assertRaisesRegex(ValueError, 'original owner joins required'):
                            matrix_archive.archive_native_scratch(directory, destination, 'a'*40)
                        self.assertTrue(path.exists())

    def test_native_scratch_keeps_exact_original_on_unjoined_storage_and_publish_failure(self):
        from lib import matrix_archive
        for outcome in ('unjoined','wrong-candidate','same-device','no-space','archive-sidecar'):
            with self.subTest(outcome=outcome), tempfile.TemporaryDirectory() as temp:
                directory, destination, original = self.scratch(temp, joined=outcome != 'unjoined')
                device = directory.stat().st_dev + (outcome != 'same-device')
                spool = dict(device=device, free_bytes=0 if outcome == 'no-space' else 50*1024**3,
                             available_inodes=10000)
                revision = ('b' if outcome == 'wrong-candidate' else 'a')*40
                with patch.object(matrix_archive, 'volume', return_value=spool):
                    if outcome != 'archive-sidecar':
                        with self.assertRaises(ValueError):
                            matrix_archive.archive_native_scratch(directory, destination, revision)
                    else:
                        with patch.object(matrix_archive, 'atomic_json', side_effect=OSError('disk full')):
                            with self.assertRaises(OSError):
                                matrix_archive.archive_native_scratch(directory, destination, revision)
                    self.assertEqual((directory / 'evidence/media/rehearsal.json').read_bytes(), original)
                    self.assertFalse(destination.with_suffix('.archive.json').exists())
                    if outcome == 'archive-sidecar':
                        matrix_archive.archive_native_scratch(directory, destination, revision)
                        self.assertFalse(directory.exists())
