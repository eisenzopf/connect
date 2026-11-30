"""Whole-window custody and actual independent codec calibration; no transport."""
import base64
import hashlib
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'scripts'))
from lib.package_environment import fixture_environment
from lib.transport_av import opus_packets, ivf_frames, decode_completed, marker_profile
from lib.transport_moving_av import audio_decode, video_decode, timeline, rows, summarize, marker_alignment, arrival_marker_edges, audio_marker_edges, original_audio_quantum, native_cut_membership
from lib.transport_movement_profile import MOVE_START_OFFSETS_MS, MOVES_PER_SESSION, TOTAL_MOVES, MOVEMENT_PROFILE, MOVEMENT_PROFILE_SHA256
from lib.media_transition_coverage import transition_coverage, clean_bin_durations


class MovingAudioIdentity(unittest.TestCase):
    def test_authored_gain_drop_cannot_mask_an_actual_wrong_tone(self):
        from lib.transport_moving_av import audio_identity_block, FREQUENCIES

        def tone(hz, packet, peak):
            return [peak * math.sin(2 * math.pi * hz * (packet*120 + i) / 6000)
                    for i in range(120)]

        for index, expected in enumerate(FREQUENCIES):
            reference = [tone(expected, packet, .7 if packet < 2 else .05)
                         for packet in range(5)]
            self.assertTrue(audio_identity_block(reference, index))
            self.assertFalse(audio_identity_block([[0]*120 for _ in range(5)], index))
            for wrong in set(FREQUENCIES) - {expected}:
                for packet in range(5):
                    for peak in (.05, .7):
                        with self.subTest(expected=expected, wrong=wrong, packet=packet, peak=peak):
                            mixed = reference.copy()
                            mixed[packet] = tone(wrong, packet, peak)
                            self.assertFalse(audio_identity_block(mixed, index))


class TransitionCoverage(unittest.TestCase):
    def coverage(self, times, cuts):
        return transition_coverage(times, cuts, start_ms=0, end_ms=2000,
            frame_ms=20, minimum_gap_ms=50)

    def test_actual_contract_bounded_gap_requires_one_exact_public_cut(self):
        for duration in (100, 400, 1000):
            report=self.coverage([20,40,40+duration,1500],[dict(id='original',atMs=80)])
            self.assertEqual(len(report['transitions']),1)
            self.assertEqual(report['transitions'][0]['interruption_ms'],duration)
            self.assertEqual(report['transition_missing_ms'],duration-20)
        self.assertEqual(self.coverage([20,40,1041,1500],
            [dict(id='original',atMs=80)])['transitions'],[])

    def test_unbound_ambiguous_and_window_edge_gaps_remain_clean_failures(self):
        for times,cuts in [([20,40,440,1500],[]),
                ([20,40,440,1500],[dict(id='original',atMs=800)]),
                ([20,40,440,1500],[dict(id='a',atMs=100),dict(id='b',atMs=200)]),
                ([400,420,1500],[dict(id='original',atMs=200)])]:
            report=self.coverage(times,cuts)
            self.assertEqual(report['transitions'],[])
            self.assertGreater(report['maximum_clean_gap_ms'],200)
        report=self.coverage([20,40,440,1500],[dict(id='original',atMs=200)])
        self.assertEqual(clean_bin_durations(report,0,2),[620,1000])

    def test_unknown_duplicate_disordered_cuts_and_invalid_arrivals_refuse(self):
        for cuts in [[dict(id='a',atMs=800),dict(id='a',atMs=900)],
                [dict(id='a',atMs=900),dict(id='b',atMs=800)],
                [dict(id='a',atMs=float('nan'))]]:
            with self.subTest(cuts=cuts),self.assertRaises(ValueError):
                self.coverage([20,40,440],cuts)
        for times in [[40,20],[-1],[float('inf')],[True]]:
            with self.subTest(times=times),self.assertRaises(ValueError):
                self.coverage(times,[])

    def test_native_summary_keeps_raw_missing_media_and_source_refusals(self):
        route=dict(index=0,peer_index=3,excluded_rows={},received_clocks={'audio':1,'video':1},
            audio_cuts=[dict(id='original',atMs=15100)],video_cuts=[dict(id='original',atMs=15100)])
        audio=[dict(row=dict(elapsed_ms=2000+i*20,sequence=i,timestamp=i*960,ssrc=7,original_programme_audio_quantum=i),level=.05)
            for i in range(3000) if not 15000<=2000+i*20<15400]
        video=[dict(row=dict(elapsed_ms=2000+i*1000/30,timestamp=i*3000),level=0,hash=str(i),wrong_source=0)
            for i in range(1800) if not 15000<=2000+i*1000/30<15400]
        histories=[dict(measurements=audio,bad_identity_blocks=0,measured_samples=len(audio)*960)]
        videos=[dict(measurements=video,undecodable_frames=0)]
        # This control isolates coverage. Real codec/onset controls above and
        # below this class independently verify the unchanged sync interpreter.
        with patch('lib.transport_moving_av.marker_alignment',return_value={'status':'passed'}) as sync:
            report=summarize(route,histories,videos)
            self.assertTrue(report['passed'])
            self.assertEqual(report['audio']['decoded_seconds'],59.6)
            self.assertGreater(report['audio']['maximum_arrival_gap_ms'],200)
            self.assertLess(min(report['video']['frames_by_observation_second']),24)
            sync.assert_called_once_with(histories,videos)
            route['audio_cuts']=[]
            self.assertFalse(summarize(route,histories,videos)['passed'])
            route['audio_cuts']=[dict(id='original',atMs=15100)]
            video[0]['wrong_source']=1
            self.assertFalse(summarize(route,histories,videos)['passed'])


class NativeSourceIdentity(unittest.TestCase):
    def test_original_sr_identity_preserves_wrap_and_never_changes_row_times(self):
        origin=1800000000000000;ntp=(origin*(1<<32))//1000000+(2208988800<<32)
        row=dict(ssrc=7,timestamp=800,elapsed_ms=123.456);before=dict(row)
        reports=[dict(ssrc=7,ntp=str(ntp),rtp=2**32-160)]
        self.assertEqual(original_audio_quantum(row,reports,origin),1);self.assertEqual(row,before)
        self.assertIsNone(original_audio_quantum(row,[],origin));self.assertIsNone(original_audio_quantum(row,[dict(reports[0],ssrc=8)],origin))
        self.assertIsNone(original_audio_quantum(row,reports+[dict(reports[0],rtp=(reports[0]['rtp']-960)%2**32)],origin))
        with self.assertRaisesRegex(ValueError,'ambiguous'):
            original_audio_quantum(dict(row,timestamp=(reports[0]['rtp']+2**31)%2**32),reports,origin)
        self.assertIsNone(original_audio_quantum(row,reports,origin+62000000))
        for raw in ['+1','01',' 1','1.0','-1']:
            with self.subTest(raw=raw),self.assertRaises(ValueError):original_audio_quantum(row,[dict(reports[0],ntp=raw)],origin)
        with self.assertRaises(ValueError):original_audio_quantum(row,reports,-1)

    def test_native_cut_never_accepts_crossed_fragment_or_foreign_physical_history(self):
        import copy
        cut=dict(stream_id='a',stream_local_id=1,stream_generation=1,physical_incarnation='a'*32,sequence_space='native-outer-u32',public_sequence_floor=4,cursor_ordinal=4,submission_observed=False)
        capture=dict(native_activation=dict(profile='connect/native-public-sequence-cut/1',audience=dict(scope='public',streams=[cut])))
        row=dict(stream_id='a',stream_generation=1,native_physical_incarnation='a'*32,native_datagram_sequences=[4])
        self.assertTrue(native_cut_membership(capture,row));self.assertFalse(native_cut_membership(capture,dict(row,native_datagram_sequences=[3])))
        for patch in [dict(native_datagram_sequences=[3,4]),dict(native_datagram_sequences=[4,4]),dict(native_datagram_sequences=[2**31]),dict(native_physical_incarnation='b'*32),dict(stream_generation=2)]:
            with self.subTest(patch=patch),self.assertRaises(ValueError):native_cut_membership(capture,dict(row,**patch))
        private=copy.deepcopy(capture);private['native_activation']['audience']['scope']='private-consultation'
        with self.assertRaises(ValueError):native_cut_membership(private,row)


class MovingArrivalGroups(unittest.TestCase):
    @staticmethod
    def audio_packets(levels, arrivals):
        return [dict(level=level, row=dict(elapsed_ms=arrival, ssrc=7,
                    sequence=(65530 + n) % 2**16, timestamp=(2**32 - 4800 + 960*n) % 2**32))
                for n, (level, arrival) in enumerate(zip(levels, arrivals))]

    def test_original_contiguous_audio_late_arrival_preserves_real_pulse_time(self):
        levels = [.035] * 13 + [.344, .494, .494]
        arrivals = [20*n for n in range(12)] + [279.43, 282.16, 300.07, 302.33]
        result = audio_marker_edges(self.audio_packets(levels, arrivals))
        self.assertEqual(result['edges_seconds'], [282.16 / 1000])
        self.assertEqual(result['missing_intervals'], 0)

    def test_single_original_high_transient_cannot_count_as_cadence_pulse(self):
        levels = [.035] * 13 + [.058, .049] + [.035] * 14 + [.344, .494]
        result = audio_marker_edges(self.audio_packets(levels, [20*n for n in range(len(levels))]))
        self.assertEqual(result['edges_seconds'], [.58])
        self.assertEqual(result['unproven_onsets'], 1)

    def test_audio_loss_at_pulse_cannot_borrow_the_preceding_quiet_run(self):
        levels = [.035] * 13 + [.344, .494, .494]
        packets = self.audio_packets(levels, [20*n for n in range(len(levels))])
        del packets[12]
        result = audio_marker_edges(packets)
        self.assertEqual(result['edges_seconds'], [])
        self.assertEqual(result['missing_intervals'], 1)
        self.assertEqual(result['unproven_onsets'], 1)

    def test_equal_arrivals_establish_one_onset_without_retiming(self):
        times=[i*.02 for i in range(12)]+[.24,.24]
        result=arrival_marker_edges([.03]*12+[.7,.7],times,low=.045,high=.055,max_gap=.05)
        self.assertEqual(result['edges_seconds'],[.24])
        self.assertEqual(result['tied_arrival_groups'],1)
        self.assertEqual(result['ambiguous_arrival_groups'],0)
        self.assertEqual(times[-2:],[.24,.24])

    def test_mixed_simultaneous_regions_cannot_prove_onset_or_carry_rearm(self):
        times=[i*.02 for i in range(12)]+[.24,.24,.26]+[.28+i*.02 for i in range(12)]+[.52]
        result=arrival_marker_edges([.03]*12+[.03,.7,.7]+[.03]*12+[.7],times,
            low=.045,high=.055,max_gap=.05)
        self.assertEqual(result['edges_seconds'],[.52])
        self.assertEqual(result['ambiguous_arrival_groups'],1)
        self.assertGreaterEqual(result['unproven_onsets'],2)

    def test_regression_nonfinite_and_invalid_hidden_group_values_still_refuse(self):
        for levels,times in [([.03,.7],[.1,.09]),([.03,float('nan')],[.1,.1]),
                ([.03,-1],[.1,.1]),([.03],[float('inf')])]:
            with self.subTest(levels=levels,times=times),self.assertRaises(ValueError):
                arrival_marker_edges(levels,times,low=.045,high=.055,max_gap=.05)


class MovingCustody(unittest.TestCase):
    def setUp(self):
        (ROOT/'.local').mkdir(exist_ok=True)
        self.temp=tempfile.TemporaryDirectory(dir=ROOT/'.local',prefix='moving-codec-')
        self.directory=Path(self.temp.name);self.metadata={'original_capture_sha256':[]}
        peers=[3,0,1,2,5,4];origin=1800000000000000
        streams=[{'audio':f'audio-{i}','video':f'video-{i}','data':f'data-{i}'} for i in range(6)]
        bundle=dict(format='connect/physical-movement-segments/1',original_move_records_bound=TOTAL_MOVES,reliable_data_exchanges_bound=TOTAL_MOVES,
            movement_profile=MOVEMENT_PROFILE,movement_profile_sha256=MOVEMENT_PROFILE_SHA256,scheduled_start_offsets_ms=list(MOVE_START_OFFSETS_MS),
            program_start_unix_us=origin,original_connection_ids=[f'original-{i}' for i in range(6)],original_stream_ids=streams,segments=[])
        def packet(at,stream=None):
            return dict(elapsed_ms=at,timestamp=int(at*48),ssrc=7,payload='AQ==',**({'stream_id':stream,'key':True} if stream else {}))
        for receiver,peer in enumerate(peers):
            captured=dict(format='connect/native-av-received/1',index=receiver,peer_index=peer,connection_id=f'original-{receiver}',
                session_index=int(receiver>=4),generation=1,original_audio_stream_id=streams[receiver]['audio'],initial_video_stream_id=streams[peer]['video'],
                unix_start_ms=origin//1000,audio=[packet(at) for at in [1000,2050,4050,60000]],
                video=[packet(at,streams[peer]['video']) for at in [1000,2050,4050,60000]],clock_reports={'audio':[],'video':[]})
            path=self.directory/f'received-{receiver}.json';path.write_text(json.dumps(captured));path.chmod(0o600)
            self.metadata['original_capture_sha256'].append(hashlib.sha256(path.read_bytes()).hexdigest())
        for receiver in (0,4):
            peer=peers[receiver]
            for ordinal in range(MOVES_PER_SESSION):
                start=MOVE_START_OFFSETS_MS[ordinal]+1000
                arrivals=[start+100, MOVE_START_OFFSETS_MS[ordinal+1]+1100 if ordinal+1 < MOVES_PER_SESSION else 61000]
                capture=dict(format='connect/physical-av-segment/3',program_start_unix_us=origin,root_completed_observed_programme_us=start*1000,
                    audio=[dict(ssrc=7,rows=[packet(at, f'physical-audio-{receiver}-{ordinal}') for at in arrivals])],
                    video=[dict(ssrc=7,rows=[packet(at,streams[peer]['video']) for at in arrivals])],clock_reports={'audio':[],'video':[]})
                capture['native_activation']=dict(profile='connect/native-public-sequence-cut/1',operation_record_id=f'record-{receiver}-{ordinal}',operation_id=f'move-{receiver}-{ordinal}',source_connection_id=f'original-{receiver}' if ordinal==0 else f'candidate-{receiver}-{ordinal-1}',target_connection_id=f'candidate-{receiver}-{ordinal}',target_generation=ordinal+2,stream_revision=3,audience=dict(scope='public',streams=[dict(stream_id=f'physical-audio-{receiver}-{ordinal}' if medium=='audio' else streams[peer]['video'],stream_local_id=7 if medium=='audio' else 9,stream_generation=1,physical_incarnation=('a' if medium=='audio' else 'b')*32,sequence_space='native-outer-u32',public_sequence_floor=1,cursor_ordinal=1,submission_observed=False) for medium in ('audio','video')]))
                capture['decoder_context']=dict(profile='connect/native-retained-private-context/1',
                    connection_id=f'candidate-{receiver}-{ordinal}',source_generation=ordinal+1,target_generation=ordinal+2,
                    decoder_started_programme_us=(start-1000)*1000,audio_stream_id=f'physical-audio-{receiver}-{ordinal}',
                    video_stream_id=streams[peer]['video'],audio_ssrc=7,video_epoch=None,video_stream_generation=1)
                for medium in ('audio','video'):
                    for item in capture[medium][0]['rows']:
                        item.update(decoder_context_only=False,connection_generation=ordinal+2,stream_generation=1,native_datagram_sequences=[1+capture[medium][0]['rows'].index(item)],native_physical_incarnation=('a' if medium=='audio' else 'b')*32)
                bundle['segments'].append(dict(operation_id=f'move-{receiver}-{ordinal}',source_index=receiver,ordinal=ordinal,connection_id=f'candidate-{receiver}-{ordinal}',
                    scheduled_start_ms=MOVE_START_OFFSETS_MS[ordinal],actual_start_ms=MOVE_START_OFFSETS_MS[ordinal]+100,
                    published_stream_ids=dict(audio=f'physical-audio-{receiver}-{ordinal}',video=f'physical-video-{receiver}-{ordinal}'),capture=capture,
                    reliable_data=dict(original_data_messages_bound=2)))
        self.bundle=bundle;self.save()

    def save(self):
        path=self.directory/'movement-segments.json';path.write_text(json.dumps(self.bundle));path.chmod(0o600)
        self.metadata['sha256']=hashlib.sha256(path.read_bytes()).hexdigest()

    def tearDown(self):self.temp.cleanup()

    def test_original_and_four_physical_captures_use_public_membership_without_retiming(self):
        bundle,routes=timeline(self.directory,self.metadata)
        self.assertEqual(len(bundle['segments']),4);self.assertEqual(len(routes),6)
        for index in (0,4):
            audio=[h for h in routes[index]['histories'] if h['medium']=='audio']
            self.assertEqual(len(audio),3)
            self.assertEqual(sum(len(h['selected_indices']) for h in audio),7)
            self.assertEqual(audio[0]['rows'][0]['elapsed_ms'],1000,'actual warmup initializes only its own decoder')
            self.assertEqual(audio[0]['selected_indices'],[1,2,3])
            self.assertEqual(audio[1]['rows'][0]['elapsed_ms'],16100)
            self.assertEqual(audio[1]['selected_indices'],[0,1])
            self.assertGreater(routes[index]['excluded_rows']['audio'],0)

    def test_missing_roots_wrong_original_bindings_and_changed_capture_bytes_fail_before_decoder(self):
        self.bundle['segments'][1]['capture']['root_completed_observed_programme_us']=16000000
        self.save()
        with self.assertRaises(ValueError):timeline(self.directory,self.metadata)
        self.bundle['segments'][1]['capture']['root_completed_observed_programme_us']=41000000
        self.save();path=self.directory/'received-0.json';path.write_bytes(path.read_bytes()+b' ')
        with self.assertRaisesRegex(ValueError,'digest'):timeline(self.directory,self.metadata)

    def test_unlabelled_precompletion_audio_cannot_initialize_an_independent_decoder(self):
        self.bundle['segments'][0]['capture']['audio'][0]['rows'][0]['native_datagram_sequences']=[0]
        self.save()
        with self.assertRaisesRegex(ValueError,'public packet membership'):timeline(self.directory,self.metadata)

    def test_actual_private_context_warms_only_same_history_and_never_enters_selected_indices(self):
        import copy
        capture=self.bundle['segments'][0]['capture'];cut=capture['root_completed_observed_programme_us']/1000
        audio=copy.deepcopy(capture['audio'][0]['rows'][0]);audio.update(elapsed_ms=cut-20,timestamp=int((cut-20)*48),decoder_context_only=True,native_datagram_sequences=[0])
        capture['audio'][0]['rows'].insert(0,audio)
        epoch=dict(epoch='1'*32,incarnation='2'*32,revision=1,ssrc=7,first_sequence=0,first_timestamp=int((cut-30)*48))
        video=copy.deepcopy(capture['video'][0]['rows'][0]);video.update(elapsed_ms=cut-30,timestamp=epoch['first_timestamp'],
            decoder_context_only=True,native_datagram_sequences=[0],video_epoch=epoch,original_decoder_ordinal=0,
            original_decoder_encoded_sha256=hashlib.sha256(base64.b64decode(video['payload'])).hexdigest(),
            original_decoder_completed_programme_us=int((cut-29)*1000))
        capture['decoder_context']['video_epoch']=epoch
        for row in capture['video'][0]['rows']:row.update(video_epoch=epoch,key=False)
        capture['video'][0]['rows'].insert(0,video);self.save()
        _,routes=timeline(self.directory,self.metadata)
        physical=[h for h in routes[0]['histories'] if h['capture_id']=='physical-0-0']
        self.assertEqual(len(physical),2)
        for history in physical:
            self.assertEqual(history['selected_indices'],[1,2]);self.assertTrue(history['rows'][0]['decoder_context_only'])
            self.assertEqual(history['owner_start_ms'],0)
        before=copy.deepcopy(capture)
        for medium,key,value in [('audio','ssrc',8),('video','connection_generation',3),('video','stream_generation',2),
                ('video','original_decoder_encoded_sha256','0'*64),('video','video_epoch',dict(epoch,incarnation='3'*32))]:
            with self.subTest(medium=medium,field=key):
                self.bundle['segments'][0]['capture']=copy.deepcopy(before)
                self.bundle['segments'][0]['capture'][medium][0]['rows'][0][key]=value;self.save()
                with self.assertRaises(ValueError):timeline(self.directory,self.metadata)

    def test_changed_epoch_starts_another_offline_history_without_a_private_keyframe_fallback(self):
        one=dict(epoch='1'*32,incarnation='2'*32,revision=1,ssrc=7,first_sequence=1,first_timestamp=3000)
        sample=dict(elapsed_ms=2000,timestamp=3000,ssrc=7,payload='AA==',key=True,stream_id='v',
            video_epoch=one,connection_generation=2,stream_generation=1)
        changed=dict(sample,elapsed_ms=2033,timestamp=6000,key=False,video_epoch=dict(one,epoch='3'*32,revision=2,first_timestamp=6000,first_sequence=2))
        groups=rows([sample,changed],'video',{'v'})
        self.assertEqual(len(groups),2)
        result=video_decode(self.directory,'changed-epoch',dict(rows=groups[1][2],selected_indices=[0]),0)
        self.assertFalse(result['decoder_started']);self.assertEqual(result['undecodable_frames'],1)

    def test_missing_data_receipts_do_not_become_full_custody(self):
        self.bundle['reliable_data_exchanges_bound']=3;self.save()
        with self.assertRaises(ValueError):timeline(self.directory,self.metadata)

    def test_stress_count_profile_substitution_and_early_ownership_refuse_before_decoder(self):
        import copy
        original=copy.deepcopy(self.bundle)
        for key,value in [('original_move_records_bound',20),('movement_profile','historical-stress'),
                ('movement_profile_sha256','f'*64),('scheduled_start_offsets_ms',[0,1000])]:
            with self.subTest(field=key):
                self.bundle=copy.deepcopy(original);self.bundle[key]=value;self.save()
                with self.assertRaises(ValueError):timeline(self.directory,self.metadata)
        self.bundle=copy.deepcopy(original)
        self.bundle['segments'][0]['actual_start_ms']=14999;self.save()
        with self.assertRaisesRegex(ValueError,'ownership boundary'):timeline(self.directory,self.metadata)

    def test_same_ssrc_different_streams_remain_separate_and_repeated_clocks_fail(self):
        sample=dict(elapsed_ms=2000,timestamp=3000,ssrc=7,payload='AQ==',key=True,stream_id='first')
        value=rows([sample,dict(sample,elapsed_ms=2010,stream_id='second')],'video',{'first','second'})
        self.assertEqual(len(value),2)
        with self.assertRaisesRegex(ValueError,'repeated'):
            rows([sample,dict(sample,elapsed_ms=2010)],'video',{'first'})

    def test_moving_workload_can_never_fall_back_to_original_only_decode(self):
        observed=dict(device_movement={},native_av=dict(original_receive_tasks_joined=True),native_movement_capture={'sha256':'original'})
        with patch('lib.transport_moving_av.verify',return_value={'passed':False}) as moving,patch('lib.transport_av.verify') as original:
            self.assertEqual(decode_completed(observed,self.directory,{}),{'passed':False})
            moving.assert_called_once_with(self.directory,{},observed['native_movement_capture']);original.assert_not_called()

    def test_empty_decodes_fail_frozen_60_second_coverage_frame_rate_and_marker_limits(self):
        result=summarize(dict(index=0,peer_index=3,excluded_rows={},received_clocks={'audio':1,'video':1}),[],[])
        self.assertFalse(result['passed']);self.assertEqual(len(result['video']['frames_by_observation_second']),60)
        self.assertEqual(result['independently_decoded_receive_marker_alignment']['limits'],{'median_abs_skew_ms':80,'p95_abs_skew_ms':120})

    def test_onset_detector_cannot_rearm_across_separate_codec_histories(self):
        old={'measurements': MovingArrivalGroups.audio_packets([.03]*12, [2000+i*20 for i in range(12)])}
        new={'measurements': MovingArrivalGroups.audio_packets([.7], [2240])}
        observed=marker_alignment([old,new],[])
        self.assertEqual(observed['audio_observation']['edges_seconds'],[])
        self.assertEqual(observed['audio_observation']['unproven_onsets'],1)
        self.assertFalse(observed['audio_observation']['decoder_and_onset_state_crossed_history_boundary'])

    def test_duplicate_programme_frames_across_hops_cannot_inflate_coverage(self):
        repeated=dict(row=dict(elapsed_ms=2000,timestamp=9000),level=0,hash='original',wrong_source=0)
        videos=[dict(measurements=[repeated,dict(repeated,row=dict(elapsed_ms=2010,timestamp=9000))],undecodable_frames=0)]
        with self.assertRaisesRegex(ValueError,'counted twice'):
            summarize(dict(index=0,peer_index=3,excluded_rows={},received_clocks={'audio':1,'video':1}),[],videos)

    def test_audio_duplicate_or_unbound_original_quantum_cannot_inflate_physical_histories(self):
        base=dict(index=0,peer_index=3,excluded_rows={},received_clocks={'audio':1,'video':1})
        for values,reason in [([None],'unambiguous'),([100,100],'counted twice')]:
            measurements=[dict(row=dict(elapsed_ms=2000+i*20,sequence=i,timestamp=i*960,ssrc=7,original_programme_audio_quantum=value),level=.05) for i,value in enumerate(values)]
            audio=[dict(measurements=measurements,bad_identity_blocks=0,identity_blocks=1,measured_samples=960*len(values))]
            with self.subTest(values=values):
                result=summarize(base,audio,[])
                self.assertFalse(result['passed'], 'diagnostics cannot create missing decoded/video credit')
                self.assertEqual(result['audio']['samples'],960*len(values))
                self.assertEqual(result['audio']['source_quantum_overlaps'],1 if values==[100,100] else 0)


@unittest.skipUnless(shutil.which('ffmpeg'),'Independent FFmpeg prerequisite')
class IndependentMovingCodecs(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.directory=Path(self.temp.name)
    def tearDown(self):self.temp.cleanup()

    def test_actual_opus_and_vp8_decode_each_history_with_original_packet_and_pts_mapping(self):
        audio=self.directory/'known.ogg';video=self.directory/'known.ivf'
        common=['ffmpeg','-nostdin','-hide_banner','-loglevel','error']
        subprocess.run(common+['-f','lavfi','-i','sine=frequency=440:sample_rate=48000:duration=1',
            '-ac','1','-c:a','libopus','-b:a','32k','-vbr','off','-frame_duration','20',str(audio)],check=True,timeout=15,env=fixture_environment())
        subprocess.run(common+['-f','lavfi','-i','testsrc2=size=640x360:rate=30:duration=1',
            '-vf','drawbox=x=0:y=0:w=80:h=80:color=red:t=fill,drawbox=x=96:y=0:w=80:h=80:color=black:t=fill',
            '-an','-c:v','libvpx','-threads','1','-deadline','realtime','-cpu-used','8','-b:v','500k','-g','30',str(video)],check=True,timeout=15,env=fixture_environment())
        audio_rows=[dict(elapsed_ms=2000+i*20,sequence=i,timestamp=i*960,ssrc=7,payload=base64.b64encode(packet).decode()) for i,packet in enumerate(opus_packets(audio.read_bytes())[:50])]
        ah=dict(rows=audio_rows,selected_indices=list(range(len(audio_rows))))
        a=audio_decode(self.directory,'audio',ah,440)
        self.assertEqual(a['measured_samples'],48000);self.assertEqual(a['bad_identity_blocks'],0)
        # ivf_frames intentionally requires the full62s source, so this local
        # short calibration retains each encoder frame directly from its IVF.
        raw=video.read_bytes();at=32;video_rows=[]
        import struct
        while at<len(raw):
            length,pts=struct.unpack_from('<IQ',raw,at);at+=12;body=raw[at:at+length];at+=length
            video_rows.append(dict(elapsed_ms=2000+pts*1000/30,timestamp=pts*3000,ssrc=8,key=not body[0]&1,payload=base64.b64encode(body).decode()))
        v=video_decode(self.directory,'video',dict(rows=video_rows,selected_indices=list(range(30))),0)
        self.assertEqual(len(v['measurements']),30);self.assertEqual(v['undecodable_frames'],0)
        self.assertEqual(sum(m['wrong_source'] for m in v['measurements']),0)
        no_key=video_decode(self.directory,'unkeyed',dict(rows=video_rows[1:],selected_indices=list(range(29))),0)
        self.assertEqual(no_key['measurements'],[]);self.assertEqual(no_key['undecodable_frames'],29)
        warmed=video_decode(self.directory,'private-context',dict(rows=video_rows,selected_indices=list(range(1,30))),0)
        self.assertEqual(len(warmed['measurements']),29);self.assertEqual(warmed['undecodable_frames'],0)
        self.assertEqual([m['hash'] for m in warmed['measurements']],[m['hash'] for m in v['measurements'][1:]])
        self.assertEqual([m['row'] for m in warmed['measurements']],video_rows[1:])
        self.assertEqual(sum(m['wrong_source'] for m in warmed['measurements']),0)
        self.assertNotIn(video_rows[0],[m['row'] for m in warmed['measurements']], 'private startup output is never measured')
        self.assertFalse(marker_alignment([a],[v])['status']=='passed','one second cannot satisfy42 paired markers')




class MeasurableAudioQualityAmendment(unittest.TestCase):
    def measured(self):
        route=dict(index=0,peer_index=3,excluded_rows={},received_clocks={'audio':1,'video':1})
        audio=[dict(row=dict(elapsed_ms=2000+i*20,sequence=i,timestamp=i*960,ssrc=7,stream_id='audio',
            original_programme_audio_quantum=None),level=.05) for i in range(3000)]
        video=[dict(row=dict(elapsed_ms=2000+i*1000/30,timestamp=i*3000),level=0,hash=str(i),wrong_source=0)
            for i in range(1800)]
        return route,[dict(measurements=audio,bad_identity_blocks=0,measured_samples=len(audio)*960)],            [dict(measurements=video,undecodable_frames=0)]

    def test_unbound_and_overlapping_audio_quanta_are_diagnostic_without_new_decoded_credit(self):
        route,audio,video=self.measured()
        for i,row in enumerate(audio[0]['measurements'][:100]):
            row['row']['original_programme_audio_quantum']=i//2
        with patch('lib.transport_moving_av.marker_alignment',return_value={'status':'passed'}):
            report=summarize(route,audio,video)
        self.assertTrue(report['passed'])
        self.assertEqual(report['audio']['decoded_seconds'],60)
        self.assertEqual(report['audio']['samples'],3000*960)
        self.assertEqual(report['audio']['source_quantum_identity_unavailable'],2900)
        self.assertEqual(report['audio']['source_quantum_overlaps'],50)
        self.assertEqual(report['audio']['quality_profile'],'connect/decoded-audio-quality/3')
        self.assertEqual(report['audio']['source_quantum_scope'],'diagnostic-only-source-clock-attribution')
        self.assertFalse(report['audio']['original_source_sample_coverage_proved'])

    def test_actual_packet_identity_gap_fps_and_video_duplicates_still_fail(self):
        import copy
        route,audio,video=self.measured()
        # Actual RTP packet duplication remains a malformed physical history,
        # independently of any inferred clock-domain quantum attribution.
        packet=dict(elapsed_ms=2000,timestamp=960,ssrc=7,payload='AQ==',stream_id='audio')
        with self.assertRaisesRegex(ValueError,'repeated'):
            rows([packet,dict(packet,elapsed_ms=2020)],'audio',{'audio'})
        with patch('lib.transport_moving_av.marker_alignment',return_value={'status':'passed'}):
            for failure in ['identity','gap','fps','wrong-video']:
                a=copy.deepcopy(audio);v=copy.deepcopy(video)
                if failure=='identity':a[0]['bad_identity_blocks']=1
                elif failure=='gap':
                    a[0]['measurements']=[m for m in a[0]['measurements'] if not 15000<=m['row']['elapsed_ms']<15400]
                    a[0]['measured_samples']=len(a[0]['measurements'])*960
                elif failure=='fps':v[0]['measurements']=v[0]['measurements'][:1000]
                else:v[0]['measurements'][0]['wrong_source']=1
                with self.subTest(failure=failure):self.assertFalse(summarize(route,a,v)['passed'])
            v=copy.deepcopy(video);v[0]['measurements'][1]['row']['timestamp']=v[0]['measurements'][0]['row']['timestamp']
            with self.assertRaisesRegex(ValueError,'counted twice'):summarize(route,audio,v)
        with patch('lib.transport_moving_av.marker_alignment',return_value={'status':'failed'}):
            self.assertFalse(summarize(route,audio,video)['passed'])

    def test_conflicting_quantum_estimates_are_diagnostic_but_malformed_clocks_refuse(self):
        origin=1800000000000000;ntp=(origin*(1<<32))//1000000+(2208988800<<32)
        row=dict(ssrc=7,timestamp=960,elapsed_ms=2000)
        anchors=[dict(ssrc=7,ntp=str(ntp),rtp=0),dict(ssrc=7,ntp=str(ntp),rtp=960)]
        self.assertIsNone(original_audio_quantum(row,anchors,origin))
        for changed in [dict(anchors[0],ntp='01'),dict(anchors[0],rtp=-1),dict(anchors[0],ntp=str(2**64))]:
            with self.subTest(changed=changed),self.assertRaises(ValueError):original_audio_quantum(row,[changed],origin)


if __name__=='__main__':unittest.main()
