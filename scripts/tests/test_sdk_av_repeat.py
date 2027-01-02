"""When G6-070 may start its clean Chrome sound and picture test again, and when it may not.

scripts/fixtures/sdk-av-pause is the real red start of the run sdk-reh9 (2027-01-02, commit 26fbf48c): the page's
result, the ownership file and the test's log, unchanged. That page did not write yet whether the local capture
ended, so the unchanged result is refused; RESULT is a copy with that one field added, as browser-qualify.mjs writes
it since. Every other refused case is an altered copy of RESULT.
"""
import copy
import gzip
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location('check_gate_6_sdks_repeat', ROOT / 'scripts/check-gate-6-sdks.py')
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
repeat, parity = runner.repeat, runner.parity

SAMPLE = ROOT / 'scripts/fixtures/sdk-av-pause'
REAL = json.loads(gzip.decompress((SAMPLE / 'browser-result.jsonl.gz').read_bytes()))
RESULT = dict(REAL, local_capture_ended=[True, True])
LOG = (SAMPLE / 'test-log.txt').read_text()
# A green start ends as the other tests of the same run did: "ok" alone on a later line.
GREEN = LOG[:LOG.index("\nthread '")] + 'ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 195 filtered out; finished in 66.16s\n\n'
LANE, FUNCTION = repeat.TEST


def leave(folder, result=RESULT):
    folder.mkdir(parents=True, exist_ok=True)
    (folder / 'browser-result.jsonl').write_text(json.dumps(result) + '\n')
    shutil.copy(SAMPLE / 'ownership.json', folder)
    (folder / 'runner.log').write_text('')


def no_long_gap(side):
    """The sound samples without the two long gaps, and the profile that gives: point 1 alone."""
    content = side['audio_content']
    filled = []
    for row in content['samples']:
        while filled and row['unix_seconds'] - filled[-1]['unix_seconds'] > .12:
            filled.append(dict(filled[-1], unix_seconds=filled[-1]['unix_seconds'] + .1))
        filled.append(row)
    content['samples'] = filled
    side['audio_profile'] = repeat.AUDIO.audio_observation(content, side['expected_audio_frequency_hz'])


def no_invalid_entry(side):
    """A valid sound envelope and the verdicts that gives: point 2 alone."""
    envelope = side['av_sync']['audio_envelope']
    envelope.update(status='observer-valid', invalid=[])
    for row in envelope['raw_threshold_transitions']:
        row['observer_invalid'] = False
    side['av_sync'].pop('observer_failure')
    side['av_sync']['status'] = 'passed'
    side['av_acceptance'] = repeat.POLICY.audio_video_acceptance(side['av_sync'], 'clean', 60)


class Rule(unittest.TestCase):
    def judge(self, change=None, code=101, log=LOG, files=None):
        result = copy.deepcopy(RESULT)
        if change:
            change(result)
        with tempfile.TemporaryDirectory() as work:
            leave(Path(work), result)
            for name, text in (files or {}).items():
                (Path(work) / name).write_text(text)
            return repeat.judge(code, log, Path(work))

    def refused(self, reason, change=None, **rest):
        said, why = self.judge(change, **rest)
        self.assertEqual(said, repeat.RED, why)
        self.assertRegex(why, reason)

    def test_the_real_pause_may_be_repeated_and_a_pass_is_a_pass(self):
        self.assertEqual(self.judge()[0], repeat.NOT_MEASURED)
        self.assertEqual(self.judge(code=0, log=GREEN)[0], repeat.PASSED)
        self.refused('own verdict', code=0)  # an exit status alone is no pass
        self.refused('own verdict', log=GREEN)

    def test_a_local_capture_that_did_not_end_or_is_not_shown_is_red(self):
        self.refused('does not show that the local capture ended', lambda r: r.pop('local_capture_ended'))
        self.assertNotIn('local_capture_ended', REAL)
        for ended in ([True, False], [False, True], [True, None], [True], [], [1, 1], True):
            self.refused('a local capture did not end', lambda r: r.update(local_capture_ended=ended))
        page = (ROOT / 'scripts/video/browser-qualify.mjs').read_text()
        self.assertEqual(page.count('local_capture_ended:ended,'), 1)
        self.assertIn('&&ended.every(Boolean)&&', page)

    def test_a_pause_may_show_in_the_envelope_alone_or_in_the_profile_alone(self):
        for change in (no_long_gap, no_invalid_entry):
            with self.subTest(change.__name__):
                self.assertEqual(self.judge(lambda r: [change(side) for side in r['observations']])[0], repeat.NOT_MEASURED)

        def both(r):
            for side in r['observations']:
                no_long_gap(side)
                no_invalid_entry(side)
        self.refused('no participant', both)

    def test_a_pause_on_one_side_only_is_red(self):
        for index in (0, 1):
            def one(r):
                no_long_gap(r['observations'][index])
                no_invalid_entry(r['observations'][index])
            self.refused('only one participant', one)

    def test_two_pauses_at_different_times_are_red(self):
        def later(r):  # the whole recorded clock of one side, so that only the comparison can see it
            side = r['observations'][1]
            for content in (side, side['audio_content'], side['motion_content']):
                content['window_start_unix_seconds'] += .06
                content['window_end_unix_seconds'] += .06
            for row in side['audio_content']['samples']:
                row['unix_seconds'] += .06
            side['motion_content']['changing_times'] = [at + .06 for at in side['motion_content']['changing_times']]
            side['audio_profile'] = repeat.AUDIO.audio_observation(side['audio_content'], 440)
            side['motion_profile'] = repeat.MOTION.motion_observation(side['motion_content'])
        self.refused('start 0.060 s apart', later)

        def later_without_a_long_gap(r):
            for side in r['observations']:
                no_long_gap(side)
            later(r)
        self.refused('start 0.060 s apart', later_without_a_long_gap)

    def test_any_other_invalid_entry_overflow_or_input_is_red(self):
        for index in (0, 1):
            envelope = lambda r: r['observations'][index]['av_sync']['audio_envelope']
            self.refused('invalid entry', lambda r: envelope(r)['invalid'][1].update(reason='invalid or unordered decoded RMS sample'))
            self.refused('overflow', lambda r: envelope(r).update(overflow=True))
            self.refused('invalid input', lambda r: envelope(r).update(invalid_input=True))
            self.refused('transitions', lambda r: envelope(r)['invalid'].pop())

    def test_measured_bad_sound_is_red_although_the_page_did_not_count_it(self):
        def sample(**values):
            def change(r):
                content = r['observations'][0]['audio_content']
                content['samples'][300].update(values)
            return change
        self.assertEqual(RESULT['observations'][0]['audio_profile']['bad_unexcepted_samples'], 0)
        self.refused('1 bad sound samples', sample(frequency_hz=440))
        self.refused('1 bad sound samples', sample(rms=0))

        def few(r):
            side = r['observations'][0]
            del side['audio_content']['samples'][300:365]
            side['audio_profile'] = repeat.AUDIO.audio_observation(side['audio_content'], 660)
        self.refused('too few', few)

    def test_bad_timing_is_red(self):
        def shifted(seconds):
            def change(r):
                sync = r['observations'][0]['av_sync']
                video = [at + seconds for at in sync['video_edge_seconds']]
                sync.update(repeat.POLICY._MARKERS.ordinal_sync(video, sync['audio_edge_seconds'], 60), status='failed')
            return change
        self.refused('timing: strict-quality-not-met', shifted(.1))
        # A value written over the recorded one is no timing either, in whichever direction.
        for value in (20, 120.1):
            self.refused('timing: inconsistent-observation',
                         lambda r: r['observations'][1]['av_sync'].update(p95_abs_skew_ms=value))

    def test_every_other_check_outside_its_limits_is_red(self):
        side = lambda r: r['observations'][1]
        changes = {
            'worker_pipeline': lambda r: side(r)['worker_pipeline'].update(status='failed'),
            'motion_profile': lambda r: side(r)['motion_profile'].update(status='failed'),
            'picture profile': lambda r: side(r)['motion_content'].update(
                changing_times=[at for at in side(r)['motion_content']['changing_times'] if not 1798873290 < at < 1798873293]),
            'source_identity': lambda r: side(r)['source_identity'].update(status='failed'),
            'before the window': lambda r: side(r)['audio_readiness'].update(status='failed'),
            'codec, size': lambda r: side(r).update(width=320),
            '24 decoded': lambda r: side(r).update(decoded=1400),
            '24 changing': lambda r: side(r).update(changing=1400),
            '24 observed': lambda r: side(r)['native_decoded_observer'].update(observed_frames=1400),
            'picture observer': lambda r: side(r)['native_decoded_observer'].update(failed=True),
            'sound at the end': lambda r: side(r).update(audio_rms=0),
            'fault window': lambda r: side(r).update(recovery=[{'status': 'failed'}]),
            'recorded acceptance': lambda r: side(r)['av_acceptance'].update(reason='strict-quality-not-met'),
            'end in time': lambda r: r.update(teardown_seconds=5),
            'did not end': lambda r: r['paired_termination'].update(status='failed'),
            'held status': lambda r: r['held_status_media'][0].update(rendered_video_frames=0),
            'result format': lambda r: r['observations'].pop(),
            'cannot be read': lambda r: side(r).pop('av_sync')}
        for reason, change in changes.items():
            with self.subTest(reason):
                self.refused(reason, change)

    def test_a_failure_of_the_server_the_runner_or_the_program_is_red(self):
        self.refused('own verdict', code='deadline')
        self.refused('own verdict', code=-11)
        self.refused('server side', log=LOG.replace(repeat.REPORT_FAILED, 'physical host routes/slots did not retire'))
        self.refused('server side', log=LOG + "thread 'tokio' panicked at src/lib.rs:1:1:\nboom\n")
        self.refused('runner reported', files={'runner.log': 'Error: page crashed'})
        owned = (SAMPLE / 'ownership.json').read_text()
        self.refused('timed out', files={'ownership.json': owned.replace('"runner_timed_out":false', '"runner_timed_out":true')})
        line = json.dumps(RESULT) + '\n'
        for text in ('', 'x', line + line, line.replace('"jitter": 0.01', '"jitter": NaN')):
            self.refused('cannot be read|holds NaN', files={'browser-result.jsonl': text})


class Starts(unittest.TestCase):
    """The tool's own loop, with a program that leaves one prepared start after another."""
    def run_test(self, *plan, test=repeat.TEST):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        folder = Path(work.name)
        output = folder / 'run'
        (output / 'logs').mkdir(parents=True)
        for number, (code, log, result) in enumerate(plan, 1):
            leave(folder / f'plan/{number}', result)
            (folder / f'plan/{number}.log').write_text(log)
            (folder / f'plan/{number}.code').write_text(str(code))
        program = folder / 'program'
        program.write_text(f'#!/bin/sh\nset -e\ncd {folder}/plan\necho x >> count\nn=$(wc -l < count | tr -d " ")\n'
                           'if [ -n "$CONNECT_GATE6_CANONICAL_BROWSER_ARTIFACTS" ]; then\n'
                           'cp $n/* "$CONNECT_GATE6_CANONICAL_BROWSER_ARTIFACTS"/; fi\ncat $n.log\nexit $(cat $n.code)\n')
        program.chmod(0o700)
        lane, function = test
        binary = parity.TESTS[lane].binary
        entry = runner.run_one({binary: str(program)}, {(binary, function): ['x::' + function]}, {'PATH': '/usr/bin:/bin'},
                               output, lane, function)
        return output, entry, len((folder / 'plan/count').read_text().splitlines())

    PAUSED, PASS = (101, LOG, RESULT), (0, GREEN, RESULT)

    def test_it_starts_again_only_after_a_pause_and_three_times_at_most(self):
        broken = copy.deepcopy(RESULT)
        broken['observations'][0]['audio_content']['samples'][300]['rms'] = 0
        bad = (101, LOG, broken)
        for plan, ran, passed, verdicts in (
                ([self.PASS], 1, True, ['passed']),
                ([self.PAUSED, self.PASS], 2, True, ['not measured', 'passed']),
                ([self.PAUSED, self.PAUSED, self.PASS], 3, True, ['not measured', 'not measured', 'passed']),
                ([self.PAUSED] * 3 + [self.PASS], 3, False, ['not measured'] * 3),
                ([bad, self.PASS], 1, False, ['red']),
                ([self.PAUSED, bad, self.PASS], 2, False, ['not measured', 'red'])):
            with self.subTest(verdicts):
                output, entry, count = self.run_test(*plan)
                self.assertEqual((count, entry['passed'], [s['verdict'] for s in entry['starts']]), (ran, passed, verdicts))
                self.assertEqual(len(list((output / 'logs').iterdir())), ran)
                self.assertEqual(len(list((output / 'artifacts').iterdir())), ran)
                self.assertEqual(len(repeat.told([entry])), ran)
                for start in entry['starts']:
                    self.assertTrue(start['reason'])
                    self.assertEqual(set(start['artifacts']), {'browser-result.jsonl', 'ownership.json', 'runner.log'})

    def test_no_other_test_is_ever_started_again(self):
        for test in parity.functions():
            if test != repeat.TEST:
                break
        for other in (test, ('browser-media-webtransport', parity.TESTS['browser-media-webtransport'].functions[0])):
            _, entry, count = self.run_test(self.PAUSED, self.PASS, test=other)
            self.assertEqual((count, entry['passed'], 'starts' in entry), (1, False, False))

    def verify(self, output, entry):
        def require(condition, reason):
            if not condition:
                raise ValueError(reason)
        return runner.verify_starts(output, entry, require)

    def test_the_verifier_judges_every_start_again(self):
        output, entry, _ = self.run_test(self.PAUSED, self.PAUSED, self.PASS)
        self.assertEqual(self.verify(output, entry), '.start-3')

        def refuse(reason, change):
            altered = copy.deepcopy(entry)
            change(altered)
            with self.subTest(reason), self.assertRaisesRegex(ValueError, reason):
                self.verify(output, altered)
        refuse('wrong number of starts', lambda e: e.pop('starts'))
        refuse('wrong number of starts', lambda e: e.update(starts=[]))
        refuse('wrong number of starts', lambda e: e['starts'].append(dict(e['starts'][2], start=4)))  # a fourth
        refuse('missing or changed log', lambda e: e['starts'].pop(0))
        refuse('missing or changed log', lambda e: e['starts'].pop(1))
        refuse('was not measured', lambda e: e['starts'][0].update(verdict='passed'))
        refuse('was not measured', lambda e: e['starts'][0].update(reason='another'))
        refuse('not its last start', lambda e: e.update(log_sha256=e['starts'][0]['log_sha256']))
        refuse('may not stand there', lambda e: (e['starts'].pop(), e.update(
            {k: e['starts'][-1][k] for k in ('exit', 'log_sha256', 'seconds')})))
        name = f'{LANE}-{FUNCTION}'
        for path, reason in ((output / f'logs/{name}.log', 'changed log of start 1'),
                             (output / f'logs/{name}.start-2.log', 'changed log of start 2'),
                             (output / f'artifacts/{name}/browser-result.jsonl', 'changed artifacts of start 1')):
            original = path.read_bytes()
            path.write_bytes(original + b'\n')
            with self.subTest(path.name), self.assertRaisesRegex(ValueError, reason):
                self.verify(output, entry)
            path.write_bytes(original)
        # Hashes renewed after bad sound was put into a start: the judgement itself refuses it.
        broken = copy.deepcopy(RESULT)
        broken['observations'][1]['audio_content']['samples'][300]['rms'] = 0
        folder = output / f'artifacts/{name}'
        leave(folder, broken)
        refuse('bad sound samples', lambda e: e['starts'][0].update(artifacts=runner.kept(folder)))


if __name__ == '__main__':
    unittest.main()
