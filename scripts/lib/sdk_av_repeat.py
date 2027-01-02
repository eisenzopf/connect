"""The one installed SDK test that G6-070 may start again, and when.

canonical_chrome_signed_av_normal_trust_clean_eddsa measures sound and picture in
a real Chrome for 60 s. When the measuring page itself pauses, the sound observer
misses a stretch and the verdict is "invalid-observer": nothing was measured. The
rule was fixed before the counted run (reviewer's ruling of 2027-01-02). A start is
repeated only if all of this holds, recomputed here from what the start recorded:

1. every invalid entry of the sound envelope is an unobserved interval inside an
   active pulse, without overflow and without invalid input (there may be none);
2. the sound profile passed, or failed only because its longest gap is over 0.2 s:
   at least 90 per cent of the expected samples are there and none is bad;
3. both participants show the pause, and it starts within 0.05 s on the recorded wall
   clock: their longest sound sample gaps if one of them is over 0.2 s; if both sound
   profiles passed, the longest unobserved intervals of their invalid entries (an
   ordinary sample gap of 0.1 s says nothing about a pause);
4. everything else passed: the sound and picture timing recomputed from the recorded
   edges is within the unchanged strict limits, and so is every other check of the page,
   the end of the local capture included. What the result does not show is not passed.

Anything else ends the test as it is. No limit of the measurement is changed here.
"""
import importlib.util
import json
import math
from pathlib import Path
import re

TEST = ('browser-media-wss', 'canonical_chrome_signed_av_normal_trust_clean_eddsa')
MAX_STARTS = 3
PAUSE = 'unobserved interval inside an active pulse envelope'
SAME_PAUSE_SECONDS = .05
SECONDS = 60  # of the clean profile, as canonical_webrtc_browser.rs asks for it
TONES = (660, 440)
REPORT_FAILED = 'browser qualification failed; inspect private report'
PASSED, NOT_MEASURED, RED = 'passed', 'not measured', 'red'


def _video(name):
    path = Path(__file__).resolve().parents[1] / 'video' / f'{name}.py'
    spec = importlib.util.spec_from_file_location(f'sdk_av_repeat_{name}', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


POLICY, AUDIO, MOTION = _video('acceptance_policy'), _video('audio_observation'), _video('motion_observation')


class Red(ValueError):
    """The start is no pause of the measuring page; the reason is the text."""


def require(condition, reason):
    if not condition:
        raise Red(reason)


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def constant(name):
    raise Red(f'the result holds {name}')


def same(recorded, computed):
    """Every recomputed field was recorded with this value."""
    return all(key in recorded and (abs(recorded[key] - value) <= 1e-7 if number(value) and number(recorded[key])
                                    else recorded[key] == value) for key, value in computed.items())


def pause(side, who):
    """One participant's pause as (length, start) on the wall clock: the longest sound sample gap, and the longest
    unobserved interval among its invalid entries or None. Red if anything else is wrong."""
    # 4. The checks browser-qualify.mjs makes of each participant, except the two judged below.
    elapsed = side['elapsed_seconds']
    require(number(elapsed) and elapsed >= SECONDS and
            abs(side['window_end_unix_seconds'] - side['window_start_unix_seconds'] - elapsed) <= 1e-6, f'{who}: wrong measured window')
    for name in ('worker_pipeline', 'motion_profile', 'source_identity'):
        require(side[name]['status'] == 'passed', f'{who}: {name} did not pass')
    require(same(side['motion_profile'], MOTION.motion_observation(side['motion_content'])),
            f'{who}: the picture profile differs from its recorded times')
    require(side['audio_readiness']['status'] == 'identified', f'{who}: the sound was not identified before the window')
    require(side['stats_available'] is True and str(side['codec']).lower() == 'video/vp8' and
            (side['width'], side['height']) == (640, 360), f'{who}: wrong codec, size or statistics')
    native = side['native_decoded_observer']
    for name, value in (('decoded', side['decoded']), ('changing', side['changing']), ('observed', native['observed_frames'])):
        require(number(value) and value / elapsed >= 24, f'{who}: fewer than 24 {name} pictures a second')
    require(native['failed'] is False and native['retirement']['joined'] is True and native['retirement']['failed'] is False,
            f'{who}: the picture observer failed')
    tone = TONES[who == 'participant 2']
    require(side['expected_audio_frequency_hz'] == tone and number(side['audio_rms']) and side['audio_rms'] > .001 and
            number(side['audio_frequency_hz']) and abs(side['audio_frequency_hz'] - tone) < 35, f'{who}: wrong sound at the end')
    require(side['recovery'] == [], f'{who}: a fault window in a clean call')

    # 1. The envelope: pauses and nothing else, each with its own recorded transition.
    sync = side['av_sync']
    envelope = sync['audio_envelope']
    invalid = envelope['invalid']
    require(envelope['overflow'] is False, f'{who}: the sound envelope overflowed')
    require(envelope['invalid_input'] is False, f'{who}: the sound envelope had invalid input')
    for entry in invalid:
        require(entry['reason'] == PAUSE, f'{who}: invalid entry "{entry["reason"]}"')
    unseen = [row for row in envelope['raw_threshold_transitions'] if row['observer_invalid']]
    require(envelope['status'] == ('observer-invalid' if invalid else 'observer-valid') and
            [entry['at'] for entry in invalid] == [row['at'] for row in unseen] and
            all(row['gap_seconds'] > .05 for row in unseen), f'{who}: the sound envelope disagrees with its transitions')
    clock = side['window_start_unix_seconds'] - envelope['observation_start_seconds']
    interval = max(((row['gap_seconds'], row['at'] - row['gap_seconds'] + clock) for row in unseen), default=None)

    # 4. The timing, recomputed from the recorded edges by the unchanged strict policy.
    require(sync['audio_edge_seconds'] == [at for at in envelope['accepted_edge_seconds']
                                           if at >= envelope['observation_start_seconds']],
            f'{who}: the timing was not computed from the accepted sound edges')
    require(('observer_failure' in sync) == bool(invalid), f'{who}: the timing disagrees with the sound envelope')
    timing = {key: value for key, value in sync.items() if key not in ('audio_envelope', 'observer_failure')}
    if invalid:
        require(sync['status'] == 'failed', f'{who}: the timing passed on an invalid envelope')
        # The pause overrode this status: take the one the recorded edges give.
        timing['status'] = POLICY._MARKERS.ordinal_sync(sync['video_edge_seconds'], sync['audio_edge_seconds'], SECONDS)['status']
    accepted = POLICY.audio_video_acceptance(timing, 'clean', SECONDS)
    require(accepted['status'] == 'passed', f'{who}: sound and picture timing: {accepted["reason"]}')
    require(side['av_acceptance'] == POLICY.audio_video_acceptance(sync, 'clean', SECONDS),
            f'{who}: the recorded acceptance differs from the policy')

    # 2. The sound profile. The page stops at an uncovered window, so bad samples are counted here.
    content, profile = side['audio_content'], side['audio_profile']
    require(same(profile, AUDIO.audio_observation(content, tone)), f'{who}: the sound profile differs from its samples')
    began, ended = content['window_start_unix_seconds'], content['window_end_unix_seconds']
    require((began, ended) == (side['window_start_unix_seconds'], side['window_end_unix_seconds']),
            f'{who}: the sound has another window')
    samples = [row for row in content['samples'] if began <= row['unix_seconds'] <= ended]
    bad = sum(not (number(row['rms']) and number(row['frequency_hz']) and row['rms'] > .001 and
                   abs(row['frequency_hz'] - tone) < 35) for row in samples)
    require(bad == 0, f'{who}: {bad} bad sound samples')
    times = [began] + [row['unix_seconds'] for row in samples] + [ended]
    require(all(b > a for a, b in zip(times[1:-1], times[2:-1])) and
            math.floor((ended - began) / AUDIO.SAMPLE_INTERVAL) * AUDIO.MIN_SAMPLE_FRACTION <= len(samples) <= 2000,
            f'{who}: too few, too many or unordered sound samples')
    gap = max((b - a, a) for a, b in zip(times, times[1:]))
    require(profile['status'] == ('failed' if gap[0] > AUDIO.MAX_GAP else 'passed'),
            f'{who}: the sound profile failed for another reason than its longest gap')
    return gap, interval


def judge(exit_code, log, artifacts):
    """(verdict, reason) of one start, from its exit status, its log and its artifact folder."""
    if exit_code == 0 and re.findall(r'^test result: ok\. (\d+) passed; 0 failed; 0 ignored;', log, re.M) == ['1']:
        return PASSED, 'every check passed'
    try:
        # The server test checks its own side first. Only the page's report may have failed it.
        require(exit_code == 101 and len(re.findall(r'^test result: FAILED\. 0 passed; 1 failed; 0 ignored;', log, re.M)) == 1,
                'the test did not end with its own verdict')
        require(re.findall(r" panicked at [^\n]*\n([^\n]*)", log) == [REPORT_FAILED], 'the server side of the test failed')
        require((artifacts / 'runner.log').read_bytes() == b'', 'the page runner reported an error')
        owned = json.loads((artifacts / 'ownership.json').read_text())
        require(owned['runner_timed_out'] is False and owned['physical_routes_and_slots_retired'] is True,
                'the page runner timed out or the routes were not retired')
        line, = (artifacts / 'browser-result.jsonl').read_text().splitlines()
        result = json.loads(line, parse_constant=constant)
        require(result['status'] == 'failed' and result['profile'] == 'connect-video-vp8/1' and
                result['acceptance_policy'] == POLICY.POLICY and len(result['observations']) == 2, 'another result format')
        ending = result['paired_termination']
        require(ending['status'] == 'passed' and number(ending['seconds']) and number(result['teardown_seconds']) and
                0 <= ending['seconds'] < 5 and 0 <= result['teardown_seconds'] < 5, 'the call did not end in time')
        # A microphone or camera that stays on after the call is a privacy fault, never a pause.
        ended = result.get('local_capture_ended')
        require(ended is not None, 'the result does not show that the local capture ended')
        require(ended == [True, True] and all(one is True for one in ended), 'a local capture did not end with the call')
        held = result['held_status_media']
        require(len(held) == 2 and all(
            row['rendered_video_frames'] > 0 and row['identified_audio_samples'] > 0 and row['original_status'] == 'completed'
            for row in held), 'the held status read failed')
        sides = [pause(side, f'participant {index}') for index, side in enumerate(result['observations'], 1)]
        # 3. One pause of the measuring machine, seen by both pages.
        shown = [gap[0] > AUDIO.MAX_GAP or interval is not None for gap, interval in sides]
        require(all(shown), 'only one participant shows the pause' if any(shown) else 'no participant shows a pause')
        uncovered = any(gap[0] > AUDIO.MAX_GAP for gap, _ in sides)
        first, second = (gap if uncovered else interval for gap, interval in sides)
        apart = abs(first[1] - second[1])
        require(apart <= SAME_PAUSE_SECONDS, f'the longest gaps start {apart:.3f} s apart')
    except Red as red:
        return RED, str(red)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError) as error:
        return RED, f'the recorded result cannot be read: {type(error).__name__}'
    return NOT_MEASURED, 'the measuring page paused on both sides; everything that was measured is within the limits'


def start_name(number_):
    """What a start adds to the names of its log and its artifact folder."""
    return '' if number_ == 1 else f'.start-{number_}'


def told(tests):
    """One line for every start of the repeatable test in a run."""
    return [f'{entry["function"]} start {start["start"]} of {len(entry["starts"])}: {start["verdict"]}: {start["reason"]}'
            for entry in tests if 'starts' in entry for start in entry['starts']]
