"""No verdict passes media in a call that never started, or that nobody asked about."""
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "scripts/tests")]
from calls_started_fixture import started
from lib.calls_started import calls_started, reads_refused
from lib.transport_matrix import inventory
from lib.transport_matrix_execution import configure_execution
from lib.transport_matrix_verdict import evaluate_cell
from lib.transport_verification import verify_media_calls

REVISION, DIGEST = "a" * 40, "b" * 64
WORKLOAD = "declared-concurrent-workload"


def without_start():
    """One of six is still waiting; the media check itself would not notice."""
    record = started()
    record["calls"][5].update(state="accepted", told_after_ms=None)
    return record


def refused():
    def changed(change):
        record = started()
        change(record["calls"])
        return record
    yield "missing", None
    yield "accepted", without_start()
    yield "never told", changed(lambda calls: calls[0].update(told_after_ms=None))
    yield "not active", changed(lambda calls: calls[0].update(state="ended"))
    yield "one person missing", changed(lambda calls: calls.pop())
    yield "one person twice", changed(lambda calls: calls[1].update(role="participant-1"))
    yield "one call only", changed(lambda calls: [call.update(session_id="main") for call in calls])
    yield "reader failed", changed(lambda calls: calls[0].update(failure=dict(name="SdkError")))
    yield "no calls", dict(waited_ms=0, refused_reads=[], calls=[])
    record = started()
    del record["refused_reads"]
    yield "refused reads not recorded", record


class CallsStarted(unittest.TestCase):
    def cell(self, transport):
        matrix = configure_execution(inventory(ROOT, REVISION),
            dict(server="ubuntu24-arm64", execution_blockers=[], browsers={}), "full")
        return next(c for c in matrix["cells"] if c["transport"] == transport and c["network"] == "local")

    def workload(self, cell, **facts):
        report = dict(source_revision=REVISION, network_profile="local", signing_algorithm=cell["signing"],
            source_inputs_unchanged=True, sdk_dist_inputs_unchanged=True, **facts)
        evaluate_cell(cell, report, DIGEST, environment={}, revision=REVISION)
        return cell["check_results"][WORKLOAD]["status"]

    def test_the_record_names_everybody_in_both_calls(self):
        self.assertTrue(calls_started(started()))
        for name, record in refused():
            with self.subTest(name):
                self.assertFalse(calls_started(record))

    def test_a_native_cell_needs_the_record_of_every_cycle(self):
        cell = self.cell("native-quic")
        def status(records, cycles):
            idle = dict(format="connect/matrix-plateau-observation/1") if cycles == 3 else {}
            return self.workload(cell, host=dict(platform=cell["server"]), executables_unchanged=True,
                idle_resources=idle, conversation_control=dict(actual_connection_workload_observed=True,
                    maximum_active_members_observed=4, concurrent_session_intents_observed=2),
                **({} if records is None else dict(calls_started=records)))
        self.assertEqual(status([started()], 1), "passed")
        self.assertEqual(status([started()] * 3, 3), "passed")
        for records, cycles in ((None, 1), ([None], 1), ([without_start()], 1), (None, 3),
                ([started()] * 2, 3), ([started(), started(), None], 3), ([started(), without_start(), started()], 3)):
            with self.subTest(records=records, cycles=cycles):
                self.assertEqual(status(records, cycles), "failed")

    def test_a_run_that_repeated_a_refused_read_does_not_qualify(self):
        self.assertEqual(reads_refused(dict(calls_started=[started()] * 3, movement=dict(refused_reads=0))), 0)
        repeated = started()
        repeated["refused_reads"] = [dict(read="participant-1 reads main", times=1, settled=True)]
        self.assertTrue(calls_started(repeated))
        cell = self.cell("native-quic")
        facts = dict(host=dict(platform=cell["server"]), executables_unchanged=True, idle_resources={},
            conversation_control=dict(actual_connection_workload_observed=True,
                maximum_active_members_observed=4, concurrent_session_intents_observed=2))
        self.assertEqual(self.workload(cell, **facts, calls_started=[started()]), "passed")
        self.assertEqual(self.workload(cell, **facts, calls_started=[repeated]), "failed")
        self.assertEqual(self.workload(cell, **facts, calls_started=[started()],
            movement=dict(final_ends=dict(receipts=[dict(refused_reads=1)]))), "failed")

    def test_the_cell_names_the_picture_hole_of_every_move_and_each_refused_read(self):
        from lib.calls_started import picture_holes, refused_read_records
        coverage = {"original_public_cuts": [{"id": "move-0", "atMs": 12000}, {"id": "move-1", "atMs": 30000}],
                    "transitions": [{"id": "move-0", "interruption_ms": 310}], "maximum_clean_gap_ms": 1400}
        report = {"cycles": [{"observation": {"routes": [
            {"index": 3, "audio": {"transition_coverage": {"transitions": [{"id": "x", "interruption_ms": 1}]}},
             "video": {"decoded_window_frames": 1500, "transition_coverage": coverage}}]}}],
            "moves": [{"refused_reads": 1, "refused_read_records": [{"read": "conversation.get", "pending_ms": 40}]}]}
        self.assertEqual(picture_holes(report), [{"route": 3, "longest_other_gap_ms": 1400, "moves": [
            {"cut": "move-0", "cut_ms": 12000, "picture_hole_ms": 310},
            {"cut": "move-1", "cut_ms": 30000, "picture_hole_ms": None}]}])  # a hole over a second is not a handoff
        self.assertEqual(refused_read_records(report), [{"read": "conversation.get", "pending_ms": 40}])
        self.assertEqual(reads_refused(report), 1)  # the records are not counted a second time

    def test_the_cell_names_the_longest_silence_of_people_no_move_involved(self):
        from lib.calls_started import silences
        report = {"cycles": [{"observation": {"routes": [
            {"index": 0, "audio": {"transition_coverage": {"original_public_cuts": [], "maximum_clean_gap_ms": 140}}},
            {"index": 1, "audio": {"transition_coverage": {"original_public_cuts": [], "maximum_clean_gap_ms": 60}}},
            {"index": 2, "audio": {"transition_coverage": {"original_public_cuts": [{"id": "move-0"}], "maximum_clean_gap_ms": 180}},
             "video": {"decoded_window_frames": 1500, "transition_coverage": {"maximum_clean_gap_ms": 900}}}]}}]}
        self.assertEqual(silences(report), [
            {"route": 0, "moves": 0, "longest_silence_ms": 140, "over_limit": True},
            {"route": 1, "moves": 0, "longest_silence_ms": 60, "over_limit": False},
            {"route": 2, "moves": 1, "longest_silence_ms": 180, "over_limit": False}])  # the picture is not sound

    def test_the_cell_names_the_mixers_timing_and_the_reads_that_waited(self):
        from lib.server_log_records import records
        mixer = ('\x1b[2m2026-12-29T03:35:48Z\x1b[0m DEBUG rvoip_core::audio_summary: Conference worker terminal scheduling summary '
                 '\x1b[3msummary_kind\x1b[0m\x1b[2m=\x1b[0m"conference-worker-timing-v1" guarded=true period_us=20000 '
                 'wake_lateness_total_us=2729505 wake_lateness_max_us={late} work_total_us=2241729 work_max_us={work} '
                 'missed_completion_deadlines={missed}\n')
        wait = "2026-12-29T03:35:48Z  INFO connect_service::read_wait: {text} tries={tries} waited_ms={ms}\n"
        first = (mixer.format(late=5277, work=8866, missed=0) + mixer.format(late=900, work=21000, missed=2)
                 + wait.format(text="A read was taken after its conversation's change", tries=2, ms=31)
                 + wait.format(text="A read was taken after its conversation's change", tries=5, ms=12)
                 + "INFO other: A read stays refused as busy\n")  # another target's words are not counted
        second = (wait.format(text="A read stays refused as busy", tries=9, ms=400)
                  + wait.format(text="A read stays refused because a move's outcome is not saved", tries=3, ms=90)
                  + wait.format(text="A read that was taken again ended with another error", tries=2, ms=5))
        self.assertEqual(records([first, second]), {"logs_read": 2,
            "mixer": {"summaries": 2, "wake_lateness_max_us": 5277, "work_max_us": 21000, "missed_completion_deadlines": 2},
            "waiting_reads": {"waited": 2, "longest_wait_ms": 31, "most_tries": 5, "refused_unsaved_move": 1,
                              "refused_busy": 1, "ended_with_another_error": 1}})
        self.assertEqual(records([])["logs_read"], 0)  # no log read is told apart from a quiet log
        self.assertIsNone(records([""])["mixer"]["wake_lateness_max_us"])

    def test_a_browser_report_gives_the_same_records_as_a_native_one(self):
        # The first rehearsal of a browser cell came back with empty records: its report names a route
        # `route`, keeps sound and picture under `audio` and `video`, and lists refused reads itself.
        from lib.calls_started import moves_made, picture_holes, refused_read_records, silences
        cuts = [{"id": "move-0", "atMs": 15148.5}]
        media = {"routes": [{"route": 4, "audio": {"transition_coverage": {"original_public_cuts": cuts, "maximum_clean_gap_ms": 48},
                                                   "legacy_method_diagnostics": {"original_public_cuts": cuts}},
                             "video": {"decoded_frames": 1700, "transition_coverage": {"original_public_cuts": cuts,
                                 "transitions": [{"id": "move-0", "interruption_ms": 101.2}], "maximum_clean_gap_ms": 104}}}]}
        refused = {"read": "participant-2 opens events", "times": 1, "waited_ms": 27.3, "reason": "session_unavailable"}
        report = {"decoded_media": media, "programme": {"decoded_media": media,  # the report repeats its parts
            "calls_started": {"refused_reads": [refused]},
            "moves": [{"operation_id": "op-a", "source_index": 4, "ordinal": 0, "scheduled_start_ms": 15000,
                       "actual_start_ms": 15008, "completed_ms": 15143, "target": "t"}],
            "failures": [{"operation_id": "op-b", "source_index": 0, "ordinal": 1, "phase": "retired-source-refresh",
                          "problem": {"code": 503, "reason": "authority_unavailable"}}]}}
        self.assertEqual(picture_holes(report), [{"route": 4, "longest_other_gap_ms": 104,
            "moves": [{"cut": "move-0", "cut_ms": 15148.5, "picture_hole_ms": 101.2}]}])
        self.assertEqual(silences(report), [{"route": 4, "moves": 1, "longest_silence_ms": 48, "over_limit": False}])
        self.assertEqual(refused_read_records(report), [refused])
        self.assertEqual(reads_refused(report), 1)
        self.assertEqual(moves_made(report), [
            {"operation_id": "op-a", "source_index": 4, "ordinal": 0, "scheduled_start_ms": 15000, "actual_start_ms": 15008,
             "completed_ms": 15143, "took_ms": 135},
            {"operation_id": "op-b", "source_index": 0, "ordinal": 1, "phase": "retired-source-refresh",
             "problem": {"code": 503, "reason": "authority_unavailable"}}])

    def test_a_browser_cell_needs_the_record_of_every_cycle(self):
        for transport in ("chrome-webtransport", "chrome-wss-webrtc", "firefox-wss-webrtc"):
            cell = self.cell(transport)
            def status(records):
                cycles = [dict(actual_connections=6, original_cycle_budget=dict(budget_ms=210000, started_ms=0,
                    deadline_ms=210000, finished_ms=90000), programme=dict(finished_ms=62001, calls_started=record,
                    source_programme=dict(durationMs=62000))) for record in records]
                return self.workload(cell, cell_id=cell["id"], server_platform=cell["server"], executable_unchanged=True,
                    browser_observation=dict(actual_connections=6), cycle_observations=cycles,
                    idle_resources=dict(format="connect/matrix-plateau-observation/1"))
            with self.subTest(transport):
                self.assertEqual(status([started()] * 3), "passed")
                self.assertEqual(status([started(), None, started()]), "failed")
                self.assertEqual(status([started(), started(), without_start()]), "failed")

    def upgrade(self):
        return dict(original_connections=4, original_sessions=2, verified_payloads_before=4,
            verified_payloads_after=4, bytes_per_payload=4096, current_unoffered_screen_refusals=2,
            original_ids_and_generations_preserved_across_upgrade=True, original_connections_retired=4,
            payload_sha256=[f"{index:064x}" for index in range(8)], upgraded_sessions=[
                dict(session_index=index, before=before, after=["audio", "data", "video"])
                for index, before in enumerate((["audio", "data"], ["data"]))])

    def test_a_media_component_needs_the_record(self):
        child = dict(format="connect/transport-conversation-control/4", live_data_session_upgrade=self.upgrade())
        verify_media_calls(dict(child, calls_started=started()))
        for name, record in refused():
            with self.subTest(name), self.assertRaisesRegex(ValueError, "calls-not-started"):
                verify_media_calls(dict(child, calls_started=record))
        with self.assertRaisesRegex(ValueError, "read-refused-for-a-moment"):
            verify_media_calls(dict(child, calls_started=started(), data_workload=dict(refused_reads=2)))

    def test_an_older_format_counts_only_for_a_revision_that_did_not_ask(self):
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=ROOT, text=True).split()
        added = git("log", "--diff-filter=A", "--format=%H", "HEAD", "--", "scripts/lib/calls_started.mjs")[-1]
        before = git("rev-parse", added + "^")[0]
        child = dict(live_data_session_upgrade=self.upgrade(), calls_started=started())
        for version in ("1", "2"):
            child["format"] = "connect/transport-conversation-control/" + version
            verify_media_calls(dict(child, source_revision=before))
            for revision in (added, git("rev-parse", "HEAD")[0]):
                with self.subTest(version=version, revision=revision), self.assertRaisesRegex(ValueError, "omits-call-starts"):
                    verify_media_calls(dict(child, source_revision=revision))
            with self.assertRaises(subprocess.CalledProcessError):
                verify_media_calls(dict(child, source_revision="0" * 40))


if __name__ == "__main__":
    unittest.main()
