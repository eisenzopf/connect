"""The Mac idle collector must report original live, retired and unavailable owners."""
from pathlib import Path
import errno
import select
import subprocess
import sys
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib.matrix_macos_resources import MacProcessResources


@unittest.skipUnless(sys.platform == "darwin", "Real macOS libproc observations required")
class MacProcessSummary(unittest.TestCase):
    def setUp(self):
        self.owner = subprocess.Popen([sys.executable, "-c", "import time;print('ready',flush=True);time.sleep(30)"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
        self.addCleanup(self.retire)
        self.assertTrue(select.select([self.owner.stdout], [], [], 5)[0])
        self.assertEqual(self.owner.stdout.readline(), b"ready\n")
        self.sampler = MacProcessResources({"browser": self.owner.pid}, roles=("browser",))

    def retire(self):
        if self.owner.poll() is None:
            self.owner.terminate()
            self.owner.wait(timeout=5)
        self.owner.stdout.close()

    def test_summary_preserves_live_observation_after_original_owner_retires(self):
        live = self.sampler.sample()
        self.retire()
        retired = self.sampler.sample()
        report = self.sampler.summary()
        self.assertEqual(report["sample_count"], 2)
        self.assertEqual(report["samples"], [live, retired])
        self.assertEqual(retired["groups"]["browser"]["root_state"], "retired")
        self.assertEqual(retired["groups"]["browser"]["live_processes"], 0)
        measured = report["groups"]["browser"]
        self.assertEqual(measured["peak_live_processes"], 1)
        self.assertGreater(measured["peak_sampled_rss_bytes"], 0)
        self.assertGreaterEqual(measured["peak_sampled_open_descriptors"], 3)
        self.assertGreaterEqual(measured["peak_sampled_threads"], 1)
        self.assertEqual(measured["unavailable_samples"], 0)
        self.assertEqual(measured["open_resource_unavailable_samples"], 0)
        self.assertIn("macOS", report["scope"])
        # Summarizing evidence must not resample a possibly reused process ID.
        self.assertEqual(len(self.sampler.samples), 2)

    def test_exited_but_unreaped_original_owner_is_counted_as_retired(self):
        self.owner.terminate()
        deadline = time.monotonic() + 5
        while True:
            state = subprocess.check_output(["/bin/ps", "-p", str(self.owner.pid), "-o", "state="], text=True)
            if state.strip().startswith("Z"):
                break
            self.assertLess(time.monotonic(), deadline)
            time.sleep(.01)
        group = self.sampler.sample()["groups"]["browser"]
        self.assertEqual(group["root_state"], "retired")
        self.assertEqual(group["unavailable_processes"], 0)
        self.assertEqual(group["retired_processes"], 1)

    def test_transient_identity_esrch_for_live_same_birth_stays_unavailable(self):
        original_identity = self.sampler.identity
        with patch.object(self.sampler, "identity", side_effect=[
                ProcessLookupError(errno.ESRCH, "fixture transient identity loss"),
                original_identity(self.owner.pid)]):
            group = self.sampler.sample()["groups"]["browser"]
        self.assertEqual(group["root_state"], "unavailable")
        self.assertIsNone(group["sampled_open_descriptors"])
        self.assertEqual(group["unavailable_observations"][0]["errno"], errno.ESRCH)

    def test_unavailable_original_observation_is_not_reported_as_zero_usage(self):
        with patch.object(self.sampler, "read", side_effect=PermissionError("fixture observation denied")):
            self.sampler.sample()
        report = self.sampler.summary()
        measured = report["groups"]["browser"]
        self.assertEqual(measured["unavailable_samples"], 1)
        self.assertEqual(measured["open_resource_unavailable_samples"], 1)
        self.assertIsNone(measured["peak_sampled_open_descriptors"])
        self.assertEqual(report["samples"][0]["groups"]["browser"]["root_state"], "unavailable")

    def test_task_observation_refusal_names_exact_original_owner_and_stage(self):
        original_read = self.sampler.read

        def refuse_task(pid, flavor, size):
            if flavor == 4:
                raise PermissionError(errno.EPERM, "fixture task observation denied")
            return original_read(pid, flavor, size)

        with patch.object(self.sampler, "read", side_effect=refuse_task):
            sample = self.sampler.sample()
        group = sample["groups"]["browser"]
        self.assertEqual(group["root_state"], "unavailable")
        self.assertIsNone(group["sampled_open_descriptors"])
        self.assertEqual(group["unavailable_observations"], [dict(
            pid=self.owner.pid, start=list(self.sampler.roots["browser"][1]),
            stage="task-info", errno=errno.EPERM, error_class="PermissionError")])
        # A later readable sample is independent; the original failed sample
        # and unavailable summary remain retained.
        self.assertEqual(self.sampler.sample()["groups"]["browser"]["unavailable_observations"], [])
        report = self.sampler.summary()
        self.assertEqual(report["groups"]["browser"]["unavailable_samples"], 1)
        self.assertEqual(report["fd_observation_diagnostics"]["unavailable"], [
            dict(role="browser", elapsed_seconds=sample["elapsed_seconds"],
                 **group["unavailable_observations"][0])])


if __name__ == "__main__":
    unittest.main()
