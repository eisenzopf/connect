"""Exercise exact focused selection and custody without running media."""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import transport_matrix_coordinator as coordinator


def script(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ARM_REMOTE = "G6-058/ubuntu24-arm64/remote-profile-fixture/chrome-webtransport/EdDSA"
ARM_NATIVE = "G6-058/ubuntu24-arm64/local/native-quic/EdDSA"
ARM_CHROME_WSS = "G6-058/ubuntu24-arm64/local/chrome-wss-webrtc/ES256"
ARM_FIREFOX_WSS = "G6-058/ubuntu24-arm64/local/firefox-wss-webrtc/ES256"
MAC_REMOTE = ARM_REMOTE.replace("ubuntu24-arm64", "macos-arm64")


class LinuxOnly(unittest.TestCase):
    def test_a_host_other_than_the_arm_ubuntu_guest_is_refused_before_any_tool_is_asked(self):
        driver = script("run-gate6-transport-matrix")
        ubuntu = dict(ID="ubuntu", VERSION_ID="24.04")
        for system, machine, release, message in (
                ("Darwin", "arm64", ubuntu, "Only the owner's local Ubuntu ARM guest"),
                ("Linux", "x86_64", ubuntu, "Only the owner's local Ubuntu ARM guest"),
                ("Linux", "aarch64", dict(ID="debian", VERSION_ID="12"), "Ubuntu24.04 required")):
            with self.subTest(system=system, machine=machine, release=release), \
                    patch.object(driver.platform, "system", return_value=system), \
                    patch.object(driver.platform, "machine", return_value=machine), \
                    patch.object(driver.platform, "freedesktop_os_release", return_value=release), \
                    patch.object(driver, "command_version") as version, \
                    self.assertRaisesRegex(ValueError, message):
                driver.probe()
            version.assert_not_called()

    def test_removed_mac_options_and_guest_browser_overrides_refuse_before_any_run(self):
        driver = script("run-gate6-transport-matrix")
        for options in (["--mac-local-only"], ["--mac-local-scratch-parent", "/tmp/scratch"],
                        ["--chrome", "/Applications/Chrome"], ["--firefox", "/Applications/Firefox"]):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as temp:
                output = Path(temp) / "new-output"
                with patch.dict(os.environ, {}, clear=True), patch.object(coordinator, "run") as run, \
                        patch.object(sys, "argv", ["matrix", "--phase", "run", "--output", str(output), *options]), \
                        contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as refused:
                    driver.main()
                self.assertEqual(refused.exception.code, 2)
                self.assertFalse(output.exists())
                run.assert_not_called()

    def test_coordinator_refuses_a_guest_with_another_or_changed_candidate(self):
        for guest in (["b" * 40, ""], ["a" * 40, " M file"]):
            with self.subTest(guest=guest), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                output = root / ".local" / "full"
                with patch.object(coordinator.platform, "system", return_value="Darwin"), \
                        patch.object(coordinator.platform, "machine", return_value="arm64"), \
                        patch.object(coordinator.subprocess, "check_output", side_effect=["", "a" * 40, *guest]), \
                        patch.object(coordinator.subprocess, "Popen") as popen, \
                        self.assertRaisesRegex(ValueError, "same clean candidate"):
                    coordinator.run(root, SimpleNamespace(output=output))
                popen.assert_not_called()
                self.assertFalse(output.exists())


class FocusedRunner(unittest.TestCase):
    def test_cli_refuses_implicit_multiple_and_unapproved_cases(self):
        launch = script("run-g6-058-focused")
        for selection in [[], ["--cell", ARM_REMOTE, "--cell", ARM_NATIVE],
                          ["--cell", ARM_REMOTE, "--cell", ARM_REMOTE],
                          ["--cell", ARM_CHROME_WSS, "--cell", ARM_FIREFOX_WSS],
                          ["--cell", "all"], ["--cell", MAC_REMOTE],
                          ["--cell", ARM_NATIVE.replace("ubuntu24-arm64", "macos-arm64")],
                          ["--cell", ARM_NATIVE.replace("ubuntu24-arm64", "ubuntu24-x86_64")]]:
            with self.subTest(selection=selection), patch.object(launch, "run") as run, \
                    patch.object(sys, "argv", ["focus", "--output", ".local/focused", *selection]), \
                    contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as refused:
                    launch.main()
                self.assertEqual(refused.exception.code, 2)
                run.assert_not_called()

    def test_focused_browser_cli_accepts_only_one_exact_local_cell(self):
        launch = script("run-g6-058-focused")
        for focus in (ARM_CHROME_WSS, ARM_FIREFOX_WSS):
            with self.subTest(focus=focus), patch.object(launch, "run", return_value=0) as run, \
                    patch.dict(os.environ, {}, clear=True), \
                    patch.object(sys, "argv", ["focus", "--output", ".local/focused", "--cell", focus]):
                self.assertEqual(launch.main(), 0)
                run.assert_called_once()
                self.assertEqual(run.call_args.kwargs, dict(focused_cell=focus))

    def test_refused_sound_is_kept_only_on_request_and_only_where_a_browser_decodes_it(self):
        launch = script("run-g6-058-focused")
        option = "--rtc-browser-audio-facts"
        for focus in (ARM_CHROME_WSS, ARM_FIREFOX_WSS):
            for requested in (False, True):
                with self.subTest(focus=focus, requested=requested), \
                        patch.object(launch, "run", return_value=0) as run, \
                        patch.dict(os.environ, {}, clear=True), \
                        patch.object(sys, "argv", ["focus", "--output", ".local/focused", "--cell", focus,
                                                   *([option] if requested else [])]):
                    self.assertEqual(launch.main(), 0)
                    self.assertIs(run.call_args.args[1].rtc_browser_audio_facts, requested)
        for focus in (ARM_NATIVE, ARM_REMOTE):
            with self.subTest(focus=focus), patch.object(launch, "run") as run, \
                    patch.dict(os.environ, {}, clear=True), \
                    patch.object(sys, "argv", ["focus", "--output", ".local/focused", "--cell", focus, option]), \
                    contextlib.redirect_stderr(io.StringIO()) as shown, self.assertRaises(SystemExit) as refused:
                launch.main()
            self.assertEqual(refused.exception.code, 2)
            self.assertIn("records refused sound", shown.getvalue())
            run.assert_not_called()

    def test_unowned_or_wrong_host_worker_refuses_before_touching_output(self):
        driver = script("run-gate6-transport-matrix")
        for owned in [False, True]:
            with self.subTest(owned=owned), tempfile.TemporaryDirectory() as temp:
                output = Path(temp) / "new-output"
                env = dict(CONNECT_MATRIX_STORAGE_CONTROL="/original/storage", CONNECT_MATRIX_STORAGE_TOKEN="test-token") if owned else {}
                with patch.dict(os.environ, env, clear=True), \
                        patch.object(driver.platform, "system", return_value="Darwin"), \
                        patch.object(driver.platform, "machine", return_value="arm64"), \
                        patch.object(sys, "argv", ["worker", "--phase", "worker", "--expected-revision", "a"*40,
                                                   "--focused-cell", ARM_NATIVE, "--output", str(output)]), \
                        contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as refused:
                        driver.main()
                self.assertEqual(refused.exception.code, 2)
                self.assertFalse(output.exists())

    def test_coordinator_launches_only_original_host_and_never_qualifies_matrix(self):
        for focus in (ARM_REMOTE, ARM_NATIVE, ARM_CHROME_WSS, ARM_FIREFOX_WSS):
            with self.subTest(focus=focus), tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                output = root / ".local" / "focus"
                storage = Mock(environment={}, remote_environment={}, failures=[])
                storage.receipt.return_value = {}
                worker = Mock(pid=100)
                worker.poll.return_value = worker.wait.return_value = 0
                selected = dict(id=focus, status="passed")
                finalized = dict(cells=[selected], summary={}, matrix_qualified=True,
                                 task_complete=True, whole_gate_qualified=True)
                git_checks = ["", "a"*40, "a"*40, ""]
                with patch.object(coordinator.platform, "system", return_value="Darwin"), \
                        patch.object(coordinator.platform, "machine", return_value="arm64"), \
                        patch.object(coordinator.subprocess, "check_output", side_effect=git_checks), \
                        patch.object(coordinator.subprocess, "Popen", return_value=worker) as popen, \
                        patch.object(coordinator, "inventory", return_value={"cells": [selected]}), \
                        patch.object(coordinator, "CoordinatorStorage", return_value=storage), \
                        patch.object(coordinator, "refresh_reports", return_value=True), \
                        patch.object(coordinator, "merge_hosts", return_value=finalized), \
                        patch.object(coordinator, "render"), contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(coordinator.run(root, SimpleNamespace(output=output), focused_cell=focus), 0)
                popen.assert_called_once()
                command = popen.call_args.args[0]
                self.assertEqual(command[0], "colima")
                self.assertEqual(command.count("--focused-cell"), 1)
                self.assertEqual(command[command.index("--focused-cell") + 1], focus)
                self.assertFalse(finalized["matrix_qualified"])
                self.assertFalse(finalized["task_complete"])
                self.assertFalse(finalized["whole_gate_qualified"])

    def test_focused_browser_arguments_keep_full_quality_and_isolate_diagnostics(self):
        driver = script("run-gate6-transport-matrix")
        matrix = driver.configure_execution(driver.inventory(ROOT, "a"*40),
            dict(server="ubuntu24-arm64", execution_blockers=[]), "full")
        args = SimpleNamespace(stage="full", chrome=None, firefox=None, browser_image=None, rtc_audio_facts=False)
        directory = Path(".local/quality")
        diagnostics = {
            ARM_CHROME_WSS: ["--trace-peer-read-admission"],
            ARM_FIREFOX_WSS: ["--trace-peer-read-admission", "--trace-snapshot-lifecycle",
                              "--trace-replacement-terminal"],
        }
        requested = {flag for flags in diagnostics.values() for flag in flags}
        browser_cells = [cell for cell in matrix["cells"] if cell["execution"]["producer"] == "browser-quality"]
        self.assertEqual(len(browser_cells), 12)
        for cell in browser_cells:
            original = driver.browser_fixture_arguments(cell, args, directory, None)
            self.assertNotIn("--trace-peer-read-admission", original)
            self.assertEqual(original[original.index("--stage") + 1], "quality")
            self.assertEqual(original[original.index("--resource-cycles") + 1], "3")
            firefox = cell["transport"] == "firefox-wss-webrtc"
            self.assertEqual("--rtc-source-frame-witness" in original, firefox)
            self.assertEqual("--firefox-native-source" in original, firefox)
            for focus in (ARM_REMOTE, *diagnostics):
                with self.subTest(cell=cell["id"], focus=focus):
                    focused = driver.browser_fixture_arguments(cell, args, directory, focus)
                    self.assertEqual([arg for arg in focused if arg not in requested], original)
                    self.assertEqual([arg for arg in focused if arg in requested],
                                     diagnostics.get(focus, []) if focus == cell["id"] else [])

    def test_exited_focused_snapshot_leaves_other_cells_untouched(self):
        report = dict(cells=[
            dict(id=ARM_REMOTE, server="ubuntu24-arm64", status="running", required_checks=["media"]),
            dict(id=ARM_NATIVE, server="ubuntu24-arm64", status="not-run", required_checks=["media"]),
        ])
        terminal = coordinator.finalize_snapshot(report, "ubuntu24-arm64", focused_cell=ARM_REMOTE)
        self.assertEqual(terminal["cells"][0]["status"], "blocked")
        self.assertEqual(terminal["cells"][1], report["cells"][1])

    def test_owned_worker_dispatches_only_the_requested_case(self):
        driver = script("run-gate6-transport-matrix")
        revision = "a" * 40
        matrix = driver.inventory(ROOT, revision)
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / ".local" / "worker"
            env = dict(CONNECT_MATRIX_STORAGE_CONTROL="/original/storage", CONNECT_MATRIX_STORAGE_TOKEN="test-token")
            with patch.dict(os.environ, env, clear=True), \
                    patch.object(driver, "ROOT", root), patch.object(driver.os, "chdir"), \
                    patch.object(driver, "inventory", return_value=matrix), \
                    patch.object(driver.platform, "system", return_value="Linux"), \
                    patch.object(driver.platform, "machine", return_value="aarch64"), \
                    patch.object(driver, "check_example_lockfiles") as lockfiles, \
                    patch.object(driver, "probe", return_value=dict(server="ubuntu24-arm64", execution_blockers=[])), \
                    patch.object(driver.subprocess, "check_output", side_effect=[revision, ""]), \
                    patch.object(driver.subprocess, "run") as prepare, \
                    patch.object(driver, "execute_selected") as execute, \
                    patch.object(sys, "argv", ["worker", "--phase", "worker", "--expected-revision", revision,
                                               "--focused-cell", ARM_REMOTE, "--output", str(output)]), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(driver.main(), 1)
            execute.assert_called_once()
            self.assertEqual(execute.call_args.args[1], [ARM_REMOTE])
            self.assertEqual(lockfiles.call_args.args[2], driver.CELL_EXAMPLES)
            self.assertEqual(prepare.call_count, 2)
            report = json.loads((output / "matrix.json").read_text())
            self.assertFalse(report["matrix_qualified"])
            self.assertEqual(report["focused_cell"], ARM_REMOTE)
            self.assertNotIn("full-run-preflight.json", {p.name for p in output.iterdir()})

    def test_focused_worker_reuses_preflight_and_terminal_guest_drain_rules(self):
        driver = script("run-gate6-transport-matrix")
        for entered in [False, True]:
            with self.subTest(entered=entered), tempfile.TemporaryDirectory() as temp:
                output = Path(temp)
                cell = dict(id=MAC_REMOTE, server="macos-arm64", network="remote-profile-fixture",
                            transport="chrome-webtransport", signing="EdDSA", status="not-run",
                            execution=dict(runnable=True, attempted=False), required_checks=["media"])
                matrix = dict(focused_cell=MAC_REMOTE, cells=[cell], requested_stage="full",
                              execution_environment=dict(server="macos-arm64"), source_revision="a"*40)
                holder = output / "cells/macos-arm64/remote-profile-fixture/chrome-webtransport/EdDSA"
                holder.mkdir(parents=True)
                report = {"passed": True} if entered else {
                    "failure": {"name": "StorageAdmissionError"},
                    "remote_client_owner": {
                        "format": "connect/mac-linux-owner/1",
                        "preflight_only": True, "guest_job_started": False,
                        "unentered_custody_confirmed": True, "all_guest_owners_joined": True,
                        "original_vm_lease_joined": True,
                    },
                }
                admission = Mock(return_value=dict(admitted=True))
                execute = Mock(return_value=(report, "b"*64, 0 if entered else 1))
                drain_guest = Mock(return_value=dict(verified=True))
                with patch.object(driver.platform, "system", return_value="Darwin"), \
                        patch.object(driver, "summarize"), \
                        patch.object(driver, "evaluate_cell", side_effect=lambda target, *_a, **_kw: target.update(status="passed")), \
                        patch("lib.matrix_archive.archive_joined", return_value=dict(verified=True)) as archive:
                    driver.execute_selected(matrix, [MAC_REMOTE], output, execute,
                                            storage_admit=admission, drain_guest=drain_guest)
                admission.assert_called_once_with(cell)
                execute.assert_called_once_with(cell)
                if entered:
                    drain_guest.assert_called_once_with(cell, holder)
                    archive.assert_called_once_with(holder, report)
                    self.assertEqual(cell["status"], "passed")
                    self.assertTrue(cell["execution"]["guest_payload_custody"]["verified"])
                else:
                    drain_guest.assert_not_called()
                    archive.assert_not_called()
                    self.assertEqual(cell["reason"], "storage-preflight-before-guest-entry")
                    self.assertTrue(cell["execution"]["guest_preflight_custody"]["original_vm_lease_joined"])


if __name__ == "__main__":
    unittest.main()
