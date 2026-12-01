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


MAC_REMOTE = "G6-058/macos-arm64/remote-profile-fixture/chrome-webtransport/EdDSA"
ARM_NATIVE = "G6-058/ubuntu24-arm64/local/native-quic/EdDSA"
MAC_NATIVE = "G6-058/macos-arm64/local/native-quic/EdDSA"
MAC_CHROME_WSS = "G6-058/macos-arm64/local/chrome-wss-webrtc/ES256"
MAC_FIREFOX_WSS = "G6-058/macos-arm64/local/firefox-wss-webrtc/ES256"


class MacLocalRunner(unittest.TestCase):
    def test_refuses_guest_host_and_worker_options_before_creating_output(self):
        driver = script("run-gate6-transport-matrix")
        refused = [
            ("Linux", "aarch64", "run", []),
            ("Darwin", "x86_64", "run", []),
            ("Darwin", "arm64", "probe", []),
            ("Darwin", "arm64", "worker", ["--expected-revision", "a" * 40]),
            ("Darwin", "arm64", "run", ["--browser-image", "sha256:" + "b" * 64]),
            ("Darwin", "arm64", "run", ["--focused-cell", MAC_REMOTE]),
            ("Darwin", "arm64", "run", ["--stage", "quality"]),
        ]
        for system, machine, phase, options in refused:
            with self.subTest(system=system, machine=machine, phase=phase, options=options), \
                    tempfile.TemporaryDirectory() as temp:
                output = Path(temp) / "new-output"
                with patch.dict(os.environ, {}, clear=True), \
                        patch.object(driver.platform, "system", return_value=system), \
                        patch.object(driver.platform, "machine", return_value=machine), \
                        patch.object(coordinator, "run") as run, \
                        patch.object(sys, "argv", ["matrix", "--phase", phase, "--mac-local-only",
                                                  "--output", str(output), *options]), \
                        contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises(SystemExit) as error:
                        driver.main()
                self.assertEqual(error.exception.code, 2)
                self.assertFalse(output.exists())
                run.assert_not_called()

    def test_selects_original_eight_full_local_cells_without_shared_coordinator(self):
        driver = script("run-gate6-transport-matrix")
        revision = "a" * 40
        matrix = driver.inventory(ROOT, revision)
        expected = ["G6-058/macos-arm64/local/" + transport + "/" + signing
                    for transport in ("native-quic", "chrome-webtransport",
                                      "chrome-wss-webrtc", "firefox-wss-webrtc")
                    for signing in ("EdDSA", "ES256")]
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            output = root / ".local" / "mac-local"
            admission = {"admitted": True}

            def admit_each(matrix, ids, _output, _execute, *, storage_admit, **_cleanup):
                for cell in driver.select_cells(matrix, ids):
                    self.assertIs(storage_admit(cell), admission)

            with patch.dict(os.environ, {}, clear=True), \
                    patch.object(driver, "ROOT", root), patch.object(driver.os, "chdir"), \
                    patch.object(driver, "inventory", return_value=matrix), \
                    patch.object(driver.platform, "system", return_value="Darwin"), \
                    patch.object(driver.platform, "machine", return_value="arm64"), \
                    patch.object(driver, "probe", return_value=dict(server="macos-arm64", execution_blockers=[])), \
                    patch.object(driver.subprocess, "check_output", side_effect=[revision, ""]), \
                    patch.object(driver.subprocess, "run") as prepare, \
                    patch.object(driver, "local_spool_admission", return_value=admission) as local_admission, \
                    patch("lib.matrix_storage.await_admission", side_effect=AssertionError("VM broker")), \
                    patch.object(driver, "execute_selected", side_effect=admit_each) as execute, \
                    patch.object(coordinator, "run") as run, \
                    patch.object(sys, "argv", ["matrix", "--phase", "run", "--mac-local-only",
                                               "--output", str(output)]), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(driver.main(), 1)
            run.assert_not_called()
            execute.assert_called_once()
            selected = execute.call_args.args[1]
            self.assertCountEqual(selected, expected)
            self.assertEqual(prepare.call_count, 2)
            self.assertEqual(local_admission.call_count, 8)
            result = json.loads((output / "matrix.json").read_text())
            self.assertFalse(result["matrix_qualified"])
            self.assertFalse(result["mac_local_qualified"])
            self.assertEqual(result["selected_cells"], selected)
            self.assertEqual(len(result["cells"]), 32)
            chosen = driver.select_cells(result, selected)
            self.assertEqual(sum(len(cell["required_checks"]) for cell in chosen), 108)
            self.assertEqual({cell["execution"]["stage"] for cell in chosen}, {"quality", "media"})
            for cell in result["cells"]:
                self.assertEqual(cell["status"], "not-run")
            preflight = json.loads((output / "mac-local-preflight.json").read_text())
            self.assertEqual(preflight["required_cells"], 8)
            self.assertEqual(preflight["selected_cells"], selected)
            html = (output / "status.html").read_text()
            self.assertEqual(html.count("<tr><td>"), 8)
            self.assertIn("Mac-local prequalification", html)
            self.assertNotIn("remote-profile-fixture", html)
            self.assertNotIn("ubuntu24-arm64", html)

    def test_rejects_mac_local_row_bound_to_unsupported_client(self):
        driver = script("run-gate6-transport-matrix")
        matrix = driver.inventory(ROOT, "a" * 40)
        selected = driver.mac_local_cell_ids(matrix)
        cell = driver.select_cells(matrix, [selected[0]])[0]
        cell["expected_client_platform"] = "ubuntu24-arm64"
        with self.assertRaisesRegex(ValueError, "Original Mac-local cell inventory"):
            driver.mac_local_cell_ids(matrix)

    def test_alternate_browser_scratch_reaches_only_mac_loopback_producers(self):
        driver = script("run-gate6-transport-matrix")
        matrix = driver.configure_execution(driver.inventory(ROOT, "a" * 40),
            dict(server="macos-arm64", execution_blockers=[]), "full")
        scratch = Path("/tmp/private-scratch")
        args = SimpleNamespace(stage="full", chrome=None, firefox=None,
            browser_image=None, rtc_audio_facts=False, mac_local_scratch_parent=scratch)
        for cell in matrix["cells"]:
            if cell["transport"] == "native-quic":
                continue
            with self.subTest(cell=cell["id"]):
                command = driver.browser_fixture_arguments(cell, args, Path(".local/test"), None)
                flag = "--mac-local-scratch-parent"
                if (cell["server"], cell["network"]) == ("macos-arm64", "local"):
                    self.assertEqual(command[command.index(flag) + 1], str(scratch))
                else:
                    self.assertNotIn(flag, command)

class FocusedRunner(unittest.TestCase):
    def test_cli_refuses_implicit_multiple_and_unapproved_cases(self):
        launch = script("run-g6-058-focused")
        for selection in [[], ["--cell", MAC_REMOTE, "--cell", ARM_NATIVE],
                          ["--cell", MAC_REMOTE, "--cell", MAC_REMOTE],
                          ["--cell", MAC_CHROME_WSS, "--cell", MAC_FIREFOX_WSS],
                          ["--cell", "all"], ["--cell", "G6-058/ubuntu24-arm64/local/native-quic/ES256"],
                          ["--cell", MAC_CHROME_WSS.replace("ES256", "EdDSA")],
                          ["--cell", MAC_FIREFOX_WSS.replace("/local/", "/remote-profile-fixture/")],
                          ["--cell", MAC_FIREFOX_WSS.replace("macos-arm64", "ubuntu24-arm64")]]:
            with self.subTest(selection=selection), patch.object(launch, "run") as run, \
                    patch.object(sys, "argv", ["focus", "--output", ".local/focused", *selection]), \
                    contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as refused:
                    launch.main()
                self.assertEqual(refused.exception.code, 2)
                run.assert_not_called()

    def test_focused_browser_cli_accepts_only_one_exact_local_cell(self):
        launch = script("run-g6-058-focused")
        for focus in (MAC_CHROME_WSS, MAC_FIREFOX_WSS):
            with self.subTest(focus=focus), patch.object(launch, "run", return_value=0) as run, \
                    patch.dict(os.environ, {}, clear=True), \
                    patch.object(sys, "argv", ["focus", "--output", ".local/focused", "--cell", focus]):
                self.assertEqual(launch.main(), 0)
                run.assert_called_once()
                self.assertEqual(run.call_args.kwargs, dict(focused_cell=focus))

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
        for focus, command_prefix in [(MAC_REMOTE, sys.executable), (ARM_NATIVE, "colima"),
                                      (MAC_NATIVE, sys.executable), (MAC_CHROME_WSS, sys.executable),
                                      (MAC_FIREFOX_WSS, sys.executable)]:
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
                git_checks = ["", "a"*40] + (["a"*40, ""] if focus in (MAC_REMOTE, ARM_NATIVE) else [])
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
                self.assertEqual(command[0], command_prefix)
                self.assertEqual(command.count("--focused-cell"), 1)
                self.assertEqual(command[command.index("--focused-cell") + 1], focus)
                self.assertFalse(finalized["matrix_qualified"])
                self.assertFalse(finalized["task_complete"])
                self.assertFalse(finalized["whole_gate_qualified"])

    def test_focused_browser_arguments_keep_full_quality_and_isolate_diagnostics(self):
        driver = script("run-gate6-transport-matrix")
        matrix = driver.configure_execution(driver.inventory(ROOT, "a"*40),
            dict(server="macos-arm64", execution_blockers=[]), "full")
        args = SimpleNamespace(stage="full", chrome=None, firefox=None, browser_image=None, rtc_audio_facts=False)
        directory = Path(".local/quality")
        diagnostics = {
            MAC_CHROME_WSS: ["--trace-peer-read-admission"],
            MAC_FIREFOX_WSS: ["--trace-peer-read-admission", "--trace-snapshot-lifecycle",
                              "--trace-replacement-terminal"],
        }
        requested = {flag for flags in diagnostics.values() for flag in flags}
        browser_cells = [cell for cell in matrix["cells"] if cell["execution"]["producer"] == "browser-quality"]
        self.assertEqual(len(browser_cells), 24)
        for cell in browser_cells:
            original = driver.browser_fixture_arguments(cell, args, directory, None)
            self.assertNotIn("--trace-peer-read-admission", original)
            self.assertEqual(original[original.index("--stage") + 1], "quality")
            self.assertEqual(original[original.index("--resource-cycles") + 1], "3")
            firefox = cell["transport"] == "firefox-wss-webrtc"
            self.assertEqual("--rtc-source-frame-witness" in original, firefox)
            self.assertEqual("--firefox-native-source" in original, firefox)
            for focus in (MAC_REMOTE, *diagnostics):
                with self.subTest(cell=cell["id"], focus=focus):
                    focused = driver.browser_fixture_arguments(cell, args, directory, focus)
                    self.assertEqual([arg for arg in focused if arg not in requested], original)
                    self.assertEqual([arg for arg in focused if arg in requested],
                                     diagnostics.get(focus, []) if focus == cell["id"] else [])

    def test_exited_focused_snapshot_leaves_other_cells_untouched(self):
        report = dict(cells=[
            dict(id=MAC_REMOTE, server="macos-arm64", status="running", required_checks=["media"]),
            dict(id=MAC_NATIVE, server="macos-arm64", status="not-run", required_checks=["media"]),
        ])
        terminal = coordinator.finalize_snapshot(report, "macos-arm64", focused_cell=MAC_REMOTE)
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
                    patch.object(driver.platform, "system", return_value="Darwin"), \
                    patch.object(driver.platform, "machine", return_value="arm64"), \
                    patch.object(driver, "probe", return_value=dict(server="macos-arm64", execution_blockers=[])), \
                    patch.object(driver.subprocess, "check_output", side_effect=[revision, ""]), \
                    patch.object(driver.subprocess, "run") as prepare, \
                    patch.object(driver, "execute_selected") as execute, \
                    patch.object(sys, "argv", ["worker", "--phase", "worker", "--expected-revision", revision,
                                               "--focused-cell", MAC_REMOTE, "--output", str(output)]), \
                    contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(driver.main(), 1)
            execute.assert_called_once()
            self.assertEqual(execute.call_args.args[1], [MAC_REMOTE])
            self.assertEqual(prepare.call_count, 2)
            report = json.loads((output / "matrix.json").read_text())
            self.assertFalse(report["matrix_qualified"])
            self.assertEqual(report["focused_cell"], MAC_REMOTE)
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
