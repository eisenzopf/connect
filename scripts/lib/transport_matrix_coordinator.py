"""One local run owns both ARM hosts and schedules their workers serially."""
import copy
import datetime
import html
import json
import os
from pathlib import Path
import platform
import signal
import subprocess
import sys
import time
import uuid

from .matrix_storage import CoordinatorStorage, MetadataReserve, atomic_json, atomic_bytes
from .transport_matrix import inventory
from .transport_matrix_execution import merge_hosts, configure_execution
from .transport_matrix_verdict import blocked, summarize


VM_ENV = dict(PATH="/opt/cargo/bin:/opt/node/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    RUSTUP_HOME="/opt/rustup", CARGO_HOME="/opt/cargo", CARGO_BUILD_JOBS="6",
    CARGO_TARGET_DIR="/workspace/.local/target-arm64", CARGO_PROFILE_RELEASE_DEBUG="0",
    CARGO_NET_OFFLINE="true", CONNECT_GATE6_OWNED_LINUX_VM="connect-gate6")
_METADATA_RESERVE = None
IMAGE = "sha256:2856c7b7ae4eea13ba0fb4a5605b4f182557f0b1842f45efebd2c03ea66e9e6c"

FOCUSED_BROWSER_DIAGNOSTICS = {
    "G6-058/macos-arm64/local/chrome-wss-webrtc/ES256": ("--trace-peer-read-admission",),
    "G6-058/macos-arm64/local/firefox-wss-webrtc/ES256": (
        "--trace-peer-read-admission", "--trace-snapshot-lifecycle", "--trace-replacement-terminal",
    ),
}

FOCUSED_RECOVERY_CELLS = {
    "G6-058/macos-arm64/remote-profile-fixture/chrome-webtransport/EdDSA": "macos-arm64",
    "G6-058/ubuntu24-arm64/local/native-quic/EdDSA": "ubuntu24-arm64",
    "G6-058/macos-arm64/local/native-quic/EdDSA": "macos-arm64",
    "G6-058/macos-arm64/local/native-quic/ES256": "macos-arm64",
    **dict.fromkeys(FOCUSED_BROWSER_DIAGNOSTICS, "macos-arm64"),
}


def write(path, value):
    atomic_json(path, value, reserve=_METADATA_RESERVE)


def render(matrix, path, *, reserve=None):
    esc = lambda value: html.escape(str(value))
    focus = matrix.get("focused_cell")
    mac_local = matrix.get("execution_phase") == "mac-local"
    cells = matrix["cells"]
    if mac_local:
        title = "G6-058 Mac-local prequalification"
        selected = set(matrix["selected_cells"])
        cells = [cell for cell in cells if cell["id"] in selected]
        summary = summarize({"cells": cells})
    else:
        title = "G6-058 focused recovery" if focus else "G6-058 full 32-cell run"
        summary = summarize(matrix)
    rows = []
    for cell in cells:
        if focus and cell["id"] != focus:
            continue
        checks = cell.get("check_results", {})
        detail = "".join(f'<li class="{esc(r["status"])}"><b>{esc(r["status"])}</b> {esc(name)}'
            f'{": " + esc(r["reason"]) if r.get("reason") else ""}</li>' for name, r in checks.items())
        rows.append(f'<tr><td>{esc(cell["id"].removeprefix("G6-058/"))}</td><td>{esc(cell["status"])}</td>'
                    f'<td><details><summary>{sum(r["status"] == "passed" for r in checks.values())}/{len(cell["required_checks"])} requirements passed</summary><ul>{detail}</ul></details></td></tr>')
    page = f'<!doctype html><meta charset="utf-8"><meta http-equiv="refresh" content="5"><title>{title}</title>'
    page += '<style>body{font:16px system-ui;margin:32px;max-width:1400px;color:#18202b}table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:10px;border-bottom:1px solid #ddd}li{margin:8px 0}.passed{color:#146b3a}.failed{color:#b51c28}.blocked{color:#895500}summary{cursor:pointer}code{overflow-wrap:anywhere}</style>'
    hosts = "Owner’s Mac Studio." if mac_local else "Owner’s Mac Studio and local Ubuntu ARM VM."
    page += f'<h1>{title}</h1><p>Candidate <code>{esc(matrix["source_revision"])}</code>. {hosts}</p>'
    page += '<p>' + esc(json.dumps(summary["cells"])) + '</p><p>Requirements: ' + esc(json.dumps(summary["checks"])) + '</p>'
    if mac_local:
        page += '<p>Eight original Mac loopback cells use their complete workloads and requirement checks. Full matrix qualification remains a separate run.</p>'
    elif focus:
        page += '<p>One original workload selected for diagnosis. Full matrix qualification requires its separate 32-cell run.</p>'
    else:
        page += '<p>Blocked means a prerequisite or observation is unavailable. It is not a pass or an executed behavior test. Every full run schedules all 32 cells and evaluates all 432 requirement verdicts.</p>'
    page += '<table><thead><tr><th>Server / network / transport / signing</th><th>Cell</th><th>Requirements</th></tr></thead><tbody>' + ''.join(rows) + '</tbody></table>'
    atomic_bytes(path, page.encode(), reserve=reserve if mac_local else _METADATA_RESERVE)




def finalize_snapshot(report, host, *, focused_cell=None):
    """An exited worker cannot provide more evidence for unfinished cells.

    Keep the original snapshot immutable, including its recorded attempt flags.
    Completed cells and requirement verdicts retain their original evidence.
    """
    report = copy.deepcopy(report)
    for cell in report.get("cells", []):
        if focused_cell is not None and cell["id"] != focused_cell:
            continue
        if cell["server"] != host or cell["status"] not in {"running", "not-run"}:
            continue
        reason = "host-worker-exited-without-terminal-cell-evidence"
        cell["terminal_snapshot"] = dict(host_worker_exited=True, original_cell_status=cell["status"])
        cell.update(status="blocked", reason=reason)
        results = cell.setdefault("check_results", {})
        for name in cell["required_checks"]:
            if results.get(name, {}).get("status") not in {"passed", "failed", "blocked"}:
                results[name] = blocked(reason, category="environment")
    return report


def refresh_reports(root, revision, workers, reports, read_report, *, focused_cell=None):
    """A terminal decision requires snapshots read after every original exit.

    A worker can write its final report and exit while this loop is reading
    another host. Capture exits first so that case always gets another read.
    An unreadable final snapshot is explicit missing evidence, never the last
    cached (possibly still-running) snapshot presented as a completed run.
    """
    exited = {host: process.poll() is not None for host, process in workers.items()}
    for host in workers:
        try:
            report = read_report(host)
            if focused_cell is not None and (
                report.get("focused_cell") != focused_cell
                or any(cell["status"] != "not-run" for cell in report["cells"]
                       if cell["id"] != focused_cell)
            ):
                raise ValueError("Original focused worker selected another workload")
            reports[host] = finalize_snapshot(report, host, focused_cell=focused_cell) if exited[host] else report
        except (OSError, ValueError, subprocess.SubprocessError):
            if not exited[host]:
                continue
            reason = ("host-final-snapshot-unavailable" if host in reports else
                      "host-worker-failed-before-fixture")
            report = configure_execution(inventory(root, revision), dict(server=host,
                execution_blockers=[reason], browsers={}), "full")
            if focused_cell is not None:
                report["focused_cell"] = focused_cell
            for cell in report["cells"]:
                if cell["server"] == host and (focused_cell is None or cell["id"] == focused_cell):
                    cell.update(status="blocked", reason=reason)
                    cell["check_results"] = {name: blocked(reason, category="environment")
                                            for name in cell["required_checks"]}
            reports[host] = report
    return all(exited.values())


def run(root, args, *, focused_cell=None):
    global _METADATA_RESERVE
    if focused_cell is not None and (
        not isinstance(focused_cell, str) or focused_cell not in FOCUSED_RECOVERY_CELLS
    ):
        raise ValueError("One exact approved focused recovery cell required")
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        raise ValueError("Start the complete two-host run on the owner's Mac Studio")
    output = args.output.resolve()
    if not output.is_relative_to((root / ".local").resolve()):
        raise ValueError("Results must stay under ignored .local")
    if subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True).strip():
        raise ValueError("Commit the complete candidate before running the matrix")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if focused_cell and (FOCUSED_RECOVERY_CELLS[focused_cell] == "ubuntu24-arm64"
                         or "/remote-profile-fixture/" in focused_cell):
        guest_git = ["colima", "--profile", "connect-gate6", "ssh", "--", "git", "-C", "/workspace"]
        guest_revision = subprocess.check_output([*guest_git, "rev-parse", "HEAD"], text=True, timeout=10).strip()
        guest_status = subprocess.check_output([*guest_git, "status", "--porcelain"], text=True, timeout=10).strip()
        if guest_revision != revision or guest_status:
            raise ValueError("Prepare the same clean focused candidate in the owned ARM guest")
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    base = inventory(root, revision)
    run_id = "g6-058-" + uuid.uuid4().hex
    remote_output = Path("/workspace/.local") / run_id
    hosts = (FOCUSED_RECOVERY_CELLS[focused_cell],) if focused_cell else ("macos-arm64", "ubuntu24-arm64")
    selected = [focused_cell] if focused_cell else [c["id"] for c in base["cells"]]
    receipt_format = "connect/g6-058-focused-run/1" if focused_cell else "connect/g6-058-full-run/1"
    state = dict(format=receipt_format, run_id=run_id, stage="running",
        host_scheduling="serial", host_executions={host: {"stage": "queued"} for host in hosts},
        source_revision=revision, controller_pid=os.getpid(), selected_cells=selected,
        source_guard_active=True, started_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
    storage = CoordinatorStorage(root, output, remote_output, revision)
    _METADATA_RESERVE = storage.reserve
    state["storage_control_verified"] = True
    write(output / "state.json", state)
    workers, logs, reports = {}, [], {}
    worker = ["--phase", "worker", "--stage", "full", "--expected-revision", revision]
    if focused_cell is not None:
        worker += ["--focused-cell", focused_cell]
    # Both original hosts explicitly use the prospective Firefox profile.
    worker += ["--rtc-source-frame-witness"]
    if getattr(args, "rtc_audio_facts", False):
        worker += ["--rtc-audio-facts"]
    mac_command = [sys.executable, str(root / "scripts/run-gate6-transport-matrix.py"), *worker, "--output", str(output / "macos-arm64")]
    for name in ("chrome", "firefox"):
        if binary := getattr(args, name, None):
            mac_command += ["--" + name, str(binary)]
    if scratch := getattr(args, "mac_local_scratch_parent", None):
        mac_command += ["--mac-local-scratch-parent", str(scratch)]
    linux_command = ["colima", "--profile", "connect-gate6", "ssh", "--", "env",
        *(key + "=" + value for key, value in dict(VM_ENV, **storage.remote_environment).items()), "python3", "/workspace/scripts/run-gate6-transport-matrix.py",
        *worker, "--output", str(remote_output), "--browser-image", getattr(args, "browser_image", None) or IMAGE]
    commands = {"macos-arm64": mac_command, "ubuntu24-arm64": linux_command}
    def read_report(host):
        if host == "macos-arm64":
            return json.loads((output / host / "matrix.json").read_text())
        return storage.remote_snapshot()

    try:
        last = None
        for host in hosts:
            command = commands[host]
            log = (output / (host + ".log")).open("xb")
            logs.append(log)
            worker_env = dict(os.environ, **storage.environment)
            if host == "macos-arm64":
                worker_env["CARGO_BUILD_JOBS"] = "8"
                # Share the normal prebuild cache with the standalone peer.
                worker_env.setdefault("CARGO_TARGET_DIR", str(root / "target"))
            process = subprocess.Popen(command, cwd=root, env=worker_env, stdout=log, stderr=subprocess.STDOUT,
                                       stdin=subprocess.DEVNULL, start_new_session=True)
            workers[host] = process
            execution = state["host_executions"][host]
            execution.update(stage="running", pid=process.pid, started_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
            write(output / "state.json", state)
            while True:
                storage.service()
                worker_done = refresh_reports(root, revision, {host: process}, reports, read_report,
                                              focused_cell=focused_cell)
                merged = merge_hosts(base, list(reports.values()))
                merged.update(run_id=run_id, execution_phase="run", storage=storage.receipt())
                if focused_cell is not None:
                    merged.update(execution_phase="focused", focused_cell=focused_cell,
                                  matrix_qualified=False, task_complete=False, whole_gate_qualified=False)
                if storage.failures:
                    merged["matrix_qualified"] = False
                    merged["task_complete"] = False
                write(output / "matrix.json", merged)
                render(merged, output / "status.html")
                current = json.dumps(merged["summary"], sort_keys=True)
                if current != last:
                    print(current, flush=True)
                    last = current
                if worker_done:
                    break
                time.sleep(2)
            execution.update(stage="joined", exit_code=process.wait(), joined_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
            write(output / "state.json", state)
        storage.service()
        merged["storage"] = storage.receipt()
        if storage.failures:
            merged["matrix_qualified"] = False
            merged["task_complete"] = False
        write(output / "matrix.json", merged)
        state.update(stage="complete", source_guard_active=False, storage=storage.receipt(),
            worker_exit_codes={host: process.wait() for host, process in workers.items()},
            linux_evidence_directory=str(remote_output), summary=merged["summary"],
            matrix_qualified=merged["matrix_qualified"])
        if focused_cell is not None:
            cell = next(cell for cell in merged["cells"] if cell["id"] == focused_cell)
            state["focused_cell_status"] = cell["status"]
            worker_code = state["worker_exit_codes"][hosts[0]]
            return 0 if worker_code == 0 and cell["status"] == "passed" and not storage.failures else 1
        return 0 if merged["matrix_qualified"] else 1
    finally:
        for process in workers.values():
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                process.wait(timeout=30)
        for log in logs:
            log.close()
        if state["stage"] != "complete":
            state.update(stage="interrupted", source_guard_active=False)
        write(output / "state.json", state)
