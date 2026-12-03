#!/usr/bin/env python3
"""Qualify signed native handoff recovery on the Mac in both model-version directions."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
CASE = "successive_interruption::co_r025_server_death_after_recorded_second_switch_before_completion"
TARGET = "orchestration_qualification"


def sha256(path):
    with path.open("rb") as fp:
        return hashlib.file_digest(fp, "sha256").hexdigest()


def build(source, work, label):
    trace = work / f"cargo-{label}.jsonl"
    command = ["cargo", "test", "--locked", "--offline", "-p", "connect-installation-conformance",
               "--test", TARGET, "--no-run", "--message-format=json-render-diagnostics"]
    with trace.open("w") as fp:
        subprocess.run(command, cwd=source, stdout=fp, check=True)
    artifacts = [entry for line in trace.read_text().splitlines()
                 if (entry := json.loads(line)).get("reason") == "compiler-artifact"]
    required = {"connect_service", "connect_store", "connect_server", "connect_client"}
    normal = {e["target"]["name"] for e in artifacts if "test-support" not in e["features"]}
    if not required.issubset(normal) or any(
        e["target"]["name"] in required and "test-support" in e["features"] for e in artifacts
    ):
        raise ValueError("Missing ordinary client, server, service, or Store in the build trace")
    binary, = [Path(e["executable"]) for e in artifacts
               if e["target"]["name"] == TARGET and e["executable"]]
    copy = work / f"qualification-{label}"
    shutil.copy2(binary, copy)
    return copy


def build_pair(work):
    # Both executables come from the same committed tree. Only the compiled
    # chart differs. Never replace a file in the contributor's checkout.
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    print(f"Building committed source {commit}", flush=True)
    subprocess.run(["bash", ROOT / "scripts/prepare-dependencies.sh"], check=True)
    source = work / "source"
    source.mkdir()
    archive = work / "source.tar"
    subprocess.run(["git", "archive", "--output", archive, commit], cwd=ROOT, check=True)
    subprocess.run(["tar", "-xf", archive, "-C", source], check=True)
    archive.unlink()
    (source / ".deps").symlink_to((ROOT / ".deps").resolve(), target_is_directory=True)
    subprocess.run(["bash", source / "scripts/prepare-dependencies.sh"], check=True)
    current = source / "orchestration/connect.yaml"
    current_bytes = current.read_bytes()
    current.write_bytes((source / "orchestration/history/v1.yaml").read_bytes())
    v1 = build(source, work, "v1")
    current.write_bytes(current_bytes)
    v2 = build(source, work, "v2")
    return v1, v2


def verify(reader, writer, direction, work):
    folder = work / direction
    folder.mkdir(mode=0o700)
    env = dict(os.environ, CONNECT_COS05_WRITER_EXECUTABLE=str(writer),
               CONNECT_COS05_MODEL_RECOVERY=direction, TMPDIR=str(folder))
    log = folder / "run.log"
    with log.open("w") as fp:
        completed = subprocess.run([reader, "--exact", CASE, "--test-threads=1", "--nocapture"],
                                   env=env, stdout=fp, stderr=subprocess.STDOUT)
    lines = log.read_text().splitlines()
    if completed.returncode or not any(line.startswith("test result: ok. 1 passed; 0 failed;")
                                        for line in lines):
        raise RuntimeError(f"{direction} did not pass. See {log}")
    marker = "successive-interruption-receipt "
    receipts = [json.loads(line.split(marker, 1)[1]) for line in lines if marker + "{" in line]
    receipt, = receipts
    model = receipt["model_recovery"]
    writer_version, reader_version = (1, 2) if direction == "supported" else (2, 1)
    pin = receipt["original_admission"]["fact"]
    if (model["expected"], model["writer"]["version"], model["reader"]["version"]) != (
            direction, writer_version, reader_version):
        raise ValueError(f"Unexpected release pair in {log}")
    if pin["model_version"] != writer_version or pin["model_sha256"] != model["writer"]["sha256"]:
        raise ValueError(f"Original does not identify its writer in {log}")
    if (receipt["prekill_publications"], receipt["postrestart_publications"]) != (1, 0):
        raise ValueError(f"Unexpected physical publication count in {log}")
    original = receipt["second_original"]
    effect, = receipt["second_effects"]
    if (receipt["original_admission"]["record_id"] != original
            or receipt["recovered_state"] != "unknown"
            or not receipt["same_id_resubmission_returned_original"]
            or (effect["state"], effect["attempt"], effect["correlation_key"]) != ("confirmed", 1, original)
            or receipt["recorded_observation"]["effect_id"] != effect["id"]):
        raise ValueError(f"Recovery lost the original or its confirmed effect in {log}")
    refused = (receipt["recovery_problem"] or {}).get("code") == "unsupported-orchestration-model"
    if refused != (direction == "unsupported"):
        raise ValueError(f"Incorrect signed recovery decision in {log}")
    if refused:
        reopen = receipt["compatible_reopen"]
        if (receipt["signed_status_revisions"] != [receipt["prekill_revision"]] * 2
                or receipt["independent_operation"]["state"] != "completed"
                or reopen["second_original"] != original or reopen["model"] != model["writer"]
                or reopen["physical_publications"] != 0 or reopen["second_effects"] != [effect]
                or not reopen["same_id_resubmission_returned_original"]
                or (reopen["recovery_problem"] or {}).get("code") == "unsupported-orchestration-model"):
            raise ValueError(f"Refusal or subsequent compatible recovery changed the original in {log}")
    print(f"{direction} passed. Results in {log}", flush=True)
    return {"direction": direction, "reader_sha256": sha256(reader),
            "writer_sha256": sha256(writer), "log_sha256": sha256(log), "receipt": receipt}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work-dir", type=Path, default=ROOT / ".local/cos-05/model-recovery",
                        help="Parent for private local build and run artifacts")
    parser.add_argument("--binaries", type=Path, nargs=2, metavar=("V1", "V2"),
                        help="Use two previously built, version-specific qualification executables")
    args = parser.parse_args()
    if platform.system() != "Darwin":
        parser.error("This qualification profile runs on macOS")
    parent = args.work_dir.resolve()
    parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="signed-", dir=parent))
    print(f"Local evidence directory {work}", flush=True)
    if args.binaries:
        v1, v2 = [p.resolve(strict=True) for p in args.binaries]
    else:
        v1, v2 = build_pair(work)
    if sha256(v1) == sha256(v2):
        raise ValueError("The two executable digests must differ")
    results = [verify(v2, v1, "supported", work), verify(v1, v2, "unsupported", work)]
    (work / "results.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
