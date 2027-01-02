"""The named guest's seven dedicated checks. No matrix cells run here."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

from . import incoming_calls, named_evidence

HOOK = "python3 scripts/check-gate6-incoming-calls.py --carried-by G6-100 --refusal-only"
AV_PROGRAM = ("connect-server", "gate6_canonical_webtransport")
AV_LOG = ".local/gate-6/system-components/cases.log"
LOGS = (incoming_calls.REFUSAL_LOG, AV_LOG)
SDK_HTTP_LOGS = ".local/gate-6/sdk-http/"


def components():
    script = Path(__file__).resolve().parents[1] / "verify-gate6-final-system-components.py"
    spec = importlib.util.spec_from_file_location("guest_components", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def inputs(check):
    if not os.environ.get("CONNECT_GATE6_AV_FIXTURE_DIR") or not os.environ.get("CONNECT_GATE6_FFMPEG"):
        raise SystemExit("set CONNECT_GATE6_AV_FIXTURE_DIR and CONNECT_GATE6_FFMPEG to verified guest inputs")
    av = Path(os.environ["CONNECT_GATE6_AV_FIXTURE_DIR"])
    decoder = Path(os.environ["CONNECT_GATE6_FFMPEG"])
    if not av.is_absolute() or not decoder.is_absolute():
        raise SystemExit("the guest requires absolute AV input paths")
    av, decoder = av.resolve(strict=True), decoder.resolve(strict=True)
    return check.check_fixture_inputs(av, av.parent / "vp8-sha256.json", decoder)


def prepare(out, run):
    if not incoming_calls.outside_address_present():
        raise SystemExit(incoming_calls.ADDRESS_HELP)
    inputs(components())
    folder = Path(out).resolve() / run
    folder.mkdir(mode=0o700)
    return folder


def refusal(repo, folder):
    return subprocess.run(HOOK.split(), cwd=repo,
                          env=dict(os.environ, CONNECT_NAMED_GUEST_LOG_ROOT=str(folder))).returncode


def av_cases(exceptions):
    return [test for (crate, program, test), row in exceptions.items()
            if (crate, program) == AV_PROGRAM and row[0] == "ignored-by-design" and row[3] == AV_LOG]


def binary_digest(binary):
    with Path(binary).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def av(repo, folder, binary, listed_digest, exceptions, commit):
    """Reuse the listed binary and the component verifier's exact, ignored case custody."""
    check = components()
    root = Path(repo).resolve()
    source, lock = check.source_identity(root)
    if source != commit:
        raise SystemExit("source changed before the guest AV checks")
    fixture = inputs(check)
    target = AV_PROGRAM[1]
    requested = av_cases(exceptions)
    if not requested or check.CASES_LOG != AV_LOG:
        raise SystemExit("missing dedicated AV assignment")
    # seal_binary checks the original and its private copy against the
    # fingerprint taken before discovery, never a fresh substitute.
    entry = {"path": str(Path(binary).resolve(strict=True)), "sha256": listed_digest}
    identity = {"source": source, "source_lock_sha256": lock, "target": target, "guest_run": folder.name,
                "binary_sha256": entry["sha256"], "fixtures": fixture}
    scratch = Path(tempfile.mkdtemp(prefix="named-guest-av-"))
    sealed = check.seal_binary(entry, target, scratch)
    cases = []
    resolved = check.resolve_cases(sealed, root, requested, scratch)
    if resolved != [(name, True) for name in requested]:
        raise SystemExit("every dedicated AV case must be an exact ignored selector")
    for number, (name, ignored) in enumerate(resolved):
        leaf = f"av-{number}"
        case = check.run_case(sealed, identity, name, ignored, folder / leaf, scratch / leaf,
                              240, os.environ, root)
        cases.append(dict(case, receipt_sha256=check.digest(folder / leaf / "receipt.json")))
        print(f"DEDICATED AV {name} passed={case['passed']}", flush=True)
        if (case["interrupted"] or case["timed_out"] or not check.fully_joined(
                case["custody"], case["outer_group_drained"]) or not case["fixture_child_joined"]):
            raise SystemExit(f"guest AV custody failed for {name}")
    if check.digest(sealed) != entry["sha256"]:
        raise SystemExit("sealed guest AV binary changed")
    sealed.unlink()
    summary = {"scratch": str(scratch), "targets": {target: {"cases": cases}},
               "listed_binary_sha256": listed_digest}
    check.write_cases_log(root, source, summary, guest_folder=folder)
    return all(case["passed"] for case in cases)


def read_artifact(folder, name, hashes):
    path = folder / name
    if not path.is_file() or path.resolve() != path.absolute():
        raise SystemExit(f"missing or redirected guest log: {name}")
    data = path.read_bytes()
    hashes[name] = hashlib.sha256(data).hexdigest()
    return data


def verify_av(folder, summary, selectors, commit, hashes):
    """Recheck each original capture and its supervisor receipt on every final check."""
    check = components()
    lock = check.digest(check.ROOT / "dependencies/source-lock.json")
    header, *lines = summary.splitlines()
    listed = re.search(r" listed binary sha256 ([0-9a-f]{64}) run ", header)
    if not listed or len(lines) != 3 * len(selectors) or len(selectors) != 5:
        raise SystemExit("invalid guest AV summary")
    for index, selector in enumerate(selectors):
        leaf = f"av-{index}"
        name = f"{leaf}/test.log"
        log = read_artifact(folder, name, hashes).decode(errors="replace")
        try:
            receipt_name = f"{leaf}/receipt.json"
            receipt = json.loads(read_artifact(folder, receipt_name, hashes))
            valid = (
                receipt["guest_run"] == folder.name and receipt["source"] == commit
                and receipt["source_lock_sha256"] == lock and receipt["target"] == AV_PROGRAM[1]
                and receipt["binary_sha256"] == listed[1] and receipt["test"] == selector
                and receipt["ignored_selector"] is True and receipt["archive_log_sha256"] == hashes[name]
                and receipt["passed"] is True and receipt["exit_code"] == 0 and receipt["fault"] is None
                and receipt["interrupted"] is False and receipt["timed_out"] is False
                and receipt["fixture_child_joined"] is True
                and check.fully_joined(receipt["custody"], receipt["outer_group_drained"])
                and lines[3 * index:3 * index + 3] == [
                    f"test {selector} ... ok", f"# {AV_PROGRAM[1]} log sha256 {hashes[name]}",
                    f"# {AV_PROGRAM[1]} receipt sha256 {hashes[receipt_name]}"]
                and re.findall(r"^test (\S+) \.\.\.", log, re.M) == [selector]
                and len(re.findall(r"^test result:", log, re.M)) == 1 and check.PASS.search(log)
            )
        except (TypeError, ValueError, KeyError) as error:
            raise SystemExit(f"invalid guest AV receipt: {selector}") from error
        if not valid:
            raise SystemExit(f"unverified guest AV case: {selector}")


def digests(folder, exceptions, commit, tree):
    # The SDK-HTTP logs are not written by this mode's hook: scripts/check-gate6-sdk-http.py writes them from the
    # installed SDK run, and the final check reads each of them itself and fails when one is missing.
    required = [(name, row[3]) for (_, _, name), row in exceptions.items()
                if row[0] == "ignored-by-design" and not row[3].startswith(SDK_HTTP_LOGS)]
    if set(path for _, path in required) != set(LOGS):
        raise SystemExit("guest dedicated checks do not match the committed exceptions")
    hashes = {}
    for path in LOGS:
        text = read_artifact(folder, path, hashes).decode(errors="replace")
        if not text.partition("\n")[0].endswith(f" run {folder.name}"):
            raise SystemExit(f"guest dedicated log belongs to another run: {path}")
        for name, where in required:
            if path == where:
                issue = named_evidence.dedicated_log_shows(text, name, commit, tree)
                if issue:
                    raise SystemExit(f"{name}: {issue}")
        if path == AV_LOG:
            verify_av(folder, text, av_cases(exceptions), commit, hashes)
        elif (re.findall(r"^# cargo exits .*", text, re.M) != ["# cargo exits [0]"]
              or not incoming_calls.live_refusal_passed(text, [0], [n for n, p in required if p == path])):
            raise SystemExit("invalid guest refusal test summary or exit")
    return hashes
