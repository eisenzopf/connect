"""One uninterrupted named-evidence run on the local Ubuntu ARM guest.

The runner records each result's digest as it writes it. The receipt detects
mixed or relabeled files. It is a consistency check, not machine attestation.
"""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import uuid

from . import guest_dedicated, single_guest_scope

PLACE = "single-guest"
RECEIPT = "single-guest.json"


def require_guest():
    if any(os.environ.get(var) for var in ("CI", "GITHUB_ACTIONS", "CLAUDE_CODE_REMOTE", "CODEX_CI")):
        raise SystemExit("--single-guest requires the local guest outside CI")
    if platform.system() != "Linux" or platform.machine() != "aarch64":
        raise SystemExit("--single-guest requires Linux aarch64")
    release = platform.freedesktop_os_release()
    if (release.get("ID"), release.get("VERSION_ID")) != ("ubuntu", "24.04"):
        raise SystemExit("--single-guest requires Ubuntu 24.04")


def require_exceptions(repo, exceptions):
    if Path(exceptions).resolve() != (Path(repo) / "scripts/fixtures/named-evidence-exceptions.tsv").resolve():
        raise SystemExit("--single-guest requires the committed exceptions file")


def start(out):
    require_guest()
    directory = Path(out)
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise SystemExit("--single-guest needs a fresh output directory")
    run = uuid.uuid4().hex
    with (directory / RECEIPT).open("x") as handle:
        json.dump({"run": run, "state": "incomplete"}, handle)
    return run


def stamp(run):
    return f"place {PLACE} arch aarch64 os Linux ubuntu 24.04 run {run}"


def finish(out, run, files, successful, exceptions, commit, tree):
    logs = guest_dedicated.digests(Path(out).resolve() / run, exceptions, commit, tree) if successful else {}
    with (Path(out) / RECEIPT).open("w") as handle:
        json.dump({"run": run, "state": "complete" if successful else "failed", "files": files,
                   "before_final": guest_dedicated.HOOK, "dedicated": logs, "not_run_macos": single_guest_scope.not_run()},
                  handle, sort_keys=True, indent=2)


def verify(out, assigned, exceptions, commit, tree):
    require_guest()
    root = Path(out)
    try:
        receipt = json.loads((root / RECEIPT).read_text())
    except (ValueError, OSError) as error:
        raise SystemExit(f"missing or unreadable single-guest receipt: {error}") from error
    if not isinstance(receipt, dict) or not re.fullmatch("[0-9a-f]{32}", str(receipt.get("run"))):
        raise SystemExit("invalid single-guest run identifier")
    if receipt.get("state") != "complete":
        raise SystemExit("single-guest run failed or did not finish")
    if receipt.get("not_run_macos") != single_guest_scope.not_run():
        raise SystemExit("missing or altered macOS-only inventory")
    folder = root.resolve() / receipt["run"]
    if (receipt.get("before_final") != guest_dedicated.HOOK
            or receipt.get("dedicated") != guest_dedicated.digests(folder, exceptions, commit, tree)):
        raise SystemExit("missing hook or changed guest dedicated logs")
    expected = {f"{crate}--{program}.tsv" for crate, program in assigned}
    files = receipt.get("files")
    actual = {str(p.relative_to(root)) for p in root.rglob("*.tsv")}
    if not expected or not isinstance(files, dict) or set(files) != expected or actual != expected:
        raise SystemExit("single-guest run must contain exactly the committed programs")
    for name in sorted(expected):
        path = root / name
        data = path.read_bytes()
        header = data.partition(b"\n")[0].decode().partition(" command ")[0]
        if (path.is_symlink() or hashlib.sha256(data).hexdigest() != files[name]
                or not header.startswith(f"# {path.stem} commit ")
                or header.count(" place ") != 1 or not header.endswith(" " + stamp(receipt["run"]))):
            raise SystemExit(f"wrong run, platform or modified single-guest result: {name}")
    return {key: PLACE for key in assigned}, folder
