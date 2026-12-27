"""Losslessly archive a joined cell before the next cell consumes scratch."""
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tarfile
import tempfile

from .matrix_storage import (SPOOL_RESERVE_BYTES, archive_budget, atomic_json, local_spool_admission, preflight,
                             sync_file, sync_directory, sync_ancestors, volume)


WAKE_PIPE = "skipped-media-wake-pipe"


def ownerless_wake_pipe(path, info):
    """Recognise the wake pipe that a stopped server leaves by design.

    media_wake.rs keeps this one name in the installation's authority directory
    across restarts. It holds no evidence once every process has closed it.
    """
    if (not stat.S_ISFIFO(info.st_mode) or path.name != "media-intent-v1"
            or not re.fullmatch(r"\.connect-authority-[0-9a-f]{64}", path.parent.name)
            or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1):
        return False
    flags = os.O_NONBLOCK | os.O_NOFOLLOW | os.O_CLOEXEC
    try:
        os.close(os.open(path, os.O_WRONLY | flags))
        return False  # A process still reads it.
    except OSError as error:
        if error.errno != errno.ENXIO:
            raise
    descriptor = os.open(path, os.O_RDONLY | flags)
    try:
        return os.read(descriptor, 1) == b""
    except BlockingIOError:
        return False  # A process can still write to it.
    finally:
        os.close(descriptor)


def inventory(directory):
    result = {}
    for path in sorted(directory.rglob("*")):
        info = path.lstat()
        name = path.relative_to(directory).as_posix()
        if stat.S_ISLNK(info.st_mode):
            result[name] = dict(kind="symlink", mode=stat.S_IMODE(info.st_mode), target=os.readlink(path))
        elif stat.S_ISDIR(info.st_mode):
            result[name] = dict(kind="directory", mode=stat.S_IMODE(info.st_mode))
        elif stat.S_ISREG(info.st_mode):
            with path.open("rb") as source:
                sha = hashlib.file_digest(source, "sha256").hexdigest()
            result[name] = dict(kind="file", mode=stat.S_IMODE(info.st_mode), bytes=info.st_size, sha256=sha)
        elif ownerless_wake_pipe(path, info):
            result[name] = dict(kind=WAKE_PIPE, mode=stat.S_IMODE(info.st_mode))
        else:
            raise ValueError("Cell still contains a live or special resource: " + name)
    return result


def verify(archive, expected):
    expected = {name: row for name, row in expected.items() if row["kind"] != WAKE_PIPE}
    seen = set()
    with tarfile.open(archive, "r:gz") as packed:
        for member in packed:
            if member.name in seen or member.name not in expected:
                raise ValueError("Duplicate or unexpected archived cell path")
            seen.add(member.name)
            original = expected[member.name]
            if member.mode != original["mode"]:
                raise ValueError("Archived cell permissions differ")
            if original["kind"] == "file":
                if not member.isfile() or member.size != original["bytes"]:
                    raise ValueError("Archived cell file shape differs")
                with packed.extractfile(member) as source:
                    if hashlib.file_digest(source, "sha256").hexdigest() != original["sha256"]:
                        raise ValueError("Archived cell content differs")
            elif original["kind"] == "directory":
                if not member.isdir():
                    raise ValueError("Archived directory differs")
            elif not member.issym() or member.linkname != original["target"]:
                raise ValueError("Archived symbolic link differs")
    if seen != set(expected):
        raise ValueError("Archived cell entries missing")


def archive_joined(directory, report, *, local_spool_only=False):
    from .matrix_archive_drain import original_owners_joined
    # Successful shutdown and physical custody are separate. Preserve a
    # nonzero original exit in the report while requiring its exact joined
    # process group and all other original owners before archival.
    if not original_owners_joined(report):
        return None
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("Original cell directory required")
    cell_roots = [p.parent for p in directory.parents if p.name == "cells"]
    return archive_closed_tree(directory, directory.with_suffix(".tar.gz"),
                               directory.with_suffix(".archive.json"),
                               cell_roots[0].parent if cell_roots else directory.parent,
                               local_spool_only=local_spool_only)


def archive_browser_scratch(directory, destination, report):
    """Preserve the joined Mac browser runtime on the durable cell volume."""
    from .matrix_archive_drain import original_owners_joined

    directory, destination = Path(directory), Path(destination)
    observed = directory.lstat()
    if (directory.resolve() != directory or not directory.name.startswith("g6058-browser-")
            or not stat.S_ISDIR(observed.st_mode) or observed.st_uid != os.getuid()
            or stat.S_IMODE(observed.st_mode) != 0o700):
        raise ValueError("Original private Mac browser runtime required")
    if (destination.resolve() != destination or ".local" not in destination.parts
            or volume(destination)["device"] == observed.st_dev):
        raise ValueError("Separate durable Mac browser archive volume required")
    if (report.get("format") != "connect/browser-matrix-component/1"
            or report.get("server_platform") != "macos-arm64"
            or report.get("network_profile") != "local"
            or report.get("mac_local_scratch", {}).get("directory") != str(directory)):
        raise ValueError("Original Mac browser runtime receipt differs")
    if not original_owners_joined(report):
        return None
    return archive_closed_tree(directory, destination / "runtime-scratch.tar.gz",
                               destination / "runtime-scratch.archive.json", destination,
                               local_spool_only=True)


def archive_closed_tree(directory, archive, sidecar, sync_root, *, local_spool_only):
    original = inventory(directory)
    # A new archive overlaps the still-preserved expanded original. Charge its
    # actual independent tar members, not a historical compression ratio.
    if local_spool_only:
        local_spool_admission(archive.parent, archive_budget(original))
    else:
        preflight(directory, required=archive_budget(original))
    if archive.exists():
        raise ValueError("Original cell archive already exists")
    pack(directory, archive, original)
    verify(archive, original)
    if inventory(directory) != original:
        raise ValueError("Original cell changed during archival")
    return publish_archive_receipt(directory, archive, sidecar, original, sync_root)


def pack(directory, archive, original):
    with tarfile.open(archive, "x:gz", compresslevel=1, dereference=False) as packed:
        for name, row in original.items():
            if row["kind"] == WAKE_PIPE:
                continue
            # Retain each file's bytes; do not replace sealed executable copies
            # with tar hard-link records that lack an independent content hash.
            packed.inodes.clear()
            packed.add(directory / name, arcname=name, recursive=False)


def publish_archive_receipt(directory, archive, sidecar, original, sync_root):
    with archive.open("rb") as source:
        sha = hashlib.file_digest(source, "sha256").hexdigest()
    with archive.open("rb") as source:
        sync_file(source.fileno())
    sync_ancestors(archive.parent, sync_root)
    receipt = dict(format="connect/g6-058-original-cell-archive/1", archive_sha256=sha,
        archive_bytes=archive.stat().st_size, entries=original, verified_before_removal=True)
    atomic_json(sidecar, receipt, limit=32 * 1024**2)
    shutil.rmtree(directory)
    sync_directory(directory.parent)
    return dict(path=str(archive), sha256=sha, bytes=archive.stat().st_size,
                original_entries=len(original), verified_before_removal=True)


def _actor_enrollment_abort_joined(report):
    from .vm_workload_lease import cleanup_evidence

    # These phases precede both the capture and the programme. The stopped
    # fixture still needs exact natural joins for the two started servers.
    servers = report.get('servers', [])
    return (report.get('passed') is False
            and report.get('native_programme_started') is False
            and report.get('failure', {}).get('phase') in {
                'actor-enrollment', 'actor-original-resume', 'changed-actor-issuer-refusal'}
            and report.get('source_inputs_unchanged') is True
            and report.get('executables_unchanged') is True
            and all(key not in report for key in (
                'native_process_profile', 'conversation_control', 'packet_capture', 'current_authority'))
            and len(servers) == 2
            and all(row.get('original_process_group_joined') is True
                    and row.get('original_forced') is False
                    and row.get('original_exit_code') == 0 for row in servers)
            and cleanup_evidence(report)['confirmed'] is True)


def _startup_probe_abort_joined(report):
    probe = report.get('physical_peer_startup', {})
    code = probe.get('exit_code')
    return (report.get('passed') is False
            and report.get('failure', {}).get('phase') == 'mac-native-physical-peer-startup'
            and report.get('native_programme_started') is False
            and report.get('servers') == []
            and report.get('source_inputs_unchanged') is True
            and report.get('executables_unchanged') is True
            and all(key not in report for key in (
                'native_process_profile', 'conversation_control', 'packet_capture', 'current_authority'))
            and probe.get('passed') is False
            and probe.get('original_joined') is True
            and (type(code) is int or code == 'timeout'))


def archive_native_scratch(directory, destination, revision, *, report_sha256=None):
    """Move one sealed Mac native rehearsal to its admitted evidence volume."""
    from .matrix_archive_drain import original_owners_joined

    directory, destination = Path(directory), Path(destination)
    owner = directory.lstat()
    if (not stat.S_ISDIR(owner.st_mode) or stat.S_IMODE(owner.st_mode) != 0o700
            or owner.st_uid != os.getuid() or directory.resolve() != directory
            or directory.name != '.local' or not directory.parent.name.startswith('g6058-native-')):
        raise ValueError('Original private Mac scratch workspace required')
    destination_parent = destination.parent
    if (destination_parent.resolve(strict=True) != destination_parent
            or destination_parent.is_relative_to(directory.parent) or '.local' not in destination_parent.parts
            or destination.suffix or destination.is_symlink() or destination.exists()):
        raise ValueError('A separate private archive destination stem is required')
    spool = volume(destination_parent)
    if spool['device'] == owner.st_dev:
        raise ValueError('A separate archive backing volume is required to reclaim original scratch')
    report_path = directory / 'evidence/media/rehearsal.json'
    report_info = report_path.lstat()
    if (report_path.resolve() != report_path or not stat.S_ISREG(report_info.st_mode)
            or report_info.st_uid != os.getuid() or report_info.st_mode & 0o077):
        raise ValueError('Original sealed native rehearsal report required')
    report_body = report_path.read_bytes()
    report_digest = hashlib.sha256(report_body).hexdigest()
    if report_sha256 is not None and report_digest != report_sha256:
        raise ValueError('Original sealed native rehearsal report differs from its receipt')
    report = json.loads(report_body)
    if (report.get('source_revision') != revision or report.get('network_profile') != 'local'
            or report.get('host', {}).get('platform') != 'macos-arm64'
            or report.get('mac_local_scratch', {}).get('directory') != str(directory)
            or not (original_owners_joined(report) or _actor_enrollment_abort_joined(report)
                    or _startup_probe_abort_joined(report))):
        raise ValueError('Matching native rehearsal and original owner joins required')

    original = inventory(directory)
    if original['evidence/media/rehearsal.json']['sha256'] != report_digest:
        raise ValueError('Original sealed native rehearsal report changed during admission')
    if (spool['free_bytes'] < archive_budget(original) + SPOOL_RESERVE_BYTES
            or spool['available_inodes'] < 4096):
        raise ValueError('Insufficient archive volume capacity; original scratch retained')
    archive, sidecar = destination.with_suffix('.tar.gz'), destination.with_suffix('.archive.json')
    if archive.is_symlink() or sidecar.is_symlink() or sidecar.exists():
        raise ValueError('Original scratch archive destination is already bound')
    if not archive.exists():
        # Write in a private sibling directory. A partial compression leaves
        # the original unchanged and cannot bind the final archive destination.
        with tempfile.TemporaryDirectory(prefix='.g6058-archive-', dir=destination_parent) as temporary:
            candidate = Path(temporary) / archive.name
            pack(directory, candidate, original)
            candidate.chmod(0o600)
            verify(candidate, original)
            os.link(candidate, archive)
    else:
        # Recover only an identical already-published archive if a prior effort
        # stopped before its durable sidecar. Never replace an existing file.
        if not archive.is_file() or archive.stat().st_mode & 0o077:
            raise ValueError('An existing original archive must be a private regular file')
        verify(archive, original)
    current = directory.lstat()
    if ((current.st_dev, current.st_ino) != (owner.st_dev, owner.st_ino)
            or inventory(directory) != original):
        raise ValueError('Original Mac scratch changed during archival')
    return publish_archive_receipt(directory, archive, sidecar, original, destination_parent)
