"""Deletes a test program that a run built and ran, once its records stand. Nothing else.

It takes one exact file: the one cargo named as the test's executable. It uses no pattern and no folder,
and refuses a file outside the run's own target folder, a link, a file with a second name (cargo gives
the product programs that tests start a second name), a file that is not named after the test program,
and a file whose bytes are not the ones that ran.
"""
import hashlib
import os
import re
import shutil

# A red program is kept to look into; only when less than this is free do the oldest kept ones go.
ROOM = 20_000_000_000


def digest(path):
    with open(path, "rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def refusal(binary, target, name, ran):
    """Why this file may not be deleted, or None."""
    binary, target = os.path.abspath(binary), os.path.realpath(target)
    folder, leaf = os.path.split(binary)
    if os.path.islink(binary) or not os.path.isfile(binary):
        return "not a plain file"
    if os.path.realpath(folder) not in (os.path.join(target, "debug", "deps"), os.path.join(target, "release", "deps")):
        return "outside the run's target folder"
    if not re.fullmatch(re.escape(name) + "-[0-9a-f]{16}", leaf):
        return "not named after the test program"
    if os.stat(binary).st_nlink != 1:
        return "the file has a second name"
    if digest(binary) != ran:
        return "not the bytes that ran"
    return None


def records_stand(records):
    """`records`: path -> sha256 taken when the file was complete. Reads every file again."""
    return bool(records) and all(not os.path.islink(path) and os.path.isfile(path) and digest(path) == said
                                 for path, said in records.items())


class Programs:
    """The programs of one run. `say` prints one line for everything deleted, kept or refused."""

    def __init__(self, target, say=print, free=None):
        self.target, self.say, self.kept = target, say, []
        self.free = free or (lambda: shutil.disk_usage(target).free)

    def _delete(self, label, binary, name, ran, records, red=""):
        why = refusal(binary, self.target, name, ran)
        if not why and not records_stand(records):
            why = "its records are missing or changed"
        if why:
            self.say(f"PROGRAM KEPT\t{label}\t{why}")
            return False
        size = os.stat(binary).st_size
        os.remove(binary)
        self.say(f"PROGRAM DELETED\t{label}\tsha256 {ran} bytes {size}{red}")
        return True

    def done(self, label, binary, name, ran, records, green):
        if green:
            self._delete(label, binary, name, ran, records)
        else:
            self.say(f"PROGRAM KEPT\t{label}\tred")
            self.kept.append((label, binary, name, ran, records))

    def make_room(self):
        while self.kept and self.free() < ROOM:
            self._delete(*self.kept.pop(0), red=" red, deleted for room")
