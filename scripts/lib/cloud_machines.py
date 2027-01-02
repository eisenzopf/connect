"""The confirming run's test programs on cloud machines: the machine's record, one program spread over
machines in its committed parts, and the one repeat of a red test that judges a time.

Owner's choice of 2027-01-01 (22:56 UTC) with the reviewer's conditions of the same day. A cloud place is any
place but "guest". Each cloud folder holds machine.json, written by the runner: its place, the commit and tree
of the clean checkout before and after, the machine, the compiler, the build setting (CARGO_INCREMENTAL and each
program's cargo command with its flags), the decoder, how many tests ran at once (the runner's
own setting) and the sha256 of every result file. The final check refuses a cloud result without it.

A divided program with the place "spread" runs each committed part on the machine that
scripts/fixtures/confirming-run-part-places.tsv names. Each machine lists the whole program and every part,
runs its own part and writes <program>.<part>.part. The final check joins the parts: exactly the committed
ones, each from its machine, the whole list the same everywhere, every test once.

A red test may run once more, alone, on the same machine, only when
scripts/fixtures/confirming-run-timed-tests.tsv names it (committed before the run; the rule is timed_tests()).
Its first result stays red in its file. It counts with one green repeat, or with a red repeat and a green
run of the same test alone in the guest. Every such test is printed.
"""
import glob
import hashlib
import json
import pwd
import os
import shutil
import platform
import re
import shlex
import subprocess
import time

from . import confirming_places, program_parts

RECORD = "machine.json"
REPEATS = "repeats.json"
SPREAD = "spread"
GUEST = "guest"
# The guest, the single guest, and a run without places (a machine alone, which the committed places file never names).
NOT_CLOUD = (GUEST, "single-guest", "one")
PART_PLACES = "scripts/fixtures/confirming-run-part-places.tsv"
TIMED = "scripts/fixtures/confirming-run-timed-tests.tsv"
HEX = "[0-9a-f]{64}"
PART_HEAD = re.compile(
    rf"# (\S+) part ([a-z][a-z0-9-]*) commit ([0-9a-f]{{40}}) tree ([0-9a-f]{{40}}) listed (\d+) results ({HEX}) list ({HEX}) "
    rf"whole ({HEX}) program ({HEX}) bytes (\d+) stack (\S+) exit (-?\d+|time-limit) (.*)place ([a-z0-9-]+) arch (\S+)")
BUILT = re.compile(rf"\bprogram {HEX} bytes \d+ stack \S+ ")


def sha(data):
    return hashlib.sha256(data).hexdigest()


def _file_sha(path):
    with open(path, "rb") as handle:
        return sha(handle.read())


def part_places(repo):
    """(crate, program) -> {part: place}."""
    path, out = os.path.join(repo, PART_PLACES), {}
    if not os.path.isfile(path):
        return out
    with open(path) as handle:
        for number, line in enumerate(handle, 1):
            if not line.strip() or line.startswith("#"):
                continue
            cols = line.rstrip("\n").split("\t")
            crate, _, program = cols[0].rpartition("--")
            if len(cols) != 3 or not crate or not re.fullmatch(r"[a-z0-9-]+", cols[2]) or cols[2] in (GUEST, SPREAD) \
                    or cols[1] in out.get((crate, program), {}):
                raise SystemExit(f"{path}:{number}: a line reads crate--program<TAB>part<TAB>cloud place, each part once")
            out.setdefault((crate, program), {})[cols[1]] = cols[2]
    return out


def assignment_problem(assigned, divisions, spread):
    """What is wrong between the places, the committed parts and the parts' places, or None."""
    for key in sorted(set(spread) | {key for key, place in assigned.items() if place == SPREAD}):
        name = "--".join(key)
        if assigned.get(key) != SPREAD:
            return f"{name} has places for its parts but not the place {SPREAD}"
        if key not in divisions:
            return f"{name} has the place {SPREAD} but no committed parts"
        if sorted(spread.get(key, {})) != sorted(part for part, _ in divisions[key]):
            return f"{name}: {PART_PLACES} does not name exactly its committed parts"
    return None


def facts():
    """What the runner can read about its machine. Nothing here is typed in."""
    def said(*command):
        try:
            return subprocess.run(command, capture_output=True, text=True, timeout=30).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""

    def read(path):
        try:
            with open(path) as handle:
                return handle.read()
        except OSError:
            return ""
    cpu = re.search(r"^(?:model name|Model|Hardware)\s*:\s*(.+)$", read("/proc/cpuinfo"), re.M)
    memory = re.search(r"^MemTotal:\s*(\d+) kB", read("/proc/meminfo"), re.M)
    system = re.search(r'^PRETTY_NAME="?([^"\n]+)', read("/etc/os-release"), re.M)
    return {"arch": platform.machine(), "system": system.group(1) if system else platform.platform(),
            "kernel": platform.release(), "processor": cpu.group(1).strip() if cpu else "",
            "machine_type": " ".join(read(f"/sys/devices/virtual/dmi/id/{name}").strip() for name in ("sys_vendor", "product_name")).strip(),
            "cores": os.cpu_count(), "memory_kb": int(memory.group(1)) if memory else None,
            "rustc": said("rustc", "-Vv"), "cargo": said("cargo", "-V"),
            "uid": user_id(), "user": pwd.getpwuid(user_id()).pw_name,
            "decoder_setting": os.environ.get("CONNECT_GATE6_FFMPEG", ""),
            "decoder": said(os.environ.get("CONNECT_GATE6_FFMPEG") or "ffmpeg", "-version").partition("\n")[0]}


def load():
    try:
        return list(os.getloadavg())
    except OSError:
        return None


NOT_CHECKED = b"NOT CHECKED"


def user_id():
    return os.geteuid()


def refuse_root():
    """Tests behave differently as root (a read-only folder is writable, some simply fail): a place runs as an
    ordinary user, and its record says which."""
    if user_id() == 0:
        raise SystemExit("a place runs its programs as an ordinary user, never as root: root may write into a read-only "
                         "folder, and a test of a refusal there would go unchecked")


def not_checked(directory):
    """The run logs of this folder in which a test said that it could not check something here."""
    found = []
    for path in sorted(glob.glob(os.path.join(glob.escape(directory), "logs", "*.log"))):
        if path.endswith((".build.log", ".libtest.log")) or os.path.islink(path):
            continue
        with open(path, "rb") as handle:
            if NOT_CHECKED in handle.read():
                found.append(os.path.relpath(path, directory))
    return found


# A cloud place builds without cargo's incremental files: they only serve a second build of changed sources,
# which a place never makes, and they doubled the build folder (measured 2027-01-02 on one program: 33 GB
# with them, of which 16 GB incremental). The programs are the same with and without.
BUILD_ENVIRONMENT = {"CARGO_INCREMENTAL": "0"}
# What a place must have free where it builds, before it builds. A build that fills the disk fails only at
# its last step, after more than an hour.
BUILD_NEEDS_BYTES = 40 * 1024 ** 3
# What is already built there need not be built again: the repeat of a red test comes after the whole place has
# filled its build folder. This much stays needed in every case.
REPEAT_NEEDS_BYTES = 5 * 1024 ** 3


def is_cloud(place):
    return bool(place) and place not in NOT_CLOUD


def build_environment(place):
    """What a place adds to the environment of its builds and runs: nothing in the guest."""
    return dict(BUILD_ENVIRONMENT) if is_cloud(place) else {}


def _held(folder):
    """The bytes that the files below a folder take on the disk, a file with several names once."""
    sizes = {}
    for directory, _, names in os.walk(folder):
        for name in names:
            found = os.lstat(os.path.join(directory, name))
            sizes[(found.st_dev, found.st_ino)] = found.st_blocks * 512
    return sum(sizes.values())


def disk_problem(place, folder, free=None, held=None):
    """None, or the line with which a cloud place stops before it builds anything. `folder` is where cargo
    builds; when it does not exist yet, the nearest folder above it that does is measured. What the folder
    already holds counts as room, down to the least a repeat needs."""
    if not is_cloud(place):
        return None
    at = os.path.abspath(folder)
    while not os.path.isdir(at):
        at = os.path.dirname(at)
    if free is None:
        free = shutil.disk_usage(at).free
    if held is None:
        held = _held(folder)
    need = max(BUILD_NEEDS_BYTES - held, REPEAT_NEEDS_BYTES)
    if free >= need:
        return None
    gib = 1024 ** 3
    return (f"REFUSED: place {place} has {free / gib:.1f} GiB free in {at}; a place needs {BUILD_NEEDS_BYTES // gib} GiB "
            f"for its build, {held / gib:.1f} GiB are built, so {need / gib:.1f} GiB must be free. Nothing was built and nothing was run.")


def begin(out, place, commit, tree, threads):
    """Starts the record of one machine's run. A folder holds one run of one place."""
    path = os.path.join(out, RECORD)
    refuse_root()
    if os.path.exists(path):
        raise SystemExit(f"{path} exists: this folder holds a machine's run already; its records stay, use another folder")
    record = {"place": place, "commit": commit, "tree": tree, "clean_before": True, "clean_after": None, "finished": False,
              "tests_at_once": threads, "started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "load_before": load(),
              "build": {"environment": {name: os.environ.get(name, "not set") for name in BUILD_ENVIRONMENT}, "commands": {}},
              **facts()}
    _write(path, record)
    return record


def built(record, name, command):
    """Notes the cargo command, with its flags, that built one program of this place. finish() writes it."""
    record["build"]["commands"][name] = shlex.join(command)


def _build_problem(record):
    """A cloud record says what built its programs: the build setting, and the cargo command of every program
    that has a result in this folder (the record's own list of files; _record_problem holds it against the folder)."""
    build, files = record.get("build"), record.get("files")
    if not isinstance(build, dict) or build.get("environment") != BUILD_ENVIRONMENT or not isinstance(files, dict):
        return True
    commands = build.get("commands")
    if not isinstance(commands, dict):
        return True
    for name in {os.path.basename(path).split(".")[0] for path in files} | set(commands):
        crate, _, program = name.rpartition("--")
        line = commands.get(name)
        if (not crate or not isinstance(line, str) or not line.startswith("cargo test --locked --offline ")
                or f" -p {crate} " not in line or " --no-run" not in line
                or (" --lib " if program == "lib" else f" --test {program} ") not in line):
            return True
    return False


def _write(path, record):
    with open(path, "w") as handle:
        json.dump(record, handle, sort_keys=True, indent=2)
        handle.write("\n")


def result_files(out):
    found = glob.glob(os.path.join(out, "**", "*.tsv"), recursive=True) + glob.glob(os.path.join(out, "**", "*.part"), recursive=True)
    return {os.path.relpath(path, out): _file_sha(path) for path in sorted(found)}


def finish(out, record, clean_after):
    record.update(clean_after=clean_after, finished=True, ended=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  load_after=load(), files=result_files(out))
    _write(os.path.join(out, RECORD), record)


def record_problem(directory, place, commit, tree, cache=None):
    """Why the results of a cloud place in this folder do not count, or None."""
    cache = {} if cache is None else cache
    if directory not in cache:
        cache[directory] = _record_problem(directory, commit, tree)
    wrong, said = cache[directory]
    if not wrong and said != place:
        return f"MACHINE RECORD OF ANOTHER PLACE ({said})"
    return wrong


def _record_problem(directory, commit, tree):
    path = os.path.join(directory, RECORD)
    try:
        with open(path) as handle:
            record = json.load(handle)
    except (OSError, ValueError):
        return "CLOUD RESULT WITHOUT ITS MACHINE RECORD", None
    if not isinstance(record, dict) or os.path.islink(path):
        return "CLOUD RESULT WITHOUT ITS MACHINE RECORD", None
    place = record.get("place")
    if (record.get("commit"), record.get("tree")) != (commit, tree):
        return "MACHINE RECORD OF ANOTHER COMMIT", place
    if record.get("clean_before") is not True or record.get("clean_after") is not True or record.get("finished") is not True:
        return "MACHINE RECORD OF A RUN THAT DID NOT END ON A CLEAN CHECKOUT", place
    if record.get("tests_at_once") != 1:
        return "MACHINE RECORD OF MORE THAN ONE TEST AT ONCE", place
    if not isinstance(record.get("uid"), int) or isinstance(record.get("uid"), bool) or record["uid"] == 0 or not record.get("user"):
        return "MACHINE RECORD OF A RUN AS ROOT OR WITHOUT ITS USER", place
    if not all(record.get(name) for name in ("arch", "system", "kernel", "cores", "rustc", "cargo")):
        return "MACHINE RECORD WITHOUT ITS MACHINE OR COMPILER", place
    if record.get("files") != result_files(directory):
        return "MACHINE RECORD DOES NOT HOLD EXACTLY THIS FOLDER'S RESULT FILES", place
    if _build_problem(record):
        return "MACHINE RECORD WITHOUT ITS BUILD SETTING", place
    return None, place


def part_text(name, part, commit, tree, names, states, log, whole, built, size, stack, code, judged, place, ran):
    head = (f"# {name} part {part} commit {commit} tree {tree} listed {len(names)} results {sha(log)} "
            f"list {sha(program_parts.list_text(names).encode())} whole {whole} program {built} bytes {size} stack {stack} "
            f"exit {code} {judged} place {place} arch {platform.machine()} command {ran}")
    return head + "\n" + "".join(f"{test}\t{states[test]}\n" for test in names)


def join_spread(directories, commit, tree, not_before, assigned, divisions, spread, read_run_log, judged, problems, out, origin, cache):
    """Joins the part files of every spread program into its result; a program with a fault is left out."""
    files = {}
    for directory in directories:
        for path in sorted(glob.glob(os.path.join(directory, "**", "*.part"), recursive=True)):
            stem, _, part = os.path.basename(path)[:-len(".part")].rpartition(".")
            crate, _, program = stem.rpartition("--")
            files.setdefault((crate, program), []).append((part, path, directory))
    for key in sorted(files):
        if assigned.get(key) != SPREAD or key not in divisions:
            for _, path, _ in files[key]:
                problems.append(f"PART FILE OF A PROGRAM THAT IS NOT SPREAD\t{key[0]}\t{key[1]}\t{path}")
    for key in sorted(key for key, place in assigned.items() if place == SPREAD and key in divisions and key in files):
        wrong, found = _joined(key, files[key], commit, tree, not_before, divisions[key], spread.get(key, {}), read_run_log, judged, cache)
        if wrong:
            problems.append(f"{wrong[0]}\t{key[0]}\t{key[1]}\t{wrong[1]}")
            continue
        if key in out:
            raise SystemExit(f"{'--'.join(key)}: a result file beside its part files")
        out[key], origin[key] = found


def _joined(key, found, commit, tree, not_before, rows, places, read_run_log, judged, cache):
    name, parts = "--".join(key), [part for part, _ in rows]
    if sorted(part for part, _, _ in found) != sorted(parts):
        return ("SPREAD PROGRAM WITHOUT EXACTLY ONE FILE FOR EACH COMMITTED PART", ", ".join(sorted(path for _, path, _ in found))), None
    by_part = {part: (path, directory) for part, path, directory in found}
    wholes, lists, states, where, base = {}, [], {}, {}, None
    for part, words in rows:
        path, directory = by_part[part]
        with open(path) as handle:
            lines = handle.read().splitlines()
        head = PART_HEAD.match(lines[0].partition(" command ")[0]) if lines else None
        command = lines[0].partition(" command ")[2] if lines else ""

        def bad(what):
            return (what, path), None
        if not head or head[1] != name or head[2] != part:
            return bad("PART FILE WITHOUT ITS RECORD")
        if (head[3], head[4]) != (commit, tree):
            return bad("PART FROM ANOTHER COMMIT")
        if not_before is not None and os.path.getmtime(path) < not_before:
            return bad("PART OLDER THAN THE COMMIT")
        if judged not in head[13]:
            return bad("PART DOES NOT SAY THAT THE RECORDING SWITCH WAS UNSET")
        if head[14] != places.get(part):
            return bad(f"PART NOT FROM ITS PLACE ({places.get(part)})")
        wrong = record_problem(directory, head[14], commit, tree, cache)
        if wrong:
            return bad(wrong)
        start = re.fullmatch(r"(cargo test --locked --offline --no-fail-fast -p \S+(?: --features \S+)? (?:--lib|--test \S+) -- --test-threads=1) (.*)", command)
        if not start or start[2] != shlex.join(words) or (base and start[1] != base):
            return bad("PART WITHOUT ITS COMMITTED COMMAND")
        base = start[1]
        tests = dict(line.split("\t") for line in lines[1:] if line.count("\t") == 1)
        if len(tests) != len(lines) - 1 or len(tests) != int(head[5]) or set(tests.values()) - {"pass", "fail", "ignored"}:
            return bad("PART DOES NOT HOLD ITS WHOLE LIST")
        stem = os.path.join(directory, "logs", name)
        kept = {}
        for leaf, digest in ((f"{part}.list", head[7]), (f"{part}.libtest.log", head[6]), ("whole.list", head[8])):
            file = f"{stem}.{leaf}"
            if os.path.islink(file) or not os.path.isfile(file):
                return bad(f"PART WITHOUT ITS FILE ({leaf})")
            with open(file, "rb") as handle:
                kept[leaf] = handle.read()
            if sha(kept[leaf]) != digest:
                return bad(f"PART FILE CHANGED OR FROM ANOTHER RUN ({leaf})")
        names = kept[f"{part}.list"].decode().splitlines()
        if list(tests) != names:
            return bad("PART DIFFERS FROM ITS OWN LIST")
        if tests != program_parts.states(names, read_run_log(kept[f"{part}.libtest.log"].decode(errors="replace")), head[12]):
            return bad("PART DIFFERS FROM LIBTEST'S OWN FILE")
        wholes[head[8]] = kept["whole.list"].decode().splitlines()
        lists.append(names)
        states.update(tests)
        where.update(dict.fromkeys(names, (directory, head[14])))
    if len(wholes) != 1:
        return ("THE MACHINES OF A SPREAD PROGRAM LIST DIFFERENT TESTS", name), None
    whole = next(iter(wholes.values()))
    wrong = program_parts.coverage_problem(whole, lists)
    if wrong:
        return (wrong, name), None
    return None, ({test: states[test] for test in whole}, where)


# The repeat of a red test that judges a time.

# An assertion that compares a measured time or the clock with a limit. Narrower than confirming_places.CLOCK:
# a loop that waits until a deadline judges nothing and is not counted.
JUDGES_TIME = re.compile(r'assert!\(\s*[^;]{0,300}?(?:elapsed\(\)|Instant::now\(\)|SystemTime::now\(\))[^;]{0,120}?(?:<=?|>=?)[^;]{0,200}?\)\s*;'
                         r'|assert!\(\s*[^;]{0,200}?(?:<=?|>=?)[^;]{0,120}?elapsed\(\)')
TEST_FN = re.compile(r"#\[(?:tokio::)?test[^\]]*\]\s*(?:#\[[^\]]*\]\s*)*(?:pub\s+)?(?:async\s+)?fn\s+(\w+)\s*\(")


def _body(text, start):
    """The text of the function whose signature starts at `start`: from its first brace to the matching one.
    Braces are counted as written; one inside a string or a comment can end a body early, which only leaves a
    test off the list."""
    opened = text.find("{", start)
    if opened < 0:
        return ""
    depth = 0
    for index in range(opened, len(text)):
        if text[index] == "{":
            depth += 1
        elif text[index] == "}":
            depth -= 1
            if depth == 0:
                return text[opened:index + 1]
    return ""


def timed_tests(repo, programs, wanted):
    """The rule of the committed list. {(crate, program): {function name}}: the test functions whose own body
    asserts a comparison of a measured time or the clock with a limit (JUDGES_TIME). A name that two test
    functions of one program share is listed only when both bodies do."""
    out = {}
    for key in sorted(wanted):
        seen = {}
        for path in confirming_places.module_files(os.path.join(repo, programs[key])):
            with open(path, errors="replace") as handle:
                text = handle.read()
            for found in TEST_FN.finditer(text):
                seen.setdefault(found[1], []).append(bool(JUDGES_TIME.search(_body(text, found.end()))))
        names = {name for name, judged in seen.items() if all(judged)}
        if names:
            out[key] = names
    return out


def timed_text(found):
    head = ("# The tests that may run once more, alone, after a red on a cloud machine: crate--program<TAB>test function.\n"
            "# Committed before the run. Made by scripts/lib/cloud_machines.py timed_tests(): the test's own body asserts a\n"
            "# comparison of a measured time or the clock with a limit. scripts/tests/test_cloud_machines.py holds this file against the rule.\n"
            "# The final check refuses a repeat of any other test.\n")
    return head + "".join(f"{crate}--{program}\t{name}\n" for (crate, program), names in sorted(found.items()) for name in sorted(names))


def timed_list(repo):
    path, out = os.path.join(repo, TIMED), {}
    if not os.path.isfile(path):
        return out
    with open(path) as handle:
        for line in handle:
            if line.strip() and not line.startswith("#"):
                name, _, test = line.rstrip("\n").partition("\t")
                out.setdefault(tuple(name.rpartition("--")[::2]), set()).add(test)
    return out


def may_repeat(repo, crate, program, test):
    return test.rpartition("::")[2] in timed_list(repo).get((crate, program), ())


def repeat_stem(out, name, place, test):
    return os.path.join(out, "logs", f"{name}.repeat-{place}-{hashlib.sha256(test.encode()).hexdigest()[:12]}")


def read_repeats(directory):
    path = os.path.join(directory, REPEATS)
    if not os.path.isfile(path):
        return []
    with open(path) as handle:
        found = json.load(handle)
    if not isinstance(found, list) or not all(isinstance(one, dict) for one in found):
        raise SystemExit(f"{path}: not a list of repeats")
    return found


def add_repeat(directory, record):
    found = read_repeats(directory) + [record]
    _write(os.path.join(directory, REPEATS), found)


def apply_repeats(repo, directories, commit, tree, out, origin, read_run_log, problems, notices):
    """Counts a red test of a cloud result as passed where its one repeat allows it. Prints every repeat."""
    groups = {}
    for directory in directories:
        for record in read_repeats(directory):
            key = (tuple(str(record.get("program", "")).rpartition("--")[::2]), record.get("test"))
            groups.setdefault(key, []).append((directory, record))
    for ((crate, program), test), found in sorted(groups.items(), key=lambda item: (item[0][0], str(item[0][1]))):
        def refuse(what):
            problems.append(f"{what}\t{crate}\t{program}\t{test}")
        where = origin.get((crate, program), {}).get(test)
        if not where or out.get((crate, program), {}).get(test) != "fail" or where[1] == GUEST:
            refuse("REPEAT OF A TEST THAT WAS NOT RED ON A CLOUD MACHINE")
            continue
        if not may_repeat(repo, crate, program, test):
            refuse(f"REPEAT OF A TEST THAT {TIMED} DOES NOT NAME")
            continue
        wrong = next((why for why in (_repeat_problem(directory, record, commit, tree, read_run_log) for directory, record in found) if why), None)
        same = [record for directory, record in found if record.get("place") == where[1] and directory == where[0]]
        guest = [record for _, record in found if record.get("place") == GUEST]
        if wrong or len(same) != 1 or len(guest) > 1 or len(same) + len(guest) != len(found):
            refuse(wrong or "A TEST REPEATED MORE THAN ONCE, OR IN A PLACE THAT IS NOT ITS MACHINE OR THE GUEST")
            continue
        if same[0]["state"] == "pass" and guest:
            refuse("A RUN IN THE GUEST FOR A TEST WHOSE REPEAT WAS GREEN")
        elif same[0]["state"] == "pass":
            out[(crate, program)][test] = "pass"
            notices.append(f"TIMED TEST REPEATED\t{crate}\t{program}\t{test}\tred in the run on {where[1]}, green once alone on {where[1]}; the first result stays red in its file")
        elif guest and guest[0]["state"] == "pass":
            out[(crate, program)][test] = "pass"
            notices.append(f"TIMED TEST DECIDED IN THE GUEST\t{crate}\t{program}\t{test}\tred in the run and red alone on {where[1]}, green alone in the guest")
        else:
            notices.append(f"TIMED TEST RED AGAIN\t{crate}\t{program}\t{test}\tred in the run and red alone on {where[1]}"
                           + (", red alone in the guest" if guest else "; only a run alone in the guest can decide it"))


def _repeat_problem(directory, record, commit, tree, read_run_log):
    if (record.get("commit"), record.get("tree")) != (commit, tree):
        return "REPEAT FROM ANOTHER COMMIT"
    if record.get("place") == GUEST and (record.get("arch"), record.get("os")) != ("aarch64", "Linux"):
        return "A DECIDING RUN THAT WAS NOT IN THE ARM LINUX GUEST"
    log = os.path.join(directory, str(record.get("libtest", "")))
    if os.path.islink(log) or not os.path.isfile(log) or not os.path.isfile(os.path.join(directory, str(record.get("log", "")))):
        return "REPEAT WITHOUT ITS FILES"
    with open(log, "rb") as handle:
        data = handle.read()
    states = read_run_log(data.decode(errors="replace"))
    if sha(data) != record.get("libtest_sha256") or list(states) != [record.get("test")] or states[record["test"]] != record.get("state") \
            or record.get("state") not in ("pass", "fail") or not re.fullmatch(HEX, str(record.get("program_sha256"))):
        return "REPEAT THAT DIFFERS FROM LIBTEST'S OWN FILE"
    return None
