#!/usr/bin/env python3
"""Decide which of the 27 transactions a reviewed Linux run qualifies.

The plan names, for each transaction, its tests and what each test shows:
success, refusal, replay, recovery or authorization. A transaction reads
"Qualified, load owed" only while all of this holds:
- one complete capture of collect-transaction-closure.py, from a clean Linux
  aarch64 checkout, in which every test of the plan passed;
- every journal path of the transaction was measured at SQLite with its exact
  budget: no journal read beyond the named ones, no other write, no trigger and
  no Store statement;
- nothing in SOURCES differs from the tested revision;
- two different reviewers, neither the author, have accepted this receipt.
A path that the product does not take is named as "absent", with the reason, the
code that shows it and the measured case without it. It counts until a test
measures that path. A transaction marked "open" has a named deviation from its
plan: its tests run and its numbers stand in the receipt, but it never qualifies.
The load sweeps stay owed under "Performance" on the release page. The
historical audit keeps its own states and never becomes "qualified".

  --review DIR   judge a capture and print the receipt for review
  --log-dir DIR  replay the raw logs of the accepted receipt
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess

ROOT = Path(__file__).resolve().parents[1]
RELEASE = "docs/releases/v0.1.1-transaction-closure"
PLAN, RECEIPT, REVIEWS = (RELEASE + part for part in ("-plan.json", ".json", "-reviews.json"))
QUALIFIED = "Qualified, load owed"
SHOWS = ("success", "refusal", "replay", "recovery", "authorization")
SOURCES = ("crates", "patches", "dependencies", "contracts", "Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
           "orchestration/connect.yaml", PLAN, "scripts/prepare-dependencies.sh",
           "scripts/collect-transaction-closure.py", "scripts/check-transaction-closure.py")
COLLECTOR = runpy.run_path(str(ROOT / "scripts/collect-transaction-closure.py"))
START = re.compile(r"(?:(?:next|second) )?start(?: (?:after|without) .+)?")
CASE = re.compile(r"(TX-\d{3})(?:/(JRN-\d{3}(?:\+JRN-\d{3})*))? (.+)")
PASSED = re.compile(r"test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in [\d.]+s")


def require(value, message):
    if not value:
        raise ValueError(message)


def unique(pairs):
    found = dict(pairs)
    require(len(found) == len(pairs), "Duplicate key in closure evidence")
    return found


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read(path):
    return json.loads((ROOT / path).read_text(), object_pairs_hook=unique)


def budgets():
    """The writes of every checkpoint of every journal path, by its number."""
    ids, journal = (read(f"docs/developer/connect-{name}.json") for name in ("validation-ids", "journal-checkpoints"))
    names = {name: f"JRN-{n:03}" for n, name in enumerate(ids["JRN"], 1)}
    found = {}
    for number, name in enumerate(ids["TX"], 1):
        flow = name.removeprefix("TX/")
        found[f"TX-{number:03}"] = {
            names[f"Journal/{flow}/{variant['id']}"]: [1 + int(step["addressed"]) for step in variant["checkpoints"]]
            for variant in journal["flows"][flow]["variants"]}
    require(len(found) == 27 and sum(map(len, found.values())) == 67, "Review the transaction scope")
    return found


def check_plan(plan, scope):
    require(set(plan) == {"description", "transactions"} and plan["transactions"].keys() <= scope.keys(),
            "Unknown transaction in the closure plan")
    for tx, item in plan["transactions"].items():
        require({"tests"} <= set(item) <= {"tests", "reads", "absent", "open"} and item["tests"], "No tests for " + tx)
        for case, read_ in item.get("reads", {}).items():
            require(CASE.fullmatch(case)[1] == tx and set(read_) == {"count", "statements", "why"}
                    and read_["count"] > 0 and read_["statements"] and read_["why"].strip(), "Wrong journal reads in " + tx)
        for path, gap in item.get("absent", {}).items():
            require(path in scope[tx] and set(gap) == {"why", "file", "code", "case"} and gap["why"].strip()
                    and CASE.fullmatch(gap["case"])[1] == tx, f"Wrong absent path {path} in {tx}")
            require(gap["code"].strip() and (ROOT / gap["file"]).read_text().count(gap["code"]) == 1,
                    f"The code that shows {path} absent has changed")
        for test in item["tests"]:
            require(set(test) == {"suite", "test", "shows"} and test["shows"]
                    and set(test["shows"]) <= set(SHOWS), "Wrong plan entry in " + tx)
        shown = {what for test in item["tests"] for what in test["shows"]}
        require("open" in item or shown == set(SHOWS),
                f"{tx} does not show " + ", ".join(sorted(set(SHOWS) - shown)))
        require("open" not in item or item["open"].strip(), "An open transaction needs its deviation: " + tx)


def measured(log, test):
    """The measurements of one exact passing test. The numbers come from the test."""
    lines = log.splitlines()
    require([line for line in lines if line.startswith("running ")] == ["running 1 test"]
            and [line for line in lines if line.startswith("test ") and " ... " in line] == [f"test {test} ... ok"]
            and sum(bool(PASSED.fullmatch(line)) for line in lines) == 1
            and sum(line.startswith("test result:") for line in lines) == 1,
            "Not one exact passing test: " + test)
    require(not any(re.match(r"\s*\[?skip(?:ped|ping)?\b", line, re.I) for line in lines), "Skipped inside " + test)
    beyond = {json.loads(line.partition("DEVIATION ")[2])["case"] for line in lines if line.startswith("DEVIATION ")}
    found = [json.loads(line.partition("MEASURED ")[2], object_pairs_hook=unique)
             for line in lines if line.startswith("MEASURED ")]
    return [{**case, "deviation": True} if case["case"] in beyond else case for case in found]


def check_case(case, reads):
    """The rules for every single measurement, whatever path it belongs to."""
    name, writes = case["case"], case["appends"]
    require(CASE.fullmatch(name), "Unknown case " + name)
    require(all(count in (1, 2) for count in writes), "More than two writes per append: " + name)
    require("deviation" not in case, "Beyond its plan: " + name)
    # A start reads the whole journal once. Its reads are reported and not limited.
    require(case["opening"] or case["reads"] == reads.get(name, {"count": 0})["count"], "Journal read: " + name)
    require(case["writes"] == case["journal_writes"] == sum(writes), "Write outside an append: " + name)
    # A start also sets up its connections, always with the same statements. Its
    # test compares every table before and after, so a write there still shows.
    require(case["opening"] or case["other"] == 0, "Other SQL: " + name)
    require(case["opening"] or case["triggers"] == 0, "Trigger work: " + name)
    # The steps of an append that the Store makes are counted for its whole connection.
    require(len(case["vm_steps"]) == len(case["append_us"]) == len(writes)
            and sum(not value for value in case["vm_steps"]) <= case["by_store"]
            and (not case["by_store"] or case["store_vm_steps"] > 0) and case["answered_us"] > 0, "No cost of " + name)
    require(not case["opening"] or START.fullmatch(CASE.fullmatch(name)[3]), "Not a start of a server: " + name)
    # Only a refusal that is an answer of its own is saved without a path, and privately.
    if case["path"] is None and writes:
        require(" saved refusal " in name and writes == [1], "A write without a path: " + name)


def parts(case, path, scope):
    """The paths of one measurement. One that ends calls too names their paths behind its own."""
    own = (path or "").split("+")
    if len(own) == 1:
        return [(path, case["appends"])]
    every = {name: budget for paths in scope.values() for name, budget in paths.items()}
    require(set(own) <= every.keys(), "Unknown path in " + case["case"])
    expected = [count for name in own for count in every[name]]
    require(sorted(case["appends"]) == sorted(expected), "Other appends than its paths: " + case["case"])
    # Each named path of this transaction was written in full.
    mine = scope[CASE.fullmatch(case["case"])[1]]
    return [(name, every[name]) for name in dict.fromkeys(own) if name in mine]


def qualify(plan, runs, scope):
    """The transactions whose tests passed and whose every path met its budget."""
    check_plan(plan, scope)
    results = {(run["suite"], run["test"]): run["measured"] for run in runs}
    require(list(results) == COLLECTOR["selectors"](plan) and len(results) == len(runs), "Incomplete or repeated tests")
    starts = {(case["other"], case["triggers"]) for run in results.values() for case in run if case["opening"]}
    require(len(starts) < 2, "Starts with different set-up statements")
    found = {}
    for tx, item in plan["transactions"].items():
        if "open" in item:
            continue
        cases, seen = [], set()
        for test in item["tests"]:
            for case in results[test["suite"], test["test"]]:
                owner, path, _ = CASE.fullmatch(case["case"]).groups()
                if owner == tx:
                    check_case({**case, "path": path}, item.get("reads", {}))
                    cases += parts(case, path, scope)
                    seen.add(case["case"])
        absent = item.get("absent", {})
        for path, budget in scope[tx].items():
            if path in absent:
                require(absent[path]["case"] in seen, f"{tx}: nothing measured without {path}")
                require(path not in {name for name, _ in cases}, f"{tx}: {path} is taken after all")
            else:
                require((path, budget) in cases, f"{tx}: {path} was not measured at its budget {budget}")
                require(all(writes == budget for name, writes in cases if name == path),
                        f"{tx}: {path} beyond its budget")
        require(item.get("reads", {}).keys() <= seen, "Journal reads of an unknown case in " + tx)
        require({path for path, _ in cases if path} <= scope[tx].keys(), "Path of another transaction in " + tx)
        require(any(path is None and not writes for path, writes in cases), tx + ": no measured repeat or refusal")
        found[tx] = len(cases)
    return found


def names(revision):
    found = {}
    for path in SOURCES:
        name = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{revision}:{path}"], cwd=ROOT, text=True,
                              capture_output=True).stdout.strip()
        require(re.fullmatch("[0-9a-f]{40}", name), f"Missing {path} in {revision}")
        found[path] = name
    return found


def changed(sources):
    """Paths that no longer are what was tested."""
    now = names("HEAD")
    found = [path for path in SOURCES if now[path] != sources.get(path)]
    return found + subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=all", "--", *SOURCES],
                                           cwd=ROOT, text=True).splitlines()


def judge(folder, plan, scope):
    raw = (folder / "results.json").read_bytes()
    report = json.loads(raw, object_pairs_hook=unique)
    require(report["complete"] is True and "error" not in report and report["build_exit"] == 0
            and report["machine"] == "aarch64" and report["platform"].startswith("Linux-")
            and re.fullmatch("[0-9a-f]{40}", report["commit"]), "Incomplete or different Linux capture")
    require(report["plan_sha256"] == digest((ROOT / PLAN).read_bytes()), "Another plan was run")
    tests = COLLECTOR["selectors"](plan)
    require(report["build"] == COLLECTOR["build_command"](tests), "Wrong cargo selection")
    require(set(report["build_logs"]) == {"cargo.jsonl", "cargo.stderr"}, "Wrong build logs")
    for name, sha in report["build_logs"].items():
        require(digest((folder / name).read_bytes()) == sha, "Wrong build log " + name)
    programs = COLLECTOR["executables"]((folder / "cargo.jsonl").read_text(), tests)
    require(report["binaries"].keys() == programs.keys(), "Wrong test programs")
    runs = []
    for (suite, test), run in zip(tests, report["runs"], strict=True):
        require((run["suite"], run["test"], run["exit"]) == (suite, test, 0) and run["command"] == [
            programs[suite], "--exact", test, "--include-ignored", "--show-output", "--test-threads=1", "--color=never"],
            "Wrong exact test " + test)
        require(Path(run["log"]).name == run["log"], "Log outside the capture")
        data = (folder / run["log"]).read_bytes()
        require(digest(data) == run["sha256"], "Changed log of " + test)
        runs.append({"suite": suite, "test": test, "sha256": run["sha256"], "measured": measured(data.decode(), test)})
    qualify(plan, runs, scope)
    return {"commit": report["commit"], "platform": report["platform"], "sources": names(report["commit"]),
            "binaries": report["binaries"], "earlier": report["earlier"], "report_sha256": digest(raw), "runs": runs}


def accepted(receipt, reviews):
    """Two different people or threads, neither of them the author, on exactly this receipt."""
    require(set(reviews) == {"receipt_sha256", "author", "reviewers"}, "Wrong closure reviews")
    require(reviews["receipt_sha256"] == digest(receipt), "Changed or unreviewed closure receipt")
    people = [review["reviewer"] for review in reviews["reviewers"]]
    require(len(people) == len(set(people)) == 2 and all(name.strip() for name in people)
            and reviews["author"].strip() and reviews["author"] not in people
            and all(review["said"].strip() for review in reviews["reviewers"]), "Two other reviewers must accept it")


def closure():
    """{TX: (state, tested commit)} for the qualified transactions. Empty without an accepted receipt."""
    present = [(ROOT / path).is_file() for path in (RECEIPT, REVIEWS)]
    if not any(present):
        return {}
    require(all(present), "Receipt and reviews belong together")
    raw = (ROOT / RECEIPT).read_bytes()
    accepted(raw, read(REVIEWS))
    receipt = json.loads(raw, object_pairs_hook=unique)
    drift = changed(receipt["sources"])
    require(not drift, "Measured before a change: " + ", ".join(drift[:5]))
    return {tx: (QUALIFIED, receipt["commit"]) for tx in qualify(read(PLAN), receipt["runs"], budgets())}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--review", type=Path)
    group.add_argument("--log-dir", type=Path)
    args = parser.parse_args()
    scope, plan = budgets(), read(PLAN)
    if args.review:
        receipt = judge(args.review, plan, scope)
        drift = changed(receipt["sources"])
        require(not drift, "Measured before a change: " + ", ".join(drift[:5]))
        print(json.dumps(receipt, indent=2, sort_keys=True))
        return
    found = closure()
    if args.log_dir:
        require(found and judge(args.log_dir, plan, scope) == read(RECEIPT), "Not the accepted capture")
    if not found:
        check_plan(plan, scope)
    print(f"{len(found)} of 27 transactions qualified, load owed. "
          f"The plan names tests for {len(plan['transactions'])}.")


if __name__ == "__main__":
    main()
