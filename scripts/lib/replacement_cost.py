"""Require an isolated, complete SQL measurement from runtime_replace_cost.

VM progress includes every executed SQLite instruction plus any progress
callbacks during query preparation. Times include instrumentation. The result
phase ends at the public terminal reply and the tail includes the audio watch.
"""

import re
from decimal import Decimal

COST = "signed_device_move_counts_store_and_durable_statements_through_terminal_reply"
PHASES = ("submit", "preparing", "allocated", "media", "decoded", "ready", "result", "tail")
PHASE = re.compile(
    r"replace phase=(\w+) cumulative Store=SqlCounts \{ statements: (\d+), select: (\d+), "
    r"with_cte: (\d+), dml: (\d+), transaction: (\d+), pragma: (\d+), other: (\d+), "
    r"nested: (\d+) \} durable=Counts \{ statements: (\d+), triggers: (\d+), "
    r"bodies: (\d+), commits: (\d+), controls: (\d+), reads: (\d+), "
    r"writes: (\d+), journal_writes: (\d+) \} store_triggers=(\d+) store_vm_progress=(\d+) "
    r"durable_vm_progress=(\d+) elapsed_us=(\d+)"
)
TOTAL = re.compile(
    r"replace executed=(\d+) heard=(\d+) max_gap=(\d+(?:\.\d+)?)(ns|µs|ms|s) "
    r"vm_progress=(\d+) reply_us=(\d+) elapsed_us=(\d+) Store shapes=.+"
)


def cost_sample(text):
    lines = re.findall(r"^replace (?:phase|executed)=.*", text, re.MULTILINE)
    if len(lines) != len(PHASES) + 1:
        raise ValueError("missing or duplicate replacement measurement")
    previous = [0] * 20
    for name, line in zip(PHASES, lines):
        match = PHASE.fullmatch(line)
        if not match or match[1] != name:
            raise ValueError(f"missing or malformed replacement phase {name}")
        values = [int(n) for n in match.groups()[1:]]
        if any(a < b for a, b in zip(values, previous)):
            raise ValueError("replacement counters or time decreased")
        if values[3] or values[6] or values[7] or values[16]:
            raise ValueError("Store SQL was written, triggered or unclassified")
        if name == "result":
            reply_us = values[-1]
        previous = values
    total = TOTAL.fullmatch(lines[-1])
    if not total:
        raise ValueError("missing or invalid replacement total")
    executed, heard = int(total[1]), int(total[2])
    gap_ns = Decimal(total[3]) * {"ns": 1, "µs": 1000, "ms": 10**6, "s": 10**9}[total[4]]
    # Trigger invocations are markers. Only their bodies execute SQL.
    store = previous[0]
    statements, triggers, bodies, commits = previous[8:12]
    controls, reads, writes, journal_writes = previous[12:16]
    store_vm, durable_vm, elapsed_us = previous[17:]
    if not (1 <= journal_writes <= min(2, writes)) or controls < commits:
        raise ValueError("missing or excessive journal writes")
    if controls + reads + writes != statements + bodies:
        raise ValueError("inconsistent durable statement accounting")
    if commits < 3 or statements < commits or not store + statements + bodies == executed < 100:
        raise ValueError("incomplete or over-budget replacement SQL")
    if (store and not store_vm) or not durable_vm or store_vm + durable_vm != int(total[5]):
        raise ValueError("missing or inconsistent SQLite progress")
    if not 0 < reply_us < elapsed_us or (reply_us, elapsed_us) != (int(total[6]), int(total[7])):
        raise ValueError("missing or inconsistent replacement timings")
    if heard < 10 or gap_ns > 100_000_000:
        raise ValueError("replacement audio continuity failed")
    return dict(executed=executed, store_statements=store, durable_statements=statements,
                durable_controls=controls, durable_reads=reads, durable_writes=writes,
                journal_writes=journal_writes, durable_triggers=triggers, durable_bodies=bodies, durable_commits=commits,
                store_vm_progress=store_vm, durable_vm_progress=durable_vm,
                vm_progress=store_vm + durable_vm, reply_us=reply_us, elapsed_us=elapsed_us,
                heard=heard, max_gap_ns=int(gap_ns))
