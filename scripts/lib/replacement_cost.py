"""Require an isolated, complete SQL measurement from runtime_replace_cost."""

import re
from decimal import Decimal

COST = "signed_device_move_counts_store_and_durable_statements_through_terminal_reply"
PHASES = ("submit", "preparing", "allocated", "media", "decoded", "ready", "result", "tail")
PHASE = re.compile(
    r"replace phase=(\w+) cumulative Store=SqlCounts \{ statements: (\d+), select: (\d+), "
    r"with_cte: (\d+), dml: (\d+), transaction: (\d+), pragma: (\d+), other: (\d+), "
    r"nested: (\d+) \} durable=Counts \{ statements: (\d+), triggers: (\d+), "
    r"bodies: (\d+), commits: (\d+) \}"
)
TOTAL = re.compile(
    r"replace executed=(\d+) heard=(\d+) max_gap=(\d+(?:\.\d+)?)(ns|µs|ms|s) Store shapes=.+"
)


def cost_sample(text):
    lines = re.findall(r"^replace (?:phase|executed)=.*", text, re.MULTILINE)
    if len(lines) != len(PHASES) + 1:
        raise ValueError("missing or duplicate replacement measurement")
    previous = [0] * 12
    for name, line in zip(PHASES, lines):
        match = PHASE.fullmatch(line)
        if not match or match[1] != name:
            raise ValueError(f"missing or malformed replacement phase {name}")
        values = [int(n) for n in match.groups()[1:]]
        if any(a < b for a, b in zip(values, previous)) or values[3] or values[6]:
            raise ValueError("counters decreased or Store SQL was written or unclassified")
        previous = values
    total = TOTAL.fullmatch(lines[-1])
    if not total:
        raise ValueError("missing or invalid replacement total")
    executed, heard = int(total[1]), int(total[2])
    gap_ns = Decimal(total[3]) * {"ns": 1, "µs": 1000, "ms": 10**6, "s": 10**9}[total[4]]
    # Trigger invocations are markers. Only their bodies execute SQL. A
    # concurrent Store read can finish between the tail and final snapshots.
    store, statements, bodies, commits = previous[0], previous[8], previous[10], previous[11]
    if commits < 3 or statements < commits or not store + statements + bodies <= executed < 100:
        raise ValueError("incomplete or over-budget replacement SQL")
    if heard < 10 or gap_ns > 100_000_000:
        raise ValueError("replacement audio continuity failed")
    return dict(executed=executed, durable_commits=commits, heard=heard, max_gap_ns=int(gap_ns))
