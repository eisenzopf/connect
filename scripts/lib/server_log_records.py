"""What a cell's server log says about the mixer's timing and about reads that had to wait.

Read by people, judged by nothing: these figures go into the cell's `move_records` beside the picture
holes and the refused reads, so that a run that passed still shows how close it came.
"""
import re

COLOUR = re.compile(r"\x1b\[[0-9;]*m")
MIXER = 'summary_kind="conference-worker-timing-v1"'
READ_WAITED = "A read was taken after its conversation's change"
READ_UNSAVED = "A read stays refused because a move's outcome is not saved"
READ_BUSY = "A read stays refused as busy"
READ_OTHER = "A read that was taken again ended with another error"


def _number(line, key):
    found = re.search(r"\b" + key + r"=(\d+)\b", line)
    return int(found.group(1)) if found else None


def records(texts):
    """`texts`: the text of each server log of one cell. A log without a line of a kind gives zero or None
    for it; `logs_read` says how many logs there were, so that "nothing found" is not read as "all well"
    when no log was read at all."""
    mixer = dict(summaries=0, wake_lateness_max_us=None, work_max_us=None, missed_completion_deadlines=0)
    reads = dict(waited=0, longest_wait_ms=None, most_tries=None, refused_unsaved_move=0, refused_busy=0,
                 ended_with_another_error=0)
    logs = 0
    for text in texts:
        logs += 1
        for line in text.splitlines():
            line = COLOUR.sub("", line)
            if MIXER in line:
                mixer["summaries"] += 1
                for key in ("wake_lateness_max_us", "work_max_us"):
                    value = _number(line, key)
                    if value is not None and (mixer[key] is None or value > mixer[key]):
                        mixer[key] = value
                mixer["missed_completion_deadlines"] += _number(line, "missed_completion_deadlines") or 0
            elif "connect_service::read_wait" in line:
                if READ_WAITED in line:
                    reads["waited"] += 1
                    for key, field in (("longest_wait_ms", "waited_ms"), ("most_tries", "tries")):
                        value = _number(line, field)
                        if value is not None and (reads[key] is None or value > reads[key]):
                            reads[key] = value
                elif READ_UNSAVED in line:
                    reads["refused_unsaved_move"] += 1
                elif READ_BUSY in line:
                    reads["refused_busy"] += 1
                elif READ_OTHER in line:
                    reads["ended_with_another_error"] += 1
    return dict(logs_read=logs, mixer=mixer, waiting_reads=reads)
