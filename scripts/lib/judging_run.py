"""A run that judges may not be started with a switch that only records.

`CONNECT_TEST_RECORDS_SILENCE` makes some server tests write a silence and a
packet count down without judging them. That is for measuring a machine too
busy to send in time; a test that passed so proves nothing about the sound.
Every runner whose result is evidence calls `refuse_recording` first: it stops
when the variable is present, whatever its value, and otherwise prints that it
is unset, so the run's own output shows it.
"""
import os
import sys

RECORDING_SWITCHES = ('CONNECT_TEST_RECORDS_SILENCE',)


def refuse_recording(environment=None, stream=None):
    environment = os.environ if environment is None else environment
    stream = stream or sys.stdout
    present = [name for name in RECORDING_SWITCHES if name in environment]
    if present:
        raise SystemExit(f'{", ".join(present)} is set: a run that records instead of judging '
                         'is not evidence. Unset it and start again.')
    for name in RECORDING_SWITCHES:
        print(f'{name} is unset', file=stream, flush=True)
