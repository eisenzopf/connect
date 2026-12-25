"""Reviewed file:line references: which files hold them and how to find them."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = 'docs/developer/'
# Reviewed inputs. Generated pages, historical evidence and stable identifiers stay out.
INPUTS = [DOC + name for name in (
    'connect-action-expectations.json', 'connect-contract-gaps.json', 'connect-journal-checkpoints.json',
    'connect-journal-validation-plan.md', 'connect-runtime-contract-audit.json', 'connect-runtime-edits.json',
    'connect-sdk-routes.json', 'connect-top-down-validation.md', 'connect-transaction-review.json',
    'connect-uctp-conformance-audit.json', 'connect-durable-schema.md',
    'session-runtime-transactions.html',
)] + ['scripts/' + name for name in (
    'check-contract-master.py', 'check-runtime-contract-audit.py', 'check-runtime-edit-plan.py',
    'check-runtime-writer-inventory.py', 'check-top-down-validation.py', 'runtime-edit-plan-template.html')]
PATH = r'(?:crates|sdk|contracts|orchestration|scripts)/[\w./-]+\.\w+'
INLINE = re.compile(rf'(?P<path>{PATH})(?P<sep>:|#L)(?P<line>\d+)')
# check-contract-master.py names a few sources as PREFIX+'file.rs:12'.
JOINED = re.compile(r"\b(?P<prefix>[A-Z]+)\+'(?P<file>[\w./-]+\.\w+):(?P<line>\d+)'")
CONSTANT = re.compile(r"^([A-Z]+) = (?:([A-Z]+) \+ )?'([\w./-]+/)'$", re.M)
PAIR = re.compile(rf'(?P<head>"path"\s*:\s*"(?P<path>{PATH})"\s*,\s*"line"\s*:\s*)(?P<line>\d+)')


def constants(text):
    """Path constants of a checker, so that PREFIX+'file.rs:12' names a file."""
    prefixes = {}
    for name, parent, part in CONSTANT.findall(text):
        prefixes[name] = prefixes.get(parent, '') + part
    return prefixes


def references(text):
    """Every reference in a reviewed file as (path, line, position in the text)."""
    prefixes = constants(text)
    for pattern in (INLINE, JOINED, PAIR):
        for match in pattern.finditer(text):
            path = prefixes[match['prefix']] + match['file'] if pattern is JOINED else match['path']
            yield path, int(match['line']), match.start()
