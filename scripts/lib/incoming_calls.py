"""Shared reading for the Gate 6 incoming-call checks.

Nothing here runs a server. It reads a `cargo test` log of the
behaviour_inbound_calls program and the clause file, and says which approved
sentences that run showed.
"""
import hashlib
import json
import re
import socket
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CLAUSES = ROOT / 'scripts/fixtures/gate6-incoming-calls/clauses.json'
TESTS = ROOT / 'crates/connect-server/tests'
PROGRAM = [TESTS / 'behaviour_inbound_calls.rs', TESTS / 'behaviour/inbound_calls.rs']
OUTSIDE = '203.0.113.7'
ADDRESS_HELP = ('The outside caller needs %s on the loopback interface of the Linux machine '
                'or Linux guest the tests run in: apt-get install iproute2; '
                'ip addr add %s/32 dev lo. Never add it on a Mac host.' % (OUTSIDE, OUTSIDE))
LINUX_HELP = ('These tests run on Linux only (the gate\'s Linux machine or guest). '
              'Nothing was run and no address was asked for on this system.')
# Words of the older server's answering path and of direct storage access. A
# test that uses one of them does not show the behaviour through the Gate 6
# interface.
OLDER_PATH = ('RunningServer::', 'media_ingress', 'inbound_session_authorizer',
              'route_inbound_connection', 'rusqlite', 'InboundMediaRoute')
ANSWERED = re.compile(r'^CONTRACT-OBSERVATION inbound-answered-after (\S+)', re.M)
RESULT = re.compile(r'^test (\S+) \.\.\. (ok|FAILED|ignored)', re.M)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def outside_address_present():
    """True when a socket can be bound to the outside caller's address."""
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe.bind((OUTSIDE, 0))
        return True
    except OSError:
        return False
    finally:
        probe.close()


def program_present():
    """The test program is in this tree. The scripts may land before it does."""
    return all(path.is_file() for path in PROGRAM)


def answer_times(log_text):
    """Each time from INVITE to the answer that a test printed, as written."""
    return ANSWERED.findall(log_text)


def program_sources():
    paths = list(PROGRAM) + sorted((TESTS / 'behaviour/inbound_calls').glob('*.rs'))
    return [path for path in paths if path.is_file()]


def results(log_text):
    """Test name to 'ok', 'FAILED' or 'ignored'. A name seen twice keeps the worse."""
    order = {'ok': 0, 'ignored': 1, 'FAILED': 2}
    found = {}
    for name, state in RESULT.findall(log_text):
        if name not in found or order[state] > order[found[name]]:
            found[name] = state
    return found


def load_clauses(path=CLAUSES):
    document = json.loads(Path(path).read_text())
    seen = set()
    for clause in document['clauses']:
        assert clause['id'] not in seen, ('Clause listed twice', clause['id'])
        seen.add(clause['id'])
        assert clause['criteria'] and clause['text'] and clause['source'], clause['id']
        assert clause.get('rehearsal') or clause['tests'] or clause.get('owed'), \
            ('A clause needs a test, a stated debt or a rehearsal', clause['id'])
        assert not (clause['tests'] and clause.get('owed')), ('Tested and owed at once', clause['id'])
    return document


def evaluate(document, found, rehearsal_records=None):
    """Judge one run. Returns the report body; `passed` only when every clause is shown."""
    proof = {name: found.get(name, 'missing') for name in document['harness_proof']}
    harness_proved = all(state == 'ok' for state in proof.values())
    clauses = []
    for clause in document['clauses']:
        if clause.get('rehearsal'):
            state = 'shown' if (rehearsal_records or {}).get(clause['id']) else 'needs-rehearsal'
            tests = {}
        elif clause.get('owed'):
            state, tests = 'owed', {}
        else:
            tests = {name: found.get(name, 'missing') for name in clause['tests']}
            state = 'shown' if all(value == 'ok' for value in tests.values()) else 'not-shown'
            if state == 'shown' and not harness_proved:
                state = 'unproven-harness'
        clauses.append(dict(id=clause['id'], criteria=clause['criteria'], text=clause['text'],
                            source=clause['source'], state=state, tests=tests,
                            owed=clause.get('owed')))
    ignored = sorted(name for name, state in found.items()
                     if state == 'ignored' and name.startswith('inbound_calls::')
                     and '::replace_harness::' not in name)
    server = [c for c in clauses if c['state'] != 'needs-rehearsal' and c['state'] != 'shown']
    waiting = [c['id'] for c in clauses if c['state'] == 'needs-rehearsal']
    if not harness_proved:
        status = 'harness-not-proved'
    elif server or ignored:
        status = 'failed'
    elif waiting:
        status = 'server-tests-passed-carrier-call-not-shown'
    else:
        status = 'passed'
    return dict(status=status, harness_proof=proof, clauses=clauses, ignored_tests=ignored,
                not_shown=[c['id'] for c in server], needs_rehearsal=waiting)


# The one place the log of the refusal tests is kept, so that a check of
# named evidence can point at it for tests their own program marks ignored.
REFUSAL_LOG = '.local/gate-6/incoming-calls/refusal-tests.log'


def refusal_log_text(commit, tree, commands, output):
    """The dedicated log: which commit and tree, the commands, then the tests' own output."""
    head = '# gate6-incoming-calls refusal tests commit %s tree %s\n' % (commit, tree)
    head += ''.join('# command %s\n' % ' '.join(step) for step in commands)
    return head + output


def live_refusal_passed(output, exits, names):
    """A live refusal run is one successful Cargo command covering both exact selectors."""
    summaries = re.findall(r'^test result:.*$', output, re.M)
    return (exits == [0] and len(set(names)) == len(names) == 2
            and len(summaries) == 1
            and summaries[0].startswith('test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured;')
            and sorted(RESULT.findall(output)) == sorted((name, 'ok') for name in names))


def refusal_log_shows(text, document, commit):
    """True when the log is of `commit` and holds each named test's own passing line."""
    first = text.split('\n', 1)[0].split()
    found = results(text)
    return (first[:6] == ['#', 'gate6-incoming-calls', 'refusal', 'tests', 'commit', commit]
            and all(found.get(name) == 'ok' for name in refusal_names(document)))


def refusal_names(document):
    """The tests of other programs that the check runs by name although they are marked ignored."""
    return [name for run in document.get('also_run', []) for name in run['names']]


def evaluate_refusal(document, found):
    """Judge the refusal tests alone: every named test ran and passed.

    A test that is still reported `ignored` did not run, and a name the log
    does not hold did not run either; both fail. The clauses shown are those
    whose tests are all among the named ones.
    """
    names = refusal_names(document)
    tests = {name: found.get(name, 'missing') for name in names}
    clauses = [dict(id=clause['id'], criteria=clause['criteria'], text=clause['text'],
                    state='shown' if all(tests[name] == 'ok' for name in clause['tests']) else 'not-shown')
               for clause in document['clauses']
               if clause.get('tests') and all(name in tests for name in clause['tests'])]
    passed = bool(names) and all(state == 'ok' for state in tests.values()) and bool(clauses)
    return dict(status='passed' if passed else 'failed', tests=tests, clauses=clauses,
                not_run=sorted(name for name, state in tests.items() if state in ('missing', 'ignored')))


def criteria_view(report_clauses):
    """Per acceptance criterion: shown only when each of its clauses is shown."""
    view = {}
    for clause in report_clauses:
        for criterion in clause['criteria']:
            entry = view.setdefault(criterion, dict(shown=[], open=[]))
            entry['shown' if clause['state'] == 'shown' else 'open'].append(clause['id'])
    return view


def older_path_uses(sources=None):
    """Places where the test program reaches for the older server or storage."""
    uses = []
    for path in sources if sources is not None else program_sources():
        for number, line in enumerate(Path(path).read_text().splitlines(), 1):
            code = line.split('//')[0]
            for word in OLDER_PATH:
                if word in code:
                    uses.append('%s:%d uses %s' % (Path(path).name, number, word))
    return uses


def starts_shipped_server():
    """The program's server is the one `connect-server serve` starts."""
    harness = TESTS / 'behaviour/replace_harness.rs'
    main = TESTS / 'behaviour/inbound_calls.rs'
    return (harness.is_file() and 'RunningCanonicalServer::start' in harness.read_text()
            and main.is_file() and 'Host::start' in main.read_text())
