#!/usr/bin/env python3
"""ALIGN-003. Compare the Store's actual order queries with an append-order oracle.

Run with Python 3 and SQLite >= 3.37. The installation is synthetic and entirely
in memory. This checks cursor arithmetic, retention and query plans. Service
tests cover the authenticated cursor, authorization, publication and restart.
"""

from itertools import product
from pathlib import Path
import re
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
EVENTS = ROOT / 'crates/connect-store/src/events'
MIGRATIONS = ROOT / 'crates/connect-durable/migrations'


def query(file, prefix):
    source = (EVENTS / file).read_text()
    match = re.search(r'"(' + re.escape(prefix) + r'[^"]+)"', source)
    if not match:
        raise ValueError(f'Missing order SQL starting with {prefix!r} in {file}')
    return match[1]


def require_seek(db, statement, params, index):
    plan = [row[-1] for row in db.execute('EXPLAIN QUERY PLAN ' + statement, params)]
    if not any('SEARCH' in line and index in line for line in plan):
        raise ValueError(f'Expected an indexed seek via {index}, got {plan}')


def verify(db):
    # Ordinary AUTOINCREMENT allocates a slot even when a duplicate is ignored.
    # Deliberately keep an independently observed ordinary allocator and order.
    db.executescript("""
        CREATE TABLE journal(sequence INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE);
        CREATE VIEW visible_journal AS SELECT * FROM journal;
        CREATE TABLE journal_retention(singleton INTEGER PRIMARY KEY, floor INTEGER NOT NULL);
        INSERT INTO journal_retention VALUES(1, 0);
    """)
    for name in ('013_session_journal.sql', '014_installation_order.sql'):
        db.executescript((MIGRATIONS / name).read_text())
    window = query('order.rs', "SELECT coalesce((SELECT seq FROM main.sqlite_sequence")
    rank = query('journal.rs', 'sequence + coalesce(')
    ordinary = (f'SELECT sequence,{rank} FROM visible_journal '
                'WHERE sequence>? AND sequence<=? ORDER BY sequence')
    session = ('SELECT seq,seq + ordinary_anchor FROM durable_journal_facts '
               'WHERE seq>? AND seq<=? ORDER BY seq')
    require_seek(db, window, (1,), 'journal_position')
    require_seek(db, ordinary, (0, 2), 'journal_prefix')

    schedules = checks = 0
    for schedule in product('osg', repeat=7):
        # o is ordinary, s is Session and g repeats the first ordinary ID.
        # Hide every third ordinary and fourth Session slot by global ordinal.
        # These skipped slots still count toward all later resume positions.
        schedules += 1
        db.execute('SAVEPOINT scenario')
        expected = []
        j = s = 0
        for ordinal, kind in enumerate(schedule, 1):
            if kind == 's':
                s += 1
                db.execute("""
                    INSERT INTO durable_journal_facts(
                      seq,tenant_k,conversation_k,session_k,subject_kind,subject_k,
                      revision,kind,format_version,occurred_ms,actor_k,mutation_id,
                      digest,original_seq,attempt_seq,terminal,body,ordinary_anchor)
                    SELECT ?,1,1,1,7,1,1,1,1,1,1,NULL,NULL,?,NULL,1,X'00',
                           coalesce((SELECT seq FROM sqlite_sequence WHERE name='journal'),0)
                """, (s, s))
                if ordinal % 4:
                    expected.append((ordinal, s, 's'))
            else:
                j += 1
                db.execute('INSERT INTO journal(id) VALUES(?) ON CONFLICT DO NOTHING',
                           (1 if kind == 'g' else j,))
                if (kind == 'o' or j == 1) and ordinal % 3:
                    expected.append((ordinal, j, 'o'))

        for floor in range(j + 1):
            db.execute('DELETE FROM journal WHERE sequence<=?', (floor,))
            db.execute('UPDATE journal_retention SET floor=?', (floor,))
            # Include an out-of-range cursor after restoring an older image.
            for cursor in range(len(schedule) + 2):
                checks += 1
                hi, si, sa, low = db.execute(window, (cursor,)).fetchone()
                oa = cursor - sa
                lost = cursor > hi + si or oa < low
                prior_ordinary = sum(k != 's' for k in schedule[:cursor])
                if ((hi, si, low) != (j, s, floor)
                        or lost != (cursor > len(schedule) or prior_ordinary < floor)):
                    raise ValueError(f'Wrong boundary at {schedule=} {floor=} {cursor=}')
                if lost:
                    continue
                seen = sorted(
                    [(p, n, 'o') for n, p in db.execute(ordinary, (oa, hi)) if p % 3]
                    + [(p, n, 's') for n, p in db.execute(session, (sa, si)) if p % 4]
                )
                tail = [row for row in expected if row[0] > cursor]
                if seen != tail:
                    raise ValueError(f'{schedule=} {floor=} {cursor=} {seen=} {tail=}')
        db.execute('ROLLBACK TO scenario')
        db.execute('RELEASE scenario')
    print(f'ALIGN-003 passed {checks:,} cursor and retention checks over '
          f'{schedules:,} synthetic schedules. Both order queries used indexed seeks.')


if __name__ == '__main__':
    connection = sqlite3.connect(':memory:')
    try:
        verify(connection)
    finally:
        connection.close()
