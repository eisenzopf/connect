import copy
from pathlib import Path
import runpy
import unittest

master = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-contract-master.py'))
accepted, digest = master['owner_accepted'], master['row_digest']
ROW = {'kind': 'Transaction', 'title': 'Control', 'status': 'Conflict', 'note': 'Three appends instead of one.'}
ROWS = {'TX/control': ROW, 'TX/repair': {**ROW, 'status': 'Source'}}
NUMBERS = {'TX': ['TX/other', 'TX/control', 'TX/repair']}
ITEM = {'row': 'TX/control', 'item': 'TX-002', 'status': 'Conflict', 'row_sha256': digest(ROW), 'date': '2027-01-01',
        'where': 'card cmsg_1', 'said': 'Accept', 'limit': 'TX-002: saved in  three steps.'}
PAGE = 'x\n- TX-002: saved in three\n  steps.\n'


def record(*items, version='0.1.1'):
    return {'owner': 'Jonathan', 'version': version, 'rows': [copy.deepcopy(item) for item in items]}


class OwnerAccepted(unittest.TestCase):
    def refuses(self, text, rec, page=PAGE, rows=ROWS, version='0.1.1'):
        with self.assertRaisesRegex(ValueError, text):
            accepted(rows, rec, page, version, NUMBERS)

    def test_accepts_a_named_unresolved_row_told_on_the_release_page(self):
        self.assertEqual(list(accepted(ROWS, record(ITEM), PAGE, '0.1.1', NUMBERS)), ['TX/control'])

    def test_the_committed_record_names_real_numbers_and_sentences_of_the_release_page(self):
        rec = master['read'](master['ACCEPTED'])
        rows = {}
        for item in rec['rows']:
            rows[item['row']] = {**ROW, 'status': item['status']}
            item['row_sha256'] = digest(rows[item['row']])
        self.assertEqual(len(accepted(rows, rec)), 8)
        self.assertEqual(master['product_version'](), '0.1.1')

    def test_refuses_a_row_that_is_not_unresolved_or_not_there(self):
        self.refuses('not unresolved', record({**ITEM, 'row': 'TX/repair', 'item': 'TX-003'}))
        self.refuses('not the number', record({**ITEM, 'row': 'TX/none'}))

    def test_refuses_a_row_that_changed_after_the_acceptance(self):
        for change in ({'note': 'Four appends.'}, {'title': 'Other'}, {'status': 'Open'}, {'kind': 'Wire'}):
            self.refuses('ask again', record(ITEM), rows={'TX/control': {**ROW, **change}})
        self.refuses('ask again', record({**ITEM, 'status': 'Open'}))

    def test_refuses_another_rows_number(self):
        self.refuses('not the number', record({**ITEM, 'item': 'TX-003'}))
        self.refuses('not the number', record({**ITEM, 'item': 'WIRE-002'}))

    def test_refuses_any_other_version(self):
        self.refuses('end with v0.1.1', record(ITEM), version='0.1.2')
        self.refuses('end with v0.1.1', record(ITEM, version='0.1.2'), version='0.1.2')

    def test_refuses_a_limit_the_release_page_does_not_tell(self):
        self.refuses('Release page', record(ITEM), 'TX-002: saved in three parts.')
        self.refuses('Release page', record({**ITEM, 'limit': 'saved in three steps.'}))

    def test_refuses_an_entry_twice_or_without_its_words(self):
        self.refuses('twice', record(ITEM, ITEM))
        for key in ITEM:
            self.refuses('Incomplete', record({**ITEM, key: ' '}))
        self.refuses('Incomplete', record({k: v for k, v in ITEM.items() if k != 'said'}))
        self.refuses('date', record({**ITEM, 'date': 'yesterday'}))

    def test_refuses_a_record_without_an_owner(self):
        self.refuses('Wrong owner', {'owner': ' ', 'version': '0.1.1', 'rows': []})
        self.refuses('Wrong owner', {'version': '0.1.1', 'rows': []})


if __name__ == '__main__':
    unittest.main()
