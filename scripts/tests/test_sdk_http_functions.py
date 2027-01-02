"""The master document cites the public Rust function of every SDK row, and refuses a private one."""
import pathlib
import shutil
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'scripts/lib'))
import sdk_http_functions as functions  # noqa: E402

AVAILABILITY = functions.RUST_CLIENT+'/sdk/availability.rs'


class RustDeclaration(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = pathlib.Path(folder.name)
        shutil.copytree(ROOT/functions.RUST_CLIENT, self.root/functions.RUST_CLIENT)

    def change(self, path, old, new):
        text = (self.root/path).read_text()
        self.assertEqual(text.count(old), 1, old)
        (self.root/path).write_text(text.replace(old, new))

    def test_every_function_is_cited_at_its_public_declaration(self):
        rows = [row for row in functions.new_functions(ROOT)]
        self.assertEqual(len(rows), 64)
        for row in rows:
            path, line = functions.rust_declaration(ROOT, row['rust']).rsplit(':', 1)
            text = (ROOT/path).read_text().splitlines()[int(line)-1]
            self.assertIn('pub async fn '+row['rust'].split('::')[1], text)

    def test_a_private_helper_of_the_same_name_is_not_cited(self):
        cited = functions.rust_declaration(self.root, 'Client::availability')
        helper = (self.root/AVAILABILITY).read_text().splitlines().index(
            'fn availability(outcome: Outcome) -> Option<Availability> {')+1
        self.assertNotEqual(cited, f'{AVAILABILITY}:{helper}')
        self.assertTrue(functions.rust_declaration(self.root, 'EnrollmentClient::claim').startswith(
            functions.RUST_CLIENT+'/enrollment/http.rs:'))

    def test_a_public_function_made_private_is_refused(self):
        for private in ('async fn availability(', 'pub(crate) async fn availability('):
            with self.subTest(private):
                self.change(AVAILABILITY, '    pub async fn availability(', '    '+private)
                with self.assertRaisesRegex(ValueError, 'Client::availability as a public function 0 times'):
                    functions.rust_declaration(self.root, 'Client::availability')
                self.change(AVAILABILITY, '    '+private, '    pub async fn availability(')

    def test_the_function_of_another_type_is_not_cited(self):
        with self.assertRaisesRegex(ValueError, '0 times'):
            functions.rust_declaration(self.root, 'Conversation::availability')


if __name__ == '__main__':
    unittest.main()
