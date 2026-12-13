"""The implementation-entry gate must reject missing, self-approved and stale design receipts."""
import runpy
import unittest
from pathlib import Path

checker = runpy.run_path(str(Path(__file__).resolve().parents[1] / "check-orchestration-start.py"))
package = checker["PACK"]


class ImplementationEntryTests(unittest.TestCase):
    def setUp(self):
        self.reviews = checker["load"](package / "design-reviews.json")

    def verify(self):
        checker["check_reviews"](self.reviews, package)

    def test_missing_review(self):
        self.reviews["reviews"].pop()
        with self.assertRaisesRegex(ValueError, "Missing design review"):
            self.verify()

    def test_stale_model(self):
        row = next(r for r in self.reviews["reviews"] if r["review_id"] == "CR-03")
        row["inputs"]["model.yaml"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "Review is stale"):
            self.verify()

    def test_same_author_and_reviewer(self):
        self.reviews["reviews"][0]["reviewer"] = self.reviews["reviews"][0]["author"]
        with self.assertRaises(ValueError):
            self.verify()

    def test_installed_successor_review_is_required(self):
        self.reviews["reviews"] = [r for r in self.reviews["reviews"] if r["review_id"] != "CR-01A"]
        with self.assertRaisesRegex(ValueError, "Missing design review"):
            self.verify()

    def test_an_edited_installed_successor_classification_is_stale(self):
        import shutil
        import tempfile
        with tempfile.TemporaryDirectory() as scratch:
            copy = Path(scratch) / "a/b/c/orchestration-readiness"
            shutil.copytree(package, copy)
            checker["check_reviews"](self.reviews, copy)
            side = copy / "installed-successor-envelopes.json"
            side.write_text(side.read_text().replace('"BOUND-READ"', '"BOUND-AUTH"'))
            with self.assertRaisesRegex(ValueError, "Review is stale for installed-successor-envelopes.json"):
                checker["check_reviews"](self.reviews, copy)
