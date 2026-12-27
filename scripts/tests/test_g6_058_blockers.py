"""The blocker page accepts complete runs of the former and the Linux matrix only."""
import importlib.util
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib.transport_matrix import inventory

spec = importlib.util.spec_from_file_location("blockers", ROOT / "scripts/update-g6-058-blockers.py")
blockers = importlib.util.module_from_spec(spec)
spec.loader.exec_module(blockers)


class MatrixSize(unittest.TestCase):
    def test_complete_linux_run_and_recorded_former_run_are_accepted_but_no_partial_run(self):
        linux = dict(cells=[dict(id=cell["id"], checks={name: {} for name in cell["required_checks"]})
                            for cell in inventory(ROOT, "a" * 40)["cells"]])
        self.assertEqual(blockers.matrix_size(linux), (16, 216))
        recorded = json.loads((ROOT / "docs/evidence/gate-6/transport-matrix-v218.json").read_text())
        self.assertEqual(blockers.matrix_size(recorded), (32, 432))
        former_linux_half = [cell for cell in recorded["cells"] if "/ubuntu24-arm64/" in cell["id"]]
        for cells in (linux["cells"][1:], [dict(linux["cells"][0], checks={}), *linux["cells"][1:]],
                      recorded["cells"][:16], former_linux_half[:15]):
            with self.assertRaisesRegex(AssertionError, "Incomplete matrix run"):
                blockers.matrix_size(dict(cells=cells))


if __name__ == "__main__":
    unittest.main()
