from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

same = runpy.run_path(str(Path(__file__).resolve().parents[1] / 'check-same-product.py'))
compare = same['compare']


def changed(*names):
    real = compare.__globals__['git']

    def git(*args):
        return '\n'.join(names).encode() if args[0] == 'diff' else real(*args)
    return patch.dict(compare.__globals__, git=git)


class SameProduct(unittest.TestCase):
    def verdict(self, *names):
        with changed(*names):
            return compare('HEAD', 'HEAD')

    def test_receipts_and_pages_are_the_same_product(self):
        result = self.verdict('docs/releases/v0.1.1.md', 'scripts/check-consultation-proof.py',
                              'scripts/fixtures/named-evidence-exceptions.tsv')
        self.assertTrue(result['same_product'])
        self.assertEqual(len(result['differs_elsewhere']), 3)

    def test_a_product_file_is_not(self):
        for name in ('crates/connect-server/src/main.rs', 'contracts/connect-operations.md', 'patches/rvoip/0001.patch',
                     'dependencies/source-lock.json', 'orchestration/connect.yaml', 'sdk/python/pyproject.toml',
                     'Cargo.lock', 'Cargo.toml', 'rust-toolchain.toml', 'examples/rust-sdk-journey/Cargo.lock'):
            result = self.verdict('docs/releases/v0.1.1.md', name)
            self.assertFalse(result['same_product'], name)
            self.assertEqual(result['differs_in_product'], [name])

    def test_the_runner_and_what_it_reaches_are_not(self):
        reached = same['reached'](self.verdict()['first'])
        self.assertIn('scripts/check-gate-6-transports.py', reached)
        for name in (same['RUNNER'], 'scripts/check-gate-6-transports.py',
                     next(name for name in sorted(reached) if name.startswith('scripts/fixtures/'))):
            result = self.verdict(name)
            self.assertFalse(result['same_product'], name)
            self.assertEqual(result['differs_in_runner'], [name])

    def test_what_a_build_reads_outside_the_product_folders_is_not(self):
        files, folders = same['read_by_builds'](self.verdict()['first'])
        for name in ('docs/developer/connect-orchestration-contract-audit.json',
                     'docs/developer/connect-orchestration-state-machine-plan.json',
                     'docs/developer/orchestration-readiness/design-reviews.json'):
            self.assertIn(name, files)
        self.assertIn('docs/decisions', folders)
        for name in ('docs/developer/connect-orchestration-state-machine-plan.json', 'docs/decisions/new-decision.md',
                     'docs/developer/orchestration-readiness/design-reviews.json', 'skills/connect/SKILL.md'):
            result = self.verdict('docs/releases/v0.1.1.md', name)
            self.assertFalse(result['same_product'], name)
            self.assertEqual(result['differs_in_what_the_product_reads'], [name])

    def test_a_folder_nobody_named_is_not(self):
        self.assertFalse(self.verdict('spikes/new/file.md')['same_product'])


if __name__ == '__main__':
    unittest.main()
