#!/usr/bin/env python3
"""Run exactly one original, local recovery workload without matrix qualification."""
import argparse
import os
from pathlib import Path

from lib.transport_matrix_coordinator import FOCUSED_RECOVERY_CELLS, run


ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cell", action="append", choices=sorted(FOCUSED_RECOVERY_CELLS), required=True)
    parser.add_argument("--output", type=Path, required=True, help="New private output under .local")
    parser.add_argument("--mac-local-scratch-parent", type=Path,
                        help="Private fast runtime volume for a Mac local native QUIC cell")
    args = parser.parse_args()
    if len(args.cell) != 1:
        parser.error("Supply exactly one focused recovery cell")
    if args.mac_local_scratch_parent and not args.cell[0].startswith("G6-058/macos-arm64/local/native-quic/"):
        parser.error("Alternate scratch belongs to a Mac local native QUIC cell")
    if os.environ.get("GITHUB_ACTIONS") or os.environ.get("CI"):
        parser.error("Use the owner's local ARM resources")
    return run(ROOT, args, focused_cell=args.cell[0])


if __name__ == "__main__":
    raise SystemExit(main())
