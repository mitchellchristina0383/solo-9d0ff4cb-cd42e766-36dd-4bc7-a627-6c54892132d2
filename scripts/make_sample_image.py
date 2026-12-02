#!/usr/bin/env python3
"""Generate the deterministic built-in sample disk image.

The file uses the exact same block pattern as ``app.blocks.block_pattern``
so the shipped image and the in-memory sample are interchangeable.

Usage:
    python scripts/make_sample_image.py [output_path] [block_count]
"""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.blocks import BLOCK_SIZE, block_pattern  # noqa: E402


def main() -> int:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "sample-images" / "sample-disk.img"
    block_count = int(sys.argv[2]) if len(sys.argv) > 2 else 32
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("wb") as fh:
        for index in range(block_count):
            fh.write(block_pattern(index, BLOCK_SIZE))
    print(f"wrote {out} ({block_count} blocks x {BLOCK_SIZE} B = {out.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
