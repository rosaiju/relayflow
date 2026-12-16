"""Write a RelayFlow items file selecting questions from the research harness's frozen subset.

    uv run python scripts/research_items.py --seed 20261209 \
        --count gpqa_diamond=12 --count livecodebench=4 ... --out NAME.json

Needs RELAYFLOW_RESEARCH_PYTHON / _CODE_DIR / _WORK_DIR (spec 12, 1.4) and
RELAYFLOW_BENCH_DATA_DIR. The file holds item ids and benchmark names only, never question
text (the research backend reads each question from the harness's own frozen file); it is
written to RELAYFLOW_BENCH_DATA_DIR, outside the repository.

Selection per benchmark: the subset's ids of that benchmark, sorted, then
random.Random(f"{seed}|{benchmark}").sample(ids, count). Prints the file's SHA-256 and the
chosen ids, so the selection can be recorded and reproduced.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import sys
from pathlib import Path

from relayflow.bench.data import ITEMS_FORMAT, resolve
from relayflow.bench.research import list_items
from relayflow.config import get_settings


def select(items: list[dict[str, str]], counts: dict[str, int], seed: int) -> list[dict[str, str]]:
    by_bench: dict[str, list[str]] = {}
    for it in items:
        by_bench.setdefault(it["benchmark"], []).append(it["item_id"])
    chosen: list[dict[str, str]] = []
    for bench, n in counts.items():
        ids = sorted(by_bench.get(bench, []))
        if n > len(ids):
            raise SystemExit(f"{bench}: {n} requested, {len(ids)} available")
        for item_id in random.Random(f"{seed}|{bench}").sample(ids, n):
            chosen.append({"item_id": item_id, "benchmark": bench})
    return chosen


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--seed", type=int, required=True)
    ap.add_argument("--count", action="append", required=True, help="BENCHMARK=N")
    ap.add_argument("--out", required=True, help="file name inside RELAYFLOW_BENCH_DATA_DIR")
    args = ap.parse_args(argv)
    counts = {}
    for c in args.count:
        bench, _, n = c.partition("=")
        counts[bench] = int(n)
    if not get_settings().bench_data_dir:
        raise SystemExit("RELAYFLOW_BENCH_DATA_DIR is not set")
    path: Path = resolve(args.out)
    if path.exists():
        raise SystemExit(f"{path} exists; refusing to overwrite a recorded selection")
    chosen = select(list_items(), counts, args.seed)
    doc = {
        "format": ITEMS_FORMAT,
        "selection": {
            "seed": args.seed,
            "counts": counts,
            "rule": "sorted ids per benchmark, "
            "random.Random(f'{seed}|{benchmark}').sample(ids, count)",
        },
        "items": chosen,
    }
    raw = (json.dumps(doc, indent=1) + "\n").encode()
    path.write_bytes(raw)
    print(
        json.dumps(
            {
                "file": path.name,
                "sha256": hashlib.sha256(raw).hexdigest(),
                "n": len(chosen),
                "item_ids": [c["item_id"] for c in chosen],
            },
            indent=1,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
