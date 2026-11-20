"""python -m relayflow.bench submit SPEC.json | status RUN_ID [--json]

Uses RELAYFLOW_DATABASE_URL and RELAYFLOW_BENCH_DATA_DIR (the items file must be present
on the submitting host, so the item ids can be read). Fault injection in a spec requires
RELAYFLOW_ENABLE_FAULT_INJECTION=1.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from uuid import UUID

from relayflow.bench.spec import submit_benchmark
from relayflow.bench.status import bench_status
from relayflow.config import get_settings
from relayflow.db import make_engine
from relayflow.engine.errors import ValidationFailed


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m relayflow.bench", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_submit = sub.add_parser("submit", help="start (or find) the run for a benchmark spec")
    p_submit.add_argument("spec", type=Path)
    p_status = sub.add_parser("status", help="progress per model")
    p_status.add_argument("run_id", type=UUID)
    p_status.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)

    settings = get_settings()
    engine = make_engine(settings.database_url, pool_size=2)
    try:
        if args.command == "submit":
            spec = json.loads(args.spec.read_text(encoding="utf-8"))
            try:
                result = submit_benchmark(
                    engine, spec, allow_fault_injection=settings.enable_fault_injection
                )
            except ValidationFailed as exc:
                print("invalid benchmark spec:", *exc.errors, sep="\n  ", file=sys.stderr)
                return 2
            print(json.dumps({"run_id": str(result.run_id), "created": result.created}))
            return 0
        status = bench_status(engine, args.run_id)
        if args.json:
            print(json.dumps(status, indent=1, default=str))
            return 0
        print(f"{status['benchmark']}  run {status['run_id']}  {status['status']}")
        for m in status["models"]:
            print(
                f"  {m['model']:<24} {m['resource']:<8} done {m['done']}/{m['total']}  "
                f"failed {m['failed']}  running {m['running']}  remaining {m['remaining']}  "
                f"stored {m['results_stored']}  scores {m['scores'] or '-'}"
            )
        for r in status["resources"]:
            worker = r["worker"]
            held = f"{worker['name']} ({worker['concurrency']} slots)" if worker else "no worker"
            load = r["last_model_loaded"]
            eta = r["eta_seconds"]
            print(
                f"  {r['resource']:<8} {held}  last loaded {load['model'] if load else '-'}  "
                f"running {len(r['running'])}  time left "
                f"{f'{eta:.0f} s' if eta is not None else 'unknown'} ({r['eta_basis']})"
            )
        step = status["score_step"]
        if step:
            print(f"  score step: {step['status']}")
        return 0
    finally:
        engine.dispose()


if __name__ == "__main__":
    sys.exit(main())
