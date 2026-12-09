"""Refuse to commit benchmark questions, answer keys or model answers.

RelayFlow is a public repository. Benchmark runs store questions (prompts), answer keys and
raw model outputs only in PostgreSQL and in the operator's data directory
(RELAYFLOW_BENCH_DATA_DIR). This check blocks them from git.

    python scripts/check_no_benchmark_data.py --staged      # pre-commit hook
    python scripts/check_no_benchmark_data.py --tree HEAD   # pre-push hook / CI
    python scripts/check_no_benchmark_data.py FILE...       # explicit files (tests)

Exit status 1 and one line per problem when anything is found.

Allowed: the synthetic fixtures in benchmarks/fake/ (every item id must start with "fake/").
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Iterable
from pathlib import Path, PurePosixPath

MAX_BYTES = 2 * 1024 * 1024
FAKE_DIR = "benchmarks/fake/"
SELF = {"scripts/check_no_benchmark_data.py", "tests/unit/test_no_benchmark_data.py"}

# Paths that only ever hold benchmark data or run output.
DENY_PATHS = [
    (re.compile(r"(^|/)answer_key[^/]*$", re.I), "answer key file"),
    (re.compile(r"(^|/)[^/]*attempts_[^/]*\.jsonl?$", re.I), "raw attempts file"),
    (re.compile(r"(^|/)scored[^/]*\.jsonl?$", re.I), "scored results file"),
    (re.compile(r"(^|/)[^/]*rendered[^/]*\.json$", re.I), "rendered prompts file"),
    (
        re.compile(r"(^|/)(bench-data|local/runs|manifest/items|manifest/evaluation-sources)/"),
        "benchmark data directory",
    ),
    (re.compile(r"\.(jsonl|parquet|arrow|feather|sqlite3?|db|dump)$", re.I), "bulk data file"),
]

# Item ids of the benchmarks used in the research project (and common others).
REAL_ITEM_ID = re.compile(
    r"\b(mmlu_pro|mmlu|math500|math_500|bbeh(?:_mini)?|ifeval|gpqa(?:_diamond)?|hle|simpleqa|"
    r"cruxeval|livecodebench|humaneval|mbpp|aime|student)/[A-Za-z0-9_.:-]+"
)
# A long model answer, as stored in raw results.
RAW_OUTPUT = re.compile(r'"(reasoning_text|final_text|completion|response)"\s*:\s*"[^"]{300,}')
ITEMS_FORMATS = ("relayflow-bench-items/1", "relayflow-bench-key/1")
CODE_SUFFIXES = {".py", ".ts", ".tsx", ".js", ".mjs", ".md", ".toml", ".yml", ".yaml", ".sh"}


def check_file(path: str, content: bytes) -> list[str]:
    problems: list[str] = []
    norm = path.replace("\\", "/")
    for pattern, what in DENY_PATHS:
        if pattern.search(norm):
            problems.append(f"{path}: {what}")
    if len(content) > MAX_BYTES:
        problems.append(f"{path}: larger than {MAX_BYTES} bytes (data dump?)")
    if norm in SELF:
        return problems
    text = content.decode("utf-8", errors="replace")
    m = REAL_ITEM_ID.search(text)
    if m:
        problems.append(f"{path}: contains a benchmark item id ({m.group(0)[:40]})")
    if RAW_OUTPUT.search(text):
        problems.append(f"{path}: contains a long model output field")
    suffix = PurePosixPath(norm).suffix.lower()
    if any(f in text for f in ITEMS_FORMATS) and suffix not in CODE_SUFFIXES:
        if not norm.startswith(FAKE_DIR):
            problems.append(f"{path}: benchmark items/key file outside {FAKE_DIR}")
        else:
            problems.extend(_check_fake(path, text))
    return problems


def _check_fake(path: str, text: str) -> list[str]:
    try:
        doc = json.loads(text)
    except ValueError:
        return [f"{path}: unreadable fixture"]
    ids = [i.get("item_id", "") for i in doc.get("items", [])] + list(doc.get("answers", {}))
    bad = [i for i in ids if not str(i).startswith("fake/")]
    return [f"{path}: non-synthetic item ids {bad[:3]}"] if bad else []


def _git(*args: str) -> bytes:
    return subprocess.run(["git", *args], check=True, capture_output=True).stdout


def staged() -> Iterable[tuple[str, bytes]]:
    names = _git("diff", "--cached", "--name-only", "--diff-filter=ACMR", "-z").split(b"\0")
    for raw in names:
        if raw:
            name = raw.decode()
            yield name, _git("show", f":{name}")


def tree(ref: str) -> Iterable[tuple[str, bytes]]:
    for raw in _git("ls-tree", "-r", "--name-only", "-z", ref).split(b"\0"):
        if raw:
            name = raw.decode()
            yield name, _git("show", f"{ref}:{name}")


def main(argv: list[str]) -> int:
    if argv[:1] == ["--staged"]:
        files = list(staged())
    elif argv[:1] == ["--tree"] and len(argv) == 2:
        files = list(tree(argv[1]))
    else:
        files = [(p, Path(p).read_bytes()) for p in argv]
    problems = [p for name, content in files for p in check_file(name, content)]
    for p in problems:
        print(f"BLOCKED {p}", file=sys.stderr)
    if problems:
        print(
            "\nBenchmark questions, answer keys and model outputs must not enter git "
            "(RelayFlow is public). Keep them in RELAYFLOW_BENCH_DATA_DIR / PostgreSQL.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
