"""The commit guard blocks benchmark data and lets ordinary files and the synthetic fixtures through."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from check_no_benchmark_data import check_file  # noqa: E402


@pytest.mark.parametrize(
    ("path", "content", "reason"),
    [
        ("manifest/items/answer_key_final.json", b"{}", "answer key"),
        ("results/attempts_qwen.jsonl", b"", "raw attempts"),
        ("local/runs/stage2/scored.jsonl", b"", "scored"),
        ("items/stage2_rendered.json", b"{}", "rendered prompts"),
        ("bench-data/whatever.txt", b"x", "data directory"),
        ("dump.parquet", b"x", "bulk data"),
        ("notes.txt", b"see mmlu_pro/1234 for the hard one", "item id"),
        ("README.md", b"| math500/test/algebra/1.json | 1 |", "item id"),
        ("out.json", json.dumps({"final_text": "x" * 400}).encode(), "model output"),
        ("my_items.json", b'{"format": "relayflow-bench-items/1", "items": []}', "items/key"),
        (
            "benchmarks/fake/leak.json",
            json.dumps(
                {"format": "relayflow-bench-key/1", "answers": {"gpqa_x": "B", "fake/1": "2"}}
            ).encode(),
            "non-synthetic",
        ),
        ("big.txt", b"x" * (2 * 1024 * 1024 + 1), "larger than"),
    ],
    ids=lambda v: v if isinstance(v, str) and len(v) < 60 else "content",
)
def test_blocks_benchmark_data(path: str, content: bytes, reason: str) -> None:
    problems = check_file(path, content)
    assert any(reason in p for p in problems), problems


@pytest.mark.parametrize(
    ("path", "content"),
    [
        ("src/relayflow/bench/tasks.py", b'raw.get("final_text")  # field name in code'),
        ("README.md", b"Stage 2 used MMLU-Pro, MATH-500, BBEH, IFEval and student questions."),
        ("bench-results/2026-10-01.json", b'{"throughput": 120.5}'),
    ],
)
def test_allows_ordinary_files(path: str, content: bytes) -> None:
    assert check_file(path, content) == []


def test_synthetic_fixtures_pass() -> None:
    for f in sorted((ROOT / "benchmarks" / "fake").glob("*.json")):
        assert check_file(f"benchmarks/fake/{f.name}", f.read_bytes()) == [], f.name


def test_repository_head_is_clean() -> None:
    """The committed tree itself passes (CI runs this on every push)."""
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "check_no_benchmark_data.py"), "--tree", "HEAD"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
