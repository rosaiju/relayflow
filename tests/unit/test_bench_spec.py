"""Benchmark spec validation, definition building, and the fake model's determinism."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from relayflow.bench.fake_model import fake_answer
from relayflow.bench.spec import build_definition, item_order, validate_spec
from relayflow.definitions import find_cycle, validate_definition
from relayflow.engine.errors import ValidationFailed

ROOT = Path(__file__).resolve().parents[2]
SPEC: dict[str, Any] = json.loads((ROOT / "benchmarks/fake/fake-10.json").read_text("utf-8"))
ITEMS = [f"fake/{i:03d}" for i in range(1, 11)]


def errors_of(spec: Any, **kw: Any) -> list[str]:
    with pytest.raises(ValidationFailed) as exc:
        validate_spec(spec, **kw)
    return exc.value.errors


def test_fixture_spec_is_valid_and_normalized() -> None:
    bench = validate_spec(SPEC)
    assert bench["generation"]["seed"] == 20260929  # default filled in
    assert bench["scorer"]["resource"] == "scoring"
    assert bench["faults"] == {}


def test_definition_has_one_step_per_model_item_and_a_final_score() -> None:
    bench = validate_spec(SPEC)
    definition = build_definition(bench, ITEMS)
    wf = validate_definition(definition)  # passes the engine's own validation
    gen = [t for t in wf.tasks if t.type == "bench.generate"]
    assert len(gen) == 2 * 10
    pairs = {(t.params["model"], t.params["item_id"]) for t in gen}
    assert len(pairs) == 20
    assert {t.group for t in gen} == {"fake-small", "fake-large"}
    assert {t.resource for t in gen} == {"gpu0"}
    score = wf.task("score")
    assert score.type == "bench.score" and score.resource == "scoring"
    assert set(score.depends_on) == {t.key for t in gen}
    # keys sort model-major, in each model's shuffled item order
    small = sorted((t for t in gen if t.group == "fake-small"), key=lambda t: t.key)
    assert [t.params["item_id"] for t in small] == item_order("fake-10", "fake-small", ITEMS)


def test_item_order_is_deterministic_and_differs_per_model() -> None:
    a = item_order("fake-10", "fake-small", ITEMS)
    assert a == item_order("fake-10", "fake-small", list(reversed(ITEMS)))
    assert sorted(a) == ITEMS
    assert a != item_order("fake-10", "fake-large", ITEMS)


def test_rejects_bad_specs() -> None:
    bad = copy.deepcopy(SPEC)
    bad["name"] = "Bad Name"
    bad["models"].append(dict(bad["models"][0]))  # duplicate key
    bad["models"][0]["resource"] = "GPU 0"
    bad["items"]["sha256"] = "abc"
    bad["generation"]["timeout_seconds"] = 999_999
    bad["unexpected"] = 1
    errs = errors_of(bad)
    for fragment in (
        "name must match",
        "model keys must be unique",
        "resource must match",
        "sha256",
        "timeout_seconds",
        "unknown fields ['unexpected']",
    ):
        assert any(fragment in e for e in errs), (fragment, errs)


def test_scorer_resource_must_differ_from_model_resources() -> None:
    bad = copy.deepcopy(SPEC)
    bad["scorer"]["resource"] = "gpu0"
    assert any("scorer.resource must differ" in e for e in errors_of(bad))


def test_faults_need_fault_injection() -> None:
    faulty = copy.deepcopy(SPEC) | {"faults": {"oom": {"fake/001": [1]}}}
    assert any("fault injection" in e for e in errors_of(faulty))
    assert validate_spec(faulty, allow_fault_injection=True)["faults"]["oom"] == {"fake/001": [1]}
    wrong = copy.deepcopy(SPEC) | {"faults": {"explode": {}}}
    assert any("faults may only" in e for e in errors_of(wrong, allow_fault_injection=True))


def test_task_limit_is_enforced() -> None:
    bench = validate_spec(SPEC)
    with pytest.raises(ValidationFailed):
        build_definition(bench, [f"fake/{i}" for i in range(2500)])  # 5001 tasks


def test_fake_answers_are_deterministic() -> None:
    prompt = "What is 12 + 30?"
    one = fake_answer("m", 70, "fake/001", prompt, 7)
    assert one == fake_answer("m", 70, "fake/001", prompt, 7)
    assert one != fake_answer("m", 70, "fake/001", prompt, 8)
    assert fake_answer("m", 100, "fake/001", prompt, 7)["final_text"] == "ANSWER: 42"


def test_cycle_detection_handles_long_chains() -> None:
    chain = {f"t{i}": ((f"t{i + 1}",) if i < 4999 else ()) for i in range(5000)}
    assert find_cycle(chain) is None  # no RecursionError
    chain["t4999"] = ("t0",)
    cycle = find_cycle(chain)
    assert cycle is not None and cycle[0] == cycle[-1] and len(cycle) == 5001


# --- spec_for_models: what POST /api/bench/runs (and the MCP start_run tool) submits ---

FAKE_DIR = ROOT / "benchmarks" / "fake"


def test_question_sets_are_the_spec_files() -> None:
    from relayflow.bench.spec import list_question_sets

    assert list_question_sets(FAKE_DIR) == ["fake-10", "fake-10-crash"]
    assert list_question_sets(FAKE_DIR / "missing") == []


def test_spec_for_all_models_is_the_spec_unchanged() -> None:
    from relayflow.bench.spec import spec_for_models

    assert spec_for_models(FAKE_DIR, "fake-10", None) == SPEC
    assert spec_for_models(FAKE_DIR, "fake-10", []) == SPEC
    assert spec_for_models(FAKE_DIR, "fake-10", ["fake-large", "fake-small"]) == SPEC


def test_spec_for_a_subset_gets_its_own_stable_name() -> None:
    from relayflow.bench.spec import NAME_RE, spec_for_models

    one = spec_for_models(FAKE_DIR, "fake-10", ["fake-large"])
    assert [m["key"] for m in one["models"]] == ["fake-large"]
    assert one["name"].startswith("fake-10-") and NAME_RE.match(one["name"])
    assert spec_for_models(FAKE_DIR, "fake-10", ["fake-large"])["name"] == one["name"]
    assert spec_for_models(FAKE_DIR, "fake-10", ["fake-small"])["name"] != one["name"]
    validate_spec(one)  # still a valid spec


@pytest.mark.parametrize(
    ("question_set", "models", "message"),
    [
        ("nope", None, "unknown question set 'nope'"),
        ("../fake-10", None, "unknown question set"),
        ("fake-10", ["gpt-x"], "models ['gpt-x'] are not in fake-10"),
        ("fake-10", ["fake-small", "fake-small"], "must not repeat"),
    ],
)
def test_spec_for_models_rejects(question_set: str, models: list[str] | None, message: str) -> None:
    from relayflow.bench.spec import spec_for_models

    with pytest.raises(ValidationFailed) as exc:
        spec_for_models(FAKE_DIR, question_set, models)
    assert message in exc.value.errors[0]
