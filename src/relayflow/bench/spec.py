"""Benchmark spec -> workflow definition -> run.

A benchmark spec (JSON) names the items file, the models (each pinned to a resource such
as "gpu0"), the backend that serves them, the scorer, and the retry policy. Submitting it
registers a workflow `bench-<name>` v1 with one `bench.generate` task per (model, item)
and one `bench.score` task that depends on all of them, then starts one run with the
idempotency key `bench:<name>`. Resubmitting the same spec returns the same run.
"""

from __future__ import annotations

import hashlib
import json
import random
import re
from pathlib import Path
from typing import Any

from sqlalchemy import Engine

from relayflow.bench import data
from relayflow.definitions import MAX_TASKS, MAX_TIMEOUT_SECONDS, RESOURCE_RE
from relayflow.engine import SubmitResult, register_workflow, submit_run
from relayflow.engine.errors import ValidationFailed
from relayflow.tasks.registry import PermanentTaskError

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,57}$")
MODEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
SHA_RE = re.compile(r"^[0-9a-f]{64}$")
FAULT_KINDS = ("oom", "hang", "error")
GENERATE, SCORE = "bench.generate", "bench.score"

GENERATION_DEFAULTS: dict[str, Any] = {
    "max_attempts": 3,
    "timeout_seconds": 3600,
    "backoff_base_seconds": 10.0,
    "backoff_max_seconds": 300.0,
    "seed": 20260929,
}
SCORER_DEFAULTS: dict[str, Any] = {
    "resource": "scoring",
    "timeout_seconds": 3600,
    "max_attempts": 3,
    "options": {},
}


def _file_ref(raw: Any, where: str, errors: list[str]) -> dict[str, Any]:
    if not isinstance(raw, dict):
        errors.append(f"{where} must be an object with 'file' and 'sha256'")
        return {}
    ref = {"file": raw.get("file"), "sha256": raw.get("sha256")}
    if not isinstance(ref["file"], str) or Path(ref["file"]).name != ref["file"]:
        errors.append(f"{where}.file must be a plain file name")
    if not isinstance(ref["sha256"], str) or not SHA_RE.match(ref["sha256"]):
        errors.append(f"{where}.sha256 must be 64 lowercase hex characters")
    if "limit" in raw:
        limit = raw["limit"]
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
            errors.append(f"{where}.limit must be a positive integer")
        ref["limit"] = limit
    return ref


def validate_spec(spec: Any, *, allow_fault_injection: bool = False) -> dict[str, Any]:
    """Normalize a benchmark spec or raise ValidationFailed listing every problem."""
    if not isinstance(spec, dict):
        raise ValidationFailed(["benchmark spec must be a JSON object"])
    errors: list[str] = []
    allowed = {"name", "items", "models", "backend", "scorer", "generation", "faults"}
    unknown = sorted(set(spec) - allowed)
    if unknown:
        errors.append(f"unknown fields {unknown}")
    name = spec.get("name")
    if not isinstance(name, str) or not NAME_RE.match(name):
        errors.append(f"name must match {NAME_RE.pattern}")

    items = _file_ref(spec.get("items"), "items", errors)

    models: list[dict[str, Any]] = []
    raw_models = spec.get("models")
    if not isinstance(raw_models, list) or not raw_models:
        errors.append("models must be a non-empty list")
        raw_models = []
    for i, m in enumerate(raw_models):
        if not isinstance(m, dict):
            errors.append(f"models[{i}] must be an object")
            continue
        key, resource = m.get("key"), m.get("resource")
        if not isinstance(key, str) or not MODEL_RE.match(key):
            errors.append(f"models[{i}].key must match {MODEL_RE.pattern}")
        if not isinstance(resource, str) or not RESOURCE_RE.match(resource):
            errors.append(f"models[{i}].resource must match {RESOURCE_RE.pattern}")
        options = m.get("options", {})
        if not isinstance(options, dict):
            errors.append(f"models[{i}].options must be an object")
        extra = sorted(set(m) - {"key", "resource", "options"})
        if extra:
            errors.append(f"models[{i}]: unknown fields {extra}")
        models.append({"key": key, "resource": resource, "options": options})
    keys = [m["key"] for m in models]
    if len(set(keys)) != len(keys):
        errors.append("model keys must be unique")

    backend = spec.get("backend")
    if not isinstance(backend, dict) or not isinstance(backend.get("name"), str):
        errors.append("backend must be an object with a 'name'")
        backend = {"name": "", "options": {}}
    backend = {"name": backend["name"], "options": backend.get("options", {})}
    if not isinstance(backend["options"], dict):
        errors.append("backend.options must be an object")

    scorer_raw = spec.get("scorer")
    if not isinstance(scorer_raw, dict) or not isinstance(scorer_raw.get("name"), str):
        errors.append("scorer must be an object with a 'name'")
        scorer_raw = {"name": ""}
    scorer = {**SCORER_DEFAULTS, **scorer_raw}
    if not isinstance(scorer["resource"], str) or not RESOURCE_RE.match(scorer["resource"]):
        errors.append(f"scorer.resource must match {RESOURCE_RE.pattern}")
    if scorer["resource"] in {m["resource"] for m in models}:
        errors.append("scorer.resource must differ from every model resource")
    extra = sorted(set(scorer) - {"name", "resource", "timeout_seconds", "max_attempts", "options"})
    if extra:
        errors.append(f"scorer: unknown fields {extra}")

    generation = {**GENERATION_DEFAULTS, **(spec.get("generation") or {})}
    extra = sorted(set(generation) - set(GENERATION_DEFAULTS))
    if extra:
        errors.append(f"generation: unknown fields {extra}")
    for policy in (generation, scorer):
        t = policy["timeout_seconds"]
        if not isinstance(t, (int, float)) or not 1 <= t <= MAX_TIMEOUT_SECONDS:
            errors.append(f"timeout_seconds must be 1..{MAX_TIMEOUT_SECONDS}")
        a = policy["max_attempts"]
        if not isinstance(a, int) or isinstance(a, bool) or not 1 <= a <= 10:
            errors.append("max_attempts must be an integer 1..10")

    faults = spec.get("faults") or {}
    if faults:
        if not allow_fault_injection:
            errors.append(
                "faults is fault injection and is disabled "
                "(set RELAYFLOW_ENABLE_FAULT_INJECTION=1 for local tests)"
            )
        elif not isinstance(faults, dict) or set(faults) - set(FAULT_KINDS):
            errors.append(f"faults may only contain {list(FAULT_KINDS)}")
        else:
            for kind, by_item in faults.items():
                ok = isinstance(by_item, dict) and all(
                    isinstance(v, list) and all(isinstance(n, int) and n >= 1 for n in v)
                    for v in by_item.values()
                )
                if not ok:
                    errors.append(f"faults.{kind} must map item ids to attempt numbers")

    if errors:
        raise ValidationFailed(errors)
    return {
        "name": name,
        "items": items,
        "models": models,
        "backend": backend,
        "scorer": scorer,
        "generation": generation,
        "faults": faults,
    }


def item_order(name: str, model: str, item_ids: list[str]) -> list[str]:
    """Deterministic per-model shuffle (as the research runner does), so an interrupted run
    has not finished one benchmark before starting the next."""
    order = sorted(item_ids)
    random.Random(f"{name}|{model}").shuffle(order)
    return order


def generation_key(model_index: int, position: int) -> str:
    return f"g{model_index:02d}_{position:05d}"


def build_definition(bench: dict[str, Any], item_ids: list[str]) -> dict[str, Any]:
    """The workflow definition for a validated spec and its item ids."""
    n = len(bench["models"]) * len(item_ids) + 1
    if n > MAX_TASKS:
        raise ValidationFailed([f"{n} tasks exceed the limit of {MAX_TASKS}"])
    if len(bench["models"]) > 99:
        raise ValidationFailed(["at most 99 models"])
    gen = bench["generation"]
    tasks: list[dict[str, Any]] = []
    for mi, model in enumerate(bench["models"]):
        for pos, item_id in enumerate(item_order(bench["name"], model["key"], item_ids)):
            tasks.append(
                {
                    "key": generation_key(mi, pos),
                    "type": GENERATE,
                    "resource": model["resource"],
                    "group": model["key"],
                    "max_attempts": gen["max_attempts"],
                    "timeout_seconds": gen["timeout_seconds"],
                    "backoff_base_seconds": gen["backoff_base_seconds"],
                    "backoff_max_seconds": gen["backoff_max_seconds"],
                    "params": {"model": model["key"], "item_id": item_id},
                }
            )
    scorer = bench["scorer"]
    tasks.append(
        {
            "key": "score",
            "type": SCORE,
            "resource": scorer["resource"],
            "depends_on": [t["key"] for t in tasks],
            "max_attempts": scorer["max_attempts"],
            "timeout_seconds": scorer["timeout_seconds"],
            "backoff_base_seconds": 5.0,
            "backoff_max_seconds": 60.0,
        }
    )
    return {
        "name": f"bench-{bench['name']}",
        "version": 1,
        "description": (
            f"Benchmark {bench['name']}: {len(bench['models'])} model(s) x "
            f"{len(item_ids)} item(s), then scoring"
        ),
        "tasks": tasks,
    }


def selected_item_ids(bench: dict[str, Any], base: Path | None = None) -> list[str]:
    try:
        items = data.load_items(bench["items"], base)
    except PermanentTaskError as exc:
        raise ValidationFailed([str(exc)]) from None
    ids = sorted(items)
    limit = bench["items"].get("limit")
    return ids[:limit] if limit else ids


def list_question_sets(spec_dir: Path) -> list[str]:
    """Names of the benchmark specs (`<question_set>.json`) in a spec directory."""
    if not spec_dir.is_dir():
        return []
    return sorted(p.stem for p in spec_dir.glob("*.json") if NAME_RE.match(p.stem))


def spec_for_models(spec_dir: Path, question_set: str, models: list[str] | None) -> dict[str, Any]:
    """The spec `<spec_dir>/<question_set>.json`, narrowed to `models` (spec 12, Starting).

    `models` empty or None means every model in the spec. A strict subset keeps the spec's
    model order and gets its own name, `<name>-<8 hex of sha256 of the model keys>`, so
    each choice of models is its own run with its own idempotency key; the same choice
    again returns the same run.
    """
    available = list_question_sets(spec_dir)
    if not NAME_RE.match(question_set) or question_set not in available:
        raise ValidationFailed(
            [f"unknown question set {question_set!r}; available: {available or 'none'}"]
        )

    spec = json.loads((spec_dir / f"{question_set}.json").read_text(encoding="utf-8"))
    if not isinstance(spec, dict) or not isinstance(spec.get("models"), list):
        raise ValidationFailed([f"spec {question_set}.json has no models list"])
    keys = [m.get("key") for m in spec["models"] if isinstance(m, dict)]
    wanted = list(models or [])
    unknown = sorted(set(wanted) - set(keys))
    if unknown:
        raise ValidationFailed([f"models {unknown} are not in {question_set}; available: {keys}"])
    if len(set(wanted)) != len(wanted):
        raise ValidationFailed(["models must not repeat"])
    if not wanted or set(wanted) == set(keys):
        return spec
    chosen = [k for k in keys if k in wanted]
    digest = hashlib.sha256(",".join(chosen).encode()).hexdigest()[:8]
    name = f"{str(spec.get('name', ''))[:49]}-{digest}"
    return spec | {"name": name, "models": [m for m in spec["models"] if m.get("key") in wanted]}


def submit_benchmark(
    engine: Engine,
    spec: Any,
    *,
    allow_fault_injection: bool = False,
    data_base: Path | None = None,
) -> SubmitResult:
    """Validate, register `bench-<name>` v1, and start (or return) its single run."""
    bench = validate_spec(spec, allow_fault_injection=allow_fault_injection)
    item_ids = selected_item_ids(bench, data_base)
    register_workflow(engine, build_definition(bench, item_ids))
    return submit_run(
        engine,
        workflow_name=f"bench-{bench['name']}",
        workflow_version=1,
        input={"benchmark": bench},
        idempotency_key=f"bench:{bench['name']}",
        allow_fault_injection=allow_fault_injection,
    )
