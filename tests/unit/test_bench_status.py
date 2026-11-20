"""Time-left estimate of a benchmark resource (spec section 12, Progress)."""

from __future__ import annotations

import pytest

from relayflow.bench.status import estimate_seconds_left


def test_nothing_remaining_is_zero_even_without_measurements() -> None:
    assert estimate_seconds_left({"a": 0}, {"a": None}, None) == (
        0.0,
        "no generation steps remaining",
    )


def test_unknown_until_every_model_with_work_left_has_a_measurement() -> None:
    eta, reason = estimate_seconds_left({"a": 3, "b": 2, "c": 0}, {"a": 2.0, "b": None}, 1)
    assert eta is None
    assert reason == "no finished item yet for b"


def test_unknown_without_a_holding_worker() -> None:
    eta, reason = estimate_seconds_left({"a": 3}, {"a": 2.0}, None)
    assert eta is None and reason == "no healthy worker holds this resource"


def test_remaining_times_measured_mean_divided_by_slots() -> None:
    eta, reason = estimate_seconds_left({"a": 4, "b": 2}, {"a": 1.5, "b": 3.0}, 2)
    assert eta == pytest.approx((4 * 1.5 + 2 * 3.0) / 2)
    assert reason == "6 remaining x measured mean seconds per item / 2 slots"


def test_finished_models_do_not_need_a_measurement() -> None:
    eta, _ = estimate_seconds_left({"a": 0, "b": 1}, {"a": None, "b": 4.0}, 1)
    assert eta == pytest.approx(4.0)
