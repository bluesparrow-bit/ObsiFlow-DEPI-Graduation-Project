"""Wiring tests for the pipeline's best-effort telemetry refresh.

The pipeline must never fail a run because telemetry is unavailable, but when
the exporter is installed it must call the public DB-backed refresh entry point
in ``monitoring.metrics``.
"""

from __future__ import annotations

import sys
from typing import cast

import pytest

from config.settings import Settings
from etl import pipeline
from monitoring import metrics

pytestmark = pytest.mark.unit


@pytest.mark.unit
def test_refresh_metrics_best_effort_calls_exporter(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}
    sentinel = cast(Settings, object())

    def _fake_refresh(settings: Settings | None = None) -> bool:
        seen["settings"] = settings
        return True

    monkeypatch.setattr(metrics, "refresh_metrics_from_db", _fake_refresh)

    pipeline._refresh_metrics_best_effort(sentinel)

    assert seen == {"settings": sentinel}


@pytest.mark.unit
def test_refresh_metrics_best_effort_tolerates_missing_exporter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "monitoring.metrics", None)

    pipeline._refresh_metrics_best_effort(Settings())
