"""Unit tests for the Prometheus exporter in ``monitoring/metrics.py``.

No PostgreSQL or network access is needed: the snapshot query, the HTTP server
and signal registration are all replaced with fakes.
"""

from __future__ import annotations

import signal
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from prometheus_client.parser import text_string_to_metric_families

from monitoring import metrics

pytestmark = pytest.mark.unit

DAG = "obsiflow_dag"


def _value(name: str, **labels: str) -> float | None:
    return metrics.REGISTRY.get_sample_value(name, labels)


def _snapshot(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "dag_id": DAG,
        "success_runs": 5,
        "failed_runs": 2,
        "running_runs": 1,
        "extracted_total": 1000,
        "loaded_total": 900,
        "rejected_total": 100,
        "last_success_at": datetime(2026, 1, 1, tzinfo=UTC),
        "last_reported_at": datetime(2026, 1, 2, tzinfo=UTC),
        "latest_status": "failed",
        "latest_rejection_rate": 0.1,
        "latest_duration_seconds": 12.5,
        "latest_failures_by_rule": {"null": 3},
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_epoch_handles_none_and_datetime() -> None:
    moment = datetime(2026, 1, 1, tzinfo=UTC)
    assert metrics._epoch(None) == 0.0
    assert metrics._epoch(moment) == moment.timestamp()


@pytest.mark.unit
def test_as_dict_converts_values_and_handles_missing() -> None:
    assert metrics._as_dict({"x": {"null": "3", 4: 5}}, "x") == {"null": 3, "4": 5}
    assert metrics._as_dict({"x": None}, "x") == {}
    assert metrics._as_dict({}, "x") == {}


@pytest.mark.unit
def test_publish_snapshot_sets_gauges() -> None:
    metrics._publish_snapshot(_snapshot())

    assert _value("pipeline_runs_total", dag_id=DAG, status="success") == 5
    assert _value("pipeline_runs_total", dag_id=DAG, status="failed") == 2
    assert _value("pipeline_runs_in_flight", dag_id=DAG) == 1
    assert _value("pipeline_records_processed_total", dag_id=DAG) == 1000
    assert _value("pipeline_records_loaded_total", dag_id=DAG) == 900
    assert _value("pipeline_records_rejected_total", dag_id=DAG) == 100
    assert _value("pipeline_last_run_status", dag_id=DAG, status="failed") == 1
    assert _value("pipeline_last_run_status", dag_id=DAG, status="success") == 0
    assert _value("pipeline_rejection_rate", dag_id=DAG) == 0.1
    assert _value("pipeline_last_run_duration_seconds", dag_id=DAG) == 12.5
    assert _value("pipeline_dq_failures_total", dag_id=DAG, rule_family="null") == 3
    assert _value("pipeline_dq_failures_total", dag_id=DAG, rule_family="range") == 0


@pytest.mark.unit
def test_publish_snapshot_defaults_missing_values_to_zero() -> None:
    metrics._publish_snapshot({"dag_id": DAG})

    assert _value("pipeline_runs_total", dag_id=DAG, status="success") == 0
    assert _value("pipeline_last_success_timestamp_seconds", dag_id=DAG) == 0
    assert _value("pipeline_last_reported_timestamp_seconds", dag_id=DAG) == 0
    assert _value("pipeline_last_run_status", dag_id=DAG, status="running") == 0


@pytest.mark.unit
def test_refresh_metrics_from_db_success(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: [_snapshot()])

    assert metrics.refresh_metrics_from_db() is True
    assert _value("pipeline_db_up") == 1
    assert _value("pipeline_exporter_last_refresh_timestamp_seconds") > 0
    assert _value("pipeline_runs_total", dag_id=DAG, status="success") == 5


@pytest.mark.unit
def test_refresh_metrics_from_db_clears_stale_series(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: [_snapshot()])
    metrics.refresh_metrics_from_db()
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: [])

    assert metrics.refresh_metrics_from_db() is True
    assert _value("pipeline_runs_total", dag_id=DAG, status="success") is None


@pytest.mark.unit
def test_refresh_metrics_from_db_reports_db_down(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(settings: object = None) -> list[dict[str, object]]:
        raise RuntimeError("db unreachable")

    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", _boom)

    assert metrics.refresh_metrics_from_db() is False
    assert _value("pipeline_db_up") == 0


@pytest.mark.unit
@pytest.mark.parametrize(
    "snapshots",
    [
        None,
        [{"success_runs": 1}],
        [_snapshot(last_success_at="2026-01-01T00:00:00Z")],
        [_snapshot(latest_failures_by_rule={"null": None})],
    ],
    ids=["none", "missing-dag-id", "naive-string-timestamp", "none-failure-count"],
)
def test_refresh_metrics_from_db_survives_malformed_snapshots(
    monkeypatch: pytest.MonkeyPatch, snapshots: object
) -> None:
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: snapshots)

    # The query succeeded, so the database is reachable; only the projection failed.
    assert metrics.refresh_metrics_from_db() is False
    assert _value("pipeline_db_up") == 1


@pytest.mark.unit
def test_refresh_metrics_from_db_publishes_healthy_snapshots_before_failing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    snapshots = [_snapshot(), {"success_runs": 1}]
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: snapshots)

    assert metrics.refresh_metrics_from_db() is False
    assert _value("pipeline_db_up") == 1
    assert _value("pipeline_runs_total", dag_id=DAG, status="success") == 5


@pytest.mark.unit
def test_emit_run_metrics_delegates_to_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def _fake_refresh(settings: object = None) -> bool:
        seen["settings"] = settings
        return True

    monkeypatch.setattr(metrics, "refresh_metrics_from_db", _fake_refresh)
    sentinel = object()

    assert metrics.emit_run_metrics("run-1", settings=sentinel) is True
    assert seen["settings"] is sentinel
    assert metrics.emit_run_metrics() is True


@pytest.mark.unit
def test_render_metrics_returns_prometheus_text(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: [_snapshot()])
    metrics.refresh_metrics_from_db()

    text = metrics.render_metrics()

    assert "pipeline_runs_total" in text
    assert "pipeline_db_up 1.0" in text


@pytest.mark.unit
def test_every_exported_series_is_a_gauge(monkeypatch: pytest.MonkeyPatch) -> None:
    """Guard the contract: despite the ``_total`` suffix, nothing is a Counter."""

    monkeypatch.setattr(metrics, "fetch_metrics_snapshots", lambda settings=None: [_snapshot()])
    assert metrics.refresh_metrics_from_db() is True

    families = {
        family.name: family.type
        for family in text_string_to_metric_families(metrics.render_metrics())
        if family.name.startswith("pipeline_")
    }

    assert len(families) == 13
    assert set(families.values()) == {"gauge"}


@pytest.mark.unit
def test_main_runs_until_signal(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = SimpleNamespace(
        log_level="info",
        metrics_port=9101,
        metrics_refresh_interval_seconds=0.01,
    )
    handlers: dict[int, object] = {}
    started: dict[str, object] = {}
    refreshes: list[object] = []

    def _refresh(received: object) -> bool:
        refreshes.append(received)
        handlers[signal.SIGTERM](signal.SIGTERM, None)
        return True

    monkeypatch.setattr(metrics, "get_settings", lambda: settings)
    monkeypatch.setattr(
        metrics,
        "start_http_server",
        lambda port, registry: started.update(port=port, registry=registry),
    )
    monkeypatch.setattr(
        metrics.signal, "signal", lambda sig, handler: handlers.update({sig: handler})
    )
    monkeypatch.setattr(metrics, "refresh_metrics_from_db", _refresh)

    metrics.main()

    assert started == {"port": 9101, "registry": metrics.REGISTRY}
    assert refreshes == [settings]
    assert signal.SIGINT in handlers
