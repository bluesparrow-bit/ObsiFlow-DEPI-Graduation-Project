"""Contract tests for the provisioned Prometheus alert rules.

Prometheus rule files cannot interpolate environment variables, so the DAG
selector in each expression is hard-coded.  These tests fail CI when the rule
file drifts from ``OBSIFLOW_PIPELINE_DAG_ID``: a stale selector would make the
alerts silently never fire.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from config.settings import get_settings

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RULES_PATH = PROJECT_ROOT / "monitoring" / "alert_rules.yml"

pytestmark = pytest.mark.unit

EXPECTED_ALERTS = {
    "PipelineRunFailed",
    "PipelineStale",
    "PipelineNeverReported",
    "HighRejectionRate",
}


def _rules_by_name() -> dict[str, dict[str, object]]:
    document = yaml.safe_load(RULES_PATH.read_text(encoding="utf-8"))
    rules = [rule for group in document["groups"] for rule in group["rules"]]
    return {str(rule["alert"]): rule for rule in rules}


@pytest.mark.unit
def test_alert_file_defines_the_four_required_alerts() -> None:
    assert set(_rules_by_name()) == EXPECTED_ALERTS


@pytest.mark.unit
def test_every_alert_is_scoped_to_the_configured_dag() -> None:
    dag_id = get_settings().pipeline_dag_id

    for name, rule in _rules_by_name().items():
        selectors = set(re.findall(r'dag_id="([^"]+)"', str(rule["expr"])))
        assert selectors == {dag_id}, f"{name} must select dag_id={dag_id!r}, got {selectors}"
