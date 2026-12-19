from datetime import date, timedelta

import pytest

pytest.importorskip("dagster")

from procurement.gold.control.coverage import SOURCES, check_coverage
from procurement.gold.period_v4 import YTD, period_end
from procurement.orchestration import v4_shadow as job


def test_manual_v4_guard_and_registration(monkeypatch):
    assert job.gold_v4_shadow_job.name=="gold_v4_shadow_job"
    config = {"silver_release": "a" * 64, "nso_release": "b" * 64}
    calls = []
    monkeypatch.setattr(job, "execute", lambda cfg: calls.append(cfg.silver_release) or "checked")
    result = job.gold_v4_shadow_job.execute_in_process(
        run_config={"ops": {"publish_v4_shadow": {"config": config}}}
    )
    assert result.success and calls == ["a" * 64]


def test_protect_live_settings(monkeypatch):
    ids = {"silver_release": "a" * 64, "nso_release": "b" * 64}
    with pytest.raises(ValueError, match="shadow namespaces"):
        job.execute(job.ShadowConfig(**ids, gold_namespace="gold_spark"))
    monkeypatch.setenv("APP_DATABASE_URL", "postgresql://localhost/live")
    with pytest.raises(ValueError, match="shadow database"):
        job.execute(job.ShadowConfig(**ids))


def test_period_and_coverage():
    assert period_end(2026) == date(2026, 10, 31)
    assert period_end(2024).timetuple().tm_yday == 366
    with pytest.raises(ValueError):
        period_end(2027)
    dates = (YTD - timedelta(days=1), YTD)
    commits = {f"{k}/{d}": k for k in SOURCES for d in dates}
    current = {(v, d): k for k, v in SOURCES.items() for d in dates}
    check_coverage(commits, current, start=dates[0])
    for invalid in (None, "different"):
        current["bid_opening", dates[0]] = invalid
        with pytest.raises(ValueError, match="bid_opening"):
            check_coverage(commits, current, start=dates[0])
