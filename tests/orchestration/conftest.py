"""Use a complete recent window for calendar tests without reading live metadata."""

from datetime import timedelta

import pytest


@pytest.fixture
def caught_up(monkeypatch):
    from procurement.orchestration import definitions, layered

    def complete(scheduled_at):
        last = scheduled_at.astimezone(definitions.VIETNAM_TZ).date() - timedelta(days=1)
        monkeypatch.setattr(layered, "FIRST", last - timedelta(days=2))
        monkeypatch.setattr(
            definitions,
            "committed_days",
            lambda: {
                (spec.bronze_resource, last - timedelta(days=i))
                for spec in layered.SPECS.values()
                for i in range(3)
            },
        )

    return complete
