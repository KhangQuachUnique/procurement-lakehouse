from unittest.mock import Mock

import pytest

from procurement.cli import lakehouse
from procurement.common.settings import settings


@pytest.mark.parametrize(
    "args",
    [
        ["seed"],
        ["bootstrap"],
        ["run", "--refresh"],
        ["verify", "--force"],
        ["watch"],
        ["watch", "bogus"],
        ["run", "--help"],
        ["activate", "unverified"],
    ],
)
def test_unsupported_commands_cannot_fall_through_to_writers(args, monkeypatch):
    writer = Mock()
    monkeypatch.setattr(lakehouse.os, "execv", writer)
    with pytest.raises(SystemExit):
        lakehouse.main(args)
    writer.assert_not_called()


@pytest.mark.parametrize("command", ["run", "verify", "watch"])
def test_uses_same_job_as_dagster(command, monkeypatch, tmp_path, capsys):
    from dagster import DagsterInstance

    from procurement.orchestration.definitions import defs

    job = defs.resolve_job_def(lakehouse.JOBS[command])
    execute = Mock()
    monkeypatch.setattr(job, "execute_in_process", execute)
    monkeypatch.setattr(DagsterInstance, "get", DagsterInstance.ephemeral)
    (tmp_path / "gold_tables.json").write_text('{"release": "gold_pin"}')
    monkeypatch.setenv("V4_RELEASE_DIR", str(tmp_path))
    opts = ["check"] if command == "watch" else []
    assert lakehouse.run_job(command, opts) == 0
    execute.assert_called_once()
    assert ("RELEASE gold_pin" in capsys.readouterr().out) == (command == "run")
    if command == "watch":
        assert (
            execute.call_args.kwargs["run_config"]["ops"]["run_bid_opening_watcher"]["config"][
                "mode"
            ]
            == "check"
        )


def test_legacy_entry_points_refuse_live_deployment(monkeypatch):
    from procurement.gold import cli as gold
    from procurement.silver import cli as silver
    from procurement.silver import runner
    from procurement.spark import maintenance

    monkeypatch.setattr(settings, "LAYERED_STORAGE", True)
    for command in (gold.main, silver.main, runner.main, maintenance.main):
        with pytest.raises(SystemExit, match="ba bucket"):
            command(["run"])
