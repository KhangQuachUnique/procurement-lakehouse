from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

pytest.importorskip('dagster')
from dagster import (
    DagsterInstance,
    DefaultSensorStatus,
    RunRequest,
    SkipReason,
    build_sensor_context,
)

from procurement.common.settings import settings
from procurement.orchestration import watcher
from procurement.storage.control import DayCommitUncertainError
from procurement.watcher import WatchStore


@pytest.fixture
def state(tmp_path, monkeypatch):
    path = tmp_path / 'watch.db'
    monkeypatch.setattr(settings, 'BID_OPENING_WATCH_PATH', str(path))
    monkeypatch.setattr(settings, 'INGESTION_LOCK_DIR', str(tmp_path / 'locks'))
    return path


def add_due(path, *, status='pending', due=None, day='2025-01-01'):
    store = WatchStore(path)
    with store.db:
        store.db.execute('INSERT OR REPLACE INTO notices VALUES (?,?,?,?,?,?,?)',
                         (day, day, '{}', status, due or datetime.now(UTC).isoformat(), None, None))
    store.close()


def context(active=False):
    instance = Mock(spec=DagsterInstance)
    instance.get_runs.return_value = [object()] if active else []
    return build_sensor_context(instance=instance)


def test_empty_sensor_never_creates_database(state):
    assert isinstance(watcher.bid_opening_due_sensor(context()), SkipReason)
    assert not state.exists()
    assert watcher.bid_opening_due_sensor.default_status is DefaultSensorStatus.STOPPED


def test_due_sensor_deduplicates_and_does_not_write(state):
    add_due(state)
    before = state.read_bytes()
    first = watcher.bid_opening_due_sensor(context())
    assert isinstance(first, RunRequest)
    assert watcher.bid_opening_due_sensor(context()).run_key == first.run_key
    assert state.read_bytes() == before
    add_due(state, due=(datetime.now(UTC) - timedelta(hours=1)).isoformat())
    assert watcher.bid_opening_due_sensor(context()).run_key != first.run_key


def test_queued_or_running_job_prevents_additional_request(state):
    add_due(state)
    assert isinstance(watcher.bid_opening_due_sensor(context(active=True)), SkipReason)


@pytest.mark.parametrize('status,offset', [('captured', -1), ('unresolved', -1), ('pending', 1)])
def test_sensor_ignores_terminal_and_future_records(state, status, offset):
    add_due(state, status=status, due=(datetime.now(UTC) + timedelta(days=offset)).isoformat())
    assert isinstance(watcher.bid_opening_due_sensor(context()), SkipReason)


def test_due_reader_excludes_today_even_when_explicit_end_includes_it(state):
    from procurement.common.dates import today_vn
    add_due(state, day=str(today_vn()))
    store = WatchStore(state, read_only=True)
    try:
        assert store.due_days(end=today_vn()) == []
    finally:
        store.close()


def test_job_rechecks_due_state_after_queueing(state, monkeypatch):
    run = Mock()
    monkeypatch.setattr(watcher, 'run_watch', run)
    result = watcher.bid_opening_watcher_job.execute_in_process(
        resources={'object_storage': object()},
        run_config={'ops': {'run_bid_opening_watcher': {'config': {'mode': 'check'}}}},
    )
    assert result.success
    run.assert_not_called()


def test_check_reuses_domain_runner_without_full_seed(state, monkeypatch):
    add_due(state)
    run = Mock(return_value={'check': {'days': []}})
    monkeypatch.setattr(watcher, 'run_watch', run)
    fs = object()
    result = watcher.bid_opening_watcher_job.execute_in_process(
        resources={'object_storage': fs},
        run_config={'ops': {'run_bid_opening_watcher': {'config': {'mode': 'check'}}}},
    )
    assert result.success
    run.assert_called_once_with(fs, mode='check', seed_before_check=False)
    assert watcher.run_bid_opening_watcher.pool == 'muasamcong_ingestion'


def test_uncertain_commit_fails_without_retry(state, monkeypatch):
    add_due(state)
    run = Mock(side_effect=DayCommitUncertainError('unknown'))
    monkeypatch.setattr(watcher, 'run_watch', run)
    result = watcher.bid_opening_watcher_job.execute_in_process(
        resources={'object_storage': object()},
        run_config={'ops': {'run_bid_opening_watcher': {'config': {'mode': 'check'}}}},
        raise_on_error=False,
    )
    assert not result.success
    assert run.call_count == 1


def test_seed_runs_domain_reconciliation(state, monkeypatch):
    run = Mock(return_value={'seed': {'seeded_days': 2}})
    monkeypatch.setattr(watcher, 'run_watch', run)
    fs = object()
    assert watcher.bid_opening_watcher_job.execute_in_process(
        resources={'object_storage': fs},
        run_config={'ops': {'run_bid_opening_watcher': {'config': {'mode': 'seed'}}}},
    ).success
    run.assert_called_once_with(fs, mode='seed')


def test_watcher_emits_asset_materialization_for_checked_days(state, monkeypatch):
    run = Mock(
        return_value={
            'seed': {'seeded_days': 1},
            'check': {
                'days': [
                    {'day': '2026-10-15', 'status': 'checked'},
                    {'day': '2026-10-16', 'status': 'error', 'error': 'boom'},
                ]
            },
        }
    )
    monkeypatch.setattr(watcher, 'run_watch', run)
    result = watcher.bid_opening_watcher_job.execute_in_process(
        resources={'object_storage': object()},
        run_config={'ops': {'run_bid_opening_watcher': {'config': {'mode': 'both'}}}},
    )
    assert result.success
    run.assert_called_once()
    mats = [
        e.event_specific_data.materialization
        for e in result.all_events
        if e.is_step_materialization
    ]
    assert len(mats) == 1
    assert mats[0].asset_key.to_user_string() == 'bronze_bid_opening'
    assert mats[0].partition == '2026-10-15'


def test_selection_for_prefixes_bucket_from_commit_file_descriptor():
    from datetime import date
    from types import SimpleNamespace

    from procurement.watcher.service import selection_for

    manifest = SimpleNamespace(
        run_id='commit-1',
        source_date=date(2026, 10, 31),
        bronze_records=10,
        files=[
            SimpleNamespace(
                table_name='bid_opening_detail',
                bucket='procurement-lakehouse',
                object_key='bronze/muasamcong/bid_opening_detail/source_date=2026-10-31/part.parquet',
            ),
            SimpleNamespace(
                table_name='bid_opening_detail',
                bucket='procurement-lakehouse',
                object_key='procurement-lakehouse/bronze/muasamcong/already_prefixed.parquet',
            ),
        ],
    )
    selected = selection_for(object(), 'bid_opening', manifest)
    assert selected.files == (
        (
            'bid_opening_detail',
            'procurement-lakehouse/bronze/muasamcong/bid_opening_detail/source_date=2026-10-31/part.parquet',
        ),
        (
            'bid_opening_detail',
            'procurement-lakehouse/bronze/muasamcong/already_prefixed.parquet',
        ),
    )


def test_snapshot_to_manifest_extracts_physical_run_id_from_object_key():
    from datetime import date
    from types import SimpleNamespace

    from procurement.watcher.service import _snapshot_to_manifest

    view = SimpleNamespace(
        partition=SimpleNamespace(identity=SimpleNamespace(source_date=date(2022, 9, 17))),
        commit=SimpleNamespace(
            id='232dd932-79a0-5fda-b62a-7a52265d5fa9',
            attempt_id='591fb244-e0ab-5a51-a7b5-b463113526cf',
            record_count=5,
        ),
        files=[
            SimpleNamespace(
                table_name='bid_opening_detail',
                bucket='procurement-lakehouse',
                object_key='bronze/muasamcong/bid_opening_detail/source_date=2022-09-17/run_id=0c90046bc5ea4801b23e526dad5b0715/part.parquet',
            )
        ],
    )
    manifest = _snapshot_to_manifest(view)
    assert manifest.run_id == '0c90046bc5ea4801b23e526dad5b0715'
