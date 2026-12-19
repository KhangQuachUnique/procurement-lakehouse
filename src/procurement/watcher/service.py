"""Watcher service orchestrating late bid opening checks and seeds."""

import json
from collections.abc import Callable
from contextlib import nullcontext
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from procurement.common.catalog import get_resource
from procurement.common.dates import api_day_window, today_vn
from procurement.common.errors import sanitize_error_message
from procurement.common.file_lock import exclusive_file_lock
from procurement.common.settings import settings
from procurement.ingestion.coverage import CoverageDay, read_coverage
from procurement.ingestion.engine.metadata import calculate_content_hash
from procurement.ingestion.engine.pagination import iter_search_pages
from procurement.ingestion.sources.muasamcong.bid_opening.resource import (
    BidOpeningApi,
    InvalidFinancialMetadata,
)
from procurement.ingestion.sources.muasamcong.client import MuasamcongClient
from procurement.ingestion.sources.muasamcong.concurrency import RequestBudget
from procurement.quality.contracts import load_config, lookup, validate_detail
from procurement.quality.storage import read_quality_contexts
from procurement.storage.committed import CommittedDay, iter_committed_records
from procurement.storage.control import list_run_manifests, read_day_manifest
from procurement.watcher.policy import NOTICE_ROOTS, calculate_due_date
from procurement.watcher.policy import selection_for as select_by_run
from procurement.watcher.store import WatchStore, namespace

_ORIG_LIST_RUN_MANIFESTS = list_run_manifests
_ORIG_READ_COVERAGE = read_coverage
_ORIG_READ_DAY_MANIFEST = read_day_manifest

# Export NOTICE_ROOTS and namespace for backwards compatibility
__all__ = [
    "NOTICE_ROOTS",
    "WatchStore",
    "WatcherService",
    "calculate_due_date",
    "check",
    "due_days",
    "iter_committed_records",
    "list_run_manifests",
    "namespace",
    "notice_context",
    "opening_states",
    "read_coverage",
    "read_day_manifest",
    "read_quality_contexts",
    "read_status",
    "run_watch",
    "seed",
    "selection_for",
]


def _extract_run_id(view: Any) -> str:
    """Resolve the physical Bronze run_id written inside Parquet records and S3 paths."""
    files = getattr(view, "files", None) or ()
    for f in files:
        key = getattr(f, "object_key", None) or (f[1] if isinstance(f, tuple) else "")
        for part in str(key).split("/"):
            if part.startswith("run_id="):
                val = part.split("=", 1)[1].strip()
                if val:
                    return val
    commit = view.commit
    attempt_id = getattr(commit, "attempt_id", None)
    return str(attempt_id) if attempt_id is not None else str(commit.id)


def _snapshot_to_manifest(view: Any) -> SimpleNamespace:
    commit = view.commit
    return SimpleNamespace(
        run_id=_extract_run_id(view),
        source_date=view.partition.identity.source_date,
        bronze_records=commit.record_count,
        status=SimpleNamespace(value="success"),
        files=view.files,
    )


def _pg_committed_bounds(identity: Any) -> tuple[date, date] | None:
    try:
        from procurement.bootstrap import get_metadata_service

        dates = get_metadata_service().list_committed_dates(identity.source, identity.resource)
    except Exception:
        return None
    if not dates:
        return None
    return dates[0], dates[-1]


def _pg_coverage_for_dates(identity: Any, dates: list[date]) -> dict[date, CoverageDay[SimpleNamespace]] | None:
    if not dates:
        return {}
    try:
        from procurement.bootstrap import get_metadata_service
        from procurement.metadata.models import PartitionIdentity

        snapshots = get_metadata_service().get_snapshot(
            [PartitionIdentity(identity.source, identity.resource, d) for d in dates]
        )
    except Exception:
        return None
    by_date = {
        view.partition.identity.source_date: _snapshot_to_manifest(view)
        for view in snapshots
        if view.commit is not None
    }
    return {
        d: CoverageDay(
            source_date=d,
            effective=by_date.get(d),
            latest=by_date.get(d),
            active_run_ids=(),
        )
        for d in dates
    }


def _resolve_file_entry(file_spec: Any) -> tuple[str, str]:
    """Normalize a CommitFileDescriptor or (table, path) tuple into a full filesystem path."""
    if hasattr(file_spec, "table_name") and hasattr(file_spec, "object_key"):
        key = str(file_spec.object_key).lstrip("/")
        bucket = getattr(file_spec, "bucket", None)
        if bucket and "://" not in key and not key.startswith(f"{bucket}/"):
            key = f"{bucket}/{key}"
        return (file_spec.table_name, key)
    return (file_spec[0], file_spec[1])


def selection_for(fs: Any, resource: str, manifest: Any) -> CommittedDay:
    """Build CommittedDay partition selection for given resource and manifest."""
    if hasattr(manifest, "files") and manifest.files is not None:
        files = tuple(_resolve_file_entry(f) for f in manifest.files)
        run_id = getattr(manifest, "run_id", str(getattr(manifest, "id", "")))
        records = getattr(
            manifest, "bronze_records", getattr(manifest, "record_count", 0)
        )
        if settings.LAYERED_STORAGE and any(
            not key.startswith(f"bronze/vneps/{table}/source_date={manifest.source_date}/run_id={run_id}/")
            for table, key in files
        ):
            raise ValueError("Watcher requires a layered Bronze commit")
        if files or records == 0:
            return CommittedDay(manifest.source_date, run_id, records, files)
    return select_by_run(fs, resource, manifest)


def opening_states(fs: Any, manifest: Any) -> dict[tuple[Any, Any, Any], str]:
    """Extract validated collection statuses for committed bid openings."""
    if manifest is None:
        return {}
    config = load_config(resource="bid_opening")
    states: dict[tuple[Any, Any, Any], str] = {}
    for _, record in iter_committed_records(
        fs,
        (selection_for(fs, "bid_opening", manifest),),
        verify_hash=True,
    ):
        payload = record["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
        root = (
            lookup(
                payload,
                "opening_adb_wb." "bidNoContractorResponse.bidNotification",
            )
            or lookup(
                payload,
                "opening_out.bidoNotifyContractorP",
            )
            or lookup(
                payload,
                "opening_out_technical.bidoNotifyContractorP",
            )
            or lookup(
                payload,
                "notify.bidNoContractorResponse.bidNotification",
            )
        )

        if not isinstance(root, dict) or not root:
            raise ValueError("Missing committed bid opening root")

        context = {
            "id": root.get("id"),
            "notifyNo": record["source_id"],
            "notifyVersion": record.get("source_version"),
            "processApply": root.get("processApply"),
            "bidMode": root.get("bidMode"),
        }
        result = validate_detail(payload, context, config.contracts["bid_opening"])
        if result["status"] not in {"pass", "warn"}:
            raise ValueError("Committed bid opening failed assembly validation")
        key = (context["id"], context["notifyNo"], context["notifyVersion"])
        if key in states:
            raise ValueError("Duplicate committed bid opening identity")
        states[key] = result["collection_status"]
    return states


def notice_context(
    table: str, record: dict[str, Any], evidence: list[dict[str, Any]]
) -> dict[str, Any]:
    """Extract and validate normalized contractor notice context from record and evidence."""
    payload = record["payload"]
    if isinstance(payload, str):
        payload = json.loads(payload)
    roots = [lookup(payload, p) for p in NOTICE_ROOTS[table]]
    roots = [r for r in roots if isinstance(r, dict) and r]
    matches = [
        c
        for c in evidence
        if c.get("notifyNo") == record["source_id"]
        and c.get("notifyVersion") == record.get("source_version")
    ]
    candidates = roots + matches
    context: dict[str, Any] = {}
    for field in (
        "id",
        "notifyNo",
        "notifyVersion",
        "publicDate",
        "isInternet",
        "bidOpenDate",
        "bidCloseDate",
        "processApply",
        "bidMode",
    ):
        aliases = (field,)
        if table == "notify_contractor_reoffer_detail":
            alias = {
                "notifyNo": "reofferNo",
                "notifyVersion": "reofferVersion",
                "bidOpenDate": "reofferOpenDate",
                "bidCloseDate": "reofferCloseDate",
            }.get(field)
            if alias:
                aliases += (alias,)
        values = {
            str(c[name])
            for c in candidates
            for name in aliases
            if c.get(name) is not None
        }
        if field == "isInternet":
            values = {
                "1" if v in {"True", "1"} else "0" if v in {"False", "0"} else v
                for v in values
            }
        if len(values) > 1:
            raise ValueError(f"Conflicting notice {field}")
        context[field] = next(iter(values), None)
    if (
        not context["id"]
        or not context["notifyNo"]
        or context["notifyVersion"] is None
        or not context["publicDate"]
        or context["isInternet"] not in {"0", "1"}
    ):
        raise ValueError("Missing notice identity/date/type")
    if context["notifyNo"] != record["source_id"] or context[
        "notifyVersion"
    ] != record.get("source_version"):
        raise ValueError("Notice identity differs from Bronze envelope")
    if date.fromisoformat(context["publicDate"][:10]) != record["source_date"]:
        raise ValueError("Notice publicDate differs from source_date")
    return context


def seed(
    fs: Any,
    store: WatchStore,
    *,
    start: date | None = None,
    end: date | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Seed uncompleted bid notices from committed TBMT into watch store."""
    now = now or datetime.now(UTC)
    identity = get_resource("notify_contractor").identity
    opening_identity = get_resource("bid_opening").identity
    use_pg = (
        list_run_manifests is _ORIG_LIST_RUN_MANIFESTS
        and read_coverage is _ORIG_READ_COVERAGE
    )
    notices: list[CoverageDay] = []
    openings: dict[date, Any] = {}
    pg_bounds = _pg_committed_bounds(identity) if use_pg else None
    if pg_bounds is not None:
        start = start or pg_bounds[0]
        end = min(end or pg_bounds[1], today_vn() - timedelta(days=1))
        if start > end:
            raise ValueError("No closed dates in watch range")
        days = [start + timedelta(days=offset) for offset in range((end - start).days + 1)]
        pg_notices = _pg_coverage_for_dates(identity, days)
        pg_openings = _pg_coverage_for_dates(opening_identity, days)
        if pg_notices is not None and pg_openings is not None:
            notices = [pg_notices[d] for d in days]
            openings = {d: cov.effective for d, cov in pg_openings.items()}
        else:
            pg_bounds = None
    if pg_bounds is None:
        if settings.LAYERED_STORAGE:
            raise ValueError("Watcher requires PostgreSQL coverage for layered storage")
        runs = list_run_manifests(fs, identity, workers=settings.OPS_SYNC_WORKERS)
        if not runs and (start is None or end is None):
            return {"seeded_days": 0, "coverage": "no_tbmt_manifests"}
        start = start or min(r.start_date for r in runs)
        end = min(end or max(r.end_date for r in runs), today_vn() - timedelta(days=1))
        if start > end:
            raise ValueError("No closed dates in watch range")
        notices = read_coverage(
            fs, identity, start, end, runs=runs, workers=settings.OPS_SYNC_WORKERS
        )
        openings = {
            c.source_date: c.effective
            for c in read_coverage(
                fs,
                opening_identity,
                start,
                end,
                workers=settings.OPS_SYNC_WORKERS,
            )
        }
    seeded = 0
    for day in notices:
        key = str(day.source_date)
        if day.effective is None:
            with store.db:
                store.db.execute(
                    "INSERT OR REPLACE INTO gaps VALUES (?, ?)", (key, day.status)
                )
            continue
        opening = openings[day.source_date]
        opening_run = opening.run_id if opening else None
        old = store.db.execute(
            "SELECT run_id, opening_run FROM seeds WHERE day=?", (key,)
        ).fetchone()
        if old and tuple(old) == (day.effective.run_id, opening_run):
            continue
        captured = {
            key
            for key, status in opening_states(fs, opening).items()
            if status
            in {
                "complete",
                "cancelled_after_technical",
                "cancelled_after_opening",
                "no_qualified_technical_bidders",
                "cancelled_without_verified_evaluation",
            }
        }
        evidence = read_quality_contexts(
            fs, identity, day.effective.run_id, day.source_date
        )
        staged = []
        for table, record in iter_committed_records(
            fs,
            (selection_for(fs, "notify_contractor", day.effective),),
            verify_hash=True,
        ):
            record["source_date"] = date.fromisoformat(str(record["source_date"])[:10])
            context = {
                "notifyNo": record["source_id"],
                "notifyVersion": record.get("source_version"),
            }
            status, error, due = "pending", None, now
            try:
                context = notice_context(table, record, evidence)
                if context["isInternet"] == "0":
                    continue
                identity_key = (
                    context["id"],
                    context["notifyNo"],
                    context["notifyVersion"],
                )
                if identity_key in captured:
                    status = "captured"
                due = calculate_due_date(context, now)
            except (KeyError, ValueError, TypeError) as exc:
                status, error = "unresolved", str(exc)
            row_key = calculate_content_hash(
                [
                    key,
                    context.get("id"),
                    record["source_id"],
                    record.get("source_version"),
                ]
            )
            staged.append(
                (
                    row_key,
                    key,
                    json.dumps(context),
                    status,
                    due.isoformat() if status == "pending" else None,
                    error,
                )
            )
        # Publish this seed only after the iterator's final count/hash checks succeeded.
        with store.db:
            staged_keys = {r[0] for r in staged}
            for old_row in store.db.execute(
                "SELECT key FROM notices WHERE day=?", (key,)
            ).fetchall():
                if old_row[0] not in staged_keys:
                    store.db.execute(
                        "UPDATE notices SET status='unresolved',next_check=NULL,error='absent_from_current_tbmt' WHERE key=?",
                        (old_row[0],),
                    )
            for row in staged:
                store.db.execute(
                    """INSERT INTO notices(key,day,context,status,next_check,error)
                    VALUES (?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET
                    context=excluded.context,status=excluded.status,
                    next_check=CASE WHEN excluded.status='pending' AND notices.error IS NULL
                                   AND notices.context=excluded.context
                                   THEN coalesce(notices.next_check,excluded.next_check)
                                   ELSE excluded.next_check END,error=excluded.error""",
                    row,
                )
            store.db.execute(
                "INSERT OR REPLACE INTO seeds VALUES (?,?,?)",
                (key, day.effective.run_id, opening_run),
            )
            store.db.execute("DELETE FROM gaps WHERE day=?", (key,))
        seeded += 1
    return {"seeded_days": seeded, **store.status(now, start=start, end=end)}


def check(
    fs: Any,
    store: WatchStore,
    client: Any,
    *,
    start: date | None = None,
    end: date | None = None,
    max_days: int = 31,
    dry_run: bool = False,
    now: datetime | None = None,
    run_day: Callable[..., Any] | None = None,
    page_size: int = 50,
    request_budget: Any = None,
    detail_workers: int | None = None,
) -> dict[str, Any]:
    """Check due closed dates for late bid opening publications and refresh if found."""
    if run_day is None:

        def _default_run_day(
            resource: str,
            source_date: date,
            *,
            page_size: int = 50,
            **kwargs: Any,
        ) -> Any:
            from procurement.bootstrap import get_ingestion_service
            from procurement.ingestion.contracts import MaterializeDayRequest

            service = get_ingestion_service()
            result = service.materialize_day(
                MaterializeDayRequest(
                    source_date=source_date,
                    resource=resource,
                    refresh=True,
                    page_size=page_size,
                )
            )
            if result.status != "success":
                raise ValueError(
                    f"Bid opening refresh did not commit SUCCESS: status={result.status}"
                )
            return str(result.commit_id or result.attempt_id or "success")

        run_day = _default_run_day
    now = now or datetime.now(UTC)
    rows = store.due_days(now=now, start=start, end=end, limit=max_days)
    if dry_run:
        return {
            "planned_days": [r["day"] for r in rows],
            **store.status(now, start=start, end=end),
        }
    results = []
    identity = get_resource("bid_opening").identity
    row_dates = [date.fromisoformat(r["day"]) for r in rows]
    coverage_by_day = (
        _pg_coverage_for_dates(identity, row_dates)
        if row_dates and read_coverage is _ORIG_READ_COVERAGE
        else None
    )
    if coverage_by_day is None:
        coverage_by_day = (
            {
                item.source_date: item
                for item in read_coverage(
                    fs,
                    identity,
                    min(row_dates),
                    max(row_dates),
                    workers=settings.OPS_SYNC_WORKERS,
                )
            }
            if row_dates
            else {}
        )
    for row in rows:
        day = date.fromisoformat(row["day"])
        try:
            coverage = coverage_by_day[day]
            if coverage.active_run_ids:
                raise ValueError("Another bid opening attempt is active")
            states = opening_states(fs, coverage.effective)
            window_from, window_to = api_day_window(day)
            pages = list(
                iter_search_pages(
                    BidOpeningApi(client).search,
                    window_from=window_from,
                    window_to=window_to,
                    page_size=page_size,
                    search_key=lambda item: item.get("id"),
                )
            )
            found = {
                (
                    i.get("notifyId") or i.get("id"),
                    i.get("notifyNo"),
                    i.get("notifyVersion"),
                )
                for _, response in pages
                for i in response["page"]["content"]
            }
            refresh = bool(found - states.keys())
            # Same notice/version can acquire its financial opening later. Search identity
            # alone cannot detect that transition; probe round metadata for pending parts.
            due_contexts = [
                json.loads(item[0])
                for item in store.db.execute(
                    "SELECT context FROM notices WHERE day=? AND status='pending' AND next_check<=?",
                    (str(day), now.isoformat()),
                )
            ]
            available_financial = set()
            for context in due_contexts:
                key = (
                    context.get("id"),
                    context.get("notifyNo"),
                    context.get("notifyVersion"),
                )
                if (
                    key in found
                    and states.get(key) == "awaiting_financial"
                    and BidOpeningApi(client).financial_available(context)
                ):
                    available_financial.add(key)
                    refresh = True
            if refresh:
                run = run_day(
                    "bid_opening",
                    day,
                    page_size=page_size,
                    request_budget=request_budget,
                    search_pages=pages,
                    bid_opening_detail_workers=detail_workers,
                )
                manifest = None
                if read_day_manifest is _ORIG_READ_DAY_MANIFEST:
                    pg_cov = _pg_coverage_for_dates(identity, [day])
                    if pg_cov is not None and pg_cov[day].effective is not None:
                        manifest = pg_cov[day].effective
                if manifest is None:
                    try:
                        manifest = read_day_manifest(fs, identity, run, day)
                    except (
                        Exception
                    ):
                        manifest = None
                if manifest is None:
                    pg_cov = _pg_coverage_for_dates(identity, [day])
                    if pg_cov is not None:
                        manifest = pg_cov[day].effective
                if manifest is None or (
                    hasattr(manifest, "status") and manifest.status.value != "success"
                ):
                    raise ValueError("Bid opening refresh did not commit SUCCESS")
                states = opening_states(fs, manifest)
                if not found <= states.keys():
                    raise ValueError("Committed refresh is missing searched identities")
                if any(
                    states[key]
                    not in {
                        "complete",
                        "no_qualified_technical_bidders",
                    }
                    for key in available_financial
                ):
                    raise ValueError(
                        "Committed refresh is missing a verified "
                        "financial-phase outcome"
                    )
            captured = {
                key
                for key, status in states.items()
                if status
                in {
                    "complete",
                    "cancelled_after_technical",
                    "cancelled_after_opening",
                    "no_qualified_technical_bidders",
                    "cancelled_without_verified_evaluation",
                }
            }
            with store.db:
                for item in store.db.execute(
                    "SELECT * FROM notices WHERE day=? AND status='pending'",
                    (str(day),),
                ).fetchall():
                    context = json.loads(item["context"])
                    key = (
                        context.get("id"),
                        context.get("notifyNo"),
                        context.get("notifyVersion"),
                    )
                    if key not in captured and item["next_check"] > now.isoformat():
                        continue
                    first = item["first_checked"] or now.isoformat()
                    interval = (
                        7
                        if now - datetime.fromisoformat(first) >= timedelta(days=30)
                        else 1
                    )
                    status = "captured" if key in captured else "pending"
                    store.db.execute(
                        "UPDATE notices SET status=?,first_checked=?,next_check=?,error=NULL WHERE key=?",
                        (
                            status,
                            first,
                            (
                                (now + timedelta(days=interval)).isoformat()
                                if status == "pending"
                                else None
                            ),
                            item["key"],
                        ),
                    )
            results.append({"day": str(day), "status": "checked"})
        except Exception as exc:
            error = sanitize_error_message(str(exc))
            with store.db:
                store.db.execute(
                    "UPDATE notices SET error=?,next_check=? WHERE day=? AND status='pending' AND next_check<=?",
                    (
                        error,
                        (now + timedelta(days=1)).isoformat(),
                        str(day),
                        now.isoformat(),
                    ),
                )
            results.append({"day": str(day), "status": "error", "error": error})
            if isinstance(exc, InvalidFinancialMetadata):
                continue
            # Auth/storage/uncertain commits must stop this scheduler too.
            raise
    return {"days": results, **store.status(now, start=start, end=end)}


def read_status(path: Path | str | None = None) -> dict[str, Any]:
    """Read current status summary without acquiring write locks."""
    path = Path(path or settings.BID_OPENING_WATCH_PATH)
    store = WatchStore(path, read_only=True)
    try:
        return store.status()
    finally:
        store.close()


def due_days(
    path: Path | str | None = None, limit: int | None = None
) -> list[dict[str, Any]]:
    """Read due closed dates from watch store."""
    path = Path(path or settings.BID_OPENING_WATCH_PATH)
    store = WatchStore(path, read_only=True)
    try:
        return store.due_days(limit=limit or settings.BID_OPENING_WATCH_MAX_DAYS)
    finally:
        store.close()


def run_watch(
    fs: Any,
    *,
    mode: str = "check",
    path: Path | str | None = None,
    start: date | None = None,
    end: date | None = None,
    max_days: int | None = None,
    dry_run: bool = False,
    request_budget: Any = None,
    detail_workers: int | None = None,
    seed_before_check: bool = True,
) -> dict[str, Any]:
    """Execute watch operation with file lock and client lifecycle."""
    workers = (
        settings.BID_OPENING_DETAIL_WORKERS
        if detail_workers is None
        else detail_workers
    )
    if not 1 <= workers <= 32:
        raise ValueError("bid opening detail_workers must be between 1 and 32")
    path = Path(path or settings.BID_OPENING_WATCH_PATH)
    readonly = dry_run or mode == "status"
    lock = nullcontext() if readonly else exclusive_file_lock(path.with_suffix(".lock"))
    with lock:
        store = WatchStore(path, dry_run=readonly, read_only=mode == "status")
        try:
            if mode == "status":
                return store.status(start=start, end=end)
            report: dict[str, Any] = {}
            if mode in {"seed", "both"} or (mode == "check" and seed_before_check):
                report["seed"] = seed(fs, store, start=start, end=end)
            if mode in {"check", "both"}:
                budget = request_budget or RequestBudget(
                    settings.BID_OPENING_MAX_INFLIGHT,
                    min_interval=settings.BID_OPENING_REQUEST_INTERVAL_SECONDS,
                )
                if dry_run:
                    report["check"] = check(
                        fs,
                        store,
                        None,
                        start=start,
                        end=end,
                        max_days=max_days or settings.BID_OPENING_WATCH_MAX_DAYS,
                        dry_run=True,
                    )
                else:
                    with MuasamcongClient(
                        token=settings.MUASAMCONG_TOKEN or "",
                        max_attempts=settings.MUASAMCONG_MAX_ATTEMPTS,
                        max_retry_delay=settings.MUASAMCONG_MAX_RETRY_DELAY_SECONDS,
                        request_budget=budget,
                    ) as client:
                        report["check"] = check(
                            fs,
                            store,
                            client,
                            start=start,
                            end=end,
                            max_days=max_days or settings.BID_OPENING_WATCH_MAX_DAYS,
                            request_budget=budget,
                            detail_workers=workers,
                        )
            return report
        finally:
            store.close()


class WatcherService:
    """Service wrapping watch operations and persistence."""

    def __init__(self, fs: Any = None, path: Path | str | None = None) -> None:
        self.fs = fs
        self.path = Path(path or settings.BID_OPENING_WATCH_PATH)

    def due_days(self, limit: int | None = None) -> list[dict[str, Any]]:
        return due_days(self.path, limit=limit)

    def read_status(self) -> dict[str, Any]:
        return read_status(self.path)

    def seed(
        self,
        *,
        start: date | None = None,
        end: date | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        with exclusive_file_lock(self.path.with_suffix(".lock")):
            store = WatchStore(self.path)
            try:
                return seed(self.fs, store, start=start, end=end, now=now)
            finally:
                store.close()

    def check(
        self,
        client: Any,
        *,
        start: date | None = None,
        end: date | None = None,
        max_days: int = 31,
        dry_run: bool = False,
        now: datetime | None = None,
        run_day: Callable[..., Any] | None = None,
        page_size: int = 50,
        request_budget: Any = None,
        detail_workers: int | None = None,
    ) -> dict[str, Any]:
        readonly = dry_run
        lock = (
            nullcontext()
            if readonly
            else exclusive_file_lock(self.path.with_suffix(".lock"))
        )
        with lock:
            store = WatchStore(self.path, dry_run=readonly)
            try:
                return check(
                    self.fs,
                    store,
                    client,
                    start=start,
                    end=end,
                    max_days=max_days,
                    dry_run=dry_run,
                    now=now,
                    run_day=run_day,
                    page_size=page_size,
                    request_budget=request_budget,
                    detail_workers=detail_workers,
                )
            finally:
                store.close()

    def run(
        self,
        *,
        mode: str = "check",
        start: date | None = None,
        end: date | None = None,
        max_days: int | None = None,
        dry_run: bool = False,
        request_budget: Any = None,
        detail_workers: int | None = None,
        seed_before_check: bool = True,
    ) -> dict[str, Any]:
        return run_watch(
            self.fs,
            mode=mode,
            path=self.path,
            start=start,
            end=end,
            max_days=max_days,
            dry_run=dry_run,
            request_budget=request_budget,
            detail_workers=detail_workers,
            seed_before_check=seed_before_check,
        )
