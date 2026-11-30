"""Pipeline observability: turn streaming progress into rows, and rows into health checks.

Everything in this module is plain Python, with no Spark import, so the logic
that decides whether the pipeline is healthy is unit tested on its own. The
Spark side (the listener that captures progress and the job that runs the
checks) lives in ``telemetry.monitor`` and ``pipelines/pipeline_health.py``.

Two tables come out of it:

- ``_monitoring/stream_progress``: one row per micro-batch of every streaming
  query (rows in, rows per second, batch duration, state size, source backlog).
- ``_monitoring/pipeline_health``: one row per check per run (OK, WARN or
  CRITICAL, with the measured value and the threshold it was compared to).
"""

from __future__ import annotations

import json
import os
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

OK, WARN, CRITICAL = "OK", "WARN", "CRITICAL"
SEVERITY = {OK: 0, WARN: 1, CRITICAL: 2}

# Column order matters: the listener builds tuples in this order and the Delta
# table is created from this DDL.
PROGRESS_COLUMNS: list[tuple[str, str]] = [
    ("job", "STRING"),
    ("query_name", "STRING"),
    ("query_id", "STRING"),
    ("run_id", "STRING"),
    ("event", "STRING"),  # progress | started | terminated
    ("batch_id", "BIGINT"),
    ("progress_ts", "TIMESTAMP"),
    ("num_input_rows", "BIGINT"),
    ("input_rows_per_s", "DOUBLE"),
    ("processed_rows_per_s", "DOUBLE"),
    ("batch_duration_ms", "BIGINT"),
    ("add_batch_ms", "BIGINT"),
    ("sink_output_rows", "BIGINT"),
    ("state_rows", "BIGINT"),
    ("state_memory_bytes", "BIGINT"),
    ("watermark_ts", "TIMESTAMP"),
    ("max_event_ts", "TIMESTAMP"),
    ("source_offsets_behind", "BIGINT"),
    ("source_files_outstanding", "BIGINT"),
    ("error", "STRING"),
    ("progress_date", "DATE"),
]
PROGRESS_DDL = ", ".join(f"{name} {kind}" for name, kind in PROGRESS_COLUMNS)

HEALTH_COLUMNS: list[tuple[str, str]] = [
    ("checked_at", "TIMESTAMP"),
    ("check_name", "STRING"),
    ("subject", "STRING"),
    ("status", "STRING"),
    ("value", "DOUBLE"),
    ("threshold", "DOUBLE"),
    ("message", "STRING"),
    ("check_date", "DATE"),
]
HEALTH_DDL = ", ".join(f"{name} {kind}" for name, kind in HEALTH_COLUMNS)


# --- Parsing progress ------------------------------------------------------------


def parse_ts(value: str | None) -> datetime | None:
    """Parse the ISO timestamps Spark puts in progress JSON (always UTC)."""
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def _int(value) -> int | None:
    if value is None:
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _float(value) -> float | None:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return None if number != number else number  # NaN -> None


def _sum_optional(values) -> int | None:
    present = [v for v in values if v is not None]
    return sum(present) if present else None


def progress_to_row(progress: dict | str, job: str) -> dict:
    """Flatten one ``StreamingQueryProgress`` (as JSON or dict) into a table row.

    Source backlog comes from source metrics when the source reports them:
    ``maxOffsetsBehindLatest`` for Kafka / Event Hubs, ``numFilesOutstanding``
    for a Delta source. They are summed across sources.
    """
    p = json.loads(progress) if isinstance(progress, str) else progress
    durations = p.get("durationMs") or {}
    event_time = p.get("eventTime") or {}
    state_ops = p.get("stateOperators") or []
    sources = p.get("sources") or []
    source_metrics = [s.get("metrics") or {} for s in sources]
    ts = parse_ts(p.get("timestamp"))
    return {
        "job": job,
        "query_name": p.get("name") or p.get("id"),
        "query_id": p.get("id"),
        "run_id": p.get("runId"),
        "event": "progress",
        "batch_id": _int(p.get("batchId")),
        "progress_ts": ts,
        "num_input_rows": _int(p.get("numInputRows")),
        "input_rows_per_s": _float(p.get("inputRowsPerSecond")),
        "processed_rows_per_s": _float(p.get("processedRowsPerSecond")),
        "batch_duration_ms": _int(durations.get("triggerExecution")),
        "add_batch_ms": _int(durations.get("addBatch")),
        "sink_output_rows": _int((p.get("sink") or {}).get("numOutputRows")),
        "state_rows": _sum_optional(_int(op.get("numRowsTotal")) for op in state_ops),
        "state_memory_bytes": _sum_optional(_int(op.get("memoryUsedBytes")) for op in state_ops),
        "watermark_ts": parse_ts(event_time.get("watermark")),
        "max_event_ts": parse_ts(event_time.get("max")),
        "source_offsets_behind": _sum_optional(_int(m.get("maxOffsetsBehindLatest")) for m in source_metrics),
        "source_files_outstanding": _sum_optional(_int(m.get("numFilesOutstanding")) for m in source_metrics),
        "error": None,
        "progress_date": ts.date() if ts else None,
    }


def lifecycle_row(
    job: str,
    event: str,
    query_id: str,
    run_id: str,
    query_name: str | None = None,
    error: str | None = None,
    at: datetime | None = None,
) -> dict:
    """A row for a query starting or terminating (with its error, if it failed)."""
    at = at or datetime.now(timezone.utc)
    row = {name: None for name, _ in PROGRESS_COLUMNS}
    row.update(
        job=job,
        query_name=query_name or query_id,
        query_id=query_id,
        run_id=run_id,
        event=event,
        progress_ts=at,
        error=error,
        progress_date=at.date(),
    )
    return row


def as_tuple(row: dict, columns: list[tuple[str, str]] = PROGRESS_COLUMNS) -> tuple:
    return tuple(row.get(name) for name, _ in columns)


# --- Health checks ------------------------------------------------------------------


def _env_float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


@dataclass(frozen=True)
class HealthThresholds:
    """What "healthy" means. Every value can be overridden with an env var."""

    # A query that has reported nothing for this long is stalled or dead.
    heartbeat_stale_s: float = 300
    # Falling behind: processed rate below this share of the input rate ...
    behind_ratio: float = 0.9
    # ... in every one of the last N batches that had input.
    behind_batches: int = 5
    # p95 batch duration across recent batches.
    batch_duration_warn_s: float = 60
    batch_duration_critical_s: float = 180
    # Kafka / Event Hubs messages not yet read.
    offsets_behind_warn: float = 500_000
    # Newest Silver row is older than this: dashboards are stale.
    freshness_warn_s: float = 180
    freshness_critical_s: float = 600
    # Share of recent records sent to quarantine.
    quarantine_warn_ratio: float = 0.02
    quarantine_critical_ratio: float = 0.10
    # Don't judge the quarantine ratio on a handful of records.
    quarantine_min_records: int = 100

    @classmethod
    def from_env(cls) -> HealthThresholds:
        d = cls()
        return cls(
            heartbeat_stale_s=_env_float("HEALTH_HEARTBEAT_STALE_S", d.heartbeat_stale_s),
            behind_ratio=_env_float("HEALTH_BEHIND_RATIO", d.behind_ratio),
            behind_batches=int(_env_float("HEALTH_BEHIND_BATCHES", d.behind_batches)),
            batch_duration_warn_s=_env_float("HEALTH_BATCH_WARN_S", d.batch_duration_warn_s),
            batch_duration_critical_s=_env_float("HEALTH_BATCH_CRITICAL_S", d.batch_duration_critical_s),
            offsets_behind_warn=_env_float("HEALTH_OFFSETS_BEHIND_WARN", d.offsets_behind_warn),
            freshness_warn_s=_env_float("HEALTH_FRESHNESS_WARN_S", d.freshness_warn_s),
            freshness_critical_s=_env_float("HEALTH_FRESHNESS_CRITICAL_S", d.freshness_critical_s),
            quarantine_warn_ratio=_env_float("HEALTH_QUARANTINE_WARN", d.quarantine_warn_ratio),
            quarantine_critical_ratio=_env_float("HEALTH_QUARANTINE_CRITICAL", d.quarantine_critical_ratio),
            quarantine_min_records=int(_env_float("HEALTH_QUARANTINE_MIN_RECORDS", d.quarantine_min_records)),
        )


@dataclass
class HealthCheck:
    check_name: str
    subject: str
    status: str
    value: float | None
    threshold: float | None
    message: str
    checked_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def as_row(self) -> dict:
        row = asdict(self)
        # DOUBLE columns: Spark rejects a Python int there, so cast explicitly.
        for key in ("value", "threshold"):
            row[key] = None if row[key] is None else float(row[key])
        row["check_date"] = self.checked_at.date()
        return row


def _graded(value: float, warn: float, critical: float | None = None) -> str:
    if critical is not None and value >= critical:
        return CRITICAL
    return WARN if value >= warn else OK


def _p95(values: list[float]) -> float:
    ordered = sorted(values)
    index = max(0, round(0.95 * len(ordered)) - 1)
    return ordered[index]


def check_queries(
    progress_rows: list[dict], now: datetime, expected_queries: list[str], t: HealthThresholds
) -> list[HealthCheck]:
    """Heartbeat, throughput, batch duration and backlog for each streaming query."""
    by_query: dict[str, list[dict]] = defaultdict(list)
    for row in progress_rows:
        by_query[row["query_name"]].append(row)

    checks: list[HealthCheck] = []
    for name in sorted(set(expected_queries) | set(by_query)):
        rows = sorted(by_query.get(name, []), key=lambda r: r["progress_ts"])
        last = rows[-1] if rows else None

        # 1. Heartbeat: is the query alive and reporting?
        if last is None:
            checks.append(
                HealthCheck("heartbeat", name, CRITICAL, None, t.heartbeat_stale_s, "no progress reported")
            )
            continue
        if last["event"] == "terminated":
            reason = last.get("error") or "stopped"
            checks.append(
                HealthCheck("heartbeat", name, CRITICAL, None, None, f"query terminated: {reason[:300]}")
            )
            continue
        age = (now - last["progress_ts"]).total_seconds()
        status = CRITICAL if age > t.heartbeat_stale_s else OK
        checks.append(
            HealthCheck("heartbeat", name, status, age, t.heartbeat_stale_s, f"last progress {age:.0f}s ago")
        )

        batches = [r for r in rows if r["event"] == "progress"]

        # 2. Throughput: processing slower than data arrives, batch after batch?
        busy = [r for r in batches if (r.get("input_rows_per_s") or 0) > 0][-t.behind_batches :]
        if len(busy) >= t.behind_batches:
            ratios = [(r.get("processed_rows_per_s") or 0) / r["input_rows_per_s"] for r in busy]
            best = max(ratios)  # behind only if even the best recent batch was too slow
            status = WARN if best < t.behind_ratio else OK
            checks.append(
                HealthCheck(
                    "throughput",
                    name,
                    status,
                    round(best, 3),
                    t.behind_ratio,
                    f"processed/input rate over last {len(busy)} batches, best {best:.2f}",
                )
            )

        # 3. Batch duration: p95 of recent micro-batches.
        durations = [r["batch_duration_ms"] / 1000 for r in batches if r.get("batch_duration_ms") is not None]
        if durations:
            p95 = _p95(durations)
            checks.append(
                HealthCheck(
                    "batch_duration",
                    name,
                    _graded(p95, t.batch_duration_warn_s, t.batch_duration_critical_s),
                    round(p95, 2),
                    t.batch_duration_warn_s,
                    f"p95 micro-batch {p95:.1f}s over {len(durations)} batches",
                )
            )

        # 4. Source backlog (Kafka / Event Hubs).
        backlog = last.get("source_offsets_behind")
        if backlog is not None:
            checks.append(
                HealthCheck(
                    "source_backlog",
                    name,
                    _graded(backlog, t.offsets_behind_warn),
                    float(backlog),
                    t.offsets_behind_warn,
                    f"{backlog:,} messages not yet read",
                )
            )
    return checks


def check_freshness(latest_ingested_at: datetime | None, now: datetime, t: HealthThresholds) -> HealthCheck:
    """How old is the newest row in Silver? This is what a dashboard user feels."""
    if latest_ingested_at is None:
        return HealthCheck("freshness", "silver", CRITICAL, None, t.freshness_critical_s, "Silver is empty")
    age = (now - latest_ingested_at).total_seconds()
    return HealthCheck(
        "freshness",
        "silver",
        _graded(age, t.freshness_warn_s, t.freshness_critical_s),
        round(age, 1),
        t.freshness_warn_s,
        f"newest Silver row ingested {age:.0f}s ago",
    )


def check_quarantine(valid: int, quarantined: int, t: HealthThresholds) -> HealthCheck:
    """Share of recent records that failed a quality rule. A spike usually means a firmware bug."""
    total = valid + quarantined
    if total < t.quarantine_min_records:
        return HealthCheck(
            "quarantine_rate",
            "silver",
            OK,
            None,
            t.quarantine_warn_ratio,
            f"only {total} recent records, not enough to judge",
        )
    ratio = quarantined / total
    return HealthCheck(
        "quarantine_rate",
        "silver",
        _graded(ratio, t.quarantine_warn_ratio, t.quarantine_critical_ratio),
        round(ratio, 4),
        t.quarantine_warn_ratio,
        f"{quarantined:,} of {total:,} recent records quarantined ({ratio:.2%})",
    )


def overall_status(checks: list[HealthCheck]) -> str:
    return max((c.status for c in checks), key=SEVERITY.__getitem__, default=OK)


def format_report(checks: list[HealthCheck]) -> str:
    """A small fixed-width table for job logs."""
    lines = [f"{'STATUS':<9}{'CHECK':<17}{'SUBJECT':<22}MESSAGE"]
    for c in sorted(checks, key=lambda c: (-SEVERITY[c.status], c.check_name, c.subject)):
        lines.append(f"{c.status:<9}{c.check_name:<17}{c.subject:<22}{c.message}")
    lines.append(f"overall: {overall_status(checks)}")
    return "\n".join(lines)
