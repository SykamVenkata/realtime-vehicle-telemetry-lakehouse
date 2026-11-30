"""Pipeline health check: is the streaming Lakehouse alive, keeping up, and fresh?

Runs as a small batch job (every 15 minutes on Databricks, or ``make health``
locally). It reads the progress the streaming jobs record and the Silver
tables, runs the checks in ``telemetry.observability``, appends the results to
``_monitoring/pipeline_health`` and prints a report.

If any check is CRITICAL the job exits with code 2, so the Databricks job fails
and its failure notification (email, Teams, PagerDuty webhook) fires. No
separate alerting service is needed.

    python pipelines/pipeline_health.py --lakehouse-root ./data/lakehouse
"""

import os
import sys
from datetime import datetime, timedelta, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from _common import SRC  # noqa: F401 - puts src/ on sys.path
from telemetry.config import parse_args
from telemetry.observability import (
    CRITICAL,
    HEALTH_COLUMNS,
    HEALTH_DDL,
    HealthThresholds,
    as_tuple,
    check_freshness,
    check_quarantine,
    check_queries,
    format_report,
    overall_status,
)
from telemetry.spark import get_spark

EXPECTED_QUERIES = [
    "bronze_ingest",
    "silver_events",
    "silver_quarantine",
    "gold_minute_metrics",
    "gold_alerts",
]
TS_COLUMNS = ["progress_ts", "watermark_ts", "max_event_ts"]


def _utc(epoch_s: float | None) -> datetime | None:
    return None if epoch_s is None else datetime.fromtimestamp(epoch_s, tz=timezone.utc)


def recent_progress(spark, path: str, since: datetime) -> list[dict]:
    """Progress rows since ``since``, with timestamps as timezone-aware UTC datetimes.

    Timestamps travel as epoch seconds so the result doesn't depend on the
    session time zone.
    """
    if not DeltaTable.isDeltaTable(spark, path):
        return []
    df = (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("progress_date") >= F.lit(since.date()))
        .filter(F.col("progress_ts").cast("double") >= since.timestamp())
    )
    df = df.select(*[F.col(c).cast("double").alias(c) if c in TS_COLUMNS else F.col(c) for c in df.columns])
    rows = []
    for r in df.collect():
        row = r.asDict()
        for c in TS_COLUMNS:
            row[c] = _utc(row[c])
        rows.append(row)
    return rows


def silver_stats(spark, cfg, since: datetime) -> tuple[datetime | None, int, int]:
    """Newest Silver ingest time, and valid vs quarantined counts since ``since``."""
    p = cfg.paths
    latest, valid, quarantined = None, 0, 0
    if DeltaTable.isDeltaTable(spark, p.silver):
        silver = (
            spark.read.format("delta")
            .load(p.silver)
            .filter(F.col("event_date") >= F.date_sub(F.lit(since.date()), 1))
        )
        stats = silver.agg(
            F.max("ingested_at").cast("double").alias("latest"),
            F.count(F.when(F.col("ingested_at").cast("double") >= since.timestamp(), 1)).alias("recent"),
        ).first()
        latest, valid = _utc(stats["latest"]), stats["recent"]
    if DeltaTable.isDeltaTable(spark, p.quarantine):
        quarantined = (
            spark.read.format("delta")
            .load(p.quarantine)
            .filter(F.col("quarantine_date") >= F.lit(since.date()))
            .filter(F.col("ingested_at").cast("double") >= since.timestamp())
            .count()
        )
    return latest, valid, quarantined


def main(argv=None) -> None:
    cfg = parse_args("Check streaming pipeline health and record the result.", argv)
    lookback_min = int(os.getenv("HEALTH_LOOKBACK_MINUTES", "30"))
    window_min = int(os.getenv("HEALTH_QUARANTINE_WINDOW_MINUTES", "60"))
    expected = [q for q in os.getenv("HEALTH_EXPECTED_QUERIES", ",".join(EXPECTED_QUERIES)).split(",") if q]
    fail_on_critical = os.getenv("HEALTH_FAIL_ON_CRITICAL", "true").lower() not in ("0", "false", "no")

    spark = get_spark("telemetry-health")
    thresholds = HealthThresholds.from_env()
    now = datetime.now(timezone.utc)

    progress = recent_progress(spark, cfg.paths.stream_progress, now - timedelta(minutes=lookback_min))
    latest, valid, quarantined = silver_stats(spark, cfg, now - timedelta(minutes=window_min))

    checks = [
        *check_queries(progress, now, expected, thresholds),
        check_freshness(latest, now, thresholds),
        check_quarantine(valid, quarantined, thresholds),
    ]
    for c in checks:
        c.checked_at = now

    rows = [as_tuple(c.as_row(), HEALTH_COLUMNS) for c in checks]
    (
        spark.createDataFrame(rows, schema=HEALTH_DDL)
        .write.format("delta")
        .mode("append")
        .partitionBy("check_date")
        .save(cfg.paths.pipeline_health)
    )

    print(format_report(checks), flush=True)
    if fail_on_critical and overall_status(checks) == CRITICAL:
        sys.exit(2)


if __name__ == "__main__":
    main()
