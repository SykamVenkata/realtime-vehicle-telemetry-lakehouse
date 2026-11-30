import json
from datetime import datetime, timedelta, timezone

import pytest

from telemetry.monitor import ProgressRecorder
from telemetry.observability import (
    CRITICAL,
    OK,
    PROGRESS_COLUMNS,
    WARN,
    HealthThresholds,
    as_tuple,
    check_freshness,
    check_quarantine,
    check_queries,
    format_report,
    lifecycle_row,
    overall_status,
    progress_to_row,
)

NOW = datetime(2026, 11, 30, 16, 0, tzinfo=timezone.utc)
T = HealthThresholds()


def kafka_progress(**overrides):
    """A trimmed copy of the JSON Spark emits for a Kafka-to-Delta query."""
    progress = {
        "id": "6f1c2b9e-0000-4000-8000-000000000001",
        "runId": "a3d0e7c4-0000-4000-8000-000000000002",
        "name": "bronze_ingest",
        "timestamp": "2026-11-30T15:59:50.123Z",
        "batchId": 42,
        "numInputRows": 5000,
        "inputRowsPerSecond": 500.0,
        "processedRowsPerSecond": 1250.0,
        "durationMs": {"addBatch": 3200, "latestOffset": 15, "triggerExecution": 4000},
        "eventTime": {"max": "2026-11-30T15:59:49.000Z", "watermark": "2026-11-30T15:39:49.000Z"},
        "stateOperators": [
            {"numRowsTotal": 1200, "memoryUsedBytes": 400000},
            {"numRowsTotal": 300, "memoryUsedBytes": 100000},
        ],
        "sources": [
            {
                "description": "KafkaV2[Subscribe[vehicle-telemetry]]",
                "numInputRows": 5000,
                "metrics": {"avgOffsetsBehindLatest": "10.0", "maxOffsetsBehindLatest": "25"},
            }
        ],
        "sink": {"description": "DeltaSink[./data/lakehouse/bronze]", "numOutputRows": 5000},
    }
    progress.update(overrides)
    return progress


def row(
    name, seconds_ago, event="progress", input_rps=500.0, processed_rps=1000.0, duration_ms=4000, **extra
):
    r = {
        "query_name": name,
        "event": event,
        "progress_ts": NOW - timedelta(seconds=seconds_ago),
        "input_rows_per_s": input_rps,
        "processed_rows_per_s": processed_rps,
        "batch_duration_ms": duration_ms,
        "source_offsets_behind": None,
        "error": None,
    }
    r.update(extra)
    return r


def by_check(checks, check_name, subject):
    return next(c for c in checks if c.check_name == check_name and c.subject == subject)


# --- progress_to_row -------------------------------------------------------------


def test_progress_json_is_flattened_into_a_row():
    r = progress_to_row(json.dumps(kafka_progress()), job="bronze")
    assert r["job"] == "bronze"
    assert r["query_name"] == "bronze_ingest"
    assert r["batch_id"] == 42
    assert r["progress_ts"] == datetime(2026, 11, 30, 15, 59, 50, 123000, tzinfo=timezone.utc)
    assert r["progress_date"].isoformat() == "2026-11-30"
    assert r["num_input_rows"] == 5000
    assert r["batch_duration_ms"] == 4000
    assert r["add_batch_ms"] == 3200
    assert r["sink_output_rows"] == 5000
    assert r["state_rows"] == 1500
    assert r["state_memory_bytes"] == 500000
    assert r["watermark_ts"] == datetime(2026, 11, 30, 15, 39, 49, tzinfo=timezone.utc)
    assert r["source_offsets_behind"] == 25
    assert r["source_files_outstanding"] is None


def test_missing_sections_become_nulls_not_errors():
    r = progress_to_row(
        {"id": "q1", "runId": "r1", "timestamp": "2026-11-30T15:00:00Z", "inputRowsPerSecond": "NaN"}, "gold"
    )
    assert r["query_name"] == "q1"  # unnamed queries fall back to their id
    assert r["input_rows_per_s"] is None
    assert r["state_rows"] is None
    assert r["watermark_ts"] is None


def test_delta_source_backlog_is_read_from_files_outstanding():
    progress = kafka_progress(sources=[{"metrics": {"numFilesOutstanding": "7", "numBytesOutstanding": "9"}}])
    assert progress_to_row(progress, "silver")["source_files_outstanding"] == 7


def test_rows_match_the_table_schema():
    for r in (progress_to_row(kafka_progress(), "bronze"), lifecycle_row("silver", "terminated", "q", "r")):
        assert set(r) == {name for name, _ in PROGRESS_COLUMNS}
        assert len(as_tuple(r)) == len(PROGRESS_COLUMNS)


# --- query checks --------------------------------------------------------------------


def test_a_healthy_query_passes_every_check():
    rows = [row("bronze_ingest", s, source_offsets_behind=100) for s in (50, 40, 30, 20, 10)]
    checks = check_queries(rows, NOW, ["bronze_ingest"], T)
    assert {c.check_name for c in checks} == {"heartbeat", "throughput", "batch_duration", "source_backlog"}
    assert overall_status(checks) == OK


def test_an_expected_query_with_no_progress_is_critical():
    checks = check_queries([], NOW, ["gold_alerts"], T)
    assert by_check(checks, "heartbeat", "gold_alerts").status == CRITICAL


def test_a_query_that_stopped_reporting_is_critical():
    checks = check_queries([row("silver_events", T.heartbeat_stale_s + 60)], NOW, [], T)
    assert by_check(checks, "heartbeat", "silver_events").status == CRITICAL


def test_idle_events_count_as_a_heartbeat():
    rows = [row("gold_alerts", 900), row("gold_alerts", 15, event="idle")]
    assert by_check(check_queries(rows, NOW, [], T), "heartbeat", "gold_alerts").status == OK


def test_a_terminated_query_reports_its_error():
    rows = [row("silver_events", 60), row("silver_events", 5, event="terminated", error="OutOfMemoryError")]
    check = by_check(check_queries(rows, NOW, [], T), "heartbeat", "silver_events")
    assert check.status == CRITICAL
    assert "OutOfMemoryError" in check.message


def test_falling_behind_needs_every_recent_batch_to_be_slow():
    slow = [row("gold_minute_metrics", s, input_rps=1000, processed_rps=600) for s in (50, 40, 30, 20, 10)]
    assert by_check(check_queries(slow, NOW, [], T), "throughput", "gold_minute_metrics").status == WARN

    one_fast = slow[:-1] + [row("gold_minute_metrics", 5, input_rps=1000, processed_rps=1500)]
    assert by_check(check_queries(one_fast, NOW, [], T), "throughput", "gold_minute_metrics").status == OK


def test_throughput_is_not_judged_on_too_few_busy_batches():
    rows = [row("gold_alerts", s, input_rps=1000, processed_rps=100) for s in (30, 20)]
    assert not [c for c in check_queries(rows, NOW, [], T) if c.check_name == "throughput"]


@pytest.mark.parametrize(
    ("duration_s", "status"),
    [(5, OK), (T.batch_duration_warn_s + 1, WARN), (T.batch_duration_critical_s + 1, CRITICAL)],
)
def test_batch_duration_is_graded_on_its_p95(duration_s, status):
    rows = [row("silver_events", 10 + i, duration_ms=duration_s * 1000) for i in range(20)]
    assert by_check(check_queries(rows, NOW, [], T), "batch_duration", "silver_events").status == status


def test_a_large_kafka_backlog_warns():
    rows = [row("bronze_ingest", 10, source_offsets_behind=int(T.offsets_behind_warn) + 1)]
    assert by_check(check_queries(rows, NOW, [], T), "source_backlog", "bronze_ingest").status == WARN


# --- freshness and quarantine ------------------------------------------------------------


@pytest.mark.parametrize(
    ("age_s", "status"),
    [(30, OK), (T.freshness_warn_s + 1, WARN), (T.freshness_critical_s + 1, CRITICAL)],
)
def test_freshness(age_s, status):
    assert check_freshness(NOW - timedelta(seconds=age_s), NOW, T).status == status


def test_an_empty_silver_table_is_critical():
    assert check_freshness(None, NOW, T).status == CRITICAL


@pytest.mark.parametrize(
    ("valid", "quarantined", "status"),
    [(9950, 50, OK), (9700, 300, WARN), (8000, 2000, CRITICAL), (40, 40, OK)],
)
def test_quarantine_rate(valid, quarantined, status):
    assert check_quarantine(valid, quarantined, T).status == status


def test_thresholds_can_be_set_from_the_environment(monkeypatch):
    monkeypatch.setenv("HEALTH_FRESHNESS_WARN_S", "30")
    monkeypatch.setenv("HEALTH_BEHIND_BATCHES", "3")
    t = HealthThresholds.from_env()
    assert t.freshness_warn_s == 30
    assert t.behind_batches == 3
    assert t.quarantine_warn_ratio == HealthThresholds().quarantine_warn_ratio


def test_report_lists_the_worst_problems_first():
    checks = [check_freshness(NOW, NOW, T), check_quarantine(8000, 2000, T)]
    lines = format_report(checks).splitlines()
    assert lines[1].startswith(CRITICAL)
    assert lines[-1] == "overall: CRITICAL"


# --- ProgressRecorder (the Spark-free half of the listener) -----------------------------


def test_recorder_buffers_events_and_flushes_them_in_one_write():
    written = []
    rec = ProgressRecorder("bronze", written.append)
    rec.on_started("q1", "r1", "bronze_ingest", "2026-11-30T15:00:00.000Z")
    rec.on_progress(json.dumps(kafka_progress(id="q1")))
    assert rec.pending() == 2
    assert written == []

    assert rec.flush() == 2
    assert [r["event"] for r in written[0]] == ["started", "progress"]
    assert rec.pending() == 0
    assert rec.flush() == 0


def test_recorder_names_idle_and_terminated_events_after_their_query():
    written = []
    rec = ProgressRecorder("silver", lambda rows: written.extend(rows))
    rec.on_started("q1", "r1", "silver_events", None)
    rec.on_idle("q1", "r1", "2026-11-30T15:01:00.000Z")
    rec.on_terminated("q1", "r1", "boom")  # flushes straight away
    assert [(r["event"], r["query_name"]) for r in written] == [
        ("started", "silver_events"),
        ("idle", "silver_events"),
        ("terminated", "silver_events"),
    ]
    assert written[-1]["error"] == "boom"


def test_a_failed_write_keeps_the_rows_for_the_next_flush():
    attempts = []

    def flaky(rows):
        attempts.append(len(rows))
        if len(attempts) == 1:
            raise OSError("storage unavailable")

    rec = ProgressRecorder("gold", flaky)
    rec.on_progress(json.dumps(kafka_progress()))
    assert rec.flush() == 0
    assert rec.pending() == 1
    rec.on_progress(json.dumps(kafka_progress(batchId=43)))
    assert rec.flush() == 2
    assert attempts == [1, 2]


def test_the_buffer_is_capped_when_writes_keep_failing():
    def broken(rows):
        raise OSError("down")

    rec = ProgressRecorder("gold", broken, max_rows=3)
    for i in range(5):
        rec.on_progress(json.dumps(kafka_progress(batchId=i)))
    rec.flush()
    assert rec.pending() == 3


def test_health_rows_hold_floats_for_double_columns():
    row = check_freshness(None, NOW, T).as_row()
    assert isinstance(row["threshold"], float)
    assert row["value"] is None
    assert row["check_date"].isoformat() == "2026-11-30"
