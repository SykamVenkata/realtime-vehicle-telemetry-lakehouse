"""Capture Structured Streaming progress into a Delta table.

A ``StreamingQueryListener`` receives an event for every micro-batch of every
query in the Spark application. ``ProgressRecorder`` turns those events into
rows and buffers them; a background thread appends the buffer to
``_monitoring/stream_progress`` every ``flush_interval_s`` seconds. Writing in
small batches off the listener thread keeps the listener fast (Spark delivers
events on a single thread, so a slow listener delays every other one) and
avoids a tiny Delta commit per micro-batch.

Monitoring must never take the pipeline down: a failed flush is logged, the
rows are kept for the next attempt, and the buffer is capped.
"""

from __future__ import annotations

import atexit
import threading
from collections import deque
from collections.abc import Callable

from .observability import PROGRESS_DDL, as_tuple, lifecycle_row, parse_ts, progress_to_row

MAX_BUFFERED_ROWS = 50_000


class ProgressRecorder:
    """Turns listener callbacks into rows and hands them to ``write_rows`` in batches.

    Spark-free so it can be tested with plain objects; ``write_rows`` receives a
    list of row dicts.
    """

    def __init__(self, job: str, write_rows: Callable[[list[dict]], None], max_rows: int = MAX_BUFFERED_ROWS):
        self.job = job
        self._write_rows = write_rows
        self._buffer: deque[dict] = deque(maxlen=max_rows)
        self._lock = threading.Lock()
        self._names: dict[str, str] = {}
        self.dropped_on_failure = 0

    # Listener callbacks ---------------------------------------------------------

    def on_started(self, query_id: str, run_id: str, name: str | None, timestamp: str | None) -> None:
        if name:
            self._names[query_id] = name
        self._add(lifecycle_row(self.job, "started", query_id, run_id, name, at=parse_ts(timestamp)))

    def on_progress(self, progress_json: str) -> None:
        row = progress_to_row(progress_json, self.job)
        if row["query_id"] and row["query_name"] != row["query_id"]:
            self._names[row["query_id"]] = row["query_name"]
        self._add(row)

    def on_idle(self, query_id: str, run_id: str, timestamp: str | None) -> None:
        """Spark 3.5+ reports an idle query (no new data) instead of an empty progress."""
        self._add(
            lifecycle_row(
                self.job, "idle", query_id, run_id, self._names.get(query_id), at=parse_ts(timestamp)
            )
        )

    def on_terminated(self, query_id: str, run_id: str, exception: str | None) -> None:
        self._add(
            lifecycle_row(
                self.job, "terminated", query_id, run_id, self._names.get(query_id), error=exception
            )
        )
        # A failing query is about to bring the job down; get its last words out now.
        self.flush()

    # Buffering --------------------------------------------------------------------

    def _add(self, row: dict) -> None:
        with self._lock:
            self._buffer.append(row)

    def pending(self) -> int:
        with self._lock:
            return len(self._buffer)

    def flush(self) -> int:
        """Write everything buffered so far. Returns the number of rows written."""
        with self._lock:
            rows = list(self._buffer)
            self._buffer.clear()
        if not rows:
            return 0
        try:
            self._write_rows(rows)
            return len(rows)
        except Exception as exc:  # monitoring must never take the pipeline down
            print(f"[monitor] could not write {len(rows)} progress rows: {exc}", flush=True)
            with self._lock:
                room = self._buffer.maxlen - len(self._buffer)
                keep = rows[-room:] if room > 0 else []
                self.dropped_on_failure += len(rows) - len(keep)
                self._buffer.extendleft(reversed(keep))
            return 0


class PeriodicFlusher:
    """Calls ``recorder.flush()`` every ``interval_s`` on a daemon thread, and once at exit."""

    def __init__(self, recorder: ProgressRecorder, interval_s: float):
        self.recorder = recorder
        self.interval_s = interval_s
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="progress-flusher", daemon=True)

    def start(self) -> PeriodicFlusher:
        self._thread.start()
        atexit.register(self.stop)
        return self

    def _run(self) -> None:
        while not self._stop.wait(self.interval_s):
            self.recorder.flush()

    def stop(self) -> None:
        if not self._stop.is_set():
            self._stop.set()
            self.recorder.flush()


def delta_writer(spark, path: str) -> Callable[[list[dict]], None]:
    """A ``write_rows`` function that appends rows to the Delta table at ``path``."""

    def write(rows: list[dict]) -> None:
        df = spark.createDataFrame([as_tuple(r) for r in rows], schema=PROGRESS_DDL)
        # Blind appends from several jobs never conflict in Delta.
        df.write.format("delta").mode("append").partitionBy("progress_date").save(path)

    return write


def make_listener(recorder: ProgressRecorder):
    """Wrap a recorder in a PySpark ``StreamingQueryListener``."""
    from pyspark.sql.streaming import StreamingQueryListener

    class _ProgressListener(StreamingQueryListener):
        def onQueryStarted(self, event):
            recorder.on_started(str(event.id), str(event.runId), event.name, event.timestamp)

        def onQueryProgress(self, event):
            recorder.on_progress(event.progress.json)

        def onQueryIdle(self, event):
            recorder.on_idle(str(event.id), str(event.runId), event.timestamp)

        def onQueryTerminated(self, event):
            recorder.on_terminated(str(event.id), str(event.runId), event.exception)

    return _ProgressListener()


def start_monitoring(spark, job: str, path: str, flush_interval_s: float = 30) -> PeriodicFlusher:
    """Record progress of every streaming query in this Spark application to ``path``.

    Call before starting the queries so their start events are captured too.
    """
    recorder = ProgressRecorder(job, delta_writer(spark, path))
    spark.streams.addListener(make_listener(recorder))
    print(f"[monitor] recording stream progress for '{job}' to {path}", flush=True)
    return PeriodicFlusher(recorder, flush_interval_s).start()
