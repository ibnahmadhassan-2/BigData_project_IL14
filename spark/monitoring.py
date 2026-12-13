"""Export completed streaming batches without blocking either position query."""

import json
import logging
from datetime import datetime, timezone
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from time import monotonic

import psycopg2
from psycopg2.extras import Json
from pyspark.sql.streaming import StreamingQueryListener

HISTORY_QUERY = "il14_positions"
SERVING_QUERY = "il14_positions_postgres"
POSITION_QUERIES = {HISTORY_QUERY, SERVING_QUERY}
LOGGER = logging.getLogger(__name__)

CREATE_TABLE = """
    CREATE TABLE IF NOT EXISTS public.il14_pipeline_batches (
        query_id UUID NOT NULL,
        query_name TEXT NOT NULL,
        batch_id BIGINT NOT NULL,
        completed_at TIMESTAMPTZ NOT NULL,
        kafka_events BIGINT,
        kafka_backlog BIGINT,
        duration_ms INTEGER,
        rejected_records INTEGER,
        hudi_committed BOOLEAN,
        hudi_ms INTEGER,
        PRIMARY KEY (query_id, batch_id)
    );
    CREATE INDEX IF NOT EXISTS il14_pipeline_batches_recent
        ON public.il14_pipeline_batches (completed_at DESC);
    CREATE TABLE IF NOT EXISTS public.il14_pipeline_events (
        id BIGSERIAL PRIMARY KEY,
        query_name TEXT NOT NULL,
        kind TEXT NOT NULL,
        observed_at TIMESTAMPTZ NOT NULL,
        details JSONB NOT NULL
    );
    CREATE INDEX IF NOT EXISTS il14_pipeline_events_recent
        ON public.il14_pipeline_events (observed_at DESC);
    CREATE INDEX IF NOT EXISTS il14_pipeline_events_kind_recent
        ON public.il14_pipeline_events (kind, observed_at DESC);
"""
INSERT_BATCH = """
    INSERT INTO public.il14_pipeline_batches (
        query_id, query_name, batch_id, completed_at, kafka_events, kafka_backlog,
        duration_ms, rejected_records, hudi_committed, hudi_ms
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (query_id, batch_id) DO NOTHING
"""
INSERT_EVENT = """
    INSERT INTO public.il14_pipeline_events (query_name, kind, observed_at, details)
    VALUES (%s, %s, %s, %s)
"""


def offset_distance(first, last):
    """Count Kafka offset steps for all comparable partitions, or leave a gap."""
    if not isinstance(first, dict) or not isinstance(last, dict):
        return None
    if not first or first.keys() != last.keys():
        return None

    distance = 0
    for topic, start in first.items():
        end = last[topic]
        if not isinstance(start, dict) or not isinstance(end, dict) or not start or start.keys() != end.keys():
            return None
        for partition, offset in start.items():
            high = end[partition]
            if not isinstance(offset, int) or not isinstance(high, int) or offset < 0 or high < offset:
                return None
            distance += high - offset
    return distance


def progress_rows(progress):
    for source in progress["sources"]:
        start, end, latest = (source.get(key) for key in ("startOffset", "endOffset", "latestOffset"))
        yield offset_distance(start, end), offset_distance(end, latest)


class PipelineMonitor(StreamingQueryListener):
    def __init__(self, db_config):
        super().__init__()
        self.db_config = db_config
        self.queue = Queue(maxsize=256)
        self.history = {}
        self.runs = {}
        self.last_idle = {}
        self.lock = Lock()
        self.closed = Event()
        self.thread = Thread(target=self._export, name="pipeline-metrics", daemon=True)
        self.thread.start()

    def record_history(self, batch_id, rejected, hudi_committed, hudi_ms):
        with self.lock:
            self.history[batch_id] = (rejected, hudi_committed, hudi_ms)
            if len(self.history) > 256:
                self.history.pop(next(iter(self.history)))

    def record_event(self, query, kind, details=None, at=None):
        try:
            self.queue.put_nowait((INSERT_EVENT, (query, kind, at or datetime.now(timezone.utc), Json(details or {}))))
        except Full:
            LOGGER.warning("Pipeline metrics queue is full (%s)", kind)

    def postgres_failed(self, routes):
        self.record_event(SERVING_QUERY, "postgres_publish_failed", {"routes": routes})

    def postgres_published(self, accepted, timestamp_types, reached_sink, available):
        latencies = []
        for vehicle_id, route, kafka_at in accepted:
            if kafka_at is None or kafka_at > reached_sink:
                continue
            timestamp_type = timestamp_types[vehicle_id]
            if timestamp_type in (0, 1):
                latencies.append({
                    "route": route,
                    "basis": "broker" if timestamp_type == 1 else "producer",
                    "elapsedMs": round((available - kafka_at).total_seconds() * 1000),
                    "beforePublishMs": round((reached_sink - kafka_at).total_seconds() * 1000),
                })
        routes = sorted({route for _, route, _ in accepted})
        self.record_event(SERVING_QUERY, "postgres_published", {"routes": routes, "latencies": latencies}, available)

    def onQueryStarted(self, event):
        if event.name not in POSITION_QUERIES:
            return
        with self.lock:
            self.runs[event.runId] = event.name
        self.record_event(event.name, "started")

    def onQueryIdle(self, event):
        now = monotonic()
        with self.lock:
            name = self.runs.get(event.runId)
            if name is None or now - self.last_idle.get(event.runId, now - 20) < 15:
                return
            self.last_idle[event.runId] = now
        self.record_event(name, "idle")

    def onQueryTerminated(self, event):
        with self.lock:
            name = self.runs.pop(event.runId, None)
            self.last_idle.pop(event.runId, None)
        if name is not None:
            self.record_event(name, "stream_failed" if event.exception else "stopped")

    def onQueryProgress(self, event):
        progress = event.progress
        if progress.name not in POSITION_QUERIES or self.closed.is_set():
            return

        try:
            sample = json.loads(progress.json)
            # Both position queries subscribe to one Kafka source.
            (events, backlog), = progress_rows(sample)
            details = (None, None, None)
            if progress.name == HISTORY_QUERY:
                with self.lock:
                    details = self.history.pop(progress.batchId, details)
            self.queue.put_nowait((INSERT_BATCH, (
                str(progress.id), progress.name, progress.batchId, datetime.now(timezone.utc),
                events, backlog, sample["durationMs"].get("triggerExecution"), *details,
            )))
        except Full:
            LOGGER.warning("Pipeline metrics queue is full")
        except (AttributeError, KeyError, TypeError, ValueError):
            LOGGER.warning("Unexpected Spark progress payload for %s", progress.name, exc_info=True)

    def close(self):
        self.closed.set()
        self.thread.join(timeout=2)

    def _export(self):
        connection = None
        next_cleanup = 0
        while not self.closed.is_set() or not self.queue.empty():
            try:
                statement, sample = self.queue.get(timeout=0.5)
            except Empty:
                continue
            try:
                if connection is None:
                    connection = psycopg2.connect(
                        **self.db_config, connect_timeout=3, options="-c statement_timeout=3000",
                    )
                    with connection, connection.cursor() as cursor:
                        cursor.execute(CREATE_TABLE)
                with connection, connection.cursor() as cursor:
                    cursor.execute(statement, sample)
                    timestamp = datetime.now(timezone.utc).timestamp()
                    if timestamp >= next_cleanup:
                        cursor.execute(
                            "DELETE FROM public.il14_pipeline_batches "
                            "WHERE completed_at < now() - interval '48 hours';"
                            "DELETE FROM public.il14_pipeline_events "
                            "WHERE observed_at < now() - interval '48 hours'"
                        )
                        next_cleanup = timestamp + 3600
            except psycopg2.Error as error:
                LOGGER.warning("Pipeline sample could not be stored (%s)", error.pgcode or type(error).__name__)
                if connection is not None:
                    connection.close()
                    connection = None
                # Drop this sample and keep streaming independently of metrics storage.
                if self.closed.wait(3):
                    break
        if connection is not None:
            connection.close()
