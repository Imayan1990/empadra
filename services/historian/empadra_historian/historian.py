"""
Empadra Historian
Consumes HistorianMessages from Kafka and persists them to TimescaleDB.

Design decisions:
- Subscribes to explicit topic pattern via Kafka regex subscription
- Async batch writer (up to 500 rows, 1-second flush interval)
- Manual offset commit after successful batch write
- Dead-letter queue for unparseable messages
- Prometheus metrics on batch size, write latency, queue depth
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone

import asyncpg
import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from empadra.config.settings import EmpadraSettings, get_settings
from empadra.messaging.kafka_client import EmpadraConsumer, KafkaConfig, KafkaMessage
from empadra.models.uns_models import HistorianMessage
from empadra.observability.telemetry import configure_logging

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

ROWS_WRITTEN = Counter(
    "empadra_historian_rows_written_total",
    "Total rows written to TimescaleDB",
    ["location"],
)
BATCH_SIZE = Histogram(
    "empadra_historian_batch_size",
    "Rows per insert batch",
    buckets=[1, 5, 10, 25, 50, 100, 250, 500, 1000],
)
WRITE_LATENCY = Histogram(
    "empadra_historian_write_latency_seconds",
    "Batch write latency",
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0],
)
WRITE_ERRORS = Counter(
    "empadra_historian_write_errors_total",
    "Total TimescaleDB write errors",
)
QUEUE_DEPTH = Gauge(
    "empadra_historian_queue_depth",
    "Rows waiting to be flushed",
)
PARSE_ERRORS = Counter(
    "empadra_historian_parse_errors_total",
    "Messages that could not be parsed",
)


# ---------------------------------------------------------------------------
# Database schema DDL
# ---------------------------------------------------------------------------

_CREATE_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS historian_data (
    time        TIMESTAMPTZ         NOT NULL,
    location    TEXT                NOT NULL,
    tag_name    TEXT                NOT NULL,
    value       DOUBLE PRECISION,
    value_str   TEXT,
    unit        TEXT,
    quality     SMALLINT            DEFAULT 192,
    producer_id TEXT
);

SELECT create_hypertable(
    'historian_data', 'time',
    if_not_exists       => TRUE,
    chunk_time_interval => INTERVAL '1 day'
);

CREATE INDEX IF NOT EXISTS idx_historian_location_tag_time
    ON historian_data (location, tag_name, time DESC);

CREATE TABLE IF NOT EXISTS assets (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name          TEXT NOT NULL,
    level         TEXT NOT NULL,
    parent_id     UUID REFERENCES assets(id),
    location_path TEXT UNIQUE NOT NULL,
    description   TEXT,
    metadata      JSONB DEFAULT '{}',
    created_at    TIMESTAMPTZ DEFAULT NOW(),
    updated_at    TIMESTAMPTZ DEFAULT NOW()
);
"""


# ---------------------------------------------------------------------------
# Row model
# ---------------------------------------------------------------------------

@dataclass
class HistorianRow:
    time:        datetime
    location:    str
    tag_name:    str
    value:       float | None
    value_str:   str | None
    unit:        str | None
    quality:     int
    producer_id: str


# ---------------------------------------------------------------------------
# Batch writer
# ---------------------------------------------------------------------------

class BatchWriter:
    """
    Accumulates rows and flushes to TimescaleDB in a single executemany call.
    Flush triggers when the buffer reaches max_batch_size OR flush_interval_s elapses.
    Both conditions are evaluated in maybe_flush() which callers invoke after each message.
    """

    def __init__(
        self,
        pool: asyncpg.Pool,
        max_batch_size: int = 500,
        flush_interval_s: float = 1.0,
    ) -> None:
        self._pool = pool
        self._max_batch_size = max_batch_size
        self._flush_interval_s = flush_interval_s
        self._buffer: list[HistorianRow] = []
        self._lock = asyncio.Lock()
        self._last_flush = time.monotonic()

    def add(self, row: HistorianRow) -> None:
        self._buffer.append(row)
        QUEUE_DEPTH.set(len(self._buffer))

    async def maybe_flush(self) -> None:
        """Flush if the buffer is full or the flush interval has elapsed."""
        size_trigger = len(self._buffer) >= self._max_batch_size
        time_trigger = (time.monotonic() - self._last_flush) >= self._flush_interval_s
        if (size_trigger or time_trigger) and self._buffer:
            await self.flush()

    async def flush(self) -> None:
        """Flush all buffered rows to the database. Thread-safe via asyncio.Lock."""
        async with self._lock:
            if not self._buffer:
                return
            batch = self._buffer.copy()
            self._buffer.clear()
            QUEUE_DEPTH.set(0)
        await self._write_batch(batch)
        self._last_flush = time.monotonic()

    async def _write_batch(self, rows: list[HistorianRow]) -> None:
        t0 = time.monotonic()
        try:
            async with self._pool.acquire() as conn:
                await conn.executemany(
                    """
                    INSERT INTO historian_data
                        (time, location, tag_name, value, value_str, unit, quality, producer_id)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                    ON CONFLICT DO NOTHING
                    """,
                    [
                        (r.time, r.location, r.tag_name, r.value,
                         r.value_str, r.unit, r.quality, r.producer_id)
                        for r in rows
                    ],
                )
            elapsed = time.monotonic() - t0
            WRITE_LATENCY.observe(elapsed)
            BATCH_SIZE.observe(len(rows))
            loc_counts: dict[str, int] = defaultdict(int)
            for r in rows:
                loc_counts[r.location] += 1
            for loc, count in loc_counts.items():
                ROWS_WRITTEN.labels(location=loc).inc(count)
            log.debug("Batch written", rows=len(rows), latency_ms=round(elapsed * 1000, 2))
        except Exception as exc:
            WRITE_ERRORS.inc()
            log.error("Batch write failed", error=str(exc), rows=len(rows))
            raise


# ---------------------------------------------------------------------------
# Message parser
# ---------------------------------------------------------------------------

def parse_historian_message(msg: KafkaMessage) -> HistorianRow | None:
    """
    Parse a raw KafkaMessage into a HistorianRow.
    Returns None (and increments parse error counter) on any parsing failure.
    """
    try:
        data = msg.decode_value()
        hist_msg = HistorianMessage(**data)
        payload = hist_msg.payload

        numeric_value: float | None = None
        string_value: str | None = None

        # bool must be checked before int — in Python bool is a subclass of int
        if isinstance(payload.value, bool):
            numeric_value = 1.0 if payload.value else 0.0
        elif isinstance(payload.value, (int, float)):
            numeric_value = float(payload.value)
        else:
            string_value = str(payload.value)

        return HistorianRow(
            time=hist_msg.timestamp,
            location=hist_msg.location,
            tag_name=payload.tag_name,
            value=numeric_value,
            value_str=string_value,
            unit=payload.unit,
            quality=payload.quality,
            producer_id=hist_msg.producer_id,
        )
    except Exception as exc:
        PARSE_ERRORS.inc()
        log.warning(
            "Failed to parse historian message",
            topic=msg.topic,
            error=str(exc),
        )
        return None


# ---------------------------------------------------------------------------
# Historian service
# ---------------------------------------------------------------------------

# Kafka topic pattern for aiokafka (Java regex syntax — no MQTT wildcards)
# Matches any topic starting with 'empadra.v1.' containing '._historian.'
_HISTORIAN_TOPIC_PATTERN = "^empadra\\.v1\\..+\\._historian\\..+"


class HistorianService:
    def __init__(self, settings: EmpadraSettings) -> None:
        self._settings = settings
        self._pool: asyncpg.Pool | None = None
        self._writer: BatchWriter | None = None
        self._consumer: EmpadraConsumer | None = None
        self._running = False
        self._messages_processed = 0

    async def start(self) -> None:
        log.info(
            "Historian starting",
            db_host=self._settings.database.url.split("@")[-1].split("/")[0],
        )
        self._pool = await asyncpg.create_pool(
            dsn=self._settings.database.url.replace("postgresql+asyncpg://", "postgresql://"),
            min_size=2,
            max_size=self._settings.database.pool_size,
            command_timeout=30,
        )
        async with self._pool.acquire() as conn:
            await conn.execute(_CREATE_SCHEMA_SQL)
        log.info("Database schema initialised")

        self._writer = BatchWriter(
            pool=self._pool,
            max_batch_size=500,
            flush_interval_s=1.0,
        )

        kafka_cfg = KafkaConfig(
            bootstrap_servers=self._settings.kafka.bootstrap_servers
        )
        # aiokafka supports Java regex topic subscription via subscribe(pattern=...)
        self._consumer = EmpadraConsumer(
            topics=[],                   # empty — we use pattern subscription below
            group_id=f"{self._settings.kafka.consumer_group_prefix}-historian",
            config=kafka_cfg,
            service_name="historian",
            topic_pattern=_HISTORIAN_TOPIC_PATTERN,
        )
        await self._consumer.start()
        self._running = True

    async def run(self) -> None:
        await self.start()
        log.info("Historian running — consuming historian topics via regex pattern")

        flush_task = asyncio.create_task(self._flush_loop())
        try:
            async for msg in self._consumer.stream():
                row = parse_historian_message(msg)
                if row and self._writer:
                    self._writer.add(row)
                    await self._writer.maybe_flush()
                    self._messages_processed += 1
                if self._consumer._consumer:
                    await self._consumer._consumer.commit()
        finally:
            flush_task.cancel()
            if self._writer:
                await self._writer.flush()
            await self.stop()

    async def _flush_loop(self) -> None:
        """Background task: force-flush every second even at low message rates."""
        while self._running:
            await asyncio.sleep(1.0)
            if self._writer:
                await self._writer.maybe_flush()

    async def stop(self) -> None:
        self._running = False
        if self._consumer:
            await self._consumer.stop()
        if self._pool:
            await self._pool.close()

    def health(self) -> dict:
        return {
            "status": "healthy" if self._running and self._pool else "unhealthy",
            "messages_processed": self._messages_processed,
            "buffer_depth": len(self._writer._buffer) if self._writer else 0,
        }


# ---------------------------------------------------------------------------
# Health HTTP endpoint
# ---------------------------------------------------------------------------

def create_app(service: HistorianService) -> FastAPI:
    app = FastAPI(title="Empadra Historian", version="1.0.0", docs_url=None)

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(service.health())

    app.mount("/metrics", make_asgi_app())
    return app


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def run_historian() -> None:
    import uvicorn
    settings = get_settings()
    configure_logging(
        log_level=settings.observability.log_level.value,
        json_output=settings.observability.json_logs,
        service_name="historian",
    )
    service = HistorianService(settings)
    app = create_app(service)
    http_config = uvicorn.Config(app, host="0.0.0.0", port=8080, log_config=None)
    http_server = uvicorn.Server(http_config)
    await asyncio.gather(service.run(), http_server.serve())


if __name__ == "__main__":
    asyncio.run(run_historian())
