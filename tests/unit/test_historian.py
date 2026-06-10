"""
Unit tests for Empadra Historian service.
Tests batch writer logic, message parsing, and DB interactions.
"""

import pytest
import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call
from contextlib import asynccontextmanager

from empadra_historian.historian import (
    BatchWriter,
    HistorianRow,
    HistorianService,
    parse_historian_message,
)
from empadra.messaging.kafka_client import KafkaMessage
from empadra.models.uns_models import HistorianMessage, HistorianPayload
from empadra.config.settings import override_settings, Environment


def make_historian_kafka_message(
    location: str = "corp.site",
    tag_name: str = "temperature",
    value: float = 25.0,
    unit: str = "°C",
) -> KafkaMessage:
    msg = HistorianMessage(
        location=location,
        producer_id="test-gateway",
        payload=HistorianPayload(
            tag_name=tag_name,
            value=value,
            unit=unit,
        ),
    )
    return KafkaMessage(
        topic=msg.kafka_topic,
        key=location.encode(),
        value=msg.model_dump_json().encode(),
    )


def make_mock_pool(executemany_side_effect=None):
    """Build a correctly structured asyncpg pool mock."""
    mock_conn = AsyncMock()
    if executemany_side_effect:
        mock_conn.executemany = AsyncMock(side_effect=executemany_side_effect)
    else:
        mock_conn.executemany = AsyncMock(return_value=None)

    mock_pool = MagicMock()

    @asynccontextmanager
    async def acquire_ctx():
        yield mock_conn

    mock_pool.acquire = acquire_ctx
    return mock_pool, mock_conn


class TestParseHistorianMessage:
    def test_parse_valid_float_message(self):
        kafka_msg = make_historian_kafka_message(value=95.3)
        row = parse_historian_message(kafka_msg)

        assert row is not None
        assert row.location == "corp.site"
        assert row.tag_name == "temperature"
        assert row.value == 95.3
        assert row.value_str is None
        assert row.unit == "°C"
        assert row.quality == 192

    def test_parse_boolean_as_float(self):
        kafka_msg = make_historian_kafka_message(value=True)  # type: ignore
        row = parse_historian_message(kafka_msg)
        assert row is not None
        assert row.value == 1.0

    def test_parse_integer_as_float(self):
        kafka_msg = make_historian_kafka_message(value=1500)  # type: ignore
        row = parse_historian_message(kafka_msg)
        assert row is not None
        assert row.value == 1500.0

    def test_parse_string_value(self):
        msg = HistorianMessage(
            location="corp.site",
            payload=HistorianPayload(tag_name="state", value="RUNNING"),
        )
        kafka_msg = KafkaMessage(
            topic=msg.kafka_topic,
            key=b"key",
            value=msg.model_dump_json().encode(),
        )
        row = parse_historian_message(kafka_msg)
        assert row is not None
        assert row.value is None
        assert row.value_str == "RUNNING"

    def test_parse_malformed_json_returns_none(self):
        kafka_msg = KafkaMessage(
            topic="test.topic",
            key=b"key",
            value=b"not json {{{",
        )
        row = parse_historian_message(kafka_msg)
        assert row is None

    def test_parse_timestamp_correct(self):
        kafka_msg = make_historian_kafka_message()
        row = parse_historian_message(kafka_msg)
        assert row is not None
        assert isinstance(row.time, datetime)
        assert row.time.tzinfo == timezone.utc

    def test_parse_producer_id_preserved(self):
        kafka_msg = make_historian_kafka_message()
        row = parse_historian_message(kafka_msg)
        assert row is not None
        assert row.producer_id == "test-gateway"


class TestBatchWriter:
    def _make_row(self, tag: str = "temp", value: float = 25.0) -> HistorianRow:
        return HistorianRow(
            time=datetime.now(timezone.utc),
            location="corp.site",
            tag_name=tag,
            value=value,
            value_str=None,
            unit="°C",
            quality=192,
            producer_id="test",
        )

    @pytest.mark.asyncio
    async def test_add_increments_buffer(self):
        pool, _ = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=100)
        writer.add(self._make_row())
        assert len(writer._buffer) == 1

    @pytest.mark.asyncio
    async def test_flush_clears_buffer(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=100)
        for i in range(5):
            writer.add(self._make_row(tag=f"tag_{i}", value=float(i)))

        assert len(writer._buffer) == 5
        await writer.flush()
        assert len(writer._buffer) == 0

    @pytest.mark.asyncio
    async def test_flush_calls_executemany(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=100)
        writer.add(self._make_row("temp1", 10.0))
        writer.add(self._make_row("temp2", 20.0))
        await writer.flush()

        conn.executemany.assert_called_once()
        args = conn.executemany.call_args[0]
        assert len(args[1]) == 2  # 2 rows passed

    @pytest.mark.asyncio
    async def test_flush_empty_buffer_no_db_call(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool)
        await writer.flush()  # Nothing in buffer
        conn.executemany.assert_not_called()

    @pytest.mark.asyncio
    async def test_maybe_flush_triggers_on_max_size(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=3, flush_interval_s=9999)
        for i in range(3):
            writer.add(self._make_row(tag=f"t{i}"))
        await writer.maybe_flush()
        conn.executemany.assert_called_once()

    @pytest.mark.asyncio
    async def test_maybe_flush_does_not_trigger_below_threshold(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=10, flush_interval_s=9999)
        for i in range(3):
            writer.add(self._make_row(tag=f"t{i}"))
        await writer.maybe_flush()
        conn.executemany.assert_not_called()

    @pytest.mark.asyncio
    async def test_write_error_raises(self):
        pool, conn = make_mock_pool(
            executemany_side_effect=Exception("DB connection refused")
        )
        writer = BatchWriter(pool=pool)
        writer.add(self._make_row())
        with pytest.raises(Exception, match="DB connection refused"):
            await writer.flush()

    @pytest.mark.asyncio
    async def test_multiple_flushes(self):
        pool, conn = make_mock_pool()
        writer = BatchWriter(pool=pool, max_batch_size=100)
        writer.add(self._make_row("t1"))
        await writer.flush()
        writer.add(self._make_row("t2"))
        await writer.flush()
        assert conn.executemany.call_count == 2


class TestHistorianService:
    def _make_settings(self):
        return override_settings(
            env=Environment.TEST,
            kafka={"bootstrap_servers": "localhost:9092"},
            database={"url": "postgresql+asyncpg://test:test@localhost:5432/test"},
        )

    def test_health_unhealthy_before_start(self):
        settings = self._make_settings()
        service = HistorianService(settings)
        h = service.health()
        assert h["status"] == "unhealthy"

    def test_health_shape(self):
        settings = self._make_settings()
        service = HistorianService(settings)
        h = service.health()
        assert "status" in h
        assert "messages_processed" in h
        assert "buffer_depth" in h

    def test_initial_messages_processed_zero(self):
        settings = self._make_settings()
        service = HistorianService(settings)
        assert service._messages_processed == 0

    def test_health_buffer_depth_zero_before_start(self):
        settings = self._make_settings()
        service = HistorianService(settings)
        assert service.health()["buffer_depth"] == 0
