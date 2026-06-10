"""
Empadra Kafka Messaging Abstraction
Async producer/consumer over aiokafka with retry, dead-letter queue, and Prometheus metrics.

Key design decisions:
- Producer uses enable_idempotence=True for exactly-once semantics
- Consumer uses manual offset commit (enable_auto_commit=False) — commit only after processing
- topic_pattern uses Java regex syntax (aiokafka) — NOT MQTT wildcards (#/+)
- DLQ routing on handler exceptions — bad messages never block the consumer
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncGenerator, Callable, Coroutine
from dataclasses import dataclass, field
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError, KafkaError
from prometheus_client import Counter, Gauge, Histogram
from pydantic import BaseModel
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

import structlog

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

MESSAGES_PRODUCED = Counter(
    "empadra_kafka_messages_produced_total",
    "Total messages produced",
    ["topic", "service"],
)
MESSAGES_CONSUMED = Counter(
    "empadra_kafka_messages_consumed_total",
    "Total messages consumed",
    ["topic", "service", "consumer_group"],
)
PRODUCE_ERRORS = Counter(
    "empadra_kafka_produce_errors_total",
    "Total produce errors",
    ["topic", "service"],
)
CONSUMER_LAG = Gauge(
    "empadra_kafka_consumer_lag",
    "Consumer group lag",
    ["topic", "consumer_group"],
)
PRODUCE_LATENCY = Histogram(
    "empadra_kafka_produce_latency_seconds",
    "Produce latency",
    ["topic"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0],
)
DLQ_MESSAGES = Counter(
    "empadra_kafka_dlq_messages_total",
    "Messages routed to DLQ",
    ["original_topic"],
)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class KafkaConfig:
    bootstrap_servers:        str       = "localhost:9092"
    security_protocol:        str       = "PLAINTEXT"
    sasl_mechanism:           str | None = None
    sasl_username:            str | None = None
    sasl_password:            str | None = None
    # Producer
    producer_acks:            str       = "all"
    producer_max_batch_size:  int       = 65536
    producer_linger_ms:       int       = 5
    producer_compression_type: str      = "lz4"
    # Consumer
    consumer_auto_offset_reset: str     = "earliest"
    consumer_enable_auto_commit: bool   = False   # always manual commit
    consumer_max_poll_records:   int    = 500
    consumer_session_timeout_ms: int    = 30000
    # DLQ
    dlq_topic_suffix:         str       = ".dlq"
    enable_dlq:               bool      = True


# ---------------------------------------------------------------------------
# Message envelope
# ---------------------------------------------------------------------------

@dataclass
class KafkaMessage:
    topic:        str
    key:          bytes | None
    value:        bytes
    headers:      list[tuple[str, bytes]] = field(default_factory=list)
    partition:    int | None = None
    offset:       int | None = None
    timestamp_ms: int | None = None

    def decode_value(self) -> dict[str, Any]:
        return json.loads(self.value.decode("utf-8"))

    def decode_key(self) -> str | None:
        return self.key.decode("utf-8") if self.key else None


# ---------------------------------------------------------------------------
# Producer
# ---------------------------------------------------------------------------

class EmpadraProducer:
    """
    Idempotent async Kafka producer.
    Retries on KafkaConnectionError with exponential back-off.
    """

    def __init__(self, config: KafkaConfig, service_name: str = "unknown") -> None:
        self._config = config
        self._service_name = service_name
        self._producer: AIOKafkaProducer | None = None
        self._started = False

    async def start(self) -> None:
        kwargs: dict[str, Any] = {
            "bootstrap_servers":  self._config.bootstrap_servers,
            "acks":               self._config.producer_acks,
            "compression_type":   self._config.producer_compression_type,
            "max_batch_size":     self._config.producer_max_batch_size,
            "linger_ms":          self._config.producer_linger_ms,
            "enable_idempotence": True,
        }
        if self._config.sasl_mechanism:
            kwargs.update(
                security_protocol=self._config.security_protocol,
                sasl_mechanism=self._config.sasl_mechanism,
                sasl_plain_username=self._config.sasl_username,
                sasl_plain_password=self._config.sasl_password,
            )
        self._producer = AIOKafkaProducer(**kwargs)
        await self._producer.start()
        self._started = True
        log.info("Kafka producer started", bootstrap=self._config.bootstrap_servers)

    async def stop(self) -> None:
        if self._producer and self._started:
            await self._producer.stop()
            self._started = False

    @retry(
        retry=retry_if_exception_type(KafkaConnectionError),
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=0.1, min=0.1, max=10),
    )
    async def send(
        self,
        topic:   str,
        value:   dict[str, Any] | BaseModel,
        key:     str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        if not self._producer:
            raise RuntimeError("EmpadraProducer not started — call await producer.start()")

        raw_value: bytes = (
            value.model_dump_json().encode("utf-8")
            if isinstance(value, BaseModel)
            else json.dumps(value, default=str).encode("utf-8")
        )
        raw_key     = key.encode("utf-8") if key else None
        raw_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]

        try:
            t0 = time.monotonic()
            await self._producer.send_and_wait(
                topic, value=raw_value, key=raw_key, headers=raw_headers
            )
            PRODUCE_LATENCY.labels(topic=topic).observe(time.monotonic() - t0)
            MESSAGES_PRODUCED.labels(topic=topic, service=self._service_name).inc()
        except KafkaError as exc:
            PRODUCE_ERRORS.labels(topic=topic, service=self._service_name).inc()
            log.error("Kafka produce error", topic=topic, error=str(exc))
            raise

    async def send_batch(
        self,
        topic:    str,
        messages: list[dict[str, Any] | BaseModel],
    ) -> None:
        await asyncio.gather(*[self.send(topic, msg) for msg in messages])

    async def __aenter__(self) -> "EmpadraProducer":
        await self.start()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.stop()


# ---------------------------------------------------------------------------
# Consumer
# ---------------------------------------------------------------------------

MessageHandler = Callable[[KafkaMessage], Coroutine[Any, Any, None]]


class EmpadraConsumer:
    """
    Async Kafka consumer.

    Supports both explicit topic list and Java-regex pattern subscription.
    Use topic_pattern (Java regex) for dynamic topic discovery — e.g.:
        "^empadra\\.v1\\..+\\._historian\\..+"
    Do NOT use MQTT wildcards (# or +) — aiokafka is Kafka, not MQTT.
    """

    def __init__(
        self,
        topics:         list[str],
        group_id:       str,
        config:         KafkaConfig,
        service_name:   str = "unknown",
        topic_pattern:  str | None = None,   # Java regex for pattern subscription
    ) -> None:
        if not topics and not topic_pattern:
            raise ValueError("EmpadraConsumer requires either topics or topic_pattern")
        self._topics        = topics
        self._group_id      = group_id
        self._config        = config
        self._service_name  = service_name
        self._topic_pattern = topic_pattern
        self._consumer: AIOKafkaConsumer | None = None
        self._dlq_producer: EmpadraProducer | None = None
        self._running = False

    async def start(self) -> None:
        kwargs: dict[str, Any] = {
            "bootstrap_servers":   self._config.bootstrap_servers,
            "group_id":            self._group_id,
            "auto_offset_reset":   self._config.consumer_auto_offset_reset,
            "enable_auto_commit":  self._config.consumer_enable_auto_commit,
            "max_poll_records":    self._config.consumer_max_poll_records,
            "session_timeout_ms":  self._config.consumer_session_timeout_ms,
        }
        if self._topic_pattern:
            self._consumer = AIOKafkaConsumer(pattern=self._topic_pattern, **kwargs)
        else:
            self._consumer = AIOKafkaConsumer(*self._topics, **kwargs)

        await self._consumer.start()

        if self._config.enable_dlq:
            self._dlq_producer = EmpadraProducer(self._config, self._service_name)
            await self._dlq_producer.start()

        self._running = True
        log.info(
            "Kafka consumer started",
            topics=self._topics or f"pattern={self._topic_pattern}",
            group_id=self._group_id,
        )

    async def stop(self) -> None:
        self._running = False
        if self._consumer:
            await self._consumer.stop()
        if self._dlq_producer:
            await self._dlq_producer.stop()

    async def stream(self) -> AsyncGenerator[KafkaMessage, None]:
        if not self._consumer:
            raise RuntimeError("EmpadraConsumer not started")
        async for record in self._consumer:
            yield KafkaMessage(
                topic=record.topic,
                key=record.key,
                value=record.value,
                partition=record.partition,
                offset=record.offset,
                timestamp_ms=record.timestamp,
            )
            MESSAGES_CONSUMED.labels(
                topic=record.topic,
                service=self._service_name,
                consumer_group=self._group_id,
            ).inc()

    async def run_with_handler(
        self,
        handler:       MessageHandler,
        error_handler: MessageHandler | None = None,
    ) -> None:
        """Process messages with handler; route failures to DLQ."""
        async for msg in self.stream():
            try:
                await handler(msg)
                if self._consumer:
                    await self._consumer.commit()
            except Exception as exc:
                log.error(
                    "Message handler error",
                    topic=msg.topic,
                    offset=msg.offset,
                    error=str(exc),
                )
                await self._send_to_dlq(msg, str(exc))
                if error_handler:
                    await error_handler(msg)

    async def _send_to_dlq(self, msg: KafkaMessage, error: str) -> None:
        if not self._dlq_producer:
            return
        dlq_topic = msg.topic + self._config.dlq_topic_suffix
        await self._dlq_producer.send(
            dlq_topic,
            {
                "original_topic": msg.topic,
                "original_offset": msg.offset,
                "original_partition": msg.partition,
                "error": error,
                "value": msg.value.decode("utf-8", errors="replace"),
            },
        )
        DLQ_MESSAGES.labels(original_topic=msg.topic).inc()
        log.warning("Message routed to DLQ", original_topic=msg.topic, dlq_topic=dlq_topic)

    async def __aenter__(self) -> "EmpadraConsumer":
        await self.start()
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.stop()
