"""
Empadra Shared Data Models
Pydantic v2 schemas for the Unified Namespace (UNS) message contracts.

Topic structure: empadra.v1.<enterprise>.<site>[.<area>[.<line>[.<workstation>]]].<schema>.<tag>

ISA-95 hierarchy: Enterprise → Site → Area → Line → Workstation
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field, field_validator, model_validator


# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------

class DataSchema(str, Enum):
    """Supported UNS data contract schemas."""
    HISTORIAN  = "_historian"
    ANALYTICS  = "_analytics"
    COMMAND    = "_command"
    SYSTEM     = "_system"
    CUSTOM     = "_custom"


class DeviceProtocol(str, Enum):
    OPCUA      = "opcua"
    MODBUS_TCP = "modbus_tcp"
    MODBUS_RTU = "modbus_rtu"
    MQTT       = "mqtt"
    HTTP       = "http"
    SERIAL     = "serial"


class AlarmSeverity(str, Enum):
    INFO     = "info"
    WARNING  = "warning"
    CRITICAL = "critical"
    FATAL    = "fatal"


class HealthStatus(str, Enum):
    HEALTHY   = "healthy"
    DEGRADED  = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN   = "unknown"


class AnomalyType(str, Enum):
    POINT       = "point"
    CONTEXTUAL  = "contextual"
    COLLECTIVE  = "collective"


class ISA95Level(str, Enum):
    ENTERPRISE  = "enterprise"
    SITE        = "site"
    AREA        = "area"
    LINE        = "line"
    WORKSTATION = "workstation"


# ---------------------------------------------------------------------------
# Validators (shared)
# ---------------------------------------------------------------------------

_LOCATION_PART_RE = re.compile(r"^[a-zA-Z0-9_-]+$")


def _validate_location(v: str) -> str:
    """Validate ISA-95 dot-separated location path. 2–6 parts, alphanumeric+_-."""
    parts = v.split(".")
    if len(parts) < 2 or len(parts) > 6:
        raise ValueError(
            f"Location must have 2–6 dot-separated parts "
            f"(enterprise.site[.area[.line[.workstation]]]); got {len(parts)}"
        )
    for part in parts:
        if not _LOCATION_PART_RE.match(part):
            raise ValueError(
                f"Location part '{part}' contains invalid characters "
                "(only alphanumeric, underscore, hyphen allowed)"
            )
    return v


# ---------------------------------------------------------------------------
# Base message
# ---------------------------------------------------------------------------

class EmpadraMessage(BaseModel):
    """
    Base envelope for all Empadra UNS messages.

    NOTE: sub-classes declare `uns_schema` (not `schema`) to avoid shadowing
    Pydantic's internal `.schema()` class method.
    """
    message_id:     UUID = Field(default_factory=uuid4)
    timestamp_ms:   int  = Field(
        default_factory=lambda: int(datetime.now(timezone.utc).timestamp() * 1000),
        description="Unix epoch milliseconds (UTC)",
    )
    schema_version: str  = Field(default="1.0.0")
    producer_id:    str  = Field(default="unknown", description="Service that produced this message")

    @property
    def timestamp(self) -> datetime:
        """Return timestamp as a timezone-aware datetime (UTC)."""
        return datetime.fromtimestamp(self.timestamp_ms / 1000, tz=timezone.utc)

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Historian (time-series telemetry)
# ---------------------------------------------------------------------------

class HistorianPayload(BaseModel):
    """Single tag value — one message per tag per sample."""
    tag_name: str               = Field(..., min_length=1, max_length=128,
                                        description="ISA-95 qualified tag name")
    value:    float | int | str | bool = Field(..., description="Engineering value")
    unit:     str | None        = Field(default=None, description="Engineering unit, e.g. '°C', 'rpm', 'bar'")
    quality:  int               = Field(default=192, ge=0, le=255,
                                        description="OPC-UA quality code; 192=Good, 0=Bad")


class HistorianMessage(EmpadraMessage):
    """
    Time-series telemetry message.  One message = one tag value at one timestamp.
    Kafka topic: empadra.v1.<location>._historian.<tag_name>
    """
    uns_schema: DataSchema = Field(default=DataSchema.HISTORIAN, alias="schema")
    location:   str        = Field(..., description="ISA-95 dot-separated location path")
    payload:    HistorianPayload

    @field_validator("location")
    @classmethod
    def validate_location(cls, v: str) -> str:
        return _validate_location(v)

    @property
    def kafka_topic(self) -> str:
        """
        Build the canonical Kafka topic for this message.
        Dots are the separator throughout — no slashes.
        Example: empadra.v1.acme.berlin.assembly.line3._historian.temperature
        """
        return f"empadra.v1.{self.location}.{self.uns_schema.value}.{self.payload.tag_name}"

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Analytics / Anomaly
# ---------------------------------------------------------------------------

class AnomalyPayload(BaseModel):
    tag_name:        str
    detected_value:  float
    expected_range:  tuple[float, float]
    anomaly_type:    AnomalyType
    confidence_score: float = Field(..., ge=0.0, le=1.0)
    model_name:      str
    description:     str | None = None


class AnalyticsMessage(EmpadraMessage):
    """Analytics result. Kafka topic: empadra.v1.<location>._analytics.<analysis_type>"""
    uns_schema:    DataSchema = Field(default=DataSchema.ANALYTICS, alias="schema")
    location:      str
    analysis_type: str        = Field(..., description="e.g. 'anomaly_detection', 'oee_forecast'")
    payload:       dict[str, Any]

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Command / Actuation
# ---------------------------------------------------------------------------

class CommandPayload(BaseModel):
    tag_name:     str
    target_value: float | int | str | bool
    requested_by: str
    reason:       str | None = None


class CommandMessage(EmpadraMessage):
    """Write command to a device tag. Kafka topic: empadra.v1.<location>._command.<tag>"""
    uns_schema: DataSchema    = Field(default=DataSchema.COMMAND, alias="schema")
    location:   str
    payload:    CommandPayload
    expires_ms: int | None    = Field(
        default=None,
        description="UTC epoch ms after which this command must be discarded",
    )

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# System / Health
# ---------------------------------------------------------------------------

class ServiceHealthPayload(BaseModel):
    service_name:         str
    status:               HealthStatus
    uptime_seconds:       float
    active_connections:   int   = 0
    messages_per_second:  float = 0.0
    error_rate:           float = 0.0
    metadata:             dict[str, Any] = Field(default_factory=dict)


class SystemMessage(EmpadraMessage):
    """Internal platform messages — health reports, config updates, alarms."""
    uns_schema:  DataSchema   = Field(default=DataSchema.SYSTEM, alias="schema")
    event_type:  str          = Field(..., description="e.g. 'health_report', 'config_updated', 'alarm'")
    payload:     dict[str, Any]

    model_config = {"populate_by_name": True}


# ---------------------------------------------------------------------------
# Asset / ISA-95 hierarchy
# ---------------------------------------------------------------------------

class Asset(BaseModel):
    """ISA-95 asset node in the hierarchy."""
    id:            UUID              = Field(default_factory=uuid4)
    name:          str               = Field(..., min_length=1, max_length=128)
    level:         ISA95Level
    parent_id:     UUID | None       = None
    location_path: str               = Field(..., description="Dot-separated full path")
    description:   str | None        = None
    tags:          list[str]         = Field(default_factory=list)
    metadata:      dict[str, Any]    = Field(default_factory=dict)
    created_at:    datetime          = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at:    datetime          = Field(default_factory=lambda: datetime.now(timezone.utc))


# ---------------------------------------------------------------------------
# OEE (Overall Equipment Effectiveness)
# ---------------------------------------------------------------------------

class OEEResult(BaseModel):
    """OEE calculation result for a given asset and time window."""
    asset_id:                  UUID
    location_path:             str
    window_start:              datetime
    window_end:                datetime
    availability:              float = Field(..., ge=0.0, le=1.0)
    performance:               float = Field(..., ge=0.0, le=1.0)
    quality:                   float = Field(..., ge=0.0, le=1.0)
    oee:                       float = Field(..., ge=0.0, le=1.0)
    planned_production_time_s: float
    actual_production_time_s:  float
    downtime_reasons:          list[dict[str, Any]] = Field(default_factory=list)

    @model_validator(mode="after")
    def compute_oee(self) -> "OEEResult":
        """Auto-compute OEE if the supplied value is wrong."""
        computed = round(self.availability * self.performance * self.quality, 4)
        if abs(computed - self.oee) > 0.001:
            self.oee = computed
        return self


# ---------------------------------------------------------------------------
# Topic utilities
# ---------------------------------------------------------------------------

class TopicParser:
    """
    Parse and validate Empadra Kafka topic strings.

    Format: empadra.v1.<enterprise>.<site>[.<area>[.<line>[.<workstation>]]].<schema>.<tag>

    The parser works by anchoring on the _<schema> segment (always starts with '_')
    so it correctly handles optional hierarchy levels.
    """

    # Match _schema component — always starts with underscore
    _SCHEMA_RE = re.compile(r"\._[a-zA-Z0-9_]+\.")

    @classmethod
    def parse(cls, topic: str) -> dict[str, str | None]:
        """
        Parse a topic string into its components.
        Raises ValueError for invalid topics.
        """
        if not topic.startswith("empadra.v1."):
            raise ValueError(f"Topic must start with 'empadra.v1.': {topic!r}")

        # Strip prefix
        remainder = topic[len("empadra.v1."):]

        # Find the _schema segment
        m = cls._SCHEMA_RE.search(remainder)
        if not m:
            raise ValueError(f"Topic has no valid _schema segment: {topic!r}")

        location_part = remainder[:m.start()]
        schema_and_tag = remainder[m.start() + 1:]   # strip leading dot
        schema_str, _, tag = schema_and_tag.partition(".")

        if not tag:
            raise ValueError(f"Topic missing tag component: {topic!r}")

        loc_parts = location_part.split(".")
        if len(loc_parts) < 2 or len(loc_parts) > 5:
            raise ValueError(f"Topic location must have 2–5 parts: {topic!r}")

        levels = ["enterprise", "site", "area", "line", "workstation"]
        result: dict[str, str | None] = {k: None for k in levels}
        result["schema"] = schema_str
        result["tag"] = tag

        for i, part in enumerate(loc_parts):
            result[levels[i]] = part

        return result

    @classmethod
    def is_valid(cls, topic: str) -> bool:
        try:
            cls.parse(topic)
            return True
        except ValueError:
            return False

    @classmethod
    def build(
        cls,
        enterprise:   str,
        site:         str,
        schema:       str,
        tag:          str,
        area:         str | None = None,
        line:         str | None = None,
        workstation:  str | None = None,
    ) -> str:
        """Build a canonical Empadra topic string."""
        parts = ["empadra", "v1", enterprise, site]
        for part in (area, line, workstation):
            if part:
                parts.append(part)
        parts.extend([schema, tag])
        topic = ".".join(parts)
        if not cls.is_valid(topic):
            raise ValueError(f"build() produced invalid topic: {topic!r}")
        return topic
