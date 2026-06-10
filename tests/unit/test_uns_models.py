"""
Unit tests for Empadra UNS data models.
Tests Pydantic schemas, validation, and topic utilities.
"""

import pytest
from datetime import datetime, timezone
from uuid import UUID

from empadra.models.uns_models import (
    HistorianMessage,
    HistorianPayload,
    CommandMessage,
    CommandPayload,
    OEEResult,
    TopicParser,
    DataSchema,
    ISA95Level,
    Asset,
)


class TestHistorianMessage:
    def test_valid_message_creation(self):
        msg = HistorianMessage(
            location="empadra.plant1.line-a",
            payload=HistorianPayload(
                tag_name="temperature",
                value=95.3,
                unit="°C",
            ),
        )
        assert msg.location == "empadra.plant1.line-a"
        assert msg.payload.value == 95.3
        assert msg.uns_schema == DataSchema.HISTORIAN
        assert isinstance(msg.message_id, UUID)
        assert msg.timestamp_ms > 0

    def test_timestamp_property(self):
        msg = HistorianMessage(
            location="empadra.plant1",
            payload=HistorianPayload(tag_name="rpm", value=1500),
        )
        ts = msg.timestamp
        assert isinstance(ts, datetime)
        assert ts.tzinfo == timezone.utc

    def test_kafka_topic_generation(self):
        msg = HistorianMessage(
            location="enterprise.site1.area-a",
            payload=HistorianPayload(tag_name="pressure", value=4.2, unit="bar"),
        )
        topic = msg.kafka_topic
        assert topic.startswith("empadra.v1.")
        assert "_historian" in topic
        assert "pressure" in topic

    def test_invalid_location_too_short(self):
        with pytest.raises(ValueError, match="2.6 dot-separated"):
            HistorianMessage(
                location="onlyone",
                payload=HistorianPayload(tag_name="x", value=1.0),
            )

    def test_invalid_location_special_chars(self):
        with pytest.raises(ValueError):
            HistorianMessage(
                location="enterprise.site 1",  # space not allowed
                payload=HistorianPayload(tag_name="x", value=1.0),
            )

    def test_location_with_full_hierarchy(self):
        msg = HistorianMessage(
            location="corp.berlin.assembly.line-3.station-7",
            payload=HistorianPayload(tag_name="cycle_time", value=12.5, unit="s"),
        )
        assert "line-3" in msg.location

    def test_boolean_value(self):
        msg = HistorianMessage(
            location="enterprise.site",
            payload=HistorianPayload(tag_name="running", value=True),
        )
        assert msg.payload.value is True

    def test_string_value(self):
        msg = HistorianMessage(
            location="enterprise.site",
            payload=HistorianPayload(tag_name="state", value="RUNNING"),
        )
        assert msg.payload.value == "RUNNING"

    def test_quality_default(self):
        msg = HistorianMessage(
            location="enterprise.site",
            payload=HistorianPayload(tag_name="x", value=1.0),
        )
        assert msg.payload.quality == 192  # OPC-UA Good

    def test_quality_range_validation(self):
        with pytest.raises(ValueError):
            HistorianPayload(tag_name="x", value=1.0, quality=300)

    def test_json_serialization_round_trip(self):
        original = HistorianMessage(
            location="enterprise.site",
            payload=HistorianPayload(tag_name="temp", value=23.5, unit="°C"),
        )
        json_str = original.model_dump_json()
        restored = HistorianMessage.model_validate_json(json_str)
        assert restored.location == original.location
        assert restored.payload.value == original.payload.value
        assert restored.message_id == original.message_id


class TestCommandMessage:
    def test_create_command(self):
        cmd = CommandMessage(
            location="enterprise.site.line1",
            payload=CommandPayload(
                tag_name="setpoint_temperature",
                target_value=85.0,
                requested_by="operator-ui",
                reason="Production schedule change",
            ),
        )
        assert cmd.uns_schema == DataSchema.COMMAND
        assert cmd.payload.target_value == 85.0

    def test_command_with_expiry(self):
        import time
        expiry = int(time.time() * 1000) + 30_000  # 30 seconds from now
        cmd = CommandMessage(
            location="enterprise.site",
            payload=CommandPayload(
                tag_name="valve_open",
                target_value=True,
                requested_by="automation",
            ),
            expires_ms=expiry,
        )
        assert cmd.expires_ms == expiry


class TestOEEResult:
    def test_oee_auto_computed(self):
        result = OEEResult(
            asset_id=UUID("12345678-1234-5678-1234-567812345678"),
            location_path="enterprise.site.line1",
            window_start=datetime(2024, 1, 1, 6, 0, tzinfo=timezone.utc),
            window_end=datetime(2024, 1, 1, 14, 0, tzinfo=timezone.utc),
            availability=0.90,
            performance=0.85,
            quality=0.98,
            oee=0.0,  # Will be computed
            planned_production_time_s=28800,
            actual_production_time_s=25920,
        )
        assert abs(result.oee - (0.90 * 0.85 * 0.98)) < 0.001

    def test_oee_bounds_validation(self):
        with pytest.raises(ValueError):
            OEEResult(
                asset_id=UUID("12345678-1234-5678-1234-567812345678"),
                location_path="a.b",
                window_start=datetime(2024, 1, 1, tzinfo=timezone.utc),
                window_end=datetime(2024, 1, 2, tzinfo=timezone.utc),
                availability=1.5,  # Invalid: > 1.0
                performance=0.85,
                quality=0.98,
                oee=0.0,
                planned_production_time_s=3600,
                actual_production_time_s=3600,
            )


class TestTopicParser:
    def test_valid_full_topic(self):
        topic = "empadra.v1.corp.berlin.assembly.line3.station1._historian.temperature"
        parsed = TopicParser.parse(topic)
        assert parsed["enterprise"] == "corp"
        assert parsed["site"] == "berlin"
        assert parsed["area"] == "assembly"
        assert parsed["schema"] == "_historian"
        assert parsed["tag"] == "temperature"

    def test_valid_minimal_topic(self):
        topic = "empadra.v1.enterprise.site._historian.rpm"
        parsed = TopicParser.parse(topic)
        assert parsed["enterprise"] == "enterprise"
        assert parsed["site"] == "site"
        assert parsed["area"] is None
        assert parsed["tag"] == "rpm"

    def test_invalid_topic_no_schema(self):
        with pytest.raises(ValueError):
            TopicParser.parse("empadra.v1.corp.berlin.temperature")

    def test_invalid_topic_wrong_prefix(self):
        assert not TopicParser.is_valid("kafka.v1.corp.berlin._historian.rpm")

    def test_build_topic(self):
        topic = TopicParser.build(
            enterprise="corp",
            site="berlin",
            schema="_historian",
            tag="temperature",
            area="assembly",
        )
        assert topic == "empadra.v1.corp.berlin.assembly._historian.temperature"
        assert TopicParser.is_valid(topic)

    def test_build_minimal_topic(self):
        topic = TopicParser.build(
            enterprise="acme",
            site="plant1",
            schema="_historian",
            tag="pressure",
        )
        assert topic == "empadra.v1.acme.plant1._historian.pressure"

    def test_analytics_schema_valid(self):
        topic = "empadra.v1.corp.site._analytics.anomaly.temperature"
        assert TopicParser.is_valid(topic)

    @pytest.mark.parametrize("topic", [
        "empadra.v1.corp.site._historian.temperature",
        "empadra.v1.a.b._historian.x",
        "empadra.v1.corp.site.area._analytics.y",
    ])
    def test_valid_topics_parametrized(self, topic: str):
        assert TopicParser.is_valid(topic)

    @pytest.mark.parametrize("topic", [
        "wrong.v1.corp.site._historian.temp",
        "empadra.v2.corp.site._historian.temp",
        "empadra.v1.corp._historian.temp",
        "",
        "   ",
    ])
    def test_invalid_topics_parametrized(self, topic: str):
        assert not TopicParser.is_valid(topic)
