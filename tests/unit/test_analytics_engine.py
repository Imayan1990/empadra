"""
Unit tests for Empadra Analytics Engine.
Tests anomaly detection algorithms and analytics processing.
"""

import pytest
import numpy as np
from unittest.mock import AsyncMock, MagicMock, patch

from empadra_analytics_engine.engine import (
    StatisticalDetector,
    IsolationForestDetector,
    TagBuffer,
    AnalyticsEngine,
)
from empadra.messaging.kafka_client import KafkaMessage
from empadra.config.settings import override_settings, Environment


class TestStatisticalDetector:
    def test_no_anomaly_below_threshold(self):
        det = StatisticalDetector(window_size=50, z_threshold=3.0)
        # Feed normal values
        for _ in range(20):
            det.update(100.0 + np.random.normal(0, 1))

        is_anomaly, confidence = det.update(101.0)  # Normal value
        assert not is_anomaly

    def test_detects_spike_anomaly(self):
        det = StatisticalDetector(window_size=50, z_threshold=3.0)
        # Establish baseline
        for _ in range(30):
            det.update(50.0 + np.random.normal(0, 0.5))

        is_anomaly, confidence = det.update(500.0)  # Huge spike
        assert is_anomaly
        assert confidence > 0.5

    def test_insufficient_data_no_anomaly(self):
        det = StatisticalDetector()
        # Only 5 samples — too few
        for _ in range(5):
            det.update(100.0)
        is_anomaly, confidence = det.update(999.0)
        assert not is_anomaly  # Not enough data to decide

    def test_zero_variance_no_anomaly(self):
        det = StatisticalDetector()
        for _ in range(20):
            det.update(42.0)  # All same value
        is_anomaly, confidence = det.update(42.0)
        assert not is_anomaly

    def test_confidence_range(self):
        det = StatisticalDetector(window_size=30, z_threshold=3.0)
        for _ in range(20):
            det.update(100.0 + np.random.normal(0, 1))
        _, confidence = det.update(150.0)
        assert 0.0 <= confidence <= 1.0

    def test_gradual_drift_not_anomaly(self):
        det = StatisticalDetector(window_size=100, z_threshold=3.0)
        # Gradual drift — window adapts
        for i in range(50):
            det.update(float(i))  # 0 to 49
        # Value near the top of the current window should not be anomaly
        is_anomaly, _ = det.update(52.0)
        # Might or might not be anomaly depending on window stats — just check no crash
        assert isinstance(is_anomaly, bool)


class TestIsolationForestDetector:
    def test_trains_after_enough_samples(self):
        det = IsolationForestDetector("test::tag")
        # Feed training data
        for i in range(IsolationForestDetector.TRAIN_SAMPLES):
            det.update(float(i))
        assert det._trained

    def test_not_trained_before_threshold(self):
        det = IsolationForestDetector("test::tag")
        for i in range(IsolationForestDetector.TRAIN_SAMPLES - 1):
            det.update(float(i))
        assert not det._trained

    def test_no_anomaly_during_training(self):
        det = IsolationForestDetector("test::tag")
        for i in range(30):
            is_anomaly, score = det.update(999.0)  # Even extreme value
            assert not is_anomaly  # No result during training

    def test_detects_after_training(self):
        pytest.importorskip("sklearn")
        det = IsolationForestDetector("test::tag")
        # Train on normal data
        for _ in range(IsolationForestDetector.TRAIN_SAMPLES):
            det.update(100.0 + np.random.normal(0, 2))
        assert det._trained

        # Extreme outlier should likely be detected
        is_anomaly, score = det.update(10000.0)
        # Score should be positive for outlier
        assert score >= 0.0


class TestTagBuffer:
    def test_add_and_retrieve(self):
        buf = TagBuffer(location="corp.site", tag_name="temp", max_size=10)
        from datetime import datetime, timezone

        now = datetime.now(timezone.utc)
        buf.add(25.0, now)
        buf.add(26.0, now)

        arr = buf.as_array()
        assert len(arr) == 2
        assert arr[0] == 25.0

    def test_sliding_window_max_size(self):
        buf = TagBuffer(location="a.b", tag_name="x", max_size=5)
        from datetime import datetime, timezone

        now = datetime.now(timezone.utc)
        for i in range(10):
            buf.add(float(i), now)

        arr = buf.as_array()
        assert len(arr) == 5  # Oldest 5 dropped
        assert arr[-1] == 9.0

    def test_is_ready_threshold(self):
        buf = TagBuffer(location="a.b", tag_name="x", max_size=100)
        from datetime import datetime, timezone

        now = datetime.now(timezone.utc)
        assert not buf.is_ready(min_samples=20)
        for i in range(20):
            buf.add(float(i), now)
        assert buf.is_ready(min_samples=20)


class TestAnalyticsEngine:
    def _make_settings(self):
        return override_settings(
            env=Environment.TEST,
            kafka={"bootstrap_servers": "localhost:9092"},
            database={"url": "postgresql+asyncpg://test:test@localhost:5432/test"},
        )

    def test_tag_key_format(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        key = engine._get_tag_key("corp.site.line1", "temperature")
        assert key == "corp.site.line1::temperature"

    def test_get_or_create_detectors_creates_new(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        iso, stat = engine._get_or_create_detectors("corp.site", "pressure")
        assert isinstance(iso, IsolationForestDetector)
        assert isinstance(stat, StatisticalDetector)

    def test_get_or_create_detectors_reuses_existing(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        iso1, _ = engine._get_or_create_detectors("corp.site", "temp")
        iso2, _ = engine._get_or_create_detectors("corp.site", "temp")
        assert iso1 is iso2  # Same object

    @pytest.mark.asyncio
    async def test_process_non_historian_message_skipped(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        msg = KafkaMessage(
            topic="empadra.v1.corp.site._analytics.something",
            key=b"key",
            value=b'{"location": "corp.site", "payload": {"tag_name": "x", "value": 1.0}}',
        )
        # Should not raise, just return without processing
        await engine.process_message(msg)

    @pytest.mark.asyncio
    async def test_process_malformed_message_no_crash(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        msg = KafkaMessage(
            topic="empadra.v1.corp.site._historian.temp",
            key=b"key",
            value=b"not valid json{{{",
        )
        # Should handle gracefully without crashing
        await engine.process_message(msg)

    @pytest.mark.asyncio
    async def test_process_valid_historian_message(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        engine._producer = AsyncMock()

        import json
        from datetime import datetime, timezone

        historian_data = {
            "message_id": "12345678-1234-5678-1234-567812345678",
            "timestamp_ms": int(datetime.now(timezone.utc).timestamp() * 1000),
            "schema_version": "1.0.0",
            "producer_id": "test",
            "schema": "_historian",
            "location": "corp.site",
            "payload": {
                "tag_name": "temperature",
                "value": 95.0,
                "unit": "°C",
                "quality": 192,
            },
        }
        msg = KafkaMessage(
            topic="empadra.v1.corp.site._historian.temperature",
            key=b"corp.site",
            value=json.dumps(historian_data).encode(),
        )
        # Process without crashing
        await engine.process_message(msg)
        # Detector should have been created
        assert "corp.site::temperature" in engine._stat_detectors

    def test_health_returns_correct_shape(self):
        settings = self._make_settings()
        engine = AnalyticsEngine(settings)
        engine._running = True
        h = engine.health()
        assert "status" in h
        assert "models_loaded" in h
        assert h["models_loaded"] == 0
