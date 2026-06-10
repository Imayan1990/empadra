"""
Empadra Analytics Engine
ML-powered anomaly detection and OEE forecasting.

- Statistical detector (z-score): fast, zero dependencies, always-on
- Isolation Forest: trains on first 50 samples per tag, then scores online
- Publishes AnalyticsMessage to Kafka on anomaly detection
- Kafka topic pattern: Java regex (not MQTT wildcards)
- NaN / Inf input guard before numpy operations
"""

from __future__ import annotations

import asyncio
import json
import math
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import numpy as np
import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
from pydantic import BaseModel

from empadra.config.settings import EmpadraSettings, get_settings
from empadra.messaging.kafka_client import EmpadraConsumer, EmpadraProducer, KafkaConfig, KafkaMessage
from empadra.models.uns_models import AnalyticsMessage, AnomalyType, DataSchema
from empadra.observability.telemetry import configure_logging

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

ANOMALIES_DETECTED = Counter(
    "empadra_analytics_anomalies_detected_total",
    "Total anomalies detected",
    ["location", "tag_name", "anomaly_type"],
)
INFERENCE_LATENCY = Histogram(
    "empadra_analytics_inference_latency_seconds",
    "ML inference latency",
    ["model"],
)
MODELS_LOADED = Gauge(
    "empadra_analytics_models_loaded",
    "Loaded Isolation Forest models",
)

# Kafka topic pattern — Java regex, NOT MQTT wildcards
_HISTORIAN_PATTERN = r"^empadra\.v1\..+\._historian\..+"


# ---------------------------------------------------------------------------
# Sliding window buffer per tag
# ---------------------------------------------------------------------------

@dataclass
class TagBuffer:
    """Sliding window of recent numeric values for a tag."""
    location:  str
    tag_name:  str
    max_size:  int = 100
    values:    deque = field(default=None)       # type: ignore[assignment]
    timestamps: deque = field(default=None)      # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.values is None:
            self.values = deque(maxlen=self.max_size)
        if self.timestamps is None:
            self.timestamps = deque(maxlen=self.max_size)

    def add(self, value: float, ts: datetime) -> None:
        self.values.append(value)
        self.timestamps.append(ts)

    def as_array(self) -> np.ndarray:
        return np.array(list(self.values), dtype=np.float32)

    def is_ready(self, min_samples: int = 20) -> bool:
        return len(self.values) >= min_samples


# ---------------------------------------------------------------------------
# Statistical anomaly detector (z-score + IQR)
# ---------------------------------------------------------------------------

class StatisticalDetector:
    """
    Z-score anomaly detection over a sliding window.
    Fast, no ML dependencies, always available.
    Handles NaN/Inf inputs gracefully.
    """

    def __init__(self, window_size: int = 100, z_threshold: float = 3.0) -> None:
        self._window: deque = deque(maxlen=window_size)
        self._z_threshold = z_threshold

    def update(self, value: float) -> tuple[bool, float]:
        """
        Add value and return (is_anomaly, confidence_score).
        Returns (False, 0.0) when insufficient data or invalid input.
        """
        # Guard: reject NaN, Inf inputs
        if not math.isfinite(value):
            return False, 0.0

        self._window.append(value)
        if len(self._window) < 10:
            return False, 0.0

        arr = np.array(list(self._window))
        mean = float(np.mean(arr))
        std  = float(np.std(arr))

        if std == 0.0:
            return False, 0.0

        z_score   = abs(value - mean) / std
        is_anomaly = z_score > self._z_threshold
        confidence = min(1.0, z_score / (self._z_threshold * 2))
        return is_anomaly, float(confidence)


# ---------------------------------------------------------------------------
# Isolation Forest detector
# ---------------------------------------------------------------------------

class IsolationForestDetector:
    """
    Online anomaly detection using scikit-learn Isolation Forest.
    Trains on the first TRAIN_SAMPLES readings, then predicts online.
    Gracefully degrades to (False, 0.0) if sklearn is unavailable.
    """

    TRAIN_SAMPLES = 50
    CONTAMINATION = 0.05

    def __init__(self, tag_key: str) -> None:
        self._tag_key = tag_key
        self._model: Any = None
        self._trained = False
        self._train_buffer: list[float] = []

    def update(self, value: float) -> tuple[bool, float]:
        if not math.isfinite(value):
            return False, 0.0

        try:
            from sklearn.ensemble import IsolationForest
        except ImportError:
            return False, 0.0

        if not self._trained:
            self._train_buffer.append(value)
            if len(self._train_buffer) >= self.TRAIN_SAMPLES:
                X = np.array(self._train_buffer).reshape(-1, 1)
                self._model = IsolationForest(
                    contamination=self.CONTAMINATION,
                    random_state=42,
                    n_estimators=100,
                )
                self._model.fit(X)
                self._trained = True
                MODELS_LOADED.inc()
                log.info("IsolationForest trained", tag=self._tag_key)
            return False, 0.0

        X          = np.array([[value]])
        prediction = self._model.predict(X)[0]
        score      = float(self._model.score_samples(X)[0])
        # score_samples returns negative values; more negative = more anomalous
        confidence = max(0.0, min(1.0, -score))
        return bool(prediction == -1), confidence


# ---------------------------------------------------------------------------
# OEE forecaster (Prophet)
# ---------------------------------------------------------------------------

class OEEForecaster:
    """
    Forecast OEE using Facebook Prophet.
    Needs at least 30 historical data points to train.
    """

    def __init__(self, location: str) -> None:
        self._location = location
        self._model: Any = None
        self._history: list[dict] = []

    def add_data_point(self, dt: datetime, oee_value: float) -> None:
        if math.isfinite(oee_value):
            self._history.append({"ds": dt, "y": oee_value})

    def train(self) -> bool:
        if len(self._history) < 30:
            return False
        try:
            import pandas as pd
            from prophet import Prophet

            df = pd.DataFrame(self._history)
            self._model = Prophet(
                yearly_seasonality=False,
                weekly_seasonality=True,
                daily_seasonality=True,
                changepoint_prior_scale=0.05,
            )
            self._model.fit(df)
            return True
        except ImportError:
            log.warning("Prophet not installed — OEE forecasting unavailable")
            return False
        except Exception as exc:
            log.error("Prophet training failed", error=str(exc))
            return False

    def forecast(self, periods_hours: int = 8) -> list[dict] | None:
        if not self._model:
            return None
        try:
            future   = self._model.make_future_dataframe(periods=periods_hours, freq="h")
            forecast = self._model.predict(future)
            last_n   = forecast.tail(periods_hours)
            return [
                {
                    "timestamp":    row["ds"].isoformat(),
                    "oee_forecast": round(max(0.0, min(1.0, float(row["yhat"]))), 4),
                    "oee_lower":    round(max(0.0, float(row["yhat_lower"])), 4),
                    "oee_upper":    round(min(1.0, float(row["yhat_upper"])), 4),
                }
                for _, row in last_n.iterrows()
            ]
        except Exception as exc:
            log.error("OEE forecast failed", error=str(exc))
            return None


# ---------------------------------------------------------------------------
# Analytics Engine
# ---------------------------------------------------------------------------

class AnalyticsEngine:
    def __init__(self, settings: EmpadraSettings) -> None:
        self._settings = settings
        self._iso_detectors:  dict[str, IsolationForestDetector] = {}
        self._stat_detectors: dict[str, StatisticalDetector]     = {}
        self._buffers:        dict[str, TagBuffer]                = {}
        self._forecasters:    dict[str, OEEForecaster]            = {}
        self._consumer:  EmpadraConsumer | None = None
        self._producer:  EmpadraProducer | None = None
        self._running         = False
        self._anomalies_this_hour = 0

    def _get_tag_key(self, location: str, tag_name: str) -> str:
        return f"{location}::{tag_name}"

    def _get_or_create_detectors(
        self, location: str, tag_name: str
    ) -> tuple[IsolationForestDetector, StatisticalDetector]:
        key = self._get_tag_key(location, tag_name)
        if key not in self._iso_detectors:
            self._iso_detectors[key]  = IsolationForestDetector(key)
            self._stat_detectors[key] = StatisticalDetector()
        return self._iso_detectors[key], self._stat_detectors[key]

    async def process_message(self, msg: KafkaMessage) -> None:
        """Parse historian message and run anomaly detection."""
        if "_historian" not in msg.topic:
            return
        try:
            data     = msg.decode_value()
            location = data.get("location", "")
            payload  = data.get("payload", {})
            tag_name = payload.get("tag_name", "")
            raw_val  = payload.get("value")

            # Only numeric values are suitable for statistical analysis
            if isinstance(raw_val, bool):
                return   # boolean flags not suited for z-score
            if not isinstance(raw_val, (int, float)):
                return
            value = float(raw_val)
            if not math.isfinite(value):
                return

            iso_det, stat_det = self._get_or_create_detectors(location, tag_name)

            t0 = time.monotonic()
            iso_anomaly,  iso_score  = iso_det.update(value)
            stat_anomaly, stat_score = stat_det.update(value)
            INFERENCE_LATENCY.labels(model="ensemble").observe(time.monotonic() - t0)

            # Publish if either model fires — use max confidence as signal strength
            if iso_anomaly or (stat_anomaly and stat_score > 0.7):
                confidence = max(iso_score, stat_score)
                await self._publish_anomaly(location, tag_name, value, confidence)
                ANOMALIES_DETECTED.labels(
                    location=location, tag_name=tag_name, anomaly_type="point"
                ).inc()
                self._anomalies_this_hour += 1

        except Exception as exc:
            log.warning("Analytics processing error", topic=msg.topic, error=str(exc))

    async def _publish_anomaly(
        self,
        location:   str,
        tag_name:   str,
        value:      float,
        confidence: float,
    ) -> None:
        if not self._producer:
            return
        msg   = AnalyticsMessage(
            producer_id="analytics-engine",
            location=location,
            analysis_type="anomaly_detection",
            payload={
                "tag_name":        tag_name,
                "detected_value":  value,
                "confidence_score": round(confidence, 4),
                "anomaly_type":    AnomalyType.POINT.value,
                "model":           "isolation_forest+statistical",
            },
        )
        topic = f"empadra.v1.{location}.{DataSchema.ANALYTICS.value}.anomaly.{tag_name}"
        await self._producer.send(topic, msg, key=f"{location}:{tag_name}")
        log.info(
            "Anomaly published",
            location=location,
            tag=tag_name,
            value=value,
            confidence=round(confidence, 3),
        )

    async def run(self) -> None:
        self._running = True
        kafka_cfg = KafkaConfig(bootstrap_servers=self._settings.kafka.bootstrap_servers)

        async with EmpadraProducer(kafka_cfg, "analytics-engine") as producer:
            self._producer = producer
            self._consumer = EmpadraConsumer(
                topics=[],
                group_id=f"{self._settings.kafka.consumer_group_prefix}-analytics",
                config=kafka_cfg,
                service_name="analytics-engine",
                topic_pattern=_HISTORIAN_PATTERN,
            )
            await self._consumer.start()
            log.info("Analytics engine running — consuming via regex pattern")
            try:
                async for msg in self._consumer.stream():
                    await self.process_message(msg)
            finally:
                await self._consumer.stop()

    def health(self) -> dict:
        return {
            "status":              "healthy" if self._running else "unhealthy",
            "models_loaded":       len(self._iso_detectors),
            "anomalies_this_hour": self._anomalies_this_hour,
        }


# ---------------------------------------------------------------------------
# REST API
# ---------------------------------------------------------------------------

class AnomalyDetectionRequest(BaseModel):
    location: str
    tag_name: str
    value:    float


class AnomalyDetectionResponse(BaseModel):
    is_anomaly: bool
    confidence: float
    method:     str


def create_app(engine: AnalyticsEngine) -> FastAPI:
    app = FastAPI(title="Empadra Analytics Engine", version="1.0.0")

    @app.get("/health")
    async def health() -> JSONResponse:
        return JSONResponse(engine.health())

    @app.post("/api/v1/detect", response_model=AnomalyDetectionResponse)
    async def detect_anomaly(req: AnomalyDetectionRequest) -> AnomalyDetectionResponse:
        _, stat_det = engine._get_or_create_detectors(req.location, req.tag_name)
        is_anomaly, confidence = stat_det.update(req.value)
        return AnomalyDetectionResponse(
            is_anomaly=is_anomaly,
            confidence=round(confidence, 4),
            method="statistical",
        )

    @app.get("/api/v1/models")
    async def list_models() -> JSONResponse:
        return JSONResponse({
            "isolation_forest_models": list(engine._iso_detectors.keys()),
            "total": len(engine._iso_detectors),
        })

    app.mount("/metrics", make_asgi_app())
    return app


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def run_analytics() -> None:
    import uvicorn
    settings = get_settings()
    configure_logging(
        log_level=settings.observability.log_level.value,
        json_output=settings.observability.json_logs,
        service_name="analytics-engine",
    )
    engine     = AnalyticsEngine(settings)
    app        = create_app(engine)
    http_config = uvicorn.Config(app, host="0.0.0.0", port=8002, log_config=None)
    http_server = uvicorn.Server(http_config)
    await asyncio.gather(engine.run(), http_server.serve())


if __name__ == "__main__":
    asyncio.run(run_analytics())
