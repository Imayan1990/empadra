"""
Empadra Protocol Gateway
Async connectors for OPC-UA, Modbus/TCP, and MQTT.

Each connector polls devices and publishes HistorianMessages to Kafka.

Thread-safety notes:
- OPC-UA and Modbus run fully in asyncio
- MQTT (paho) uses its own thread for callbacks; values are stored in a
  thread-safe dict and read from asyncio polling loop — no asyncio.run_coroutine_threadsafe
  required because we only READ from the paho thread output
"""

from __future__ import annotations

import asyncio
import math
import os
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from empadra.config.settings import EmpadraSettings, get_settings
from empadra.messaging.kafka_client import EmpadraProducer, KafkaConfig
from empadra.models.uns_models import HistorianMessage, HistorianPayload
from empadra.observability.telemetry import configure_logging

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------

TAGS_READ = Counter(
    "empadra_gateway_tags_read_total",
    "Tag values read from devices",
    ["device", "protocol"],
)
READ_ERRORS = Counter(
    "empadra_gateway_read_errors_total",
    "Read errors from devices",
    ["device", "protocol"],
)
READ_LATENCY = Histogram(
    "empadra_gateway_read_latency_seconds",
    "Device read latency",
    ["device", "protocol"],
)
DEVICE_CONNECTED = Gauge(
    "empadra_gateway_device_connected",
    "Device connected (1) or not (0)",
    ["device", "protocol"],
)


# ---------------------------------------------------------------------------
# Configuration dataclasses
# ---------------------------------------------------------------------------

@dataclass
class TagConfig:
    tag_name:     str
    node_id:      str        # OPC-UA NodeId, Modbus "holding:100", MQTT topic
    unit:         str | None = None
    scan_rate_ms: int        = 1000
    data_type:    str        = "float"


@dataclass
class DeviceConfig:
    device_id:  str
    protocol:   str
    host:       str
    port:       int
    location:   str           # ISA-95 location path
    tags:       list[TagConfig] = field(default_factory=list)
    # OPC-UA
    opcua_security_mode:  str = "None"
    # Modbus
    modbus_unit_id:       int = 1
    # MQTT
    mqtt_username:        str | None = None
    mqtt_password:        str | None = None
    # Reconnect behaviour
    reconnect_interval_s: int = 5
    max_reconnect_attempts: int = -1   # -1 = infinite


# ---------------------------------------------------------------------------
# Base connector
# ---------------------------------------------------------------------------

class BaseConnector(ABC):
    def __init__(
        self,
        device:   DeviceConfig,
        producer: EmpadraProducer,
    ) -> None:
        self._device    = device
        self._producer  = producer
        self._running   = False
        self._connected = False

    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def disconnect(self) -> None: ...

    @abstractmethod
    async def read_tag(self, tag: TagConfig) -> float | int | str | bool | None: ...

    async def run(self) -> None:
        self._running = True
        attempts = 0

        while self._running:
            try:
                await self.connect()
                self._connected = True
                DEVICE_CONNECTED.labels(
                    device=self._device.device_id, protocol=self._device.protocol
                ).set(1.0)
                attempts = 0
                log.info(
                    "Device connected",
                    device=self._device.device_id,
                    protocol=self._device.protocol,
                )
                await self._polling_loop()
            except Exception as exc:
                self._connected = False
                DEVICE_CONNECTED.labels(
                    device=self._device.device_id, protocol=self._device.protocol
                ).set(0.0)
                attempts += 1
                log.error(
                    "Device connection error",
                    device=self._device.device_id,
                    protocol=self._device.protocol,
                    error=str(exc),
                    attempt=attempts,
                )
                max_att = self._device.max_reconnect_attempts
                if max_att > 0 and attempts >= max_att:
                    log.error("Max reconnect attempts reached", device=self._device.device_id)
                    break
                await asyncio.sleep(self._device.reconnect_interval_s)
            finally:
                try:
                    await self.disconnect()
                except Exception:
                    pass

    async def _polling_loop(self) -> None:
        """Spawn one polling coroutine per tag, all run concurrently."""
        tasks = [asyncio.create_task(self._poll_tag(tag)) for tag in self._device.tags]
        await asyncio.gather(*tasks)

    async def _poll_tag(self, tag: TagConfig) -> None:
        interval_s = tag.scan_rate_ms / 1000.0
        while self._running and self._connected:
            t0 = time.monotonic()
            try:
                value = await self.read_tag(tag)
                if value is not None:
                    await self._publish(tag, value)
                    TAGS_READ.labels(
                        device=self._device.device_id, protocol=self._device.protocol
                    ).inc()
            except Exception as exc:
                READ_ERRORS.labels(
                    device=self._device.device_id, protocol=self._device.protocol
                ).inc()
                log.warning(
                    "Tag read error",
                    device=self._device.device_id,
                    tag=tag.tag_name,
                    error=str(exc),
                )
            elapsed = time.monotonic() - t0
            READ_LATENCY.labels(
                device=self._device.device_id, protocol=self._device.protocol
            ).observe(elapsed)
            await asyncio.sleep(max(0.0, interval_s - elapsed))

    async def _publish(
        self,
        tag:   TagConfig,
        value: float | int | str | bool,
    ) -> None:
        msg = HistorianMessage(
            producer_id=f"gateway-{self._device.device_id}",
            location=self._device.location,
            payload=HistorianPayload(
                tag_name=tag.tag_name,
                value=value,
                unit=tag.unit,
                quality=192,
            ),
        )
        await self._producer.send(
            topic=msg.kafka_topic,
            value=msg,
            key=self._device.device_id,
        )

    def stop(self) -> None:
        self._running   = False
        self._connected = False


# ---------------------------------------------------------------------------
# OPC-UA Connector
# ---------------------------------------------------------------------------

class OpcUaConnector(BaseConnector):
    """Async OPC-UA client using asyncua."""

    def __init__(self, device: DeviceConfig, producer: EmpadraProducer) -> None:
        super().__init__(device, producer)
        self._client: Any = None

    async def connect(self) -> None:
        try:
            from asyncua import Client
        except ImportError:
            raise ImportError("asyncua required: pip install asyncua")
        url = f"opc.tcp://{self._device.host}:{self._device.port}"
        self._client = Client(url=url)
        await self._client.connect()

    async def disconnect(self) -> None:
        if self._client:
            try:
                await self._client.disconnect()
            except Exception:
                pass
            self._client = None

    async def read_tag(self, tag: TagConfig) -> float | int | str | bool | None:
        if not self._client:
            return None
        node  = self._client.get_node(tag.node_id)
        value = await node.read_value()
        return value


# ---------------------------------------------------------------------------
# Modbus/TCP Connector
# ---------------------------------------------------------------------------

class ModbusTCPConnector(BaseConnector):
    """Async Modbus/TCP using pymodbus."""

    def __init__(self, device: DeviceConfig, producer: EmpadraProducer) -> None:
        super().__init__(device, producer)
        self._client: Any = None

    async def connect(self) -> None:
        try:
            from pymodbus.client import AsyncModbusTcpClient
        except ImportError:
            raise ImportError("pymodbus required: pip install pymodbus")
        self._client = AsyncModbusTcpClient(
            host=self._device.host, port=self._device.port
        )
        await self._client.connect()

    async def disconnect(self) -> None:
        if self._client:
            self._client.close()
            self._client = None

    async def read_tag(self, tag: TagConfig) -> float | int | str | bool | None:
        if not self._client:
            return None
        # tag.node_id format: "holding:100" | "input:200" | "coil:10"
        parts    = tag.node_id.split(":")
        reg_type = parts[0] if len(parts) > 1 else "holding"
        address  = int(parts[-1])
        slave    = self._device.modbus_unit_id

        if reg_type == "holding":
            result = await self._client.read_holding_registers(address, count=1, slave=slave)
        elif reg_type == "input":
            result = await self._client.read_input_registers(address, count=1, slave=slave)
        elif reg_type == "coil":
            result = await self._client.read_coils(address, count=1, slave=slave)
        else:
            raise ValueError(f"Unknown Modbus register type: {reg_type!r}")

        if result.isError():
            raise IOError(f"Modbus read error at {tag.node_id}: {result}")

        registers = result.registers if hasattr(result, "registers") else result.bits
        return float(registers[0])


# ---------------------------------------------------------------------------
# MQTT Connector
# ---------------------------------------------------------------------------

class MQTTConnector(BaseConnector):
    """
    MQTT connector using paho-mqtt.

    Thread safety: paho runs its network loop in a background thread.
    The _on_message callback writes to self._latest_values (a plain dict).
    The asyncio polling loop only reads from this dict.
    This is safe because:
    - Python dict reads/writes are GIL-protected for single keys
    - We never iterate while writing (different keys per topic)
    - The worst case is a slightly stale value — acceptable for telemetry
    """

    def __init__(self, device: DeviceConfig, producer: EmpadraProducer) -> None:
        super().__init__(device, producer)
        self._client: Any = None
        self._latest_values: dict[str, float | str] = {}

    async def connect(self) -> None:
        try:
            import paho.mqtt.client as mqtt
        except ImportError:
            raise ImportError("paho-mqtt required: pip install paho-mqtt")

        subscribed_topics = [tag.node_id for tag in self._device.tags]

        def on_connect(client: Any, userdata: Any, flags: Any, rc: int) -> None:
            if rc == 0:
                for topic in subscribed_topics:
                    client.subscribe(topic)
                log.info("MQTT connected", device=self._device.device_id)
            else:
                log.error("MQTT connect failed", rc=rc, device=self._device.device_id)

        def on_message(client: Any, userdata: Any, message: Any) -> None:
            """Runs in paho thread — only write to _latest_values, nothing else."""
            try:
                raw = message.payload.decode("utf-8", errors="replace")
                # Try numeric first; fall back to string
                try:
                    self._latest_values[message.topic] = float(raw)
                except ValueError:
                    self._latest_values[message.topic] = raw
            except Exception:
                pass  # Silently drop malformed messages

        self._client = mqtt.Client(client_id=f"empadra-{self._device.device_id}")
        if self._device.mqtt_username:
            self._client.username_pw_set(
                self._device.mqtt_username, self._device.mqtt_password
            )

        self._client.on_connect = on_connect
        self._client.on_message = on_message
        self._client.connect(self._device.host, self._device.port, keepalive=60)
        self._client.loop_start()

    async def disconnect(self) -> None:
        if self._client:
            self._client.loop_stop()
            self._client.disconnect()
            self._client = None

    async def read_tag(self, tag: TagConfig) -> float | str | None:
        """Called from asyncio loop — reads latest value from dict (GIL-safe)."""
        return self._latest_values.get(tag.node_id)


# ---------------------------------------------------------------------------
# Gateway manager
# ---------------------------------------------------------------------------

class ProtocolGateway:
    """Loads device configs and manages all connector instances."""

    CONNECTOR_MAP: dict[str, type[BaseConnector]] = {
        "opcua":      OpcUaConnector,
        "modbus_tcp": ModbusTCPConnector,
        "mqtt":       MQTTConnector,
    }

    def __init__(self, settings: EmpadraSettings) -> None:
        self._settings   = settings
        self._connectors: list[BaseConnector] = []
        self._producer:   EmpadraProducer | None = None

    def load_devices(self, device_configs: list[DeviceConfig]) -> None:
        if not self._producer:
            raise RuntimeError("load_devices() called before producer was initialised")
        for cfg in device_configs:
            cls = self.CONNECTOR_MAP.get(cfg.protocol)
            if not cls:
                log.warning("Unsupported protocol", protocol=cfg.protocol, device=cfg.device_id)
                continue
            self._connectors.append(cls(cfg, self._producer))
            log.info("Device registered", device=cfg.device_id, protocol=cfg.protocol)

    async def run(self) -> None:
        kafka_cfg = KafkaConfig(bootstrap_servers=self._settings.kafka.bootstrap_servers)
        async with EmpadraProducer(kafka_cfg, "protocol-gateway") as producer:
            self._producer = producer
            self.load_devices(self._build_devices_from_config())
            if not self._connectors:
                log.warning("No devices configured — gateway idle")
                while True:
                    await asyncio.sleep(60)
            tasks = [asyncio.create_task(c.run()) for c in self._connectors]
            await asyncio.gather(*tasks)

    def _build_devices_from_config(self) -> list[DeviceConfig]:
        """
        In production, parse /data/config.yaml.
        Falls back to a MQTT demo device using environment variables.
        """
        import yaml
        config_path = self._settings.config_file
        if config_path.exists():
            try:
                with open(config_path) as f:
                    raw = yaml.safe_load(f) or {}
                devices_raw = raw.get("devices", [])
                if devices_raw:
                    devices = []
                    for d in devices_raw:
                        tags = [TagConfig(**t) for t in d.pop("tags", [])]
                        devices.append(DeviceConfig(tags=tags, **d))
                    return devices
            except Exception as exc:
                log.warning("Failed to parse config.yaml", error=str(exc))

        # Fallback demo device
        return [
            DeviceConfig(
                device_id="demo-mqtt",
                protocol="mqtt",
                host=os.environ.get("MQTT_HOST", "mosquitto"),
                port=int(os.environ.get("MQTT_PORT", "1883")),
                location=self._settings.location,
                tags=[
                    TagConfig("temperature", "sensors/temperature", unit="°C", scan_rate_ms=1000),
                    TagConfig("pressure",    "sensors/pressure",    unit="bar", scan_rate_ms=1000),
                    TagConfig("vibration",   "sensors/vibration",   unit="m/s²", scan_rate_ms=500),
                ],
            )
        ]

    async def stop(self) -> None:
        for c in self._connectors:
            c.stop()


# ---------------------------------------------------------------------------
# Health HTTP endpoint
# ---------------------------------------------------------------------------

def create_app(gateway: ProtocolGateway) -> FastAPI:
    app = FastAPI(title="Empadra Protocol Gateway", version="1.0.0", docs_url=None)

    @app.get("/health")
    async def health() -> JSONResponse:
        connected = sum(1 for c in gateway._connectors if c._connected)
        return JSONResponse({
            "status":             "healthy",
            "total_connectors":   len(gateway._connectors),
            "connected_devices":  connected,
        })

    app.mount("/metrics", make_asgi_app())
    return app


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

async def run_gateway() -> None:
    import uvicorn
    settings = get_settings()
    configure_logging(
        log_level=settings.observability.log_level.value,
        json_output=settings.observability.json_logs,
        service_name="protocol-gateway",
    )
    gateway     = ProtocolGateway(settings)
    app         = create_app(gateway)
    http_config = uvicorn.Config(app, host="0.0.0.0", port=8003, log_config=None)
    http_server = uvicorn.Server(http_config)
    await asyncio.gather(gateway.run(), http_server.serve())


if __name__ == "__main__":
    asyncio.run(run_gateway())
