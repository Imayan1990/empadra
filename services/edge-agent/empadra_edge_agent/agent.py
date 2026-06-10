"""
Empadra Edge Agent
Asyncio daemon that:
- Reads /data/config.yaml
- Monitors health of all co-located services
- Reports to the Empadra Management Console
- Handles config push from cloud
- Exposes a local health HTTP endpoint
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import click
import httpx
import structlog
import yaml
from fastapi import FastAPI, Response
from fastapi.responses import JSONResponse
from prometheus_client import Gauge, make_asgi_app

from empadra.config.settings import EmpadraSettings, get_settings
from empadra.models.uns_models import HealthStatus, ServiceHealthPayload, SystemMessage
from empadra.observability.telemetry import configure_logging

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus gauges
# ---------------------------------------------------------------------------

SERVICE_HEALTH = Gauge(
    "empadra_agent_service_health",
    "Health of each managed service (1=healthy, 0=unhealthy)",
    ["service_name"],
)
LAST_CONFIG_RELOAD = Gauge(
    "empadra_agent_last_config_reload_timestamp",
    "Unix timestamp of the last config.yaml reload",
)
CONSOLE_REACHABLE = Gauge(
    "empadra_agent_console_reachable",
    "Whether the management console is reachable (1/0)",
)


# ---------------------------------------------------------------------------
# Config loader
# ---------------------------------------------------------------------------

class ConfigLoader:
    def __init__(self, config_path: Path) -> None:
        self._path = config_path
        self._config: dict = {}
        self._mtime: float = 0.0

    def load(self) -> dict:
        if not self._path.exists():
            log.warning("Config file not found, using defaults", path=str(self._path))
            return {}
        mtime = self._path.stat().st_mtime
        if mtime > self._mtime:
            with open(self._path) as f:
                self._config = yaml.safe_load(f) or {}
            self._mtime = mtime
            LAST_CONFIG_RELOAD.set(time.time())
            log.info("Config reloaded", path=str(self._path), services=list(self._config.keys()))
        return self._config

    @property
    def config(self) -> dict:
        return self._config


# ---------------------------------------------------------------------------
# Health checker
# ---------------------------------------------------------------------------

SERVICES_TO_CHECK = [
    {"name": "api_gateway", "url": "http://api_gateway:8000/health"},
    {"name": "historian", "url": "http://historian:8080/health"},
    {"name": "stream_processor", "url": "http://stream_processor:8080/health"},
    {"name": "analytics_engine", "url": "http://analytics_engine:8002/health"},
    {"name": "protocol_gateway", "url": "http://protocol_gateway:8003/health"},
]


class ServiceHealthChecker:
    def __init__(self) -> None:
        self._http = httpx.AsyncClient(timeout=5.0)
        self._health_cache: dict[str, HealthStatus] = {}

    async def check_all(self) -> dict[str, HealthStatus]:
        results = await asyncio.gather(
            *[self._check(svc) for svc in SERVICES_TO_CHECK],
            return_exceptions=True,
        )
        statuses: dict[str, HealthStatus] = {}
        for svc, result in zip(SERVICES_TO_CHECK, results):
            status = result if isinstance(result, HealthStatus) else HealthStatus.UNHEALTHY
            statuses[svc["name"]] = status
            SERVICE_HEALTH.labels(service_name=svc["name"]).set(
                1.0 if status == HealthStatus.HEALTHY else 0.0
            )
        self._health_cache = statuses
        return statuses

    async def _check(self, svc: dict) -> HealthStatus:
        try:
            resp = await self._http.get(svc["url"])
            if resp.status_code == 200:
                return HealthStatus.HEALTHY
            return HealthStatus.DEGRADED
        except Exception:
            return HealthStatus.UNHEALTHY

    async def close(self) -> None:
        await self._http.aclose()

    @property
    def last_results(self) -> dict[str, HealthStatus]:
        return self._health_cache


# ---------------------------------------------------------------------------
# Management Console reporter
# ---------------------------------------------------------------------------

class ConsoleReporter:
    def __init__(self, settings: EmpadraSettings) -> None:
        self._settings = settings
        self._http = httpx.AsyncClient(
            timeout=10.0,
            headers={
                "Authorization": f"Bearer {settings.auth.token.get_secret_value() if settings.auth.token else ''}",
                "Content-Type": "application/json",
                "X-Empadra-Version": settings.version,
            },
        )

    async def report_health(
        self,
        service_statuses: dict[str, HealthStatus],
        uptime: float,
    ) -> bool:
        overall = (
            HealthStatus.HEALTHY
            if all(s == HealthStatus.HEALTHY for s in service_statuses.values())
            else HealthStatus.DEGRADED
        )
        payload = SystemMessage(
            producer_id=self._settings.service_name,
            event_type="health_report",
            payload={
                "location": self._settings.location,
                "overall_status": overall.value,
                "services": {k: v.value for k, v in service_statuses.items()},
                "uptime_seconds": uptime,
                "version": self._settings.version,
            },
        )
        try:
            url = f"{self._settings.management_api_url}/instances/health"
            resp = await self._http.post(url, content=payload.model_dump_json())
            CONSOLE_REACHABLE.set(1.0 if resp.status_code < 400 else 0.0)
            return resp.status_code < 400
        except Exception as exc:
            CONSOLE_REACHABLE.set(0.0)
            log.warning("Console unreachable", error=str(exc))
            return False

    async def close(self) -> None:
        await self._http.aclose()


# ---------------------------------------------------------------------------
# FastAPI health app
# ---------------------------------------------------------------------------

def create_health_app(agent: "EdgeAgent") -> FastAPI:
    app = FastAPI(title="Empadra Edge Agent", version="1.0.0", docs_url=None)

    @app.get("/health")
    async def health() -> JSONResponse:
        statuses = agent.health_checker.last_results
        overall = (
            "healthy"
            if all(s == HealthStatus.HEALTHY for s in statuses.values())
            else "degraded"
        )
        return JSONResponse(
            content={
                "status": overall,
                "services": {k: v.value for k, v in statuses.items()},
                "uptime_seconds": agent.uptime,
                "location": agent.settings.location,
                "version": agent.settings.version,
            },
            status_code=200 if overall == "healthy" else 207,
        )

    @app.get("/config")
    async def config_info() -> JSONResponse:
        return JSONResponse({"config_loaded": bool(agent.config_loader.config)})

    app.mount("/metrics", make_asgi_app())
    return app


# ---------------------------------------------------------------------------
# Edge Agent core
# ---------------------------------------------------------------------------

class EdgeAgent:
    def __init__(self, settings: EmpadraSettings) -> None:
        self.settings = settings
        self.config_loader = ConfigLoader(settings.config_file)
        self.health_checker = ServiceHealthChecker()
        self.reporter = ConsoleReporter(settings)
        self._start_time = time.monotonic()
        self._running = False

    @property
    def uptime(self) -> float:
        return time.monotonic() - self._start_time

    async def run(self) -> None:
        self._running = True
        configure_logging(
            log_level=self.settings.observability.log_level.value,
            json_output=self.settings.observability.json_logs,
            service_name="edge-agent",
        )
        log.info(
            "Edge agent starting",
            location=self.settings.location,
            env=self.settings.env.value,
        )

        # Initial config load
        self.config_loader.load()

        tasks = [
            asyncio.create_task(self._config_watch_loop()),
            asyncio.create_task(self._health_check_loop()),
            asyncio.create_task(self._report_loop()),
        ]
        try:
            await asyncio.gather(*tasks)
        finally:
            await self.health_checker.close()
            await self.reporter.close()

    async def _config_watch_loop(self) -> None:
        """Reload config.yaml every 30 seconds."""
        while self._running:
            self.config_loader.load()
            await asyncio.sleep(30)

    async def _health_check_loop(self) -> None:
        """Check service health every 15 seconds."""
        while self._running:
            statuses = await self.health_checker.check_all()
            unhealthy = [k for k, v in statuses.items() if v == HealthStatus.UNHEALTHY]
            if unhealthy:
                log.warning("Unhealthy services detected", services=unhealthy)
            await asyncio.sleep(15)

    async def _report_loop(self) -> None:
        """Report to management console every 60 seconds."""
        while self._running:
            await self.reporter.report_health(
                self.health_checker.last_results,
                self.uptime,
            )
            await asyncio.sleep(60)

    def stop(self) -> None:
        self._running = False


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

@click.command()
@click.option("--host", default="0.0.0.0", help="HTTP server host")
@click.option("--port", default=8080, type=int, help="HTTP server port")
def cli(host: str, port: int) -> None:
    """Start the Empadra Edge Agent."""
    import uvicorn

    settings = get_settings()
    agent = EdgeAgent(settings)
    app = create_health_app(agent)

    async def main() -> None:
        config = uvicorn.Config(app, host=host, port=port, log_config=None)
        server = uvicorn.Server(config)
        await asyncio.gather(agent.run(), server.serve())

    asyncio.run(main())


if __name__ == "__main__":
    cli()
