"""
Empadra Observability
Structured logging (structlog), Prometheus metrics server, and OpenTelemetry tracing.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Callable
from typing import Any

import structlog
from prometheus_client import REGISTRY, CollectorRegistry, start_http_server
from prometheus_client import make_asgi_app as prometheus_asgi_app


def configure_logging(
    log_level: str = "INFO",
    json_output: bool = True,
    service_name: str = "empadra",
) -> None:
    """Configure structlog with JSON or console rendering."""

    shared_processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.stdlib.PositionalArgumentsFormatter(),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.UnicodeDecoder(),
        structlog.processors.EventRenamer("message"),
    ]

    if json_output:
        renderer = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=True)

    structlog.configure(
        processors=[*shared_processors, structlog.stdlib.ProcessorFormatter.wrap_for_formatter],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processor=renderer,
        foreign_pre_chain=shared_processors,
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.handlers.clear()
    root_logger.addHandler(handler)
    root_logger.setLevel(getattr(logging, log_level.upper(), logging.INFO))

    # Bind global context
    structlog.contextvars.bind_contextvars(service=service_name)


def start_metrics_server(port: int = 9090) -> None:
    """Start a Prometheus HTTP metrics server on the given port."""
    start_http_server(port)
    log = structlog.get_logger(__name__)
    log.info("Prometheus metrics server started", port=port)


def get_metrics_app() -> Any:
    """Return a Prometheus ASGI app for mounting in FastAPI."""
    return prometheus_asgi_app()


class RequestMetricsMiddleware:
    """
    ASGI middleware that records HTTP request duration and count.
    Compatible with FastAPI/Starlette.
    """
    _requests = None
    _duration = None

    def __init__(self, app, service_name: str = 'empadra') -> None:
        from prometheus_client import Counter, Histogram

        self._app = app
        self._service = service_name

        if RequestMetricsMiddleware._requests is None:
            try:
                RequestMetricsMiddleware._requests = Counter(
                    'empadra_http_requests_total',
                    'Total HTTP requests',
                    ['service', 'method', 'endpoint', 'status_code'],
                )
                RequestMetricsMiddleware._duration = Histogram(
                    'empadra_http_request_duration_seconds',
                    'HTTP request duration',
                    ['service', 'method', 'endpoint'],
                    buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
                )
            except ValueError:
                pass  # Already registered — reuse

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        import time

        method = scope.get("method", "UNKNOWN")
        path = scope.get("path", "/")
        t0 = time.monotonic()
        status_code = 500

        async def send_wrapper(message: Any) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        await self._app(scope, receive, send_wrapper)
        duration = time.monotonic() - t0

        if RequestMetricsMiddleware._requests:
            RequestMetricsMiddleware._requests.labels(
                service=self._service, method=method, endpoint=path, status_code=status_code
            ).inc()
        if RequestMetricsMiddleware._duration:
            RequestMetricsMiddleware._duration.labels(
                service=self._service, method=method, endpoint=path
            ).observe(duration)
