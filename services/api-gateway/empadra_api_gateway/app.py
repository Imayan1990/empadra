"""
Empadra API Gateway
FastAPI REST + Strawberry GraphQL API for:
- Time-series data queries
- Asset/ISA-95 hierarchy management
- OEE calculations
- Real-time WebSocket streams
- JWT authentication
"""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated, Any
from uuid import UUID

import asyncpg
import structlog
import strawberry
from fastapi import Depends, FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt
from prometheus_client import make_asgi_app
from pydantic import BaseModel
from strawberry.fastapi import GraphQLRouter

from empadra.config.settings import EmpadraSettings, get_settings
from empadra.models.uns_models import Asset, HistorianMessage, ISA95Level, OEEResult, TopicParser
from empadra.observability.telemetry import RequestMetricsMiddleware, configure_logging

log = structlog.get_logger(__name__)

# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

security = HTTPBearer(auto_error=False)


async def get_current_user(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(security)],
    settings: Annotated[EmpadraSettings, Depends(get_settings)],
) -> dict[str, Any]:
    if settings.env.value == "test":
        return {"sub": "test-user", "roles": ["admin"]}
    if not credentials:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Not authenticated")
    try:
        payload = jwt.decode(
            credentials.credentials,
            settings.auth.secret_key.get_secret_value(),
            algorithms=[settings.auth.algorithm],
        )
        return payload
    except JWTError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid token")


# ---------------------------------------------------------------------------
# Database dependency
# ---------------------------------------------------------------------------

_pool: asyncpg.Pool | None = None


async def get_db_pool() -> asyncpg.Pool:
    if _pool is None:
        raise HTTPException(status_code=503, detail="Database not available")
    return _pool


# ---------------------------------------------------------------------------
# REST schemas (Pydantic response models)
# ---------------------------------------------------------------------------

class TagValueResponse(BaseModel):
    timestamp: datetime
    location: str
    tag_name: str
    value: float | None
    value_str: str | None
    unit: str | None
    quality: int


class TagQueryParams(BaseModel):
    location: str
    tag_name: str
    start: datetime
    end: datetime
    limit: int = 1000
    aggregate: str | None = None  # avg, min, max, count


class OEEResponse(BaseModel):
    location: str
    period_start: datetime
    period_end: datetime
    availability: float
    performance: float
    quality: float
    oee: float


class AssetCreateRequest(BaseModel):
    name: str
    level: ISA95Level
    parent_id: UUID | None = None
    location_path: str
    description: str | None = None
    metadata: dict[str, Any] = {}


class HealthResponse(BaseModel):
    status: str
    version: str
    db_connected: bool
    timestamp: datetime


# ---------------------------------------------------------------------------
# GraphQL schema (Strawberry)
# ---------------------------------------------------------------------------

@strawberry.type
class TagValue:
    timestamp: datetime
    location: str
    tag_name: str
    value: float | None
    unit: str | None
    quality: int


@strawberry.type
class AssetNode:
    id: strawberry.ID
    name: str
    level: str
    location_path: str
    description: str | None


@strawberry.type
class OEEData:
    location: str
    availability: float
    performance: float
    quality_rate: float
    oee: float


@strawberry.type
class Query:
    @strawberry.field
    async def tag_values(
        self,
        location: str,
        tag_name: str,
        start: datetime,
        end: datetime,
        limit: int = 100,
    ) -> list[TagValue]:
        rows = await _query_historian(location, tag_name, start, end, limit)
        return [
            TagValue(
                timestamp=r["time"],
                location=r["location"],
                tag_name=r["tag_name"],
                value=r["value"],
                unit=r["unit"],
                quality=r["quality"],
            )
            for r in rows
        ]

    @strawberry.field
    async def assets(self, location_prefix: str | None = None) -> list[AssetNode]:
        rows = await _query_assets(location_prefix)
        return [
            AssetNode(
                id=strawberry.ID(str(r["id"])),
                name=r["name"],
                level=r["level"],
                location_path=r["location_path"],
                description=r["description"],
            )
            for r in rows
        ]

    @strawberry.field
    async def oee(
        self,
        location: str,
        start: datetime,
        end: datetime,
    ) -> OEEData | None:
        result = await _compute_oee(location, start, end)
        if not result:
            return None
        return OEEData(
            location=location,
            availability=result["availability"],
            performance=result["performance"],
            quality_rate=result["quality"],
            oee=result["oee"],
        )


# ---------------------------------------------------------------------------
# Database queries
# ---------------------------------------------------------------------------

async def _query_historian(
    location: str,
    tag_name: str,
    start: datetime,
    end: datetime,
    limit: int,
) -> list[dict]:
    if not _pool:
        return []
    async with _pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT time, location, tag_name, value, value_str, unit, quality
            FROM historian_data
            WHERE location = $1
              AND tag_name = $2
              AND time BETWEEN $3 AND $4
            ORDER BY time DESC
            LIMIT $5
            """,
            location, tag_name, start, end, limit,
        )
    return [dict(r) for r in rows]


async def _query_historian_aggregate(
    location: str,
    tag_name: str,
    start: datetime,
    end: datetime,
    aggregate: str,
    bucket: str = "1 minute",
) -> list[dict]:
    if not _pool:
        return []
    agg_func = {
        "avg": "AVG(value)",
        "min": "MIN(value)",
        "max": "MAX(value)",
        "count": "COUNT(*)",
    }.get(aggregate.lower(), "AVG(value)")

    async with _pool.acquire() as conn:
        rows = await conn.fetch(
            f"""
            SELECT
                time_bucket($1, time) AS bucket,
                location,
                tag_name,
                {agg_func} AS value
            FROM historian_data
            WHERE location = $2
              AND tag_name = $3
              AND time BETWEEN $4 AND $5
            GROUP BY bucket, location, tag_name
            ORDER BY bucket DESC
            """,
            bucket, location, tag_name, start, end,
        )
    return [dict(r) for r in rows]


async def _query_assets(location_prefix: str | None) -> list[dict]:
    if not _pool:
        return []
    async with _pool.acquire() as conn:
        if location_prefix:
            rows = await conn.fetch(
                "SELECT * FROM assets WHERE location_path LIKE $1 ORDER BY location_path",
                f"{location_prefix}%",
            )
        else:
            rows = await conn.fetch("SELECT * FROM assets ORDER BY location_path")
    return [dict(r) for r in rows]


async def _compute_oee(location: str, start: datetime, end: datetime) -> dict | None:
    """
    Simple OEE calculation from historian data.
    In production this would use dedicated production/downtime tables.
    """
    if not _pool:
        return None
    async with _pool.acquire() as conn:
        # This is a simplified example; real OEE uses production order data
        result = await conn.fetchrow(
            """
            SELECT
                COUNT(*) FILTER (WHERE value > 0) AS running_count,
                COUNT(*) AS total_count,
                AVG(value) FILTER (WHERE tag_name = 'performance') AS avg_performance,
                AVG(value) FILTER (WHERE tag_name = 'quality_rate') AS avg_quality
            FROM historian_data
            WHERE location = $1
              AND time BETWEEN $2 AND $3
            """,
            location, start, end,
        )
    if not result or result["total_count"] == 0:
        return None

    availability = min(1.0, (result["running_count"] or 0) / max(result["total_count"], 1))
    performance = float(result["avg_performance"] or 0.85)
    quality = float(result["avg_quality"] or 0.95)
    return {
        "availability": round(availability, 4),
        "performance": round(performance, 4),
        "quality": round(quality, 4),
        "oee": round(availability * performance * quality, 4),
    }


# ---------------------------------------------------------------------------
# WebSocket connection manager
# ---------------------------------------------------------------------------

class ConnectionManager:
    def __init__(self) -> None:
        self._connections: dict[str, list[WebSocket]] = {}

    async def connect(self, websocket: WebSocket, topic: str) -> None:
        await websocket.accept()
        self._connections.setdefault(topic, []).append(websocket)

    def disconnect(self, websocket: WebSocket, topic: str) -> None:
        if topic in self._connections:
            self._connections[topic] = [
                ws for ws in self._connections[topic] if ws != websocket
            ]

    async def broadcast(self, topic: str, data: dict) -> None:
        dead = []
        for ws in self._connections.get(topic, []):
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws, topic)


ws_manager = ConnectionManager()


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):  # type: ignore[type-arg]
    global _pool
    settings = get_settings()
    configure_logging(service_name="api-gateway")

    try:
        _pool = await asyncpg.create_pool(
            dsn=settings.database.url.replace("postgresql+asyncpg://", "postgresql://"),
            min_size=2,
            max_size=settings.database.pool_size,
        )
        log.info("Database pool created")
    except Exception as exc:
        log.warning("Database connection failed (running without DB)", error=str(exc))

    yield

    if _pool:
        await _pool.close()


def create_app() -> FastAPI:
    settings = get_settings()

    app = FastAPI(
        title="Empadra API",
        description="Empadra IIoT Platform — REST + GraphQL API",
        version="1.0.0",
        lifespan=lifespan,
        redoc_url="/redoc",
        docs_url="/docs",
    )

    # CORS
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"] if not settings.is_production else ["https://console.empadra.io"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # Metrics middleware
    app.add_middleware(RequestMetricsMiddleware, service_name="api-gateway")

    # GraphQL
    schema = strawberry.Schema(query=Query)
    graphql_app = GraphQLRouter(schema)
    app.include_router(graphql_app, prefix="/graphql")

    # Prometheus metrics endpoint
    app.mount("/metrics", make_asgi_app())

    # ---------------------------------------------------------------------------
    # REST endpoints
    # ---------------------------------------------------------------------------

    @app.get("/health", response_model=HealthResponse, tags=["system"])
    async def health() -> HealthResponse:
        return HealthResponse(
            status="healthy",
            version=settings.version,
            db_connected=_pool is not None,
            timestamp=datetime.now(timezone.utc),
        )

    @app.get(
        "/api/v1/historian/{location:path}/{tag_name}",
        response_model=list[TagValueResponse],
        tags=["historian"],
    )
    async def get_tag_history(
        location: str,
        tag_name: str,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 1000,
        aggregate: str | None = None,
        _user: dict = Depends(get_current_user),
    ) -> list[TagValueResponse]:
        if not start:
            from datetime import timedelta
            start = datetime.now(timezone.utc) - timedelta(hours=1)
        if not end:
            end = datetime.now(timezone.utc)

        if aggregate:
            rows = await _query_historian_aggregate(location, tag_name, start, end, aggregate)
        else:
            rows = await _query_historian(location, tag_name, start, end, limit)

        return [
            TagValueResponse(
                timestamp=r.get("time") or r.get("bucket"),
                location=r.get("location", location),
                tag_name=r.get("tag_name", tag_name),
                value=r.get("value"),
                value_str=r.get("value_str"),
                unit=r.get("unit"),
                quality=r.get("quality", 192),
            )
            for r in rows
        ]

    @app.get(
        "/api/v1/assets",
        response_model=list[dict],
        tags=["assets"],
    )
    async def list_assets(
        location_prefix: str | None = None,
        _user: dict = Depends(get_current_user),
    ) -> list[dict]:
        return await _query_assets(location_prefix)

    @app.get(
        "/api/v1/oee/{location:path}",
        response_model=OEEResponse,
        tags=["analytics"],
    )
    async def get_oee(
        location: str,
        start: datetime | None = None,
        end: datetime | None = None,
        _user: dict = Depends(get_current_user),
    ) -> OEEResponse:
        if not start:
            from datetime import timedelta
            start = datetime.now(timezone.utc) - timedelta(hours=8)
        if not end:
            end = datetime.now(timezone.utc)

        result = await _compute_oee(location, start, end)
        if not result:
            raise HTTPException(status_code=404, detail="No data for location and time range")
        return OEEResponse(
            location=location,
            period_start=start,
            period_end=end,
            **result,
        )

    @app.get(
        "/api/v1/topics",
        response_model=list[str],
        tags=["uns"],
    )
    async def list_topics(
        location_prefix: str | None = None,
        _user: dict = Depends(get_current_user),
    ) -> list[str]:
        if not _pool:
            return []
        async with _pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT DISTINCT
                    'empadra.v1.' || location || '._historian.' || tag_name AS topic
                FROM historian_data
                WHERE ($1::text IS NULL OR location LIKE $1 || '%')
                ORDER BY 1
                LIMIT 500
                """,
                location_prefix,
            )
        return [r["topic"] for r in rows]

    @app.websocket("/ws/stream/{location:path}/{tag_name}")
    async def ws_stream(
        websocket: WebSocket,
        location: str,
        tag_name: str,
    ) -> None:
        topic_key = f"{location}/{tag_name}"
        await ws_manager.connect(websocket, topic_key)
        try:
            while True:
                # Keep-alive ping
                await asyncio.sleep(30)
                await websocket.send_json({"type": "ping"})
        except WebSocketDisconnect:
            ws_manager.disconnect(websocket, topic_key)

    return app


if __name__ == "__main__":
    import uvicorn
    _app = create_app()
    uvicorn.run(_app, host="0.0.0.0", port=8000, reload=False, log_config=None)
else:
    # For uvicorn "module:app" string deployment
    app = create_app()
