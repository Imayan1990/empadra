"""
Unit tests for Empadra API Gateway.
Uses HTTPX test client against FastAPI app.
"""

import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch
from contextlib import asynccontextmanager

from httpx import AsyncClient, ASGITransport

from empadra_api_gateway.app import create_app
from empadra.config.settings import override_settings, Environment


def default_window():
    now = datetime.now(timezone.utc)
    return {
        "start": (now - timedelta(hours=1)).isoformat(),
        "end": now.isoformat(),
    }


@pytest.fixture
def settings():
    return override_settings(env=Environment.TEST)


@pytest.fixture
def app():
    return create_app()


@pytest.fixture
async def client(app):
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        follow_redirects=True,
    ) as ac:
        yield ac


class TestHealthEndpoint:
    @pytest.mark.asyncio
    async def test_health_returns_200(self, client):
        resp = await client.get("/health")
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_health_response_shape(self, client):
        resp = await client.get("/health")
        data = resp.json()
        assert "status" in data
        assert "version" in data
        assert "db_connected" in data
        assert "timestamp" in data

    @pytest.mark.asyncio
    async def test_health_status_healthy(self, client):
        resp = await client.get("/health")
        assert resp.json()["status"] == "healthy"


class TestHistorianEndpoints:
    @pytest.mark.asyncio
    async def test_historian_returns_list_no_db(self, app):
        # Without DB, returns empty list (pool is None)
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=True,
        ) as client:
            resp = await client.get(
                "/api/v1/historian/enterprise.site/temperature",
                params=default_window(),
            )
        assert resp.status_code == 200
        assert resp.json() == []

    @pytest.mark.asyncio
    async def test_historian_with_mock_db(self, app):
        now = datetime.now(timezone.utc)
        mock_rows = [
            {
                "time": now,
                "location": "enterprise.site",
                "tag_name": "temperature",
                "value": 95.3,
                "value_str": None,
                "unit": "°C",
                "quality": 192,
            }
        ]
        with patch(
            "empadra_api_gateway.app._query_historian",
            new_callable=AsyncMock,
            return_value=mock_rows,
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get(
                    "/api/v1/historian/enterprise.site/temperature",
                    params=default_window(),
                )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data) == 1
        assert data[0]["value"] == 95.3
        assert data[0]["tag_name"] == "temperature"

    @pytest.mark.asyncio
    async def test_historian_with_start_end_params(self, app):
        with patch(
            "empadra_api_gateway.app._query_historian",
            new_callable=AsyncMock,
            return_value=[],
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get(
                    "/api/v1/historian/ent.site/temp",
                    params={**default_window(), "limit": "50"},
                )
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_historian_aggregate_param(self, app):
        with patch(
            "empadra_api_gateway.app._query_historian_aggregate",
            new_callable=AsyncMock,
            return_value=[],
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get(
                    "/api/v1/historian/ent.site/temp",
                    params={**default_window(), "aggregate": "avg"},
                )
        assert resp.status_code == 200


class TestOEEEndpoint:
    @pytest.mark.asyncio
    async def test_oee_with_mock_data(self, app):
        mock_result = {
            "availability": 0.90,
            "performance": 0.85,
            "quality": 0.98,
            "oee": 0.7497,
        }
        with patch(
            "empadra_api_gateway.app._compute_oee",
            new_callable=AsyncMock,
            return_value=mock_result,
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get(
                    "/api/v1/oee/enterprise.site.line1",
                    params=default_window(),
                )
        assert resp.status_code == 200
        data = resp.json()
        assert "oee" in data
        assert "availability" in data
        assert data["location"] == "enterprise.site.line1"

    @pytest.mark.asyncio
    async def test_oee_no_data_returns_404(self, app):
        with patch(
            "empadra_api_gateway.app._compute_oee",
            new_callable=AsyncMock,
            return_value=None,
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get(
                    "/api/v1/oee/no.data.here",
                    params=default_window(),
                )
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_oee_uses_default_window_when_no_params(self, app):
        mock_result = {"availability": 0.9, "performance": 0.85, "quality": 0.98, "oee": 0.75}
        with patch(
            "empadra_api_gateway.app._compute_oee",
            new_callable=AsyncMock,
            return_value=mock_result,
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                # No start/end params — should use defaults
                resp = await client.get("/api/v1/oee/enterprise.site")
        assert resp.status_code == 200


class TestAssetsEndpoint:
    @pytest.mark.asyncio
    async def test_assets_returns_list(self, app):
        with patch(
            "empadra_api_gateway.app._query_assets",
            new_callable=AsyncMock,
            return_value=[
                {"id": "abc", "name": "Line 1", "level": "line", "location_path": "corp.site.line1", "description": None}
            ],
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get("/api/v1/assets")
        assert resp.status_code == 200
        data = resp.json()
        assert isinstance(data, list)
        assert data[0]["name"] == "Line 1"

    @pytest.mark.asyncio
    async def test_assets_with_location_prefix(self, app):
        with patch(
            "empadra_api_gateway.app._query_assets",
            new_callable=AsyncMock,
            return_value=[],
        ):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get("/api/v1/assets", params={"location_prefix": "corp"})
        assert resp.status_code == 200


class TestTopicsEndpoint:
    @pytest.mark.asyncio
    async def test_topics_returns_empty_without_db(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=True,
        ) as client:
            resp = await client.get("/api/v1/topics")
        assert resp.status_code == 200
        assert resp.json() == []

    @pytest.mark.asyncio
    async def test_topics_with_mock_pool(self, app):
        mock_pool = MagicMock()

        @asynccontextmanager
        async def acquire_ctx():
            mock_conn = AsyncMock()
            mock_conn.fetch = AsyncMock(return_value=[
                {"topic": "empadra.v1.corp.site._historian.temperature"},
                {"topic": "empadra.v1.corp.site._historian.pressure"},
            ])
            yield mock_conn

        mock_pool.acquire = acquire_ctx

        with patch("empadra_api_gateway.app._pool", new=mock_pool):
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
                follow_redirects=True,
            ) as client:
                resp = await client.get("/api/v1/topics")

        assert resp.status_code == 200
        topics = resp.json()
        assert len(topics) == 2
        assert all("_historian" in t for t in topics)


class TestMetricsEndpoint:
    @pytest.mark.asyncio
    async def test_metrics_endpoint_exists(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=True,
        ) as client:
            resp = await client.get("/metrics")
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_metrics_contains_prometheus_format(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=True,
        ) as client:
            resp = await client.get("/metrics")
        assert resp.status_code == 200
        # Prometheus text format starts with # HELP or # TYPE
        content = resp.text
        assert "python_gc_objects_collected_total" in content or "process_" in content


class TestGraphQL:
    @pytest.mark.asyncio
    async def test_graphql_introspection(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app),
            base_url="http://test",
            follow_redirects=True,
        ) as client:
            resp = await client.post(
                "/graphql",
                json={"query": "{ __typename }"},
            )
        assert resp.status_code == 200
        data = resp.json()
        assert "data" in data
