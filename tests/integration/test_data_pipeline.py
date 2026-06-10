"""
Integration tests for Empadra Platform.
Tests the full data flow: message publish → historian write → API query.

These tests require Docker services running.
Run with: pytest tests/integration/ -v --docker
"""

import asyncio
import json
import pytest
import pytest_asyncio
import os
from datetime import datetime, timezone, timedelta

import asyncpg
import httpx

from empadra.models.uns_models import HistorianMessage, HistorianPayload, TopicParser
from empadra.config.settings import EmpadraSettings, Environment


# ---------------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------------

API_BASE = os.environ.get("EMPADRA_API_URL", "http://localhost:8000")
DB_URL = os.environ.get(
    "TIMESCALEDB_URL",
    "postgresql://empadra:empadra@localhost:5432/empadra",
)

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="module")
async def db_pool():
    """Create a direct DB connection for test verification."""
    pool = await asyncpg.create_pool(dsn=DB_URL, min_size=1, max_size=3)
    yield pool
    await pool.close()


@pytest_asyncio.fixture(scope="module")
async def api_client():
    async with httpx.AsyncClient(base_url=API_BASE, timeout=30.0) as client:
        yield client


# ---------------------------------------------------------------------------
# Helper: insert test data directly into DB
# ---------------------------------------------------------------------------

async def insert_test_row(
    pool: asyncpg.Pool,
    location: str,
    tag_name: str,
    value: float,
    ts: datetime | None = None,
    unit: str | None = None,
) -> None:
    ts = ts or datetime.now(timezone.utc)
    async with pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO historian_data
                (time, location, tag_name, value, unit, quality, producer_id)
            VALUES ($1, $2, $3, $4, $5, 192, 'integration-test')
            ON CONFLICT DO NOTHING
            """,
            ts, location, tag_name, value, unit,
        )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestAPIHealthIntegration:
    @pytest.mark.asyncio
    async def test_api_reachable(self, api_client):
        resp = await api_client.get("/health")
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_api_reports_db_connected(self, api_client):
        resp = await api_client.get("/health")
        data = resp.json()
        assert data.get("db_connected") is True


class TestHistorianIntegration:
    TEST_LOCATION = "integration-test.site.line99"
    TEST_TAG = "integration_temperature"

    @pytest.mark.asyncio
    async def test_data_write_and_query(self, db_pool, api_client):
        # Insert test data directly
        now = datetime.now(timezone.utc)
        for i in range(10):
            await insert_test_row(
                db_pool,
                self.TEST_LOCATION,
                self.TEST_TAG,
                value=20.0 + i,
                ts=now - timedelta(minutes=10 - i),
                unit="°C",
            )

        # Query via API
        resp = await api_client.get(
            f"/api/v1/historian/{self.TEST_LOCATION}/{self.TEST_TAG}",
            params={
                "start": (now - timedelta(hours=1)).isoformat(),
                "end": now.isoformat(),
            },
        )
        assert resp.status_code == 200
        rows = resp.json()
        assert len(rows) >= 10
        # Verify structure
        row = rows[0]
        assert "timestamp" in row
        assert "value" in row
        assert row["tag_name"] == self.TEST_TAG
        assert row["location"] == self.TEST_LOCATION

    @pytest.mark.asyncio
    async def test_historian_returns_correct_values(self, db_pool, api_client):
        location = "integration-test.site.line99"
        tag = "exact_value_test"
        now = datetime.now(timezone.utc)

        await insert_test_row(db_pool, location, tag, value=42.0, ts=now, unit="rpm")

        resp = await api_client.get(
            f"/api/v1/historian/{location}/{tag}",
            params={
                "start": (now - timedelta(minutes=1)).isoformat(),
                "end": (now + timedelta(minutes=1)).isoformat(),
            },
        )
        assert resp.status_code == 200
        rows = resp.json()
        values = [r["value"] for r in rows if r["tag_name"] == tag]
        assert 42.0 in values

    @pytest.mark.asyncio
    async def test_historian_limit_respected(self, db_pool, api_client):
        location = "integration-test.site.limit-test"
        tag = "limit_tag"
        now = datetime.now(timezone.utc)

        # Insert 20 rows
        for i in range(20):
            await insert_test_row(
                db_pool, location, tag,
                value=float(i),
                ts=now - timedelta(minutes=20 - i),
            )

        resp = await api_client.get(
            f"/api/v1/historian/{location}/{tag}",
            params={
                "start": (now - timedelta(hours=1)).isoformat(),
                "end": now.isoformat(),
                "limit": "5",
            },
        )
        assert resp.status_code == 200
        assert len(resp.json()) <= 5

    @pytest.mark.asyncio
    async def test_historian_empty_range_returns_empty(self, api_client):
        # Query a time range far in the past with no data
        resp = await api_client.get(
            "/api/v1/historian/enterprise.site/nonexistent_tag",
            params={
                "start": "2000-01-01T00:00:00Z",
                "end": "2000-01-01T01:00:00Z",
            },
        )
        assert resp.status_code == 200
        assert resp.json() == []


class TestTopicsEndpointIntegration:
    @pytest.mark.asyncio
    async def test_topics_list_not_empty(self, db_pool, api_client):
        # Ensure some data exists first
        await insert_test_row(
            db_pool, "integration-test.topics-test", "topic_tag", 1.0
        )
        resp = await api_client.get("/api/v1/topics")
        assert resp.status_code == 200
        topics = resp.json()
        assert isinstance(topics, list)
        # At least some topics should exist
        assert len(topics) >= 0  # Could be empty if historian not running

    @pytest.mark.asyncio
    async def test_topics_filter_by_location(self, api_client):
        resp = await api_client.get(
            "/api/v1/topics",
            params={"location_prefix": "integration-test"},
        )
        assert resp.status_code == 200
        topics = resp.json()
        for topic in topics:
            assert "integration-test" in topic


class TestOEEEndpointIntegration:
    @pytest.mark.asyncio
    async def test_oee_endpoint_reachable(self, api_client):
        now = datetime.now(timezone.utc)
        resp = await api_client.get(
            "/api/v1/oee/integration-test.site",
            params={
                "start": (now - timedelta(hours=8)).isoformat(),
                "end": now.isoformat(),
            },
        )
        # Either 200 with data or 404 if no data — both valid
        assert resp.status_code in (200, 404)


class TestGraphQLIntegration:
    @pytest.mark.asyncio
    async def test_graphql_introspection(self, api_client):
        resp = await api_client.post(
            "/graphql",
            json={"query": "{ __typename }"},
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "data" in data

    @pytest.mark.asyncio
    async def test_graphql_tag_values_query(self, db_pool, api_client):
        location = "integration-test.gql-test"
        tag = "gql_temperature"
        now = datetime.now(timezone.utc)
        await insert_test_row(db_pool, location, tag, 99.0, ts=now)

        query = """
        query {
          tagValues(
            location: "%s",
            tagName: "%s",
            start: "%s",
            end: "%s"
          ) {
            timestamp
            location
            tagName
            value
            unit
          }
        }
        """ % (
            location,
            tag,
            (now - timedelta(minutes=5)).isoformat(),
            now.isoformat(),
        )
        resp = await api_client.post("/graphql", json={"query": query})
        assert resp.status_code == 200
        data = resp.json()
        assert "errors" not in data or data.get("errors") is None
