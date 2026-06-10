"""
Empadra test configuration.
Sets test environment variables before any service code imports.
"""

import os
import sys

import pytest

# Test environment — must be set before any settings module is imported
os.environ.setdefault("EMPADRA_ENV",              "test")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS",  "localhost:9092")
os.environ.setdefault("TIMESCALEDB_URL",          "postgresql+asyncpg://empadra:empadra@localhost:5432/empadra_test")
os.environ.setdefault("AUTH_SECRET_KEY",          "test-only-secret-key-32chars-xxxx")
os.environ.setdefault("OBSERVABILITY_JSON_LOGS",  "false")
os.environ.setdefault("OBSERVABILITY_LOG_LEVEL",  "WARNING")


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "integration: requires live Docker services")
    config.addinivalue_line("markers", "e2e: full end-to-end scenario")
    config.addinivalue_line("markers", "slow: slow test (skip with -m 'not slow')")
