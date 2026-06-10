# Empadra Platform — Makefile
# Usage: make <target>

.PHONY: help install install-dev lint format typecheck test test-unit test-integration \
        build up down logs clean

PYTHON   := python3
PIP      := pip
COMPOSE  := docker compose -f deployment/docker/docker-compose.yml
PYTEST   := pytest

help:
	@echo "Empadra Platform targets:"
	@echo "  install          Install runtime dependencies"
	@echo "  install-dev      Install dev + all optional deps"
	@echo "  lint             Run ruff linter"
	@echo "  format           Run black formatter"
	@echo "  typecheck        Run mypy type checker"
	@echo "  test             Run all unit tests with coverage"
	@echo "  test-unit        Run unit tests only"
	@echo "  test-integration Run integration tests (requires Docker)"
	@echo "  build            Build all Docker images"
	@echo "  up               Start full platform stack"
	@echo "  down             Stop all services"
	@echo "  logs             Tail all service logs"
	@echo "  clean            Remove build artefacts"

install:
	$(PIP) install -e packages/core/
	for svc in services/*/; do $(PIP) install -e "$$svc" 2>/dev/null || true; done

install-dev:
	$(PIP) install -e ".[dev,analytics,graphql,protocols]"

lint:
	ruff check packages/ services/ tests/

format:
	black packages/ services/ tests/

typecheck:
	mypy packages/core/empadra/ --ignore-missing-imports

test: test-unit

test-unit:
	$(PYTEST) tests/unit/ -v --cov=empadra --cov=empadra_historian \
	  --cov=empadra_api_gateway --cov=empadra_analytics_engine \
	  --cov-report=term-missing --cov-report=xml

test-integration:
	$(PYTEST) tests/integration/ -v -m integration

build:
	docker compose -f deployment/docker/docker-compose.yml build

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null; true
	find . -type d -name "*.egg-info"  -exec rm -rf {} + 2>/dev/null; true
	find . -type f -name "*.pyc"       -delete 2>/dev/null; true
	rm -rf .pytest_cache htmlcov coverage.xml .coverage
