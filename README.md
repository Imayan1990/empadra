# Empadra — Industrial IoT Platform

> Open-source edge-to-cloud data platform for manufacturing. Connects PLCs, sensors, and industrial devices to a Unified Namespace, stores all telemetry in TimescaleDB, and applies ML-based anomaly detection in real time.

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://python.org)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
[![CI](https://img.shields.io/github/actions/workflow/status/empadra/empadra-platform/ci.yml)](https://github.com/empadra/empadra-platform/actions)

## Capabilities

- **Edge connectivity** — OPC-UA, Modbus/TCP, MQTT, serial via Protocol Gateway
- **Unified Namespace** — Redpanda/Kafka single data bus with ISA-95 topic hierarchy
- **Historian** — async TimescaleDB writer with hypertables and auto-compression
- **REST + GraphQL API** — FastAPI with JWT auth, WebSocket live streams
- **Analytics** — Isolation Forest + statistical anomaly detection, OEE forecasting
- **Fleet management** — Management Console for multi-site monitoring

## Repository structure

```
empadra/
├── packages/
│   └── core/                       # Shared library (empadra-core)
│       └── empadra/
│           ├── models/             # Pydantic UNS data contracts
│           ├── messaging/          # Kafka producer/consumer abstraction
│           ├── config/             # Pydantic Settings v2 configuration
│           └── observability/      # structlog, Prometheus, OpenTelemetry
├── services/
│   ├── edge-agent/                 # Asyncio agent: health, config, console comms
│   ├── protocol-gateway/           # OPC-UA / Modbus / MQTT connectors
│   ├── historian/                  # TimescaleDB async batch writer
│   ├── api-gateway/                # FastAPI REST + Strawberry GraphQL
│   ├── analytics-engine/           # ML anomaly detection + OEE forecasting
│   ├── stream-processor/           # Kafka Data Flow Component pipeline
│   └── management-console/         # Multi-site fleet management API
├── tests/
│   ├── unit/                       # pytest unit tests (86 tests, zero external deps)
│   ├── integration/                # Cross-service tests (require Docker)
│   └── e2e/                        # End-to-end scenarios
├── deployment/
│   ├── docker/                     # Docker Compose: full stack + observability
│   └── helm/                       # Helm chart for Kubernetes deployment
├── docs/architecture/              # Architecture diagrams and ADRs
└── scripts/                        # Dev utilities and migration scripts
```

## Quick start

```bash
cp .env.example .env        # fill in secrets
make build
make up
open http://localhost:8000/docs    # API docs
open http://localhost:3000         # Grafana
```

## Development

```bash
make install-dev
make test           # 86 unit tests
make lint
make typecheck
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full development guide.
