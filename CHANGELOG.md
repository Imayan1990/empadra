# Changelog

All notable changes to Empadra are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [1.0.0] — 2025-06-09

### Added
- Edge Agent: asyncio daemon for config management and fleet heartbeat
- Protocol Gateway: OPC-UA, Modbus/TCP, and MQTT device connectors
- Historian: async batch writer to TimescaleDB via Kafka regex subscription
- API Gateway: FastAPI REST + Strawberry GraphQL with JWT auth
- Analytics Engine: Isolation Forest + statistical anomaly detection
- Core package: Pydantic v2 UNS models, Kafka client, observability
- Full Docker Compose deployment stack (Redpanda, TimescaleDB, Grafana, Prometheus)
- 86 unit tests + integration test suite
