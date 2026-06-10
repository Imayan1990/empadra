# Empadra — Industrial IoT Platform
## Product Pitch & Technical Overview

---

## What problem does Empadra solve?

Every factory runs dozens of machines — CNC mills, robotic arms, conveyor systems, packaging lines, welding stations — each made by a different manufacturer, running a different protocol, storing data in a different silo. A maintenance engineer who wants to know why Line 3 stopped at 2 AM has to log into five different systems to piece together the answer. A quality manager who wants to correlate vibration readings with defect rates has to manually export CSVs from two vendors and join them in Excel.

**Empadra eliminates this.** It connects every device on the factory floor to a single data bus, stores everything in one place, and makes it instantly queryable — in real time and historically — through a modern REST and GraphQL API. On top of that, it runs ML-based anomaly detection 24/7 and alerts your team before a machine fails, not after.

---

## What is a PLC and how does Empadra connect to it?

### What a PLC is

A **Programmable Logic Controller (PLC)** is a ruggedized industrial computer that directly controls physical machinery. Unlike a PC, a PLC is designed to run in a factory environment — exposed to vibration, temperature swings, and electrical interference — and to execute control logic with millisecond reliability.

Every modern machine has one. A PLC on a conveyor belt monitors motor current, encoder position, and proximity sensors. It outputs signals to start motors, open valves, and trigger alarms. PLCs from Siemens, Rockwell Allen-Bradley, Mitsubishi, and Beckhoff are the most common.

### How a PLC exposes data

PLCs don't have a REST API or a database. They expose data through industrial protocols that were standardized decades before the web existed:

**OPC-UA** (Open Platform Communications Unified Architecture) is the modern standard. Every major PLC manufacturer supports it. An OPC-UA server running on the PLC exposes a "node tree" — a structured list of tags (variables). Each tag has a NodeId address like `ns=2;i=1001` and a value that updates in real time. You subscribe to tags and the server pushes new values when they change.

**Modbus** is the oldest and most common legacy protocol, used by millions of PLCs, drives, and sensors worldwide. It works over TCP/IP (Modbus/TCP) or serial RS-485 (Modbus/RTU). Data lives in numbered registers — you poll address 100 to read the current motor speed, address 200 for temperature. No subscription — you request, it responds.

**MQTT** is a lightweight publish-subscribe protocol used by modern smart sensors, edge gateways, and IoT devices. A sensor publishes a temperature reading to topic `factory/line3/sensor/temperature`, and any subscriber receives it instantly.

### How Empadra connects

The **Protocol Gateway** service speaks all three protocols natively:

```
Factory Floor                    Empadra Platform
─────────────────────────────────────────────────────
PLC (OPC-UA server)    ←──── asyncua client polls / subscribes
PLC (Modbus/TCP)       ←──── pymodbus reads holding registers
Smart sensor (MQTT)    ←──── paho-mqtt subscribes to topics
Serial device (RS-485) ←──── pyserial reads frames
────────────────────────────────────────────────────
        │
        ▼ normalized HistorianMessage
Redpanda (Kafka)  →  Historian  →  TimescaleDB
                  →  Analytics Engine (anomaly detection)
                  →  API Gateway (live WebSocket stream)
```

Every reading from every device — regardless of protocol — becomes an identical JSON message on the Kafka bus:

```json
{
  "location": "acme.berlin.line-3.station-2",
  "payload": {
    "tag_name": "spindle_rpm",
    "value": 4250.0,
    "unit": "rpm",
    "quality": 192
  },
  "timestamp_ms": 1717977600000
}
```

This is the **Unified Namespace** — one topic tree, one format, one truth. Any system — Grafana, your ERP, an ML model, a mobile app — reads from this single bus.

---

## How a message flows end to end

```
1. PLC spindle speed changes to 4250 rpm
        │
2. Protocol Gateway (OPC-UA client) receives the new value
   Wraps it in a HistorianMessage (Pydantic v2 validated)
        │
3. Published to Kafka topic:
   empadra.v1.acme.berlin.line-3._historian.spindle_rpm
        │
        ├─→ 4. Historian consumes it, batch-inserts into TimescaleDB
        │       SELECT * FROM historian_data WHERE tag_name = 'spindle_rpm'
        │
        ├─→ 5. Analytics Engine checks z-score + Isolation Forest
        │       If anomaly: publishes to _analytics.anomaly.spindle_rpm
        │       → alert sent to dashboard / webhook
        │
        └─→ 6. API Gateway WebSocket pushes live value to
                connected dashboard in <10ms
```

The entire path from PLC reading to live dashboard update takes under 100 milliseconds.

---

## Product capabilities

### Real-time connectivity
- Connects to any PLC or sensor that speaks OPC-UA, Modbus/TCP, Modbus/RTU, or MQTT
- Configurable scan rates per tag (100ms to 60s)
- Automatic reconnect with exponential backoff
- Quality codes (OPC-UA standard) on every reading

### Unified Namespace
- ISA-95 hierarchy: Enterprise → Site → Area → Line → Workstation
- Every tag addressable as `enterprise.site.area.line._historian.tag_name`
- Dead-letter queue for malformed messages — nothing is lost

### Time-series historian
- TimescaleDB hypertables with automatic daily chunk partitioning
- Batch writes (500 rows, 1-second flush) for high-throughput ingestion
- Retention policies configurable per location
- Supports millions of data points per day per site

### REST + GraphQL API
- `/api/v1/historian/{location}/{tag}` — query any tag, any time range
- Aggregate endpoints: avg, min, max, count with time-bucket
- `/api/v1/oee/{location}` — OEE (Availability × Performance × Quality) calculation
- GraphQL for dashboard tools that prefer flexible queries
- Live WebSocket stream per tag for real-time dashboards
- JWT authentication, CORS configured per environment

### AI/ML analytics
- **Statistical detector** (always-on): z-score over sliding window, instant
- **Isolation Forest**: trains on first 50 readings per tag, online inference
- **OEE forecasting**: Facebook Prophet for 8-hour ahead OEE prediction
- Anomaly alerts published back to Kafka — integrates with any alerting tool
- REST endpoint for on-demand anomaly scoring

### Observability
- Prometheus metrics on every service (message rates, latency, error rates)
- Structured JSON logs (structlog) — compatible with ELK, Loki, Datadog
- OpenTelemetry tracing ready
- Grafana pre-integrated with TimescaleDB datasource

---

## Features that can be added

The platform is designed as a layered monorepo — new features are added as:
- A new **connector** in `protocol-gateway/connectors/` (new protocol support)
- A new **router** in `api-gateway/routers/` (new REST endpoint group)
- A new **detector** in `analytics-engine/detectors/` (new ML model)
- A new **DFC** (Data Flow Component) in `stream-processor/components/` (new transformation)

### Near-term additions (1–3 months)

| Feature | Where | Effort |
|---|---|---|
| EtherNet/IP connector (Allen-Bradley PLCs) | protocol-gateway | 1 week |
| PROFINET connector (Siemens PLCs) | protocol-gateway | 2 weeks |
| BACnet connector (building automation) | protocol-gateway | 1 week |
| Production order tracking (ISA-95 Level 3) | api-gateway + DB | 2 weeks |
| Shift model and downtime categorization | api-gateway | 1 week |
| Email/SMS/Teams anomaly alerts | stream-processor | 3 days |
| Dashboard templates (Grafana JSON) | deployment | 1 week |
| REST webhook push on anomaly | analytics-engine | 3 days |

### Medium-term additions (3–6 months)

| Feature | Description |
|---|---|
| Digital twin | Real-time 3D asset state visualization |
| Predictive maintenance scoring | LSTM model for remaining useful life (RUL) |
| Energy monitoring | kWh per unit produced, carbon intensity |
| SPC (Statistical Process Control) | Western Electric rules, control charts |
| Mobile app (React Native) | Live floor monitoring, alerts |
| Multi-tenant cloud SaaS | Per-company data isolation, managed hosting |

### Enterprise additions (6–12 months)

| Feature | Description |
|---|---|
| ERP connector (SAP, Oracle) | Bi-directional production order sync |
| CMMS connector (Maximo, SAP PM) | Auto-create work orders on anomaly |
| Computer vision quality inspection | Camera → defect detection → historian |
| LLM-powered floor assistant | Natural language query of historian data |
| ISO 50001 energy management module | Certified energy reporting |

---

## Company pitch

### Who this is for

Empadra is built for **mid-market manufacturers** (50–5,000 employees) who have:
- Multiple production lines with PLCs and sensors
- No real-time visibility into machine performance
- Maintenance teams reacting to failures rather than preventing them
- A patchwork of vendor software that doesn't talk to each other

### The business case

**Unplanned downtime** costs manufacturers an average of $260,000 per hour (Aberdeen Research). A single prevented failure event — caught by Empadra's anomaly detection before it causes a line stop — pays for a year of the platform.

**OEE improvement of 5–10%** is typical when manufacturers get real-time visibility for the first time. On a line producing €10M/year, that is €500K–€1M in recovered throughput.

**Maintenance labour savings**: predictive maintenance reduces maintenance costs by 25–30% (McKinsey). Technicians stop doing scheduled maintenance on healthy machines and start replacing parts before they fail.

### Why Empadra vs alternatives

| | Empadra | Ignition (Inductive) | Azure IoT Hub | Custom build |
|---|---|---|---|---|
| Protocol support | OPC-UA, Modbus, MQTT | OPC-UA, Modbus, 300+ | MQTT, AMQP | Whatever you code |
| Time-series DB | TimescaleDB (open) | SQL Server (licensed) | Azure Data Explorer | You choose |
| ML/anomaly detection | Built-in | Plugin/external | Azure ML (extra cost) | Build it |
| Self-hosted | Yes | Yes | No | Yes |
| Source available | Yes | No | No | Yes |
| Per-site cost | Fixed VPS (~€50/mo) | Per-tag licensing ($$$) | Consumption billing | Engineering time |
| Deploy time | 1 day | 2–4 weeks | 4–8 weeks | 6–18 months |

### Pricing model (recommended)

**Self-hosted (open core)**
- Platform: free and open source, Apache 2.0
- Support & SLA: €500/month per site
- Professional services: €1,500/day for integration work

**Managed SaaS**
- Starter (1 site, up to 500 tags): €299/month
- Professional (3 sites, up to 5,000 tags): €899/month
- Enterprise (unlimited, custom SLA, on-premise option): custom

### The pitch in one paragraph

> "Every machine on your factory floor generates data every second — speeds, temperatures, pressures, cycle counts — and right now, almost none of it reaches a decision-maker in time to act on it. Empadra connects to your PLCs and sensors today, no rip-and-replace, no new hardware, and gives your team a live dashboard of everything happening on the floor. When a bearing starts showing vibration anomalies four days before it seizes, Empadra flags it. When a shift is running at 73% OEE instead of 91%, Empadra tells you which station is the bottleneck and since when. The platform runs on a single server in your facility, your data never leaves your network, and it costs less per month than one hour of unplanned downtime."

---

## Technical summary

- **Language**: Python 3.12 throughout — asyncio for all I/O
- **Protocols**: OPC-UA (asyncua), Modbus/TCP (pymodbus), MQTT (paho-mqtt)
- **Message bus**: Redpanda (Kafka-compatible) — no ZooKeeper, single binary
- **Storage**: TimescaleDB (PostgreSQL + time-series hypertables)
- **API**: FastAPI + Strawberry GraphQL, JWT auth
- **ML**: scikit-learn Isolation Forest + statistical z-score, Prophet forecasting
- **Observability**: Prometheus, Grafana, structlog JSON, OpenTelemetry
- **Deployment**: Docker Compose (edge/VPS) or Helm (Kubernetes)
- **Tests**: 86 unit tests, pytest-asyncio, zero external dependencies in unit suite
- **CI/CD**: GitHub Actions — lint → test → build → push → Coolify auto-deploy
