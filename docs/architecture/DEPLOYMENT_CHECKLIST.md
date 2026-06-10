# Empadra Deployment Checklist

## Pre-deploy (local)

- [ ] `git clone` repo and unzip to local machine
- [ ] Generate secrets:
  ```bash
  openssl rand -hex 32   # AUTH_SECRET_KEY
  openssl rand -hex 16   # TIMESCALEDB_PASSWORD
  openssl rand -hex 12   # GRAFANA_PASSWORD
  ```
- [ ] Run tests: `make test` → 86 passed
- [ ] Confirm `docker-compose.yml` is at repo root

## Coolify setup

- [ ] VPS provisioned (8GB RAM minimum, Ubuntu 24.04 + Coolify template)
- [ ] Ports 80, 443, 3000, 8000 open in Hostinger firewall
- [ ] GitHub App created in Coolify → Sources → + Add
- [ ] GitHub App installed on `empadra-platform` repo

## Coolify resource configuration

- [ ] Project created: `empadra-production`
- [ ] Resource added: Private Repository (GitHub App)
- [ ] Build pack: **Docker Compose** (NOT Nixpacks)
- [ ] Base directory: `/`
- [ ] Docker Compose location: `docker-compose.yml`
- [ ] Auto-deploy: enabled

## Environment variables (all marked "Is Literal?")

- [ ] `TIMESCALEDB_USER` = `empadra`
- [ ] `TIMESCALEDB_PASSWORD` = (your generated secret) 🔒
- [ ] `TIMESCALEDB_DB` = `empadra`
- [ ] `AUTH_SECRET_KEY` = (your 32+ char secret) 🔒
- [ ] `GRAFANA_USER` = `admin`
- [ ] `GRAFANA_PASSWORD` = (your generated secret) 🔒
- [ ] `EMPADRA_ENV` = `production`
- [ ] `EMPADRA_LOCATION` = your ISA-95 path, e.g. `acme.berlin.line-1`
- [ ] `LOG_LEVEL` = `INFO`

## Post-deploy verification

- [ ] `curl http://VPS_IP:8000/health` → `{"status":"healthy","db_connected":true}`
- [ ] `curl http://VPS_IP:8080/health` → `{"status":"healthy"}`
- [ ] `curl http://VPS_IP:8002/health` → `{"status":"healthy"}`
- [ ] `http://VPS_IP:8000/docs` → Swagger UI loads
- [ ] `http://VPS_IP:3000` → Grafana login page loads
- [ ] TimescaleDB query returns historian_data table exists
- [ ] Publish test Kafka message → historian log shows "Batch written"

## Ongoing

- [ ] hPanel automatic VPS snapshots enabled (daily)
- [ ] Coolify email notifications enabled for failed deployments
- [ ] Branch protection on `main` (require CI to pass before merge)
